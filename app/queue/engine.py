"""Queue-local in-memory indexes and ordering rules."""

from __future__ import annotations

import hashlib
import heapq
import json
import secrets
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

from app.queue.errors import (
    IdempotencyConflict,
    InvalidReceiptHandle,
    InvalidState,
    MessageNotFound,
    ReplayRangeExpired,
    ValidationError,
)
from app.queue.models import Message, MessageState, QueueConfig, QueueOrder

Clock = Callable[[], datetime]


def utc_now() -> datetime:
    return datetime.now(UTC)


class QueueEngine:
    """Authoritative in-memory state for one queue.

    Persistence and asynchronous locking are layered on in later milestones. The
    heap entries are intentionally lazy: authoritative message state determines
    whether a popped entry is still valid.
    """

    def __init__(
        self,
        config: QueueConfig,
        *,
        clock: Clock = utc_now,
        max_message_bytes: int = 262_144,
    ) -> None:
        self.config = config
        self.clock = clock
        self.max_message_bytes = max_message_bytes
        self.messages: dict[str, Message] = {}
        self.offset_index: dict[int, str] = {}
        self.idempotency: dict[str, tuple[str, str]] = {}
        self.next_offset = 1
        self.expired_original_through = 0
        self._ready: list[tuple[int, int, str]] = []
        self._delayed: list[tuple[float, int, str]] = []

    def storage_dict(self) -> dict[str, Any]:
        return {
            "config": self.config.to_dict(),
            "next_offset": self.next_offset,
            "expired_original_through": self.expired_original_through,
            "messages": [
                self.messages[self.offset_index[offset]].storage_dict()
                for offset in sorted(self.offset_index)
            ],
            "idempotency": {
                key: {"fingerprint": fingerprint, "message_id": message_id}
                for key, (fingerprint, message_id) in sorted(self.idempotency.items())
            },
        }

    def apply_stored_messages(self, stored_messages: list[dict[str, Any]]) -> None:
        for stored in stored_messages:
            message = Message.from_storage_dict(stored)
            previous = self.messages.get(message.id)
            if previous is not None:
                self.messages.pop(previous.id)
                self.offset_index.pop(previous.offset, None)
            occupying_id = self.offset_index.get(message.offset)
            if occupying_id is not None and occupying_id != message.id:
                raise ValidationError("stored message offset is already occupied")
            self._add_message(message)

    def remove_stored_offsets(self, offsets: list[int]) -> None:
        for offset in offsets:
            message_id = self.offset_index.pop(offset, None)
            if message_id is None:
                raise ValidationError(f"stored removal references unknown offset {offset}")
            message = self.messages.pop(message_id)
            if message.idempotency_key is not None:
                self.idempotency.pop(message.idempotency_key, None)

    @classmethod
    def from_storage_dict(
        cls,
        value: dict[str, Any],
        *,
        clock: Clock = utc_now,
        max_message_bytes: int = 262_144,
    ) -> QueueEngine:
        try:
            engine = cls(
                QueueConfig.from_dict(value["config"]),
                clock=clock,
                max_message_bytes=max_message_bytes,
            )
            engine.next_offset = value["next_offset"]
            engine.expired_original_through = value.get("expired_original_through", 0)
            for stored in value["messages"]:
                engine._add_message(Message.from_storage_dict(stored))
            engine.idempotency = {
                key: (entry["fingerprint"], entry["message_id"])
                for key, entry in value.get("idempotency", {}).items()
            }
        except (KeyError, TypeError, ValueError, ValidationError) as exc:
            raise ValidationError(f"invalid stored queue state: {exc}") from exc
        if engine.next_offset <= max(engine.offset_index, default=0):
            raise ValidationError("stored next_offset must exceed all message offsets")
        for message in engine.messages.values():
            if message.queue != engine.config.name or message.offset < 1:
                raise ValidationError("stored message does not belong to this queue")
            has_lease = message.receipt_handle is not None and message.lease_expires_at is not None
            if (message.state is MessageState.IN_FLIGHT) != has_lease:
                raise ValidationError("stored lease fields do not match message state")
            is_terminal = message.state in {MessageState.COMPLETED, MessageState.DEAD}
            if is_terminal != (message.terminal_at is not None):
                raise ValidationError("stored terminal timestamp does not match message state")
        for key, (fingerprint, message_id) in engine.idempotency.items():
            mapped_message = engine.messages.get(message_id)
            if (
                not isinstance(key, str)
                or not isinstance(fingerprint, str)
                or mapped_message is None
                or mapped_message.idempotency_key != key
            ):
                raise ValidationError("stored idempotency mapping is inconsistent")
        return engine

    def enqueue(
        self,
        payload: Any,
        *,
        priority: int = 0,
        delay_seconds: int | None = None,
        idempotency_key: str | None = None,
        replayed_from_offset: int | None = None,
        redriven_from_message_id: str | None = None,
        message_id: str | None = None,
        created_at: datetime | None = None,
    ) -> tuple[Message, bool]:
        payload_bytes = self._canonical_payload(payload)
        self._validate_priority(priority)
        effective_delay = (
            self.config.default_delay_seconds if delay_seconds is None else delay_seconds
        )
        self._bounded("delay_seconds", effective_delay, 0, 604_800)
        self._validate_idempotency_key(idempotency_key)
        fingerprint = self._fingerprint(payload_bytes, priority, effective_delay)

        if idempotency_key is not None and idempotency_key in self.idempotency:
            previous_fingerprint, previous_message_id = self.idempotency[idempotency_key]
            if previous_fingerprint != fingerprint:
                raise IdempotencyConflict("idempotency key was already used with different input")
            return self.messages[previous_message_id], True

        now = (created_at or self.clock()).astimezone(UTC)
        offset = self.next_offset
        self.next_offset += 1
        available_at = now + timedelta(seconds=effective_delay)
        state = MessageState.DELAYED if effective_delay > 0 else MessageState.AVAILABLE
        message = Message(
            id=message_id or f"msg_{secrets.token_hex(16)}",
            queue=self.config.name,
            payload=payload,
            priority=priority,
            offset=offset,
            replayed_from_offset=replayed_from_offset,
            redriven_from_message_id=redriven_from_message_id,
            created_at=now,
            available_at=available_at,
            state=state,
            idempotency_key=idempotency_key,
        )
        self._add_message(message)
        if idempotency_key is not None:
            self.idempotency[idempotency_key] = (fingerprint, message.id)
        return message, False

    def peek_next(self) -> Message | None:
        self.promote_due()
        while self._ready:
            _, _, message_id = self._ready[0]
            message = self.messages.get(message_id)
            if message is None or message.state is not MessageState.AVAILABLE:
                heapq.heappop(self._ready)
                continue
            return message
        return None

    def pop_next_available(self) -> Message | None:
        message = self.peek_next()
        if message is None:
            return None
        heapq.heappop(self._ready)
        return message

    def promote_due(self) -> None:
        now_timestamp = self.clock().timestamp()
        while self._delayed and self._delayed[0][0] <= now_timestamp:
            _, _, message_id = heapq.heappop(self._delayed)
            message = self.messages.get(message_id)
            if message is None or message.state is not MessageState.DELAYED:
                continue
            if message.available_at.timestamp() > now_timestamp:
                self._push_delayed(message)
                continue
            message.state = MessageState.AVAILABLE
            self._push_ready(message)

    def list_messages(
        self,
        *,
        state: MessageState | None = None,
        after_offset: int = 0,
        limit: int = 50,
    ) -> tuple[list[Message], int | None]:
        self.promote_due()
        self._bounded("after_offset", after_offset, 0, 2**63 - 1)
        self._bounded("limit", limit, 1, 100)
        matching = [
            message
            for message in self.messages.values()
            if message.offset > after_offset and (state is None or message.state is state)
        ]
        matching.sort(key=lambda item: item.offset)
        page = matching[:limit]
        next_cursor = page[-1].offset if len(matching) > limit else None
        return page, next_cursor

    def counts(self) -> dict[str, int]:
        self.expire_leases()
        self.promote_due()
        counts = {state.value: 0 for state in MessageState}
        for message in self.messages.values():
            counts[message.state.value] += 1
        return counts

    def lease_next(self, *, visibility_timeout_seconds: int | None = None) -> Message | None:
        self.expire_leases()
        timeout = (
            self.config.default_visibility_timeout_seconds
            if visibility_timeout_seconds is None
            else visibility_timeout_seconds
        )
        self._bounded("visibility_timeout_seconds", timeout, 1, 43_200)
        message = self.pop_next_available()
        if message is None:
            return None
        now = self.clock().astimezone(UTC)
        message.state = MessageState.IN_FLIGHT
        message.delivery_count += 1
        message.receipt_handle = f"rcpt_{secrets.token_hex(16)}"
        message.lease_expires_at = now + timedelta(seconds=timeout)
        return message

    def acknowledge(self, message_id: str, receipt_handle: str) -> Message:
        message = self._leased_message(message_id, receipt_handle)
        now = self.clock().astimezone(UTC)
        message.state = MessageState.COMPLETED
        message.terminal_at = now
        self._clear_lease(message)
        return message

    def reject(
        self, message_id: str, receipt_handle: str, *, retry_delay_seconds: int = 0
    ) -> Message:
        self._bounded("retry_delay_seconds", retry_delay_seconds, 0, 604_800)
        message = self._leased_message(message_id, receipt_handle)
        return self._fail_delivery(message, retry_delay_seconds=retry_delay_seconds)

    def extend_lease(
        self, message_id: str, receipt_handle: str, *, visibility_timeout_seconds: int
    ) -> Message:
        self._bounded("visibility_timeout_seconds", visibility_timeout_seconds, 1, 43_200)
        message = self._leased_message(message_id, receipt_handle)
        message.lease_expires_at = self.clock().astimezone(UTC) + timedelta(
            seconds=visibility_timeout_seconds
        )
        return message

    def expire_leases(self) -> list[Message]:
        now = self.clock().astimezone(UTC)
        expired = [
            message
            for message in self.messages.values()
            if message.state is MessageState.IN_FLIGHT
            and message.lease_expires_at is not None
            and message.lease_expires_at <= now
        ]
        expired.sort(key=lambda item: item.offset)
        for message in expired:
            self._fail_delivery(message, retry_delay_seconds=0)
        return expired

    def redrive(self, message_id: str) -> Message:
        source = self.get_message(message_id)
        if source.state is not MessageState.DEAD:
            raise InvalidState("only dead messages can be redriven")
        return self.enqueue(
            source.payload,
            priority=source.priority,
            delay_seconds=0,
            redriven_from_message_id=source.id,
        )[0]

    def replay(self, from_offset: int, to_offset: int) -> list[Message]:
        self._bounded("from_offset", from_offset, 1, 2**63 - 1)
        self._bounded("to_offset", to_offset, 1, 2**63 - 1)
        if from_offset > to_offset or to_offset - from_offset + 1 > 10_000:
            raise ValidationError("replay range must be ordered and span at most 10000 offsets")
        originals = sorted(
            (
                message
                for message in self.messages.values()
                if from_offset <= message.offset <= to_offset
                and message.replayed_from_offset is None
                and message.redriven_from_message_id is None
            ),
            key=lambda item: item.offset,
        )
        if len(originals) > 1_000:
            raise ValidationError("replay range may create at most 1000 messages")
        original_offsets = [
            message.offset
            for message in self.messages.values()
            if message.replayed_from_offset is None and message.redriven_from_message_id is None
        ]
        if from_offset <= self.expired_original_through or (
            original_offsets
            and from_offset < min(original_offsets)
            and from_offset < self.next_offset
        ):
            raise ReplayRangeExpired("requested history is no longer retained")
        return [
            self.enqueue(
                source.payload,
                priority=source.priority,
                delay_seconds=0,
                replayed_from_offset=source.offset,
            )[0]
            for source in originals
        ]

    def cleanup_retention(self) -> list[int]:
        now = self.clock().astimezone(UTC)
        expired_offsets = sorted(
            message.offset
            for message in self.messages.values()
            if message.terminal_at is not None
            and message.terminal_at + timedelta(
                seconds=self.config.message_retention_seconds
            )
            <= now
        )
        for offset in expired_offsets:
            message_id = self.offset_index.pop(offset)
            message = self.messages.pop(message_id)
            if message.replayed_from_offset is None and message.redriven_from_message_id is None:
                self.expired_original_through = max(self.expired_original_through, message.offset)
            if message.idempotency_key is not None:
                self.idempotency.pop(message.idempotency_key, None)
        return expired_offsets

    def get_message(self, message_id: str) -> Message:
        try:
            return self.messages[message_id]
        except KeyError as exc:
            raise MessageNotFound(f"message {message_id} does not exist") from exc

    def seconds_until_next_transition(self) -> float | None:
        now = self.clock().astimezone(UTC)
        deadlines = [
            message.available_at
            for message in self.messages.values()
            if message.state is MessageState.DELAYED
        ]
        deadlines.extend(
            message.lease_expires_at
            for message in self.messages.values()
            if message.state is MessageState.IN_FLIGHT and message.lease_expires_at is not None
        )
        if not deadlines:
            return None
        return max(0.0, min((deadline - now).total_seconds() for deadline in deadlines))

    def _leased_message(self, message_id: str, receipt_handle: str) -> Message:
        self.expire_leases()
        message = self.get_message(message_id)
        if (
            message.state is not MessageState.IN_FLIGHT
            or message.receipt_handle is None
            or not secrets.compare_digest(message.receipt_handle, receipt_handle)
        ):
            raise InvalidReceiptHandle("receipt handle is stale, expired, or invalid")
        return message

    def _fail_delivery(self, message: Message, *, retry_delay_seconds: int) -> Message:
        now = self.clock().astimezone(UTC)
        self._clear_lease(message)
        if message.delivery_count >= self.config.max_delivery_attempts:
            message.state = MessageState.DEAD
            message.terminal_at = now
            return message
        message.available_at = now + timedelta(seconds=retry_delay_seconds)
        message.state = (
            MessageState.DELAYED if retry_delay_seconds > 0 else MessageState.AVAILABLE
        )
        if message.state is MessageState.DELAYED:
            self._push_delayed(message)
        else:
            self._push_ready(message)
        return message

    @staticmethod
    def _clear_lease(message: Message) -> None:
        message.receipt_handle = None
        message.lease_expires_at = None

    def _add_message(self, message: Message) -> None:
        if message.id in self.messages or message.offset in self.offset_index:
            raise ValidationError("message id and offset must be unique")
        self.messages[message.id] = message
        self.offset_index[message.offset] = message.id
        if message.state is MessageState.DELAYED:
            self._push_delayed(message)
        elif message.state is MessageState.AVAILABLE:
            self._push_ready(message)

    def _push_ready(self, message: Message) -> None:
        priority_key = -message.priority if self.config.priority_enabled else 0
        offset_key = message.offset if self.config.order is QueueOrder.FIFO else -message.offset
        heapq.heappush(self._ready, (priority_key, offset_key, message.id))

    def _push_delayed(self, message: Message) -> None:
        heapq.heappush(
            self._delayed, (message.available_at.timestamp(), message.offset, message.id)
        )

    def _canonical_payload(self, payload: Any) -> bytes:
        try:
            encoded = json.dumps(
                payload,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        except (TypeError, ValueError) as exc:
            raise ValidationError("payload must be valid JSON") from exc
        if len(encoded) > self.max_message_bytes:
            raise ValidationError(f"payload exceeds {self.max_message_bytes} bytes")
        return encoded

    @staticmethod
    def _fingerprint(payload: bytes, priority: int, delay: int) -> str:
        digest = hashlib.sha256()
        digest.update(payload)
        digest.update(b"\0")
        digest.update(str(priority).encode())
        digest.update(b"\0")
        digest.update(str(delay).encode())
        return digest.hexdigest()

    @staticmethod
    def _validate_priority(priority: int) -> None:
        QueueEngine._bounded("priority", priority, -(2**31), 2**31 - 1)

    @staticmethod
    def _validate_idempotency_key(key: str | None) -> None:
        if key is None:
            return
        if not 1 <= len(key) <= 128 or any(ord(char) < 33 or ord(char) > 126 for char in key):
            raise ValidationError("idempotency key must be 1-128 visible ASCII characters")

    @staticmethod
    def _bounded(name: str, value: int, minimum: int, maximum: int) -> None:
        if isinstance(value, bool) or not isinstance(value, int) or not minimum <= value <= maximum:
            raise ValidationError(f"{name} must be an integer from {minimum} through {maximum}")
