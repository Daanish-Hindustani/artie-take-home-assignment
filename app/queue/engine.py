"""Queue-local in-memory indexes and ordering rules."""

from __future__ import annotations

import hashlib
import heapq
import json
import secrets
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

from app.queue.errors import IdempotencyConflict, ValidationError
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
        self._ready: list[tuple[int, int, str]] = []
        self._delayed: list[tuple[float, int, str]] = []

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
        self.promote_due()
        counts = {state.value: 0 for state in MessageState}
        for message in self.messages.values():
            counts[message.state.value] += 1
        return counts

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

