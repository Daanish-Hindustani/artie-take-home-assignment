"""Async synchronization and long-polling facade for one queue."""

from __future__ import annotations

import asyncio
from contextlib import suppress
from typing import Any, Protocol

from app.queue.engine import QueueEngine
from app.queue.models import Message, MessageState


class Journal(Protocol):
    async def append(self, event_type: str, data: dict[str, Any]) -> None: ...


class AsyncQueue:
    def __init__(self, engine: QueueEngine, *, journal: Journal | None = None) -> None:
        self.engine = engine
        self.journal = journal
        self.condition = asyncio.Condition()

    async def publish(self, payload: Any, **kwargs: Any) -> tuple[Message, bool]:
        async with self.condition:
            snapshot = self.engine.storage_dict()
            result = self.engine.enqueue(payload, **kwargs)
            if result[1]:
                return result
            await self._commit_or_restore(
                "MESSAGE_ENQUEUED", snapshot, self._changed_messages_data([result[0]])
            )
            self.condition.notify_all()
            return result

    async def receive(
        self,
        *,
        visibility_timeout_seconds: int | None = None,
        wait_timeout_seconds: int = 0,
    ) -> Message | None:
        QueueEngine._bounded("wait_timeout_seconds", wait_timeout_seconds, 0, 30)
        loop = asyncio.get_running_loop()
        deadline = loop.time() + wait_timeout_seconds
        async with self.condition:
            while True:
                await self._maintenance_locked()
                snapshot = self.engine.storage_dict()
                message = self.engine.lease_next(
                    visibility_timeout_seconds=visibility_timeout_seconds
                )
                if message is not None:
                    await self._commit_or_restore(
                        "MESSAGE_LEASED", snapshot, self._changed_messages_data([message])
                    )
                    return message
                remaining = deadline - loop.time()
                if remaining <= 0:
                    return None
                transition = self.engine.seconds_until_next_transition()
                timeout = remaining if transition is None else min(remaining, transition)
                with suppress(TimeoutError):
                    await asyncio.wait_for(self.condition.wait(), timeout=max(timeout, 0.001))

    async def acknowledge(self, message_id: str, receipt_handle: str) -> Message:
        async with self.condition:
            await self._maintenance_locked()
            snapshot = self.engine.storage_dict()
            message = self.engine.acknowledge(message_id, receipt_handle)
            await self._commit_or_restore(
                "MESSAGE_ACKED", snapshot, self._changed_messages_data([message])
            )
            self.condition.notify_all()
            return message

    async def reject(
        self, message_id: str, receipt_handle: str, *, retry_delay_seconds: int = 0
    ) -> Message:
        async with self.condition:
            await self._maintenance_locked()
            snapshot = self.engine.storage_dict()
            message = self.engine.reject(
                message_id, receipt_handle, retry_delay_seconds=retry_delay_seconds
            )
            event_type = (
                "MESSAGE_DEAD" if message.state is MessageState.DEAD else "MESSAGE_NACKED"
            )
            await self._commit_or_restore(
                event_type, snapshot, self._changed_messages_data([message])
            )
            self.condition.notify_all()
            return message

    async def extend_lease(
        self, message_id: str, receipt_handle: str, *, visibility_timeout_seconds: int
    ) -> Message:
        async with self.condition:
            await self._maintenance_locked()
            snapshot = self.engine.storage_dict()
            message = self.engine.extend_lease(
                message_id,
                receipt_handle,
                visibility_timeout_seconds=visibility_timeout_seconds,
            )
            await self._commit_or_restore(
                "LEASE_EXTENDED", snapshot, self._changed_messages_data([message])
            )
            return message

    async def redrive(self, message_id: str) -> Message:
        async with self.condition:
            snapshot = self.engine.storage_dict()
            message = self.engine.redrive(message_id)
            await self._commit_or_restore(
                "MESSAGE_REDRIVEN", snapshot, self._changed_messages_data([message])
            )
            self.condition.notify_all()
            return message

    async def replay(self, from_offset: int, to_offset: int) -> list[Message]:
        async with self.condition:
            snapshot = self.engine.storage_dict()
            messages = self.engine.replay(from_offset, to_offset)
            if messages:
                await self._commit_or_restore(
                    "MESSAGES_REPLAYED", snapshot, self._changed_messages_data(messages)
                )
                self.condition.notify_all()
            return messages

    async def list_messages(
        self,
        *,
        state: MessageState | None = None,
        after_offset: int = 0,
        limit: int = 50,
    ) -> tuple[list[Message], int | None]:
        async with self.condition:
            await self._maintenance_locked()
            return self.engine.list_messages(state=state, after_offset=after_offset, limit=limit)

    async def counts(self) -> dict[str, int]:
        async with self.condition:
            await self._maintenance_locked()
            return self.engine.counts()

    async def run_maintenance(self) -> None:
        async with self.condition:
            await self._maintenance_locked()

    async def _maintenance_locked(self) -> None:
        snapshot = self.engine.storage_dict()
        expired = self.engine.expire_leases()
        if expired:
            event_type = (
                "MESSAGE_DEAD"
                if any(message.state is MessageState.DEAD for message in expired)
                else "LEASE_EXPIRED"
            )
            await self._commit_or_restore(
                event_type, snapshot, self._changed_messages_data(expired)
            )
            snapshot = self.engine.storage_dict()
            self.condition.notify_all()
        removed = self.engine.cleanup_retention()
        if removed:
            await self._commit_or_restore(
                "MESSAGE_RETENTION_EXPIRED",
                snapshot,
                {
                    "messages": [],
                    "removed_offsets": removed,
                    "next_offset": self.engine.next_offset,
                    "expired_original_offsets": [
                        offset
                        for offset in removed
                        if offset in self.engine.expired_original_offsets
                    ],
                },
            )

    async def _commit_or_restore(
        self, event_type: str, snapshot: dict[str, Any], data: dict[str, Any]
    ) -> None:
        if self.journal is None:
            return
        try:
            await self.journal.append(event_type, data)
        except BaseException:
            self.engine = QueueEngine.from_storage_dict(
                snapshot,
                clock=self.engine.clock,
                max_message_bytes=self.engine.max_message_bytes,
            )
            raise

    def _changed_messages_data(self, messages: list[Message]) -> dict[str, Any]:
        idempotency: dict[str, dict[str, str]] = {}
        for message in messages:
            if message.idempotency_key is not None:
                fingerprint, message_id = self.engine.idempotency[message.idempotency_key]
                idempotency[message.idempotency_key] = {
                    "fingerprint": fingerprint,
                    "message_id": message_id,
                }
        return {
            "messages": [message.storage_dict() for message in messages],
            "removed_offsets": [],
            "next_offset": self.engine.next_offset,
            "expired_original_offsets": [],
            "idempotency": idempotency,
        }
