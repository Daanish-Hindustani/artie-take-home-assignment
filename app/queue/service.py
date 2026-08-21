"""Async synchronization and long-polling facade for one queue."""

from __future__ import annotations

import asyncio
from contextlib import suppress
from typing import Any

from app.queue.engine import QueueEngine
from app.queue.models import Message, MessageState


class AsyncQueue:
    def __init__(self, engine: QueueEngine) -> None:
        self.engine = engine
        self.condition = asyncio.Condition()

    async def publish(self, payload: Any, **kwargs: Any) -> tuple[Message, bool]:
        async with self.condition:
            result = self.engine.enqueue(payload, **kwargs)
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
                message = self.engine.lease_next(
                    visibility_timeout_seconds=visibility_timeout_seconds
                )
                if message is not None:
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
            message = self.engine.acknowledge(message_id, receipt_handle)
            self.condition.notify_all()
            return message

    async def reject(
        self, message_id: str, receipt_handle: str, *, retry_delay_seconds: int = 0
    ) -> Message:
        async with self.condition:
            message = self.engine.reject(
                message_id, receipt_handle, retry_delay_seconds=retry_delay_seconds
            )
            self.condition.notify_all()
            return message

    async def extend_lease(
        self, message_id: str, receipt_handle: str, *, visibility_timeout_seconds: int
    ) -> Message:
        async with self.condition:
            return self.engine.extend_lease(
                message_id,
                receipt_handle,
                visibility_timeout_seconds=visibility_timeout_seconds,
            )

    async def redrive(self, message_id: str) -> Message:
        async with self.condition:
            message = self.engine.redrive(message_id)
            self.condition.notify_all()
            return message

    async def replay(self, from_offset: int, to_offset: int) -> list[Message]:
        async with self.condition:
            messages = self.engine.replay(from_offset, to_offset)
            if messages:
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
            return self.engine.list_messages(state=state, after_offset=after_offset, limit=limit)

    async def counts(self) -> dict[str, int]:
        async with self.condition:
            return self.engine.counts()
