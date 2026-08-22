"""Lease-expiry and retention scheduler."""

from __future__ import annotations

import asyncio
import logging
from contextlib import suppress

from app.storage.manager import QueueManager

logger = logging.getLogger(__name__)


class Scheduler:
    def __init__(self, manager: QueueManager, *, interval_seconds: float = 0.25) -> None:
        self.manager = manager
        self.interval_seconds = interval_seconds
        self.error: BaseException | None = None
        self._stop = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="queue-maintenance")

    async def close(self) -> None:
        self._stop.set()
        if self._task is not None:
            self._task.cancel()
            with suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    async def _run(self) -> None:
        while not self._stop.is_set():
            try:
                for queue in list(self.manager.queues.values()):
                    await queue.run_maintenance()
            except BaseException as exc:
                if isinstance(exc, asyncio.CancelledError):
                    raise
                self.error = exc
                logger.exception("queue maintenance failed")
                return
            with suppress(TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=self.interval_seconds)
