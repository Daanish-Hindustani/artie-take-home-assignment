"""Queue registry, durable creation, and startup recovery."""

from __future__ import annotations

import asyncio
import os
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any

from app.queue.engine import QueueEngine, utc_now
from app.queue.errors import QueueError
from app.queue.models import QueueConfig
from app.queue.service import AsyncQueue
from app.storage.lock import ProcessLock
from app.storage.wal import QueueJournal, WalCorruption, recover_frames


class QueueNotFound(QueueError):
    code = "queue_not_found"


class QueueConflict(QueueError):
    code = "queue_conflict"


class QueueManager:
    def __init__(
        self,
        data_dir: Path,
        *,
        clock: Callable[[], datetime] = utc_now,
        max_message_bytes: int = 262_144,
    ) -> None:
        self.data_dir = data_dir
        self.queues_dir = data_dir / "queues"
        self.clock = clock
        self.max_message_bytes = max_message_bytes
        self.queues: dict[str, AsyncQueue] = {}
        self._lock = asyncio.Lock()
        self._process_lock = ProcessLock(data_dir / "server.lock")
        self.started = False

    async def start(self) -> None:
        if self.started:
            return
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self._process_lock.acquire()
        try:
            self.queues_dir.mkdir(parents=True, exist_ok=True)
            await asyncio.to_thread(_fsync_directory, self.data_dir)
            for queue_dir in sorted(self.queues_dir.iterdir()):
                if not queue_dir.is_dir():
                    continue
                wal_path = queue_dir / "queue.wal"
                events = await asyncio.to_thread(recover_frames, wal_path)
                if not events:
                    raise WalCorruption(f"queue WAL is empty: {wal_path}")
                engine: QueueEngine | None = None
                for event in events:
                    try:
                        if event["type"] == "QUEUE_CREATED":
                            if engine is not None:
                                raise WalCorruption("QUEUE_CREATED must be the first event")
                            engine = QueueEngine(
                                QueueConfig.from_dict(event["data"]["config"]),
                                clock=self.clock,
                                max_message_bytes=self.max_message_bytes,
                            )
                        else:
                            if engine is None:
                                raise WalCorruption("first WAL event must create the queue")
                            _apply_event(engine, event["data"])
                    except (KeyError, TypeError, ValueError, QueueError) as exc:
                        raise WalCorruption(
                            f"invalid queue state at event {event['sequence']}: {wal_path}"
                        ) from exc
                assert engine is not None
                if engine.config.name != queue_dir.name:
                    raise WalCorruption(f"queue name does not match directory: {queue_dir}")
                journal = QueueJournal(wal_path, sequence=events[-1]["sequence"])
                queue = AsyncQueue(engine, journal=journal)
                self.queues[engine.config.name] = queue
                await queue.run_maintenance()
            self.started = True
        except BaseException:
            self._process_lock.release()
            raise

    async def close(self) -> None:
        self.started = False
        self.queues.clear()
        self._process_lock.release()

    async def create_queue(self, config: QueueConfig) -> tuple[AsyncQueue, bool]:
        async with self._lock:
            existing = self.queues.get(config.name)
            if existing is not None:
                if existing.engine.config != config:
                    raise QueueConflict(f"queue {config.name} already has different configuration")
                return existing, False
            queue_dir = self.queues_dir / config.name
            queue_dir.mkdir(mode=0o750)
            wal_path = queue_dir / "queue.wal"
            wal_path.touch(mode=0o640)
            await asyncio.to_thread(_fsync_directory, queue_dir)
            await asyncio.to_thread(_fsync_directory, self.queues_dir)
            engine = QueueEngine(
                config, clock=self.clock, max_message_bytes=self.max_message_bytes
            )
            journal = QueueJournal(wal_path)
            try:
                await journal.append("QUEUE_CREATED", {"config": config.to_dict()})
            except BaseException:
                # The incomplete directory is deliberately left for forensic inspection.
                raise
            queue = AsyncQueue(engine, journal=journal)
            self.queues[config.name] = queue
            return queue, True

    def get_queue(self, name: str) -> AsyncQueue:
        try:
            return self.queues[name]
        except KeyError as exc:
            raise QueueNotFound(f"queue {name} does not exist") from exc

    async def list_queues(self) -> list[dict[str, Any]]:
        result = []
        for name in sorted(self.queues):
            queue = self.queues[name]
            result.append(
                {"config": queue.engine.config.to_dict(), "counts": await queue.counts()}
            )
        return result


def _fsync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _apply_event(engine: QueueEngine, data: dict[str, Any]) -> None:
    messages = data.get("messages", [])
    removed_offsets = data.get("removed_offsets", [])
    next_offset = data["next_offset"]
    expired_original_offsets = data.get("expired_original_offsets", [])
    idempotency = data.get("idempotency", {})
    if not isinstance(messages, list) or not isinstance(removed_offsets, list):
        raise QueueError("invalid WAL delta collections")
    engine.apply_stored_messages(messages)
    engine.remove_stored_offsets(removed_offsets)
    engine.next_offset = next_offset
    engine.expired_original_offsets.update(expired_original_offsets)
    for key, entry in idempotency.items():
        engine.idempotency[key] = (entry["fingerprint"], entry["message_id"])
    # Validate the complete reconstructed state after every event.
    QueueEngine.from_storage_dict(
        engine.storage_dict(), clock=engine.clock, max_message_bytes=engine.max_message_bytes
    )
