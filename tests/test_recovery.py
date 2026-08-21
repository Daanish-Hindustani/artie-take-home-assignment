from __future__ import annotations

from pathlib import Path

import pytest

from app.queue.errors import InvalidReceiptHandle
from app.queue.models import MessageState, QueueConfig, QueueOrder
from app.storage.lock import DataDirectoryLocked
from app.storage.manager import QueueManager
from tests.test_ordering import FakeClock


def config(**overrides: object) -> QueueConfig:
    values: dict[str, object] = {
        "name": "jobs",
        "order": QueueOrder.FIFO,
        "priority_enabled": True,
        "message_retention_seconds": 60,
    }
    values.update(overrides)
    return QueueConfig(**values)  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_enqueued_and_acknowledged_state_survives_restart(tmp_path: Path) -> None:
    manager = QueueManager(tmp_path)
    await manager.start()
    queue, _ = await manager.create_queue(config())
    first, _ = await queue.publish("first")
    second, _ = await queue.publish("second")
    leased = await queue.receive()
    assert leased is first
    await queue.acknowledge(first.id, first.receipt_handle or "")
    await manager.close()

    recovered = QueueManager(tmp_path)
    await recovered.start()
    queue = recovered.get_queue("jobs")
    messages, _ = await queue.list_messages()
    assert [(message.payload, message.state) for message in messages] == [
        ("first", MessageState.COMPLETED),
        ("second", MessageState.AVAILABLE),
    ]
    assert (await queue.receive()).id == second.id  # type: ignore[union-attr]
    await recovered.close()


@pytest.mark.asyncio
async def test_unexpired_lease_and_receipt_survive_restart(tmp_path: Path) -> None:
    clock = FakeClock()
    manager = QueueManager(tmp_path, clock=clock)
    await manager.start()
    queue, _ = await manager.create_queue(config())
    message, _ = await queue.publish("work")
    await queue.receive(visibility_timeout_seconds=30)
    receipt = message.receipt_handle
    await manager.close()

    recovered = QueueManager(tmp_path, clock=clock)
    await recovered.start()
    queue = recovered.get_queue("jobs")
    assert await queue.receive() is None
    await queue.acknowledge(message.id, receipt or "")
    await recovered.close()


@pytest.mark.asyncio
async def test_expired_lease_is_redelivered_after_restart(tmp_path: Path) -> None:
    clock = FakeClock()
    manager = QueueManager(tmp_path, clock=clock)
    await manager.start()
    queue, _ = await manager.create_queue(config())
    message, _ = await queue.publish("work")
    await queue.receive(visibility_timeout_seconds=1)
    old_receipt = message.receipt_handle
    await manager.close()
    clock.advance(1)

    recovered = QueueManager(tmp_path, clock=clock)
    await recovered.start()
    queue = recovered.get_queue("jobs")
    redelivered = await queue.receive()
    assert redelivered is not None
    assert redelivered.delivery_count == 2
    assert redelivered.receipt_handle != old_receipt
    with pytest.raises(InvalidReceiptHandle):
        await queue.acknowledge(message.id, old_receipt or "")
    await recovered.close()


@pytest.mark.asyncio
async def test_idempotency_mapping_and_offsets_survive_restart(tmp_path: Path) -> None:
    manager = QueueManager(tmp_path)
    await manager.start()
    queue, _ = await manager.create_queue(config())
    original, _ = await queue.publish({"a": 1}, idempotency_key="same")
    await manager.close()

    recovered = QueueManager(tmp_path)
    await recovered.start()
    queue = recovered.get_queue("jobs")
    duplicate, replayed = await queue.publish({"a": 1}, idempotency_key="same")
    next_message, _ = await queue.publish({"a": 2})
    assert replayed
    assert duplicate.id == original.id
    assert next_message.offset == 2
    await recovered.close()


@pytest.mark.asyncio
async def test_enqueue_wal_frames_do_not_grow_with_queue_size(tmp_path: Path) -> None:
    manager = QueueManager(tmp_path)
    await manager.start()
    queue, _ = await manager.create_queue(config())
    wal = tmp_path / "queues" / "jobs" / "queue.wal"
    sizes = [wal.stat().st_size]
    for index in range(20):
        await queue.publish({"index": index, "payload": "x" * 100})
        sizes.append(wal.stat().st_size)
    frame_sizes = [right - left for left, right in zip(sizes[:-1], sizes[1:], strict=True)]
    assert max(frame_sizes) - min(frame_sizes) < 32
    await manager.close()


@pytest.mark.asyncio
async def test_atomic_replay_and_redrive_survive_restart(tmp_path: Path) -> None:
    manager = QueueManager(tmp_path)
    await manager.start()
    queue, _ = await manager.create_queue(config(max_delivery_attempts=1))
    source, _ = await queue.publish("one")
    await queue.publish("two")
    await queue.receive()
    await queue.reject(source.id, source.receipt_handle or "")
    redriven = await queue.redrive(source.id)
    copies = await queue.replay(1, 2)
    await manager.close()

    recovered = QueueManager(tmp_path)
    await recovered.start()
    queue = recovered.get_queue("jobs")
    messages, _ = await queue.list_messages(limit=100)
    assert len(messages) == 5
    assert queue.engine.get_message(redriven.id).redriven_from_message_id == source.id
    assert [queue.engine.get_message(copy.id).replayed_from_offset for copy in copies] == [1, 2]
    await recovered.close()


@pytest.mark.asyncio
async def test_retention_cleanup_is_durable(tmp_path: Path) -> None:
    clock = FakeClock()
    manager = QueueManager(tmp_path, clock=clock)
    await manager.start()
    queue, _ = await manager.create_queue(config())
    message, _ = await queue.publish("done", idempotency_key="once")
    await queue.receive()
    await queue.acknowledge(message.id, message.receipt_handle or "")
    clock.advance(60)
    assert (await queue.counts())["completed"] == 0
    await manager.close()

    recovered = QueueManager(tmp_path, clock=clock)
    await recovered.start()
    queue = recovered.get_queue("jobs")
    replacement, duplicate = await queue.publish("new", idempotency_key="once")
    assert not duplicate
    assert replacement.offset == 2
    await recovered.close()


@pytest.mark.asyncio
async def test_second_manager_cannot_open_same_data_directory(tmp_path: Path) -> None:
    first = QueueManager(tmp_path)
    second = QueueManager(tmp_path)
    await first.start()
    with pytest.raises(DataDirectoryLocked):
        await second.start()
    await first.close()


class FailingJournal:
    async def append(self, event_type: str, data: dict[str, object]) -> None:
        raise OSError("disk full")


@pytest.mark.asyncio
async def test_failed_durable_write_leaves_memory_unchanged() -> None:
    from app.queue.engine import QueueEngine
    from app.queue.service import AsyncQueue

    queue = AsyncQueue(QueueEngine(config()), journal=FailingJournal())
    with pytest.raises(OSError, match="disk full"):
        await queue.publish("lost")
    assert queue.engine.messages == {}
    assert queue.engine.next_offset == 1
