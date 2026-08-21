from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

import pytest

from app.queue.engine import QueueEngine
from app.queue.errors import InvalidReceiptHandle, InvalidState, ReplayRangeExpired
from app.queue.models import MessageState, QueueConfig, QueueOrder
from app.queue.service import AsyncQueue
from tests.test_ordering import FakeClock


def lifecycle_queue(*, attempts: int = 3, clock: FakeClock | None = None) -> QueueEngine:
    return QueueEngine(
        QueueConfig(
            name="jobs",
            order=QueueOrder.FIFO,
            priority_enabled=True,
            max_delivery_attempts=attempts,
        ),
        clock=clock or FakeClock(),
    )


def test_acknowledge_requires_the_current_receipt() -> None:
    queue = lifecycle_queue()
    message, _ = queue.enqueue("work")
    leased = queue.lease_next()
    assert leased is message
    receipt = leased.receipt_handle
    assert receipt is not None

    with pytest.raises(InvalidReceiptHandle):
        queue.acknowledge(message.id, "rcpt_wrong")

    queue.acknowledge(message.id, receipt)
    assert message.state is MessageState.COMPLETED
    assert message.receipt_handle is None
    with pytest.raises(InvalidReceiptHandle):
        queue.acknowledge(message.id, receipt)


def test_nack_can_delay_a_retry_without_incrementing_until_redelivery() -> None:
    clock = FakeClock()
    queue = lifecycle_queue(clock=clock)
    message, _ = queue.enqueue("work")
    queue.lease_next(visibility_timeout_seconds=10)
    receipt = message.receipt_handle
    assert receipt is not None

    queue.reject(message.id, receipt, retry_delay_seconds=5)
    assert message.state is MessageState.DELAYED
    assert message.delivery_count == 1
    clock.advance(5)
    queue.lease_next()
    assert message.delivery_count == 2


def test_exact_attempt_limit_moves_failed_message_to_dead() -> None:
    queue = lifecycle_queue(attempts=2)
    message, _ = queue.enqueue("work")
    for expected_attempt in [1, 2]:
        queue.lease_next()
        assert message.delivery_count == expected_attempt
        receipt = message.receipt_handle
        assert receipt is not None
        queue.reject(message.id, receipt)

    assert message.state is MessageState.DEAD
    assert queue.lease_next() is None


def test_expired_receipt_cannot_ack_a_redelivery() -> None:
    clock = FakeClock()
    queue = lifecycle_queue(clock=clock)
    message, _ = queue.enqueue("work")
    queue.lease_next(visibility_timeout_seconds=1)
    old_receipt = message.receipt_handle
    clock.advance(1)
    queue.lease_next()
    assert old_receipt != message.receipt_handle
    with pytest.raises(InvalidReceiptHandle):
        queue.acknowledge(message.id, old_receipt or "")


def test_lease_extension_is_measured_from_extension_time() -> None:
    clock = FakeClock()
    queue = lifecycle_queue(clock=clock)
    message, _ = queue.enqueue("work")
    queue.lease_next(visibility_timeout_seconds=10)
    receipt = message.receipt_handle
    clock.advance(4)
    queue.extend_lease(message.id, receipt or "", visibility_timeout_seconds=20)
    assert message.lease_expires_at == clock.now + timedelta(seconds=20)
    assert message.delivery_count == 1


def test_dead_message_redrive_creates_new_lineage_and_offset() -> None:
    queue = lifecycle_queue(attempts=1)
    source, _ = queue.enqueue({"task": 1}, priority=9)
    queue.lease_next()
    queue.reject(source.id, source.receipt_handle or "")

    copy = queue.redrive(source.id)
    assert source.state is MessageState.DEAD
    assert copy.id != source.id
    assert copy.offset == 2
    assert copy.redriven_from_message_id == source.id
    assert copy.payload == source.payload
    with pytest.raises(InvalidState):
        queue.redrive(copy.id)


def test_replay_copies_only_original_messages() -> None:
    queue = lifecycle_queue()
    first, _ = queue.enqueue("one")
    queue.enqueue("two")
    copies = queue.replay(1, 2)
    recursive = queue.replay(3, 4)

    assert [copy.replayed_from_offset for copy in copies] == [1, 2]
    assert recursive == []
    assert first.replayed_from_offset is None


def test_retention_starts_only_after_terminal_state() -> None:
    clock = FakeClock()
    queue = QueueEngine(
        QueueConfig(
            name="jobs",
            order=QueueOrder.FIFO,
            priority_enabled=False,
            message_retention_seconds=60,
        ),
        clock=clock,
    )
    active, _ = queue.enqueue("active", idempotency_key="active-key")
    completed, _ = queue.enqueue("done", idempotency_key="done-key")
    queue.lease_next()
    queue.acknowledge(active.id, active.receipt_handle or "")
    queue.lease_next()
    queue.acknowledge(completed.id, completed.receipt_handle or "")
    clock.advance(60)

    assert queue.cleanup_retention() == [1, 2]
    assert queue.idempotency == {}

    with pytest.raises(ReplayRangeExpired, match="no longer retained"):
        queue.replay(1, 1)


def test_active_messages_do_not_expire() -> None:
    clock = FakeClock()
    queue = QueueEngine(
        QueueConfig(
            name="jobs",
            order=QueueOrder.FIFO,
            priority_enabled=False,
            message_retention_seconds=60,
        ),
        clock=clock,
    )
    active, _ = queue.enqueue("active")
    clock.advance(600)
    assert queue.cleanup_retention() == []
    assert queue.get_message(active.id) is active


def test_out_of_order_retention_does_not_expire_an_older_active_original() -> None:
    clock = FakeClock()
    queue = QueueEngine(
        QueueConfig(
            name="jobs",
            order=QueueOrder.FIFO,
            priority_enabled=True,
            message_retention_seconds=60,
        ),
        clock=clock,
    )
    older, _ = queue.enqueue("older-active", priority=0)
    newer, _ = queue.enqueue("newer-completed", priority=10)
    queue.lease_next()
    queue.acknowledge(newer.id, newer.receipt_handle or "")
    clock.advance(60)
    assert queue.cleanup_retention() == [newer.offset]
    copies = queue.replay(older.offset, older.offset)
    assert [copy.replayed_from_offset for copy in copies] == [older.offset]
    with pytest.raises(ReplayRangeExpired):
        queue.replay(newer.offset, newer.offset)


@pytest.mark.asyncio
async def test_concurrent_consumers_never_share_a_lease() -> None:
    service = AsyncQueue(lifecycle_queue())
    for index in range(100):
        await service.publish(index)

    received = await asyncio.gather(*(service.receive() for _ in range(100)))
    ids = [message.id for message in received if message is not None]
    assert len(ids) == 100
    assert len(set(ids)) == 100


@pytest.mark.asyncio
async def test_long_poll_wakes_for_publish() -> None:
    service = AsyncQueue(lifecycle_queue())
    waiting = asyncio.create_task(service.receive(wait_timeout_seconds=1))
    await asyncio.sleep(0)
    published, _ = await service.publish("arrived")
    assert await waiting is published


@pytest.mark.asyncio
async def test_long_poll_wakes_when_delay_becomes_eligible() -> None:
    def real_clock() -> datetime:
        return datetime.now(UTC)

    service = AsyncQueue(lifecycle_queue(clock=real_clock))  # type: ignore[arg-type]
    published, _ = await service.publish("later", delay_seconds=1)
    received = await service.receive(wait_timeout_seconds=2)
    assert received is published


@pytest.mark.asyncio
async def test_ack_at_or_after_expiry_deterministically_loses_to_expiration() -> None:
    clock = FakeClock()
    service = AsyncQueue(lifecycle_queue(clock=clock))
    message, _ = await service.publish("work")
    await service.receive(visibility_timeout_seconds=1)
    receipt = message.receipt_handle or ""
    clock.advance(1)

    results = await asyncio.gather(
        service.acknowledge(message.id, receipt), service.receive(), return_exceptions=True
    )
    assert any(isinstance(result, InvalidReceiptHandle) for result in results)
    assert service.engine.get_message(message.id).state is MessageState.IN_FLIGHT
    assert service.engine.get_message(message.id).delivery_count == 2


class BlockingJournal:
    def __init__(self) -> None:
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    async def append(self, event_type: str, data: dict[str, object]) -> None:
        self.started.set()
        await self.release.wait()


@pytest.mark.asyncio
async def test_slow_disk_write_does_not_block_an_unrelated_queue() -> None:
    journal = BlockingJournal()
    slow = AsyncQueue(lifecycle_queue(), journal=journal)
    fast = AsyncQueue(
        QueueEngine(
            QueueConfig(name="fast", order=QueueOrder.FIFO, priority_enabled=False)
        )
    )

    slow_publish = asyncio.create_task(slow.publish("slow"))
    await journal.started.wait()
    fast_message, _ = await asyncio.wait_for(fast.publish("fast"), timeout=0.1)
    assert fast_message.payload == "fast"
    journal.release.set()
    await slow_publish
