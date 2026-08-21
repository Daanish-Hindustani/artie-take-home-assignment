from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from app.queue.engine import QueueEngine
from app.queue.errors import IdempotencyConflict, ValidationError
from app.queue.models import MessageState, QueueConfig, QueueOrder


class FakeClock:
    def __init__(self) -> None:
        self.now = datetime(2026, 8, 21, tzinfo=UTC)

    def __call__(self) -> datetime:
        return self.now

    def advance(self, seconds: int) -> None:
        self.now += timedelta(seconds=seconds)


def engine(
    order: QueueOrder = QueueOrder.FIFO,
    *,
    priority: bool = False,
    clock: FakeClock | None = None,
    max_message_bytes: int = 262_144,
) -> QueueEngine:
    return QueueEngine(
        QueueConfig(name="jobs", order=order, priority_enabled=priority),
        clock=clock or FakeClock(),
        max_message_bytes=max_message_bytes,
    )


@pytest.mark.parametrize(
    ("order", "expected"),
    [(QueueOrder.FIFO, [1, 2, 3]), (QueueOrder.LIFO, [3, 2, 1])],
)
def test_fifo_and_lifo(order: QueueOrder, expected: list[int]) -> None:
    queue = engine(order)
    for value in [1, 2, 3]:
        queue.enqueue({"value": value})

    actual = []
    while message := queue.pop_next_available():
        message.state = MessageState.IN_FLIGHT
        actual.append(message.payload["value"])

    assert actual == expected


@pytest.mark.parametrize(
    ("order", "expected"),
    [
        (QueueOrder.FIFO, ["high-old", "high-new", "low"]),
        (QueueOrder.LIFO, ["high-new", "high-old", "low"]),
    ],
)
def test_priority_then_queue_order(order: QueueOrder, expected: list[str]) -> None:
    queue = engine(order, priority=True)
    queue.enqueue("low", priority=-5)
    queue.enqueue("high-old", priority=10)
    queue.enqueue("high-new", priority=10)

    actual = []
    while message := queue.pop_next_available():
        message.state = MessageState.IN_FLIGHT
        actual.append(message.payload)

    assert actual == expected


def test_priority_is_ignored_when_disabled() -> None:
    queue = engine(priority=False)
    queue.enqueue("first", priority=-100)
    queue.enqueue("second", priority=100)
    assert queue.peek_next().payload == "first"  # type: ignore[union-attr]


def test_delayed_message_does_not_block_then_joins_normal_order() -> None:
    clock = FakeClock()
    queue = engine(clock=clock)
    delayed, _ = queue.enqueue("old-delayed", delay_seconds=10)
    queue.enqueue("new-ready")

    assert queue.peek_next().payload == "new-ready"  # type: ignore[union-attr]
    queue.pop_next_available().state = MessageState.IN_FLIGHT  # type: ignore[union-attr]
    assert queue.peek_next() is None

    clock.advance(10)
    assert queue.peek_next() is delayed
    assert delayed.state is MessageState.AVAILABLE


def test_offsets_are_monotonic_and_listing_is_always_ascending() -> None:
    queue = engine(QueueOrder.LIFO)
    created = [queue.enqueue(index)[0] for index in range(4)]
    page, cursor = queue.list_messages(after_offset=1, limit=2)
    assert [message.offset for message in created] == [1, 2, 3, 4]
    assert [message.offset for message in page] == [2, 3]
    assert cursor == 3


def test_idempotency_uses_canonical_json_and_effective_options() -> None:
    queue = engine()
    first, replayed = queue.enqueue({"b": 2, "a": 1}, idempotency_key="request-1")
    second, replayed_again = queue.enqueue({"a": 1, "b": 2}, idempotency_key="request-1")

    assert not replayed
    assert replayed_again
    assert second is first
    assert queue.next_offset == 2

    with pytest.raises(IdempotencyConflict):
        queue.enqueue({"a": 2, "b": 2}, idempotency_key="request-1")


@pytest.mark.parametrize(
    "value",
    [float("nan"), {"bad": object()}, {"bad": float("inf")}],
)
def test_payload_must_be_strict_json(value: Any) -> None:
    with pytest.raises(ValidationError):
        engine().enqueue(value)


def test_payload_size_is_measured_after_canonical_utf8_encoding() -> None:
    queue = engine(max_message_bytes=8)
    queue.enqueue("é")
    with pytest.raises(ValidationError, match="exceeds"):
        queue.enqueue("abcdefgh")


@pytest.mark.parametrize("name", ["", ".", "../jobs", "jobs/other", " jobs"])
def test_unsafe_queue_names_are_rejected(name: str) -> None:
    with pytest.raises(ValidationError):
        QueueConfig(name=name, order=QueueOrder.FIFO, priority_enabled=False)


def test_counts_promote_due_messages() -> None:
    clock = FakeClock()
    queue = engine(clock=clock)
    queue.enqueue("later", delay_seconds=1)
    assert queue.counts()["delayed"] == 1
    clock.advance(1)
    assert queue.counts()["available"] == 1

