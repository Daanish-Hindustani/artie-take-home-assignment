"""Core immutable configuration and message models."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any

from app.queue.errors import ValidationError

QUEUE_NAME_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")


class QueueOrder(StrEnum):
    FIFO = "fifo"
    LIFO = "lifo"


class MessageState(StrEnum):
    DELAYED = "delayed"
    AVAILABLE = "available"
    IN_FLIGHT = "in_flight"
    COMPLETED = "completed"
    DEAD = "dead"


@dataclass(frozen=True, slots=True)
class QueueConfig:
    name: str
    order: QueueOrder
    priority_enabled: bool
    default_delay_seconds: int = 0
    default_visibility_timeout_seconds: int = 30
    max_delivery_attempts: int = 5
    message_retention_seconds: int = 604_800

    def __post_init__(self) -> None:
        if not QUEUE_NAME_PATTERN.fullmatch(self.name):
            raise ValidationError("queue name must match ^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")
        self._bounded("default_delay_seconds", self.default_delay_seconds, 0, 604_800)
        self._bounded(
            "default_visibility_timeout_seconds",
            self.default_visibility_timeout_seconds,
            1,
            43_200,
        )
        self._bounded("max_delivery_attempts", self.max_delivery_attempts, 1, 100)
        self._bounded(
            "message_retention_seconds", self.message_retention_seconds, 60, 2_592_000
        )

    @staticmethod
    def _bounded(name: str, value: int, minimum: int, maximum: int) -> None:
        if isinstance(value, bool) or not isinstance(value, int) or not minimum <= value <= maximum:
            raise ValidationError(f"{name} must be an integer from {minimum} through {maximum}")

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "order": self.order.value,
            "priority_enabled": self.priority_enabled,
            "default_delay_seconds": self.default_delay_seconds,
            "default_visibility_timeout_seconds": self.default_visibility_timeout_seconds,
            "max_delivery_attempts": self.max_delivery_attempts,
            "message_retention_seconds": self.message_retention_seconds,
        }

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> QueueConfig:
        try:
            return cls(
                name=value["name"],
                order=QueueOrder(value["order"]),
                priority_enabled=value["priority_enabled"],
                default_delay_seconds=value.get("default_delay_seconds", 0),
                default_visibility_timeout_seconds=value.get(
                    "default_visibility_timeout_seconds", 30
                ),
                max_delivery_attempts=value.get("max_delivery_attempts", 5),
                message_retention_seconds=value.get("message_retention_seconds", 604_800),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise ValidationError(f"invalid queue configuration: {exc}") from exc


@dataclass(slots=True)
class Message:
    id: str
    queue: str
    payload: Any
    priority: int
    offset: int
    created_at: datetime
    available_at: datetime
    state: MessageState
    delivery_count: int = 0
    replayed_from_offset: int | None = None
    redriven_from_message_id: str | None = None
    terminal_at: datetime | None = None
    receipt_handle: str | None = None
    lease_expires_at: datetime | None = None
    idempotency_key: str | None = None

    def public_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "queue": self.queue,
            "payload": self.payload,
            "priority": self.priority,
            "offset": self.offset,
            "replayed_from_offset": self.replayed_from_offset,
            "redriven_from_message_id": self.redriven_from_message_id,
            "created_at": _iso(self.created_at),
            "available_at": _iso(self.available_at),
            "state": self.state.value,
            "delivery_count": self.delivery_count,
            "terminal_at": _iso(self.terminal_at) if self.terminal_at else None,
        }

    def storage_dict(self) -> dict[str, Any]:
        value = self.public_dict()
        value.update(
            {
                "receipt_handle": self.receipt_handle,
                "lease_expires_at": _iso(self.lease_expires_at)
                if self.lease_expires_at
                else None,
                "idempotency_key": self.idempotency_key,
            }
        )
        return value

    @classmethod
    def from_storage_dict(cls, value: dict[str, Any]) -> Message:
        try:
            return cls(
                id=value["id"],
                queue=value["queue"],
                payload=value["payload"],
                priority=value["priority"],
                offset=value["offset"],
                replayed_from_offset=value.get("replayed_from_offset"),
                redriven_from_message_id=value.get("redriven_from_message_id"),
                created_at=_parse_datetime(value["created_at"]),
                available_at=_parse_datetime(value["available_at"]),
                state=MessageState(value["state"]),
                delivery_count=value.get("delivery_count", 0),
                terminal_at=_parse_datetime(value["terminal_at"])
                if value.get("terminal_at")
                else None,
                receipt_handle=value.get("receipt_handle"),
                lease_expires_at=_parse_datetime(value["lease_expires_at"])
                if value.get("lease_expires_at")
                else None,
                idempotency_key=value.get("idempotency_key"),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise ValidationError(f"invalid stored message: {exc}") from exc


def _iso(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _parse_datetime(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("timestamp must include a timezone")
    return parsed.astimezone(UTC)
