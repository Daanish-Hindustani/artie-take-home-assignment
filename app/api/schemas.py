"""Strict HTTP request schemas."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from app.queue.models import QueueConfig, QueueOrder


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class QueueCreate(StrictModel):
    name: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")
    order: Literal["fifo", "lifo"]
    priority_enabled: bool
    default_delay_seconds: int = Field(default=0, ge=0, le=604_800)
    default_visibility_timeout_seconds: int = Field(default=30, ge=1, le=43_200)
    max_delivery_attempts: int = Field(default=5, ge=1, le=100)
    message_retention_seconds: int = Field(default=604_800, ge=60, le=2_592_000)

    def to_domain(self) -> QueueConfig:
        return QueueConfig(
            name=self.name,
            order=QueueOrder(self.order),
            priority_enabled=self.priority_enabled,
            default_delay_seconds=self.default_delay_seconds,
            default_visibility_timeout_seconds=self.default_visibility_timeout_seconds,
            max_delivery_attempts=self.max_delivery_attempts,
            message_retention_seconds=self.message_retention_seconds,
        )


class PublishRequest(StrictModel):
    payload: Any
    priority: int = Field(default=0, ge=-(2**31), le=2**31 - 1)
    delay_seconds: int | None = Field(default=None, ge=0, le=604_800)


class ReceiveRequest(StrictModel):
    visibility_timeout_seconds: int | None = Field(default=None, ge=1, le=43_200)
    wait_timeout_seconds: int = Field(default=0, ge=0, le=30)


class ReceiptRequest(StrictModel):
    receipt_handle: str = Field(min_length=1, max_length=128)


class NackRequest(ReceiptRequest):
    retry_delay_seconds: int = Field(default=0, ge=0, le=604_800)


class LeaseRequest(ReceiptRequest):
    visibility_timeout_seconds: int = Field(ge=1, le=43_200)


class ReplayRequest(StrictModel):
    from_offset: int = Field(ge=1)
    to_offset: int = Field(ge=1)

