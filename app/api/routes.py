"""Versioned queue HTTP routes."""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, Header, Query, Request, Response

from app.api.schemas import (
    LeaseRequest,
    NackRequest,
    PublishRequest,
    QueueCreate,
    ReceiptRequest,
    ReceiveRequest,
    ReplayRequest,
)
from app.queue.models import Message, MessageState, _iso
from app.scheduler.scheduler import Scheduler
from app.storage.manager import QueueManager

router = APIRouter()


def manager(request: Request) -> QueueManager:
    return request.app.state.manager  # type: ignore[no-any-return]


def scheduler(request: Request) -> Scheduler:
    return request.app.state.scheduler  # type: ignore[no-any-return]


async def queue_details(queue: Any) -> dict[str, Any]:
    return {"config": queue.engine.config.to_dict(), "counts": await queue.counts()}


@router.post("/v1/queues")
async def create_queue(body: QueueCreate, request: Request, response: Response) -> dict[str, Any]:
    queue, created = await manager(request).create_queue(body.to_domain())
    response.status_code = 201 if created else 200
    return await queue_details(queue)


@router.get("/v1/queues")
async def list_queues(request: Request) -> list[dict[str, Any]]:
    return await manager(request).list_queues()


@router.get("/v1/queues/{queue_name}")
async def get_queue(queue_name: str, request: Request) -> dict[str, Any]:
    return await queue_details(manager(request).get_queue(queue_name))


@router.post("/v1/queues/{queue_name}/messages")
async def publish_message(
    queue_name: str,
    body: PublishRequest,
    request: Request,
    response: Response,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
) -> dict[str, Any]:
    message, duplicate = await manager(request).get_queue(queue_name).publish(
        body.payload,
        priority=body.priority,
        delay_seconds=body.delay_seconds,
        idempotency_key=idempotency_key,
    )
    response.status_code = 200 if duplicate else 201
    if duplicate:
        response.headers["Idempotent-Replayed"] = "true"
    return message.public_dict()


@router.get("/v1/queues/{queue_name}/messages")
async def list_messages(
    queue_name: str,
    request: Request,
    state: MessageState | None = None,
    after_offset: Annotated[int, Query(ge=0)] = 0,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
) -> dict[str, Any]:
    messages, cursor = await manager(request).get_queue(queue_name).list_messages(
        state=state, after_offset=after_offset, limit=limit
    )
    return {
        "messages": [message.public_dict() for message in messages],
        "next_after_offset": cursor,
    }


@router.post("/v1/queues/{queue_name}/messages/receive", response_model=None)
async def receive_message(
    queue_name: str, body: ReceiveRequest, request: Request
) -> Response | dict[str, Any]:
    message = await manager(request).get_queue(queue_name).receive(
        visibility_timeout_seconds=body.visibility_timeout_seconds,
        wait_timeout_seconds=body.wait_timeout_seconds,
    )
    if message is None:
        return Response(status_code=204)
    return delivery_body(message)


@router.post("/v1/queues/{queue_name}/messages/{message_id}/ack")
async def acknowledge_message(
    queue_name: str, message_id: str, body: ReceiptRequest, request: Request
) -> dict[str, Any]:
    message = await manager(request).get_queue(queue_name).acknowledge(
        message_id, body.receipt_handle
    )
    return message.public_dict()


@router.post("/v1/queues/{queue_name}/messages/{message_id}/nack")
async def reject_message(
    queue_name: str, message_id: str, body: NackRequest, request: Request
) -> dict[str, Any]:
    message = await manager(request).get_queue(queue_name).reject(
        message_id,
        body.receipt_handle,
        retry_delay_seconds=body.retry_delay_seconds,
    )
    return message.public_dict()


@router.post("/v1/queues/{queue_name}/messages/{message_id}/lease")
async def extend_message_lease(
    queue_name: str, message_id: str, body: LeaseRequest, request: Request
) -> dict[str, Any]:
    message = await manager(request).get_queue(queue_name).extend_lease(
        message_id,
        body.receipt_handle,
        visibility_timeout_seconds=body.visibility_timeout_seconds,
    )
    return {"lease_expires_at": _iso(message.lease_expires_at)}  # type: ignore[arg-type]


@router.post("/v1/queues/{queue_name}/replays", status_code=201)
async def replay_messages(
    queue_name: str, body: ReplayRequest, request: Request
) -> dict[str, Any]:
    messages = await manager(request).get_queue(queue_name).replay(
        body.from_offset, body.to_offset
    )
    return {
        "replayed_count": len(messages),
        "first_new_offset": messages[0].offset if messages else None,
        "last_new_offset": messages[-1].offset if messages else None,
    }


@router.post("/v1/queues/{queue_name}/messages/{message_id}/redrive", status_code=201)
async def redrive_message(queue_name: str, message_id: str, request: Request) -> dict[str, Any]:
    message = await manager(request).get_queue(queue_name).redrive(message_id)
    return message.public_dict()


@router.get("/health/live")
async def live() -> dict[str, str]:
    return {"status": "live"}


@router.get("/health/ready")
async def ready(request: Request, response: Response) -> dict[str, str]:
    is_ready = manager(request).started and scheduler(request).error is None
    if not is_ready:
        response.status_code = 503
        return {"status": "not_ready"}
    return {"status": "ready"}


def delivery_body(message: Message) -> dict[str, Any]:
    assert message.receipt_handle is not None
    assert message.lease_expires_at is not None
    return {
        "message": message.public_dict(),
        "receipt_handle": message.receipt_handle,
        "lease_expires_at": _iso(message.lease_expires_at),
    }
