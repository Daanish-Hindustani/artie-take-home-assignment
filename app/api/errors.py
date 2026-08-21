"""Stable HTTP error mapping."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from app.queue.errors import (
    IdempotencyConflict,
    InvalidReceiptHandle,
    InvalidState,
    MessageNotFound,
    QueueError,
    ReplayRangeExpired,
    ValidationError,
)
from app.storage.manager import QueueConflict, QueueNotFound


def error_body(code: str, message: str) -> dict[str, dict[str, str]]:
    return {"error": {"code": code, "message": message}}


def install_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(QueueError)
    async def handle_queue_error(_request: Request, exc: QueueError) -> JSONResponse:
        status = _status_for(exc)
        return JSONResponse(status_code=status, content=error_body(exc.code, str(exc)))

    @app.exception_handler(RequestValidationError)
    async def handle_request_validation(
        _request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        details = _validation_message(exc.errors())
        return JSONResponse(
            status_code=422, content=error_body("validation_error", details)
        )

    @app.exception_handler(OSError)
    async def handle_storage_error(_request: Request, _exc: OSError) -> JSONResponse:
        return JSONResponse(
            status_code=503,
            content=error_body("storage_unavailable", "durable storage is unavailable"),
        )


def _status_for(exc: QueueError) -> int:
    if isinstance(exc, (QueueNotFound, MessageNotFound)):
        return 404
    if isinstance(exc, ReplayRangeExpired):
        return 410
    if isinstance(
        exc, (QueueConflict, IdempotencyConflict, InvalidReceiptHandle, InvalidState)
    ):
        return 409
    if isinstance(exc, ValidationError):
        return 422
    return 400


def _validation_message(errors: Sequence[Any]) -> str:
    if not errors:
        return "request validation failed"
    first = errors[0]
    location = ".".join(str(part) for part in first.get("loc", ()) if part != "body")
    message = str(first.get("msg", "invalid value"))
    return f"{location}: {message}" if location else message
