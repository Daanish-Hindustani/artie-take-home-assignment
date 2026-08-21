"""FastAPI application factory and ASGI entrypoint."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.errors import install_error_handlers
from app.api.routes import router
from app.scheduler.scheduler import Scheduler
from app.settings import Settings
from app.storage.manager import QueueManager


def create_app(settings: Settings | None = None) -> FastAPI:
    resolved = settings or Settings.from_environment()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        manager = QueueManager(
            resolved.data_dir, max_message_bytes=resolved.max_message_bytes
        )
        await manager.start()
        scheduler = Scheduler(manager)
        app.state.manager = manager
        app.state.scheduler = scheduler
        scheduler.start()
        try:
            yield
        finally:
            await scheduler.close()
            await manager.close()

    app = FastAPI(
        title="Queuemaxxing",
        version="0.1.0",
        description="Durable delay, priority, FIFO/LIFO work queue",
        lifespan=lifespan,
    )
    install_error_handlers(app)
    app.include_router(router)
    return app


app = create_app()

