from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from app.main import create_app
from app.settings import Settings
from worker import worker


def app_for(data_dir: Path):
    return create_app(
        Settings(data_dir=data_dir, max_message_bytes=262_144, log_level="INFO")
    )


def test_dashboard_and_static_assets_are_served(tmp_path: Path) -> None:
    with TestClient(app_for(tmp_path)) as client:
        dashboard = client.get("/")
        stylesheet = client.get("/static/styles.css")
        script = client.get("/static/app.js")
    assert dashboard.status_code == stylesheet.status_code == script.status_code == 200
    assert "QUEUEMAXXING" in dashboard.text
    assert "Queue flow" in dashboard.text
    assert "Producer burst" in dashboard.text
    assert "Consumer pool" in dashboard.text
    assert "--orange: #ff6400" in stylesheet.text
    assert "runProducerBurst" in script.text
    assert "startConsumers" in script.text


def test_worker_argument_validation() -> None:
    args = worker.parse_args(["jobs", "--max-messages", "2", "--failure-rate", "0.25"])
    assert args.queue == "jobs"
    assert args.max_messages == 2
    assert args.failure_rate == 0.25


class FakeClient:
    def __init__(self) -> None:
        self.settled: list[tuple[bool, int]] = []

    def receive(self, *, visibility_timeout: int, wait_timeout: int) -> dict[str, Any]:
        return {
            "receipt_handle": "rcpt_test",
            "message": {
                "id": "msg_test",
                "offset": len(self.settled) + 1,
                "delivery_count": 1,
                "payload": {"test": True},
            },
        }

    def settle(self, delivery: dict[str, Any], *, failed: bool, retry_delay: int) -> None:
        self.settled.append((failed, retry_delay))


def test_worker_processes_configured_number_of_messages(monkeypatch) -> None:
    fake = FakeClient()
    monkeypatch.setattr(worker, "Client", lambda server, queue: fake)
    monkeypatch.setattr(worker.time, "sleep", lambda seconds: None)
    monkeypatch.setattr(worker.random, "random", lambda: 1.0)
    args = argparse.Namespace(
        server="http://test",
        queue="jobs",
        visibility_timeout=30,
        wait_timeout=1,
        work_seconds=0,
        failure_rate=0,
        retry_delay=0,
        max_messages=2,
    )
    assert worker.run(args) == 0
    assert fake.settled == [(False, 0), (False, 0)]

