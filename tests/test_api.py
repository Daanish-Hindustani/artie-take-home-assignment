from __future__ import annotations

import asyncio
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

from app.main import create_app
from app.settings import Settings


def make_app(data_dir: Path, *, max_message_bytes: int = 262_144):
    return create_app(
        Settings(data_dir=data_dir, max_message_bytes=max_message_bytes, log_level="INFO")
    )


def queue_body(**overrides: object) -> dict[str, object]:
    body: dict[str, object] = {
        "name": "jobs",
        "order": "fifo",
        "priority_enabled": True,
        "default_delay_seconds": 0,
        "default_visibility_timeout_seconds": 30,
        "max_delivery_attempts": 2,
        "message_retention_seconds": 60,
    }
    body.update(overrides)
    return body


def create_queue(client: TestClient, **overrides: object) -> None:
    response = client.post("/v1/queues", json=queue_body(**overrides))
    assert response.status_code == 201, response.text


def test_queue_creation_listing_and_conflict(tmp_path: Path) -> None:
    with TestClient(make_app(tmp_path)) as client:
        response = client.post("/v1/queues", json=queue_body())
        assert response.status_code == 201
        assert response.json()["counts"]["available"] == 0

        same = client.post("/v1/queues", json=queue_body())
        assert same.status_code == 200
        conflict = client.post("/v1/queues", json=queue_body(order="lifo"))
        assert conflict.status_code == 409
        assert conflict.json()["error"]["code"] == "queue_conflict"

        listed = client.get("/v1/queues").json()
        assert [entry["config"]["name"] for entry in listed] == ["jobs"]


def test_publish_receive_ack_and_message_listing(tmp_path: Path) -> None:
    with TestClient(make_app(tmp_path)) as client:
        create_queue(client)
        published = client.post(
            "/v1/queues/jobs/messages",
            json={"payload": {"task": 1}, "priority": 9},
        )
        assert published.status_code == 201
        message_id = published.json()["id"]

        received = client.post("/v1/queues/jobs/messages/receive", json={})
        assert received.status_code == 200
        receipt = received.json()["receipt_handle"]
        assert received.json()["message"]["id"] == message_id

        invalid = client.post(
            f"/v1/queues/jobs/messages/{message_id}/ack",
            json={"receipt_handle": "wrong"},
        )
        assert invalid.status_code == 409
        assert invalid.json()["error"]["code"] == "invalid_receipt_handle"

        acked = client.post(
            f"/v1/queues/jobs/messages/{message_id}/ack",
            json={"receipt_handle": receipt},
        )
        assert acked.status_code == 200
        assert acked.json()["state"] == "completed"

        listing = client.get("/v1/queues/jobs/messages", params={"state": "completed"})
        assert listing.status_code == 200
        assert listing.json()["messages"][0]["id"] == message_id
        assert "receipt_handle" not in listing.json()["messages"][0]


def test_empty_receive_returns_bodyless_204(tmp_path: Path) -> None:
    with TestClient(make_app(tmp_path)) as client:
        create_queue(client)
        response = client.post("/v1/queues/jobs/messages/receive", json={})
        assert response.status_code == 204
        assert response.content == b""


def test_publish_idempotency_status_header_and_conflict(tmp_path: Path) -> None:
    with TestClient(make_app(tmp_path)) as client:
        create_queue(client)
        headers = {"Idempotency-Key": "publish-once"}
        first = client.post(
            "/v1/queues/jobs/messages", json={"payload": {"a": 1}}, headers=headers
        )
        second = client.post(
            "/v1/queues/jobs/messages", json={"payload": {"a": 1}}, headers=headers
        )
        conflict = client.post(
            "/v1/queues/jobs/messages", json={"payload": {"a": 2}}, headers=headers
        )
        assert first.status_code == 201
        assert second.status_code == 200
        assert second.headers["Idempotent-Replayed"] == "true"
        assert second.json()["id"] == first.json()["id"]
        assert conflict.status_code == 409
        assert conflict.json()["error"]["code"] == "idempotency_conflict"


def test_nack_dead_letter_redrive_and_replay(tmp_path: Path) -> None:
    with TestClient(make_app(tmp_path)) as client:
        create_queue(client, max_delivery_attempts=1)
        first = client.post("/v1/queues/jobs/messages", json={"payload": "one"}).json()
        client.post("/v1/queues/jobs/messages", json={"payload": "two"})
        delivery = client.post("/v1/queues/jobs/messages/receive", json={}).json()
        nacked = client.post(
            f"/v1/queues/jobs/messages/{first['id']}/nack",
            json={"receipt_handle": delivery["receipt_handle"]},
        )
        assert nacked.json()["state"] == "dead"

        redriven = client.post(f"/v1/queues/jobs/messages/{first['id']}/redrive")
        assert redriven.status_code == 201
        assert redriven.json()["redriven_from_message_id"] == first["id"]

        replayed = client.post(
            "/v1/queues/jobs/replays", json={"from_offset": 1, "to_offset": 2}
        )
        assert replayed.status_code == 201
        assert replayed.json()["replayed_count"] == 2


def test_pagination_is_offset_ordered(tmp_path: Path) -> None:
    with TestClient(make_app(tmp_path)) as client:
        create_queue(client, order="lifo")
        for index in range(4):
            client.post("/v1/queues/jobs/messages", json={"payload": index})
        first = client.get("/v1/queues/jobs/messages", params={"limit": 2}).json()
        second = client.get(
            "/v1/queues/jobs/messages",
            params={"limit": 2, "after_offset": first["next_after_offset"]},
        ).json()
        assert [message["offset"] for message in first["messages"]] == [1, 2]
        assert [message["offset"] for message in second["messages"]] == [3, 4]
        assert second["next_after_offset"] is None


@pytest.mark.parametrize(
    ("request_json", "expected_fragment"),
    [
        ({"name": "jobs", "order": "fifo", "priority_enabled": True, "extra": 1}, "extra"),
        ({"name": "../jobs", "order": "fifo", "priority_enabled": True}, "name"),
        ({"name": "jobs", "order": "fifo", "priority_enabled": 1}, "priority_enabled"),
    ],
)
def test_validation_uses_consistent_error_envelope(
    tmp_path: Path, request_json: dict[str, object], expected_fragment: str
) -> None:
    with TestClient(make_app(tmp_path)) as client:
        response = client.post("/v1/queues", json=request_json)
        assert response.status_code == 422
        assert response.json()["error"]["code"] == "validation_error"
        assert expected_fragment in response.json()["error"]["message"]


def test_payload_size_limit_maps_to_validation_error(tmp_path: Path) -> None:
    with TestClient(make_app(tmp_path, max_message_bytes=8)) as client:
        create_queue(client)
        response = client.post("/v1/queues/jobs/messages", json={"payload": "abcdefgh"})
        assert response.status_code == 422
        assert response.json()["error"]["code"] == "validation_error"


def test_health_endpoints(tmp_path: Path) -> None:
    with TestClient(make_app(tmp_path)) as client:
        assert client.get("/health/live").json() == {"status": "live"}
        assert client.get("/health/ready").json() == {"status": "ready"}


def test_api_state_survives_application_restart(tmp_path: Path) -> None:
    with TestClient(make_app(tmp_path)) as client:
        create_queue(client)
        published = client.post(
            "/v1/queues/jobs/messages", json={"payload": "durable"}
        ).json()
    with TestClient(make_app(tmp_path)) as client:
        messages = client.get("/v1/queues/jobs/messages").json()["messages"]
        assert messages[0]["id"] == published["id"]


@pytest.mark.asyncio
async def test_concurrent_http_producers_and_consumers_have_no_loss_or_overlap(
    tmp_path: Path,
) -> None:
    app = make_app(tmp_path)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            created = await client.post("/v1/queues", json=queue_body())
            assert created.status_code == 201

            publishes = await asyncio.gather(
                *(
                    client.post("/v1/queues/jobs/messages", json={"payload": index})
                    for index in range(50)
                )
            )
            assert all(response.status_code == 201 for response in publishes)

            deliveries = await asyncio.gather(
                *(client.post("/v1/queues/jobs/messages/receive", json={}) for _ in range(50))
            )
            ids = [response.json()["message"]["id"] for response in deliveries]
            assert len(ids) == len(set(ids)) == 50

