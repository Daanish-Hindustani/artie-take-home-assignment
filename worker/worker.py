"""Small dependency-free Queuemaxxing worker client."""

from __future__ import annotations

import argparse
import json
import random
import sys
import time
import urllib.error
import urllib.request
from typing import Any, cast


class ApiError(RuntimeError):
    pass


class Client:
    def __init__(self, server: str, queue: str) -> None:
        self.server = server.rstrip("/")
        self.queue = queue

    def post(self, path: str, body: dict[str, Any]) -> dict[str, Any] | None:
        request = urllib.request.Request(
            f"{self.server}{path}",
            data=json.dumps(body, separators=(",", ":")).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=40) as response:
                if response.status == 204:
                    return None
                value = json.load(response)
                if not isinstance(value, dict):
                    raise ApiError("server returned a non-object response")
                return cast(dict[str, Any], value)
        except urllib.error.HTTPError as exc:
            try:
                detail = json.load(exc).get("error", {}).get("message", exc.reason)
            except (AttributeError, json.JSONDecodeError):
                detail = exc.reason
            raise ApiError(f"HTTP {exc.code}: {detail}") from exc
        except urllib.error.URLError as exc:
            raise ApiError(f"cannot reach {self.server}: {exc.reason}") from exc

    def receive(self, *, visibility_timeout: int, wait_timeout: int) -> dict[str, Any] | None:
        return self.post(
            f"/v1/queues/{self.queue}/messages/receive",
            {
                "visibility_timeout_seconds": visibility_timeout,
                "wait_timeout_seconds": wait_timeout,
            },
        )

    def settle(self, delivery: dict[str, Any], *, failed: bool, retry_delay: int) -> None:
        action = "nack" if failed else "ack"
        body: dict[str, Any] = {"receipt_handle": delivery["receipt_handle"]}
        if failed:
            body["retry_delay_seconds"] = retry_delay
        message_id = delivery["message"]["id"]
        self.post(f"/v1/queues/{self.queue}/messages/{message_id}/{action}", body)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Process Queuemaxxing messages")
    parser.add_argument("queue", help="queue name")
    parser.add_argument("--server", default="http://127.0.0.1:8000")
    parser.add_argument("--visibility-timeout", type=int, default=30)
    parser.add_argument("--wait-timeout", type=int, default=10)
    parser.add_argument("--work-seconds", type=float, default=0.5)
    parser.add_argument("--failure-rate", type=float, default=0.0)
    parser.add_argument("--retry-delay", type=int, default=0)
    parser.add_argument(
        "--max-messages", type=int, default=0, help="stop after N deliveries; 0 runs forever"
    )
    args = parser.parse_args(argv)
    if not 0 <= args.failure_rate <= 1:
        parser.error("--failure-rate must be between 0 and 1")
    if args.work_seconds < 0 or args.max_messages < 0:
        parser.error("work seconds and max messages cannot be negative")
    return args


def run(args: argparse.Namespace) -> int:
    client = Client(args.server, args.queue)
    handled = 0
    print(f"worker connected to {args.server}; queue={args.queue}", flush=True)
    while args.max_messages == 0 or handled < args.max_messages:
        try:
            delivery = client.receive(
                visibility_timeout=args.visibility_timeout, wait_timeout=args.wait_timeout
            )
            if delivery is None:
                continue
            message = delivery["message"]
            print(
                f"leased offset={message['offset']} attempt={message['delivery_count']} "
                f"payload={json.dumps(message['payload'], ensure_ascii=False)}",
                flush=True,
            )
            time.sleep(args.work_seconds)
            failed = random.random() < args.failure_rate
            client.settle(delivery, failed=failed, retry_delay=args.retry_delay)
            handled += 1
            print(f"{'NACK' if failed else 'ACK'} offset={message['offset']}", flush=True)
        except ApiError as exc:
            print(f"worker error: {exc}", file=sys.stderr, flush=True)
            return 1
        except KeyboardInterrupt:
            print("worker stopped", flush=True)
            return 0
    return 0


def main() -> None:
    raise SystemExit(run(parse_args()))


if __name__ == "__main__":
    main()
