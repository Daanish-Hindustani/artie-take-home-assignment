"""Versioned, framed, checksummed write-ahead log."""

from __future__ import annotations

import asyncio
import json
import os
import struct
import zlib
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

VERSION = 1
HEADER = struct.Struct(">I")
CHECKSUM = struct.Struct(">I")
# A replay may atomically contain 1,000 maximum-size payloads. Recovery streams
# frames, so this limit bounds one allocation rather than the whole WAL.
DEFAULT_MAX_FRAME_BYTES = 512 * 1024 * 1024
EVENT_TYPES = {
    "QUEUE_CREATED",
    "MESSAGE_ENQUEUED",
    "MESSAGE_LEASED",
    "MESSAGE_ACKED",
    "MESSAGE_NACKED",
    "LEASE_EXTENDED",
    "LEASE_EXPIRED",
    "MESSAGE_DEAD",
    "MESSAGES_REPLAYED",
    "MESSAGE_REDRIVEN",
    "MESSAGE_RETENTION_EXPIRED",
}


class WalCorruption(RuntimeError):
    pass


def canonical_json(value: Any) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def encode_frame(event: dict[str, Any]) -> bytes:
    payload = canonical_json(event)
    body = bytes((VERSION,)) + payload
    checksum = zlib.crc32(body) & 0xFFFFFFFF
    return HEADER.pack(len(body)) + body + CHECKSUM.pack(checksum)


def append_frame(path: Path, event: dict[str, Any]) -> None:
    frame = encode_frame(event)
    with path.open("ab", buffering=0) as wal:
        view = memoryview(frame)
        while view:
            written = wal.write(view)
            if written is None or written <= 0:
                raise OSError("failed to append WAL frame")
            view = view[written:]
        wal.flush()
        os.fsync(wal.fileno())


def recover_frames(
    path: Path, *, max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES
) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    if not path.exists():
        return events
    expected_sequence = 1
    with path.open("r+b", buffering=0) as wal:
        while True:
            frame_start = wal.tell()
            header = wal.read(HEADER.size)
            if not header:
                break
            if len(header) < HEADER.size:
                _truncate_open_file(wal, frame_start)
                break
            body_length = HEADER.unpack(header)[0]
            if body_length < 2 or body_length > max_frame_bytes:
                raise WalCorruption(f"invalid WAL body length at byte {frame_start}")
            body = wal.read(body_length)
            checksum_bytes = wal.read(CHECKSUM.size) if len(body) == body_length else b""
            if len(body) < body_length or len(checksum_bytes) < CHECKSUM.size:
                _truncate_open_file(wal, frame_start)
                break
            stored_checksum = CHECKSUM.unpack(checksum_bytes)[0]
            if body[0] != VERSION:
                raise WalCorruption(f"unsupported WAL version at byte {frame_start}")
            if zlib.crc32(body) & 0xFFFFFFFF != stored_checksum:
                raise WalCorruption(f"WAL checksum mismatch at byte {frame_start}")
            try:
                event = json.loads(body[1:])
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise WalCorruption(f"invalid WAL JSON at byte {frame_start}") from exc
            if not isinstance(event, dict):
                raise WalCorruption(f"WAL event must be an object at byte {frame_start}")
            if event.get("sequence") != expected_sequence:
                raise WalCorruption(f"non-contiguous WAL sequence at byte {frame_start}")
            if event.get("type") not in EVENT_TYPES or not isinstance(event.get("data"), dict):
                raise WalCorruption(f"invalid WAL event schema at byte {frame_start}")
            try:
                timestamp = datetime.fromisoformat(event["timestamp"].replace("Z", "+00:00"))
            except (KeyError, AttributeError, TypeError, ValueError) as exc:
                raise WalCorruption(f"invalid WAL timestamp at byte {frame_start}") from exc
            if timestamp.tzinfo is None:
                raise WalCorruption(f"invalid WAL timestamp at byte {frame_start}")
            events.append(event)
            expected_sequence += 1
    return events


def _truncate_open_file(wal: Any, length: int) -> None:
    wal.truncate(length)
    wal.flush()
    os.fsync(wal.fileno())


class QueueJournal:
    def __init__(self, path: Path, *, sequence: int = 0) -> None:
        self.path = path
        self.sequence = sequence
        self.failed = False

    async def append(self, event_type: str, data: dict[str, Any]) -> None:
        if self.failed:
            raise OSError("WAL is unavailable after an earlier append failure")
        if event_type not in EVENT_TYPES:
            raise ValueError(f"unsupported WAL event type: {event_type}")
        sequence = self.sequence + 1
        event = {
            "sequence": sequence,
            "type": event_type,
            "timestamp": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            "data": data,
        }
        try:
            await asyncio.to_thread(append_frame, self.path, event)
        except BaseException:
            self.failed = True
            raise
        self.sequence = sequence
