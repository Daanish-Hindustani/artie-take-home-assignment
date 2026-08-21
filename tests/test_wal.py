from __future__ import annotations

import os
from datetime import UTC, datetime
from pathlib import Path

import pytest

from app.storage.wal import WalCorruption, append_frame, encode_frame, recover_frames


def event(sequence: int, value: str = "ok") -> dict[str, object]:
    return {
        "sequence": sequence,
        "type": "MESSAGE_ENQUEUED",
        "timestamp": datetime(2026, 8, 21, tzinfo=UTC).isoformat(),
        "data": {"value": value},
    }


def test_framed_wal_round_trip(tmp_path: Path) -> None:
    path = tmp_path / "queue.wal"
    append_frame(path, event(1, "one"))
    append_frame(path, event(2, "two"))
    assert recover_frames(path) == [event(1, "one"), event(2, "two")]


@pytest.mark.parametrize("tail", [b"\x00", b"\x00\x00\x00", encode_frame(event(2))[:-2]])
def test_incomplete_final_frame_is_truncated(tmp_path: Path, tail: bytes) -> None:
    path = tmp_path / "queue.wal"
    first = encode_frame(event(1))
    path.write_bytes(first + tail)

    assert recover_frames(path) == [event(1)]
    assert path.read_bytes() == first


def test_checksum_corruption_fails_loudly(tmp_path: Path) -> None:
    path = tmp_path / "queue.wal"
    data = bytearray(encode_frame(event(1)) + encode_frame(event(2)))
    data[8] ^= 0xFF
    path.write_bytes(data)
    with pytest.raises(WalCorruption, match="checksum"):
        recover_frames(path)


def test_sequence_gap_is_corruption(tmp_path: Path) -> None:
    path = tmp_path / "queue.wal"
    path.write_bytes(encode_frame(event(1)) + encode_frame(event(3)))
    with pytest.raises(WalCorruption, match="sequence"):
        recover_frames(path)


def test_oversized_declared_frame_is_rejected_before_allocation(tmp_path: Path) -> None:
    path = tmp_path / "queue.wal"
    path.write_bytes((1000).to_bytes(4, "big"))
    with pytest.raises(WalCorruption, match="body length"):
        recover_frames(path, max_frame_bytes=100)


def test_append_opens_file_in_append_mode(tmp_path: Path) -> None:
    path = tmp_path / "queue.wal"
    append_frame(path, event(1))
    first_size = os.stat(path).st_size
    append_frame(path, event(2))
    assert os.stat(path).st_size > first_size
