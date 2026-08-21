"""Environment-backed application settings."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True, slots=True)
class Settings:
    data_dir: Path
    max_message_bytes: int
    log_level: str

    @classmethod
    def from_environment(cls) -> Settings:
        data_dir = Path(os.getenv("QUEUEMAXXING_DATA_DIR", "./data"))
        raw_max = os.getenv("QUEUEMAXXING_MAX_MESSAGE_BYTES", "262144")
        try:
            max_message_bytes = int(raw_max)
        except ValueError as exc:
            raise ValueError("QUEUEMAXXING_MAX_MESSAGE_BYTES must be an integer") from exc
        if not 1 <= max_message_bytes <= 16 * 1024 * 1024:
            raise ValueError("QUEUEMAXXING_MAX_MESSAGE_BYTES must be 1-16777216")
        return cls(
            data_dir=data_dir,
            max_message_bytes=max_message_bytes,
            log_level=os.getenv("QUEUEMAXXING_LOG_LEVEL", "INFO").upper(),
        )

