from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

from el_clickhouse.config import format_utc_iso, parse_utc_datetime


class CheckpointStore:
    """Crash-safe JSON checkpoint store keyed by table name."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self._data: dict[str, str] = {}
        self.load()

    def load(self) -> dict[str, str]:
        """Load checkpoints from disk if the file exists."""
        if not self.path.exists():
            self._data = {}
            return self._data
        with self.path.open("r", encoding="utf-8") as f:
            raw = json.load(f)
        if not isinstance(raw, dict):
            raise ValueError(f"Invalid checkpoint JSON structure in {self.path}")
        self._data = {str(k): str(v) for k, v in raw.items()}
        return self._data

    def get(self, table: str) -> datetime | None:
        """Return the saved UTC checkpoint for a table, or None if unset."""
        value = self._data.get(table)
        if value is None:
            return None
        return parse_utc_datetime(value)

    def set(self, table: str, checkpoint: datetime) -> None:
        """Persist a table's UTC checkpoint atomically."""
        self._data[table] = format_utc_iso(checkpoint)
        self._write_atomic()

    def _write_atomic(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = self.path.with_name(f"{self.path.name}.tmp")
        with tmp_path.open("w", encoding="utf-8") as f:
            json.dump(self._data, f, indent=2, sort_keys=True)
            f.write("\n")
        tmp_path.replace(self.path)
