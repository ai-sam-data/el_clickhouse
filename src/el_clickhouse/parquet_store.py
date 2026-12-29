from __future__ import annotations

from collections.abc import Iterator
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


def window_tag(start_utc: datetime, end_utc: datetime) -> str:
    """Create a filesystem-safe tag for a UTC time window."""
    s = start_utc.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    e = end_utc.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{s}_to_{e}"


class ParquetBackupStore:
    """Manages compressed, atomic Parquet backup parts on local disk."""

    def __init__(
        self,
        base_dir: Path,
        compression: str = "zstd",
    ) -> None:
        self.base_dir = base_dir
        self.compression = compression

    def window_dir(self, table: str, tag: str) -> Path:
        """Return directory for a table's window or master backup parts."""
        return self.base_dir / table / tag

    def write_part(
        self,
        table: str,
        tag: str,
        part_number: int,
        arrow_table: pa.Table,
    ) -> Path:
        """Atomically write an Arrow table as a compressed Parquet part file."""
        target_dir = self.window_dir(table, tag)
        target_dir.mkdir(parents=True, exist_ok=True)
        final_path = target_dir / f"part_{part_number:05d}.parquet"
        tmp_path = target_dir / f"part_{part_number:05d}.parquet.tmp"
        pq.write_table(
            arrow_table,
            tmp_path,
            compression=self.compression,
        )
        tmp_path.replace(final_path)
        return final_path

    def list_table_parts(self, table: str, tag: str | None = None) -> list[Path]:
        """List sorted Parquet part files for a table (optionally scoped to one tag)."""
        root = self.window_dir(table, tag) if tag else (self.base_dir / table)
        if not root.exists():
            return []
        return sorted(root.rglob("*.parquet"))

    @staticmethod
    def iter_tables(part_paths: list[Path]) -> Iterator[pa.Table]:
        """Yield Arrow tables read sequentially from Parquet part files."""
        for path in part_paths:
            yield pq.read_table(path)
