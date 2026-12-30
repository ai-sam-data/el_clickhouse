from __future__ import annotations

import json
import shutil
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
    """Manages compressed, atomic Parquet backup parts and run manifests on local disk."""

    def __init__(
        self,
        base_dir: Path,
        compression: str = "zstd",
    ) -> None:
        self.base_dir = base_dir
        self.compression = compression

    def table_dir(self, table: str) -> Path:
        return self.base_dir / table

    def window_dir(self, table: str, tag: str) -> Path:
        """Return directory for a table's window or master backup parts."""
        return self.base_dir / table / tag

    def manifest_path(self, table: str) -> Path:
        return self.table_dir(table) / "manifest.json"

    def clear_table(self, table: str) -> None:
        """Remove all existing Parquet backups and manifest for a table (used on full_load)."""
        root = self.table_dir(table)
        if root.exists():
            shutil.rmtree(root)

    def clear_window(self, table: str, tag: str) -> None:
        """Remove an existing window directory before re-writing it."""
        target = self.window_dir(table, tag)
        if target.exists():
            shutil.rmtree(target)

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

    def write_manifest(
        self,
        table: str,
        tag: str,
        parts: list[Path],
        row_count: int,
        complete: bool = True,
    ) -> Path:
        """Atomically record the active backup parts for a table."""
        mpath = self.manifest_path(table)
        mpath.parent.mkdir(parents=True, exist_ok=True)
        table_root = self.table_dir(table)
        rel_parts = [p.relative_to(table_root).as_posix() for p in parts]
        payload = {
            "table": table,
            "tag": tag,
            "row_count": row_count,
            "complete": complete,
            "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "parts": rel_parts,
        }
        tmp_path = mpath.with_name(f"{mpath.name}.tmp")
        with tmp_path.open("w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2)
            f.write("\n")
        tmp_path.replace(mpath)
        return mpath

    def read_active_parts(self, table: str, tag: str | None = None) -> list[Path]:
        """Return parts from manifest.json if present, else fall back to scanning disk."""
        if tag is None:
            mpath = self.manifest_path(table)
            if mpath.exists():
                with mpath.open("r", encoding="utf-8") as f:
                    data = json.load(f)
                table_root = self.table_dir(table)
                manifest_parts = [table_root / p for p in data.get("parts", [])]
                return [p for p in manifest_parts if p.exists()]
        return self.list_table_parts(table, tag=tag)

    def list_table_parts(self, table: str, tag: str | None = None) -> list[Path]:
        """List sorted Parquet part files for a table (optionally scoped to one tag)."""
        root = self.window_dir(table, tag) if tag else self.table_dir(table)
        if not root.exists():
            return []
        return sorted(root.rglob("*.parquet"))

    @staticmethod
    def iter_tables(part_paths: list[Path]) -> Iterator[pa.Table]:
        """Yield Arrow tables read sequentially from Parquet part files."""
        for path in part_paths:
            yield pq.read_table(path)
