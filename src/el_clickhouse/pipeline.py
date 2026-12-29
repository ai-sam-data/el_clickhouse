from __future__ import annotations

import itertools
import sys
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

from dateutil.relativedelta import relativedelta
from loguru import logger

from el_clickhouse.checkpoints import CheckpointStore
from el_clickhouse.clickhouse import ClickHouseWriter
from el_clickhouse.config import (
    AppSettings,
    DateTableGroup,
    MasterTableGroup,
    TablesConfig,
    format_utc_iso,
)
from el_clickhouse.mssql import MssqlReader
from el_clickhouse.parquet_store import ParquetBackupStore, window_tag


@contextmanager
def loading_spinner(message: str) -> Iterator[None]:
    """Display a lightweight terminal spinner with elapsed time while work runs."""
    stop_event = threading.Event()
    start_ts = time.monotonic()
    is_tty = sys.stderr.isatty()
    frames = itertools.cycle("|/-\\")

    def _spin() -> None:
        while not stop_event.wait(0.2):
            elapsed = time.monotonic() - start_ts
            frame = next(frames)
            sys.stderr.write(f"\r[{frame}] {message} ({elapsed:5.1f}s)")
            sys.stderr.flush()

    worker: threading.Thread | None = None
    if is_tty:
        worker = threading.Thread(target=_spin, daemon=True)
        worker.start()

    try:
        yield
    finally:
        stop_event.set()
        if worker is not None:
            worker.join(timeout=1.0)
            sys.stderr.write("\r" + " " * (len(message) + 20) + "\r")
            sys.stderr.flush()


def iter_monthly_windows(
    start_utc: datetime,
    end_utc: datetime,
) -> Iterator[tuple[datetime, datetime]]:
    """Yield [month_start, month_end) UTC intervals covering [start_utc, end_utc)."""
    cursor = start_utc.astimezone(timezone.utc)
    end = end_utc.astimezone(timezone.utc)
    while cursor < end:
        next_month = min(cursor + relativedelta(months=1), end)
        yield cursor, next_month
        cursor = next_month


def iter_sub_windows(
    start_utc: datetime,
    end_utc: datetime,
    window_days: int,
) -> Iterator[tuple[datetime, datetime]]:
    """Split a window into [sub_start, sub_end) intervals of at most window_days."""
    step = timedelta(days=window_days)
    cursor = start_utc
    while cursor < end_utc:
        nxt = min(cursor + step, end_utc)
        yield cursor, nxt
        cursor = nxt


class ELPipeline:
    """Orchestrates MSSQL -> ClickHouse extraction and loading from tables.yml."""

    def __init__(
        self,
        settings: AppSettings,
        tables_config: TablesConfig,
        checkpoints: CheckpointStore,
        mssql: MssqlReader,
        clickhouse: ClickHouseWriter,
        parquet_store: ParquetBackupStore | None = None,
    ) -> None:
        self.settings = settings
        self.tables_config = tables_config
        self.checkpoints = checkpoints
        self.mssql = mssql
        self.clickhouse = clickhouse
        self.parquet_store = parquet_store or ParquetBackupStore(
            base_dir=settings.pipeline.parquet_dir,
            compression=settings.pipeline.parquet_compression,
        )

    def run(
        self,
        only_type: str | None = None,
        only_table: str | None = None,
        force_full_load: bool = False,
        dry_run: bool = False,
        extract_only: bool = False,
        load_only: bool = False,
    ) -> None:
        """Execute the configured table_types in order."""
        if extract_only and load_only:
            raise ValueError("Cannot use --extract-only and --load-only together")

        now_utc = datetime.now(timezone.utc)
        full_load = force_full_load or self.tables_config.full_load

        for type_name in self.tables_config.table_types:
            if only_type and type_name != only_type:
                continue

            group = self.tables_config.groups[type_name]
            logger.info("Processing table_type='{}' ({} tables)", type_name, len(group.tables))

            if isinstance(group, MasterTableGroup):
                self._run_master_group(
                    group,
                    only_table=only_table,
                    dry_run=dry_run,
                    extract_only=extract_only,
                    load_only=load_only,
                )
            elif isinstance(group, DateTableGroup):
                self._run_date_group(
                    group,
                    now_utc=now_utc,
                    full_load=full_load,
                    only_table=only_table,
                    dry_run=dry_run,
                    extract_only=extract_only,
                    load_only=load_only,
                )

    def _run_master_group(
        self,
        group: MasterTableGroup,
        only_table: str | None,
        dry_run: bool,
        extract_only: bool = False,
        load_only: bool = False,
    ) -> None:
        strategy = self.settings.pipeline.master_replace_strategy
        batch_size = self.settings.pipeline.batch_rows
        for table in group.tables:
            if only_table and table != only_table:
                continue
            if dry_run:
                logger.info(
                    "[DRY-RUN] Would replace master table '{}' (where='{}', strategy='{}', extract_only={}, load_only={})",
                    table,
                    group.where_clause,
                    strategy,
                    extract_only,
                    load_only,
                )
                continue

            t0 = time.monotonic()
            tag = "master"
            if load_only:
                parts = self.parquet_store.list_table_parts(table, tag=tag)
                if not parts:
                    logger.warning("No Parquet backup found for master table '{}'; skipping", table)
                    continue
                with loading_spinner(f"Loading master '{table}' from {len(parts)} Parquet file(s)"):
                    inserted = self.clickhouse.replace_master_stream(
                        table,
                        self.parquet_store.iter_tables(parts),
                        strategy=strategy,
                    )
            else:
                logger.info("Extracting master table '{}' -> Parquet (where='{}')", table, group.where_clause)
                written_parts = []
                total_rows = 0
                total_pq_bytes = 0
                with loading_spinner(f"Extracting master '{table}' MSSQL -> Parquet"):
                    for part_num, arrow_tbl in enumerate(
                        self.mssql.iter_master(
                            table,
                            where_clause=group.where_clause,
                            batch_size=batch_size,
                        ),
                        start=1,
                    ):
                        part_path = self.parquet_store.write_part(table, tag, part_num, arrow_tbl)
                        written_parts.append(part_path)
                        total_rows += arrow_tbl.num_rows
                        total_pq_bytes += part_path.stat().st_size

                if extract_only:
                    elapsed = max(time.monotonic() - t0, 0.001)
                    logger.info(
                        "Extracted master '{}' to {} Parquet part(s): {} rows | {:.2f} MB in {:.1f}s",
                        table,
                        len(written_parts),
                        total_rows,
                        total_pq_bytes / (1024 * 1024),
                        elapsed,
                    )
                    continue

                with loading_spinner(f"Loading master '{table}' Parquet -> ClickHouse"):
                    inserted = self.clickhouse.replace_master_stream(
                        table,
                        self.parquet_store.iter_tables(written_parts),
                        strategy=strategy,
                    )

            elapsed = max(time.monotonic() - t0, 0.001)
            logger.info(
                "Replaced master table '{}': {} rows in {:.1f}s ({:,.0f} rows/s)",
                table,
                inserted,
                elapsed,
                inserted / elapsed,
            )

    def _run_date_group(
        self,
        group: DateTableGroup,
        now_utc: datetime,
        full_load: bool,
        only_table: str | None,
        dry_run: bool,
        extract_only: bool = False,
        load_only: bool = False,
    ) -> None:
        window_days = self.settings.pipeline.window_days
        sleep_secs = self.tables_config.month_sleep_seconds

        for table in group.tables:
            if only_table and table != only_table:
                continue

            if load_only:
                parts = self.parquet_store.list_table_parts(table)
                if not parts:
                    logger.warning("No Parquet backup files found for '{}' in {}", table, self.parquet_store.base_dir / table)
                    continue
                if dry_run:
                    logger.info("[DRY-RUN] Would load {} Parquet file(s) into '{}'", len(parts), table)
                    continue
                if full_load:
                    self.clickhouse.truncate_if_exists(table)
                self._load_parquet_parts(table=table, date_column=group.date_column, parts=parts)
                continue

            start_from = self._resolve_start_time(table, group.initial_from, full_load)
            if start_from >= now_utc:
                logger.info("Table '{}' is already up to date ({})", table, format_utc_iso(start_from))
                continue

            logger.info(
                "Syncing '{}' on '{}' from {} to {} (parquet_dir='{}')",
                table,
                group.date_column,
                format_utc_iso(start_from),
                format_utc_iso(now_utc),
                self.parquet_store.base_dir,
            )

            if full_load:
                if dry_run:
                    if not extract_only:
                        logger.info("[DRY-RUN] Would truncate existing table '{}' (full_load=true)", table)
                    logger.info(
                        "[DRY-RUN] {} full_load window [{} -> {})",
                        table,
                        format_utc_iso(start_from),
                        format_utc_iso(now_utc),
                    )
                    continue

                if not extract_only:
                    self.clickhouse.truncate_if_exists(table)
                total_rows = self._stream_window(
                    table=table,
                    date_column=group.date_column,
                    window_start=start_from,
                    window_end=now_utc,
                    log_batches=True,
                    extract_only=extract_only,
                )
                if not extract_only:
                    self.checkpoints.set(table, now_utc)
                logger.info(
                    "Table '{}' full_load [{} -> {}) complete: {} rows",
                    table,
                    format_utc_iso(start_from),
                    format_utc_iso(now_utc),
                    total_rows,
                )
                continue

            months = list(iter_monthly_windows(start_from, now_utc))
            for idx, (m_start, m_end) in enumerate(months):
                month_rows = 0
                for sub_start, sub_end in iter_sub_windows(m_start, m_end, window_days):
                    if dry_run:
                        logger.info(
                            "[DRY-RUN] {} window [{} -> {})",
                            table,
                            format_utc_iso(sub_start),
                            format_utc_iso(sub_end),
                        )
                        continue

                    total_rows = self._stream_window(
                        table=table,
                        date_column=group.date_column,
                        window_start=sub_start,
                        window_end=sub_end,
                        log_batches=False,
                        extract_only=extract_only,
                    )
                    month_rows += total_rows
                    if not extract_only:
                        self.checkpoints.set(table, sub_end)

                if not dry_run:
                    logger.info(
                        "Table '{}' month [{} -> {}): {} rows",
                        table,
                        format_utc_iso(m_start),
                        format_utc_iso(m_end),
                        month_rows,
                    )

                if idx < len(months) - 1 and sleep_secs > 0 and not dry_run:
                    logger.info("Sleeping {}s between monthly windows for '{}'", sleep_secs, table)
                    with loading_spinner(f"Waiting {sleep_secs}s before next month for '{table}'"):
                        time.sleep(sleep_secs)

    def _load_parquet_parts(
        self,
        table: str,
        date_column: str,
        parts: list,
    ) -> int:
        t0 = time.monotonic()
        total_rows = 0
        total_pq_bytes = 0
        with loading_spinner(f"Loading '{table}' from {len(parts)} Parquet part(s)"):
            for part_path in parts:
                total_pq_bytes += part_path.stat().st_size
                arrow_tbl = self.parquet_store.iter_tables([part_path])
                for tbl in arrow_tbl:
                    self.clickhouse.ensure_table(table, tbl.schema, date_column=date_column)
                    total_rows += self.clickhouse.insert_arrow(table, tbl)
        elapsed = max(time.monotonic() - t0, 0.001)
        logger.info(
            "Loaded '{}' from {} Parquet part(s): {} rows | {:.2f} MB in {:.1f}s ({:,.0f} rows/s)",
            table,
            len(parts),
            total_rows,
            total_pq_bytes / (1024 * 1024),
            elapsed,
            total_rows / elapsed,
        )
        return total_rows

    def _stream_window(
        self,
        table: str,
        date_column: str,
        window_start: datetime,
        window_end: datetime,
        log_batches: bool = False,
        extract_only: bool = False,
    ) -> int:
        window_label = f"{table} [{format_utc_iso(window_start)} -> {format_utc_iso(window_end)})"
        tag = window_tag(window_start, window_end)
        batch_size = self.settings.pipeline.batch_rows
        total_rows = 0
        total_bytes = 0
        total_pq_bytes = 0
        read_s = 0.0
        parquet_s = 0.0
        write_s = 0.0
        batch_num = 0

        with loading_spinner(f"Streaming {window_label}"):
            batch_iter = self.mssql.iter_date_window(
                table=table,
                date_column=date_column,
                window_start=window_start,
                window_end=window_end,
                batch_size=batch_size,
            )
            while True:
                t_read = time.monotonic()
                try:
                    arrow_tbl = next(batch_iter)
                except StopIteration:
                    read_s += time.monotonic() - t_read
                    break
                batch_read_s = time.monotonic() - t_read
                read_s += batch_read_s

                batch_num += 1
                total_bytes += arrow_tbl.nbytes

                t_pq = time.monotonic()
                part_path = self.parquet_store.write_part(table, tag, batch_num, arrow_tbl)
                batch_pq_s = time.monotonic() - t_pq
                parquet_s += batch_pq_s
                part_bytes = part_path.stat().st_size
                total_pq_bytes += part_bytes

                if extract_only:
                    inserted = arrow_tbl.num_rows
                    batch_write_s = 0.0
                else:
                    t_write = time.monotonic()
                    self.clickhouse.ensure_table(
                        table,
                        arrow_tbl.schema,
                        date_column=date_column,
                    )
                    inserted = self.clickhouse.insert_arrow(table, arrow_tbl)
                    batch_write_s = time.monotonic() - t_write
                    write_s += batch_write_s

                total_rows += inserted

                if log_batches and inserted > 0:
                    total_pq_mb = total_pq_bytes / (1024 * 1024)
                    logger.info(
                        "Table '{}' batch #{}: +{} rows | total={} rows | parquet={:.2f} MB ({}) | "
                        "read={:.1f}s ({:,.0f} rows/s) | pq={:.1f}s | write={:.1f}s",
                        table,
                        batch_num,
                        inserted,
                        total_rows,
                        total_pq_mb,
                        part_path.name,
                        batch_read_s,
                        inserted / max(batch_read_s, 0.001),
                        batch_pq_s,
                        batch_write_s,
                    )

        size_mb = total_bytes / (1024 * 1024)
        pq_mb = total_pq_bytes / (1024 * 1024)
        read_rate = total_rows / max(read_s, 0.001)
        read_mb_s = size_mb / max(read_s, 0.001)
        write_rate = total_rows / max(write_s, 0.001)
        write_mb_s = size_mb / max(write_s, 0.001)
        logger.info(
            "Table '{}' window [{} -> {}): {} rows | raw={:.2f} MB | parquet={:.2f} MB | "
            "read={:.1f}s ({:,.0f} rows/s, {:.2f} MB/s) | pq={:.1f}s | "
            "write={:.1f}s ({:,.0f} rows/s, {:.2f} MB/s)",
            table,
            format_utc_iso(window_start),
            format_utc_iso(window_end),
            total_rows,
            size_mb,
            pq_mb,
            read_s,
            read_rate,
            read_mb_s,
            parquet_s,
            write_s,
            write_rate,
            write_mb_s,
        )
        return total_rows

    def _resolve_start_time(
        self,
        table: str,
        initial_from: datetime,
        full_load: bool,
    ) -> datetime:
        if full_load:
            return self.tables_config.full_load_from
        saved = self.checkpoints.get(table)
        return saved if saved is not None else initial_from
