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
    ) -> None:
        self.settings = settings
        self.tables_config = tables_config
        self.checkpoints = checkpoints
        self.mssql = mssql
        self.clickhouse = clickhouse

    def run(
        self,
        only_type: str | None = None,
        only_table: str | None = None,
        force_full_load: bool = False,
        dry_run: bool = False,
    ) -> None:
        """Execute the configured table_types in order."""
        now_utc = datetime.now(timezone.utc)
        full_load = force_full_load or self.tables_config.full_load

        for type_name in self.tables_config.table_types:
            if only_type and type_name != only_type:
                continue

            group = self.tables_config.groups[type_name]
            logger.info("Processing table_type='{}' ({} tables)", type_name, len(group.tables))

            if isinstance(group, MasterTableGroup):
                self._run_master_group(group, only_table=only_table, dry_run=dry_run)
            elif isinstance(group, DateTableGroup):
                self._run_date_group(
                    group,
                    now_utc=now_utc,
                    full_load=full_load,
                    only_table=only_table,
                    dry_run=dry_run,
                )

    def _run_master_group(
        self,
        group: MasterTableGroup,
        only_table: str | None,
        dry_run: bool,
    ) -> None:
        strategy = self.settings.pipeline.master_replace_strategy
        batch_size = self.settings.pipeline.batch_rows
        for table in group.tables:
            if only_table and table != only_table:
                continue
            if dry_run:
                logger.info(
                    "[DRY-RUN] Would replace master table '{}' (where='{}', strategy='{}')",
                    table,
                    group.where_clause,
                    strategy,
                )
                continue

            logger.info("Loading master table '{}' (where='{}')", table, group.where_clause)
            t0 = time.monotonic()
            with loading_spinner(f"Streaming master '{table}' MSSQL -> ClickHouse"):
                batches = self.mssql.iter_master(
                    table,
                    where_clause=group.where_clause,
                    batch_size=batch_size,
                )
                inserted = self.clickhouse.replace_master_stream(
                    table,
                    batches,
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
    ) -> None:
        window_days = self.settings.pipeline.window_days
        sleep_secs = self.tables_config.month_sleep_seconds

        for table in group.tables:
            if only_table and table != only_table:
                continue

            start_from = self._resolve_start_time(table, group.initial_from, full_load)
            if start_from >= now_utc:
                logger.info("Table '{}' is already up to date ({})", table, format_utc_iso(start_from))
                continue

            logger.info(
                "Syncing '{}' on '{}' from {} to {}",
                table,
                group.date_column,
                format_utc_iso(start_from),
                format_utc_iso(now_utc),
            )

            if full_load:
                if dry_run:
                    logger.info("[DRY-RUN] Would truncate existing table '{}' (full_load=true)", table)
                    logger.info(
                        "[DRY-RUN] {} full_load window [{} -> {})",
                        table,
                        format_utc_iso(start_from),
                        format_utc_iso(now_utc),
                    )
                    continue

                self.clickhouse.truncate_if_exists(table)
                total_rows = self._stream_window(
                    table=table,
                    date_column=group.date_column,
                    window_start=start_from,
                    window_end=now_utc,
                    log_batches=True,
                )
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
                    )
                    month_rows += total_rows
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

    def _stream_window(
        self,
        table: str,
        date_column: str,
        window_start: datetime,
        window_end: datetime,
        log_batches: bool = False,
    ) -> int:
        window_label = f"{table} [{format_utc_iso(window_start)} -> {format_utc_iso(window_end)})"
        batch_size = self.settings.pipeline.batch_rows
        total_rows = 0
        total_bytes = 0
        read_s = 0.0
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
                    total_mb = total_bytes / (1024 * 1024)
                    logger.info(
                        "Table '{}' batch #{}: +{} rows | total={} rows ({:.2f} MB) | "
                        "read={:.1f}s ({:,.0f} rows/s) | write={:.1f}s",
                        table,
                        batch_num,
                        inserted,
                        total_rows,
                        total_mb,
                        batch_read_s,
                        inserted / max(batch_read_s, 0.001),
                        batch_write_s,
                    )

        size_mb = total_bytes / (1024 * 1024)
        read_rate = total_rows / max(read_s, 0.001)
        read_mb_s = size_mb / max(read_s, 0.001)
        write_rate = total_rows / max(write_s, 0.001)
        write_mb_s = size_mb / max(write_s, 0.001)
        logger.info(
            "Table '{}' sub-window [{} -> {}): {} rows | {:.2f} MB | "
            "read={:.1f}s ({:,.0f} rows/s, {:.2f} MB/s) | "
            "write={:.1f}s ({:,.0f} rows/s, {:.2f} MB/s)",
            table,
            format_utc_iso(window_start),
            format_utc_iso(window_end),
            total_rows,
            size_mb,
            read_s,
            read_rate,
            read_mb_s,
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
