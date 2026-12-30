from __future__ import annotations

import itertools
import sys
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

from dateutil.relativedelta import relativedelta
from loguru import logger

from el_clickhouse.alerts import send_alert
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


@dataclass
class RunSummary:
    succeeded: list[str] = field(default_factory=list)
    failed: dict[str, str] = field(default_factory=dict)
    skipped: list[str] = field(default_factory=list)
    mismatches: dict[str, str] = field(default_factory=dict)
    total_rows: int = 0
    started_at: float = field(default_factory=time.monotonic)
    interrupted: bool = False

    @property
    def elapsed_s(self) -> float:
        return time.monotonic() - self.started_at

    @property
    def ok(self) -> bool:
        return not self.failed and not self.mismatches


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
    """Orchestrates MSSQL -> Parquet backup -> ClickHouse with full production safeguards."""

    def __init__(
        self,
        settings: AppSettings,
        tables_config: TablesConfig,
        checkpoints: CheckpointStore,
        mssql: MssqlReader,
        clickhouse: ClickHouseWriter,
        parquet_store: ParquetBackupStore | None = None,
        stop_event: threading.Event | None = None,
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
        self.stop_event = stop_event or threading.Event()

    def run(
        self,
        only_type: str | None = None,
        only_table: str | None = None,
        force_full_load: bool = False,
        force_incremental: bool = False,
        dry_run: bool = False,
        extract_only: bool = False,
        load_only: bool = False,
    ) -> RunSummary:
        """Execute configured table_types with error isolation and summary reporting."""
        if extract_only and load_only:
            raise ValueError("Cannot use --extract-only and --load-only together")
        if force_full_load and force_incremental:
            raise ValueError("Cannot use --full-load and --incremental together")

        if force_full_load:
            full_load = True
        elif force_incremental:
            full_load = False
        else:
            full_load = self.tables_config.full_load

        now_utc = datetime.now(timezone.utc)
        summary = RunSummary()
        mode = "full_load" if full_load else "incremental"
        logger.info("Pipeline mode='{}' (dry_run={}, extract_only={}, load_only={})", mode, dry_run, extract_only, load_only)

        for type_name in self.tables_config.table_types:
            if self.stop_event.is_set():
                summary.interrupted = True
                logger.warning("Shutdown requested — stopping before table_type='{}'", type_name)
                break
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
                    summary=summary,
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
                    summary=summary,
                )

        self._log_summary(summary, dry_run=dry_run)
        if not dry_run and (summary.failed or summary.mismatches):
            send_alert(
                self.settings.pipeline.alert_webhook_url,
                self._format_alert(summary, mode),
            )
        return summary

    def _run_master_group(
        self,
        group: MasterTableGroup,
        only_table: str | None,
        dry_run: bool,
        extract_only: bool,
        load_only: bool,
        summary: RunSummary,
    ) -> None:
        strategy = self.settings.pipeline.master_replace_strategy
        batch_size = self.settings.pipeline.batch_rows
        for table in group.tables:
            if self.stop_event.is_set():
                summary.interrupted = True
                logger.warning("Shutdown requested — stopping before master '{}'", table)
                break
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

            try:
                t0 = time.monotonic()
                tag = "master"
                if load_only:
                    parts = self.parquet_store.read_active_parts(table, tag=tag)
                    if not parts:
                        logger.warning("No Parquet backup found for master table '{}'; skipping", table)
                        summary.skipped.append(table)
                        continue
                    with loading_spinner(f"Loading master '{table}' from {len(parts)} Parquet file(s)"):
                        inserted = self.clickhouse.replace_master_stream(
                            table,
                            self.parquet_store.iter_tables(parts),
                            strategy=strategy,
                        )
                else:
                    logger.info("Extracting master table '{}' -> Parquet (where='{}')", table, group.where_clause)
                    self.parquet_store.clear_window(table, tag)
                    written_parts: list[Path] = []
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

                    self.parquet_store.write_manifest(table, tag, written_parts, total_rows, complete=True)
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
                        summary.succeeded.append(table)
                        summary.total_rows += total_rows
                        continue

                    with loading_spinner(f"Loading master '{table}' Parquet -> ClickHouse"):
                        inserted = self.clickhouse.replace_master_stream(
                            table,
                            self.parquet_store.iter_tables(written_parts),
                            strategy=strategy,
                        )

                    if self.settings.pipeline.validate_counts:
                        self._validate_master_counts(table, group.where_clause, total_rows, summary)

                elapsed = max(time.monotonic() - t0, 0.001)
                logger.info(
                    "Replaced master table '{}': {} rows in {:.1f}s ({:,.0f} rows/s)",
                    table,
                    inserted,
                    elapsed,
                    inserted / elapsed,
                )
                summary.succeeded.append(table)
                summary.total_rows += inserted
            except Exception as exc:
                logger.exception("Master table '{}' failed: {}", table, exc)
                summary.failed[table] = str(exc)

    def _run_date_group(
        self,
        group: DateTableGroup,
        now_utc: datetime,
        full_load: bool,
        only_table: str | None,
        dry_run: bool,
        extract_only: bool,
        load_only: bool,
        summary: RunSummary,
    ) -> None:
        window_days = self.settings.pipeline.window_days
        sleep_secs = self.tables_config.month_sleep_seconds

        for table in group.tables:
            if self.stop_event.is_set():
                summary.interrupted = True
                logger.warning("Shutdown requested — stopping before '{}'", table)
                break
            if only_table and table != only_table:
                continue

            try:
                if load_only:
                    parts = self.parquet_store.read_active_parts(table)
                    if not parts:
                        logger.warning(
                            "No Parquet backup files found for '{}' in {}",
                            table,
                            self.parquet_store.base_dir / table,
                        )
                        summary.skipped.append(table)
                        continue
                    if dry_run:
                        logger.info("[DRY-RUN] Would load {} Parquet file(s) into '{}'", len(parts), table)
                        continue
                    if full_load:
                        self.clickhouse.truncate_if_exists(table)
                    loaded = self._load_parquet_parts(
                        table=table,
                        date_column=group.date_column,
                        parts=parts,
                    )
                    summary.succeeded.append(table)
                    summary.total_rows += loaded
                    continue

                start_from = self._resolve_start_time(table, group.initial_from, full_load)
                if start_from >= now_utc:
                    logger.info("Table '{}' is already up to date ({})", table, format_utc_iso(start_from))
                    summary.skipped.append(table)
                    continue

                logger.info(
                    "Syncing '{}' on '{}' (fallback='{}') from {} to {} (parquet_dir='{}')",
                    table,
                    group.date_column,
                    group.fallback_date_column,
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

                    self.parquet_store.clear_table(table)
                    if not extract_only:
                        self.clickhouse.truncate_if_exists(table)
                    total_rows, parts = self._stream_window(
                        table=table,
                        date_column=group.date_column,
                        fallback_date_column=group.fallback_date_column,
                        window_start=start_from,
                        window_end=now_utc,
                        log_batches=True,
                        extract_only=extract_only,
                    )
                    if self.stop_event.is_set():
                        summary.interrupted = True
                        self.parquet_store.write_manifest(
                            table,
                            window_tag(start_from, now_utc),
                            parts,
                            total_rows,
                            complete=False,
                        )
                        break

                    self.parquet_store.write_manifest(
                        table,
                        window_tag(start_from, now_utc),
                        parts,
                        total_rows,
                        complete=True,
                    )
                    if not extract_only:
                        self.checkpoints.set(table, now_utc)
                        if self.settings.pipeline.validate_counts:
                            self._validate_date_counts(
                                table=table,
                                date_column=group.date_column,
                                fallback_date_column=group.fallback_date_column,
                                window_start=start_from,
                                window_end=now_utc,
                                loaded_rows=total_rows,
                                full_load=True,
                                summary=summary,
                            )
                    logger.info(
                        "Table '{}' full_load [{} -> {}) complete: {} rows",
                        table,
                        format_utc_iso(start_from),
                        format_utc_iso(now_utc),
                        total_rows,
                    )
                    summary.succeeded.append(table)
                    summary.total_rows += total_rows
                    continue

                # Incremental mode: monthly + sub-window chunking
                table_rows = 0
                months = list(iter_monthly_windows(start_from, now_utc))
                for idx, (m_start, m_end) in enumerate(months):
                    if self.stop_event.is_set():
                        summary.interrupted = True
                        break
                    month_rows = 0
                    for sub_start, sub_end in iter_sub_windows(m_start, m_end, window_days):
                        if self.stop_event.is_set():
                            summary.interrupted = True
                            break
                        if dry_run:
                            logger.info(
                                "[DRY-RUN] {} window [{} -> {})",
                                table,
                                format_utc_iso(sub_start),
                                format_utc_iso(sub_end),
                            )
                            continue

                        total_rows, _parts = self._stream_window(
                            table=table,
                            date_column=group.date_column,
                            fallback_date_column=group.fallback_date_column,
                            window_start=sub_start,
                            window_end=sub_end,
                            log_batches=False,
                            extract_only=extract_only,
                        )
                        month_rows += total_rows
                        table_rows += total_rows
                        if not self.stop_event.is_set() and not extract_only:
                            self.checkpoints.set(table, sub_end)
                            if self.settings.pipeline.validate_counts:
                                self._validate_date_counts(
                                    table=table,
                                    date_column=group.date_column,
                                    fallback_date_column=group.fallback_date_column,
                                    window_start=sub_start,
                                    window_end=sub_end,
                                    loaded_rows=total_rows,
                                    full_load=False,
                                    summary=summary,
                                )

                    if not dry_run:
                        logger.info(
                            "Table '{}' month [{} -> {}): {} rows",
                            table,
                            format_utc_iso(m_start),
                            format_utc_iso(m_end),
                            month_rows,
                        )

                    if idx < len(months) - 1 and sleep_secs > 0 and not dry_run and not self.stop_event.is_set():
                        logger.info("Sleeping {}s between monthly windows for '{}'", sleep_secs, table)
                        with loading_spinner(f"Waiting {sleep_secs}s before next month for '{table}'"):
                            time.sleep(sleep_secs)

                if not dry_run and not self.stop_event.is_set():
                    summary.succeeded.append(table)
                    summary.total_rows += table_rows
            except Exception as exc:
                logger.exception("Date table '{}' failed: {}", table, exc)
                summary.failed[table] = str(exc)

    def _validate_master_counts(
        self,
        table: str,
        where_clause: str,
        loaded_rows: int,
        summary: RunSummary,
    ) -> None:
        mssql_count = self.mssql.count_master(table, where_clause=where_clause)
        ch_count = self.clickhouse.count_table(table)
        if mssql_count == loaded_rows == ch_count:
            logger.info("Count check OK '{}': mssql={} | loaded={} | clickhouse={}", table, mssql_count, loaded_rows, ch_count)
        else:
            msg = f"mssql={mssql_count} loaded={loaded_rows} clickhouse={ch_count}"
            logger.warning("Count check MISMATCH '{}': {}", table, msg)
            summary.mismatches[table] = msg

    def _validate_date_counts(
        self,
        table: str,
        date_column: str,
        fallback_date_column: str | None,
        window_start: datetime,
        window_end: datetime,
        loaded_rows: int,
        full_load: bool,
        summary: RunSummary,
    ) -> None:
        mssql_count = self.mssql.count_date_window(
            table=table,
            date_column=date_column,
            window_start=window_start,
            window_end=window_end,
            fallback_date_column=fallback_date_column,
        )
        ch_count = self.clickhouse.count_table(table)
        ok = (mssql_count == loaded_rows == ch_count) if full_load else (mssql_count == loaded_rows and ch_count >= loaded_rows)
        if ok:
            logger.info(
                "Count check OK '{}': mssql={} | loaded={} | clickhouse={}",
                table,
                mssql_count,
                loaded_rows,
                ch_count,
            )
        else:
            msg = f"mssql={mssql_count} loaded={loaded_rows} clickhouse={ch_count}"
            logger.warning("Count check MISMATCH '{}': {}", table, msg)
            summary.mismatches[table] = msg

    def _load_parquet_parts(
        self,
        table: str,
        date_column: str,
        parts: list[Path],
    ) -> int:
        t0 = time.monotonic()
        total_rows = 0
        total_pq_bytes = 0
        with loading_spinner(f"Loading '{table}' from {len(parts)} Parquet part(s)"):
            for part_path in parts:
                if self.stop_event.is_set():
                    break
                total_pq_bytes += part_path.stat().st_size
                for tbl in self.parquet_store.iter_tables([part_path]):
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
        fallback_date_column: str | None = None,
        log_batches: bool = False,
        extract_only: bool = False,
    ) -> tuple[int, list[Path]]:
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
        written_parts: list[Path] = []

        with loading_spinner(f"Streaming {window_label}"):
            batch_iter = self.mssql.iter_date_window(
                table=table,
                date_column=date_column,
                window_start=window_start,
                window_end=window_end,
                batch_size=batch_size,
                fallback_date_column=fallback_date_column,
            )
            while not self.stop_event.is_set():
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
                written_parts.append(part_path)
                total_pq_bytes += part_path.stat().st_size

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
        return total_rows, written_parts

    def _resolve_start_time(
        self,
        table: str,
        initial_from: datetime,
        full_load: bool,
    ) -> datetime:
        if full_load:
            return self.tables_config.full_load_from
        saved = self.checkpoints.get(table)
        if saved is None:
            return initial_from
        overlap = timedelta(minutes=self.settings.pipeline.incremental_overlap_minutes)
        return max(initial_from, saved - overlap)

    @staticmethod
    def _log_summary(summary: RunSummary, dry_run: bool) -> None:
        if dry_run:
            logger.info("Dry run finished in {:.1f}s", summary.elapsed_s)
            return
        logger.info(
            "Run summary: succeeded={} | failed={} | skipped={} | mismatches={} | "
            "total_rows={} | interrupted={} | elapsed={:.1f}s",
            len(summary.succeeded),
            len(summary.failed),
            len(summary.skipped),
            len(summary.mismatches),
            summary.total_rows,
            summary.interrupted,
            summary.elapsed_s,
        )
        if summary.failed:
            logger.error("Failed tables: {}", list(summary.failed.keys()))
        if summary.mismatches:
            logger.warning("Count mismatches: {}", summary.mismatches)

    @staticmethod
    def _format_alert(summary: RunSummary, mode: str) -> str:
        lines = [
            f"el_clickhouse ({mode}) completed with issues in {summary.elapsed_s:.1f}s",
            f"succeeded={len(summary.succeeded)}, failed={len(summary.failed)}, mismatches={len(summary.mismatches)}",
        ]
        if summary.failed:
            lines.append("Failed: " + ", ".join(summary.failed.keys()))
        if summary.mismatches:
            lines.append("Mismatches: " + ", ".join(f"{k}({v})" for k, v in summary.mismatches.items()))
        return "\n".join(lines)
