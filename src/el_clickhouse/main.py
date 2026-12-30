from __future__ import annotations

import argparse
import signal
import sys
import threading
from pathlib import Path

from loguru import logger

from el_clickhouse.checkpoints import CheckpointStore
from el_clickhouse.clickhouse import ClickHouseWriter
from el_clickhouse.config import AppSettings, load_tables_config
from el_clickhouse.lock import LockAlreadyHeldError, ProcessLock
from el_clickhouse.mssql import MssqlReader
from el_clickhouse.pipeline import ELPipeline


def configure_logging(log_dir: Path, log_level: str) -> None:
    """Configure loguru console and rotating file sinks."""
    log_dir.mkdir(parents=True, exist_ok=True)
    logger.remove()
    logger.add(
        sys.stderr,
        level=log_level.upper(),
        format="<green>{time:YYYY-MM-DD HH:mm:ss}</green> | <level>{level: <8}</level> | <cyan>{name}</cyan>:<cyan>{line}</cyan> - <level>{message}</level>",
    )
    logger.add(
        log_dir / "el_clickhouse_{time:YYYY-MM-DD}.log",
        level=log_level.upper(),
        rotation="100 MB",
        retention="14 days",
        compression="gz",
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="el_clickhouse",
        description="Extract-Load pipeline from MSSQL to ClickHouse driven by tables.yml and settings.toml.",
    )
    parser.add_argument(
        "--settings",
        type=Path,
        default=Path("config/settings.toml"),
        help="Path to settings TOML file (default: config/settings.toml)",
    )
    parser.add_argument(
        "--tables-config",
        type=Path,
        default=None,
        help="Override path to tables.yml",
    )
    parser.add_argument(
        "--type",
        dest="only_type",
        default=None,
        help="Run only a specific table_type from tables.yml",
    )
    parser.add_argument(
        "--table",
        dest="only_table",
        default=None,
        help="Run only a specific table name",
    )
    parser.add_argument(
        "--full-load",
        action="store_true",
        help="Force full_load from full_load_from regardless of tables.yml setting",
    )
    parser.add_argument(
        "--incremental",
        action="store_true",
        help="Force incremental mode (full_load=false) regardless of tables.yml setting (for cron)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Log planned windows and tables without querying MSSQL or writing to ClickHouse",
    )
    parser.add_argument(
        "--extract-only",
        action="store_true",
        help="Only extract from MSSQL to local Parquet backup files",
    )
    parser.add_argument(
        "--load-only",
        action="store_true",
        help="Skip MSSQL and load existing local Parquet backup files into ClickHouse",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    settings = AppSettings.from_toml(args.settings)
    configure_logging(settings.pipeline.log_dir, settings.pipeline.log_level)

    stop_event = threading.Event()

    def _handle_signal(signum: int, _frame: object) -> None:
        logger.warning("Received signal {} — will stop gracefully after current batch", signum)
        stop_event.set()

    for sig_name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            signal.signal(sig, _handle_signal)

    try:
        lock = ProcessLock(settings.pipeline.lock_path)
        lock.acquire()
    except LockAlreadyHeldError as exc:
        logger.warning("{}", exc)
        return 2

    clickhouse: ClickHouseWriter | None = None
    try:
        logger.info(
            "MSSQL target      : {}:{} | database='{}' | schema='{}' | user='{}'",
            settings.mssql.host,
            settings.mssql.port,
            settings.mssql.database,
            settings.mssql.db_schema,
            settings.mssql.username,
        )
        logger.info(
            "ClickHouse target : {}:{} | database='{}' | user='{}' | secure={}",
            settings.clickhouse.host,
            settings.clickhouse.port,
            settings.clickhouse.database,
            settings.clickhouse.username,
            settings.clickhouse.secure,
        )

        tables_path = args.tables_config or settings.pipeline.tables_config_path
        tables_cfg = load_tables_config(tables_path)
        checkpoints = CheckpointStore(settings.pipeline.checkpoint_path)

        mssql = MssqlReader(settings.mssql, max_retries=settings.pipeline.max_retries)
        clickhouse = ClickHouseWriter(
            settings.clickhouse,
            batch_rows=settings.pipeline.batch_rows,
            max_retries=settings.pipeline.max_retries,
        )

        pipeline = ELPipeline(
            settings=settings,
            tables_config=tables_cfg,
            checkpoints=checkpoints,
            mssql=mssql,
            clickhouse=clickhouse,
            stop_event=stop_event,
        )

        summary = pipeline.run(
            only_type=args.only_type,
            only_table=args.only_table,
            force_full_load=args.full_load,
            force_incremental=args.incremental,
            dry_run=args.dry_run,
            extract_only=args.extract_only,
            load_only=args.load_only,
        )
        return 0 if summary.ok else 1
    finally:
        if clickhouse is not None:
            clickhouse.close()
        lock.release()


if __name__ == "__main__":
    raise SystemExit(main())
