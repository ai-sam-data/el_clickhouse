from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa

from el_clickhouse.checkpoints import CheckpointStore
from el_clickhouse.clickhouse import arrow_type_to_clickhouse, build_create_table_sql
from el_clickhouse.config import (
    AppSettings,
    DateTableGroup,
    MasterTableGroup,
    load_tables_config,
)
from el_clickhouse.pipeline import iter_monthly_windows, iter_sub_windows


def test_load_tables_config() -> None:
    cfg = load_tables_config(Path("config/tables.yml"))
    assert cfg.full_load is False
    assert cfg.month_sleep_seconds == 5.0
    assert cfg.table_types == [
        "with_create_date_and_update_date",
        "with_visit_date",
        "master",
        "with_update_date",
    ]
    assert isinstance(cfg.groups["master"], MasterTableGroup)
    assert "Master_Store" in cfg.groups["master"].tables
    assert isinstance(cfg.groups["with_create_date_and_update_date"], DateTableGroup)
    assert cfg.groups["with_create_date_and_update_date"].fallback_date_column == "CreateDate"
    assert isinstance(cfg.groups["with_visit_date"], DateTableGroup)
    assert cfg.groups["with_visit_date"].date_column == "VisitDate"
    assert isinstance(cfg.groups["with_update_date"], DateTableGroup)
    assert cfg.groups["with_update_date"].date_column == "update_date"


def test_load_settings_from_toml(tmp_path: Path) -> None:
    toml_file = tmp_path / "settings.toml"
    toml_file.write_text(
        """
[mssql]
host = "10.0.0.5"
port = 1433
database = "SalesDB"
schema = "dbo"
username = "etl_user"
password = "p@ss/word"

[clickhouse]
host = "10.0.0.6"
port = 8123
database = "analytics"
username = "default"
password = ""

[pipeline]
window_days = 2
batch_rows = 100000
""",
        encoding="utf-8",
    )
    settings = AppSettings.from_toml(toml_file)
    assert settings.mssql.host == "10.0.0.5"
    assert "p%40ss%2Fword" in settings.mssql.connection_uri()
    assert "trustServerCertificate=true" in settings.mssql.connection_uri()
    assert "Server=10.0.0.5,1433;" in settings.mssql.odbc_connection_string()
    assert "TrustServerCertificate=yes;" in settings.mssql.odbc_connection_string()
    assert settings.clickhouse.database == "analytics"
    assert settings.pipeline.window_days == 2
    assert settings.pipeline.batch_rows == 100_000


def test_checkpoint_store_atomic_roundtrip(tmp_path: Path) -> None:
    cp_path = tmp_path / "state" / "checkpoints.json"
    store = CheckpointStore(cp_path)
    assert store.get("T_StoreCoverage") is None

    ts = datetime(2026, 2, 1, 0, 0, 0, tzinfo=timezone.utc)
    store.set("T_StoreCoverage", ts)

    reloaded = CheckpointStore(cp_path)
    assert reloaded.get("T_StoreCoverage") == ts


def test_monthly_and_sub_windows() -> None:
    start = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    end = datetime(2026, 3, 5, 0, 0, 0, tzinfo=timezone.utc)
    months = list(iter_monthly_windows(start, end))
    assert len(months) == 3
    assert months[0] == (
        datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc),
        datetime(2026, 2, 1, 0, 0, tzinfo=timezone.utc),
    )
    assert months[-1][1] == end

    subs = list(iter_sub_windows(months[0][0], months[0][1], window_days=10))
    assert len(subs) == 4
    assert subs[0][0] == months[0][0]
    assert subs[-1][1] == months[0][1]


def test_build_create_table_sql_date_and_master() -> None:
    schema = pa.schema(
        [
            pa.field("ID", pa.int64(), nullable=False),
            pa.field("Amount", pa.decimal128(18, 2), nullable=True),
            pa.field("UpdateDate", pa.timestamp("ms"), nullable=True),
            pa.field("Note", pa.string(), nullable=True),
        ]
    )
    assert arrow_type_to_clickhouse(pa.int64(), nullable=False) == "Int64"
    assert arrow_type_to_clickhouse(pa.decimal128(18, 2), nullable=True) == "Nullable(Decimal(18, 2))"

    date_ddl = build_create_table_sql("EmamiOneApp", "T_StockSingleKPI", schema, date_column="UpdateDate")
    assert "CREATE TABLE IF NOT EXISTS `EmamiOneApp`.`T_StockSingleKPI`" in date_ddl
    assert "ENGINE = ReplacingMergeTree()" in date_ddl
    assert "PARTITION BY toYYYYMM(ifNull(`UpdateDate`" in date_ddl
    assert "ORDER BY (`UpdateDate`, `ID`)" in date_ddl
    assert "SETTINGS allow_nullable_key = 1" in date_ddl

    master_ddl = build_create_table_sql("EmamiOneApp", "Master_Store", schema)
    assert "CREATE TABLE IF NOT EXISTS `EmamiOneApp`.`Master_Store`" in master_ddl
    assert "ORDER BY tuple()" in master_ddl


def test_full_load_truncates_date_table_once(tmp_path: Path) -> None:
    from unittest.mock import MagicMock

    from el_clickhouse.pipeline import ELPipeline

    toml_file = tmp_path / "settings.toml"
    parquet_dir = tmp_path / "backups" / "parquet"
    toml_file.write_text(
        f"""
[mssql]
database = "SalesDB"
username = "u"
password = "p"

[clickhouse]
database = "EmamiOneApp"

[pipeline]
window_days = 31
parquet_dir = "{parquet_dir.as_posix()}"
""",
        encoding="utf-8",
    )
    settings = AppSettings.from_toml(toml_file)
    tables_cfg = load_tables_config(Path("config/tables.yml"))
    tables_cfg.full_load = True
    tables_cfg.full_load_from = datetime(2026, 12, 20, 0, 0, 0, tzinfo=timezone.utc)
    tables_cfg.month_sleep_seconds = 0

    cp = CheckpointStore(tmp_path / "checkpoints.json")
    mssql = MagicMock()
    mssql.iter_date_window.return_value = iter([pa.table({"VisitDate": [datetime(2026, 12, 21, tzinfo=timezone.utc)]})])
    mssql.count_date_window.return_value = 1
    ch = MagicMock()
    ch.insert_arrow.return_value = 1
    ch.count_table.return_value = 1

    pipeline = ELPipeline(settings, tables_cfg, cp, mssql, ch)
    summary = pipeline.run(only_type="with_visit_date", only_table="T_StoreCoverage", force_full_load=True)
    assert summary.ok
    assert summary.succeeded == ["T_StoreCoverage"]

    ch.truncate_if_exists.assert_called_once_with("T_StoreCoverage")
    ch.ensure_table.assert_called_once()
    ch.insert_arrow.assert_called_once()
    saved_parts = list((parquet_dir / "T_StoreCoverage").rglob("*.parquet"))
    assert len(saved_parts) == 1
    assert (parquet_dir / "T_StoreCoverage" / "manifest.json").exists()

    # Drop an unmanifested stale parquet file — --load-only must ignore it
    stale_dir = parquet_dir / "T_StoreCoverage" / "stale_run"
    stale_dir.mkdir(parents=True, exist_ok=True)
    (stale_dir / "part_00001.parquet").write_bytes(saved_parts[0].read_bytes())

    # Verify --load-only skips MSSQL and reloads only active manifest parts
    mssql_load_only = MagicMock()
    ch_load_only = MagicMock()
    ch_load_only.insert_arrow.return_value = 1
    pipeline_load = ELPipeline(settings, tables_cfg, cp, mssql_load_only, ch_load_only)
    summary_load = pipeline_load.run(only_type="with_visit_date", only_table="T_StoreCoverage", load_only=True)
    assert summary_load.ok
    mssql_load_only.iter_date_window.assert_not_called()
    ch_load_only.insert_arrow.assert_called_once()


def test_process_lock_prevents_overlap(tmp_path: Path) -> None:
    import pytest

    from el_clickhouse.lock import LockAlreadyHeldError, ProcessLock

    lock_file = tmp_path / "state" / "run.lock"
    lock1 = ProcessLock(lock_file)
    lock2 = ProcessLock(lock_file)
    lock1.acquire()
    try:
        with pytest.raises(LockAlreadyHeldError):
            lock2.acquire()
    finally:
        lock1.release()

    # Re-acquiring succeeds once released
    with lock2:
        assert lock_file.exists()


def test_error_isolation_and_incremental_overlap(tmp_path: Path) -> None:
    from unittest.mock import MagicMock

    from el_clickhouse.pipeline import ELPipeline

    toml_file = tmp_path / "settings.toml"
    parquet_dir = tmp_path / "backups" / "parquet"
    toml_file.write_text(
        f"""
[mssql]
database = "SalesDB"
username = "u"
password = "p"

[clickhouse]
database = "EmamiOneApp"

[pipeline]
window_days = 31
incremental_overlap_minutes = 15
validate_counts = false
parquet_dir = "{parquet_dir.as_posix()}"
""",
        encoding="utf-8",
    )
    settings = AppSettings.from_toml(toml_file)
    tables_cfg = load_tables_config(Path("config/tables.yml"))
    tables_cfg.month_sleep_seconds = 0

    cp = CheckpointStore(tmp_path / "checkpoints.json")
    cp.set("T_StoreCoverage", datetime(2026, 12, 29, 10, 0, 0, tzinfo=timezone.utc))

    mssql = MagicMock()

    def _side_effect(table: str, **_kwargs):
        if table == "T_StoreCoverage":
            raise RuntimeError("boom")
        return iter([pa.table({"VisitDate": [datetime(2026, 12, 29, 10, 0, tzinfo=timezone.utc)]})])

    mssql.iter_date_window.side_effect = _side_effect
    ch = MagicMock()
    ch.insert_arrow.return_value = 1

    pipeline = ELPipeline(settings, tables_cfg, cp, mssql, ch)
    summary = pipeline.run(only_type="with_visit_date", force_incremental=True)

    assert not summary.ok
    assert "T_StoreCoverage" in summary.failed
    assert "Mapping_JourneyPlan" in summary.succeeded

    # Check incremental overlap rewind on T_StoreCoverage
    first_call_kwargs = mssql.iter_date_window.call_args_list[0].kwargs
    assert first_call_kwargs["window_start"] == datetime(2026, 12, 29, 9, 45, 0, tzinfo=timezone.utc)
