from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from el_clickhouse.checkpoints import CheckpointStore
from el_clickhouse.config import (
    AppSettings,
    DateTableGroup,
    MasterTableGroup,
    load_tables_config,
)
from el_clickhouse.pipeline import iter_monthly_windows, iter_sub_windows


def test_load_tables_config() -> None:
    cfg = load_tables_config(Path("config/tables.yml"))
    assert cfg.full_load is True
    assert cfg.month_sleep_seconds == 5.0
    assert cfg.table_types == [
        "with_create_date_and_update_date",
        "with_visit_date",
        "master",
        "with_update_date",
    ]
    assert isinstance(cfg.groups["master"], MasterTableGroup)
    assert "Master_Store" in cfg.groups["master"].tables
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
