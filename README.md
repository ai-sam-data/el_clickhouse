# el_clickhouse

High-throughput MSSQL-to-ClickHouse Extract-Load (`uv` + Python 3.12+) project designed for **Ubuntu Server** and **150M+ row tables** using streaming Apache Arrow (`mssql-python` `arrow_reader` -> `pyarrow` -> `clickhouse-connect`).

## Setup (Ubuntu Server)

1. Install `uv` if not already installed:
   ```bash
   curl -LsSf https://astral.sh/uv/install.sh | sh
   ```

2. Sync dependencies:
   ```bash
   cd el_clickhouse
   uv sync
   ```

3. Create `config/settings.toml` from `config/settings.example.toml`:
   ```bash
   cp config/settings.example.toml config/settings.toml
   ```
   Update `[mssql]` and `[clickhouse]` credentials in `config/settings.toml` (or override via `EL_MSSQL__PASSWORD` / `EL_CLICKHOUSE__PASSWORD`).

## Usage

```bash
# Run configured mode (tables.yml has full_load: false for incremental cron runs)
uv run el_clickhouse

# Force incremental mode regardless of tables.yml (used by cron/systemd)
uv run el_clickhouse --incremental

# Only extract MSSQL -> local Parquet backup (backups/parquet/)
uv run el_clickhouse --extract-only

# Reload ClickHouse directly from local Parquet backup manifest (skips MSSQL)
uv run el_clickhouse --load-only

# Dry run (verify windows & tables without DB calls)
uv run el_clickhouse --dry-run

# Run a single table_type or single table
uv run el_clickhouse --type with_visit_date
uv run el_clickhouse --table T_StoreCoverage

# Force full load from full_load_from (clears old Parquet parts and truncates ClickHouse)
uv run el_clickhouse --full-load
```

## Ubuntu Cron / Systemd (Incremental Mode)
Ready-to-use files are in `deploy/`:
- **Cron**: `crontab -e` and paste the line from `deploy/el_clickhouse.cron`.
- **Systemd timer**:
  ```bash
  chmod +x deploy/run_incremental.sh
  sudo cp deploy/el_clickhouse.service deploy/el_clickhouse.timer /etc/systemd/system/
  sudo systemctl daemon-reload
  sudo systemctl enable --now el_clickhouse.timer
  ```

## Notes for 150M+ Row Tables
- **Deduplication**: Newly created date-based tables use `ReplacingMergeTree` (ordered by `(date_column, Id)` when an `Id` column exists).
- **Manifest & Cleanup**: Full loads clear stale Parquet parts and write an atomic `manifest.json` so `--load-only` never loads leftover duplicates.
- **Locking & Graceful Stop**: Single-instance lock (`state/el_clickhouse.lock`) prevents overlapping runs; `SIGINT`/`SIGTERM` stops cleanly after the current batch.
- **Incremental Safety**: `with_create_date_and_update_date` uses `COALESCE(UpdateDate, CreateDate)` and rewinds checkpoints by `incremental_overlap_minutes` (default `10`).
- **Validation & Alerts**: `validate_counts = true` checks MSSQL vs loaded vs ClickHouse row counts; optional `alert_webhook_url` sends JSON notifications on failures/mismatches.
- **Sub-monthly windowing**: `pipeline.window_days` splits each monthly window into smaller chunks during incremental runs.
- **Arrow batching**: `pipeline.batch_rows` (default `250000`) slices Arrow tables for `clickhouse-connect` `insert_arrow` with `lz4` compression.
- **Atomic `master` replace**: `master_replace_strategy = "exchange_tables"` loads into `<table>__staging` and runs `EXCHANGE TABLES` for zero-downtime swaps.
- **Checkpoints & Logs**: Saved atomically in `state/checkpoints.json` and rotated via `loguru` in `logs/`.
