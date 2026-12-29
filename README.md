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
# Run full pipeline (MSSQL -> Parquet backup -> ClickHouse)
uv run el_clickhouse

# Only extract MSSQL -> local Parquet backup (backups/parquet/)
uv run el_clickhouse --extract-only

# Reload ClickHouse directly from local Parquet backup (skips MSSQL)
uv run el_clickhouse --load-only

# Dry run (verify windows & tables without DB calls)
uv run el_clickhouse --dry-run

# Run a single table_type or single table
uv run el_clickhouse --type with_visit_date
uv run el_clickhouse --table T_StoreCoverage

# Force full load from full_load_from
uv run el_clickhouse --full-load
```

## Notes for 150M+ Row Tables
- **Sub-monthly windowing**: `pipeline.window_days` (default `1`) splits each monthly window into daily chunks to bound memory, while still pausing `month_sleep_seconds` between months.
- **Arrow batching**: `pipeline.batch_rows` (default `250000`) slices Arrow tables into bounded chunks for `clickhouse-connect` `insert_arrow` with `lz4` compression.
- **Atomic `master` replace**: `master_replace_strategy = "exchange_tables"` loads into `<table>__staging` and runs `EXCHANGE TABLES` for zero-downtime swaps.
- **Checkpoints & Logs**: Saved atomically in `state/checkpoints.json` and rotated via `loguru` in `logs/`.
