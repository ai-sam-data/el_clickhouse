from __future__ import annotations

import clickhouse_connect
import pyarrow as pa
from clickhouse_connect.driver.client import Client
from loguru import logger
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from el_clickhouse.config import ClickHouseSettings, validate_identifier


def arrow_type_to_clickhouse(arrow_type: pa.DataType, nullable: bool = True) -> str:
    """Map an Apache Arrow data type to a ClickHouse column type string."""
    if pa.types.is_boolean(arrow_type):
        ch_type = "Bool"
    elif pa.types.is_int8(arrow_type):
        ch_type = "Int8"
    elif pa.types.is_int16(arrow_type):
        ch_type = "Int16"
    elif pa.types.is_int32(arrow_type):
        ch_type = "Int32"
    elif pa.types.is_int64(arrow_type):
        ch_type = "Int64"
    elif pa.types.is_uint8(arrow_type):
        ch_type = "UInt8"
    elif pa.types.is_uint16(arrow_type):
        ch_type = "UInt16"
    elif pa.types.is_uint32(arrow_type):
        ch_type = "UInt32"
    elif pa.types.is_uint64(arrow_type):
        ch_type = "UInt64"
    elif pa.types.is_float32(arrow_type):
        ch_type = "Float32"
    elif pa.types.is_float64(arrow_type):
        ch_type = "Float64"
    elif pa.types.is_decimal(arrow_type):
        ch_type = f"Decimal({arrow_type.precision}, {arrow_type.scale})"
    elif pa.types.is_date(arrow_type):
        ch_type = "Date32"
    elif pa.types.is_timestamp(arrow_type):
        unit_precision = {"s": 0, "ms": 3, "us": 6, "ns": 9}.get(arrow_type.unit, 3)
        if arrow_type.tz:
            ch_type = f"DateTime64({unit_precision}, '{arrow_type.tz}')"
        else:
            ch_type = f"DateTime64({unit_precision})"
    elif pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type):
        ch_type = "String"
    elif (
        pa.types.is_binary(arrow_type)
        or pa.types.is_large_binary(arrow_type)
        or pa.types.is_fixed_size_binary(arrow_type)
    ):
        ch_type = "String"
    elif pa.types.is_null(arrow_type):
        return "Nullable(String)"
    else:
        ch_type = "String"

    return f"Nullable({ch_type})" if nullable else ch_type


def build_create_table_sql(
    database: str,
    table: str,
    schema: pa.Schema,
    date_column: str | None = None,
) -> str:
    """Build a ClickHouse CREATE TABLE IF NOT EXISTS DDL from an Arrow schema."""
    safe_db = validate_identifier(database, "ClickHouse database")
    safe_tbl = validate_identifier(table, "ClickHouse table")
    fq_table = f"`{safe_db}`.`{safe_tbl}`"

    col_defs: list[str] = []
    field_map: dict[str, pa.Field] = {}
    for field in schema:
        safe_col = validate_identifier(field.name, "ClickHouse column")
        ch_type = arrow_type_to_clickhouse(field.type, nullable=field.nullable)
        col_defs.append(f"    `{safe_col}` {ch_type}")
        field_map[field.name] = field

    cols_sql = ",\n".join(col_defs)

    if date_column and date_column in field_map:
        safe_date = validate_identifier(date_column, "ClickHouse date column")
        date_field = field_map[date_column]
        id_field = next((f for name, f in field_map.items() if name.lower() == "id"), None)
        if id_field is not None:
            safe_id = validate_identifier(id_field.name, "ClickHouse id column")
            order_cols = f"(`{safe_date}`, `{safe_id}`)"
            has_nullable_key = date_field.nullable or id_field.nullable
        else:
            order_cols = f"(`{safe_date}`)"
            has_nullable_key = date_field.nullable

        if date_field.nullable:
            part_expr = f"toYYYYMM(ifNull(`{safe_date}`, toDateTime64('1970-01-01 00:00:00', 3)))"
            engine_sql = "ENGINE = ReplacingMergeTree()"
        else:
            part_expr = f"toYYYYMM(`{safe_date}`)"
            engine_sql = f"ENGINE = ReplacingMergeTree(`{safe_date}`)"

        settings_sql = "\nSETTINGS allow_nullable_key = 1" if has_nullable_key else ""
        return (
            f"CREATE TABLE IF NOT EXISTS {fq_table} (\n{cols_sql}\n)\n"
            f"{engine_sql}\n"
            f"PARTITION BY {part_expr}\n"
            f"ORDER BY {order_cols}"
            f"{settings_sql}"
        )

    return (
        f"CREATE TABLE IF NOT EXISTS {fq_table} (\n{cols_sql}\n)\n"
        f"ENGINE = MergeTree()\n"
        f"ORDER BY tuple()"
    )


class ClickHouseWriter:
    """Writes Apache Arrow tables into ClickHouse with batch slicing and atomic swaps."""

    def __init__(
        self,
        settings: ClickHouseSettings,
        batch_rows: int = 250_000,
        max_retries: int = 3,
    ) -> None:
        self.settings = settings
        self.batch_rows = batch_rows
        self.max_retries = max_retries
        self._client: Client | None = None
        self._known_tables: set[str] = set()

    def connect(self) -> Client:
        """Create or return an active ClickHouse client."""
        if self._client is None:
            self._client = clickhouse_connect.get_client(
                host=self.settings.host,
                port=self.settings.port,
                database=self.settings.database,
                username=self.settings.username,
                password=self.settings.password,
                secure=self.settings.secure,
                compress=self.settings.compress,
                connect_timeout=self.settings.connect_timeout,
                send_receive_timeout=self.settings.send_receive_timeout,
            )
        return self._client

    def close(self) -> None:
        """Close the underlying ClickHouse HTTP client."""
        if self._client is not None:
            self._client.close()
            self._client = None

    def _qualified(self, table: str) -> str:
        safe_db = validate_identifier(self.settings.database, "ClickHouse database")
        safe_tbl = validate_identifier(table, "ClickHouse table")
        return f"`{safe_db}`.`{safe_tbl}`"

    def ensure_table(
        self,
        table: str,
        schema: pa.Schema,
        date_column: str | None = None,
    ) -> None:
        """Create the target ClickHouse table from an Arrow schema if it does not exist."""
        if table in self._known_tables:
            return
        client = self.connect()
        fq_table = self._qualified(table)
        exists = int(client.command(f"EXISTS TABLE {fq_table}")) == 1
        if not exists:
            ddl = build_create_table_sql(
                database=self.settings.database,
                table=table,
                schema=schema,
                date_column=date_column,
            )
            logger.info("Creating missing ClickHouse table {}", fq_table)
            logger.debug("DDL for {}:\n{}", fq_table, ddl)
            client.command(ddl)
        self._known_tables.add(table)

    def truncate_if_exists(self, table: str) -> bool:
        """Truncate a ClickHouse table if it already exists. Returns True if truncated."""
        client = self.connect()
        fq_table = self._qualified(table)
        exists = int(client.command(f"EXISTS TABLE {fq_table}")) == 1
        if exists:
            logger.info("Truncating existing ClickHouse table {} (full_load=true)", fq_table)
            client.command(f"TRUNCATE TABLE {fq_table}")
            self._known_tables.add(table)
            return True
        return False

    def count_table(self, table: str) -> int:
        """Return total row count in a ClickHouse table (0 if it does not exist)."""
        client = self.connect()
        fq_table = self._qualified(table)
        if int(client.command(f"EXISTS TABLE {fq_table}")) != 1:
            return 0
        return int(client.command(f"SELECT count() FROM {fq_table}"))

    def insert_arrow(self, table: str, arrow_table: pa.Table) -> int:
        """Insert an Arrow table in bounded row slices and return total rows inserted."""
        total_rows = arrow_table.num_rows
        if total_rows == 0:
            return 0

        fq_table = self._qualified(table)
        inserted = 0
        for offset in range(0, total_rows, self.batch_rows):
            chunk = arrow_table.slice(offset, self.batch_rows)
            self._insert_chunk_with_retry(fq_table, chunk)
            inserted += chunk.num_rows
        return inserted

    def _insert_chunk_with_retry(self, fq_table: str, chunk: pa.Table) -> None:
        @retry(
            reraise=True,
            stop=stop_after_attempt(self.max_retries),
            wait=wait_exponential(multiplier=2, min=2, max=30),
            retry=retry_if_exception_type(Exception),
            before_sleep=lambda rs: logger.warning(
                "ClickHouse insert failed ({}) attempt {}/{}: {} — retrying in {:.1f}s",
                fq_table,
                rs.attempt_number,
                self.max_retries,
                rs.outcome.exception() if rs.outcome else "unknown",
                rs.next_action.sleep if rs.next_action else 0.0,
            ),
        )
        def _do_insert() -> None:
            client = self.connect()
            client.insert_arrow(fq_table, chunk)

        _do_insert()

    def replace_master_arrow(
        self,
        table: str,
        arrow_table: pa.Table,
        strategy: str = "exchange_tables",
    ) -> int:
        """Replace a master table via atomic EXCHANGE TABLES swap or TRUNCATE + INSERT."""
        return self.replace_master_stream(
            table=table,
            batches=iter([arrow_table]),
            strategy=strategy,
        )

    def replace_master_stream(
        self,
        table: str,
        batches: object,
        strategy: str = "exchange_tables",
    ) -> int:
        """Stream Arrow batches into a master table via EXCHANGE TABLES or TRUNCATE + INSERT."""
        client = self.connect()
        fq_table = self._qualified(table)
        batch_iter = iter(batches)  # type: ignore[arg-type]

        try:
            first_batch: pa.Table = next(batch_iter)
        except StopIteration:
            logger.warning("No schema/batches returned for master table '{}'; skipping replace", table)
            return 0

        self.ensure_table(table, first_batch.schema)

        if strategy == "truncate":
            logger.info("Truncating {} before master reload", fq_table)
            client.command(f"TRUNCATE TABLE {fq_table}")
            inserted = self.insert_arrow(table, first_batch)
            for batch in batch_iter:
                inserted += self.insert_arrow(table, batch)
            return inserted

        staging_name = f"{table}__staging"
        fq_staging = self._qualified(staging_name)
        logger.debug("Preparing staging table {} for atomic swap", fq_staging)
        client.command(f"DROP TABLE IF EXISTS {fq_staging}")
        client.command(f"CREATE TABLE {fq_staging} AS {fq_table}")
        try:
            inserted = self.insert_arrow(staging_name, first_batch)
            for batch in batch_iter:
                inserted += self.insert_arrow(staging_name, batch)
            client.command(f"EXCHANGE TABLES {fq_table} AND {fq_staging}")
            return inserted
        finally:
            client.command(f"DROP TABLE IF EXISTS {fq_staging}")
