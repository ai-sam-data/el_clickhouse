from __future__ import annotations

import clickhouse_connect
import pyarrow as pa
from clickhouse_connect.driver.client import Client
from loguru import logger
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from el_clickhouse.config import ClickHouseSettings, validate_identifier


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
        client = self.connect()
        fq_table = self._qualified(table)

        if strategy == "truncate":
            logger.info("Truncating {} before master reload", fq_table)
            client.command(f"TRUNCATE TABLE {fq_table}")
            return self.insert_arrow(table, arrow_table)

        staging_name = f"{table}__staging"
        fq_staging = self._qualified(staging_name)
        logger.debug("Preparing staging table {} for atomic swap", fq_staging)
        client.command(f"DROP TABLE IF EXISTS {fq_staging}")
        client.command(f"CREATE TABLE {fq_staging} AS {fq_table}")
        try:
            inserted = self.insert_arrow(staging_name, arrow_table)
            client.command(f"EXCHANGE TABLES {fq_table} AND {fq_staging}")
            return inserted
        finally:
            client.command(f"DROP TABLE IF EXISTS {fq_staging}")
