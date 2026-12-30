from __future__ import annotations

from collections.abc import Iterator
from datetime import datetime, timezone

import mssql_python
import pyarrow as pa
from loguru import logger
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from el_clickhouse.config import MssqlSettings, validate_identifier


class MssqlReader:
    """Streams MSSQL query results as Apache Arrow batches using mssql-python."""

    def __init__(self, settings: MssqlSettings, max_retries: int = 3) -> None:
        self.settings = settings
        self.max_retries = max_retries
        self._conn_str = settings.odbc_connection_string()

    def _qualified_table(self, table: str) -> str:
        safe_table = validate_identifier(table, "MSSQL table")
        return f"[{self.settings.db_schema}].[{safe_table}]"

    @staticmethod
    def _format_mssql_dt(dt: datetime) -> str:
        return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")

    @staticmethod
    def _date_expr(date_column: str, fallback_date_column: str | None = None) -> str:
        safe_col = validate_identifier(date_column, "MSSQL date column")
        if fallback_date_column:
            safe_fb = validate_identifier(fallback_date_column, "MSSQL fallback date column")
            return f"COALESCE([{safe_col}], [{safe_fb}])"
        return f"[{safe_col}]"

    def _connect(self) -> mssql_python.Connection:
        @retry(
            reraise=True,
            stop=stop_after_attempt(self.max_retries),
            wait=wait_exponential(multiplier=2, min=2, max=30),
            retry=retry_if_exception_type(Exception),
            before_sleep=lambda rs: logger.warning(
                "MSSQL connect failed attempt {}/{}: {} — retrying in {:.1f}s",
                rs.attempt_number,
                self.max_retries,
                rs.outcome.exception() if rs.outcome else "unknown",
                rs.next_action.sleep if rs.next_action else 0.0,
            ),
        )
        def _open() -> mssql_python.Connection:
            return mssql_python.connect(
                self._conn_str,
                timeout=self.settings.connect_timeout,
            )

        return _open()

    def iter_date_window(
        self,
        table: str,
        date_column: str,
        window_start: datetime,
        window_end: datetime,
        batch_size: int = 250_000,
        fallback_date_column: str | None = None,
    ) -> Iterator[pa.Table]:
        """Stream rows in [window_start, window_end) as bounded Arrow Table batches."""
        expr = self._date_expr(date_column, fallback_date_column)
        fq_table = self._qualified_table(table)
        start_str = self._format_mssql_dt(window_start)
        end_str = self._format_mssql_dt(window_end)
        query = (
            f"SELECT * FROM {fq_table} WITH (NOLOCK) "
            f"WHERE {expr} >= '{start_str}' AND {expr} < '{end_str}'"
        )
        yield from self._stream_arrow(query, batch_size=batch_size, context=f"{table} [{start_str}, {end_str})")

    def iter_master(
        self,
        table: str,
        where_clause: str = "1=1",
        batch_size: int = 250_000,
    ) -> Iterator[pa.Table]:
        """Stream a master table with an optional WHERE clause as Arrow Table batches."""
        fq_table = self._qualified_table(table)
        clause = where_clause.strip() or "1=1"
        query = f"SELECT * FROM {fq_table} WITH (NOLOCK) WHERE {clause}"
        yield from self._stream_arrow(query, batch_size=batch_size, context=f"master:{table}")

    def count_date_window(
        self,
        table: str,
        date_column: str,
        window_start: datetime,
        window_end: datetime,
        fallback_date_column: str | None = None,
    ) -> int:
        """Return exact row count in MSSQL for [window_start, window_end)."""
        expr = self._date_expr(date_column, fallback_date_column)
        fq_table = self._qualified_table(table)
        start_str = self._format_mssql_dt(window_start)
        end_str = self._format_mssql_dt(window_end)
        query = (
            f"SELECT COUNT_BIG(1) FROM {fq_table} WITH (NOLOCK) "
            f"WHERE {expr} >= '{start_str}' AND {expr} < '{end_str}'"
        )
        return self._scalar_int(query)

    def count_master(self, table: str, where_clause: str = "1=1") -> int:
        """Return exact row count in MSSQL for a master table."""
        fq_table = self._qualified_table(table)
        clause = where_clause.strip() or "1=1"
        query = f"SELECT COUNT_BIG(1) FROM {fq_table} WITH (NOLOCK) WHERE {clause}"
        return self._scalar_int(query)

    def _scalar_int(self, query: str) -> int:
        with self._connect() as conn:
            if self.settings.query_timeout > 0:
                conn.timeout = self.settings.query_timeout
            with conn.cursor() as cur:
                cur.execute(query)
                row = cur.fetchone()
                return int(row[0]) if row else 0

    def read_date_window(
        self,
        table: str,
        date_column: str,
        window_start: datetime,
        window_end: datetime,
        batch_size: int = 250_000,
        fallback_date_column: str | None = None,
    ) -> pa.Table:
        """Read all rows in [window_start, window_end) into a single Arrow table."""
        batches = list(
            self.iter_date_window(
                table=table,
                date_column=date_column,
                window_start=window_start,
                window_end=window_end,
                batch_size=batch_size,
                fallback_date_column=fallback_date_column,
            )
        )
        return pa.concat_tables(batches) if len(batches) > 1 else batches[0]

    def read_master(
        self,
        table: str,
        where_clause: str = "1=1",
        batch_size: int = 250_000,
    ) -> pa.Table:
        """Read a master table into a single Arrow table."""
        batches = list(self.iter_master(table=table, where_clause=where_clause, batch_size=batch_size))
        return pa.concat_tables(batches) if len(batches) > 1 else batches[0]

    def _stream_arrow(
        self,
        query: str,
        batch_size: int,
        context: str,
    ) -> Iterator[pa.Table]:
        """Execute a query with query_timeout and yield Arrow Table batches."""
        safe_batch_size = max(1, min(batch_size, 1_000_000))
        logger.debug("Executing MSSQL query ({}, batch_size={}): {}", context, safe_batch_size, query)
        with self._connect() as conn:
            if self.settings.query_timeout > 0:
                conn.timeout = self.settings.query_timeout
            with conn.cursor() as cur:
                cur.execute(query)
                with cur.arrow_reader(batch_size=safe_batch_size) as reader:
                    emitted = False
                    for batch in reader:
                        emitted = True
                        yield pa.Table.from_batches([batch], schema=reader.schema)
                    if not emitted:
                        yield pa.Table.from_batches([], schema=reader.schema)
