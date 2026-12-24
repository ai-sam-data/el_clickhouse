from __future__ import annotations

from datetime import datetime, timezone

import connectorx as cx
import pyarrow as pa
from loguru import logger
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from el_clickhouse.config import MssqlSettings, validate_identifier


class MssqlReader:
    """Reads MSSQL tables into Apache Arrow tables using ConnectorX."""

    def __init__(self, settings: MssqlSettings, max_retries: int = 3) -> None:
        self.settings = settings
        self.max_retries = max_retries
        self._uri = settings.connection_uri()

    def _qualified_table(self, table: str) -> str:
        safe_table = validate_identifier(table, "MSSQL table")
        return f"[{self.settings.db_schema}].[{safe_table}]"

    @staticmethod
    def _format_mssql_dt(dt: datetime) -> str:
        return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")

    def read_date_window(
        self,
        table: str,
        date_column: str,
        window_start: datetime,
        window_end: datetime,
    ) -> pa.Table:
        """Read rows in [window_start, window_end) as an Arrow table."""
        safe_col = validate_identifier(date_column, "MSSQL date column")
        fq_table = self._qualified_table(table)
        start_str = self._format_mssql_dt(window_start)
        end_str = self._format_mssql_dt(window_end)
        query = (
            f"SELECT * FROM {fq_table} WITH (NOLOCK) "
            f"WHERE [{safe_col}] >= '{start_str}' AND [{safe_col}] < '{end_str}'"
        )
        return self._execute_arrow(query, context=f"{table} [{start_str}, {end_str})")

    def read_master(self, table: str, where_clause: str = "1=1") -> pa.Table:
        """Read a master table with an optional WHERE clause as an Arrow table."""
        fq_table = self._qualified_table(table)
        clause = where_clause.strip() or "1=1"
        query = f"SELECT * FROM {fq_table} WITH (NOLOCK) WHERE {clause}"
        return self._execute_arrow(query, context=f"master:{table}")

    def _execute_arrow(self, query: str, context: str) -> pa.Table:
        @retry(
            reraise=True,
            stop=stop_after_attempt(self.max_retries),
            wait=wait_exponential(multiplier=2, min=2, max=30),
            retry=retry_if_exception_type(Exception),
            before_sleep=lambda rs: logger.warning(
                "MSSQL query failed ({}) attempt {}/{}: {} — retrying in {:.1f}s",
                context,
                rs.attempt_number,
                self.max_retries,
                rs.outcome.exception() if rs.outcome else "unknown",
                rs.next_action.sleep if rs.next_action else 0.0,
            ),
        )
        def _run() -> pa.Table:
            logger.debug("Executing MSSQL query ({}): {}", context, query)
            result = cx.read_sql(self._uri, query, return_type="arrow")
            if isinstance(result, pa.Table):
                return result
            return pa.Table.from_batches(result)

        return _run()
