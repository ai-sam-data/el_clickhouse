from __future__ import annotations

import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal
from urllib.parse import quote_plus

import yaml
from dateutil import parser as date_parser
from pydantic import BaseModel, Field, field_validator, model_validator
from pydantic_settings import (
    BaseSettings,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
    TomlConfigSettingsSource,
)

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def validate_identifier(name: str, kind: str = "identifier") -> str:
    """Validate that a SQL identifier contains only safe characters."""
    if not _IDENTIFIER_RE.match(name):
        raise ValueError(f"Invalid SQL {kind}: {name!r}")
    return name


def parse_utc_datetime(value: str | datetime) -> datetime:
    """Parse an ISO-8601 timestamp or datetime and normalize it to UTC."""
    if isinstance(value, datetime):
        dt = value
    else:
        dt = date_parser.isoparse(value)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def format_utc_iso(dt: datetime) -> str:
    """Format a datetime as UTC ISO-8601 string with trailing 'Z'."""
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class MssqlSettings(BaseModel):
    host: str = "127.0.0.1"
    port: int = 1433
    database: str
    db_schema: str = Field(default="dbo", alias="schema")
    username: str
    password: str
    encrypt: bool = True
    trust_server_certificate: bool = True
    connect_timeout: int = Field(default=30, ge=1)
    query_timeout: int = Field(default=300, ge=0)

    model_config = {"populate_by_name": True}

    @field_validator("db_schema")
    @classmethod
    def _check_schema(cls, v: str) -> str:
        return validate_identifier(v, "MSSQL schema")

    def connection_uri(self) -> str:
        """Build a URI representation of the MSSQL connection."""
        user = quote_plus(self.username)
        pwd = quote_plus(self.password)
        db = quote_plus(self.database)
        params: list[str] = []
        if not self.encrypt:
            params.append("encrypt=false")
        if self.trust_server_certificate:
            params.append("trustServerCertificate=true")
        query = f"?{'&'.join(params)}" if params else ""
        return f"mssql://{user}:{pwd}@{self.host}:{self.port}/{db}{query}"

    def odbc_connection_string(self) -> str:
        """Build a connection string for mssql-python."""
        encrypt_val = "yes" if self.encrypt else "no"
        trust_val = "yes" if self.trust_server_certificate else "no"
        return (
            f"Server={self.host},{self.port};"
            f"Database={self.database};"
            f"UID={self.username};"
            f"PWD={self.password};"
            f"Encrypt={encrypt_val};"
            f"TrustServerCertificate={trust_val};"
        )


class ClickHouseSettings(BaseModel):
    host: str = "127.0.0.1"
    port: int = 8123
    database: str = "default"
    username: str = "default"
    password: str = ""
    secure: bool = False
    compress: str = "lz4"
    connect_timeout: int = 30
    send_receive_timeout: int = 600

    @field_validator("database")
    @classmethod
    def _check_db(cls, v: str) -> str:
        return validate_identifier(v, "ClickHouse database")


class PipelineSettings(BaseModel):
    tables_config_path: Path = Path("config/tables.yml")
    checkpoint_path: Path = Path("state/checkpoints.json")
    lock_path: Path = Path("state/el_clickhouse.lock")
    parquet_dir: Path = Path("backups/parquet")
    parquet_compression: str = "zstd"
    log_dir: Path = Path("logs")
    log_level: str = "INFO"
    window_days: int = Field(default=1, ge=1)
    batch_rows: int = Field(default=250_000, ge=1)
    incremental_overlap_minutes: int = Field(default=10, ge=0)
    validate_counts: bool = True
    alert_webhook_url: str | None = None
    master_replace_strategy: Literal["exchange_tables", "truncate"] = "exchange_tables"
    max_retries: int = Field(default=3, ge=1)


class AppSettings(BaseSettings):
    mssql: MssqlSettings
    clickhouse: ClickHouseSettings
    pipeline: PipelineSettings = Field(default_factory=PipelineSettings)

    model_config = SettingsConfigDict(
        env_prefix="EL_",
        env_nested_delimiter="__",
        extra="ignore",
    )

    @classmethod
    def from_toml(cls, toml_path: Path) -> AppSettings:
        """Load settings from a specific TOML file with env-var overrides."""
        resolved = toml_path.expanduser().resolve()
        if not resolved.exists():
            raise FileNotFoundError(f"Settings TOML not found: {resolved}")

        class _DynamicSettings(cls):  # type: ignore[valid-type,misc]
            @classmethod
            def settings_customise_sources(
                cls_inner,
                settings_cls: type[BaseSettings],
                init_settings: PydanticBaseSettingsSource,
                env_settings: PydanticBaseSettingsSource,
                dotenv_settings: PydanticBaseSettingsSource,
                file_secret_settings: PydanticBaseSettingsSource,
            ) -> tuple[PydanticBaseSettingsSource, ...]:
                return (
                    init_settings,
                    env_settings,
                    TomlConfigSettingsSource(settings_cls, toml_file=resolved),
                )

        return _DynamicSettings()


class DateTableGroup(BaseModel):
    date_column: str
    fallback_date_column: str | None = None
    initial_from: datetime
    tables: list[str]

    @field_validator("date_column")
    @classmethod
    def _check_date_col(cls, v: str) -> str:
        return validate_identifier(v, "date column")

    @field_validator("fallback_date_column")
    @classmethod
    def _check_fallback_date_col(cls, v: str | None) -> str | None:
        if v is None:
            return None
        return validate_identifier(v, "fallback date column")

    @field_validator("initial_from", mode="before")
    @classmethod
    def _parse_initial_from(cls, v: str | datetime) -> datetime:
        return parse_utc_datetime(v)

    @field_validator("tables")
    @classmethod
    def _check_tables(cls, v: list[str]) -> list[str]:
        return [validate_identifier(t, "table name") for t in v]


class MasterTableGroup(BaseModel):
    mode: Literal["replace"] = "replace"
    where_clause: str = "1=1"
    tables: list[str]

    @field_validator("tables")
    @classmethod
    def _check_tables(cls, v: list[str]) -> list[str]:
        return [validate_identifier(t, "table name") for t in v]


class TablesConfig(BaseModel):
    full_load: bool = False
    full_load_from: datetime
    month_sleep_seconds: float = Field(default=5.0, ge=0.0)
    table_types: list[str]
    groups: dict[str, DateTableGroup | MasterTableGroup] = Field(default_factory=dict)

    @field_validator("full_load_from", mode="before")
    @classmethod
    def _parse_full_load_from(cls, v: str | datetime) -> datetime:
        return parse_utc_datetime(v)

    @model_validator(mode="before")
    @classmethod
    def _collect_groups(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        known_top = {"full_load", "full_load_from", "month_sleep_seconds", "table_types", "groups"}
        groups: dict[str, Any] = dict(data.get("groups") or {})
        for type_name in data.get("table_types", []):
            if type_name in data and type_name not in groups:
                raw_group = data[type_name]
                if isinstance(raw_group, dict) and "mode" in raw_group:
                    groups[type_name] = MasterTableGroup.model_validate(raw_group)
                else:
                    groups[type_name] = DateTableGroup.model_validate(raw_group)
        cleaned = {k: v for k, v in data.items() if k in known_top}
        cleaned["groups"] = groups
        return cleaned

    @model_validator(mode="after")
    def _validate_all_types_present(self) -> TablesConfig:
        missing = [t for t in self.table_types if t not in self.groups]
        if missing:
            raise ValueError(f"Missing table group definitions for table_types: {missing}")
        return self


def load_tables_config(path: Path) -> TablesConfig:
    """Load and validate tables.yml using pathlib and PyYAML."""
    resolved = path.expanduser().resolve()
    if not resolved.exists():
        raise FileNotFoundError(f"Tables config YAML not found: {resolved}")
    with resolved.open("r", encoding="utf-8") as f:
        raw = yaml.safe_load(f)
    return TablesConfig.model_validate(raw)
