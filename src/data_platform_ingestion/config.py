"""Configuration loading, validation, JDBC URL builder, and credential resolution."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

VALID_WRITE_MODES = frozenset({"overwrite", "append", "merge"})


@dataclass(frozen=True)
class TableConfig:
    name: str
    target_table: str
    mode: str = "overwrite"
    source_table: str | None = None
    query: str | None = None
    partition_by: tuple[str, ...] = ()
    cluster_by: tuple[str, ...] = ()
    primary_keys: tuple[str, ...] = ()
    enable_cdf: bool = False
    jdbc_options: dict[str, str] = field(default_factory=dict)

    def validate(self) -> None:
        if not self.target_table or not self.target_table.strip():
            raise ValueError(f"Table '{self.name}' is missing a valid 'target_table'.")
        if not self.source_table and not self.query:
            raise ValueError(
                f"Table '{self.name}' must define either 'source_table' or 'query'."
            )
        if self.mode not in VALID_WRITE_MODES:
            raise ValueError(
                f"Table '{self.name}' has invalid mode '{self.mode}'. "
                f"Expected one of {sorted(VALID_WRITE_MODES)}."
            )
        if self.mode == "merge" and not self.primary_keys:
            raise ValueError(
                f"Table '{self.name}' uses mode 'merge' and must define 'primary_keys'."
            )
        if self.partition_by and self.cluster_by:
            raise ValueError(
                f"Table '{self.name}' cannot define both 'partition_by' and 'cluster_by'."
            )


@dataclass(frozen=True)
class DomainConfig:
    domain: str
    database: str
    driver: str
    tables: dict[str, TableConfig]

    def get_table(self, table_name: str) -> TableConfig:
        if table_name not in self.tables:
            available = ", ".join(sorted(self.tables))
            raise KeyError(
                f"Table '{table_name}' not found in domain '{self.domain}'. "
                f"Available tables: {available}"
            )
        return self.tables[table_name]


def load_domain_config(path: str | Path) -> DomainConfig:
    config_path = Path(path)
    if not config_path.is_file():
        raise FileNotFoundError(f"Ingestion config file not found: {config_path}")

    with config_path.open("r", encoding="utf-8") as fh:
        raw: dict[str, Any] = json.load(fh)

    domain = str(raw.get("domain", "")).strip()
    database = str(raw.get("database", "")).strip()
    driver = str(raw.get("driver", "org.postgresql.Driver")).strip()
    raw_tables = raw.get("tables")

    if not domain:
        raise ValueError(f"Config '{config_path}' is missing 'domain'.")
    if not database:
        raise ValueError(f"Config '{config_path}' is missing 'database'.")
    if not isinstance(raw_tables, dict) or not raw_tables:
        raise ValueError(f"Config '{config_path}' must contain a non-empty 'tables' object.")

    tables: dict[str, TableConfig] = {}
    for table_name, table_raw in raw_tables.items():
        if not isinstance(table_raw, dict):
            raise ValueError(f"Table config '{table_name}' must be a JSON object.")
        table_cfg = TableConfig(
            name=table_name,
            target_table=str(table_raw.get("target_table", "")).strip(),
            mode=str(table_raw.get("mode", "overwrite")).strip().lower(),
            source_table=table_raw.get("source_table"),
            query=table_raw.get("query"),
            partition_by=tuple(table_raw.get("partition_by") or ()),
            cluster_by=tuple(table_raw.get("cluster_by") or ()),
            primary_keys=tuple(table_raw.get("primary_keys") or ()),
            enable_cdf=bool(table_raw.get("enable_cdf", False)),
            jdbc_options={
                str(k): str(v) for k, v in (table_raw.get("jdbc_options") or {}).items()
            },
        )
        table_cfg.validate()
        tables[table_name] = table_cfg

    return DomainConfig(domain=domain, database=database, driver=driver, tables=tables)


def build_jdbc_url(host: str, port: str | int, database: str) -> str:
    clean_host = str(host).strip()
    clean_port = str(port).strip()
    clean_db = str(database).strip()
    if not clean_host or not clean_port or not clean_db:
        raise ValueError("JDBC host, port, and database must all be non-empty.")
    return f"jdbc:postgresql://{clean_host}:{clean_port}/{clean_db}"


def resolve_credentials(
    spark: Any | None,
    secret_scope: str | None,
    user_key: str,
    password_key: str,
) -> tuple[str, str]:
    """Resolve PostgreSQL credentials from Databricks Secrets or local env vars."""
    if secret_scope and spark is not None:
        try:
            from pyspark.dbutils import DBUtils  # type: ignore[import-not-found]

            dbutils = DBUtils(spark)
            user = dbutils.secrets.get(scope=secret_scope, key=user_key)
            password = dbutils.secrets.get(scope=secret_scope, key=password_key)
            if user and password:
                return user, password
        except Exception:
            # Fall back to environment variables when running outside Databricks runtime
            pass

    env_user = os.environ.get("PG_USER")
    env_password = os.environ.get("PG_PASSWORD")
    if env_user and env_password:
        return env_user, env_password

    raise RuntimeError(
        "Unable to resolve PostgreSQL credentials. Configure Databricks Secret Scope "
        f"'{secret_scope}' (keys '{user_key}', '{password_key}') or set PG_USER and "
        "PG_PASSWORD environment variables for local development."
    )
