"""Ingestion runner supporting single-table execution, domain batching, and dry-run."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from typing import Any

from data_platform_ingestion.config import (
    DomainConfig,
    TableConfig,
    build_jdbc_url,
    resolve_credentials,
)
from data_platform_ingestion.readers import JDBCReader
from data_platform_ingestion.writers import UCDeltaWriter


def gen_date_range(start_date: str, end_date: str, step: int = 1) -> list[str]:
    """Generate inclusive YYYY-MM-DD date strings between start_date and end_date."""
    if step <= 0:
        raise ValueError("step must be a positive integer.")
    start = datetime.strptime(start_date, "%Y-%m-%d").date()
    end = datetime.strptime(end_date, "%Y-%m-%d").date()
    if start > end:
        raise ValueError(f"start_date ({start_date}) must be <= end_date ({end_date}).")

    dates: list[str] = []
    cur: date = start
    delta = timedelta(days=step)
    while cur <= end:
        dates.append(cur.strftime("%Y-%m-%d"))
        cur += delta
    return dates


def default_run_date() -> str:
    return (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")


class IngestionRunner:
    """Coordinate Postgres JDBC extraction and Unity Catalog Delta loading."""

    def __init__(
        self,
        domain_config: DomainConfig,
        catalog: str,
        schema: str,
        postgres_host: str,
        postgres_port: str | int,
        secret_scope: str | None = None,
        user_key: str = "jdbc_user",
        password_key: str = "jdbc_password",
        run_date: str | None = None,
        dry_run: bool = False,
        spark: Any | None = None,
    ) -> None:
        self.domain_config = domain_config
        self.catalog = catalog
        self.schema = schema
        self.jdbc_url = build_jdbc_url(postgres_host, postgres_port, domain_config.database)
        self.secret_scope = secret_scope
        self.user_key = user_key
        self.password_key = password_key
        self.run_date = run_date or default_run_date()
        self.dry_run = dry_run
        self._spark = spark

    def _get_spark(self) -> Any:
        if self._spark is None:
            from pyspark.sql import SparkSession  # type: ignore[import-not-found]

            # Serverless / Spark Connect compatible: do NOT call .enableHiveSupport()
            self._spark = SparkSession.builder.getOrCreate()
        return self._spark

    def _select_tables(self, table_name: str | None) -> list[TableConfig]:
        if table_name:
            return [self.domain_config.get_table(table_name)]
        return list(self.domain_config.tables.values())

    def run(self, table_name: str | None = None) -> list[dict[str, str]]:
        tables = self._select_tables(table_name)
        results: list[dict[str, str]] = []

        if self.dry_run:
            for tbl in tables:
                target = f"{self.catalog}.{self.schema}.{tbl.target_table}"
                source = tbl.source_table or "<custom query>"
                print(
                    f"[DRY-RUN] domain={self.domain_config.domain} table={tbl.name} "
                    f"source={source} jdbc_url={self.jdbc_url} "
                    f"target={target} mode={tbl.mode} run_date={self.run_date}"
                )
                results.append(
                    {
                        "domain": self.domain_config.domain,
                        "table": tbl.name,
                        "jdbc_url": self.jdbc_url,
                        "target": target,
                        "mode": tbl.mode,
                        "run_date": self.run_date,
                        "status": "dry_run",
                    }
                )
            return results

        spark = self._get_spark()
        user, password = resolve_credentials(
            spark=spark,
            secret_scope=self.secret_scope,
            user_key=self.user_key,
            password_key=self.password_key,
        )

        for tbl in tables:
            target = f"{self.catalog}.{self.schema}.{tbl.target_table}"
            print(
                f"[INGEST] domain={self.domain_config.domain} table={tbl.name} "
                f"jdbc_url={self.jdbc_url} target={target} mode={tbl.mode} "
                f"run_date={self.run_date}"
            )
            reader = JDBCReader(
                spark=spark,
                jdbc_url=self.jdbc_url,
                driver=self.domain_config.driver,
                user=user,
                password=password,
                table_config=tbl,
                run_date=self.run_date,
            )
            df = reader.load()
            writer = UCDeltaWriter(
                spark=spark,
                catalog=self.catalog,
                schema=self.schema,
                table_config=tbl,
                run_date=self.run_date,
            )
            writer.write(df)
            results.append(
                {
                    "domain": self.domain_config.domain,
                    "table": tbl.name,
                    "jdbc_url": self.jdbc_url,
                    "target": target,
                    "mode": tbl.mode,
                    "run_date": self.run_date,
                    "status": "succeeded",
                }
            )

        return results
