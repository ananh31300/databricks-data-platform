"""JDBC reader for PostgreSQL sources."""

from __future__ import annotations

from typing import Any

from data_platform_ingestion.config import TableConfig


class JDBCReader:
    """Read a PostgreSQL table or query via Spark JDBC."""

    def __init__(
        self,
        spark: Any,
        jdbc_url: str,
        driver: str,
        user: str,
        password: str,
        table_config: TableConfig,
        run_date: str,
    ) -> None:
        self.spark = spark
        self.jdbc_url = jdbc_url
        self.driver = driver
        self.user = user
        self.password = password
        self.table_config = table_config
        self.run_date = run_date

    def load(self) -> Any:
        reader = (
            self.spark.read.format("jdbc")
            .option("url", self.jdbc_url)
            .option("user", self.user)
            .option("password", self.password)
            .option("driver", self.driver)
        )

        if self.table_config.query:
            query = self.table_config.query.replace("${run_date}", self.run_date)
            reader = reader.option("query", query)
        elif self.table_config.source_table:
            source_table = self.table_config.source_table.replace(
                "${run_date}", self.run_date
            )
            reader = reader.option("dbtable", source_table)
        else:
            raise ValueError(
                f"Table '{self.table_config.name}' has neither 'query' nor 'source_table'."
            )

        for key, value in self.table_config.jdbc_options.items():
            reader = reader.option(key, value)

        return reader.load()
