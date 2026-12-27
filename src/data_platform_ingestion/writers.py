"""Unity Catalog Managed Delta writer."""

from __future__ import annotations

from typing import Any

from data_platform_ingestion.config import TableConfig


class UCDeltaWriter:
    """Write DataFrames as Unity Catalog managed Delta tables (no s3a:// or LOCATION)."""

    def __init__(
        self,
        spark: Any,
        catalog: str,
        schema: str,
        table_config: TableConfig,
        run_date: str,
    ) -> None:
        self.spark = spark
        self.catalog = catalog
        self.schema = schema
        self.table_config = table_config
        self.run_date = run_date

    @property
    def full_table_name(self) -> str:
        return f"{self.catalog}.{self.schema}.{self.table_config.target_table}"

    def _ensure_schema(self) -> None:
        self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self.catalog}.{self.schema}")

    def _with_metadata(self, df: Any) -> Any:
        from pyspark.sql import functions as F  # type: ignore[import-not-found]

        return df.withColumn("_ingested_at", F.current_timestamp()).withColumn(
            "_run_date", F.lit(self.run_date)
        )

    def _apply_table_optimizations(self) -> None:
        if self.table_config.cluster_by:
            cols = ", ".join([f"`{col}`" for col in self.table_config.cluster_by])
            self.spark.sql(f"ALTER TABLE {self.full_table_name} CLUSTER BY ({cols})")
        if self.table_config.enable_cdf:
            self.spark.sql(
                f"ALTER TABLE {self.full_table_name} "
                "SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
            )

    def write(self, df: Any) -> None:
        self._ensure_schema()
        enriched_df = self._with_metadata(df)
        mode = self.table_config.mode

        if mode == "overwrite":
            self._overwrite(enriched_df)
        elif mode == "append":
            self._append(enriched_df)
        elif mode == "merge":
            self._merge(enriched_df)
        else:
            raise ValueError(f"Unsupported write mode: {mode}")

        self._apply_table_optimizations()

    def _overwrite(self, df: Any) -> None:
        writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        if self.table_config.partition_by:
            writer = writer.partitionBy(*self.table_config.partition_by)
        writer.saveAsTable(self.full_table_name)

    def _append(self, df: Any) -> None:
        writer = df.write.format("delta").mode("append").option("mergeSchema", "true")
        if self.table_config.partition_by:
            writer = writer.partitionBy(*self.table_config.partition_by)
        writer.saveAsTable(self.full_table_name)

    def _merge(self, df: Any) -> None:
        primary_keys = self.table_config.primary_keys
        if not primary_keys:
            raise ValueError(
                f"Table '{self.table_config.name}' requires 'primary_keys' for merge mode."
            )

        target_table = self.full_table_name
        deduped_df = df.dropDuplicates(list(primary_keys))
        if not self.spark.catalog.tableExists(target_table):
            self._overwrite(deduped_df)
            return

        temp_view = f"_tmp_merge_{self.table_config.target_table}"
        deduped_df.createOrReplaceTempView(temp_view)

        merge_cond = " AND ".join([f"t.`{col}` = s.`{col}`" for col in primary_keys])
        non_key_cols = [col for col in deduped_df.columns if col not in primary_keys]
        if non_key_cols:
            update_clause = "WHEN MATCHED THEN UPDATE SET " + ", ".join(
                [f"t.`{col}` = s.`{col}`" for col in non_key_cols]
            )
        else:
            update_clause = ""
        insert_cols = ", ".join([f"`{col}`" for col in deduped_df.columns])
        insert_vals = ", ".join([f"s.`{col}`" for col in deduped_df.columns])

        merge_sql = f"""
            MERGE INTO {target_table} AS t
            USING {temp_view} AS s
            ON {merge_cond}
            {update_clause}
            WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})
        """
        self.spark.sql(merge_sql)
