"""Job-only ETL (no DLT) for Superstore Silver & Gold to compare directly against DLT Pipelines."""

from __future__ import annotations

import argparse
import logging
import time
from typing import Sequence

logger = logging.getLogger(__name__)


def run_silver_stage(spark, catalog: str, bronze_schema: str, silver_schema: str) -> int:
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    source_table = f"{catalog}.{bronze_schema}.superstore_orders"
    target_table = f"{catalog}.{silver_schema}.job_only_superstore_orders"

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{silver_schema}")
    df = (
        spark.table(source_table)
        .filter(F.col("order_id").isNotNull() & F.col("user_id").isNotNull())
        .withColumn("order_date", F.to_timestamp(F.col("order_date")))
        .withColumn("total_basket", F.col("total_basket").cast("double"))
        .withColumn("name_surname", F.trim(F.col("name_surname")))
        .filter(F.col("total_basket") >= 0)
        .dropDuplicates(["order_id"])
    )

    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        target_table
    )
    spark.sql(f"ALTER TABLE {target_table} CLUSTER BY (order_date, branch_id)")
    return spark.table(target_table).count()


def run_gold_stage(
    spark, catalog: str, bronze_schema: str, silver_schema: str, gold_schema: str
) -> int:
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    orders_table = f"{catalog}.{silver_schema}.job_only_superstore_orders"
    branches_table = f"{catalog}.{bronze_schema}.superstore_branches"
    target_table = f"{catalog}.{gold_schema}.job_only_superstore_region_summary"

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{gold_schema}")
    orders = spark.table(orders_table).alias("o")
    branches = spark.table(branches_table).alias("b")

    summary = (
        orders.join(branches, F.col("o.branch_id") == F.col("b.branch_id"), how="left")
        .groupBy(
            F.coalesce(F.trim(F.col("b.region")), F.lit("UNKNOWN")).alias("region"),
            F.coalesce(F.trim(F.col("b.city")), F.lit("UNKNOWN")).alias("city"),
            F.to_date(F.col("o.order_date")).alias("order_date"),
        )
        .agg(
            F.countDistinct(F.col("o.order_id")).alias("order_count"),
            F.countDistinct(F.col("o.user_id")).alias("unique_customers"),
            F.round(F.sum(F.col("o.total_basket")), 2).alias("total_revenue"),
        )
    )

    summary.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        target_table
    )
    spark.sql(f"ALTER TABLE {target_table} CLUSTER BY (order_date, region)")
    return spark.table(target_table).count()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="run-job-etl",
        description="Run pure PySpark Job-only ETL stages (no DLT) for Superstore.",
    )
    parser.add_argument("--stage", required=True, choices=["silver", "gold"])
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--bronze-schema", required=True)
    parser.add_argument("--silver-schema", required=True)
    parser.add_argument("--gold-schema", required=True)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    if not logging.getLogger().handlers:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
        )
    args = build_parser().parse_args(argv)
    from pyspark.sql import SparkSession  # type: ignore[import-not-found]

    spark = SparkSession.builder.getOrCreate()
    started = time.monotonic()

    if args.stage == "silver":
        rows = run_silver_stage(spark, args.catalog, args.bronze_schema, args.silver_schema)
    else:
        rows = run_gold_stage(
            spark, args.catalog, args.bronze_schema, args.silver_schema, args.gold_schema
        )

    logger.info(
        "[JOB-ONLY ETL] stage=%s rows=%d elapsed_s=%.2f",
        args.stage,
        rows,
        round(time.monotonic() - started, 2),
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
