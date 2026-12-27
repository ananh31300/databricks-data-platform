"""Lakeflow Declarative Pipeline (DLT) Silver layer for the Superstore domain.

Bronze tables are overwritten by batch JDBC ingestion, so Silver tables use batch
reads (`spark.read.table`) to materialize clean, deduplicated Materialized Views.
"""

import dlt
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

CATALOG = spark.conf.get("catalog")
BRONZE_SCHEMA = spark.conf.get("bronze_schema")


def _bronze_table(name: str) -> DataFrame:
    return spark.read.table(f"{CATALOG}.{BRONZE_SCHEMA}.{name}")


def _trim_strings(df: DataFrame, columns: list[str]) -> DataFrame:
    for col_name in columns:
        df = df.withColumn(col_name, F.trim(F.col(col_name)))
    return df


@dlt.table(
    name="silver_superstore_branches",
    comment="Cleaned and deduplicated Superstore branches.",
    table_properties={"quality": "silver", "domain": "superstore"},
)
@dlt.expect_or_drop("valid_branch_id", "branch_id IS NOT NULL")
def silver_superstore_branches() -> DataFrame:
    df = _bronze_table("superstore_branches")
    df = _trim_strings(df, ["region", "city", "town", "branch_town"])
    return (
        df.withColumn("lat", F.col("lat").cast("double"))
        .withColumn("lon", F.col("lon").cast("double"))
        .dropDuplicates(["branch_id"])
    )


@dlt.table(
    name="silver_superstore_categories",
    comment="Cleaned and deduplicated Superstore product categories.",
    table_properties={"quality": "silver", "domain": "superstore"},
)
@dlt.expect_or_drop("valid_item_id", "item_id IS NOT NULL")
def silver_superstore_categories() -> DataFrame:
    df = _bronze_table("superstore_categories")
    df = _trim_strings(
        df,
        ["category_1", "category_2", "category_3", "category_4", "brand", "item_code", "item_name"],
    )
    return df.dropDuplicates(["item_id"])


@dlt.table(
    name="silver_superstore_customers",
    comment="Cleaned and deduplicated Superstore customers.",
    table_properties={"quality": "silver", "domain": "superstore"},
)
@dlt.expect_or_drop("valid_user_id", "user_id IS NOT NULL")
def silver_superstore_customers() -> DataFrame:
    df = _bronze_table("superstore_customers")
    df = _trim_strings(
        df,
        ["username", "name_surname", "status", "user_gender", "region", "city", "town", "district"],
    )
    return df.withColumn("user_birth_date", F.to_date(F.col("user_birth_date"))).dropDuplicates(
        ["user_id"]
    )


@dlt.table(
    name="silver_superstore_orders",
    comment="Cleaned and deduplicated Superstore orders.",
    table_properties={"quality": "silver", "domain": "superstore"},
)
@dlt.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
@dlt.expect_or_drop("valid_user_id", "user_id IS NOT NULL")
@dlt.expect("non_negative_basket", "total_basket >= 0")
def silver_superstore_orders() -> DataFrame:
    df = _bronze_table("superstore_orders")
    return (
        df.withColumn("order_date", F.to_timestamp(F.col("order_date")))
        .withColumn("total_basket", F.col("total_basket").cast("double"))
        .withColumn("name_surname", F.trim(F.col("name_surname")))
        .dropDuplicates(["order_id"])
    )


@dlt.table(
    name="silver_superstore_order_details",
    comment="Cleaned and deduplicated Superstore order line items.",
    table_properties={"quality": "silver", "domain": "superstore"},
)
@dlt.expect_or_drop("valid_order_detail_id", "order_detail_id IS NOT NULL")
@dlt.expect_or_drop("positive_amount", "amount > 0")
def silver_superstore_order_details() -> DataFrame:
    df = _bronze_table("superstore_order_details")
    return (
        df.withColumn("amount", F.col("amount").cast("double"))
        .withColumn("unit_price", F.col("unit_price").cast("double"))
        .withColumn("total_price", F.col("total_price").cast("double"))
        .withColumn("item_code", F.trim(F.col("item_code")))
        .dropDuplicates(["order_detail_id"])
    )
