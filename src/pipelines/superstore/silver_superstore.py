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


@dlt.view(
    name="cdc_superstore_orders_source",
    comment="Change Data Feed stream from Bronze superstore_orders for Auto CDC.",
)
@dlt.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
@dlt.expect_or_drop("valid_user_id", "user_id IS NOT NULL")
@dlt.expect("valid_order_date", "order_date IS NOT NULL")
@dlt.expect("non_negative_basket", "total_basket >= 0")
def cdc_superstore_orders_source() -> DataFrame:
    df = (
        spark.readStream.option("readChangeFeed", "true")
        .table(f"{CATALOG}.{BRONZE_SCHEMA}.superstore_orders")
        .filter(F.col("_change_type") != "update_preimage")
    )
    return (
        df.withColumn("order_date", F.to_timestamp(F.col("order_date")))
        .withColumn("total_basket", F.col("total_basket").cast("double"))
        .withColumn("name_surname", F.trim(F.col("name_surname")))
    )


dlt.create_streaming_table(
    name="silver_superstore_orders",
    comment="Auto CDC (SCD Type 1) Superstore orders maintained from Bronze Change Data Feed.",
    table_properties={"quality": "silver", "domain": "superstore", "cdc_mode": "scd1"},
    cluster_by=["order_date", "branch_id"],
)

dlt.apply_changes(
    target="silver_superstore_orders",
    source="cdc_superstore_orders_source",
    keys=["order_id"],
    sequence_by=F.col("_commit_version"),
    apply_as_deletes=F.expr("_change_type = 'delete'"),
    except_column_list=["_change_type", "_commit_version", "_commit_timestamp"],
    stored_as_scd_type=1,
)

dlt.create_streaming_table(
    name="silver_superstore_orders_scd2",
    comment="Auto CDC (SCD Type 2) historical changes for Superstore orders.",
    table_properties={"quality": "silver", "domain": "superstore", "cdc_mode": "scd2"},
    cluster_by=["order_id"],
)

dlt.apply_changes(
    target="silver_superstore_orders_scd2",
    source="cdc_superstore_orders_source",
    keys=["order_id"],
    sequence_by=F.col("_commit_version"),
    apply_as_deletes=F.expr("_change_type = 'delete'"),
    except_column_list=["_change_type", "_commit_version", "_commit_timestamp"],
    stored_as_scd_type=2,
)


@dlt.table(
    name="silver_superstore_order_details",
    comment="Cleaned and deduplicated Superstore order line items.",
    table_properties={"quality": "silver", "domain": "superstore"},
    cluster_by=["order_id", "item_id"],
)
@dlt.expect_or_drop("valid_order_detail_id", "order_detail_id IS NOT NULL")
@dlt.expect_or_drop("positive_amount", "amount > 0")
@dlt.expect("non_negative_unit_price", "unit_price >= 0")
@dlt.expect("non_negative_total_price", "total_price >= 0")
def silver_superstore_order_details() -> DataFrame:
    df = _bronze_table("superstore_order_details")
    return (
        df.withColumn("amount", F.col("amount").cast("double"))
        .withColumn("unit_price", F.col("unit_price").cast("double"))
        .withColumn("total_price", F.col("total_price").cast("double"))
        .withColumn("item_code", F.trim(F.col("item_code")))
        .dropDuplicates(["order_detail_id"])
    )
