"""Lakeflow Declarative Pipeline (DLT) Silver layer for the Olist domain.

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


@dlt.table(
    name="silver_olist_customers",
    comment="Cleaned and deduplicated Olist customers.",
    table_properties={"quality": "silver", "domain": "olist"},
)
@dlt.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
def silver_olist_customers() -> DataFrame:
    return (
        _bronze_table("olist_customers")
        .withColumn("customer_city", F.trim(F.col("customer_city")))
        .withColumn("customer_state", F.upper(F.trim(F.col("customer_state"))))
        .dropDuplicates(["customer_id"])
    )


@dlt.view(
    name="cdc_olist_orders_source",
    comment="Change Data Feed stream from Bronze olist_orders for Auto CDC.",
)
@dlt.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
@dlt.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
@dlt.expect("valid_purchase_timestamp", "order_purchase_timestamp IS NOT NULL")
def cdc_olist_orders_source() -> DataFrame:
    return (
        spark.readStream.option("readChangeFeed", "true")
        .table(f"{CATALOG}.{BRONZE_SCHEMA}.olist_orders")
        .filter(F.col("_change_type") != "update_preimage")
        .withColumn("order_status", F.lower(F.trim(F.col("order_status"))))
        .withColumn(
            "order_purchase_timestamp", F.to_timestamp(F.col("order_purchase_timestamp"))
        )
        .withColumn("order_approved_at", F.to_timestamp(F.col("order_approved_at")))
        .withColumn(
            "order_delivered_carrier_date",
            F.to_timestamp(F.col("order_delivered_carrier_date")),
        )
        .withColumn(
            "order_delivered_customer_date",
            F.to_timestamp(F.col("order_delivered_customer_date")),
        )
        .withColumn(
            "order_estimated_delivery_date",
            F.to_timestamp(F.col("order_estimated_delivery_date")),
        )
    )


dlt.create_streaming_table(
    name="silver_olist_orders",
    comment="Auto CDC (SCD Type 1) Olist orders maintained from Bronze Change Data Feed.",
    table_properties={"quality": "silver", "domain": "olist", "cdc_mode": "scd1"},
    cluster_by=["order_purchase_timestamp", "order_status"],
)

dlt.apply_changes(
    target="silver_olist_orders",
    source="cdc_olist_orders_source",
    keys=["order_id"],
    sequence_by=F.col("_commit_version"),
    apply_as_deletes=F.expr("_change_type = 'delete'"),
    except_column_list=["_change_type", "_commit_version", "_commit_timestamp"],
    stored_as_scd_type=1,
)

dlt.create_streaming_table(
    name="silver_olist_orders_scd2",
    comment="Auto CDC (SCD Type 2) historical changes for Olist orders.",
    table_properties={"quality": "silver", "domain": "olist", "cdc_mode": "scd2"},
    cluster_by=["order_id"],
)

dlt.apply_changes(
    target="silver_olist_orders_scd2",
    source="cdc_olist_orders_source",
    keys=["order_id"],
    sequence_by=F.col("_commit_version"),
    apply_as_deletes=F.expr("_change_type = 'delete'"),
    except_column_list=["_change_type", "_commit_version", "_commit_timestamp"],
    stored_as_scd_type=2,
)


@dlt.table(
    name="silver_olist_order_items",
    comment="Cleaned Olist order line items.",
    table_properties={"quality": "silver", "domain": "olist"},
    cluster_by=["order_id", "product_id"],
)
@dlt.expect_or_drop("valid_order_and_product", "order_id IS NOT NULL AND product_id IS NOT NULL")
@dlt.expect("non_negative_price", "price >= 0")
@dlt.expect("non_negative_freight", "freight_value >= 0")
def silver_olist_order_items() -> DataFrame:
    return (
        _bronze_table("olist_order_items")
        .withColumn("shipping_limit_date", F.to_timestamp(F.col("shipping_limit_date")))
        .withColumn("price", F.col("price").cast("double"))
        .withColumn("freight_value", F.col("freight_value").cast("double"))
        .dropDuplicates(["order_id", "order_item_id"])
    )


@dlt.table(
    name="silver_olist_order_payments",
    comment="Cleaned Olist order payment records.",
    table_properties={"quality": "silver", "domain": "olist"},
    cluster_by=["order_id"],
)
@dlt.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
@dlt.expect("non_negative_payment", "payment_value >= 0")
@dlt.expect("positive_installments", "payment_installments >= 1")
def silver_olist_order_payments() -> DataFrame:
    return (
        _bronze_table("olist_order_payments")
        .withColumn("payment_type", F.lower(F.trim(F.col("payment_type"))))
        .withColumn("payment_installments", F.col("payment_installments").cast("int"))
        .withColumn("payment_value", F.col("payment_value").cast("double"))
        .dropDuplicates(["order_id", "payment_sequential"])
    )


@dlt.table(
    name="silver_olist_order_reviews",
    comment="Cleaned Olist order review records.",
    table_properties={"quality": "silver", "domain": "olist"},
    cluster_by=["order_id"],
)
@dlt.expect_or_drop("valid_review_and_order", "review_id IS NOT NULL AND order_id IS NOT NULL")
@dlt.expect("valid_review_score", "review_score BETWEEN 1 AND 5")
def silver_olist_order_reviews() -> DataFrame:
    return (
        _bronze_table("olist_order_reviews")
        .withColumn("review_score", F.col("review_score").cast("int"))
        .withColumn("review_creation_date", F.to_timestamp(F.col("review_creation_date")))
        .withColumn(
            "review_answer_timestamp", F.to_timestamp(F.col("review_answer_timestamp"))
        )
        .dropDuplicates(["review_id", "order_id"])
    )


@dlt.table(
    name="silver_olist_products",
    comment="Cleaned Olist products enriched with English category names.",
    table_properties={"quality": "silver", "domain": "olist"},
)
@dlt.expect_or_drop("valid_product_id", "product_id IS NOT NULL")
def silver_olist_products() -> DataFrame:
    products = _bronze_table("olist_products").dropDuplicates(["product_id"])
    translations = (
        _bronze_table("olist_product_category_name_translation")
        .dropDuplicates(["product_category_name"])
        .select(
            F.col("product_category_name").alias("t_category_name"),
            F.trim(F.col("product_category_name_english")).alias(
                "product_category_name_english"
            ),
        )
    )
    return (
        products.join(
            translations,
            on=products["product_category_name"] == translations["t_category_name"],
            how="left",
        )
        .drop("t_category_name")
        .withColumn(
            "product_category_name_english",
            F.coalesce(F.col("product_category_name_english"), F.col("product_category_name")),
        )
    )


@dlt.table(
    name="silver_olist_sellers",
    comment="Cleaned and deduplicated Olist sellers.",
    table_properties={"quality": "silver", "domain": "olist"},
)
@dlt.expect_or_drop("valid_seller_id", "seller_id IS NOT NULL")
def silver_olist_sellers() -> DataFrame:
    return (
        _bronze_table("olist_sellers")
        .withColumn("seller_city", F.trim(F.col("seller_city")))
        .withColumn("seller_state", F.upper(F.trim(F.col("seller_state"))))
        .dropDuplicates(["seller_id"])
    )


@dlt.table(
    name="silver_olist_geolocation",
    comment="Deduplicated Olist geolocation centroids per zip code prefix.",
    table_properties={"quality": "silver", "domain": "olist"},
)
@dlt.expect_or_drop(
    "valid_zip_prefix", "geolocation_zip_code_prefix IS NOT NULL"
)
def silver_olist_geolocation() -> DataFrame:
    return (
        _bronze_table("olist_geolocation")
        .withColumn("geolocation_lat", F.col("geolocation_lat").cast("double"))
        .withColumn("geolocation_lng", F.col("geolocation_lng").cast("double"))
        .groupBy("geolocation_zip_code_prefix")
        .agg(
            F.avg("geolocation_lat").alias("geolocation_lat"),
            F.avg("geolocation_lng").alias("geolocation_lng"),
            F.first(F.trim(F.col("geolocation_city")), ignorenulls=True).alias(
                "geolocation_city"
            ),
            F.first(F.upper(F.trim(F.col("geolocation_state"))), ignorenulls=True).alias(
                "geolocation_state"
            ),
        )
    )
