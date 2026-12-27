"""Lakeflow Declarative Pipeline demonstrating Auto Loader, Schema Evolution, and Quarantine.

Flow:
  UC Volume (/Volumes/<catalog>/<bronze_schema>/raw_events)
    -> bronze_web_events (Auto Loader cloudFiles + addNewColumns + _rescued_data)
    -> silver_web_events_valid (clean records passing all business & schema rules)
    -> silver_web_events_quarantine (rejected records with explicit quarantine_reason)
"""

import dlt
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

CATALOG = spark.conf.get("catalog")
BRONZE_SCHEMA = spark.conf.get("bronze_schema")
VOLUME_PATH = f"/Volumes/{CATALOG}/{BRONZE_SCHEMA}/raw_events"


@dlt.table(
    name="bronze_web_events",
    comment="Raw JSON web events ingested incrementally via Auto Loader with schema evolution.",
    table_properties={"quality": "bronze", "domain": "events"},
)
def bronze_web_events() -> DataFrame:
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("rescuedDataColumn", "_rescued_data")
        .load(VOLUME_PATH)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


def _with_validation_flags(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("event_ts", F.to_timestamp(F.col("event_timestamp")))
        .withColumn("amount_num", F.col("amount").cast("double"))
        .withColumn(
            "quarantine_reason",
            F.when(F.col("_rescued_data").isNotNull(), F.lit("RESCUED_SCHEMA_MISMATCH"))
            .when(F.col("event_id").isNull(), F.lit("MISSING_EVENT_ID"))
            .when(F.col("user_id").isNull(), F.lit("MISSING_USER_ID"))
            .when(F.col("amount_num") < 0, F.lit("NEGATIVE_AMOUNT"))
            .otherwise(F.lit(None).cast("string")),
        )
    )


@dlt.table(
    name="silver_web_events_valid",
    comment="Cleansed web events passing all data quality and schema rules.",
    table_properties={"quality": "silver", "domain": "events"},
    cluster_by=["event_ts", "event_type"],
)
@dlt.expect_or_drop("valid_event_id", "event_id IS NOT NULL")
@dlt.expect_or_drop("valid_user_id", "user_id IS NOT NULL")
@dlt.expect_or_drop("non_negative_amount", "amount_num >= 0")
@dlt.expect_or_drop("no_rescued_data", "_rescued_data IS NULL")
def silver_web_events_valid() -> DataFrame:
    df = _with_validation_flags(dlt.read_stream("bronze_web_events"))
    return (
        df.filter(F.col("quarantine_reason").isNull())
        .withColumn("event_type", F.lower(F.trim(F.col("event_type"))))
        .withColumn("device", F.lower(F.trim(F.col("device"))))
        .drop("quarantine_reason")
    )


@dlt.table(
    name="silver_web_events_quarantine",
    comment="Quarantined web events failing data quality or schema checks for audit and replay.",
    table_properties={"quality": "quarantine", "domain": "events"},
)
def silver_web_events_quarantine() -> DataFrame:
    df = _with_validation_flags(dlt.read_stream("bronze_web_events"))
    return df.filter(F.col("quarantine_reason").isNotNull())
