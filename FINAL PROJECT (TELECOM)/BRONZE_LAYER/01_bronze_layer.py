# Databricks notebook / Lakeflow Declarative Pipeline (DLT) source
# =============================================================================
# BRONZE LAYER
# Raw ingestion only — zero transformation, zero business logic.
# Two sources:
#   1. bronze_calls      -> continuous JSON stream of call events (Auto Loader)
#   2. bronze_customers  -> batch CSV drops of customer profile data (Auto Loader)
# =============================================================================

import dlt
from pyspark.sql import functions as F

RAW_CALLS_PATH = "/mnt/raw/calls/"
RAW_CUSTOMERS_PATH = "/mnt/raw/customers/"
CHECKPOINT_BASE = "/mnt/checkpoints"


# -----------------------------------------------------------------------------
# 1. BRONZE_CALLS — continuous JSON stream
# -----------------------------------------------------------------------------
@dlt.table(
    name="bronze_calls",
    comment="Raw call-center events landed via Auto Loader, as-is, no transformation.",
    table_properties={
        "quality": "bronze",
        "pipelines.reset.allowed": "false",  # protect raw history from accidental full refresh
    },
)
def bronze_calls():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", f"{CHECKPOINT_BASE}/bronze_calls/schema")
        .option("cloudFiles.inferColumnTypes", "true")
        # New fields appearing in the JSON payload (e.g. a new sentiment sub-field
        # added by the NLP vendor) are added automatically instead of breaking the job.
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.maxFilesPerTrigger", "1000")
        .load(RAW_CALLS_PATH)
        .withColumn("_ingest_timestamp", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_rescued_data_present", F.col("_rescued_data").isNotNull())
    )


# -----------------------------------------------------------------------------
# 2. BRONZE_CUSTOMERS — batch CSV drops, ingested incrementally via Auto Loader
# -----------------------------------------------------------------------------
@dlt.table(
    name="bronze_customers",
    comment="Raw customer profile batch files landed via Auto Loader, as-is.",
    table_properties={
        "quality": "bronze",
        "pipelines.reset.allowed": "false",
    },
)
def bronze_customers():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.schemaLocation", f"{CHECKPOINT_BASE}/bronze_customers/schema")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(RAW_CUSTOMERS_PATH)
        .withColumn("_ingest_timestamp", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )

# Notes on Bronze design decisions:
# - Auto Loader is used for BOTH sources (not just the JSON stream). Even though
#   customer data arrives as periodic CSV batches, running it through Auto Loader
#   gives us incremental file discovery (no reprocessing old files), a durable
#   schema location, and the same schema-evolution safety net as the call stream.
# - No filtering, casting, or renaming happens here. If upstream sends a malformed
#   record, it still lands in Bronze — that is the point of a Bronze layer: an
#   exact, replayable copy of what was received.
# - cloudFiles.schemaEvolutionMode = "addNewColumns" means a genuinely new field
#   triggers a schema update + pipeline restart rather than a silent failure or
#   a dropped column.
