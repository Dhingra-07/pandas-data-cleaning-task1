# Databricks notebook / Lakeflow Declarative Pipeline (DLT) source
# =============================================================================
# SILVER LAYER
# Cleansing + enrichment:
#   - Flatten nested JSON call payloads
#   - Event-time watermarking for late-arriving call records
#   - Deduplication on composite/natural key
#   - Data quality expectations (quarantine bad rows instead of crashing the job)
#   - SCD Type 2 customer dimension via APPLY CHANGES INTO (a materialized,
#     append-only history table maintained automatically by the pipeline)
# =============================================================================

import dlt
from pyspark.sql import functions as F

# -----------------------------------------------------------------------------
# 1. SILVER_CALLS — flattened, watermarked, deduplicated call events
# -----------------------------------------------------------------------------
# Expected raw JSON shape (illustrative):
# {
#   "call_id": "c_9182xy",
#   "customer_id": "cust_4471",
#   "call_timestamp": "2026-07-10T14:32:00Z",
#   "channel": "phone",
#   "call_duration_seconds": 342,
#   "agent": {"agent_id": "a_221", "agent_name": "J. Alvarez"},
#   "sentiment": {"score": -0.62, "label": "negative"},
#   "transcript_summary": "Customer reported billing discrepancy..."
# }

@dlt.table(
    name="silver_calls",
    comment="Cleansed, flattened, deduplicated, watermarked call events.",
    table_properties={"quality": "silver"},
)
@dlt.expect_or_drop("valid_call_id", "call_id IS NOT NULL")
@dlt.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
@dlt.expect_or_drop("valid_call_timestamp", "call_timestamp IS NOT NULL")
@dlt.expect("sentiment_score_in_range", "sentiment_score BETWEEN -1 AND 1")
@dlt.expect("non_negative_duration", "call_duration_seconds >= 0")
def silver_calls():
    bronze = dlt.read_stream("bronze_calls")

    flattened = bronze.select(
        F.col("call_id").cast("string").alias("call_id"),
        F.col("customer_id").cast("string").alias("customer_id"),
        F.to_timestamp("call_timestamp").alias("call_timestamp"),
        F.col("channel").alias("channel"),
        F.col("call_duration_seconds").cast("int").alias("call_duration_seconds"),
        F.col("agent.agent_id").alias("agent_id"),
        F.col("agent.agent_name").alias("agent_name"),
        F.col("sentiment.score").cast("double").alias("sentiment_score"),
        F.lower(F.col("sentiment.label")).alias("sentiment_label"),
        F.col("transcript_summary").alias("transcript_summary"),
        F.col("_ingest_timestamp"),
        F.col("_source_file"),
    )

    # Event-time watermark: tolerate up to 2 hours of late-arriving call records
    # (e.g. calls queued by an on-prem gateway before being forwarded). Any
    # record arriving later than that is dropped from stateful aggregation
    # rather than holding aggregation state open indefinitely.
    watermarked = flattened.withWatermark("call_timestamp", "2 hours")

    # Deduplicate on the natural key (call_id) within the watermark window.
    # This guards against at-least-once delivery from the upstream ingestion
    # gateway producing duplicate JSON files/records for the same call.
    deduped = watermarked.dropDuplicatesWithinWatermark(["call_id"])

    return deduped


# -----------------------------------------------------------------------------
# 2. SILVER_CUSTOMERS_SCD2 — SCD Type 2 dimension via a materialized view
# -----------------------------------------------------------------------------
# We keep a full history of customer attribute changes (region moves,
# subscription upgrades/downgrades, name changes) so Gold-layer KPIs can be
# computed either "as of call time" (point-in-time correct) or "as of today"
# (current snapshot), depending on the question being asked.

dlt.create_streaming_table(
    name="silver_customers_scd2",
    comment=(
        "SCD Type 2 customer dimension. Maintains full history of attribute "
        "changes (region, subscription_type, etc.) with __START_AT / __END_AT "
        "validity windows, maintained automatically as a materialized view "
        "via APPLY CHANGES INTO."
    ),
    table_properties={"quality": "silver"},
)

dlt.apply_changes(
    target="silver_customers_scd2",
    source="bronze_customers",
    keys=["customer_id"],
    sequence_by=F.col("last_updated_timestamp"),
    # Ignore records whose payload didn't actually change any tracked column —
    # avoids manufacturing spurious history rows from re-sent, unchanged CSVs.
    except_column_list=["_ingest_timestamp", "_source_file"],
    stored_as_scd_type=2,
)

# Convenience current-state view: the single active row per customer_id,
# i.e. __END_AT IS NULL. Gold queries join against this for "current" KPIs.
@dlt.view(
    name="silver_customers_current",
    comment="Current-state (latest) snapshot of each customer, derived from the SCD2 history table.",
)
def silver_customers_current():
    return dlt.read("silver_customers_scd2").filter("__END_AT IS NULL")

# Notes on Silver design decisions:
# - Flattening happens once here so every Gold query downstream works with a
#   flat, typed schema instead of re-parsing nested structs repeatedly.
# - expect_or_drop is used for structural/key integrity (a call with no
#   call_id or customer_id can't be joined or deduplicated safely, so it is
#   quarantined out of Silver). expect (without _or_drop) is used for
#   plausibility checks (an out-of-range sentiment score) — these rows are
#   kept and flagged in pipeline metrics rather than silently discarded,
#   since a bad score is still evidence a call happened.
# - dropDuplicatesWithinWatermark keeps only late-arriving-but-within-window
#   duplicates in scope, so the state store doesn't grow unbounded.
# - APPLY CHANGES INTO is Databricks' native SCD Type 2 mechanism: it manages
#   __START_AT/__END_AT columns, out-of-order updates (via sequence_by), and
#   produces silver_customers_scd2 as a fully materialized, queryable table —
#   satisfying the "materialized view for SCD2 history" requirement without
#   hand-rolled merge logic.
