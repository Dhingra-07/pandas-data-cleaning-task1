# test_transformations.py
# =============================================================================
# Unit tests for transformations.py, run with a local SparkSession.
#
# Setup (on your PC or in a Databricks notebook %pip cell):
#     pip install pyspark==3.5.1 pytest
#     pytest test_transformations.py -v
#
# These tests do NOT require Databricks, Auto Loader, or a live DLT pipeline —
# they exercise the same pure functions the pipeline imports, against small
# hand-built sample DataFrames with known expected outputs.
# =============================================================================

import pytest
from datetime import datetime
from pyspark.sql import SparkSession, Row
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType, TimestampType
)

from transformations import (
    flatten_calls,
    dedupe_calls,
    apply_call_quality_filters,
    current_customers,
    enrich_calls_with_customers,
    daily_sentiment_distribution,
    daily_call_volume,
    high_risk_customers,
    region_wise_sentiment,
    subscription_sentiment,
)


@pytest.fixture(scope="session")
def spark():
    s = (
        SparkSession.builder.master("local[2]")
        .appName("pytest-sentiment-pipeline")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield s
    s.stop()


# -----------------------------------------------------------------------------
# Sample data builders
# -----------------------------------------------------------------------------
def make_bronze_calls(spark, rows):
    """rows: list of dicts with keys call_id, customer_id, call_timestamp (str),
    channel, call_duration_seconds, agent_id, agent_name, sentiment_score,
    sentiment_label, transcript_summary
    """
    schema = StructType([
        StructField("call_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("call_timestamp", StringType()),
        StructField("channel", StringType()),
        StructField("call_duration_seconds", IntegerType()),
        StructField("agent", StructType([
            StructField("agent_id", StringType()),
            StructField("agent_name", StringType()),
        ])),
        StructField("sentiment", StructType([
            StructField("score", DoubleType()),
            StructField("label", StringType()),
        ])),
        StructField("transcript_summary", StringType()),
    ])
    data = [
        (
            r["call_id"], r["customer_id"], r["call_timestamp"], r.get("channel", "phone"),
            r.get("call_duration_seconds", 120),
            (r.get("agent_id", "a1"), r.get("agent_name", "Agent One")),
            (r["sentiment_score"], r["sentiment_label"]),
            r.get("transcript_summary", "summary"),
        )
        for r in rows
    ]
    return spark.createDataFrame(data, schema)


def make_enriched(spark, rows):
    """rows: list of dicts with call_date (str YYYY-MM-DD), region,
    subscription_type, sentiment_label, sentiment_score, call_duration_seconds,
    customer_id, customer_name, channel
    """
    data = [
        Row(
            call_id=r.get("call_id", f"c_{i}"),
            customer_id=r["customer_id"],
            call_timestamp=datetime.fromisoformat(r["call_date"] + "T10:00:00"),
            call_date=r["call_date"],
            channel=r.get("channel", "phone"),
            call_duration_seconds=r.get("call_duration_seconds", 120),
            sentiment_score=r["sentiment_score"],
            sentiment_label=r["sentiment_label"],
            customer_name=r.get("customer_name", "Cust"),
            region=r["region"],
            subscription_type=r["subscription_type"],
        )
        for i, r in enumerate(rows)
    ]
    df = spark.createDataFrame(data)
    return df.withColumn("call_date", df["call_date"].cast("date"))


# =============================================================================
# TEST CASES — SILVER LAYER
# =============================================================================

def test_flatten_calls_extracts_nested_fields(spark):
    """TC-S01: nested agent/sentiment structs are flattened into top-level columns."""
    bronze = make_bronze_calls(spark, [
        {"call_id": "c1", "customer_id": "u1", "call_timestamp": "2026-07-01T10:00:00",
         "sentiment_score": 0.8, "sentiment_label": "POSITIVE"},
    ])
    result = flatten_calls(bronze).collect()[0]
    assert result["sentiment_score"] == 0.8
    assert result["sentiment_label"] == "positive"  # lower-cased
    assert result["agent_id"] == "a1"


def test_flatten_calls_casts_timestamp(spark):
    """TC-S02: call_timestamp string is cast to a proper timestamp type."""
    bronze = make_bronze_calls(spark, [
        {"call_id": "c1", "customer_id": "u1", "call_timestamp": "2026-07-01T10:00:00",
         "sentiment_score": 0.1, "sentiment_label": "neutral"},
    ])
    field_type = dict(flatten_calls(bronze).dtypes)["call_timestamp"]
    assert field_type == "timestamp"


def test_dedupe_calls_removes_duplicate_call_ids(spark):
    """TC-S03: two records sharing the same call_id collapse to one row."""
    bronze = make_bronze_calls(spark, [
        {"call_id": "c1", "customer_id": "u1", "call_timestamp": "2026-07-01T10:00:00",
         "sentiment_score": 0.2, "sentiment_label": "neutral"},
        {"call_id": "c1", "customer_id": "u1", "call_timestamp": "2026-07-01T10:00:00",
         "sentiment_score": 0.2, "sentiment_label": "neutral"},  # exact duplicate
        {"call_id": "c2", "customer_id": "u2", "call_timestamp": "2026-07-01T11:00:00",
         "sentiment_score": -0.5, "sentiment_label": "negative"},
    ])
    result = dedupe_calls(flatten_calls(bronze))
    assert result.count() == 2


def test_quality_filter_drops_null_call_id(spark):
    """TC-S04: a record missing call_id is dropped by the structural-integrity filter."""
    bronze = make_bronze_calls(spark, [
        {"call_id": None, "customer_id": "u1", "call_timestamp": "2026-07-01T10:00:00",
         "sentiment_score": 0.2, "sentiment_label": "neutral"},
        {"call_id": "c2", "customer_id": "u2", "call_timestamp": "2026-07-01T11:00:00",
         "sentiment_score": -0.5, "sentiment_label": "negative"},
    ])
    result = apply_call_quality_filters(flatten_calls(bronze))
    assert result.count() == 1
    assert result.collect()[0]["call_id"] == "c2"


def test_current_customers_filters_active_scd2_row(spark):
    """TC-S05: only the row with __END_AT IS NULL is returned per customer."""
    schema = StructType([
        StructField("customer_id", StringType()),
        StructField("region", StringType()),
        StructField("__START_AT", StringType()),
        StructField("__END_AT", StringType()),
    ])
    history = spark.createDataFrame([
        ("u1", "Delhi", "2024-01-01", "2025-01-01"),
        ("u1", "Mumbai", "2025-01-02", None),
        ("u2", "Pune", "2023-05-01", None),
    ], schema)
    result = current_customers(history).orderBy("customer_id").collect()
    assert len(result) == 2
    assert result[0]["region"] == "Mumbai"  # u1's active row
    assert result[1]["region"] == "Pune"


# =============================================================================
# TEST CASES — GOLD LAYER
# =============================================================================

def test_daily_sentiment_distribution_percentages_sum_to_100(spark):
    """TC-G01: pct_of_daily_calls across all labels for a single day sums to ~100."""
    df = make_enriched(spark, [
        {"customer_id": "u1", "region": "Delhi", "subscription_type": "premium",
         "call_date": "2026-07-01", "sentiment_label": "positive", "sentiment_score": 0.8},
        {"customer_id": "u2", "region": "Delhi", "subscription_type": "basic",
         "call_date": "2026-07-01", "sentiment_label": "negative", "sentiment_score": -0.6},
        {"customer_id": "u3", "region": "Mumbai", "subscription_type": "basic",
         "call_date": "2026-07-01", "sentiment_label": "negative", "sentiment_score": -0.4},
        {"customer_id": "u4", "region": "Mumbai", "subscription_type": "premium",
         "call_date": "2026-07-01", "sentiment_label": "neutral", "sentiment_score": 0.0},
    ])
    result = daily_sentiment_distribution(df)
    total_pct = result.agg({"pct_of_daily_calls": "sum"}).collect()[0][0]
    assert round(total_pct, 1) == 100.0

    negative_row = result.filter("sentiment_label = 'negative'").collect()[0]
    assert negative_row["call_count"] == 2
    assert negative_row["pct_of_daily_calls"] == 50.0


def test_daily_call_volume_counts_per_region_channel(spark):
    """TC-G02: call_count matches the number of calls per (date, region, channel)."""
    df = make_enriched(spark, [
        {"customer_id": "u1", "region": "Delhi", "subscription_type": "premium",
         "call_date": "2026-07-01", "sentiment_label": "positive", "sentiment_score": 0.8,
         "channel": "phone", "call_duration_seconds": 100},
        {"customer_id": "u2", "region": "Delhi", "subscription_type": "basic",
         "call_date": "2026-07-01", "sentiment_label": "negative", "sentiment_score": -0.6,
         "channel": "phone", "call_duration_seconds": 200},
        {"customer_id": "u3", "region": "Delhi", "subscription_type": "basic",
         "call_date": "2026-07-01", "sentiment_label": "negative", "sentiment_score": -0.4,
         "channel": "chat", "call_duration_seconds": 50},
    ])
    result = daily_call_volume(df)
    phone_row = result.filter("channel = 'phone'").collect()[0]
    assert phone_row["call_count"] == 2
    assert phone_row["avg_call_duration_seconds"] == 150.0


def test_high_risk_customers_flags_repeated_negative_callers(spark):
    """TC-G03: a customer with 3+ negative calls and low avg sentiment in the
    trailing window is flagged; a customer with only 1 negative call is not."""
    rows = []
    # u1: 3 negative calls within the window -> should be flagged
    for d in ["2026-07-01", "2026-07-02", "2026-07-03"]:
        rows.append({"customer_id": "u1", "region": "Delhi", "subscription_type": "premium",
                     "call_date": d, "sentiment_label": "negative", "sentiment_score": -0.7})
    # u2: only 1 negative call -> should NOT be flagged
    rows.append({"customer_id": "u2", "region": "Mumbai", "subscription_type": "basic",
                 "call_date": "2026-07-03", "sentiment_label": "negative", "sentiment_score": -0.9})
    df = make_enriched(spark, rows)

    result = high_risk_customers(df, lookback_days=7,
                                  negative_call_threshold=3, avg_sentiment_threshold=-0.3)
    flagged_ids = [r["customer_id"] for r in result.collect()]
    assert "u1" in flagged_ids
    assert "u2" not in flagged_ids


def test_high_risk_customers_excludes_out_of_window_calls(spark):
    """TC-G04: negative calls older than the lookback window don't count toward the flag."""
    rows = []
    for d in ["2026-06-01", "2026-06-02", "2026-06-03"]:  # a month before the max date
        rows.append({"customer_id": "u1", "region": "Delhi", "subscription_type": "premium",
                     "call_date": d, "sentiment_label": "negative", "sentiment_score": -0.7})
    rows.append({"customer_id": "u1", "region": "Delhi", "subscription_type": "premium",
                 "call_date": "2026-07-05", "sentiment_label": "positive", "sentiment_score": 0.5})
    df = make_enriched(spark, rows)

    result = high_risk_customers(df, lookback_days=7,
                                  negative_call_threshold=3, avg_sentiment_threshold=-0.3)
    assert result.count() == 0


def test_region_wise_sentiment_negative_pct(spark):
    """TC-G05: negative_pct is computed correctly per region."""
    df = make_enriched(spark, [
        {"customer_id": "u1", "region": "Delhi", "subscription_type": "premium",
         "call_date": "2026-07-01", "sentiment_label": "negative", "sentiment_score": -0.6},
        {"customer_id": "u2", "region": "Delhi", "subscription_type": "basic",
         "call_date": "2026-07-01", "sentiment_label": "positive", "sentiment_score": 0.6},
    ])
    result = region_wise_sentiment(df).collect()[0]
    assert result["negative_pct"] == 50.0


def test_subscription_sentiment_negative_pct(spark):
    """TC-G06: negative_pct is computed correctly per subscription tier."""
    df = make_enriched(spark, [
        {"customer_id": "u1", "region": "Delhi", "subscription_type": "premium",
         "call_date": "2026-07-01", "sentiment_label": "negative", "sentiment_score": -0.6},
        {"customer_id": "u2", "region": "Mumbai", "subscription_type": "premium",
         "call_date": "2026-07-01", "sentiment_label": "negative", "sentiment_score": -0.6},
        {"customer_id": "u3", "region": "Mumbai", "subscription_type": "premium",
         "call_date": "2026-07-01", "sentiment_label": "positive", "sentiment_score": 0.6},
    ])
    result = subscription_sentiment(df).filter("subscription_type = 'premium'").collect()[0]
    assert result["call_count"] == 3
    assert round(result["negative_pct"], 2) == 66.67


def test_enrich_calls_with_customers_left_join_preserves_orphan_calls(spark):
    """TC-G07: a call whose customer_id has no match in the customer dimension
    is still kept (left join), with null region/subscription_type — it
    shouldn't silently disappear from Gold."""
    calls_schema = StructType([
        StructField("call_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("call_timestamp", TimestampType()),
        StructField("channel", StringType()),
        StructField("call_duration_seconds", IntegerType()),
        StructField("agent_id", StringType()),
        StructField("agent_name", StringType()),
        StructField("sentiment_score", DoubleType()),
        StructField("sentiment_label", StringType()),
        StructField("transcript_summary", StringType()),
    ])
    calls = spark.createDataFrame([
        ("c1", "u_unknown", datetime(2026, 7, 1, 10, 0, 0), "phone", 100,
         "a1", "Agent", -0.2, "neutral", "summary"),
    ], calls_schema)

    customers_schema = StructType([
        StructField("customer_id", StringType()),
        StructField("name", StringType()),
        StructField("region", StringType()),
        StructField("subscription_type", StringType()),
    ])
    customers = spark.createDataFrame([("u1", "Alice", "Delhi", "premium")], customers_schema)

    result = enrich_calls_with_customers(calls, customers).collect()
    assert len(result) == 1
    assert result[0]["region"] is None  # no match, but the call row survives
