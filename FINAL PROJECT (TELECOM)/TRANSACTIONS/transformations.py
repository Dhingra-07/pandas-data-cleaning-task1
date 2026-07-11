# transformations.py
# =============================================================================
# Pure, testable transformation functions used by the Silver and Gold layers.
# Each DLT table definition (02_silver_layer.py, 03_gold_layer.py) should call
# into these functions rather than inlining logic, so the logic itself can be
# unit-tested with a local SparkSession — independent of Auto Loader, DLT's
# runtime, or a live pipeline.
# =============================================================================

from pyspark.sql import DataFrame, functions as F


# -----------------------------------------------------------------------------
# SILVER
# -----------------------------------------------------------------------------
def flatten_calls(bronze_calls: DataFrame) -> DataFrame:
    """Flatten nested agent/sentiment structs into columnar fields and type-cast."""
    return bronze_calls.select(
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
    )


def dedupe_calls(flattened_calls: DataFrame, key_cols=("call_id",)) -> DataFrame:
    """Batch-equivalent of dropDuplicatesWithinWatermark for testing purposes.

    In the live streaming pipeline this is dropDuplicatesWithinWatermark, which
    requires a streaming DataFrame with a watermark applied. For unit testing
    against static/batch sample data, plain dropDuplicates on the same key
    columns verifies the same de-duplication semantics.
    """
    return flattened_calls.dropDuplicates(list(key_cols))


def apply_call_quality_filters(flattened_calls: DataFrame) -> DataFrame:
    """Mirrors the expect_or_drop structural-integrity checks in silver_calls."""
    return flattened_calls.filter(
        F.col("call_id").isNotNull()
        & F.col("customer_id").isNotNull()
        & F.col("call_timestamp").isNotNull()
    )


def current_customers(customers_scd2: DataFrame) -> DataFrame:
    """Filter an SCD2 history table down to the single active row per customer."""
    return customers_scd2.filter(F.col("__END_AT").isNull())


# -----------------------------------------------------------------------------
# GOLD — shared enrichment
# -----------------------------------------------------------------------------
def enrich_calls_with_customers(silver_calls: DataFrame, customers_current: DataFrame) -> DataFrame:
    df = silver_calls.join(customers_current, on="customer_id", how="left")
    return df.select(
        silver_calls["call_id"],
        silver_calls["customer_id"],
        silver_calls["call_timestamp"],
        F.to_date(silver_calls["call_timestamp"]).alias("call_date"),
        silver_calls["channel"],
        silver_calls["call_duration_seconds"],
        silver_calls["sentiment_score"],
        silver_calls["sentiment_label"],
        customers_current["name"].alias("customer_name"),
        customers_current["region"],
        customers_current["subscription_type"],
    )


# -----------------------------------------------------------------------------
# GOLD — five KPI tables
# -----------------------------------------------------------------------------
def daily_sentiment_distribution(enriched: DataFrame) -> DataFrame:
    daily_totals = enriched.groupBy("call_date").agg(F.count("*").alias("daily_total_calls"))
    by_label = enriched.groupBy("call_date", "sentiment_label").agg(
        F.count("*").alias("call_count"),
        F.avg("sentiment_score").alias("avg_sentiment_score"),
    )
    return by_label.join(daily_totals, on="call_date").withColumn(
        "pct_of_daily_calls",
        F.round(F.col("call_count") / F.col("daily_total_calls") * 100, 2),
    ).drop("daily_total_calls")


def daily_call_volume(enriched: DataFrame) -> DataFrame:
    return enriched.groupBy("call_date", "region", "channel").agg(
        F.count("*").alias("call_count"),
        F.round(F.avg("call_duration_seconds"), 1).alias("avg_call_duration_seconds"),
    )


def high_risk_customers(
    enriched: DataFrame,
    lookback_days: int = 7,
    negative_call_threshold: int = 3,
    avg_sentiment_threshold: float = -0.3,
) -> DataFrame:
    max_date = enriched.agg(F.max("call_date")).collect()[0][0]
    window_start = F.date_sub(F.lit(max_date), lookback_days)
    recent = enriched.filter(F.col("call_date") >= window_start)

    agg = recent.groupBy("customer_id", "customer_name", "region", "subscription_type").agg(
        F.count("*").alias("total_calls_7d"),
        F.sum(F.when(F.col("sentiment_label") == "negative", 1).otherwise(0)).alias("negative_calls_7d"),
        F.round(F.avg("sentiment_score"), 3).alias("avg_sentiment_score_7d"),
    )

    return agg.withColumn(
        "risk_flag",
        F.when(
            (F.col("negative_calls_7d") >= negative_call_threshold)
            & (F.col("avg_sentiment_score_7d") <= avg_sentiment_threshold),
            F.lit("high_risk"),
        ).otherwise(F.lit("normal")),
    ).filter("risk_flag = 'high_risk'")


def region_wise_sentiment(enriched: DataFrame) -> DataFrame:
    return enriched.groupBy("call_date", "region").agg(
        F.count("*").alias("call_count"),
        F.round(F.avg("sentiment_score"), 3).alias("avg_sentiment_score"),
        F.round(
            F.sum(F.when(F.col("sentiment_label") == "negative", 1).otherwise(0)) / F.count("*") * 100, 2
        ).alias("negative_pct"),
    )


def subscription_sentiment(enriched: DataFrame) -> DataFrame:
    return enriched.groupBy("call_date", "subscription_type").agg(
        F.count("*").alias("call_count"),
        F.round(F.avg("sentiment_score"), 3).alias("avg_sentiment_score"),
        F.round(
            F.sum(F.when(F.col("sentiment_label") == "negative", 1).otherwise(0)) / F.count("*") * 100, 2
        ).alias("negative_pct"),
    )
