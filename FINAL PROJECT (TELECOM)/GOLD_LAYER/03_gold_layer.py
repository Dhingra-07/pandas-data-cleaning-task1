# Databricks notebook / Lakeflow Declarative Pipeline (DLT) source
# =============================================================================
# GOLD LAYER
# Five curated, continuously-updating KPI datasets, each a materialized view
# built on top of Silver. Each table recomputes incrementally as new Bronze/
# Silver data arrives — no manual refresh required.
# =============================================================================

import dlt
from pyspark.sql import functions as F
from pyspark.sql.window import Window

HIGH_RISK_LOOKBACK_DAYS = 7
HIGH_RISK_NEGATIVE_CALL_THRESHOLD = 3
HIGH_RISK_AVG_SENTIMENT_THRESHOLD = -0.3


# -----------------------------------------------------------------------------
# Shared enriched base: calls joined to current customer attributes.
# Defined as a view (not materialized itself) so each Gold table below can
# reuse the join logic without duplicating it, while still each becoming its
# own independently-refreshed materialized table.
# -----------------------------------------------------------------------------
@dlt.view(name="gold_calls_enriched_vw")
def gold_calls_enriched_vw():
    calls = dlt.read("silver_calls")
    customers = dlt.read("silver_customers_current")

    return calls.join(customers, on="customer_id", how="left").select(
        calls["call_id"],
        calls["customer_id"],
        calls["call_timestamp"],
        F.to_date(calls["call_timestamp"]).alias("call_date"),
        calls["channel"],
        calls["call_duration_seconds"],
        calls["sentiment_score"],
        calls["sentiment_label"],
        customers["name"].alias("customer_name"),
        customers["region"],
        customers["subscription_type"],
    )


# -----------------------------------------------------------------------------
# 1. GOLD_DAILY_SENTIMENT_DISTRIBUTION
#    Volume and average sentiment score broken out by sentiment label per day.
# -----------------------------------------------------------------------------
@dlt.table(
    name="gold_daily_sentiment_distribution",
    comment="Daily count and average sentiment score, broken out by sentiment label.",
    table_properties={"quality": "gold"},
)
def gold_daily_sentiment_distribution():
    df = dlt.read("gold_calls_enriched_vw")

    daily_totals = df.groupBy("call_date").agg(F.count("*").alias("daily_total_calls"))

    by_label = df.groupBy("call_date", "sentiment_label").agg(
        F.count("*").alias("call_count"),
        F.avg("sentiment_score").alias("avg_sentiment_score"),
    )

    return by_label.join(daily_totals, on="call_date").withColumn(
        "pct_of_daily_calls",
        F.round(F.col("call_count") / F.col("daily_total_calls") * 100, 2),
    ).drop("daily_total_calls")


# -----------------------------------------------------------------------------
# 2. GOLD_DAILY_CALL_VOLUME
#    Overall call volume trends per day, broken out by region and channel.
# -----------------------------------------------------------------------------
@dlt.table(
    name="gold_daily_call_volume",
    comment="Daily call volume and average handling time by region and channel.",
    table_properties={"quality": "gold"},
)
def gold_daily_call_volume():
    df = dlt.read("gold_calls_enriched_vw")

    return df.groupBy("call_date", "region", "channel").agg(
        F.count("*").alias("call_count"),
        F.round(F.avg("call_duration_seconds"), 1).alias("avg_call_duration_seconds"),
    )


# -----------------------------------------------------------------------------
# 3. GOLD_HIGH_RISK_CUSTOMERS
#    Customers with a concerning volume/intensity of negative sentiment over
#    the trailing lookback window — candidates for retention outreach.
# -----------------------------------------------------------------------------
@dlt.table(
    name="gold_high_risk_customers",
    comment=(
        "Customers flagged as high-risk based on trailing 7-day negative call "
        "volume and average sentiment score."
    ),
    table_properties={"quality": "gold"},
)
def gold_high_risk_customers():
    df = dlt.read("gold_calls_enriched_vw")

    max_date = df.agg(F.max("call_date")).collect()[0][0]
    window_start = F.date_sub(F.lit(max_date), HIGH_RISK_LOOKBACK_DAYS)

    recent = df.filter(F.col("call_date") >= window_start)

    agg = recent.groupBy("customer_id", "customer_name", "region", "subscription_type").agg(
        F.count("*").alias("total_calls_7d"),
        F.sum(F.when(F.col("sentiment_label") == "negative", 1).otherwise(0)).alias(
            "negative_calls_7d"
        ),
        F.round(F.avg("sentiment_score"), 3).alias("avg_sentiment_score_7d"),
    )

    return agg.withColumn(
        "risk_flag",
        F.when(
            (F.col("negative_calls_7d") >= HIGH_RISK_NEGATIVE_CALL_THRESHOLD)
            & (F.col("avg_sentiment_score_7d") <= HIGH_RISK_AVG_SENTIMENT_THRESHOLD),
            F.lit("high_risk"),
        ).otherwise(F.lit("normal")),
    ).filter("risk_flag = 'high_risk'")


# -----------------------------------------------------------------------------
# 4. GOLD_REGION_WISE_SENTIMENT
#    Sentiment trends broken out by customer region.
# -----------------------------------------------------------------------------
@dlt.table(
    name="gold_region_wise_sentiment",
    comment="Daily sentiment trends broken out by customer region.",
    table_properties={"quality": "gold"},
)
def gold_region_wise_sentiment():
    df = dlt.read("gold_calls_enriched_vw")

    return df.groupBy("call_date", "region").agg(
        F.count("*").alias("call_count"),
        F.round(F.avg("sentiment_score"), 3).alias("avg_sentiment_score"),
        F.round(
            F.sum(F.when(F.col("sentiment_label") == "negative", 1).otherwise(0))
            / F.count("*")
            * 100,
            2,
        ).alias("negative_pct"),
    )


# -----------------------------------------------------------------------------
# 5. GOLD_SUBSCRIPTION_SENTIMENT
#    Sentiment trends broken out by subscription tier.
# -----------------------------------------------------------------------------
@dlt.table(
    name="gold_subscription_sentiment",
    comment="Daily sentiment trends broken out by subscription tier.",
    table_properties={"quality": "gold"},
)
def gold_subscription_sentiment():
    df = dlt.read("gold_calls_enriched_vw")

    return df.groupBy("call_date", "subscription_type").agg(
        F.count("*").alias("call_count"),
        F.round(F.avg("sentiment_score"), 3).alias("avg_sentiment_score"),
        F.round(
            F.sum(F.when(F.col("sentiment_label") == "negative", 1).otherwise(0))
            / F.count("*")
            * 100,
            2,
        ).alias("negative_pct"),
    )

# Notes on Gold design decisions:
# - All five tables read from gold_calls_enriched_vw, a view (not a table), so
#   the region/subscription join against the CURRENT customer snapshot happens
#   once and stays consistent across every KPI. Because it's a view over
#   streaming Silver tables, each Gold table below still refreshes
#   incrementally on its own schedule/trigger.
# - High-risk uses the current max call_date as "today" rather than
#   current_date() so the KPI is deterministic and reproducible against
#   historical/backfilled data, not tied to wall-clock time at refresh time.
# - Every KPI is expressed as an incremental aggregation over Silver, so as
#   new call events land in Bronze, Silver dedups/cleans them, and Gold KPIs
#   update continuously without a full recompute.
