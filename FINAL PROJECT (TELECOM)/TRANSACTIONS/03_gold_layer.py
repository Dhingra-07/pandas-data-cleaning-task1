# Databricks notebook / Lakeflow Declarative Pipeline (DLT) source
# =============================================================================
# GOLD LAYER
# Five curated, continuously-updating KPI datasets, each a materialized view
# built on top of Silver. Each table recomputes incrementally as new Bronze/
# Silver data arrives — no manual refresh required.
#
# All aggregation logic lives in transformations.py so it can be unit tested
# with a local SparkSession (see test_transformations.py) independent of a
# live DLT pipeline.
# =============================================================================

import dlt
from pyspark.sql import functions as F
from transformations import (
    enrich_calls_with_customers,
    daily_sentiment_distribution,
    daily_call_volume,
    high_risk_customers,
    region_wise_sentiment,
    subscription_sentiment,
)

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
    return enrich_calls_with_customers(calls, customers)


# -----------------------------------------------------------------------------
# 1. GOLD_DAILY_SENTIMENT_DISTRIBUTION
# -----------------------------------------------------------------------------
@dlt.table(
    name="gold_daily_sentiment_distribution",
    comment="Daily count and average sentiment score, broken out by sentiment label.",
    table_properties={"quality": "gold"},
)
def gold_daily_sentiment_distribution():
    return daily_sentiment_distribution(dlt.read("gold_calls_enriched_vw"))


# -----------------------------------------------------------------------------
# 2. GOLD_DAILY_CALL_VOLUME
# -----------------------------------------------------------------------------
@dlt.table(
    name="gold_daily_call_volume",
    comment="Daily call volume and average handling time by region and channel.",
    table_properties={"quality": "gold"},
)
def gold_daily_call_volume():
    return daily_call_volume(dlt.read("gold_calls_enriched_vw"))


# -----------------------------------------------------------------------------
# 3. GOLD_HIGH_RISK_CUSTOMERS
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
    return high_risk_customers(
        dlt.read("gold_calls_enriched_vw"),
        lookback_days=HIGH_RISK_LOOKBACK_DAYS,
        negative_call_threshold=HIGH_RISK_NEGATIVE_CALL_THRESHOLD,
        avg_sentiment_threshold=HIGH_RISK_AVG_SENTIMENT_THRESHOLD,
    )


# -----------------------------------------------------------------------------
# 4. GOLD_REGION_WISE_SENTIMENT
# -----------------------------------------------------------------------------
@dlt.table(
    name="gold_region_wise_sentiment",
    comment="Daily sentiment trends broken out by customer region.",
    table_properties={"quality": "gold"},
)
def gold_region_wise_sentiment():
    return region_wise_sentiment(dlt.read("gold_calls_enriched_vw"))


# -----------------------------------------------------------------------------
# 5. GOLD_SUBSCRIPTION_SENTIMENT
# -----------------------------------------------------------------------------
@dlt.table(
    name="gold_subscription_sentiment",
    comment="Daily sentiment trends broken out by subscription tier.",
    table_properties={"quality": "gold"},
)
def gold_subscription_sentiment():
    return subscription_sentiment(dlt.read("gold_calls_enriched_vw"))

# Notes on Gold design decisions:
# - All five tables read from gold_calls_enriched_vw, a view (not a table), so
#   the region/subscription join against the CURRENT customer snapshot happens
#   once and stays consistent across every KPI.
# - High-risk uses the current max call_date as "today" rather than
#   current_date() so the KPI is deterministic and reproducible against
#   historical/backfilled data, not tied to wall-clock time at refresh time.
# - The actual aggregation logic is imported from transformations.py, the same
#   module exercised by test_transformations.py — so passing tests are
#   evidence about the code that actually runs in the pipeline, not a copy of it.
