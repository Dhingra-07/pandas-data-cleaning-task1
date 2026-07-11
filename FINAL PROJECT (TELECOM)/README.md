# Customer Sentiment Monitoring Pipeline

A near-real-time Databricks pipeline that ingests thousands of daily customer
calls plus batch customer profile data, and produces five continuously
updating KPI datasets for sentiment monitoring.

## Architecture

```
                 ┌─────────────────────┐        ┌──────────────────────┐
                 │  Call events (JSON) │        │ Customer CSV batches │
                 │  continuous stream  │        │  periodic drops      │
                 └──────────┬──────────┘        └───────────┬──────────┘
                            │  Auto Loader                   │  Auto Loader
                            ▼                                ▼
                 ┌─────────────────────┐        ┌──────────────────────┐
   BRONZE        │   bronze_calls      │        │  bronze_customers    │
   (raw, as-is)  │  zero transformation│        │  zero transformation │
                 └──────────┬──────────┘        └───────────┬──────────┘
                            │                                │
                            ▼                                ▼
                 ┌─────────────────────┐        ┌──────────────────────┐
   SILVER        │   silver_calls      │        │ silver_customers_scd2│
   (cleansed +   │ flatten, watermark, │        │  APPLY CHANGES INTO  │
    enriched)    │ dedup, DQ checks    │        │  (SCD Type 2 history)│
                 └──────────┬──────────┘        └───────────┬──────────┘
                            │                                │
                            └───────────────┬────────────────┘
                                            ▼
                              gold_calls_enriched_vw
                          (calls joined to current customer)
                                            │
        ┌───────────────┬───────────────┬───┴───────────┬───────────────┐
        ▼               ▼               ▼               ▼               ▼
  daily_sentiment  daily_call_    high_risk_    region_wise_   subscription_
  distribution     volume         customers     sentiment      sentiment
   GOLD            GOLD           GOLD          GOLD           GOLD
```

## Layers

### Bronze — `01_bronze_layer.py`
- `bronze_calls`: continuous JSON stream, ingested via **Databricks Auto
  Loader** (`cloudFiles`), schema inferred and evolved automatically
  (`addNewColumns`).
- `bronze_customers`: batch CSV drops, also ingested via Auto Loader for
  incremental file discovery and the same schema-evolution safety net.
- No filtering, casting, or business logic — an exact, replayable copy of
  what was received.

### Silver — `02_silver_layer.py`
- `silver_calls`: flattens the nested `agent`/`sentiment` JSON structs,
  applies a **2-hour event-time watermark** on `call_timestamp` to bound
  state for late-arriving calls, and **deduplicates** on `call_id` within
  that watermark window. Data-quality expectations quarantine structurally
  broken rows (`expect_or_drop`) while flagging-but-keeping merely
  implausible ones (`expect`).
- `silver_customers_scd2`: a **materialized SCD Type 2 dimension** built
  with `APPLY CHANGES INTO`, keyed on `customer_id` and sequenced by
  `last_updated_timestamp`. Databricks manages the `__START_AT`/`__END_AT`
  validity columns automatically, giving full history of every attribute
  change (region moves, subscription changes, etc.) without hand-rolled
  merge logic.
- `silver_customers_current`: a lightweight view over the SCD2 table
  filtered to the currently-active row per customer, used by Gold for
  "as of now" joins.

### Gold — `03_gold_layer.py`
Five curated KPI datasets, all built on `gold_calls_enriched_vw` (calls
joined to current customer attributes), each independently, incrementally
refreshed:

| Table | Purpose |
|---|---|
| `gold_daily_sentiment_distribution` | Daily volume + avg sentiment score by sentiment label |
| `gold_daily_call_volume` | Daily call volume + avg handle time by region/channel |
| `gold_high_risk_customers` | Customers with high negative-call volume + low avg sentiment over trailing 7 days |
| `gold_region_wise_sentiment` | Daily sentiment trend by customer region |
| `gold_subscription_sentiment` | Daily sentiment trend by subscription tier |

## Key requirements and how each is met

| Requirement | Implementation |
|---|---|
| Incremental processing | Every table is a DLT streaming table/materialized view; only new/changed data is processed per trigger |
| Schema evolution | `cloudFiles.schemaEvolutionMode = "addNewColumns"` on both Bronze sources |
| Continuous KPI updates | Pipeline mode `continuous: true` in `pipeline_settings.json`; Gold recomputes as Silver changes |
| Event-time watermarking | `withWatermark("call_timestamp", "2 hours")` in `silver_calls` |
| Deduplication | `dropDuplicatesWithinWatermark(["call_id"])` |
| Flattening nested JSON | Struct field extraction (`agent.agent_id`, `sentiment.score`, etc.) in `silver_calls` |
| CDC / SCD Type 2 | `dlt.apply_changes(..., stored_as_scd_type=2)` on `silver_customers_scd2` |
| Materialized view for history | `silver_customers_scd2` is a fully materialized, queryable Delta table |

## Files

- `01_bronze_layer.py` — Auto Loader ingestion (JSON stream + CSV batch)
- `02_silver_layer.py` — cleansing, flattening, watermarking, dedup, SCD2
- `03_gold_layer.py` — five Gold KPI tables
- `pipeline_settings.json` — Lakeflow Declarative Pipeline (DLT) configuration
- `README.md` — this document

## Running it

1. Import the three `.py` files into a Databricks Repo or Workspace folder.
2. Update the notebook paths in `pipeline_settings.json` under `libraries` to
   match your workspace location, and update `RAW_CALLS_PATH` /
   `RAW_CUSTOMERS_PATH` in `01_bronze_layer.py` to your actual landing zones.
3. Create a pipeline from `pipeline_settings.json` (Workflows → Delta Live
   Tables → Create Pipeline → JSON mode), or `databricks pipelines create
   --json @pipeline_settings.json` via the CLI.
4. Start the pipeline. In `continuous` mode it stays running, ingesting new
   call/customer files as they land and refreshing all nine tables
   (2 Bronze + 2 Silver + 5 Gold) incrementally.

## Suggested extensions (not yet implemented)

- Alerting off `gold_high_risk_customers` (e.g. a Databricks SQL alert or a
  job that pages the retention team when new high-risk customers appear).
- A `_quarantine` sink for rows dropped by `expect_or_drop` so nothing is
  silently lost.
- Unit tests for the flattening/watermarking logic using `chispa` or
  `pytest` against sample JSON fixtures.
