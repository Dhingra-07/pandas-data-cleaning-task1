# Test Cases — Customer Sentiment Monitoring Pipeline

Two tiers of testing are used, matching what's realistic to verify at each level:

- **Unit tests** (`test_transformations.py`) — run locally with `pytest` against
  a local SparkSession. No Databricks account needed. Covers the pure
  transformation logic: flattening, deduplication, quality filters, and all
  five Gold KPI calculations.
- **Integration / pipeline tests** — require a running Lakeflow Declarative
  Pipeline on Databricks, since they exercise Auto Loader, watermarked
  streaming state, and `APPLY CHANGES INTO`, none of which exist outside the
  Databricks runtime. These are described here as manual test procedures with
  expected outcomes.

## A. Unit test cases (automated, `pytest test_transformations.py -v`)

| ID | Layer | Test | Input summary | Expected result |
|---|---|---|---|---|
| TC-S01 | Silver | `test_flatten_calls_extracts_nested_fields` | One call with nested `agent`/`sentiment` structs | Nested fields appear as flat top-level columns; label is lower-cased |
| TC-S02 | Silver | `test_flatten_calls_casts_timestamp` | `call_timestamp` as an ISO string | Output column type is `timestamp`, not `string` |
| TC-S03 | Silver | `test_dedupe_calls_removes_duplicate_call_ids` | 2 rows sharing one `call_id` + 1 distinct row | Result has 2 rows, not 3 |
| TC-S04 | Silver | `test_quality_filter_drops_null_call_id` | 1 row with `call_id = NULL`, 1 valid row | Only the valid row survives |
| TC-S05 | Silver | `test_current_customers_filters_active_scd2_row` | SCD2 history with 2 rows for one customer (one closed, one open) | Only the `__END_AT IS NULL` row is returned |
| TC-G01 | Gold | `test_daily_sentiment_distribution_percentages_sum_to_100` | 4 calls, one day, 3 sentiment labels | `pct_of_daily_calls` across labels sums to 100; negative row = 50% |
| TC-G02 | Gold | `test_daily_call_volume_counts_per_region_channel` | 3 calls across 2 channels | Per-channel `call_count` and `avg_call_duration_seconds` match hand-computed values |
| TC-G03 | Gold | `test_high_risk_customers_flags_repeated_negative_callers` | Customer A: 3 negative calls; Customer B: 1 negative call | A is flagged `high_risk`; B is not |
| TC-G04 | Gold | `test_high_risk_customers_excludes_out_of_window_calls` | 3 negative calls older than the 7-day lookback | Customer is NOT flagged — old calls don't count |
| TC-G05 | Gold | `test_region_wise_sentiment_negative_pct` | 1 negative + 1 positive call, same region | `negative_pct` = 50.0 |
| TC-G06 | Gold | `test_subscription_sentiment_negative_pct` | 2 negative + 1 positive, same tier | `negative_pct` = 66.67 |
| TC-G07 | Gold | `test_enrich_calls_with_customers_left_join_preserves_orphan_calls` | A call whose `customer_id` has no match in the customer dimension | Call row is kept (left join) with `region = NULL`, not silently dropped |

Run them with:
```bash
pip install pyspark==3.5.1 pytest
pytest test_transformations.py -v
```

## B. Integration / pipeline test cases (manual, run on Databricks)

| ID | Feature under test | Procedure | Expected result |
|---|---|---|---|
| TC-I01 | Auto Loader ingestion | Drop a new JSON file into the calls landing path while the pipeline is running | `bronze_calls` picks it up on the next trigger; row count increases; no reprocessing of prior files |
| TC-I02 | Schema evolution | Add a new field (e.g. `sentiment.confidence`) to the JSON payload and drop a file containing it | Pipeline detects the new column, updates the schema, and restarts automatically rather than failing or silently dropping the field |
| TC-I03 | Event-time watermarking | Send a call event with `call_timestamp` 3 hours in the past (older than the 2-hour watermark) | Record is excluded from `silver_calls`' stateful aggregation; verify it does not appear in Gold's daily rollups for its date |
| TC-I04 | Late-but-in-window record | Send a call event with `call_timestamp` 30 minutes in the past (within the 2-hour watermark) | Record IS included and correctly aggregated into the right day's Gold KPIs |
| TC-I05 | Deduplication at streaming scale | Replay the same `call_id` twice within the watermark window (simulating at-least-once delivery) | `silver_calls` contains exactly one row for that `call_id` |
| TC-I06 | SCD Type 2 history | Update a customer's `region` in a new CSV batch and re-run the pipeline | `silver_customers_scd2` gets a new row for that customer with `__START_AT` = new batch time; the prior row's `__END_AT` is set (not left `NULL`) |
| TC-I07 | SCD2 current-state view | After TC-I06, query `silver_customers_current` | Only the new region appears; the old region row is excluded |
| TC-I08 | Out-of-order customer updates | Send two customer updates for the same `customer_id` with `last_updated_timestamp` out of arrival order | `silver_customers_scd2` reflects the correct chronological order by event timestamp, not arrival order |
| TC-I09 | Continuous KPI refresh | With the pipeline running in `continuous` mode, ingest a new batch of calls | All 5 Gold tables' row counts/metrics update without manually restarting the pipeline |
| TC-I10 | End-to-end volume | Load a full day of synthetic data (thousands of calls) | Pipeline completes without failure; `gold_daily_call_volume` total matches the number of unique `call_id`s ingested that day |
| TC-I11 | Data quality expectations | Send a call record with `call_id = NULL` | Row is dropped from `silver_calls` (via `expect_or_drop`) and counted in the pipeline's DQ metrics UI, not silently lost with no visibility |

## C. Notes on coverage

- Unit tests (A) validate business logic correctness — the calculations
  themselves are right, independent of the streaming/Databricks-specific
  plumbing.
- Integration tests (B) validate that the Databricks-specific mechanisms
  (Auto Loader, watermarking, `APPLY CHANGES INTO`) are wired correctly and
  behave as expected under realistic conditions (late data, duplicates,
  out-of-order updates, schema drift).
- Neither tier currently includes load/performance testing (e.g. sustained
  throughput at "thousands of calls per day") — if your project requires it,
  that would be a third tier using the data generator to sustain a fixed
  events/sec rate against a running pipeline and observing trigger latency.
