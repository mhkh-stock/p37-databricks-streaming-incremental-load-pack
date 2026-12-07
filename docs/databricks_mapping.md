# Databricks mapping — what this simulation stands for

P37 is a **SQLite/Python simulation** of a Databricks streaming
pipeline. Nothing here is a live stream and nothing is Delta Lake:
the six landing files arrive one batch at a time, and the store is
a local SQLite file. The simulation is honest about that — and the
mapping below is one-to-one, so a team that has run this pack can
lift each piece into real Databricks without redesigning anything.

## Pattern → Databricks feature

| Simulated pattern (this repo) | Real Databricks feature | What changes on the move |
|---|---|---|
| `src/stream_ingest.py` scans `data/landing/` and appends only new files to bronze, tracking them in `ingest_state` | **Auto Loader** (`cloudFiles`) | `spark.readStream.format("cloudFiles").option("cloudFiles.format", "csv").option("cloudFiles.schemaLocation", "...").load("s3://.../landing/")`. Auto Loader *is* the checkpoint: it discovers new files and remembers them, exactly like `ingest_state`. The `batch_id`, `file_name` and `arrival_date` columns this pack adds by hand become `_metadata.file_name` and `_metadata.file_modification_time` for free. Schema evolution (`cloudFiles.schemaEvolutionMode`) replaces the fixed column list in the ingest script. |
| Bronze is append-only; a row is never updated in place | **Delta Lake bronze table** | Append-only writes to a Delta table. Time travel (`VERSION AS OF`) replaces re-running the ingest to see what landed when. |
| `sql/transforms.sql` merge_batch: duplicates rejected (first-seen wins), unknown products quarantined, totals recomputed | **Delta Lake `MERGE INTO`** on `sale_id` | `MERGE INTO silver USING bronze ON silver.sale_id = bronze.sale_id WHEN NOT MATCHED AND bronze.product_id IN (SELECT ...) THEN INSERT ...`. The duplicate branch becomes `WHEN MATCHED THEN ...` (or a `WHEN NOT MATCHED BY SOURCE` audit), and the quarantine branch becomes a second `MERGE` into a quarantine Delta table. The `INSERT OR IGNORE` in this pack is the SQLite stand-in for `MERGE`'s matched/not-matched semantics. |
| Late rows applied if they arrive within 3 days of the sale date; beyond that rejected | **Structured Streaming watermarks** — `withWatermark("sale_date", "3 days")` | The watermark is the same rule, enforced by the engine instead of by the `julianday(arrival_date) - julianday(sale_date) <= 3` test in the merge SQL. State is dropped after the watermark passes, so a row arriving 4 days late is dropped automatically — the same outcome as the `late_beyond_watermark` rejection here. |
| `src/merge.py` runs merge_batch once per batch, then build_gold once | **Delta Live Tables (DLT)** | Bronze, silver and gold become `@dlt.table` definitions in one pipeline: `@dlt.table(name="bronze_sales")`, `@dlt.table(name="silver_sales")`, `@dlt.table(name="fact_sales")`. The pipeline re-runs incrementally on new files, the same way `merge.py` skips batches already in `silver_run_log`. |
| `src/checks.py` — DQ checks as code, run after every load | **DLT expectations** — `@dlt.expect_or_drop` / `@dlt.expect_or_fail` | Each check becomes an expectation on the table it guards: `expect_or_drop("valid_total", "line_amount_pkr = qty * unit_price_pkr")`, `expect_or_fail("known_product", "product_id IS NOT NULL")`. Expectations run *inside* the pipeline, so bad rows never reach gold — here they are caught after the load and quarantined instead. |
| Price change → `dim_product` SCD Type 2 (valid_from / valid_to / is_current) | **Delta Lake SCD Type 2 `MERGE`** (or DLT `apply_changes`) | `apply_changes(keys=["product_id"], sequence_by="price_change_date", stored_as_scd_type=2)` on the product feed produces exactly the two-version history this pack builds by hand: old price valid until the day before the change, new price current from the change date. |
| `silver_run_log` — one row per batch with landed / kept / dropped / fixed counts | **DLT pipeline event log + Delta table history** | The event log records every micro-batch (rows in, rows out, expectations violated) the way `silver_run_log` does. `DESCRIBE HISTORY silver_sales` shows the same per-batch story at the table level. |
| Gold star schema in SQLite (`fact_sales` + `dim_product` + `dim_customer` + `dim_date`) | **Unity Catalog, three schemas: bronze / silver / gold** | Same tables, same grain, same names — only the catalog changes. Unity Catalog adds what SQLite cannot: who may read gold, lineage from landing file to dashboard, and audit of every query. |
| `outputs/stream_summary.json` — the numbers every other file reads | **A gold summary table + a BI tool** | In production the summary is a view on gold (`gold.stream_summary`) and the workbook/dashboard reads it live instead of from a JSON file. The rule stays: headline numbers are computed, never typed. |

## What does NOT map (honest limits)

- **No real streaming.** This pack processes six files in a loop.
  A live stream needs a real source (Kafka, Kinesis, or Auto
  Loader on cloud storage) and a trigger (`Trigger.AvailableNow`
  for batch-style runs, `Trigger.ProcessingTime` for continuous).
- **No exactly-once guarantees.** SQLite gives atomic commits per
  batch, but a crash between the bronze append and the silver
  merge would need a manual re-run. Delta + Structured Streaming
  checkpointing gives exactly-once; this pack gives at-least-once
  with idempotent re-runs (re-running ingest loads nothing twice;
  re-running merge skips merged batches).
- **No schema evolution.** The landing files all share one column
  list. A real landing zone drifts — new columns, renamed
  columns — and Auto Loader's schema evolution handles it; here
  a changed column list breaks the ingest loudly, which is the
  correct failure for a simulation.
- **No scale story.** 584 rows in SQLite prove the *logic*; they
  say nothing about throughput. The same SQL shapes run unchanged
  on Delta at millions of rows — the proof of scale is a load test
  on the real platform, not a claim in this repo.
- **No cost story.** Databricks bills by DBU. Nothing in this pack
  estimates that; the client should run one real batch through
  Auto Loader + DLT on their own workspace and read the bill
  before committing to a schedule.
