# P37 — Databricks-Style Streaming & Incremental Load Pack: Full Documentation

I am Muhammad Hashir. I built this project as a sample delivery for a service I offer distributors and shops whose sales files arrive through the week: a warehouse that updates itself as new files land, one micro-batch at a time, without anyone re-running a full load.

This document explains the whole project in order. It covers the problem, the data, the pipeline, the database, the merge rules, the outputs, the checks, and the limits. Every number in this document comes from the code or the data in this repo. I checked each number before writing it.

One warning first, because it matters. Beas Traders is not a real business. The retailers, the products, and the 584 sale lines are synthetic SAMPLE data. I generated them in this repo with a fixed seed, 37. The files carry the `_SAMPLE` label for that reason. The method is the real product here. The same ingest, merge rules, watermark, price history, and run log run on a client's real landing files. The defects in the sample — 2 duplicates, 2 late rows, 1 wrong total, 2 unknown products, and 1 price change — were set on purpose. They exist so each merge rule can be proven against them, row by row.

A second warning, just as plain. This is a SQLite and Python simulation of Databricks streaming. It is not Delta Lake. It is not a live stream. Nothing in this repo has run on a Databricks workspace. Section 5 maps each simulated pattern to its real Databricks feature. Section 12 states what does not map.

## 1. Overview

This project takes sales files as they land and keeps a warehouse correct after each one.

The input is a landing folder. One CSV file lands per day. In the sample there are 6 files, one for each day from Monday 2026-11-02 to Saturday 2026-11-07. Together they hold 584 sale lines.

The pipeline has three layers, the medallion pattern:

- **Bronze** — every landed row, appended exactly as it arrived. Nothing is edited here. A checkpoint table remembers which files are already loaded, so a re-run loads nothing twice.
- **Silver** — the clean rows only. Duplicates are dropped. Unknown products are quarantined. Late rows inside the watermark are applied and flagged. Every line total is recomputed. A run log records what happened to every batch.
- **Gold** — a star schema for reporting: one fact table, `fact_sales`, and three dimensions — product, customer, and date. The product dimension keeps price history as SCD Type 2.

The outputs a client reads are:

- A 2-page PDF report: what landed per batch, what was fixed row by row, the gold totals, and how to run the same pipeline in real Databricks.
- An Excel workbook with 3 sheets — Dashboard, Batches, and Gold Summary. The 13 Dashboard KPIs are live formulas.
- Two charts: rows landed against rows kept per batch, and clean revenue per batch.
- A machine-readable JSON summary and a CSV run log. Every other output reads its numbers from these.
- The kept SQL for the whole merge, so the client owns the logic, not just the result.
- A mapping document that ties each simulated pattern to its real Databricks feature.

The sample result, in one line: 584 rows landed in 6 micro-batches, 580 clean rows reached gold, and gold revenue is PKR 3,964,820. The 4 rows that did not reach gold are named, with reasons. Nothing is lost silently.

The tools are plain on purpose:

- SQL on SQLite, through Python's built-in `sqlite3` module. No database server.
- Python 3.12 for generation, ingest, merge, charts, workbook, report, and checks. No pandas.
- `openpyxl` for the workbook, `matplotlib` and `numpy` for the charts, `reportlab` for the PDF. All four are pinned in `requirements.txt`.
- LibreOffice, headless, to recalculate the workbook formulas so the checks can read real values.

## 2. Business problem

The question this pack answers is simple:

> When a new sales file lands in the morning, is the warehouse already right by lunch — without anyone re-running a full load?

A wholesaler whose files arrive through the week does not want a nightly rebuild. A full reload every morning is slow. It is also risky. Reload the whole week after a price change and the old price is gone. Old sales quietly change value. Nobody notices until a total is questioned.

The real problems are smaller and they arrive with the files:

- The same sale line lands twice, in two different files. Count it twice and revenue is wrong.
- A sale arrives days after it happened. Drop it and revenue is short. Apply it without a rule and very old rows keep rewriting history.
- A line total in the file does not equal quantity times price. Trust the file and the warehouse carries the error.
- A product code in the file has no row in the catalogue. Load it and reports break. Delete it silently and nobody can explain the missing money.
- A price changes mid-week. Overwrite the product row and every old sale is restated at the new price.

So the business need is not just loading. It is loading with rules, and a log. After each file, the owner should be able to ask three questions and get exact answers. What landed? What was kept? What was refused, and why?

That is what this pack delivers. Each file is merged the moment it lands. Each rule is stated in one place. Each batch writes one run-log row that accounts for every landed row: landed equals kept plus duplicates plus quarantined. In the sample that equation holds for all 6 batches.

This pack is the streaming half of a pair. My P25 pack builds a lakehouse in one batch load. P37 processes one micro-batch at a time and remembers what it has already seen. A shop that only reloads everything rebuilds its warehouse every morning. A shop that runs this pattern never does.

## 3. What it delivers

For the SAMPLE delivery — Beas Traders, Lahore, 2–7 Nov 2026 — the pack delivers these verified results:

- **584 rows landed** in 6 micro-batches, from 6 landing files.
- **580 clean rows in gold**, in `fact_sales`, one row per clean sale line.
- **Gold revenue PKR 3,964,820.** Silver holds the same 580 rows and the same PKR 3,964,820. The two layers agree exactly.
- **2 duplicates dropped.** BT-0106 first landed in batch_02 and repeated in batch_04. BT-0203 first landed in batch_03 and repeated in batch_06. First-seen wins both times.
- **2 late rows applied.** BT-0380 and BT-0381 were sold on 2026-11-02 and arrived on 2026-11-05. That is 3 days late, inside the 3-day watermark. Both are in gold, flagged `is_late = 1`.
- **1 total corrected.** BT-0218 stated PKR 12,400. Quantity times price is PKR 7,400. Silver stores PKR 7,400 and keeps the stated value for audit.
- **2 rows quarantined.** BT-0136 carries product PRD-99. BT-0442 carries product PRD-98. Neither code is in the catalogue. Both rows sit in `silver_rejected` with the reason recorded. Neither reached gold.
- **1 price change kept as history.** Cooking Oil 5L rose from PKR 2,850 to PKR 3,050 from 2026-11-05. The product dimension holds 2 versions. Old-price sales earned PKR 210,900. New-price sales earned PKR 198,250.
- **A run log for every batch.** Six rows, one per batch, with landed, kept, duplicates, late, corrected, and quarantined counts.
- **Zero orphan fact rows and zero price mismatches** in gold. Every fact row points at a real dimension row, and every fact price equals the product version in effect on its sale date.

The headline category result: Grains earned PKR 1,527,500, which is 38.53% of revenue, on 131 sale lines. The top product by revenue is Sugar 50kg at PKR 763,200. The best batch is batch_05 at PKR 790,560. The worst is batch_03 at PKR 553,370. The average batch revenue is PKR 660,803.33.

For a real client, the same pack delivers the working pipeline, not just these numbers. They get the landing-zone design, the checkpointed ingest, the incremental merge with its rules, the gold star schema with price history, the workbook, the report, the charts, the kept SQL, the Databricks mapping, and checks as code that re-prove the pipeline from their raw files. `PACKAGE-NOTE.md` states the service tiers and what is not included. A live Databricks workspace is not included. The client runs the real version on their own account, using the mapping document.

## 4. Data

All data in this repo is synthetic SAMPLE data. I generated it with `src/generate_data.py`, seed 37. Re-running the generator produces byte-identical files. I verified that in a clean copy before writing this document.

### Landing files

Six files sit in `data/landing/`, one per day. Nothing is edited in place. The ingest only reads them.

| Batch | File date | Rows landed | Rows kept | Revenue kept (PKR) |
|---|---|---|---|---|
| batch_01 | 2026-11-02 | 95 | 95 | 577,120 |
| batch_02 | 2026-11-03 | 102 | 101 | 676,300 |
| batch_03 | 2026-11-04 | 88 | 88 | 553,370 |
| batch_04 | 2026-11-05 | 97 | 96 | 677,470 |
| batch_05 | 2026-11-06 | 104 | 103 | 790,560 |
| batch_06 | 2026-11-07 | 98 | 97 | 690,000 |
| **Total** | | **584** | **580** | **3,964,820** |

Revenue here is grouped by the batch that delivered the row, not by sale date. The two late rows count in batch_04 revenue, because that is when they arrived. Grouped by sale date instead, 2026-11-02 holds 97 clean lines and PKR 586,020, and 2026-11-05 holds 94 lines and PKR 668,570. The other four days match their batch figures.

Each landing row has 8 columns:

| Column | Meaning |
|---|---|
| `sale_id` | Unique sale-line key, `BT-0001` onwards. This is the merge key. |
| `sale_date` | The date the sale happened, ISO format. |
| `order_id` | The order this line belongs to. |
| `customer_id` | Retailer, `CUST-001` to `CUST-040`. |
| `product_id` | Catalogue product, `PRD-01` to `PRD-14`. PRD-98 and PRD-99 are the planted unknowns. |
| `qty` | Units sold, a whole number. |
| `unit_price_pkr` | Price in effect on the sale date. |
| `line_amount_pkr` | Stated line total. Silver recomputes it. One row states it wrong on purpose. |

The grain is one row per sale line: one order, one product, one day. The 580 clean lines belong to 434 distinct orders and 1,564 units. The average clean line is PKR 6,835.90. All 40 retailers bought at least once in the week.

### Reference files

Two files sit in `data/raw/`:

- `products_SAMPLE.csv` — 14 products in 6 categories. Grains and Pulses & Spices have 3 products each. Oils & Ghee, Beverages, Household, and Snacks have 2 each. Each row carries the base price, and one row — PRD-04, Cooking Oil 5L — also carries a price-change date, 2026-11-05, and a new price, PKR 3,050.
- `customers_SAMPLE.csv` — 40 retailers. Each has a shop name, an area, a city, and a signup date in 2025. The city column says Lahore for all 40. The area column has 14 values, including Sheikhupura, Kasur, and Gujranwala, which are nearby towns recorded as areas. Section 12 notes this.

### Manifests

Two JSON files record the contract the checks verify. `data/landing/defects_manifest.json` and `data/raw/data_manifest.json` hold the same content: the seed, the 3-day watermark, the 6 batches with their row counts, the totals — 584 landing rows, 14 products, 40 customers, 434 orders — and the planted defects, named one by one.

### The planted defects

A streaming pack that only ever sees clean data proves nothing. Each defect exercises one rule:

- **2 duplicates** — BT-0106 and BT-0203. Each is a byte-identical copy of an earlier row, landing in a later file. Rule: first-seen wins, the repeat is rejected.
- **2 late rows** — BT-0380 (PKR 3,100) and BT-0381 (PKR 5,800). Sold 2026-11-02, arrived 2026-11-05. Rule: inside the watermark, so applied and flagged.
- **1 wrong total** — BT-0218. Stated PKR 12,400, correct PKR 7,400, a PKR 5,000 overstatement. Rule: recompute, flag, keep the stated value.
- **2 unknown products** — PRD-99 in batch_02 (BT-0136, stated PKR 999) and PRD-98 in batch_05 (BT-0442, stated PKR 2,998). Rule: quarantine with the reason, never load to gold.
- **1 price change** — PRD-04, PKR 2,850 to PKR 3,050 from 2026-11-05. Rule: SCD Type 2, two dimension versions, old sales keep the old price.

`data/README.md` is the data dictionary. It states the same files, columns, and defects.

## 5. Architecture / pipeline

The pipeline runs in five stages. Each stage is one script or one SQL step. Re-running any stage is safe.

```
data/landing/batch_01..06 (584 rows)
        |
        v
src/stream_ingest.py   new files only, ingest_state checkpoint
        |
        v
bronze_sales (584, append-only)
        |
        v
src/merge.py  ->  sql/transforms.sql merge_batch, once per batch
        |         duplicates dropped, late applied, totals recomputed,
        |         unknown products quarantined, run log per batch
        v
silver_sales (580) + silver_rejected (4) + silver_run_log (6)
        |
        v
sql/transforms.sql build_gold
        |
        v
fact_sales (580) + dim_product (15) + dim_customer (40) + dim_date (6)
        |
        v
charts + workbook + PDF report     checks verify all of it
```

**Stage 1 — generate.** `src/generate_data.py` writes the 6 SAMPLE landing files, the catalogue, the retailer pool, and the two manifests. A real client skips this stage. Their own files land in the folder instead.

**Stage 2 — ingest.** `src/stream_ingest.py` scans `data/landing/` for `batch_*.csv` files. The file name is the contract: `batch_<number>_<YYYY-MM-DD>_<name>.csv`. The batch id and arrival date come from the name. A file whose name does not fit is refused by name, and nothing from it is loaded. Each file is validated before loading: all 8 columns present, no blank values, quantity a whole number, prices numeric, sale date a real ISO date. One bad row refuses the whole file, with the file and row named. New files are appended to `bronze_sales` with the batch id, file name, arrival date, a fixed 08:00 arrival timestamp, and the load time. The file is then recorded in `ingest_state`, the checkpoint. A second run finds no new files and prints that bronze already holds 584 rows. I verified this re-run behaviour in the clean copy.

**Stage 3 — merge.** `src/merge.py` loads the reference tables from `data/raw/`, then runs the `merge_batch` step from `sql/transforms.sql` once per batch, in batch order. Batches already in `silver_run_log` are skipped, so a re-run merges nothing twice. The merge rules are in section 7. After the batches, it runs `build_gold` once, then the reconcile queries, then writes `outputs/stream_summary.json` and `outputs/run_log_SAMPLE.csv`.

**Stage 4 — present.** `src/build_charts.py` renders the two charts from the summary JSON. `src/build_workbook.py` builds the workbook from the summary JSON and two gold queries. `src/recalc.py` recalculates the workbook in LibreOffice. `src/build_report.py` builds the PDF from the summary JSON and the same two gold queries. No output hand-types a number.

**Stage 5 — verify.** `src/checks.py` recomputes everything from the local files and compares. Section 9 describes it.

### How this maps to real Databricks

`docs/databricks_mapping.md` gives the full mapping with code. In short:

| Simulated pattern here | Real Databricks feature |
|---|---|
| `stream_ingest.py` scans the landing folder, appends new files, checkpoint in `ingest_state` | Auto Loader (`cloudFiles`) — it discovers new files and remembers them |
| Bronze append-only, rows never updated | Delta Lake bronze table, with time travel |
| `merge_batch` in `transforms.sql` | Delta Lake `MERGE INTO` on `sale_id`, plus a quarantine table |
| 3-day late rule | Structured Streaming watermark, `withWatermark("sale_date", "3 days")` |
| `merge.py` batch loop | Delta Live Tables pipeline, one table definition per layer |
| `checks.py` after the load | DLT expectations inside the pipeline |
| SCD Type 2 built by hand | DLT `apply_changes` with `stored_as_scd_type = 2` |
| `silver_run_log`, one row per batch | DLT pipeline event log and Delta table history |
| Gold star schema in SQLite | Unity Catalog, three schemas: bronze, silver, gold |
| `stream_summary.json` | A gold summary view read live by a BI tool |

I have not run any of this on Databricks. The mapping is a design statement, written from the patterns. It is not a tested deployment.

## 6. Database design

The database is one SQLite file, `data/processed/beas.db`. It is built by the scripts and never committed. `.gitignore` excludes it. A fresh clone rebuilds it in under a minute. The schema is kept in `sql/schema.sql`. The grain is stated at the top of that file and never changes: one row of `fact_sales` is one clean sale line — one order, one product, one day.

The built database holds 11 tables:

| Table | Rows | What it holds |
|---|---|---|
| `bronze_sales` | 584 | Every landed row, as landed, with batch and file columns added |
| `ingest_state` | 6 | The checkpoint: one row per loaded landing file |
| `ref_product` | 14 | The catalogue, loaded from `data/raw/products_SAMPLE.csv` |
| `ref_customer` | 40 | The retailer pool, loaded from `data/raw/customers_SAMPLE.csv` |
| `silver_sales` | 580 | Clean sale lines, totals recomputed |
| `silver_rejected` | 4 | Every refused row, with its reason |
| `silver_run_log` | 6 | One row per batch: landed, kept, dropped, fixed |
| `dim_product` | 15 | Product dimension, SCD Type 2 on price |
| `dim_customer` | 40 | Customer dimension |
| `dim_date` | 6 | Date dimension, one row per sale date present |
| `fact_sales` | 580 | Gold fact: one row per clean sale line |

### Bronze and checkpoint

`bronze_sales` has the 8 landing columns plus 5 ingest columns: `batch_id`, `file_name`, `arrival_date`, `arrival_ts`, and `loaded_at`. The stated `line_amount_pkr` is stored as landed, wrong total included. Bronze is evidence. It is never corrected. Two indexes support the merge: one on `sale_id`, one on `batch_id`. There is no primary key. The same `sale_id` can appear twice, and in the sample two of them do. That is the point of bronze.

`ingest_state` has `file_name` as its primary key, plus `batch_id`, `rows_loaded`, and `loaded_at`. It is the Auto Loader checkpoint in miniature. If a file name is in this table, the ingest skips it.

### Reference tables

`ref_product` is keyed by `product_id`. It holds the name, category, base price, optional price-change date, optional new price, and current price. `ref_customer` is keyed by `customer_id`. It holds the shop name, area, city, and signup date. `src/merge.py` reloads both tables from the CSV files on every run, deleting the old rows first. The merge rules test membership against these tables: a product or customer with no reference row is quarantined.

### Silver

`silver_sales` is keyed by `sale_id`. A sale line appears at most once. First-seen wins. Each row carries the sale date, order, customer, product, quantity, unit price, and the recomputed `line_amount_pkr`, which always equals `qty * unit_price_pkr`. Three audit columns ride along: `is_late` and `late_days` for late arrivals, and `total_corrected` with `stated_amount_pkr` for corrected totals. The `batch_id` records which batch first delivered the row.

`silver_rejected` holds what silver refused. Its primary key is the triple of sale, batch, and reason. Each row carries a named reason and a plain detail sentence. The reasons the SQL can produce are `duplicate`, `unknown_product`, `unknown_customer`, `invalid_value`, `invalid_date`, `future_dated`, and `late_beyond_watermark`. In the sample only two reasons occur: 2 duplicates and 2 unknown products. The full refused row stays in bronze. The rejected table stores the sale id, batch, reason, detail, and product id, not the whole payload.

`silver_run_log` is keyed by `batch_id`. One row per batch: file name, arrival date, rows landed, rows new, duplicates dropped, late applied, totals corrected, and quarantined. This table is the streaming job's own record. It is also the merge checkpoint. A batch in this table is never merged again.

### Gold star schema

`fact_sales` is the fact. Its primary key is a surrogate, `sale_key`. The business key, `sale_id`, is unique. Foreign keys point to the three dimensions: `date_key`, `product_key`, and `customer_key`. The measures are `qty`, `unit_price_pkr`, and `line_amount_pkr`. Two extra columns ride along for audit: `batch_id`, so revenue can be grouped by arrival batch, and `is_late`.

`dim_product` is SCD Type 2 on price. Each row is one version of one product: surrogate `product_key`, `product_id`, name, category, price, `valid_from`, `valid_to`, and `is_current`. A null `valid_to` means the current version. Fourteen products produce 15 rows, because Cooking Oil 5L has two versions:

| Product | Price (PKR) | Valid from | Valid to | Current |
|---|---|---|---|---|
| Cooking Oil 5L (PRD-04) | 2,850 | 2026-11-02 | 2026-11-04 | No |
| Cooking Oil 5L (PRD-04) | 3,050 | 2026-11-05 | — | Yes |

The first version starts on the earliest sale date in silver, 2026-11-02. That is a build rule, not a real product launch date. Section 12 notes it.

`dim_customer` holds one row per retailer: surrogate key, `customer_id` unique, shop name, area, and city. The signup date from the reference file is not carried into gold. `dim_date` holds one row per sale date present in silver: the ISO date as key, the day name, and the month number. The sample has 6 rows, Monday to Saturday. It is not a calendar spine. Dates with no sales have no row, and there is no year, week, or weekend flag.

Foreign keys are declared on `fact_sales` only. SQLite does not enforce them unless asked, and no script asks. Integrity comes from the merge rules and the checks instead. I ran a foreign-key check on the built database while writing this document. It reports no violations.

## 7. Transformation & analysis logic

All transformation logic lives in `sql/transforms.sql`. It is kept SQL, and it is the SQL the pipeline actually runs. `src/merge.py` splits the file on its step markers and executes three steps: `merge_batch` once per batch, then `build_gold` once, with `reconcile` kept as the proof queries. Nothing in that file is documentation-only.

### The merge rules, in order

For each batch, `merge_batch` applies four statements in a fixed order.

**Rule 1 — duplicates.** A row whose `sale_id` is already in silver is rejected with reason `duplicate`. The same applies to a later copy of an eligible row inside the same batch: the first copy wins, later copies are duplicates. First-seen wins is the whole rule. There is no update path. A corrected re-send of an old sale is dropped as a duplicate, exactly like an exact copy. Section 12 states this plainly.

**Rule 2 — quarantine.** A row that is not already in silver and is not a same-batch repeat is tested for eligibility. One reason is recorded, first match wins, in this order: unknown product, unknown customer, invalid value (quantity or price not positive, or a negative stated amount), invalid date, future-dated (sale date after arrival date), and late beyond the watermark. In the sample, only the unknown-product branch fires, twice.

**Rule 3 — silver insert.** First-seen eligible rows are inserted. Eligible means: known product, known customer, positive quantity and price, non-negative stated amount, and arrival between 0 and 3 days after the sale date. The line total is recomputed as `qty * unit_price_pkr`. The stated total is never trusted. If it differed, `total_corrected` is set and the stated value is kept. If arrival is after the sale date, `is_late` is set and `late_days` records the gap.

**Rule 4 — run log.** One row is written per batch, counted from the tables. Duplicates and quarantined are counted as rows, not as rejected-table entries. That is why the equation always holds: landed equals kept plus duplicates plus quarantined. Late applied and totals corrected count silver rows in the batch with those flags.

### The watermark

The watermark is 3 days. A row arriving more than 3 days after its sale date is rejected as `late_beyond_watermark`. A row arriving 1 to 3 days late is applied and flagged. A row dated after its arrival is rejected as `future_dated`. The test in SQL is `julianday(arrival_date) - julianday(sale_date) BETWEEN 0 AND 3`.

The two planted late rows sit exactly on the boundary: 3 days late, applied. No sample row crosses it. The checks still prove the boundary rule on variant data, described in section 9.

The number 3 is written into the SQL in several places. It is not a setting. Changing the watermark means editing `sql/transforms.sql`, and the summary JSON hardcodes `watermark_days: 3` in `src/merge.py` as well. My README tells a client to set the watermark in `sql/schema.sql`. That is wrong. The schema file only mentions the rule in comments. The rule itself lives in the transforms. Section 12 records this.

### Building gold

`build_gold` rebuilds gold from silver in one step. It deletes the fact and the three dimensions, then re-inserts them. Silver is incremental. Gold is not. Gold is a full rebuild from silver on every merge run, which is why a re-run never double-counts. At sample scale this is instant. At real scale it is the first thing to change, and section 12 says so.

The product dimension is built from `ref_product`. Every product gets a base-price version starting at the earliest silver sale date. A product with a price-change date gets its base version closed the day before the change, and a second version at the new price from the change date, marked current. The catalogue format allows one price change per product. A second change has nowhere to go.

The fact is built by joining silver to the dimensions. The product join is the SCD2 join: the version whose valid range covers the sale date. So a Cooking Oil sale on 2026-11-04 joins the PKR 2,850 version, and a sale on 2026-11-05 joins the PKR 3,050 version. The fact stores the unit price from the sale line itself. The checks prove the two agree on every row: zero price mismatches. Note what this means. The merge never corrects a unit price against the catalogue. It corrects only the line total, from the landed quantity and landed price. If a landed price disagreed with the catalogue version, gold would carry the landed price and the mismatch count would expose it. In the sample they always agree.

### Reconcile

The `reconcile` step keeps six proof queries: gold rows, silver rows, gold revenue, silver revenue, orphan fact rows, and fact price mismatches. `src/merge.py` runs the same questions to build the summary JSON. The sample answers: 580 and 580 rows, PKR 3,964,820 and PKR 3,964,820, 0 orphans, 0 mismatches.

### Workbook formulas

The Dashboard KPIs are formulas over the Batches and Gold Summary sheets. Plain sums cover landed, kept, revenue, duplicates, late, corrected, and quarantined. A second revenue formula sums the category revenue on Gold Summary as a cross-check. Best and worst batch revenue use `MAXIFS` and `MINIFS` over batch revenue greater than zero. The best batch name uses `INDEX` and `MATCH` on the `MAXIFS` result. Average batch revenue uses `AGGREGATE` with errors ignored.

These three functions are post-2007 Excel functions. `openpyxl` writes formulas verbatim. Without the `_xlfn.` prefix, LibreOffice shows `#NAME?` for them. The builder writes the prefix, and the checks prove no bare, unprefixed call exists and that the recalculated values are correct with zero error values.

The detail rows on Batches and Gold Summary are values written at build time, from the summary JSON and gold queries. Only the dropped column, the total rows, and the category shares are formulas there. Adding a batch means rebuilding the workbook. The formula ranges are sized to the batch and category counts at build time.

## 8. Outputs

Every output is rebuilt from the data. None is hand-edited.

### Report PDF

`outputs/streaming_load_report_SAMPLE.pdf` is the main deliverable. Two pages, A4. Page one states the business question, the headline — 584 landed, 580 clean, PKR 3,964,820, with the defect counts — then the per-batch table and the fixed-row table. The fixed-row table names all 7 affected sales: the 2 duplicates, the 2 unknown products, the corrected total, and the 2 late rows, each with what the pipeline did. A paragraph covers the price change. Page two gives gold revenue by category with shares to one decimal place, the top 5 products by revenue in one sentence, the gold-equals-silver proof, and five numbered steps for running the same pipeline in real Databricks: Auto Loader, Delta MERGE, Delta Live Tables, watermarks, and Unity Catalog. It closes with the reproduce command chain and the SAMPLE warning. Every number comes from the summary JSON or a fresh gold query.

### Workbook

`outputs/streaming_load_workbook_SAMPLE.xlsx` has 3 sheets.

- **Dashboard** — 13 KPI rows, each a live formula, with a plain note on how it is computed. Recalculated values: landed 584, kept 580, gold revenue PKR 3,964,820, cross-check PKR 3,964,820, duplicates 2, late 2, corrected 1, quarantined 2, best batch revenue PKR 790,560, best batch batch_05, worst batch revenue PKR 553,370, average batch revenue PKR 660,803.33, clean gold rows 580. Two honest-limit notes sit under the table.
- **Batches** — one row per batch: arrival date, landed, kept, dropped as a formula, duplicates, late, corrected, quarantined, and revenue. A total row sums each column: 584, 580, 4 dropped, 2, 2, 1, 2, and PKR 3,964,820.
- **Gold Summary** — revenue by category with sale lines and share formulas, a total row of 580 lines and PKR 3,964,820, the top 5 products by revenue, and an SCD Type 2 note for Cooking Oil 5L.

### Charts

`outputs/batch_rows.png` shows rows landed against rows kept per batch, with the shortfall labelled in red where a batch lost rows: batch_02, batch_04, batch_05, and batch_06 each show minus 1. `outputs/batch_revenue.png` shows clean gold revenue per batch, each bar labelled in PKR. Both titles carry the SAMPLE label and the 2–7 Nov 2026 dates. Those titles are written into the chart script, not read from the data.

### Machine-readable outputs

`outputs/stream_summary.json` is the single source every other file reads. It holds the scenario name, the watermark, the 6 batch log rows, bronze, silver, and gold row counts, both revenue figures, the orphan and mismatch counts, revenue per batch, the 4 rejected rows with reasons, the late sale ids with their dates, the corrected total, the SCD2 detail, and the dimension row counts.

`outputs/run_log_SAMPLE.csv` is the same per-batch log as a flat CSV: 6 data rows under a 9-column header.

### Database and recalc copy

`data/processed/beas.db` is the built medallion. It is a local artefact, excluded from the repo. `outputs/.recalc/streaming_load_workbook_SAMPLE.xlsx` is the LibreOffice-recalculated workbook copy. It is also a local verification artefact, excluded from the repo. The delivered workbook is the one in `outputs/` root.

## 9. Data-quality checks

`src/checks.py` is the verification suite. It runs from local files only and never compares against the live repo, so it behaves the same on a fresh clone. It needs the built database, the workbook, the recalc copy, the PDF, and the charts in place. Run the full pipeline first, then the checks.

The suite passes **220 of 220 checks** on the delivered files. I ran it as delivered, and again on a clean copy rebuilt from scratch. Both runs pass 220 of 220. The README states the same count, and the last check in the suite verifies that the README count is exact. If checks are added or removed, that check fails until the README is updated.

The groups, and what each proves:

- **Files exist.** Every data file, output, document, SQL file, and source script is present, including the database and the recalc copy.
- **Landing files against the manifest.** Six batches, each with its manifest row count. Off-date rows in each file are only the planted late rows and duplicates. Total landed is 584.
- **Independent recompute.** The suite re-implements the merge rules from scratch in Python — first-seen wins, unknown products quarantined, more than 3 days late rejected, totals recomputed — and walks the landing files itself. It must find 580 clean rows, the 2 named duplicates, 2 unknown products, the 2 named late rows, the 1 named wrong total at PKR 12,400 to PKR 7,400, 0 rows beyond the watermark, and revenue of exactly PKR 3,964,820. The duplicate copies must be byte-identical to their originals. This is the strongest group in the suite. The database is compared against an independent implementation, not against itself.
- **Bronze.** 584 rows, 6 files in the checkpoint, per-batch counts matching the files, every row carrying its file name, arrival dates matching the run log.
- **Silver and rejected.** 580 rows, no duplicate sale id, every total equal to quantity times price, exactly 1 corrected total with the right values, exactly 2 late rows with the right ids at 3 days, rejected reasons exactly 2 duplicates and 2 unknown products, the unknown codes exactly PRD-98 and PRD-99, and 584 equals 580 kept plus 4 rejected.
- **Run log.** Each batch row matches the summary JSON, landed equals the file row count, and landed equals new plus duplicates plus quarantined, for all 6 batches.
- **SCD Type 2.** 15 dimension rows, PRD-04 with exactly 2 versions at the right prices and dates, exactly one current version per product across all 14, no overlapping valid ranges, every fact price equal to the version in effect that day, and the old-price and new-price revenues at PKR 210,900 and PKR 198,250.
- **Gold reconciliation.** 580 rows, PKR 3,964,820, equal to the independent recompute and to silver, no orphans, dimension counts 40 and 6, top product Sugar 50kg at PKR 763,200, best batch batch_05 and worst batch batch_03 at their exact revenues.
- **Summary JSON.** Layer counts 584, 580, 580. Revenue agreeing in both layers. Batch revenues summing to the total. Four rejected rows listed. The SCD2 product named.
- **Workbook formulas.** The 3 sheet names, all 13 Dashboard KPIs as formulas, the `_xlfn.` prefix present on `MAXIFS`, `MINIFS`, and `AGGREGATE`, and no bare unprefixed call.
- **Workbook recalc values.** The LibreOffice copy exists. All 13 Dashboard values calculate to the expected numbers, including best batch batch_05 by name and the average to within a paisa. The Batches and Gold Summary total rows are exact. Category shares sum to 100%. Zero error values in any sheet, and no `#NAME?`.
- **Charts and PDF.** Both charts are real PNG files over 10 KB. The PDF starts with the PDF signature, has exactly 2 pages, and its extracted text contains the headline numbers, the named defect sales, and the Databricks terms. The page and text checks need `pdfinfo` and `pdftotext` on the machine. Without them those checks do not run, the total drops, and the exact-count check at the end fails. That dependency is real and section 12 notes it.
- **README, mapping, and package note.** The README contains the headline numbers and named sales, says SAMPLE, and states the simulation limit. The mapping document covers Auto Loader, Delta Lake, Delta Live Tables, Unity Catalog, watermarks, MERGE, `apply_changes`, and exactly-once. The package note carries its tiers.
- **Variant-input regression.** The suite copies the project to a temporary folder and feeds it harder input: an unknown customer, a future-dated row, a row beyond the watermark, a same-batch duplicate pair, and an empty seventh batch file. Ingest and merge must survive. Every landed row must be accounted for. The unknown customer, future row, and too-late row must be quarantined under their exact reason names. Gold must still equal silver. The empty batch must appear in the run log with 0 landed. This group proves the rules generalise past the sample defects.
- **Repo hygiene.** The LICENSE is 270 bytes. Requirements pin the right versions, including matplotlib 3.8.4 and never 3.6.3. The `.gitignore` excludes the database and caches and never re-includes them. The schema states the grain and the watermark. The transforms file holds all three steps.

What the checks do not prove: anything about Databricks. No check touches a Databricks workspace, Delta Lake, or a live stream. They prove the simulation is internally correct and that the four forms of the numbers — JSON, database, workbook formulas, and PDF — agree.

## 10. How to run / reproduce

From a fresh clone, five steps. Python 3.12 and LibreOffice are needed. LibreOffice is only for the workbook recalc step.

1. Install the pinned libraries:

   ```bash
   pip install -r requirements.txt
   ```

   This installs `openpyxl==3.1.2`, `reportlab==5.0.1`, `matplotlib==3.8.4`, and `numpy==1.26.4`. The matplotlib pin matters. Version 3.6.3 has no Python 3.12 wheel, so a fresh clone could not install at all. The requirements file explains this.

2. Generate the SAMPLE data:

   ```bash
   python3 src/generate_data.py
   ```

   This writes the 6 landing files, the catalogue, the retailer pool, and the manifests. Seed 37 makes the output identical every run. Warning: this step overwrites those files. Never run it over a client's real files.

3. Ingest and merge:

   ```bash
   python3 src/stream_ingest.py && python3 src/merge.py
   ```

   Bronze loads 584 rows. Silver keeps 580. Gold holds 580 rows at PKR 3,964,820. The summary JSON and run-log CSV are written to `outputs/`. Re-running this step is safe. The ingest loads 0 new files and the merge skips all 6 batches.

4. Build the presentation outputs:

   ```bash
   python3 src/build_charts.py && python3 src/build_workbook.py && python3 src/recalc.py && python3 src/build_report.py
   ```

   Two charts, the workbook, its LibreOffice recalc copy, and the 2-page PDF.

5. Verify:

   ```bash
   python3 src/checks.py
   ```

   Expect `220/220 checks passed` and exit code 0. This needs `pdfinfo` and `pdftotext` installed for the full count, as section 9 explains.

To reuse the pack for a real client: put their landing files in `data/landing/` using the `batch_<number>_<date>_<name>.csv` naming contract, load their catalogue and customers into `data/raw/` in the same column shapes, then run steps 3 to 5. Do not run step 2. If their watermark is not 3 days, edit the `BETWEEN 0 AND 3` tests in `sql/transforms.sql` and the `watermark_days` value in `src/merge.py`. Price changes go in the catalogue file, one change per product. The workbook, charts, and report rebuild from the new rows, but their titles still say Beas Traders and 2–7 Nov 2026 until those strings are changed in the builder scripts. The checks pin the sample numbers, so they must be re-pointed at the client's expected values before they mean anything on real data.

## 11. Results

All results are SAMPLE results, for the fictional Beas Traders, 2–7 Nov 2026. I recomputed each figure from the landing files and the built database before writing it here.

### The week in one table

| Measure | Value |
|---|---|
| Rows landed | 584 |
| Clean rows in gold | 580 |
| Rows refused | 4 (2 duplicates, 2 unknown products) |
| Late rows applied | 2 |
| Totals corrected | 1 |
| Gold revenue | PKR 3,964,820 |
| Units sold | 1,564 |
| Distinct orders | 434 |
| Retailers who bought | 40 of 40 |
| Average clean line | PKR 6,835.90 |
| Average batch revenue | PKR 660,803.33 |
| Best batch | batch_05, PKR 790,560 |
| Worst batch | batch_03, PKR 553,370 |
| Orphan fact rows | 0 |
| Fact price mismatches | 0 |

The kept rate is 580 of 584, or 99.32%. The 4 refused rows are fully explained. Landed equals kept plus duplicates plus quarantined in every batch, so no row is unaccounted for.

### What was fixed, row by row

| Sale | Problem | What the pipeline did |
|---|---|---|
| BT-0106 | Duplicate | First seen in batch_02 at PKR 2,300. The repeat in batch_04 was dropped. |
| BT-0203 | Duplicate | First seen in batch_03 at PKR 3,450. The repeat in batch_06 was dropped. |
| BT-0380 | Late row | Sold 2026-11-02, arrived 2026-11-05, PKR 3,100. Applied, flagged late. |
| BT-0381 | Late row | Sold 2026-11-02, arrived 2026-11-05, PKR 5,800. Applied, flagged late. |
| BT-0218 | Wrong total | Stated PKR 12,400. Recomputed to PKR 7,400. The PKR 5,000 overstatement never reached gold. |
| BT-0136 | Unknown product | PRD-99, stated PKR 999. Quarantined in batch_02. |
| BT-0442 | Unknown product | PRD-98, stated PKR 2,998. Quarantined in batch_05. |

Without the merge rules, gold would have double-counted PKR 5,750 of duplicates, carried a PKR 5,000 overstatement, and either loaded or silently lost PKR 3,997 of unknown-product rows. With the rules, each case has a named outcome in the run log or the rejected table.

### Category mix in gold

| Category | Sale lines | Units | Revenue (PKR) | Share |
|---|---|---|---|---|
| Grains | 131 | 299 | 1,527,500 | 38.53% |
| Oils & Ghee | 98 | 262 | 790,450 | 19.94% |
| Snacks | 79 | 235 | 541,650 | 13.66% |
| Beverages | 80 | 265 | 406,650 | 10.26% |
| Pulses & Spices | 124 | 340 | 376,720 | 9.50% |
| Household | 68 | 163 | 321,850 | 8.12% |
| **Total** | **580** | **1,564** | **3,964,820** | **100%** |

The rounded shares add to 100.01%. That is rounding, not missing money. The rupee column sums exactly.

Grains earn the most on 131 lines. Pulses & Spices sell nearly as many lines, 124, and the most units, 340, for under a tenth of revenue. What sells most has two different answers, by units and by money. The warehouse keeps both, because the fact stores quantity and amount side by side.

### Top products

| Product | Sale lines | Units | Revenue (PKR) |
|---|---|---|---|
| Sugar 50kg | 56 | 106 | 763,200 |
| Basmati Rice 25kg | 28 | 67 | 455,600 |
| Cooking Oil 5L | 46 | 139 | 409,150 |
| Ghee 5kg | 52 | 123 | 381,300 |
| Dates 5kg | 38 | 82 | 319,800 |

Sugar 50kg alone is 19.25% of the week's revenue. The top two products, both Grains, are PKR 1,218,800 together. Further down, Tea 1kg and Biscuits Carton 12pc tie at exactly PKR 221,850 each. The top-5 query orders by revenue only, so the order of tied products below the cut is not guaranteed.

### The price change

Cooking Oil 5L sold 24 lines and 74 units at the old price, PKR 2,850, from 2026-11-02 to 2026-11-04, earning PKR 210,900. It sold 22 lines and 65 units at the new price, PKR 3,050, from 2026-11-05 to 2026-11-07, earning PKR 198,250. Total for the product: 46 lines, PKR 409,150. Every fact row joins the version in effect on its sale date. A full reload that overwrote the product price would have restated the old sales. This design cannot do that.

### Agreement across forms

The headline numbers exist in four forms: the summary JSON, the SQL database, the workbook formulas, and the report PDF. The checks recompute them a fifth way, from the landing files, with the merge rules re-implemented in Python. All five agree: 584 landed, 580 kept, PKR 3,964,820. The workbook values were recalculated in LibreOffice, including the `MAXIFS`, `MINIFS`, and `AGGREGATE` lookups, with zero error values.

## 12. Limitations & honest notes

I state these plainly. Some are design limits of a simulation. Some are real gaps a client run would hit.

**It is a simulation, not Databricks.** SQLite, not Delta Lake. Six files in a loop, not a live stream. No Auto Loader, no DLT pipeline, no Unity Catalog, and no Databricks workspace has run this code. `docs/databricks_mapping.md` maps each pattern to its real feature and names what does not map: no real streaming source or trigger, no exactly-once guarantee, no schema evolution, no scale story, and no cost story. The 584 rows prove the logic. They say nothing about throughput. A changed column list in a landing file breaks the ingest loudly. That is the correct failure for a simulation, and it is still a failure a real landing zone would need handled.

**Gold is rebuilt, not merged.** Silver is incremental, batch by batch. Gold is deleted and rebuilt from silver on every merge run. That keeps gold correct and re-runs safe. It also means gold cost grows with total history, not with the new batch. A real streaming build would merge into gold incrementally.

**First-seen wins means no corrections.** A re-sent sale with fixed values is dropped as a duplicate. The original row stands. There is no update branch. The same applies to healing. If a quarantined product is later added to the catalogue, the row does not heal on re-run, because its batch is already in the run log and is skipped. Recovery means removing the batch from the log, or rebuilding the database, by hand.

**The watermark is hardcoded.** The 3-day rule is written as `BETWEEN 0 AND 3` in several places in `sql/transforms.sql`, and `src/merge.py` hardcodes `watermark_days: 3` in the summary. My README tells a client to set the watermark in `sql/schema.sql`. That instruction is wrong. The schema file only comments on the rule. I am recording it here rather than hiding it. The README and code are unchanged by this document.

**One price change per product.** The catalogue format has one change date and one new price per product. The dimension builder makes at most two versions. A product whose price changes twice in the period cannot be represented. Also, the first version's `valid_from` is the earliest sale date in silver, not a real effective date. And the summary's old and new price labels come from the minimum and maximum version prices. If a price ever fell instead of rising, those labels would swap.

**Prices are trusted, totals are not.** The merge recomputes each line total from the landed quantity and landed unit price. It never checks the landed unit price against the catalogue version. Gold stores the landed price. A wrong landed price would flow into gold and only show up in the price-mismatch count. In the sample, landed prices always match the catalogue.

**The checkpoint is by file name.** A changed file re-sent under the same name is skipped as already loaded. The same content under a new name loads into bronze again, and silver deduplication absorbs it. Two files with the same batch id would merge as one batch with one run-log row. Batch order is lexical, so batch ids need zero padding to sort correctly past batch_09.

**Rejected rows are counted, not stored in full.** `silver_rejected` keeps the sale id, batch, reason, detail, and product id. The full row stays in bronze. Repeated copies of the same refused row in one batch collapse into one rejected entry, while the run log counts rows. So on harder input, kept plus rejected-table rows need not equal landed, even though the run-log equation always holds.

**Ingest validation is strict in one direction.** One blank or non-numeric value refuses the whole file. Quantity must be a whole number. Extra columns are ignored. Negative quantities pass the ingest and are quarantined by the merge. There is no partial-file loading.

**Labels are hardcoded.** The charts, workbook, and report say Beas Traders and 2–7 Nov 2026 in their titles. The summary JSON hardcodes the scenario name. Numbers follow the data. Labels do not. A client run needs those strings changed. The customer file also records Sheikhupura, Kasur, and Gujranwala as areas with city Lahore for all 40 retailers. That is sample-data shorthand, not geography.

**The checks pin the sample.** Counts, sale ids, and rupee values are exact. On client data the suite fails until its expectations are re-pointed. The full 220 count also needs `pdfinfo` and `pdftotext` installed. Without them, fewer checks run and the final exact-count check fails. The variant regression group is the part that generalises as written.

**The workbook is a snapshot with live totals.** Dashboard KPIs are formulas, but the Batches and Gold Summary detail rows are values from build time. Formula ranges are sized at build time. A new batch needs a rebuild. Best and worst batch use revenue greater than zero, so a zero-revenue batch is invisible to those two KPIs. The clean-gold-rows KPI sums the Batches sheet. It does not count the fact table directly.

**Charts assume every batch kept a row.** Revenue per batch comes from grouping the fact table. A batch that kept zero rows has no revenue entry, and the revenue chart's bars would no longer line up with its batch labels. The empty-batch case is proven for ingest and merge by the checks. It is not proven for the charts.

**What the model does not hold.** No cost, profit, discount, tax, returns, payments, or stock. Revenue only. The date dimension has no calendar spine, year, week, or weekend flag. Customer signup dates stop at the reference table. Product name and category have no history. A category move would restate past reporting.

**No access control.** Anyone with the database file can read every layer. Unity Catalog would govern that in the real build. Here, file permissions are the only gate.

None of these limits change the sample result. They mark the line between a proven simulation and a production streaming pipeline. That line is stated in the README, the report, and the mapping document, not buried.

## 13. File structure

```
p37-databricks-streaming-incremental-load-pack/
├── README.md                  Project overview, headline numbers, reproduce steps
├── DOCUMENTATION.md           This document
├── PACKAGE-NOTE.md            Service tiers, inclusions, honest note
├── LICENSE                    All rights reserved, Muhammad Hashir
├── requirements.txt           Pinned libraries for Python 3.12
├── .gitignore                 Excludes the database, caches, and recalc copy
├── data/
│   ├── README.md              Data dictionary and planted-defect story
│   ├── landing/
│   │   ├── batch_01_2026-11-02_sales_SAMPLE.csv   95 rows landed
│   │   ├── batch_02_2026-11-03_sales_SAMPLE.csv   102 rows, 1 unknown product
│   │   ├── batch_03_2026-11-04_sales_SAMPLE.csv   88 rows, 1 wrong total
│   │   ├── batch_04_2026-11-05_sales_SAMPLE.csv   97 rows, 1 duplicate, 2 late
│   │   ├── batch_05_2026-11-06_sales_SAMPLE.csv   104 rows, 1 unknown product
│   │   ├── batch_06_2026-11-07_sales_SAMPLE.csv   98 rows, 1 duplicate
│   │   └── defects_manifest.json                  Planted-defect contract
│   ├── raw/
│   │   ├── products_SAMPLE.csv    14 products and the price change
│   │   ├── customers_SAMPLE.csv   40 retailers
│   │   └── data_manifest.json     Counts and defect contract for the checks
│   └── processed/
│       └── beas.db            Built medallion database, not committed
├── docs/
│   └── databricks_mapping.md  Each pattern mapped to its Databricks feature
├── sql/
│   ├── schema.sql             Bronze, silver, gold tables, grain, watermark
│   └── transforms.sql         merge_batch, build_gold, reconcile steps
├── src/
│   ├── generate_data.py       Generates the SAMPLE files, seed 37
│   ├── stream_ingest.py       Auto Loader-style ingest with checkpoint
│   ├── merge.py               Incremental merge, gold build, summary outputs
│   ├── build_charts.py        The two batch charts
│   ├── build_workbook.py      Workbook with live Dashboard formulas
│   ├── recalc.py              LibreOffice recalculation of the workbook
│   ├── build_report.py        The 2-page report PDF
│   └── checks.py              Verification suite, 220 checks
└── outputs/
    ├── streaming_load_report_SAMPLE.pdf     2-page report deliverable
    ├── streaming_load_workbook_SAMPLE.xlsx  Dashboard, Batches, Gold Summary
    ├── batch_rows.png         Rows landed against rows kept per batch
    ├── batch_revenue.png      Clean gold revenue per batch
    ├── stream_summary.json    Headline numbers every output reads
    ├── run_log_SAMPLE.csv     Per-batch run log as CSV
    └── .recalc/
        └── streaming_load_workbook_SAMPLE.xlsx  Recalculated copy, not committed
```

That is the whole pack. Landing files in, a warehouse that stays correct batch by batch, a log that accounts for every row, and checks that re-prove it from the raw files. The data is SAMPLE. The method is the deliverable.
