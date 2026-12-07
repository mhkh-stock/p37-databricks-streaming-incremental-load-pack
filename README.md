# P37 — Databricks-Style Streaming & Incremental Load Pack: your warehouse updates itself as new files land

**Client (SAMPLE):** Beas Traders, Lahore — wholesale distributor
selling staples to 40 retailers · **Period:** 2–7 Nov 2026 (6
micro-batches) · **Status: SAMPLE delivery on synthetic data**
**Tools:** SQL (SQLite medallion: bronze → silver → gold star
schema) · Python (Auto Loader-style ingest + incremental merge) ·
Excel (live formulas, MAXIFS/MINIFS/AGGREGATE)
**Deliverable:** `outputs/streaming_load_report_SAMPLE.pdf`
(2 pages) + `outputs/streaming_load_workbook_SAMPLE.xlsx` +
`outputs/batch_rows.png` + `outputs/batch_revenue.png` — a
warehouse that updates itself, batch by batch, with a log of
everything it did to every row

> ⚠️ **What this is and is not.** Beas Traders, the retailers,
> the products and the 584 sale lines are synthetic SAMPLE data,
> generated in this repo with a fixed seed — not a real
> distributor's books. What is real is the method: the same
> Auto Loader → bronze → silver MERGE → gold pattern, the same
> watermark rule, the same SCD Type 2 history, and the same
> per-batch run log that a real Databricks pipeline keeps — and
> every number in the pack is recomputed from the loaded data,
> never typed. The 2 duplicates, 2 late rows, 1 wrong total and
> 2 unknown products in the sample were set on purpose so the
> merge rules could be proven against them — the checks prove
> each one was handled exactly as the run log says.

## Why this is not P25 again

P25 built a batch lakehouse: bronze → silver → gold in one load.
P37 is the **streaming** half of the same story — "your warehouse
updates itself as new files land". The difference is the unit of
work: P25 loads everything at once; P37 processes one micro-batch
at a time, keeps a checkpoint of what it has already seen, and
merges incrementally, so a file that lands on Thursday is in gold
by Thursday lunch without anyone re-running a full load. A shop
that only ever reloads everything rebuilds its warehouse every
morning; a shop that runs P37 never does.

## Business question it answers

> "When a new sales file lands in the morning, is the warehouse
> already right by lunch — without anyone re-running a full load?"

A wholesaler whose sales files arrive through the week does not
want a nightly rebuild — it wants each file merged the moment it
lands, with duplicates dropped, late rows applied, wrong totals
corrected, and unknown products quarantined, all visible in a run
log. This delivery answers it with six simulated landing files
merged one batch at a time: 584 rows landed, 580 clean rows in
gold, revenue PKR 3,964,820, and a log that accounts for every
single row.

## The method (plainly stated)

**Landing zone first:** the six files sit in `data/landing/`, one
per day. Nothing is edited in place — the ingest only ever reads
them.

**Bronze is append-only:** `src/stream_ingest.py` scans the landing
zone and appends only *new* files to `bronze_sales`, recording each
one in `ingest_state` (the checkpoint). Re-running it loads nothing
twice. This is the Auto Loader pattern: discover → append →
remember.

**Silver is the merge:** `src/merge.py` runs the `merge_batch`
step from `sql/transforms.sql` once per batch, in arrival order:
duplicates rejected (first-seen wins), unknown products
quarantined, rows more than 3 days late rejected, clean rows
inserted with totals recomputed as `qty × unit_price_pkr`.
Every batch writes one row to `silver_run_log`.

**Watermark, 3 days:** a row whose sale date is more than 3 days
before the batch it arrived in is late beyond the watermark and is
rejected. Rows up to 3 days late are applied and flagged
`is_late = 1` — the two planted late rows arrived exactly 3 days
late, so they were applied.

**SCD Type 2 on price:** Cooking Oil 5L changed price mid-week
(PKR 2,850 → PKR 3,050 from 2026-11-05). `dim_product` holds two
versions; the fact joins to the version in effect on the sale
date, so old sales keep their old price.

**Gold is a star schema:** `fact_sales` (one row per clean sale
line) + `dim_product` (SCD2) + `dim_customer` + `dim_date`, rebuilt
from silver in one step so a re-run never double-counts.

**Limits, stated upfront:** this is a SQLite/Python *simulation*
of Databricks streaming — SQLite, not Delta Lake; six files in a
loop, not a live stream; 584 rows prove the logic, not the
throughput. `docs/databricks_mapping.md` maps every simulated
pattern to its real Databricks feature (Auto Loader, Delta MERGE,
DLT, watermarks, Unity Catalog) and names what does not map.

## What is inside

| File | What it does |
|---|---|
| `outputs/streaming_load_report_SAMPLE.pdf` | The deliverable: 2-page report — what landed per batch, what was fixed, gold totals, how to run it in real Databricks |
| `outputs/streaming_load_workbook_SAMPLE.xlsx` | The deliverable: Dashboard (live KPIs, MAXIFS/MINIFS/AGGREGATE) + Batches + Gold Summary |
| `outputs/batch_rows.png` | Rows landed vs rows kept, per micro-batch |
| `outputs/batch_revenue.png` | Clean gold revenue per micro-batch |
| `outputs/stream_summary.json` | Machine-readable headline numbers — every other file reads it |
| `outputs/run_log_SAMPLE.csv` | The per-batch run log, as a CSV |
| `data/landing/batch_0*_2026-11-0*_sales_SAMPLE.csv` (6 files, 584 rows) | The simulated landing zone |
| `data/landing/defects_manifest.json` | The planted-defect contract the checks verify |
| `data/raw/products_SAMPLE.csv` (14 rows) | The catalogue + the price change |
| `data/raw/customers_SAMPLE.csv` (40 rows) | The retailer pool |
| `data/processed/beas.db` | The built medallion (NOT committed; rebuilds from the scripts) |
| `data/README.md` | Data dictionary + the planted-defect story |
| `sql/schema.sql` | Bronze, silver, gold — tables, grain statement, watermark rule |
| `sql/transforms.sql` | The merge, as kept SQL: merge_batch, build_gold, reconcile |
| `docs/databricks_mapping.md` | Each simulated pattern → its real Databricks feature |
| `src/generate_data.py` | Generates the 6 SAMPLE landing files (seed 37, deterministic) |
| `src/stream_ingest.py` | Auto Loader-style ingest: new files only, checkpointed |
| `src/merge.py` | Incremental merge bronze → silver → gold + summary |
| `src/build_charts.py` | The 2 charts |
| `src/build_workbook.py` | Builds the workbook: 3 sheets, live formulas incl. _xlfn. MAXIFS/MINIFS/AGGREGATE |
| `src/recalc.py` | Recalculates the workbook in LibreOffice (headless) |
| `src/build_report.py` | Builds the 2-page report PDF |
| `src/checks.py` | Verification suite — 213 checks, all passing (incl. LibreOffice recalc) |
| `requirements.txt` | Pinned: `openpyxl==3.1.2`, `reportlab==5.0.1`, `matplotlib==3.8.4`, `numpy==1.26.4` (Python 3.12) |

## How it fits together

```
data/landing/batch_01..06 (584 rows) ──▶ src/stream_ingest.py
        (Auto Loader style: new files only, ingest_state checkpoint)
                                  │
                                  ▼
              bronze_sales (584, append-only)
                                  │
                                  ▼
              src/merge.py ──▶ sql/transforms.sql merge_batch, per batch
        duplicates dropped · late applied · totals recomputed
        unknown products quarantined · run log per batch
                                  │
                                  ▼
              silver_sales (580) + silver_rejected (4)
                                  │
                                  ▼
              sql/transforms.sql build_gold ──▶ fact_sales (580)
        + dim_product (15: 14 + 1 SCD2 version) + dim_customer (40)
        + dim_date (6)            │
                                  ▼
        src/build_charts.py + src/build_workbook.py + src/build_report.py
                                  ▲ src/checks.py verifies all of it (incl. LibreOffice recalc)
```

## Headline numbers (SAMPLE — Beas Traders, 2–7 Nov 2026)

- **584 rows landed in 6 micro-batches · 580 clean rows in gold · revenue PKR 3,964,820**
- **Top category Grains PKR 1,527,500 (38.53%)** — led by Sugar 50kg (PKR 763,200)
- **Best batch batch_05 PKR 790,560 · worst batch batch_03 PKR 553,370 · average batch PKR 660,803**
- **2 duplicates dropped · 2 late rows applied · 1 total corrected · 2 rows quarantined** — every one named in the report, row by row
- **1 price change, SCD Type 2:** old-price sales earned PKR 210,900, new-price sales PKR 198,250 — old sales keep their old price

## What landed, per micro-batch

| Batch | Arrived | Landed | Kept | Dup. | Late | Fixed | Quar. | Revenue (PKR) |
|---|---|---|---|---|---|---|---|---|
| batch_01 | 2026-11-02 | 95 | 95 | 0 | 0 | 0 | 0 | 577,120 |
| batch_02 | 2026-11-03 | 102 | 101 | 0 | 0 | 0 | 1 | 676,300 |
| batch_03 | 2026-11-04 | 88 | 88 | 0 | 0 | 1 | 0 | 553,370 |
| batch_04 | 2026-11-05 | 97 | 96 | 1 | 2 | 0 | 0 | 677,470 |
| batch_05 | 2026-11-06 | 104 | 103 | 0 | 0 | 0 | 1 | 790,560 |
| batch_06 | 2026-11-07 | 98 | 97 | 1 | 0 | 0 | 0 | 690,000 |
| **Total** | | **584** | **580** | **2** | **2** | **1** | **2** | **3,964,820** |

Landed minus kept is exactly the duplicates plus the quarantined
rows — nothing else is ever lost, and the run log records the
count for every batch.

## What was fixed — row by row

| Sale | Problem | What the pipeline did |
|---|---|---|
| BT-0106 | Duplicate | First seen in batch_02; the repeat in batch_04 was dropped |
| BT-0203 | Duplicate | First seen in batch_03; the repeat in batch_06 was dropped |
| BT-0380 | Late row (applied) | Sold 2026-11-02, arrived 2026-11-05 — 3 days late, inside the 3-day watermark |
| BT-0381 | Late row (applied) | Sold 2026-11-02, arrived 2026-11-05 — 3 days late, inside the 3-day watermark |
| BT-0218 | Wrong total | Stated PKR 12,400, recomputed PKR 7,400 (qty × price) |
| BT-0136 | Unknown product | PRD-99 has no catalogue row — quarantined in batch_02 |
| BT-0442 | Unknown product | PRD-98 has no catalogue row — quarantined in batch_05 |

## Category mix (gold)

| Category | Sale lines | Revenue (PKR) | Share |
|---|---|---|---|
| Grains | 131 | 1,527,500 | 38.53% |
| Oils & Ghee | 98 | 790,450 | 19.94% |
| Snacks | 79 | 541,650 | 13.66% |
| Beverages | 80 | 406,650 | 10.26% |
| Pulses & Spices | 124 | 376,720 | 9.50% |
| Household | 68 | 321,850 | 8.12% |
| **Total** | **580** | **3,964,820** | **100%** |

Grains earn the most money (38.53%) but Pulses & Spices sell more
lines (124) for far less (9.50%) — the warehouse keeps units and
revenue apart on purpose, because "what sells most" has two
different answers. Top product by revenue is Sugar 50kg
(PKR 763,200), then Basmati Rice 25kg (PKR 455,600) and Cooking
Oil 5L (PKR 409,150).

## The SCD story — one real price change

| Product | Old price | New price | From | Old-price revenue | New-price revenue |
|---|---|---|---|---|---|
| Cooking Oil 5L | PKR 2,850 | PKR 3,050 | 2026-11-05 | PKR 210,900 (24 lines) | PKR 198,250 (22 lines) |

The change landed mid-week, in batch_04 — exactly the case a
batch load handles badly (reload the week and the old price is
gone) and an incremental merge handles by design: the old version
closed on 2026-11-04, the new one opened on 2026-11-05, and the
fact joins to the version in effect on each sale's date.

## Same logic, four ways — and they must agree

The headline numbers exist in four forms: the summary JSON, the
SQL database, the workbook's formulas, and the report PDF.
`src/checks.py` recomputes all of them from the landing files
independently — re-implementing the merge rules from scratch in
Python and comparing the result with the database, row by row —
including an independent recompute of the gold revenue
(PKR 3,964,820), a check that every fact row's price equals the
SCD2 version in effect on its sale date, and a check that the
SCD2 history has no overlapping valid ranges and exactly one
current row per product. The workbook's formulas were also
recalculated in LibreOffice: every KPI matches the recompute
exactly, including the `_xlfn.`-prefixed MAXIFS/MINIFS/AGGREGATE
lookups, with zero error values.

## Reproduce it (2 minutes)

```bash
pip install -r requirements.txt
python3 src/generate_data.py   # 6 SAMPLE landing files -> data/landing/
python3 src/stream_ingest.py   # new files only -> bronze (584 rows)
python3 src/merge.py           # merge per batch -> silver (580) -> gold
python3 src/build_charts.py    # 2 charts -> outputs/
python3 src/build_workbook.py  # outputs/streaming_load_workbook_SAMPLE.xlsx
python3 src/recalc.py          # LibreOffice recalc -> outputs/.recalc/
python3 src/build_report.py    # outputs/streaming_load_report_SAMPLE.pdf (2 pages)
python3 src/checks.py          # verification suite — expect all passing
```

To reuse it for a real client: point `src/stream_ingest.py` at
their landing folder, load their catalogue and customers into
`data/raw/`, set their watermark in `sql/schema.sql` and their
price changes in the catalogue — then re-run steps 2–8. The
merge, the workbook and the PDF rebuild themselves from the new
rows, and `sql/transforms.sql` stays with the client as the kept,
runnable merge. The `.db` file is never committed; it rebuilds
from the scripts. In real Databricks, each step maps to the
feature in `docs/databricks_mapping.md` — Auto Loader for the
ingest, Delta MERGE for the silver step, DLT for the pipeline,
watermarks for the late-data rule, Unity Catalog for the three
layers.
