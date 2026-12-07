# P37 — Package Note (Fiverr-ready)

**Gig title:** I will build your streaming data pipeline — your warehouse updates itself as new files land

**What the client gets:** a Databricks-style streaming and
incremental load pack that turns their landing folder into a
warehouse that updates itself: an Auto Loader-style ingest that
discovers new files and appends only the new rows to bronze (with
a checkpoint, so re-runs load nothing twice), an incremental
merge bronze → silver → gold that runs one micro-batch at a time
(duplicates dropped first-seen-wins, late rows applied inside a
3-day watermark and flagged, wrong totals recomputed, unknown
products quarantined with the reason recorded — never silently
deleted), a per-batch run log that accounts for every row, a gold
star schema (fact + product SCD Type 2 + customer + date) with
reconcile queries that prove gold agrees with silver exactly, a
live-formula Excel workbook (Dashboard + Batches + Gold Summary),
a 2-page report PDF (what landed per batch, what was fixed row by
row, gold totals, how to run it in real Databricks), two charts
(batch row counts and revenue per batch), the kept SQL for the
merge (schema + transforms), a Databricks mapping document (each
simulated pattern → its real Auto Loader / Delta MERGE / DLT /
watermark / Unity Catalog feature), and data-quality checks as
code that re-prove the whole pipeline from the raw files.
Delivered as a GitHub repo they can re-run on their own files.

**Honest note (in the repo, stated plainly):** this is a sample
delivery on synthetic data — a fictional wholesale distributor in
Lahore, 584 sale lines over 6 days (2–7 Nov 2026), revenue
PKR 3,964,820. The skill and the method are real, the business is
not. The pipeline is a SQLite/Python simulation of Databricks
streaming, not Delta Lake on a live cluster — the mapping doc
says exactly which piece becomes which Databricks feature. The 2
duplicates, 2 late rows, 1 wrong total and 2 unknown products in
the sample were set on purpose so the merge rules could be proven:
both duplicates dropped (BT-0106, BT-0203), both late rows
applied inside the watermark (BT-0380, BT-0381), the wrong total
corrected (BT-0218: PKR 12,400 → 7,400), both unknown products
quarantined (PRD-99, PRD-98) — and the checks prove gold holds
exactly the 580 clean rows at PKR 3,964,820, with the Cooking Oil
5L price change (PKR 2,850 → 3,050 from 2026-11-05) kept as a
Type 2 history: old-price sales PKR 210,900, new-price sales
PKR 198,250.

## Tiers (Hashir's band)

| Tier | Price | Delivery | Includes |
|---|---|---|---|
| Basic | $20 | 2 days | The landing-zone design and the ingest: Auto Loader-style discovery of new files into bronze with a checkpoint, the bronze schema, and the per-batch run log — so the client can see what landed, when |
| Standard | $65 | 4 days | Everything in Basic + the full incremental merge (bronze → silver → gold, duplicates / late rows / wrong totals / unknown products handled with the rules above), the gold star schema with SCD Type 2 on price, the live-formula workbook (Dashboard + Batches + Gold Summary), the two charts, the 2-page report PDF, the kept SQL, and the data-quality checks as code |
| Premium | $140 | 6 days | Everything in Standard + the Databricks mapping document written for their team (each pattern → its real Auto Loader / Delta MERGE / DLT / watermark / Unity Catalog feature, plus the honest limits: no live stream, no scale or cost story), a worked run on their own landing files with the report and workbook rebuilt from their data, 1 revision round |

**What's NOT included:** the client's data itself (this service
builds the pipeline from the landing files they share — a sample
of each file is enough to start); a live Databricks workspace or
cluster (this service delivers the pipeline and the mapping — the
client runs it on their own Databricks account, or the workspace
setup is a separate engagement); a dashboard (this service proves
the warehouse is right, batch by batch — the dashboard build is a
separate pack); the one-off batch lakehouse (that is the companion
service, P25 — this pack is the streaming half of the same story).

**Delivery time note:** counts from the day the client shares
their landing files and their catalogue (or the workshop call that
agrees the watermark and the merge rules), not from order
placement.

**Proof this service works:** this repo's SAMPLE — 584 rows
landed in 6 micro-batches, 580 clean rows in gold, revenue
PKR 3,964,820 with gold and silver agreeing exactly; top category
Grains PKR 1,527,500 (38.53%), best batch batch_05 PKR 790,560,
worst batch batch_03 PKR 553,370; every defect handled and named
row by row; a verified 2-page report PDF, a workbook whose
formulas were recalculated in LibreOffice with zero error values
(including the MAXIFS/MINIFS/AGGREGATE lookups), and a full
verification suite passing.
