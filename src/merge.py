"""P37 — incremental merge: bronze -> silver -> gold, one batch at a
time, exactly like a streaming job processing micro-batches.

Per batch, in arrival order, it runs the merge_batch step from
sql/transforms.sql: duplicates rejected (first-seen wins), unknown
products quarantined, rows more than 3 days late rejected, clean
rows inserted into silver with totals recomputed. Then it runs the
build_gold step once (star schema rebuilt from silver) and the
reconcile queries, and writes outputs/stream_summary.json — the
single source every other file (workbook, charts, report, README)
reads its headline numbers from, so no number is ever hand-typed.

Re-running is safe: batches already in silver_run_log are skipped,
gold is rebuilt from scratch, and the summary is rewritten.

In real Databricks this step is a Delta Live Tables pipeline (or a
Structured Streaming query with foreachBatch): bronze -> silver
MERGE INTO on sale_id, silver -> gold with an SCD2 MERGE on
product_id + valid_from. The SQL in sql/transforms.sql is the same
logic, written as SQLite MERGE-equivalents.

Usage:  python3 src/merge.py   (after src/stream_ingest.py)
Output: data/processed/beas.db (silver + gold)
        outputs/stream_summary.json
        outputs/run_log_SAMPLE.csv (per-batch run log, for the workbook)
"""
import csv
import json
import re
import sqlite3
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RAW = ROOT / "data" / "raw"
PROCESSED = ROOT / "data" / "processed"
OUTPUTS = ROOT / "outputs"
DB = PROCESSED / "beas.db"
SCHEMA = ROOT / "sql" / "schema.sql"
TRANSFORMS = ROOT / "sql" / "transforms.sql"
SUMMARY = OUTPUTS / "stream_summary.json"
RUN_LOG_CSV = OUTPUTS / "run_log_SAMPLE.csv"


def load_steps(path):
    """Split a SQL file on `-- == STEP: name ==` markers."""
    steps, name, buf = {}, None, []
    for line in path.read_text().splitlines():
        m = re.match(r"-- == STEP: (\w+) ==\s*$", line)
        if m:
            if name is not None:
                steps[name] = "\n".join(buf)
            name, buf = m.group(1), []
        elif name is not None:
            buf.append(line)
    if name is not None:
        steps[name] = "\n".join(buf)
    return steps


def load_refs(conn):
    """Reference tables from data/raw/ (catalogue + retailer pool)."""
    with open(RAW / "products_SAMPLE.csv", newline="") as f:
        products = list(csv.DictReader(f))
    with open(RAW / "customers_SAMPLE.csv", newline="") as f:
        customers = list(csv.DictReader(f))
    conn.execute("DELETE FROM ref_product")
    conn.executemany(
        "INSERT INTO ref_product VALUES (?, ?, ?, ?, ?, ?, ?)",
        [(p["product_id"], p["product_name"], p["category"],
          float(p["base_price_pkr"]),
          p["price_change_date"] or None,
          float(p["new_price_pkr"]) if p["new_price_pkr"] else None,
          float(p["current_price_pkr"])) for p in products])
    conn.execute("DELETE FROM ref_customer")
    conn.executemany(
        "INSERT INTO ref_customer VALUES (?, ?, ?, ?, ?)",
        [(c["customer_id"], c["customer_name"], c["area"], c["city"],
          c["signup_date"]) for c in customers])
    conn.commit()
    return len(products), len(customers)


def main():
    if not DB.exists():
        print("no database yet — run `python3 src/stream_ingest.py` first.")
        return 1
    OUTPUTS.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB)
    conn.executescript(SCHEMA.read_text())
    steps = load_steps(TRANSFORMS)
    n_products, n_customers = load_refs(conn)

    batches = [r[0] for r in conn.execute(
        "SELECT batch_id FROM ingest_state "
        "UNION SELECT DISTINCT batch_id FROM bronze_sales "
        "ORDER BY batch_id")]
    already = {r[0] for r in conn.execute(
        "SELECT batch_id FROM silver_run_log")}
    for batch_id in batches:
        if batch_id in already:
            print(f"{batch_id}: already merged — skipped")
            continue
        conn.executescript(
            steps["merge_batch"].replace(":batch_id", f"'{batch_id}'"))
        conn.commit()
        row = conn.execute(
            "SELECT rows_landed, rows_new, duplicates_dropped, "
            "late_applied, totals_corrected, quarantined "
            "FROM silver_run_log WHERE batch_id = ?", (batch_id,)
        ).fetchone()
        print(f"{batch_id}: landed {row[0]} | new {row[1]} | duplicates "
              f"dropped {row[2]} | late applied {row[3]} | totals "
              f"corrected {row[4]} | quarantined {row[5]}")

    conn.executescript(steps["build_gold"])
    conn.commit()
    # Reconcile: the same questions sql/transforms.sql keeps as its
    # reconcile step, run here to build the summary.
    rec = dict(conn.execute(
        "SELECT 'gold_rows', COUNT(*) FROM fact_sales "
        "UNION ALL SELECT 'silver_rows', COUNT(*) FROM silver_sales "
        "UNION ALL SELECT 'gold_revenue_pkr', "
        "SUM(line_amount_pkr) FROM fact_sales "
        "UNION ALL SELECT 'silver_revenue_pkr', "
        "SUM(line_amount_pkr) FROM silver_sales "
        "UNION ALL SELECT 'orphan_fact_rows', COUNT(*) FROM fact_sales f "
        "LEFT JOIN dim_product dp ON dp.product_key = f.product_key "
        "LEFT JOIN dim_customer dc ON dc.customer_key = f.customer_key "
        "LEFT JOIN dim_date dd ON dd.date_key = f.date_key "
        "WHERE dp.product_key IS NULL OR dc.customer_key IS NULL "
        "OR dd.date_key IS NULL "
        "UNION ALL SELECT 'fact_price_mismatch', COUNT(*) "
        "FROM fact_sales f JOIN dim_product dp "
        "ON dp.product_key = f.product_key "
        "WHERE f.unit_price_pkr <> dp.unit_price_pkr"))
    batches_log = [dict(zip(
        ("batch_id", "file_name", "arrival_date", "rows_landed", "rows_new",
         "duplicates_dropped", "late_applied", "totals_corrected",
         "quarantined"),
        r)) for r in conn.execute(
            "SELECT * FROM silver_run_log ORDER BY batch_id")]
    rejected = [dict(zip(("sale_id", "batch_id", "reason", "detail",
                          "product_id"), r)) for r in conn.execute(
        "SELECT sale_id, batch_id, reason, detail, product_id "
        "FROM silver_rejected ORDER BY batch_id, sale_id")]
    bronze_total = conn.execute(
        "SELECT COUNT(*) FROM bronze_sales").fetchone()[0]
    silver_total = conn.execute(
        "SELECT COUNT(*) FROM silver_sales").fetchone()[0]
    per_batch_rev = [dict(zip(("batch_id", "rows", "revenue_pkr"), r))
                     for r in conn.execute(
        "SELECT batch_id, COUNT(*), SUM(line_amount_pkr) FROM fact_sales "
        "GROUP BY batch_id ORDER BY batch_id")]
    late_rows = [r[0] for r in conn.execute(
        "SELECT sale_id FROM silver_sales WHERE is_late = 1 ORDER BY sale_id")]
    late_detail = [dict(zip(("sale_id", "sale_date", "arrival_date",
                             "late_days"), r)) for r in conn.execute(
        "SELECT s.sale_id, s.sale_date, i.arrival_date, s.late_days "
        "FROM silver_sales s JOIN (SELECT batch_id, "
        "MAX(arrival_date) AS arrival_date FROM bronze_sales "
        "GROUP BY batch_id) i ON i.batch_id = s.batch_id "
        "WHERE s.is_late = 1 ORDER BY s.sale_id")]
    scd_detail = [dict(zip(("product_id", "product_name", "versions",
                            "old_price_pkr", "new_price_pkr",
                            "valid_from"), r)) for r in conn.execute(
        "SELECT dp.product_id, dp.product_name, COUNT(*), "
        "MIN(dp.unit_price_pkr), MAX(dp.unit_price_pkr), "
        "MAX(dp.valid_from) FROM dim_product dp GROUP BY dp.product_id "
        "HAVING COUNT(*) > 1")]
    corrected = [dict(zip(("sale_id", "stated_pkr", "correct_pkr"), r))
                 for r in conn.execute(
        "SELECT sale_id, stated_amount_pkr, line_amount_pkr "
        "FROM silver_sales WHERE total_corrected = 1")]
    scd2 = [dict(zip(("product_id", "versions"), r)) for r in conn.execute(
        "SELECT product_id, COUNT(*) FROM dim_product GROUP BY product_id "
        "HAVING COUNT(*) > 1")]
    summary = {
        "scenario": "Beas Traders — fictional wholesale distributor, "
                    "Lahore (SAMPLE)",
        "watermark_days": 3,
        "batches": batches_log,
        "bronze_rows": bronze_total,
        "silver_rows": silver_total,
        "gold_rows": rec["gold_rows"],
        "gold_revenue_pkr": rec["gold_revenue_pkr"] or 0,
        "silver_revenue_pkr": rec["silver_revenue_pkr"] or 0,
        "orphan_fact_rows": rec["orphan_fact_rows"],
        "fact_price_mismatch": rec["fact_price_mismatch"],
        "revenue_per_batch": per_batch_rev,
        "rejected": rejected,
        "late_applied_sale_ids": late_rows,
        "late_applied_detail": late_detail,
        "scd2_detail": scd_detail,
        "totals_corrected": corrected,
        "scd2_products": scd2,
        "products": n_products,
        "customers": n_customers,
        "dim_product_rows": conn.execute(
            "SELECT COUNT(*) FROM dim_product").fetchone()[0],
        "dim_customer_rows": conn.execute(
            "SELECT COUNT(*) FROM dim_customer").fetchone()[0],
        "dim_date_rows": conn.execute(
            "SELECT COUNT(*) FROM dim_date").fetchone()[0],
    }
    with open(SUMMARY, "w") as f:
        json.dump(summary, f, indent=2)
    with open(RUN_LOG_CSV, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(batches_log[0]) if batches_log
                           else ["batch_id", "file_name", "arrival_date",
                                 "rows_landed", "rows_new",
                                 "duplicates_dropped", "late_applied",
                                 "totals_corrected", "quarantined"])
        w.writeheader()
        w.writerows(batches_log)
    print(f"gold: {rec['gold_rows']} rows, revenue "
          f"PKR {rec['gold_revenue_pkr'] or 0:,.0f} "
          f"(silver agrees: {rec['silver_revenue_pkr'] or 0:,.0f})")
    print(f"orphan fact rows: {rec['orphan_fact_rows']} | "
          f"fact price mismatches: {rec['fact_price_mismatch']}")
    print(f"wrote {SUMMARY} and {RUN_LOG_CSV}")
    conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
