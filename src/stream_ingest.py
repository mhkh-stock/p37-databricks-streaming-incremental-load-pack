"""P37 — Auto Loader-style ingest: scan the landing zone, load each
NEW file as a micro-batch into bronze (append-only).

This is the SQLite/Python simulation of Databricks Auto Loader
(cloudFiles): it discovers new files in data/landing/, records
which files it has already loaded in ingest_state (the checkpoint),
and appends only the new rows to bronze_sales with batch_id, the
file name and a deterministic arrival timestamp. Re-running it
loads nothing twice — a second run prints "0 new files" and exits 0.

In real Databricks this step is:
  spark.readStream.format("cloudFiles")
       .option("cloudFiles.format", "csv")
       .option("cloudFiles.schemaLocation", ...)
       .load("s3://.../landing/")
  ...writing to a Delta bronze table with _metadata.file_name.
Here the same columns are kept by hand: batch_id, file_name,
arrival_date, arrival_ts.

Usage:  python3 src/stream_ingest.py
Output: data/processed/beas.db (bronze_sales + ingest_state)
"""
import csv
import re
import sqlite3
from datetime import date, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
LANDING = ROOT / "data" / "landing"
PROCESSED = ROOT / "data" / "processed"
DB = PROCESSED / "beas.db"
SCHEMA = ROOT / "sql" / "schema.sql"

SALE_FIELDS = ["sale_id", "sale_date", "order_id", "customer_id",
               "product_id", "qty", "unit_price_pkr",
               "line_amount_pkr"]


def batch_id_for(fname):
    """batch_01_2026-11-02_sales_SAMPLE.csv -> (batch_01, 2026-11-02).
    A client file need not carry _SAMPLE, but the batch_<n>_<date>
    prefix is the contract; anything else is refused by name."""
    m = re.match(r"^(batch_\d+)_(\d{4}-\d{2}-\d{2})_.*\.csv$", fname)
    if not m:
        raise ValueError(
            f"{fname}: expected batch_<n>_<YYYY-MM-DD>_<name>.csv")
    date.fromisoformat(m.group(2))  # raises on an impossible date
    return m.group(1), m.group(2)


def validated_rows(f):
    """Read one landing file; refuse the whole file (nothing loaded)
    on a missing column or a blank/non-numeric qty or amount, naming
    the file and row instead of crashing mid-load."""
    with open(f, newline="") as fh:
        reader = csv.DictReader(fh)
        missing = [c for c in SALE_FIELDS
                   if c not in (reader.fieldnames or [])]
        if missing:
            raise ValueError(f"{f.name}: missing column(s) {missing}")
        rows = list(reader)
    for i, r in enumerate(rows, start=2):
        for c in SALE_FIELDS:
            if r[c] is None or str(r[c]).strip() == "":
                raise ValueError(f"{f.name} row {i}: blank {c}")
        try:
            int(r["qty"]); float(r["unit_price_pkr"])
            float(r["line_amount_pkr"]); date.fromisoformat(r["sale_date"])
        except ValueError:
            raise ValueError(
                f"{f.name} row {i}: qty/price/amount must be numeric "
                f"and sale_date an ISO date") from None
    return rows


def main():
    PROCESSED.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB)
    conn.executescript(SCHEMA.read_text())

    files = sorted(LANDING.glob("batch_*.csv"))
    if not files:
        print("no landing files found in data/landing/")
        return 1
    loaded = {r[0] for r in conn.execute(
        "SELECT file_name FROM ingest_state")}
    new_files = [f for f in files if f.name not in loaded]

    total_new = 0
    for f in new_files:
        try:
            batch_id, arrival_date = batch_id_for(f.name)
            rows = validated_rows(f)
        except ValueError as e:
            print(f"refused: {e} — nothing from this file was loaded")
            conn.close()
            return 1
        arrival_ts = f"{arrival_date}T08:00:00"
        loaded_at = datetime.now().isoformat(timespec="seconds")
        conn.executemany(
            "INSERT INTO bronze_sales "
            "(sale_id, sale_date, order_id, customer_id, product_id, "
            " qty, unit_price_pkr, line_amount_pkr, batch_id, file_name, "
            " arrival_date, arrival_ts, loaded_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [(r["sale_id"], r["sale_date"], r["order_id"],
              r["customer_id"], r["product_id"], int(r["qty"]),
              float(r["unit_price_pkr"]), float(r["line_amount_pkr"]),
              batch_id, f.name, arrival_date, arrival_ts, loaded_at)
             for r in rows])
        conn.execute(
            "INSERT INTO ingest_state (file_name, batch_id, rows_loaded, "
            "loaded_at) VALUES (?, ?, ?, ?)",
            (f.name, batch_id, len(rows), loaded_at))
        conn.commit()
        total_new += len(rows)
        print(f"{batch_id} ({arrival_date}): {len(rows)} rows -> bronze "
              f"from {f.name}")

    bronze_total = conn.execute(
        "SELECT COUNT(*) FROM bronze_sales").fetchone()[0]
    if not new_files:
        print(f"0 new files — bronze already holds {bronze_total} rows "
              f"(checkpoint: ingest_state)")
    else:
        print(f"loaded {len(new_files)} new file(s), {total_new} rows; "
              f"bronze now holds {bronze_total} rows")
    conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
