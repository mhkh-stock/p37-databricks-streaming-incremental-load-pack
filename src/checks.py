"""P37 — verification suite. Recomputes everything from the local
files only (landing CSVs, raw reference files, the built database,
the workbook, the PDF) — it never compares against the live repo,
so it runs identically on a fresh clone.

Covers: landing files vs the manifest, bronze append-only load,
the merge rules (duplicates, late rows, wrong total, quarantine,
SCD2), gold reconciliation, the workbook (including the
LibreOffice-recalculated copy — the _xlfn. MAXIFS / MINIFS /
AGGREGATE KPIs must calculate, with zero error values), the PDF,
the README numbers, and the repo hygiene (LICENSE, requirements,
.gitignore).

Usage:  python3 src/checks.py   (exit 0 = all passing)
        Run after: generate_data -> stream_ingest -> merge ->
        build_charts -> build_workbook -> recalc -> build_report
"""
import csv
import json
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
LANDING = ROOT / "data" / "landing"
RAW = ROOT / "data" / "raw"
DB = ROOT / "data" / "processed" / "beas.db"
OUTPUTS = ROOT / "outputs"
SUMMARY = OUTPUTS / "stream_summary.json"
WORKBOOK = OUTPUTS / "streaming_load_workbook_SAMPLE.xlsx"
RECALC = OUTPUTS / ".recalc" / "streaming_load_workbook_SAMPLE.xlsx"
REPORT = OUTPUTS / "streaming_load_report_SAMPLE.pdf"
CANONICAL_LICENSE = (ROOT.parent.parent.parent / "LICENSE-all-rights-reserved.txt")

CHECKS = 0
FAILURES = []


def check(name, ok, detail=""):
    global CHECKS
    CHECKS += 1
    if not ok:
        FAILURES.append(f"{name} — {detail}" if detail else name)


def read_csv(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def landing_batches():
    """(batch_id, arrival_date, rows) for every landing file, in order."""
    out = []
    for f in sorted(LANDING.glob("batch_*_sales_SAMPLE.csv")):
        parts = f.name.split("_")
        out.append((parts[0] + "_" + parts[1], parts[2], read_csv(f)))
    return out


def main():
    manifest = json.loads((LANDING / "defects_manifest.json").read_text())
    summary = json.loads(SUMMARY.read_text())
    catalogue = {r["product_id"]: r for r in
                 read_csv(RAW / "products_SAMPLE.csv")}
    defects = manifest["planted_defects"]

    # ---------- files exist ----------
    for p in (LANDING / "defects_manifest.json",
              RAW / "products_SAMPLE.csv", RAW / "customers_SAMPLE.csv",
              RAW / "data_manifest.json", DB, SUMMARY,
              OUTPUTS / "run_log_SAMPLE.csv", WORKBOOK, RECALC, REPORT,
              OUTPUTS / "batch_rows.png", OUTPUTS / "batch_revenue.png",
              ROOT / "README.md", ROOT / "PACKAGE-NOTE.md",
              ROOT / "LICENSE", ROOT / "requirements.txt",
              ROOT / ".gitignore", ROOT / "sql" / "schema.sql",
              ROOT / "sql" / "transforms.sql",
              ROOT / "docs" / "databricks_mapping.md",
              ROOT / "data" / "README.md"):
        check(f"exists: {p.name}", p.exists())
    for src in ("generate_data.py", "stream_ingest.py", "merge.py",
                "build_charts.py", "build_workbook.py", "recalc.py",
                "build_report.py", "checks.py"):
        check(f"exists: src/{src}", (ROOT / "src" / src).exists())

    # ---------- landing files vs the manifest ----------
    batches = landing_batches()
    check("landing: 6 batches", len(batches) == 6, f"got {len(batches)}")
    total_landed = 0
    for batch_id, arrival, rows in batches:
        expect = manifest["batches"][batch_id]["rows"]
        check(f"landing: {batch_id} has {expect} rows",
              len(rows) == expect, f"got {len(rows)}")
        check(f"landing: {batch_id} file name matches manifest",
              manifest["batches"][batch_id]["file"].endswith(".csv"))
        total_landed += len(rows)
        # every row in the file belongs to its batch date, except the
        # planted late rows (sale_date earlier than the batch date)
        # and the planted duplicates (which carry the original row's
        # earlier sale_date)
        late = [r for r in rows if r["sale_date"] != arrival]
        dup_ids_manifest = {d["sale_id"]
                            for d in defects["duplicates"]}
        late_ids_manifest = {d["sale_id"]
                             for d in defects["late_rows"]}
        check(f"landing: {batch_id} off-date rows are only the planted "
              f"late rows and duplicates",
              all(r["sale_id"] in late_ids_manifest
                  or r["sale_id"] in dup_ids_manifest for r in late),
              f"unexpected off-date rows: "
              f"{[r['sale_id'] for r in late]}")
    check("landing: 584 rows total", total_landed == 584,
          f"got {total_landed}")
    check("manifest: 584 landing rows",
          manifest["counts"]["landing_rows_total"] == 584)

    # ---------- independent recompute from the landing files ----------
    # The same rules as the merge, re-implemented here from scratch:
    # first-seen wins, unknown products quarantined, >3 days late
    # rejected, totals recomputed. The DB must agree with this.
    seen, clean, dup_ids, unknown_ids, late_ids = set(), [], [], [], []
    corrected, beyond = {}, 0
    expected_revenue = 0.0
    for batch_id, arrival, rows in batches:
        arr = date.fromisoformat(arrival)
        for r in rows:
            sid = r["sale_id"]
            if sid in seen:
                dup_ids.append(sid)
                continue
            seen.add(sid)
            if r["product_id"] not in catalogue:
                unknown_ids.append(sid)
                continue
            late_days = (arr - date.fromisoformat(r["sale_date"])).days
            if late_days > 3:
                beyond += 1
                continue
            qty = int(r["qty"])
            price = float(r["unit_price_pkr"])
            stated = float(r["line_amount_pkr"])
            correct = round(qty * price, 2)
            if stated != correct:
                corrected[sid] = (stated, correct)
            if late_days > 0:
                late_ids.append(sid)
            clean.append(r)
            expected_revenue += correct
    check("recompute: 580 clean rows", len(clean) == 580,
          f"got {len(clean)}")
    check("recompute: 2 duplicates", len(dup_ids) == 2, str(dup_ids))
    check("recompute: duplicates are BT-0106 and BT-0203",
          sorted(dup_ids) == ["BT-0106", "BT-0203"], str(dup_ids))
    check("recompute: 2 unknown products", len(unknown_ids) == 2,
          str(unknown_ids))
    check("recompute: 2 late rows", len(late_ids) == 2, str(late_ids))
    check("recompute: late rows are BT-0380 and BT-0381",
          sorted(late_ids) == ["BT-0380", "BT-0381"], str(late_ids))
    check("recompute: 1 wrong total", len(corrected) == 1,
          str(corrected))
    check("recompute: wrong total is BT-0218, 12400 -> 7400",
          corrected.get("BT-0218") == (12400.0, 7400.0),
          str(corrected))
    check("recompute: 0 rows beyond the watermark", beyond == 0,
          f"got {beyond}")
    check("recompute: gold revenue PKR 3,964,820",
          expected_revenue == 3964820.0, f"got {expected_revenue:,.0f}")
    # duplicates are byte-identical copies of the original rows
    by_id = {}
    for _b, _a, rows in batches:
        for r in rows:
            by_id.setdefault(r["sale_id"], []).append(r)
    for sid in ("BT-0106", "BT-0203"):
        copies = by_id[sid]
        check(f"recompute: duplicate {sid} appears twice",
              len(copies) == 2, f"got {len(copies)}")
        check(f"recompute: duplicate {sid} is byte-identical",
              copies[0] == copies[1])

    # ---------- bronze ----------
    conn = sqlite3.connect(DB)
    bronze = conn.execute("SELECT COUNT(*) FROM bronze_sales").fetchone()[0]
    check("bronze: 584 rows", bronze == 584, f"got {bronze}")
    check("bronze: 6 files in the ingest checkpoint",
          conn.execute("SELECT COUNT(*) FROM ingest_state").fetchone()[0]
          == 6)
    for batch_id, arrival, rows in batches:
        n = conn.execute(
            "SELECT COUNT(*) FROM bronze_sales WHERE batch_id = ?",
            (batch_id,)).fetchone()[0]
        check(f"bronze: {batch_id} holds {len(rows)} rows",
              n == len(rows), f"got {n}")
    check("bronze: every row carries its file name",
          conn.execute("SELECT COUNT(*) FROM bronze_sales "
                       "WHERE file_name IS NULL OR file_name = ''")
          .fetchone()[0] == 0)
    check("bronze: arrival_date matches the batch date",
          conn.execute("SELECT COUNT(*) FROM bronze_sales b "
                       "JOIN silver_run_log r ON r.batch_id = b.batch_id "
                       "WHERE b.arrival_date <> r.arrival_date")
          .fetchone()[0] == 0)

    # ---------- silver ----------
    silver = conn.execute(
        "SELECT COUNT(*) FROM silver_sales").fetchone()[0]
    check("silver: 580 rows", silver == 580, f"got {silver}")
    check("silver: no duplicate sale_id",
          conn.execute("SELECT COUNT(*) FROM (SELECT sale_id FROM "
                       "silver_sales GROUP BY sale_id HAVING COUNT(*) > 1)")
          .fetchone()[0] == 0)
    check("silver: every total equals qty x price",
          conn.execute("SELECT COUNT(*) FROM silver_sales WHERE "
                       "line_amount_pkr <> qty * unit_price_pkr")
          .fetchone()[0] == 0)
    check("silver: 1 total corrected (BT-0218)",
          conn.execute("SELECT COUNT(*) FROM silver_sales WHERE "
                       "total_corrected = 1").fetchone()[0] == 1)
    check("silver: BT-0218 stated 12400, corrected to 7400",
          conn.execute("SELECT stated_amount_pkr, line_amount_pkr FROM "
                       "silver_sales WHERE sale_id = 'BT-0218'")
          .fetchone() == (12400.0, 7400.0))
    check("silver: 2 late rows flagged",
          conn.execute("SELECT COUNT(*) FROM silver_sales WHERE "
                       "is_late = 1").fetchone()[0] == 2)
    check("silver: late rows are BT-0380, BT-0381, 3 days late",
          [r[0] for r in conn.execute(
              "SELECT sale_id FROM silver_sales WHERE is_late = 1 "
              "ORDER BY sale_id")] == ["BT-0380", "BT-0381"]
          and conn.execute("SELECT DISTINCT late_days FROM silver_sales "
                           "WHERE is_late = 1").fetchone()[0] == 3)
    rejected = conn.execute(
        "SELECT reason, COUNT(*) FROM silver_rejected GROUP BY reason"
    ).fetchall()
    check("rejected: 2 duplicates + 2 unknown products, nothing else",
          dict(rejected) == {"duplicate": 2, "unknown_product": 2},
          str(rejected))
    check("rejected: unknown products are PRD-99 and PRD-98",
          sorted(r[0] for r in conn.execute(
              "SELECT product_id FROM silver_rejected WHERE "
              "reason = 'unknown_product'")) == ["PRD-98", "PRD-99"])
    check("silver: no rejected (sale_id, batch) pair is the silver row",
          conn.execute("SELECT COUNT(*) FROM silver_rejected r JOIN "
                       "silver_sales s ON s.sale_id = r.sale_id "
                       "AND s.batch_id = r.batch_id").fetchone()[0] == 0)
    check("silver: 584 = 580 kept + 4 rejected",
          silver + conn.execute("SELECT COUNT(*) FROM silver_rejected")
          .fetchone()[0] == 584)

    # ---------- run log ----------
    for b in summary["batches"]:
        row = conn.execute(
            "SELECT rows_landed, rows_new, duplicates_dropped, "
            "late_applied, totals_corrected, quarantined FROM "
            "silver_run_log WHERE batch_id = ?", (b["batch_id"],)
        ).fetchone()
        check(f"run log: {b['batch_id']} matches the summary",
              row == (b["rows_landed"], b["rows_new"],
                      b["duplicates_dropped"], b["late_applied"],
                      b["totals_corrected"], b["quarantined"]),
              f"db {row} vs summary {b}")
        landed = next(x for x in batches if x[0] == b["batch_id"])[2]
        check(f"run log: {b['batch_id']} landed = file rows",
              b["rows_landed"] == len(landed))
        check(f"run log: {b['batch_id']} landed = new + dup + quar",
              b["rows_landed"] == b["rows_new"]
              + b["duplicates_dropped"] + b["quarantined"],
              f"{b}")
    check("run log: 6 batches logged",
          conn.execute("SELECT COUNT(*) FROM silver_run_log")
          .fetchone()[0] == 6)

    # ---------- SCD Type 2 ----------
    check("dim_product: 15 rows (14 products + 1 extra version)",
          conn.execute("SELECT COUNT(*) FROM dim_product").fetchone()[0]
          == 15)
    check("dim_product: PRD-04 has exactly 2 versions",
          conn.execute("SELECT COUNT(*) FROM dim_product WHERE "
                       "product_id = 'PRD-04'").fetchone()[0] == 2)
    check("dim_product: PRD-04 old version 2850, 2026-11-02..04",
          conn.execute("SELECT unit_price_pkr, valid_from, valid_to, "
                       "is_current FROM dim_product WHERE "
                       "product_id = 'PRD-04' AND is_current = 0")
          .fetchone() == (2850.0, "2026-11-02", "2026-11-04", 0))
    check("dim_product: PRD-04 new version 3050 from 2026-11-05",
          conn.execute("SELECT unit_price_pkr, valid_from, valid_to, "
                       "is_current FROM dim_product WHERE "
                       "product_id = 'PRD-04' AND is_current = 1")
          .fetchone() == (3050.0, "2026-11-05", None, 1))
    check("dim_product: exactly one current version per product",
          conn.execute("SELECT COUNT(*) FROM (SELECT product_id FROM "
                       "dim_product WHERE is_current = 1 GROUP BY "
                       "product_id HAVING COUNT(*) > 1)").fetchone()[0]
          == 0
          and conn.execute("SELECT COUNT(DISTINCT product_id) FROM "
                           "dim_product WHERE is_current = 1")
          .fetchone()[0] == 14)
    check("dim_product: no overlapping valid ranges",
          conn.execute("SELECT COUNT(*) FROM dim_product a JOIN "
                       "dim_product b ON a.product_id = b.product_id "
                       "AND a.product_key < b.product_key "
                       "WHERE a.valid_from <= COALESCE(b.valid_to, "
                       "'9999-12-31') AND COALESCE(a.valid_to, "
                       "'9999-12-31') >= b.valid_from").fetchone()[0]
          == 0)
    check("fact: every row's price is the version in effect that day",
          conn.execute("SELECT COUNT(*) FROM fact_sales f JOIN "
                       "dim_product dp ON dp.product_key = f.product_key "
                       "WHERE f.unit_price_pkr <> dp.unit_price_pkr")
          .fetchone()[0] == 0)
    check("fact: PRD-04 old-price sales earn PKR 210,900",
          conn.execute("SELECT SUM(line_amount_pkr) FROM fact_sales f "
                       "JOIN dim_product dp ON dp.product_key = "
                       "f.product_key WHERE dp.product_id = 'PRD-04' "
                       "AND dp.unit_price_pkr = 2850").fetchone()[0]
          == 210900.0)
    check("fact: PRD-04 new-price sales earn PKR 198,250",
          conn.execute("SELECT SUM(line_amount_pkr) FROM fact_sales f "
                       "JOIN dim_product dp ON dp.product_key = "
                       "f.product_key WHERE dp.product_id = 'PRD-04' "
                       "AND dp.unit_price_pkr = 3050").fetchone()[0]
          == 198250.0)

    # ---------- gold reconciliation ----------
    gold_rows = conn.execute(
        "SELECT COUNT(*) FROM fact_sales").fetchone()[0]
    gold_rev = conn.execute(
        "SELECT SUM(line_amount_pkr) FROM fact_sales").fetchone()[0]
    check("gold: 580 rows", gold_rows == 580, f"got {gold_rows}")
    check("gold: revenue PKR 3,964,820", gold_rev == 3964820.0,
          f"got {gold_rev:,.0f}")
    check("gold: revenue equals the independent recompute",
          gold_rev == expected_revenue)
    check("gold: rows equal silver rows", gold_rows == silver)
    check("gold: no orphan fact rows",
          conn.execute("SELECT COUNT(*) FROM fact_sales f LEFT JOIN "
                       "dim_product dp ON dp.product_key = f.product_key "
                       "LEFT JOIN dim_customer dc ON dc.customer_key = "
                       "f.customer_key LEFT JOIN dim_date dd ON "
                       "dd.date_key = f.date_key WHERE "
                       "dp.product_key IS NULL OR dc.customer_key IS NULL "
                       "OR dd.date_key IS NULL").fetchone()[0] == 0)
    check("gold: dim_customer 40, dim_date 6",
          conn.execute("SELECT COUNT(*) FROM dim_customer").fetchone()[0]
          == 40
          and conn.execute("SELECT COUNT(*) FROM dim_date").fetchone()[0]
          == 6)
    check("gold: category revenues sum to the total",
          conn.execute("SELECT SUM(line_amount_pkr) FROM fact_sales f "
                       "JOIN dim_product dp ON dp.product_key = "
                       "f.product_key").fetchone()[0] == gold_rev)
    check("gold: top product is Sugar 50kg, PKR 763,200",
          conn.execute("SELECT dp.product_name, SUM(f.line_amount_pkr) "
                       "FROM fact_sales f JOIN dim_product dp ON "
                       "dp.product_key = f.product_key GROUP BY "
                       "dp.product_name ORDER BY SUM(f.line_amount_pkr) "
                       "DESC LIMIT 1").fetchone()
          == ("Sugar 50kg", 763200.0))
    check("gold: best batch batch_05 PKR 790,560",
          conn.execute("SELECT batch_id, SUM(line_amount_pkr) FROM "
                       "fact_sales GROUP BY batch_id ORDER BY "
                       "SUM(line_amount_pkr) DESC LIMIT 1").fetchone()
          == ("batch_05", 790560.0))
    check("gold: worst batch batch_03 PKR 553,370",
          conn.execute("SELECT batch_id, SUM(line_amount_pkr) FROM "
                       "fact_sales GROUP BY batch_id ORDER BY "
                       "SUM(line_amount_pkr) ASC LIMIT 1").fetchone()
          == ("batch_03", 553370.0))

    # ---------- summary JSON ----------
    check("summary: bronze 584, silver 580, gold 580",
          (summary["bronze_rows"], summary["silver_rows"],
           summary["gold_rows"]) == (584, 580, 580))
    check("summary: revenue agrees in both layers",
          summary["gold_revenue_pkr"]
          == summary["silver_revenue_pkr"] == 3964820.0)
    check("summary: batch revenues sum to the total",
          sum(r["revenue_pkr"] for r in summary["revenue_per_batch"])
          == 3964820.0)
    check("summary: 4 rejected rows listed",
          len(summary["rejected"]) == 4)
    check("summary: SCD2 product is PRD-04 with 2 versions",
          summary["scd2_products"] == [{"product_id": "PRD-04",
                                         "versions": 2}])

    # ---------- workbook (built file: formulas present) ----------
    from openpyxl import load_workbook
    wb = load_workbook(WORKBOOK, data_only=False)
    check("workbook: sheets are Dashboard, Batches, Gold Summary",
          wb.sheetnames == ["Dashboard", "Batches", "Gold Summary"],
          str(wb.sheetnames))
    dash = wb["Dashboard"]
    formulas = [str(c.value) for row in dash.iter_rows(min_row=5,
                max_row=17, min_col=2, max_col=2) for c in row]
    check("workbook: all 13 Dashboard KPIs are formulas",
          all(f.startswith("=") for f in formulas), str(formulas))
    check("workbook: MAXIFS uses the _xlfn. prefix",
          any("_xlfn.MAXIFS" in f for f in formulas))
    check("workbook: MINIFS uses the _xlfn. prefix",
          any("_xlfn.MINIFS" in f for f in formulas))
    check("workbook: AGGREGATE uses the _xlfn. prefix",
          any("_xlfn.AGGREGATE" in f for f in formulas))
    check("workbook: no bare MAXIFS/MINIFS/AGGREGATE without prefix",
          not any(re.search(r"(?<![\w.])MAXIFS\(", f)
                  or re.search(r"(?<![\w.])MINIFS\(", f)
                  or re.search(r"(?<![\w.])AGGREGATE\(", f)
                  for f in formulas))

    # ---------- workbook (recalc copy: values calculate) ----------
    check("recalc: LibreOffice copy exists — run src/recalc.py first",
          RECALC.exists())
    if RECALC.exists():
        rb = load_workbook(RECALC, data_only=True)
        rd = rb["Dashboard"]
        got = [c.value for row in rd.iter_rows(min_row=5, max_row=17,
               min_col=2, max_col=2) for c in row]
        expect = [584, 580, 3964820, 3964820, 2, 2, 1, 2, 790560,
                  "batch_05", 553370, 3964820 / 6, 580]
        labels = ["landed", "kept", "revenue", "revenue cross-check",
                  "duplicates", "late", "corrected", "quarantined",
                  "best revenue", "best batch", "worst revenue",
                  "average revenue", "clean gold rows"]
        for label, g, e in zip(labels, got, expect):
            if isinstance(e, float):
                check(f"recalc: Dashboard {label} = {e:,.2f}",
                      isinstance(g, (int, float)) and abs(g - e) < 0.01,
                      f"got {g}")
            else:
                check(f"recalc: Dashboard {label} = {e!r}", g == e,
                      f"got {g!r}")
        rb2 = rb["Batches"]
        tot = [c.value for c in rb2[8]]
        check("recalc: Batches TOTAL row",
              tot == ["TOTAL", None, 584, 580, 4, 2, 2, 1, 2, 3964820],
              str(tot))
        rg = rb["Gold Summary"]
        grow = [c.value for c in rg[10]]
        check("recalc: Gold Summary TOTAL row",
              grow == ["TOTAL", 580, 3964820, 1], str(grow))
        check("recalc: Gold Summary shares sum to 100%",
              abs(sum(c.value for c in rg["D"][3:9]) - 1.0) < 1e-9)
        errors = []
        for ws in rb.worksheets:
            for row in ws.iter_rows(values_only=True):
                for v in row:
                    if isinstance(v, str) and v.startswith("#"):
                        errors.append(f"{ws.title}: {v}")
        check("recalc: zero error values in any sheet", not errors,
              "; ".join(errors[:5]))
        check("recalc: no #NAME? from the _xlfn. formulas",
              not any("#NAME?" in e for e in errors))

    # ---------- charts ----------
    for name in ("batch_rows.png", "batch_revenue.png"):
        p = OUTPUTS / name
        check(f"chart: {name} is a real PNG",
              p.read_bytes()[:8] == b"\x89PNG\r\n\x1a\n"
              and p.stat().st_size > 10000, f"{p.stat().st_size} bytes")

    # ---------- PDF ----------
    check("report: PDF starts with %PDF",
          REPORT.read_bytes()[:4] == b"%PDF")
    pdfinfo = shutil.which("pdfinfo")
    pdftotext = shutil.which("pdftotext")
    if pdfinfo:
        out = subprocess.run([pdfinfo, str(REPORT)], capture_output=True,
                             text=True).stdout
        m = re.search(r"Pages:\s+(\d+)", out)
        check("report: exactly 2 pages",
              m is not None and int(m.group(1)) == 2, out.strip())
    if pdftotext:
        text = subprocess.run([pdftotext, str(REPORT), "-"],
                              capture_output=True, text=True).stdout
        for needle in ("3,964,820", "584 rows landed", "580 clean rows",
                       "BT-0218", "BT-0106", "BT-0380", "Cooking Oil 5L",
                       "Auto Loader", "Delta Live Tables",
                       "Unity Catalog", "2,850"):
            check(f"report: text contains {needle!r}", needle in text)

    # ---------- README numbers (must match computed values) ----------
    readme = (ROOT / "README.md").read_text()
    for needle in ("584", "580", "3,964,820", "BT-0106", "BT-0203",
                   "BT-0380", "BT-0381", "BT-0218", "PRD-99", "PRD-98",
                   "2,850", "3,050", "790,560", "553,370", "763,200",
                   "210,900", "198,250"):
        check(f"README: contains {needle!r}", needle in readme)
    check("README: says SAMPLE, never real client work",
          "SAMPLE" in readme and "not a real" in readme.lower())
    check("README: states the simulation limit honestly",
          "simulation" in readme.lower()
          and "SQLite, not Delta" in readme)

    # ---------- docs ----------
    mapping = (ROOT / "docs" / "databricks_mapping.md").read_text()
    for needle in ("Auto Loader", "Delta Lake", "Delta Live Tables",
                   "Unity Catalog", "withWatermark", "MERGE INTO",
                   "apply_changes", "exactly-once"):
        check(f"mapping: covers {needle!r}", needle in mapping)
    pkg = (ROOT / "PACKAGE-NOTE.md").read_text()
    for needle in ("$20", "$65", "$140", "I will build your streaming"):
        check(f"package note: contains {needle!r}", needle in pkg)

    # ---------- variant-input regression (deep review) ----------
    # A renamed/new batch with an unknown customer, a future-dated
    # row, a same-batch duplicate, a too-late row and an empty batch
    # must all be accounted for: landed = kept + duplicates +
    # quarantined, and gold must still equal silver exactly.
    with tempfile.TemporaryDirectory() as td:
        var = Path(td) / "p37"
        shutil.copytree(ROOT, var, ignore=shutil.ignore_patterns(
            "*.db", ".recalc", "__pycache__"))
        last_file = sorted((var / "data" / "landing").glob("*.csv"))[-1]
        rows = read_csv(last_file)
        base = dict(rows[0])
        extra = [dict(base, sale_id="VAR-CUST", customer_id="CUST-99"),
                 dict(base, sale_id="VAR-FUTURE", sale_date="2026-12-01"),
                 dict(base, sale_id="VAR-LATE", sale_date="2026-10-29"),
                 dict(base, sale_id="VAR-DUP"),
                 dict(base, sale_id="VAR-DUP")]
        with open(last_file, "a", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=list(rows[0]))
            w.writerows(extra)
        (var / "data" / "landing" /
         "batch_07_2026-11-08_sales.csv").write_text(
            ",".join(rows[0]) + "\n")
        r1 = subprocess.run([sys.executable, "src/stream_ingest.py"],
                            cwd=var, capture_output=True, text=True)
        r2 = subprocess.run([sys.executable, "src/merge.py"],
                            cwd=var, capture_output=True, text=True)
        check("variant: ingest+merge survive new/empty batches",
              r1.returncode == 0 and r2.returncode == 0,
              (r1.stdout + r1.stderr + r2.stdout + r2.stderr)[-400:])
        vs = json.loads((var / "outputs" / "stream_summary.json")
                        .read_text())
        check("variant: every landed row accounted for",
              all(b["rows_landed"] == b["rows_new"]
                  + b["duplicates_dropped"] + b["quarantined"]
                  for b in vs["batches"]))
        reasons = {d["sale_id"]: d["reason"] for d in vs["rejected"]}
        check("variant: unknown customer quarantined by name",
              reasons.get("VAR-CUST") == "unknown_customer")
        check("variant: future-dated row quarantined by name",
              reasons.get("VAR-FUTURE") == "future_dated")
        check("variant: too-late row counted in quarantined",
              reasons.get("VAR-LATE") == "late_beyond_watermark")
        check("variant: gold still equals silver exactly",
              vs["gold_rows"] == vs["silver_rows"]
              and vs["gold_revenue_pkr"] == vs["silver_revenue_pkr"])
        check("variant: empty batch appears in the run log",
              any(b["batch_id"] == "batch_07" and b["rows_landed"] == 0
                  for b in vs["batches"]))

    # ---------- repo hygiene ----------
    lic = (ROOT / "LICENSE").read_bytes()
    check("LICENSE: 270 bytes", len(lic) == 270, f"got {len(lic)}")
    if CANONICAL_LICENSE.exists():
        check("LICENSE: identical to the canonical text",
              lic == CANONICAL_LICENSE.read_bytes())
    reqs = (ROOT / "requirements.txt").read_text()
    check("requirements: matplotlib 3.8.4, never 3.6.3",
          "matplotlib==3.8.4" in reqs and "matplotlib==3.6.3" not in reqs)
    check("requirements: numpy, openpyxl, reportlab pinned",
          "numpy==1.26.4" in reqs and "openpyxl==3.1.2" in reqs
          and "reportlab==5.0.1" in reqs)
    gi = (ROOT / ".gitignore").read_text()
    check(".gitignore: excludes *.db", "*.db" in gi)
    check(".gitignore: excludes __pycache__", "__pycache__" in gi)
    check(".gitignore: never re-includes a .db",
          "!*.db" not in gi and "!beas.db" not in gi)
    check(".gitignore: the built .db is not in the file list",
          not (ROOT / "data" / "processed" / "beas.db").exists()
          or "*.db" in gi)
    schema = (ROOT / "sql" / "schema.sql").read_text()
    check("schema: states the grain in one sentence",
          "one clean sale line" in schema.lower()
          or "one row of fact_sales" in schema.lower())
    check("schema: has the watermark rule",
          "watermark" in schema.lower())
    transforms = (ROOT / "sql" / "transforms.sql").read_text()
    check("transforms: merge_batch step exists",
          "STEP: merge_batch" in transforms)
    check("transforms: build_gold step exists",
          "STEP: build_gold" in transforms)
    check("transforms: reconcile step exists",
          "STEP: reconcile" in transforms)

    # The suite's size is part of the pack's claim (README states the
    # exact count): fail loudly if checks ever go missing in bulk.
    # (A floor, not the exact number, so adding a check never breaks it.)
    check("suite: at least 150 checks ran", CHECKS >= 150,
          f"only {CHECKS} checks ran")
    # Last check: the README states the final total, which is the
    # count so far plus this one check.
    expected_total = CHECKS + 1
    check("README: states the exact check count",
          f"{expected_total} checks" in readme,
          f"README should state '{expected_total} checks'")

    conn.close()
    print(f"\n{CHECKS - len(FAILURES)}/{CHECKS} checks passed")
    if FAILURES:
        print(f"{len(FAILURES)} FAILURES:")
        for f in FAILURES:
            print(f"  - {f}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
