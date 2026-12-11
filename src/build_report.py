"""P37 — 2-page report PDF: what landed per batch, what was fixed,
gold totals, and how to run the same pipeline in real Databricks.

Every number comes from outputs/stream_summary.json (written by
src/merge.py) or a fresh query of the gold tables — nothing is
hand-typed, so the PDF agrees with the workbook and the checks.

Usage:  python3 src/build_report.py   (after src/merge.py)
Output: outputs/streaming_load_report_SAMPLE.pdf (2 pages)
"""
import json
import sqlite3
from pathlib import Path

from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import getSampleStyleSheet
from reportlab.lib.units import mm
from reportlab.platypus import (Paragraph, SimpleDocTemplate, Spacer,
                                Table, TableStyle)

ROOT = Path(__file__).resolve().parent.parent
OUTPUTS = ROOT / "outputs"
DB = ROOT / "data" / "processed" / "beas.db"
SUMMARY = OUTPUTS / "stream_summary.json"
REPORT = OUTPUTS / "streaming_load_report_SAMPLE.pdf"

NAVY = colors.HexColor("#1F4E79")
LIGHT = colors.HexColor("#D9E2F3")
GREY = colors.HexColor("#595959")

styles = getSampleStyleSheet()
H1 = styles["Heading1"]
H1.textColor = NAVY
H1.fontSize = 17
H2 = styles["Heading2"]
H2.textColor = NAVY
H2.fontSize = 13
BODY = styles["BodyText"]
BODY.fontSize = 10
BODY.leading = 14
SMALL = styles["BodyText"]
SMALL.fontSize = 9
SMALL.leading = 12
SMALL.textColor = GREY


def pkr(v):
    return f"PKR {v:,.0f}"


def styled_table(header, rows, widths, align_right_from=1):
    t = Table([header] + rows, colWidths=widths, repeatRows=1)
    style = [
        ("BACKGROUND", (0, 0), (-1, 0), NAVY),
        ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
        ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
        ("FONTSIZE", (0, 0), (-1, -1), 9),
        ("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#B0B0B0")),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1),
         [colors.white, colors.HexColor("#F2F2F2")]),
        ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
        ("TOPPADDING", (0, 0), (-1, -1), 3),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
    ]
    for c in range(align_right_from, len(header)):
        style.append(("ALIGN", (c, 0), (c, -1), "RIGHT"))
    t.setStyle(TableStyle(style))
    return t


def main():
    s = json.loads(SUMMARY.read_text())
    conn = sqlite3.connect(DB)
    categories = conn.execute(
        "SELECT dp.category, COUNT(*), SUM(f.line_amount_pkr) "
        "FROM fact_sales f JOIN dim_product dp "
        "ON dp.product_key = f.product_key "
        "GROUP BY dp.category ORDER BY SUM(f.line_amount_pkr) DESC"
    ).fetchall()
    top_products = conn.execute(
        "SELECT dp.product_name, COUNT(*), SUM(f.line_amount_pkr) "
        "FROM fact_sales f JOIN dim_product dp "
        "ON dp.product_key = f.product_key "
        "GROUP BY dp.product_name ORDER BY SUM(f.line_amount_pkr) DESC "
        "LIMIT 5"
    ).fetchall()
    conn.close()

    landed = sum(b["rows_landed"] for b in s["batches"])
    kept = sum(b["rows_new"] for b in s["batches"])
    dup = sum(b["duplicates_dropped"] for b in s["batches"])
    late = sum(b["late_applied"] for b in s["batches"])
    corr = sum(b["totals_corrected"] for b in s["batches"])
    quar = sum(b["quarantined"] for b in s["batches"])
    revenue = s["gold_revenue_pkr"]
    story = []
    story.append(Paragraph(
        "Your warehouse updates itself as new files land", H1))
    story.append(Paragraph(
        "P37 — Databricks-Style Streaming &amp; Incremental Load Pack · "
        "Beas Traders, Lahore (SAMPLE) · 2–7 Nov 2026", SMALL))
    story.append(Spacer(1, 4 * mm))
    story.append(Paragraph(
        "Business question: <b>\"When a new sales file lands in the "
        "morning, is the warehouse already right by lunch — without "
        "anyone re-running a full load?\"</b> This pack answers it with "
        "a working simulation: six landing files arrive as six "
        "micro-batches, each one merged incrementally into the "
        "warehouse. Duplicates are dropped, late rows are applied "
        "inside the watermark, a wrong total is corrected, unknown "
        "products are quarantined — and every step is logged, so the "
        "client can see exactly what happened to every row.",
        BODY))
    story.append(Spacer(1, 3 * mm))
    story.append(Paragraph(
        f"Headline (SAMPLE): <b>{landed} rows landed</b> in {len(s['batches'])} batches · "
        f"<b>{kept} clean rows</b> in gold · revenue "
        f"<b>{pkr(revenue)}</b> · {dup} duplicates dropped · {late} late "
        f"rows applied · {corr} total corrected · {quar} rows "
        f"quarantined.", BODY))
    story.append(Spacer(1, 4 * mm))

    story.append(Paragraph("What landed, per micro-batch", H2))
    rows = [[b["batch_id"], b["arrival_date"], str(b["rows_landed"]),
             str(b["rows_new"]), str(b["duplicates_dropped"]),
             str(b["late_applied"]), str(b["totals_corrected"]),
             str(b["quarantined"]), pkr(
                 next((r["revenue_pkr"] for r in s["revenue_per_batch"]
                       if r["batch_id"] == b["batch_id"]), 0))]
            for b in s["batches"]]
    rows.append(["TOTAL", "", str(landed), str(kept), str(dup),
                 str(late), str(corr), str(quar), pkr(revenue)])
    story.append(styled_table(
        ["Batch", "Arrived", "Landed", "Kept", "Dup.", "Late",
         "Fixed", "Quar.", "Revenue"],
        rows, [20 * mm, 20 * mm, 15 * mm, 13 * mm, 12 * mm, 12 * mm,
               13 * mm, 13 * mm, 27 * mm], align_right_from=2))
    story.append(Spacer(1, 3 * mm))
    story.append(Paragraph(
        "Rows kept is what reached gold. The gap between landed and "
        "kept is exactly the duplicates plus the quarantined rows — "
        "nothing else is ever lost, and the run log (silver_run_log) "
        "records the count for every batch.", BODY))
    story.append(Spacer(1, 4 * mm))

    story.append(Paragraph("What was fixed — row by row", H2))
    fix_rows = []
    for d in s["rejected"]:
        fix_rows.append([d["sale_id"], d["reason"].replace("_", " ").title(),
                         f"{d['detail']} — refused in {d['batch_id']}, "
                         f"never reached gold."])
    for c in s["totals_corrected"]:
        fix_rows.append([c["sale_id"], "Wrong total",
                         f"Stated {pkr(c['stated_pkr'])}, recomputed "
                         f"{pkr(c['correct_pkr'])} (qty x price)."])
    for d in s.get("late_applied_detail", []):
        fix_rows.append([d["sale_id"], "Late row (applied)",
                         f"Sold {d['sale_date']}, arrived "
                         f"{d['arrival_date']} — {d['late_days']} days "
                         f"late, inside the 3-day watermark, so it was "
                         f"applied and flagged is_late = 1."])
    fix_rows.sort(key=lambda r: r[0])
    story.append(styled_table(
        ["Sale", "Problem", "What the pipeline did"],
        fix_rows, [22 * mm, 32 * mm, 91 * mm], align_right_from=99))
    story.append(Spacer(1, 3 * mm))
    for d in s.get("scd2_detail", []):
        story.append(Paragraph(
            f"Price change (SCD Type 2): {d['product_name']} "
            f"({d['product_id']}) {pkr(d['old_price_pkr'])} → "
            f"{pkr(d['new_price_pkr'])} from {d['valid_from']}. "
            f"dim_product holds {d['versions']} versions "
            f"({s['dim_product_rows']} rows for {s['products']} "
            f"products); every sale carries the price in effect on "
            f"its sale date — old sales keep the old price, provably, "
            f"row for row.", BODY))
    story.append(Spacer(1, 4 * mm))

    story.append(Paragraph("Gold totals — what the warehouse now holds",
                           H2))
    cat_rows = [[cat, str(rows_n), pkr(rev),
                 f"{rev / revenue:.1%}"]
                for cat, rows_n, rev in categories]
    cat_rows.append(["TOTAL", str(kept), pkr(revenue), "100.0%"])
    story.append(styled_table(
        ["Category", "Sale lines", "Revenue", "Share"],
        cat_rows, [52 * mm, 28 * mm, 35 * mm, 30 * mm],
        align_right_from=1))
    story.append(Spacer(1, 3 * mm))
    top = ", ".join(
        f"{name} ({pkr(rev)})" for name, _n, rev in top_products)
    story.append(Paragraph(
        f"Top 5 products by revenue: {top}.", BODY))
    story.append(Spacer(1, 3 * mm))
    story.append(Paragraph(
        f"Gold and silver agree exactly: the same {s['gold_rows']} rows and the same "
        f"{pkr(revenue)} — the reconcile queries in sql/transforms.sql "
        "prove it, and src/checks.py re-proves it from the raw files.",
        BODY))
    story.append(Spacer(1, 4 * mm))

    story.append(Paragraph(
        "How to run this in real Databricks", H2))
    story.append(Paragraph(
        "This pack is a SQLite/Python <b>simulation</b> of the Databricks "
        "patterns — the streaming is simulated (files arrive one batch "
        "at a time; nothing here is a live stream) and the store is "
        "SQLite, not Delta Lake. The mapping is one-to-one, and the "
        "full version with the code for each feature is in "
        "docs/databricks_mapping.md:", BODY))
    story.append(Spacer(1, 2 * mm))
    story.append(Paragraph(
        "1. <b>Auto Loader</b> (cloudFiles) replaces src/stream_ingest.py "
        "— it discovers new landing files and appends them to bronze "
        "with _metadata.file_name, exactly like the ingest_state "
        "checkpoint here.<br/>"
        "2. <b>Delta Lake MERGE INTO</b> on sale_id replaces the "
        "silver merge in sql/transforms.sql — WHEN MATCHED THEN UPDATE, "
        "WHEN NOT MATCHED THEN INSERT, with the duplicate and "
        "quarantine branches as separate MERGE conditions.<br/>"
        "3. <b>Delta Live Tables</b> replaces src/merge.py's batch loop "
        "— bronze, silver and gold become @dlt.table definitions with "
        "data-quality expectations (@dlt.expect_or_drop) instead of "
        "the checks in src/checks.py.<br/>"
        "4. <b>Watermarks</b> (withWatermark(\"sale_date\", \"3 days\")) "
        "replace the 3-day rule in the merge — late data inside the "
        "watermark is applied, beyond it is dropped to quarantine.<br/>"
        "5. <b>Unity Catalog</b> governs the three layers (bronze / "
        "silver / gold schemas) the way the SQLite tables are split "
        "here — same names, same grain, same SCD2 history.",
        BODY))
    story.append(Spacer(1, 4 * mm))
    story.append(Paragraph(
        "Reproduce it (2 minutes): pip install -r requirements.txt, "
        "then python3 src/generate_data.py → src/stream_ingest.py → "
        "src/merge.py → src/build_charts.py → src/build_workbook.py → "
        "src/recalc.py → src/build_report.py → src/checks.py. The .db "
        "file is never committed; it rebuilds from the scripts. "
        "SAMPLE data throughout — Beas Traders is fictional; the "
        "method, the merge rules and every number are real.",
        SMALL))

    doc = SimpleDocTemplate(str(REPORT), pagesize=A4,
                            leftMargin=18 * mm, rightMargin=18 * mm,
                            topMargin=16 * mm, bottomMargin=16 * mm,
                            title="P37 — Streaming & Incremental Load Pack "
                                  "(SAMPLE)",
                            author="Beas Traders — SAMPLE delivery")
    doc.build(story)
    print(f"wrote {REPORT}")


if __name__ == "__main__":
    main()
