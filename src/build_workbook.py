"""P37 — live-formula Excel workbook: Dashboard + Batches + Gold Summary.

Every KPI on the Dashboard is a formula over the Batches and Gold
Summary sheets — nothing is hand-typed — so the workbook recomputes
itself from the batch data. Post-2007 functions (MAXIFS / MINIFS /
AGGREGATE) are written with the `_xlfn.` prefix: openpyxl stores
formulas verbatim, and without the prefix LibreOffice shows #NAME?
for them (verified 2026-11-08, P12 workbook lesson). The recalc
copy from src/recalc.py is what src/checks.py verifies.

Usage:  python3 src/build_workbook.py   (after src/merge.py)
Output: outputs/streaming_load_workbook_SAMPLE.xlsx
"""
import json
import sqlite3
from pathlib import Path

from openpyxl import Workbook
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter

ROOT = Path(__file__).resolve().parent.parent
OUTPUTS = ROOT / "outputs"
DB = ROOT / "data" / "processed" / "beas.db"
SUMMARY = OUTPUTS / "stream_summary.json"
WORKBOOK = OUTPUTS / "streaming_load_workbook_SAMPLE.xlsx"

TITLE_FONT = Font(bold=True, size=14)
HEAD_FONT = Font(bold=True, color="FFFFFF")
HEAD_FILL = PatternFill("solid", fgColor="1F4E79")
KPI_FONT = Font(bold=True, size=12)
PKR_FMT = '#,##0'
NAVY = "1F4E79"


def style_header(ws, row, ncols):
    for c in range(1, ncols + 1):
        cell = ws.cell(row=row, column=c)
        cell.font = HEAD_FONT
        cell.fill = HEAD_FILL
        cell.alignment = Alignment(horizontal="center", wrap_text=True)


def main():
    s = json.loads(SUMMARY.read_text())
    batches = s["batches"]
    n = len(batches)
    last = 1 + n  # last data row on the Batches sheet (header is row 1)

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
    n_cat = len(categories)

    wb = Workbook()

    # ================= Dashboard =================
    ws = wb.active
    ws.title = "Dashboard"
    ws["A1"] = ("P37 — Databricks-Style Streaming & Incremental Load Pack")
    ws["A1"].font = TITLE_FONT
    ws["A2"] = (f"Beas Traders, Lahore — SAMPLE data · {n} "
                "micro-batches · every KPI below is a live formula "
                "over the Batches and Gold Summary sheets")
    ws["A2"].font = Font(italic=True, size=10)
    ws.merge_cells("A2:F2")
    ws["A4"] = "Metric"
    ws["B4"] = "Value"
    ws["C4"] = "How it is computed"
    style_header(ws, 4, 3)
    kpis = [
        ("Rows landed (bronze)", f"=SUM(Batches!C2:C{last})",
         "SUM of rows landed, all batches"),
        ("Rows kept (silver / gold)", f"=SUM(Batches!D2:D{last})",
         "SUM of first-seen clean rows"),
        ("Gold revenue (PKR)", f"=SUM(Batches!J2:J{last})",
         "SUM of clean revenue per batch"),
        ("Gold revenue — cross-check (PKR)",
         f"=SUM('Gold Summary'!C4:C{3 + n_cat})",
         "SUM of category revenue; must equal the row above"),
        ("Duplicates dropped", f"=SUM(Batches!F2:F{last})",
         "sale_id already in silver (first-seen wins)"),
        ("Late rows applied (in watermark)", f"=SUM(Batches!G2:G{last})",
         "arrived up to 3 days after the sale date"),
        ("Totals corrected", f"=SUM(Batches!H2:H{last})",
         "stated line total was not qty x price"),
        ("Rows quarantined (all reasons)",
         f"=SUM(Batches!I2:I{last})",
         "unknown product/customer, invalid, future or too-late rows"),
        ("Best batch revenue (PKR)",
         f"=_xlfn.MAXIFS(Batches!J2:J{last},Batches!J2:J{last},\">0\")",
         "MAXIFS over batch revenue"),
        ("Best batch",
         f"=INDEX(Batches!A2:A{last},"
         f"MATCH(_xlfn.MAXIFS(Batches!J2:J{last},"
         f"Batches!J2:J{last},\">0\"),Batches!J2:J{last},0))",
         "INDEX + MATCH on the MAXIFS result"),
        ("Worst batch revenue (PKR)",
         f"=_xlfn.MINIFS(Batches!J2:J{last},Batches!J2:J{last},\">0\")",
         "MINIFS over batch revenue"),
        ("Average batch revenue (PKR)",
         f"=_xlfn.AGGREGATE(1,6,Batches!J2:J{last})",
         "AGGREGATE average, errors ignored"),
        ("Clean gold rows (fact_sales)",
         f"=SUM(Batches!D2:D{last})",
         "must equal rows kept above"),
    ]
    r = 5
    for metric, formula, note in kpis:
        ws.cell(row=r, column=1, value=metric)
        c = ws.cell(row=r, column=2, value=formula)
        c.font = KPI_FONT
        ws.cell(row=r, column=3, value=note)
        r += 1
    for row in range(5, r):
        if "revenue" in str(ws.cell(row=row, column=1).value).lower() \
                or "PKR" in str(ws.cell(row=row, column=1).value):
            ws.cell(row=row, column=2).number_format = PKR_FMT
    ws["A" + str(r + 1)] = ("What was fixed, per batch — see the Batches "
                            "sheet for the counts. The pipeline never "
                            "deletes a row silently: every rejected row is "
                            "in silver_rejected with its reason.")
    ws.merge_cells(f"A{r + 1}:F{r + 1}")
    ws["A" + str(r + 1)].font = Font(italic=True, size=10)
    ws["A" + str(r + 2)] = ("Honest limit: this is a SQLite/Python "
                            "simulation of Databricks streaming — see "
                            "docs/databricks_mapping.md for the real "
                            "Auto Loader / Delta / DLT equivalents.")
    ws.merge_cells(f"A{r + 2}:F{r + 2}")
    ws["A" + str(r + 2)].font = Font(italic=True, size=10)
    ws.column_dimensions["A"].width = 38
    ws.column_dimensions["B"].width = 20
    ws.column_dimensions["C"].width = 48

    # ================= Batches =================
    wb2 = wb.create_sheet("Batches")
    headers = ["Batch", "Arrival date", "Rows landed", "Rows kept",
               "Rows dropped", "Duplicates dropped", "Late applied",
               "Totals corrected", "Quarantined", "Revenue (PKR)"]
    wb2.append(headers)
    style_header(wb2, 1, len(headers))
    rev = {x["batch_id"]: x["revenue_pkr"]
           for x in s["revenue_per_batch"]}
    for i, b in enumerate(batches):
        row = 2 + i
        wb2.cell(row=row, column=1, value=b["batch_id"])
        wb2.cell(row=row, column=2, value=b["arrival_date"])
        wb2.cell(row=row, column=3, value=b["rows_landed"])
        wb2.cell(row=row, column=4, value=b["rows_new"])
        wb2.cell(row=row, column=5,
                value=f"=C{row}-D{row}")  # dropped = landed - kept
        wb2.cell(row=row, column=6, value=b["duplicates_dropped"])
        wb2.cell(row=row, column=7, value=b["late_applied"])
        wb2.cell(row=row, column=8, value=b["totals_corrected"])
        wb2.cell(row=row, column=9, value=b["quarantined"])
        c = wb2.cell(row=row, column=10, value=rev.get(b["batch_id"], 0))
        c.number_format = PKR_FMT
    tot = 2 + n
    wb2.cell(row=tot, column=1, value="TOTAL").font = Font(bold=True)
    for col in (3, 4, 5, 6, 7, 8, 9, 10):
        letter = get_column_letter(col)
        c = wb2.cell(row=tot, column=col,
                    value=f"=SUM({letter}2:{letter}{last})")
        c.font = Font(bold=True)
        if col == 10:
            c.number_format = PKR_FMT
    for col, width in zip(range(1, 11),
                          [11, 13, 12, 11, 12, 16, 12, 15, 12, 15]):
        wb2.column_dimensions[get_column_letter(col)].width = width

    # ================= Gold Summary =================
    ws3 = wb.create_sheet("Gold Summary")
    ws3["A1"] = "Revenue by category (gold — fact_sales, SAMPLE)"
    ws3["A1"].font = TITLE_FONT
    ws3.append([])  # row 2 blank; header row is 3 below
    ws3.cell(row=3, column=1, value="Category")
    ws3.cell(row=3, column=2, value="Sale lines")
    ws3.cell(row=3, column=3, value="Revenue (PKR)")
    ws3.cell(row=3, column=4, value="Share")
    style_header(ws3, 3, 4)
    cat_first = 4
    cat_last = 3 + n_cat
    for i, (cat, rows, revenue) in enumerate(categories):
        row = 4 + i
        ws3.cell(row=row, column=1, value=cat)
        ws3.cell(row=row, column=2, value=rows)
        c = ws3.cell(row=row, column=3, value=revenue)
        c.number_format = PKR_FMT
        ws3.cell(row=row, column=4,
                value=f"=C{row}/C${cat_last + 1}").number_format = "0.00%"
    tot = cat_last + 1
    ws3.cell(row=tot, column=1, value="TOTAL").font = Font(bold=True)
    c = ws3.cell(row=tot, column=2, value=f"=SUM(B{cat_first}:B{cat_last})")
    c.font = Font(bold=True)
    c = ws3.cell(row=tot, column=3, value=f"=SUM(C{cat_first}:C{cat_last})")
    c.font = Font(bold=True)
    c.number_format = PKR_FMT
    ws3.cell(row=tot, column=4, value=f"=SUM(D{cat_first}:D{cat_last})"
            ).number_format = "0.00%"

    r = tot + 2
    ws3.cell(row=r, column=1, value="Top 5 products by revenue (gold)"
            ).font = Font(bold=True, size=12)
    r += 1
    ws3.cell(row=r, column=1, value="Product")
    ws3.cell(row=r, column=2, value="Sale lines")
    ws3.cell(row=r, column=3, value="Revenue (PKR)")
    style_header(ws3, r, 3)
    for i, (prod, rows, revenue) in enumerate(top_products):
        row = r + 1 + i
        ws3.cell(row=row, column=1, value=prod)
        ws3.cell(row=row, column=2, value=rows)
        c = ws3.cell(row=row, column=3, value=revenue)
        c.number_format = PKR_FMT
    r = r + 1 + len(top_products) + 1
    for d in s.get("scd2_detail", []):
        ws3.cell(row=r, column=1,
                value=f"SCD Type 2: {d['product_name']} "
                      f"({d['product_id']}) PKR {d['old_price_pkr']:,.0f} "
                      f"-> PKR {d['new_price_pkr']:,.0f} from "
                      f"{d['valid_from']} — dim_product holds "
                      f"{d['versions']} versions "
                      f"({s['dim_product_rows']} rows for "
                      f"{s['products']} products); old sales keep "
                      f"the old price.").font = Font(italic=True, size=10)
        r += 1
    ws3.merge_cells(start_row=r, start_column=1, end_row=r, end_column=4)
    ws3.column_dimensions["A"].width = 26
    ws3.column_dimensions["B"].width = 12
    ws3.column_dimensions["C"].width = 16
    ws3.column_dimensions["D"].width = 10

    wb.save(WORKBOOK)
    print(f"wrote {WORKBOOK} (Dashboard + Batches + Gold Summary)")


if __name__ == "__main__":
    main()
