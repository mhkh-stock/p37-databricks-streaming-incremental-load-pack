"""P37 — generate the SAMPLE landing files for Beas Traders, Lahore,
a fictional wholesale distributor (SAMPLE). Six simulated landing
files, one per "day" (Mon 2026-11-02 .. Sat 2026-11-07), ~584 sale
lines in total, plus the product catalogue and the retailer pool.

Planted defects (the contract src/checks.py verifies the pipeline
against — every one is meant to be caught and handled, not hidden):
  * 2 duplicate rows across batches: batch_04 repeats one batch_02
    row, batch_06 repeats one batch_03 row (same sale_id, same values)
  * 2 late-arriving rows: sale_date 2026-11-02, arriving in the
    batch_04 file dated 2026-11-05 — 3 days late, inside the 3-day
    watermark, so they must be APPLIED (flagged late), not dropped
  * 1 wrong total: one batch_03 row whose line_amount_pkr is not
    qty * unit_price_pkr — the merge must recompute it and flag it
  * 2 unknown products: PRD-99 in batch_02, PRD-98 in batch_05 —
    product_ids with no catalogue row; they must be QUARANTINED,
    never reach gold
  * 1 price change (SCD Type 2): Cooking Oil 5L (PRD-04)
    PKR 2,850 -> PKR 3,050 effective 2026-11-05. Sales before the
    change carry the old price, sales on/after it the new price.

Seed 37, deterministic: re-running regenerates byte-identical files.
Usage:  python3 src/generate_data.py
"""
import csv
import json
import random
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
LANDING = ROOT / "data" / "landing"
RAW = ROOT / "data" / "raw"
SEED = 37

# One landing file per day; the numbers are the file row counts
# (defect rows are part of these counts, not on top of them).
BATCHES = [
    ("batch_01", "2026-11-02", 95),
    ("batch_02", "2026-11-03", 102),
    ("batch_03", "2026-11-04", 88),
    ("batch_04", "2026-11-05", 97),
    ("batch_05", "2026-11-06", 104),
    ("batch_06", "2026-11-07", 98),
]
WATERMARK_DAYS = 3  # late rows arriving within 3 days are applied

# (product_id, name, category, base price PKR, qty range)
PRODUCTS = [
    ("PRD-01", "Basmati Rice 25kg", "Grains", 6800, (1, 4)),
    ("PRD-02", "Atta 20kg", "Grains", 2450, (1, 5)),
    ("PRD-03", "Sugar 50kg", "Grains", 7200, (1, 3)),
    ("PRD-04", "Cooking Oil 5L", "Oils & Ghee", 2850, (1, 6)),
    ("PRD-05", "Ghee 5kg", "Oils & Ghee", 3100, (1, 4)),
    ("PRD-06", "Tea 1kg", "Beverages", 1450, (1, 6)),
    ("PRD-07", "Milk Powder 1kg", "Beverages", 1650, (1, 4)),
    ("PRD-08", "Masoor Lentils 5kg", "Pulses & Spices", 1150, (1, 5)),
    ("PRD-09", "Chana Dal 5kg", "Pulses & Spices", 980, (1, 5)),
    ("PRD-10", "Red Chilli Powder 1kg", "Pulses & Spices", 1250, (1, 4)),
    ("PRD-11", "Laundry Soap Carton", "Household", 2200, (1, 3)),
    ("PRD-12", "Detergent Powder 5kg", "Household", 1850, (1, 4)),
    ("PRD-13", "Biscuits Carton 12pc", "Snacks", 1450, (1, 6)),
    ("PRD-14", "Dates 5kg", "Snacks", 3900, (1, 3)),
]

# ---- the SCD Type 2 price change (the contract) ----
# product_id -> (new price PKR, effective from ISO date)
PRICE_CHANGES = {
    "PRD-04": (3050, "2026-11-05"),  # Cooking Oil 5L 2,850 -> 3,050
}

FIRST_NAMES = ["Ahmed", "Bilal", "Usman", "Hassan", "Ali", "Imran",
               "Faisal", "Khalid", "Tariq", "Waqar", "Noman", "Shahid",
               "Zainab", "Fatima", "Ayesha", "Maryam", "Sana", "Hira"]
LAST_NAMES = ["Khan", "Malik", "Sheikh", "Butt", "Chaudhry", "Rana",
              "Awan", "Gujjar", "Rajput", "Ansari", "Qureshi", "Mughal"]
SHOP_TYPES = ["General Store", "Karyana Store", "Cash & Carry",
              "Super Store", "Mini Mart"]
AREAS = ["Gulberg", "Model Town", "DHA", "Iqbal Town", "Samanabad",
         "Faisal Town", "Johar Town", "Cantt", "Shadman", "Walled City",
         "Sheikhupura", "Kasur", "Gujranwala", "Raiwind"]

# Which rows carry the planted defects (indices into the batch's
# normal rows, before sale_ids are assigned).
DUP_SOURCE_BATCH_02 = 10   # copied into batch_04
DUP_SOURCE_BATCH_03 = 5    # copied into batch_06
WRONG_TOTAL_BATCH_03 = 20  # line_amount corrupted in batch_03
UNKNOWN_BATCH_02 = 40      # PRD-99 row in batch_02
UNKNOWN_BATCH_05 = 60      # PRD-98 row in batch_05


def price_on(product_id, base_price, sale_date):
    """The price in effect on a date: the new price from the change
    date onwards, the base price before it."""
    change = PRICE_CHANGES.get(product_id)
    if change and sale_date >= change[1]:
        return change[0]
    return base_price


def main():
    rng = random.Random(SEED)
    LANDING.mkdir(parents=True, exist_ok=True)
    RAW.mkdir(parents=True, exist_ok=True)

    # ---- retailer customers (40) ----
    customers = []
    for i in range(1, 41):
        customers.append({
            "customer_id": f"CUST-{i:03d}",
            "customer_name": f"{rng.choice(FIRST_NAMES)} "
                             f"{rng.choice(LAST_NAMES)} — "
                             f"{rng.choice(SHOP_TYPES)}",
            "area": rng.choice(AREAS),
            "city": "Lahore",
            "signup_date": date(2025, rng.randint(1, 12),
                                rng.randint(1, 28)).isoformat(),
        })

    # ---- landing files, one per batch ----
    sale_fields = ["sale_id", "sale_date", "order_id", "customer_id",
                   "product_id", "qty", "unit_price_pkr",
                   "line_amount_pkr"]
    sale_seq = 0
    dup_sources = {}   # batch name -> the row that later gets duplicated
    defects = {"duplicates": [], "late_rows": [], "wrong_total": None,
               "unknown_products": [], "price_change_scd2": None}
    batch_counts = {}
    all_rows = []

    for batch_name, batch_date, n_rows in BATCHES:
        # How many of this file's rows are EXTRA defect rows (appended
        # on top of the normal rows). The unknown-product rows and the
        # wrong total replace/corrupt a normal row in place, so they
        # add nothing; the duplicates and late rows are appended.
        n_defect = 0
        if batch_name == "batch_04":
            n_defect = 3   # 1 duplicate + 2 late rows
        elif batch_name == "batch_06":
            n_defect = 1   # 1 duplicate
        n_normal = n_rows - n_defect

        rows = []
        order_seq = 0
        for _ in range(n_normal):
            # ~1 in 3 orders has 2 lines; the rest have 1
            order_seq += 1
            order_id = f"ORD-{batch_date.replace('-', '')}-{order_seq:04d}"
            cust = rng.choice(customers)
            n_lines = 2 if rng.random() < 0.33 else 1
            for _ in range(n_lines):
                if len(rows) >= n_normal:
                    break
                pid, _name, _cat, base, (qlo, qhi) = rng.choice(PRODUCTS)
                qty = rng.randint(qlo, qhi)
                unit_price = price_on(pid, base, batch_date)
                rows.append({
                    "sale_id": None,  # assigned after defects are in
                    "sale_date": batch_date,
                    "order_id": order_id,
                    "customer_id": cust["customer_id"],
                    "product_id": pid,
                    "qty": qty,
                    "unit_price_pkr": unit_price,
                    "line_amount_pkr": round(qty * unit_price, 2),
                })

        # ---- planted defects for this batch ----
        if batch_name == "batch_02":
            # plant the unknown product (PRD-99) in place of a normal row
            rows[UNKNOWN_BATCH_02]["product_id"] = "PRD-99"
            rows[UNKNOWN_BATCH_02]["unit_price_pkr"] = 999
            rows[UNKNOWN_BATCH_02]["line_amount_pkr"] = round(
                rows[UNKNOWN_BATCH_02]["qty"] * 999, 2)
            defects["unknown_products"].append(
                {"product_id": "PRD-99", "batch": "batch_02"})
        if batch_name == "batch_03":
            bad = rows[WRONG_TOTAL_BATCH_03]
            bad["line_amount_pkr"] = round(
                bad["qty"] * bad["unit_price_pkr"] + 5000, 2)
            defects["wrong_total"] = {"batch": "batch_03",
                                      "sale_id": None,  # filled below
                                      "stated_pkr": bad["line_amount_pkr"],
                                      "correct_pkr": round(
                                          bad["qty"]
                                          * bad["unit_price_pkr"], 2)}
        if batch_name == "batch_04":
            # duplicate of a batch_02 row, byte-identical except it
            # lands in this later file
            dup = dict(dup_sources["batch_02"])
            rows.append(dup)
            defects["duplicates"].append(
                {"sale_id": dup["sale_id"], "first_seen_batch": "batch_02",
                 "repeated_in_batch": "batch_04"})
            # 2 late rows: sold 2026-11-02, arriving 2026-11-05
            for _ in range(2):
                pid, _n, _c, base, (qlo, qhi) = rng.choice(PRODUCTS)
                qty = rng.randint(qlo, qhi)
                unit_price = price_on(pid, base, "2026-11-02")
                rows.append({
                    "sale_id": None,
                    "sale_date": "2026-11-02",
                    "order_id": f"ORD-20261102-L{len(rows):03d}",
                    "customer_id": rng.choice(customers)["customer_id"],
                    "product_id": pid,
                    "qty": qty,
                    "unit_price_pkr": unit_price,
                    "line_amount_pkr": round(qty * unit_price, 2),
                })
        if batch_name == "batch_05":
            rows[UNKNOWN_BATCH_05]["product_id"] = "PRD-98"
            rows[UNKNOWN_BATCH_05]["unit_price_pkr"] = 1499
            rows[UNKNOWN_BATCH_05]["line_amount_pkr"] = round(
                rows[UNKNOWN_BATCH_05]["qty"] * 1499, 2)
            defects["unknown_products"].append(
                {"product_id": "PRD-98", "batch": "batch_05"})
        if batch_name == "batch_06":
            dup = dict(dup_sources["batch_03"])
            rows.append(dup)
            defects["duplicates"].append(
                {"sale_id": dup["sale_id"], "first_seen_batch": "batch_03",
                 "repeated_in_batch": "batch_06"})

        # assign sale_ids in file order; duplicates keep the original
        for r in rows:
            if r["sale_id"] is None:
                sale_seq += 1
                r["sale_id"] = f"BT-{sale_seq:04d}"
        # remember the rows later batches will duplicate — only AFTER
        # sale_ids exist, so the copy carries the original sale_id
        if batch_name == "batch_02":
            dup_sources["batch_02"] = dict(rows[DUP_SOURCE_BATCH_02])
        if batch_name == "batch_03":
            dup_sources["batch_03"] = dict(rows[DUP_SOURCE_BATCH_03])
        # fill the wrong-total sale_id now that it exists
        if batch_name == "batch_03":
            defects["wrong_total"]["sale_id"] = \
                rows[WRONG_TOTAL_BATCH_03]["sale_id"]
        # record the late rows' sale_ids
        if batch_name == "batch_04":
            late = [r for r in rows if r["sale_date"] == "2026-11-02"]
            defects["late_rows"] = [
                {"sale_id": r["sale_id"], "sale_date": "2026-11-02",
                 "arrived_in_batch": "batch_04",
                 "days_late": (date(2026, 11, 5)
                               - date(2026, 11, 2)).days}
                for r in late]

        assert len(rows) == n_rows, \
            f"{batch_name}: {len(rows)} rows, expected {n_rows}"
        fname = f"{batch_name}_{batch_date}_sales_SAMPLE.csv"
        with open(LANDING / fname, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=sale_fields)
            w.writeheader()
            w.writerows(rows)
        batch_counts[batch_name] = {"file": fname, "date": batch_date,
                                    "rows": n_rows}
        all_rows.extend(rows)

    # price-change contract entry
    pid, (new_price, eff) = next(iter(PRICE_CHANGES.items()))
    defects["price_change_scd2"] = {
        "product_id": pid,
        "product_name": next(p[1] for p in PRODUCTS if p[0] == pid),
        "old_price_pkr": next(p[3] for p in PRODUCTS if p[0] == pid),
        "new_price_pkr": new_price, "effective_from": eff}

    # ---- reference files: catalogue + customers ----
    products_rows = []
    for pid, name, cat, base, _qr in PRODUCTS:
        ch = PRICE_CHANGES.get(pid)
        products_rows.append({
            "product_id": pid, "product_name": name, "category": cat,
            "base_price_pkr": base,
            "price_change_date": ch[1] if ch else "",
            "new_price_pkr": ch[0] if ch else "",
            "current_price_pkr": ch[0] if ch else base,
        })
    with open(RAW / "products_SAMPLE.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(products_rows[0]))
        w.writeheader()
        w.writerows(products_rows)
    cust_fields = ["customer_id", "customer_name", "area", "city",
                   "signup_date"]
    with open(RAW / "customers_SAMPLE.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cust_fields)
        w.writeheader()
        w.writerows(customers)

    total_raw = len(all_rows)
    manifest = {
        "seed": SEED,
        "scenario": "Beas Traders — fictional wholesale distributor, "
                    "Lahore (SAMPLE)",
        "watermark_days": WATERMARK_DAYS,
        "batches": batch_counts,
        "counts": {
            "landing_rows_total": total_raw,
            "products": len(PRODUCTS),
            "customers": len(customers),
            "orders": len({r["order_id"] for r in all_rows}),
        },
        "planted_defects": defects,
    }
    with open(LANDING / "defects_manifest.json", "w") as f:
        json.dump(manifest, f, indent=2)
    with open(RAW / "data_manifest.json", "w") as f:
        json.dump(manifest, f, indent=2)

    print(f"landing rows: {total_raw} across {len(BATCHES)} batches")
    print("batches: " + "; ".join(
        f"{b} {c['rows']} rows" for b, c in batch_counts.items()))
    print(f"products: {len(PRODUCTS)} | customers: {len(customers)} | "
          f"orders: {manifest['counts']['orders']}")
    print("planted defects: 2 duplicates, 2 late rows (3 days, inside "
          "the 3-day watermark), 1 wrong total, 2 unknown products, "
          "1 price change (Cooking Oil 5L 2,850 -> 3,050 from "
          "2026-11-05)")


if __name__ == "__main__":
    main()
