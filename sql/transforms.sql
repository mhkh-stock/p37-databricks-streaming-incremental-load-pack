-- P37 — the incremental merge, as kept SQL (sql/transforms.sql).
-- src/merge.py executes these exact statements: it splits this file
-- on the `-- == STEP: name ==` markers and runs the merge_batch step
-- once per landing batch (in arrival order), then build_gold once.
-- Nothing here is documentation-only SQL: the pipeline runs it.
--
-- Rules, in the order they are applied per batch:
--   1. duplicates  — a sale_id already in silver is rejected with
--      reason 'duplicate' (first-seen wins; duplicates in this data
--      always arrive in a LATER batch than the original).
--   2. unknown products — a product_id with no catalogue row is
--      rejected with reason 'unknown_product' (quarantine).
--   3. late beyond watermark — a row arriving more than 3 days after
--      its sale_date is rejected with reason 'late_beyond_watermark'.
--      Rows up to 3 days late are APPLIED and flagged is_late = 1.
--   4. silver insert — first-seen clean rows, with the line total
--      recomputed as qty * unit_price_pkr (a wrong stated total is
--      corrected and flagged total_corrected = 1).
--   5. run log — one row per batch, counted from the tables above.
-- Gold is rebuilt from silver in one step (DELETE + INSERT), so
-- re-running the merge never double-counts a batch.

-- == STEP: merge_batch ==
-- Eligible = known product + known customer + valid qty/price +
-- sale_date inside [arrival-3d, arrival]. Anything else is
-- quarantined with its reason (never silently dropped in gold).
-- 1. duplicates: already in silver, OR a later copy of an eligible
--    row inside this same batch (first copy wins).
INSERT OR IGNORE INTO silver_rejected
    (sale_id, batch_id, reason, detail, product_id)
SELECT sale_id, :batch_id, 'duplicate',
       'sale_id already in silver or repeated in this batch (first-seen wins)',
       product_id
FROM bronze_sales b
WHERE batch_id = :batch_id
  AND (sale_id IN (SELECT sale_id FROM silver_sales)
       OR EXISTS (SELECT 1 FROM bronze_sales b2
                  WHERE b2.batch_id = b.batch_id
                    AND b2.sale_id = b.sale_id AND b2.rowid < b.rowid
                    AND b2.product_id IN (SELECT product_id FROM ref_product)
                    AND b2.customer_id IN (SELECT customer_id FROM ref_customer)
                    AND b2.qty > 0 AND b2.unit_price_pkr > 0
                    AND julianday(b2.arrival_date) - julianday(b2.sale_date)
                        BETWEEN 0 AND 3));

-- 2. quarantines (not already in silver, not a same-batch repeat):
-- unknown product / unknown customer / invalid values / future date /
-- late beyond the 3-day watermark. One reason per row, first match.
INSERT OR IGNORE INTO silver_rejected
    (sale_id, batch_id, reason, detail, product_id)
SELECT sale_id, :batch_id,
       CASE
         WHEN product_id NOT IN (SELECT product_id FROM ref_product)
           THEN 'unknown_product'
         WHEN customer_id NOT IN (SELECT customer_id FROM ref_customer)
           THEN 'unknown_customer'
         WHEN qty <= 0 OR unit_price_pkr <= 0 OR line_amount_pkr < 0
           THEN 'invalid_value'
         WHEN julianday(sale_date) IS NULL
              OR julianday(arrival_date) IS NULL
           THEN 'invalid_date'
         WHEN sale_date > arrival_date THEN 'future_dated'
         ELSE 'late_beyond_watermark' END,
       CASE
         WHEN product_id NOT IN (SELECT product_id FROM ref_product)
           THEN 'product_id has no row in the catalogue (ref_product)'
         WHEN customer_id NOT IN (SELECT customer_id FROM ref_customer)
           THEN 'customer_id has no row in the customer pool (ref_customer)'
         WHEN qty <= 0 OR unit_price_pkr <= 0 OR line_amount_pkr < 0
           THEN 'qty/price must be positive and amount non-negative'
         WHEN julianday(sale_date) IS NULL
              OR julianday(arrival_date) IS NULL
           THEN 'sale_date/arrival_date is not a valid ISO date'
         WHEN sale_date > arrival_date
           THEN 'sale_date is after the batch arrival date'
         ELSE 'arrived more than 3 days after the sale date' END,
       product_id
FROM bronze_sales b
WHERE batch_id = :batch_id
  AND sale_id NOT IN (SELECT sale_id FROM silver_sales)
  AND NOT EXISTS (SELECT 1 FROM bronze_sales b2
                  WHERE b2.batch_id = b.batch_id
                    AND b2.sale_id = b.sale_id AND b2.rowid < b.rowid
                    AND b2.product_id IN (SELECT product_id FROM ref_product)
                    AND b2.customer_id IN (SELECT customer_id FROM ref_customer)
                    AND b2.qty > 0 AND b2.unit_price_pkr > 0
                    AND julianday(b2.arrival_date) - julianday(b2.sale_date)
                        BETWEEN 0 AND 3)
  AND (product_id NOT IN (SELECT product_id FROM ref_product)
       OR customer_id NOT IN (SELECT customer_id FROM ref_customer)
       OR qty <= 0 OR unit_price_pkr <= 0 OR line_amount_pkr < 0
       OR julianday(sale_date) IS NULL OR julianday(arrival_date) IS NULL
       OR julianday(arrival_date) - julianday(sale_date) NOT BETWEEN 0 AND 3);

-- 3. silver: first-seen eligible rows only, totals recomputed
INSERT OR IGNORE INTO silver_sales
    (sale_id, sale_date, order_id, customer_id, product_id, qty,
     unit_price_pkr, line_amount_pkr, batch_id, is_late, late_days,
     total_corrected, stated_amount_pkr)
SELECT sale_id, sale_date, order_id, customer_id, product_id, qty,
       unit_price_pkr, qty * unit_price_pkr, batch_id,
       CASE WHEN arrival_date > sale_date THEN 1 ELSE 0 END,
       CAST(julianday(arrival_date) - julianday(sale_date) AS INTEGER),
       CASE WHEN line_amount_pkr <> qty * unit_price_pkr THEN 1 ELSE 0 END,
       CASE WHEN line_amount_pkr <> qty * unit_price_pkr
            THEN line_amount_pkr ELSE NULL END
FROM bronze_sales b
WHERE batch_id = :batch_id
  AND sale_id NOT IN (SELECT sale_id FROM silver_sales)
  AND product_id IN (SELECT product_id FROM ref_product)
  AND customer_id IN (SELECT customer_id FROM ref_customer)
  AND qty > 0 AND unit_price_pkr > 0 AND line_amount_pkr >= 0
  AND julianday(arrival_date) - julianday(sale_date) BETWEEN 0 AND 3
  AND rowid = (SELECT MIN(b2.rowid) FROM bronze_sales b2
               WHERE b2.batch_id = b.batch_id AND b2.sale_id = b.sale_id
                 AND b2.product_id IN (SELECT product_id FROM ref_product)
                 AND b2.customer_id IN (SELECT customer_id FROM ref_customer)
                 AND b2.qty > 0 AND b2.unit_price_pkr > 0
                 AND julianday(b2.arrival_date) - julianday(b2.sale_date)
                     BETWEEN 0 AND 3);

-- 4. per-batch run log. duplicates_dropped / quarantined count ROWS
-- (landed - kept split by reason class), so landed = kept +
-- duplicates + quarantined always, even with repeated copies.
INSERT OR REPLACE INTO silver_run_log
    (batch_id, file_name, arrival_date, rows_landed, rows_new,
     duplicates_dropped, late_applied, totals_corrected, quarantined)
SELECT :batch_id,
       COALESCE((SELECT file_name FROM bronze_sales
                   WHERE batch_id = :batch_id LIMIT 1),
                (SELECT file_name FROM ingest_state
                   WHERE batch_id = :batch_id LIMIT 1)),
       COALESCE((SELECT arrival_date FROM bronze_sales
                   WHERE batch_id = :batch_id LIMIT 1),
                (SELECT substr(file_name, 10, 10) FROM ingest_state
                   WHERE batch_id = :batch_id LIMIT 1)),
       (SELECT COUNT(*) FROM bronze_sales WHERE batch_id = :batch_id),
       (SELECT COUNT(*) FROM silver_sales WHERE batch_id = :batch_id),
       (SELECT COUNT(*) FROM bronze_sales b WHERE batch_id = :batch_id
          AND (b.sale_id IN (SELECT sale_id FROM silver_sales
                               WHERE batch_id <> :batch_id)
               OR EXISTS (SELECT 1 FROM bronze_sales b2
                          WHERE b2.batch_id = b.batch_id
                            AND b2.sale_id = b.sale_id
                            AND b2.rowid < b.rowid
                            AND b2.product_id IN
                                (SELECT product_id FROM ref_product)
                            AND b2.customer_id IN
                                (SELECT customer_id FROM ref_customer)
                            AND b2.qty > 0 AND b2.unit_price_pkr > 0
                            AND julianday(b2.arrival_date)
                                - julianday(b2.sale_date) BETWEEN 0 AND 3))),
       (SELECT COUNT(*) FROM silver_sales
         WHERE batch_id = :batch_id AND is_late = 1),
       (SELECT COUNT(*) FROM silver_sales
         WHERE batch_id = :batch_id AND total_corrected = 1),
       (SELECT COUNT(*) FROM bronze_sales WHERE batch_id = :batch_id)
       - (SELECT COUNT(*) FROM silver_sales WHERE batch_id = :batch_id)
       - (SELECT COUNT(*) FROM bronze_sales b WHERE batch_id = :batch_id
            AND (b.sale_id IN (SELECT sale_id FROM silver_sales
                                 WHERE batch_id <> :batch_id)
                 OR EXISTS (SELECT 1 FROM bronze_sales b2
                            WHERE b2.batch_id = b.batch_id
                              AND b2.sale_id = b.sale_id
                              AND b2.rowid < b.rowid
                              AND b2.product_id IN
                                  (SELECT product_id FROM ref_product)
                              AND b2.customer_id IN
                                  (SELECT customer_id FROM ref_customer)
                              AND b2.qty > 0 AND b2.unit_price_pkr > 0
                              AND julianday(b2.arrival_date)
                                  - julianday(b2.sale_date) BETWEEN 0 AND 3)));

-- == STEP: build_gold ==
-- Dimensions first (rebuilt from silver + the reference tables, so a
-- re-run never leaves stale gold behind), then the fact.
DELETE FROM fact_sales;
DELETE FROM dim_product;
DELETE FROM dim_customer;
DELETE FROM dim_date;

-- dim_product, SCD Type 2: one version per product at its base price,
-- plus a second version for any product with a price change.
INSERT INTO dim_product
    (product_id, product_name, category, unit_price_pkr,
     valid_from, valid_to, is_current)
SELECT product_id, product_name, category, base_price_pkr,
       COALESCE((SELECT MIN(sale_date) FROM silver_sales),
                '1900-01-01'),
       CASE WHEN price_change_date IS NOT NULL
            THEN date(price_change_date, '-1 day') ELSE NULL END,
       CASE WHEN price_change_date IS NOT NULL THEN 0 ELSE 1 END
FROM ref_product;

INSERT INTO dim_product
    (product_id, product_name, category, unit_price_pkr,
     valid_from, valid_to, is_current)
SELECT product_id, product_name, category, new_price_pkr,
       price_change_date, NULL, 1
FROM ref_product
WHERE price_change_date IS NOT NULL;

INSERT INTO dim_customer
    (customer_id, customer_name, area, city)
SELECT customer_id, customer_name, area, city FROM ref_customer;

INSERT INTO dim_date (date_key, day_name, month)
SELECT DISTINCT sale_date,
       CASE CAST(strftime('%w', sale_date) AS INTEGER)
           WHEN 0 THEN 'Sunday' WHEN 1 THEN 'Monday'
           WHEN 2 THEN 'Tuesday' WHEN 3 THEN 'Wednesday'
           WHEN 4 THEN 'Thursday' WHEN 5 THEN 'Friday'
           ELSE 'Saturday' END,
       CAST(strftime('%m', sale_date) AS INTEGER)
FROM silver_sales;

-- fact_sales: one row per clean sale line, joined to the product
-- version in effect on its sale date (the SCD2 join).
INSERT INTO fact_sales
    (sale_id, date_key, product_key, customer_key, order_id, qty,
     unit_price_pkr, line_amount_pkr, batch_id, is_late)
SELECT s.sale_id, s.sale_date, dp.product_key, dc.customer_key,
       s.order_id, s.qty, s.unit_price_pkr, s.line_amount_pkr,
       s.batch_id, s.is_late
FROM silver_sales s
JOIN dim_product dp
  ON dp.product_id = s.product_id
 AND s.sale_date >= dp.valid_from
 AND (dp.valid_to IS NULL OR s.sale_date <= dp.valid_to)
JOIN dim_customer dc ON dc.customer_id = s.customer_id;

-- == STEP: reconcile ==
-- Kept queries: gold must agree with silver exactly (same rows, same
-- revenue), and no fact row may point at a missing dimension.
SELECT 'gold_rows' AS metric, COUNT(*) AS value FROM fact_sales;
SELECT 'silver_rows' AS metric, COUNT(*) AS value FROM silver_sales;
SELECT 'gold_revenue_pkr' AS metric, SUM(line_amount_pkr) AS value
FROM fact_sales;
SELECT 'silver_revenue_pkr' AS metric, SUM(line_amount_pkr) AS value
FROM silver_sales;
SELECT 'orphan_fact_rows' AS metric, COUNT(*) AS value
FROM fact_sales f
LEFT JOIN dim_product dp ON dp.product_key = f.product_key
LEFT JOIN dim_customer dc ON dc.customer_key = f.customer_key
LEFT JOIN dim_date dd ON dd.date_key = f.date_key
WHERE dp.product_key IS NULL
   OR dc.customer_key IS NULL
   OR dd.date_key IS NULL;
SELECT 'fact_price_mismatch' AS metric, COUNT(*) AS value
FROM fact_sales f
JOIN dim_product dp ON dp.product_key = f.product_key
WHERE f.unit_price_pkr <> dp.unit_price_pkr;
