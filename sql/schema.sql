-- P37 — schema for Beas Traders (SAMPLE), Lahore.
-- SQLite simulation of a Databricks medallion + streaming pipeline:
--   landing CSVs -> bronze_sales (append-only, Auto Loader style)
--   -> silver_sales (deduped, corrected, watermarked) + silver_rejected
--   -> gold star schema (fact_sales + dim_product SCD2 + dim_customer
--      + dim_date).
--
-- GRAIN: one row of fact_sales = one clean sale line (one order, one
-- product, one day). The grain is stated here and never changes.
-- The .db file is built by src/stream_ingest.py + src/merge.py and is
-- NEVER committed (see .gitignore); it rebuilds from the scripts.
--
-- Watermark: a row whose sale_date is more than 3 days before the
-- batch it arrived in is late beyond the watermark and is rejected.
-- Rows up to 3 days late are applied and flagged is_late = 1.

CREATE TABLE IF NOT EXISTS bronze_sales (
    sale_id        TEXT NOT NULL,
    sale_date      TEXT NOT NULL,   -- ISO date the sale happened
    order_id       TEXT NOT NULL,
    customer_id    TEXT NOT NULL,
    product_id     TEXT NOT NULL,
    qty            INTEGER NOT NULL,
    unit_price_pkr REAL NOT NULL,
    line_amount_pkr REAL NOT NULL,  -- AS LANDED (may be wrong; silver recomputes)
    batch_id       TEXT NOT NULL,   -- batch_01 .. batch_06
    file_name      TEXT NOT NULL,   -- landing file this row came from
    arrival_date   TEXT NOT NULL,   -- the batch's date (the "stream" time)
    arrival_ts     TEXT NOT NULL,   -- deterministic arrival timestamp
    loaded_at      TEXT NOT NULL    -- when the ingest step ran
);
CREATE INDEX IF NOT EXISTS idx_bronze_sale_id ON bronze_sales (sale_id);
CREATE INDEX IF NOT EXISTS idx_bronze_batch ON bronze_sales (batch_id);

-- Auto Loader-style checkpoint: which landing files are already in bronze
CREATE TABLE IF NOT EXISTS ingest_state (
    file_name  TEXT PRIMARY KEY,
    batch_id   TEXT NOT NULL,
    rows_loaded INTEGER NOT NULL,
    loaded_at  TEXT NOT NULL
);

-- Reference data loaded from data/raw/ (the catalogue + retailer pool)
CREATE TABLE IF NOT EXISTS ref_product (
    product_id        TEXT PRIMARY KEY,
    product_name      TEXT NOT NULL,
    category          TEXT NOT NULL,
    base_price_pkr    REAL NOT NULL,
    price_change_date TEXT,
    new_price_pkr     REAL,
    current_price_pkr REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS ref_customer (
    customer_id   TEXT PRIMARY KEY,
    customer_name TEXT NOT NULL,
    area          TEXT NOT NULL,
    city          TEXT NOT NULL,
    signup_date   TEXT NOT NULL
);

-- Silver: one row per clean sale line. A sale_id appears at most once
-- (first-seen wins); line_amount_pkr is always qty * unit_price_pkr.
CREATE TABLE IF NOT EXISTS silver_sales (
    sale_id         TEXT PRIMARY KEY,
    sale_date       TEXT NOT NULL,
    order_id        TEXT NOT NULL,
    customer_id     TEXT NOT NULL,
    product_id      TEXT NOT NULL,
    qty             INTEGER NOT NULL,
    unit_price_pkr  REAL NOT NULL,
    line_amount_pkr REAL NOT NULL,
    batch_id        TEXT NOT NULL,   -- batch that FIRST delivered the row
    is_late         INTEGER NOT NULL DEFAULT 0,  -- arrived after sale_date
    late_days       INTEGER NOT NULL DEFAULT 0,
    total_corrected INTEGER NOT NULL DEFAULT 0,  -- stated total was wrong
    stated_amount_pkr REAL
);

-- Everything bronze delivered that silver refused, with the reason.
-- 'duplicate' = sale_id already in silver (first-seen wins).
-- 'unknown_product' = product_id has no catalogue row.
-- 'late_beyond_watermark' = arrived > 3 days after the sale date.
-- Also: 'unknown_customer', 'invalid_value', 'invalid_date',
-- 'future_dated' — every refused row carries one named reason.
CREATE TABLE IF NOT EXISTS silver_rejected (
    sale_id    TEXT NOT NULL,
    batch_id   TEXT NOT NULL,
    reason     TEXT NOT NULL,
    detail     TEXT,
    product_id TEXT,
    PRIMARY KEY (sale_id, batch_id, reason)
);

-- Per-batch run log: the streaming job's own record, one row per batch.
CREATE TABLE IF NOT EXISTS silver_run_log (
    batch_id           TEXT PRIMARY KEY,
    file_name          TEXT NOT NULL,
    arrival_date       TEXT NOT NULL,
    rows_landed        INTEGER NOT NULL,
    rows_new           INTEGER NOT NULL,  -- first-seen clean rows
    duplicates_dropped INTEGER NOT NULL,
    late_applied       INTEGER NOT NULL,  -- late rows applied (in watermark)
    totals_corrected   INTEGER NOT NULL,
    quarantined        INTEGER NOT NULL   -- unknown products rejected
);

-- ---- GOLD: star schema ----
CREATE TABLE IF NOT EXISTS dim_product (
    product_key    INTEGER PRIMARY KEY,  -- surrogate key
    product_id     TEXT NOT NULL,
    product_name   TEXT NOT NULL,
    category       TEXT NOT NULL,
    unit_price_pkr REAL NOT NULL,
    valid_from     TEXT NOT NULL,
    valid_to       TEXT,                 -- NULL = current version
    is_current     INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS dim_customer (
    customer_key  INTEGER PRIMARY KEY,
    customer_id   TEXT NOT NULL UNIQUE,
    customer_name TEXT NOT NULL,
    area          TEXT NOT NULL,
    city          TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS dim_date (
    date_key  TEXT PRIMARY KEY,  -- ISO date
    day_name  TEXT NOT NULL,
    month     INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS fact_sales (
    sale_key       INTEGER PRIMARY KEY,
    sale_id        TEXT NOT NULL UNIQUE,
    date_key       TEXT NOT NULL REFERENCES dim_date (date_key),
    product_key    INTEGER NOT NULL REFERENCES dim_product (product_key),
    customer_key   INTEGER NOT NULL REFERENCES dim_customer (customer_key),
    order_id       TEXT NOT NULL,
    qty            INTEGER NOT NULL,
    unit_price_pkr REAL NOT NULL,
    line_amount_pkr REAL NOT NULL,
    batch_id       TEXT NOT NULL,
    is_late        INTEGER NOT NULL DEFAULT 0
);
