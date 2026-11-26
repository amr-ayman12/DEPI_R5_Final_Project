-- =====================================================================================
-- DATA WAREHOUSE - Star schema (database: feedback, schema: dw)
-- Mandatory "Data Modeling (PostgreSQL)" layer of the final architecture.
--
-- Grain of dw.fact_customer_feedback: ONE ROW PER CUSTOMER REVIEW THAT THE AI MODEL
-- SCORED SUCCESSFULLY (gold status = 'ok'). Failed inferences stay in the Gold
-- dead-letter dataset and are counted in mart.summary_processing.
-- Natural keys are unique, so reloads upsert instead of duplicating; surrogate keys are
-- stable across runs. Idempotent DDL.
-- =====================================================================================
CREATE SCHEMA IF NOT EXISTS dw;

CREATE TABLE IF NOT EXISTS dw.dim_category (
    category_key    SERIAL PRIMARY KEY,
    category_id     TEXT NOT NULL UNIQUE,        -- stable slug, e.g. 'cooking-food-wine'
    category_name   TEXT NOT NULL,               -- Amazon sub-category, e.g. 'Cooking, Food & Wine'
    parent_category TEXT NOT NULL                -- Amazon main_category, e.g. 'Magazine Subscriptions'
);

CREATE TABLE IF NOT EXISTS dw.dim_product (
    product_key     SERIAL PRIMARY KEY,
    product_id      TEXT NOT NULL UNIQUE,        -- Amazon parent_asin
    product_name    TEXT NOT NULL,               -- meta title
    brand           TEXT,                        -- meta store (publisher); NULL when unknown
    category_name   TEXT NOT NULL,
    average_rating  NUMERIC(3,2),                -- Amazon catalog rating (not this pipeline's)
    rating_number   INTEGER,
    price           NUMERIC(10,2)
);

CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key     INTEGER PRIMARY KEY,            -- YYYYMMDD
    full_date    DATE    NOT NULL UNIQUE,
    day          SMALLINT NOT NULL CHECK (day BETWEEN 1 AND 31),
    month        SMALLINT NOT NULL CHECK (month BETWEEN 1 AND 12),
    month_name   TEXT    NOT NULL,
    quarter      SMALLINT NOT NULL CHECK (quarter BETWEEN 1 AND 4),
    year         SMALLINT NOT NULL,
    day_of_week  SMALLINT NOT NULL CHECK (day_of_week BETWEEN 1 AND 7),   -- ISO: 1 = Monday
    day_name     TEXT    NOT NULL,
    is_weekend   BOOLEAN NOT NULL,
    year_month   TEXT    NOT NULL                -- 'YYYY-MM', sortable label
);

CREATE TABLE IF NOT EXISTS dw.dim_sentiment (
    sentiment_key   SMALLINT PRIMARY KEY,
    sentiment_label TEXT NOT NULL UNIQUE CHECK (sentiment_label IN ('negative', 'neutral', 'positive')),
    sort_order      SMALLINT NOT NULL
);
INSERT INTO dw.dim_sentiment (sentiment_key, sentiment_label, sort_order) VALUES
    (1, 'negative', 1), (2, 'neutral', 2), (3, 'positive', 3)
ON CONFLICT (sentiment_key) DO NOTHING;

CREATE TABLE IF NOT EXISTS dw.fact_customer_feedback (
    feedback_id       TEXT PRIMARY KEY,           -- degenerate dimension from Silver
    product_key       INTEGER  NOT NULL REFERENCES dw.dim_product (product_key),
    date_key          INTEGER  NOT NULL REFERENCES dw.dim_date (date_key),        -- review date
    category_key      INTEGER  NOT NULL REFERENCES dw.dim_category (category_key),
    sentiment_key     SMALLINT NOT NULL REFERENCES dw.dim_sentiment (sentiment_key),
    source            TEXT     NOT NULL CHECK (source IN ('csv', 'api', 'jdbc')),
    source_record_id  TEXT     NOT NULL,
    rating            SMALLINT NOT NULL CHECK (rating BETWEEN 1 AND 5),
    confidence        DOUBLE PRECISION NOT NULL CHECK (confidence BETWEEN 0 AND 1),
    prob_neg          DOUBLE PRECISION NOT NULL CHECK (prob_neg BETWEEN 0 AND 1),
    prob_neu          DOUBLE PRECISION NOT NULL CHECK (prob_neu BETWEEN 0 AND 1),
    prob_pos          DOUBLE PRECISION NOT NULL CHECK (prob_pos BETWEEN 0 AND 1),
    model_name        TEXT     NOT NULL,
    processed_at      TIMESTAMPTZ NOT NULL,
    batch_id          TEXT     NOT NULL,
    ingest_date       DATE     NOT NULL,
    verified_purchase BOOLEAN,
    helpful_vote      INTEGER,
    text_length       INTEGER,
    review_title      TEXT,
    review_text       TEXT,
    loaded_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS fact_cf_product_idx   ON dw.fact_customer_feedback (product_key);
CREATE INDEX IF NOT EXISTS fact_cf_date_idx      ON dw.fact_customer_feedback (date_key);
CREATE INDEX IF NOT EXISTS fact_cf_category_idx  ON dw.fact_customer_feedback (category_key);
CREATE INDEX IF NOT EXISTS fact_cf_sentiment_idx ON dw.fact_customer_feedback (sentiment_key);
CREATE INDEX IF NOT EXISTS fact_cf_batch_idx     ON dw.fact_customer_feedback (batch_id);

-- -------------------------------------------------------------------------------------
-- Convenience views (dashboard, DBeaver, Power BI).  CREATE OR REPLACE = idempotent.
-- -------------------------------------------------------------------------------------
CREATE OR REPLACE VIEW dw.v_feedback AS
SELECT f.feedback_id, d.full_date AS review_date, d.year, d.quarter, d.month, d.month_name, d.year_month,
       p.product_id, p.product_name, p.brand, c.category_name, c.parent_category,
       s.sentiment_label AS sentiment, f.rating, f.confidence, f.prob_neg, f.prob_neu, f.prob_pos,
       f.source, f.batch_id, f.ingest_date, f.processed_at, f.model_name,
       f.verified_purchase, f.helpful_vote, f.review_title, f.review_text
FROM dw.fact_customer_feedback f
JOIN dw.dim_date d      ON d.date_key = f.date_key
JOIN dw.dim_product p   ON p.product_key = f.product_key
JOIN dw.dim_category c  ON c.category_key = f.category_key
JOIN dw.dim_sentiment s ON s.sentiment_key = f.sentiment_key;
