-- =====================================================================================
-- ANALYTICS DATABASE (database: feedback) - data quality results + summary marts.
-- Bronze / Silver / Gold stay in Parquet (team plan); only DQ, the star schema and the
-- summaries live in PostgreSQL. Idempotent.
-- =====================================================================================
CREATE SCHEMA IF NOT EXISTS dq;
CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS stg;    -- staging tables for idempotent JDBC loads

-- One row per check, per stage, per pipeline run.
CREATE TABLE IF NOT EXISTS dq.check_results (
    run_id     TEXT        NOT NULL,
    stage      TEXT        NOT NULL CHECK (stage IN ('bronze', 'silver', 'gold', 'warehouse')),
    check_name TEXT        NOT NULL,
    passed     BOOLEAN     NOT NULL,
    details    JSONB,                  -- numbers behind the result, severity, threshold
    checked_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, stage, check_name)
);
-- upgrade path for databases created with the first version of the table
ALTER TABLE dq.check_results ADD COLUMN IF NOT EXISTS severity TEXT NOT NULL DEFAULT 'critical';
ALTER TABLE dq.check_results ADD COLUMN IF NOT EXISTS run_date DATE;
ALTER TABLE dq.check_results ADD COLUMN IF NOT EXISTS failed_records BIGINT;
CREATE INDEX IF NOT EXISTS check_results_checked_at_idx ON dq.check_results (checked_at);

-- Pipeline run log (one row per job execution), shown on the dashboards.
CREATE TABLE IF NOT EXISTS dq.pipeline_runs (
    run_id       TEXT        NOT NULL,
    job_name     TEXT        NOT NULL,
    run_date     DATE        NOT NULL,
    status       TEXT        NOT NULL CHECK (status IN ('success', 'failed')),
    rows_in      BIGINT,
    rows_out     BIGINT,
    duration_sec DOUBLE PRECISION,
    details      JSONB,
    finished_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, job_name)
);

-- -------------------------------------------------------------------------------------
-- MART: summaries rebuilt from Silver + Gold (status = 'ok') on every run (full refresh
-- inside one transaction, so a rerun never duplicates rows).
-- Dates: review_date (when the customer wrote the review) unless the name says otherwise.
-- -------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS mart.summary_product (        -- product x sentiment
    product_id     TEXT NOT NULL,
    product_title  TEXT,
    category       TEXT,
    store          TEXT,
    sentiment      TEXT NOT NULL,
    reviews        BIGINT NOT NULL,
    avg_rating     DOUBLE PRECISION,
    avg_confidence DOUBLE PRECISION,
    PRIMARY KEY (product_id, sentiment)
);
CREATE TABLE IF NOT EXISTS mart.summary_category (       -- category x sentiment
    category       TEXT NOT NULL,
    sentiment      TEXT NOT NULL,
    reviews        BIGINT NOT NULL,
    share          DOUBLE PRECISION,       -- of the category's scored reviews
    avg_rating     DOUBLE PRECISION,
    avg_confidence DOUBLE PRECISION,
    PRIMARY KEY (category, sentiment)
);
CREATE TABLE IF NOT EXISTS mart.summary_store (          -- publisher x sentiment
    store          TEXT NOT NULL,
    sentiment      TEXT NOT NULL,
    reviews        BIGINT NOT NULL,
    share          DOUBLE PRECISION,
    avg_rating     DOUBLE PRECISION,
    PRIMARY KEY (store, sentiment)
);
CREATE TABLE IF NOT EXISTS mart.summary_date (           -- review month x category x sentiment
    review_month DATE NOT NULL,
    category     TEXT NOT NULL,
    sentiment    TEXT NOT NULL,
    reviews      BIGINT NOT NULL,
    avg_rating   DOUBLE PRECISION,
    PRIMARY KEY (review_month, category, sentiment)
);
CREATE TABLE IF NOT EXISTS mart.summary_sentiment (      -- overall
    sentiment      TEXT PRIMARY KEY,
    reviews        BIGINT NOT NULL,
    share          DOUBLE PRECISION,
    avg_confidence DOUBLE PRECISION,
    avg_rating     DOUBLE PRECISION
);
ALTER TABLE mart.summary_sentiment ADD COLUMN IF NOT EXISTS avg_rating DOUBLE PRECISION;

-- KPIs per product (negative rate uses the product's scored reviews as denominator).
CREATE TABLE IF NOT EXISTS mart.product_kpis (
    product_id        TEXT PRIMARY KEY,
    product_title     TEXT,
    category          TEXT,
    store             TEXT,
    total_reviews     BIGINT NOT NULL,
    negative_reviews  BIGINT NOT NULL,
    neutral_reviews   BIGINT NOT NULL,
    positive_reviews  BIGINT NOT NULL,
    negative_rate     DOUBLE PRECISION NOT NULL,
    avg_rating        DOUBLE PRECISION,
    avg_confidence    DOUBLE PRECISION
);
-- KPIs per category ("complaint rate" = share of negative scored reviews).
CREATE TABLE IF NOT EXISTS mart.category_kpis (
    category          TEXT PRIMARY KEY,
    total_reviews     BIGINT NOT NULL,
    negative_reviews  BIGINT NOT NULL,
    neutral_reviews   BIGINT NOT NULL,
    positive_reviews  BIGINT NOT NULL,
    negative_rate     DOUBLE PRECISION NOT NULL,
    positive_rate     DOUBLE PRECISION NOT NULL,
    avg_rating        DOUBLE PRECISION,
    avg_confidence    DOUBLE PRECISION
);
-- Processing outcome per ingestion batch (uses ingest_date, not review_date).
CREATE TABLE IF NOT EXISTS mart.summary_processing (
    batch_id          TEXT PRIMARY KEY,
    ingest_date       DATE NOT NULL,
    silver_records    BIGINT NOT NULL,
    rejected_records  BIGINT NOT NULL,
    scored_ok         BIGINT NOT NULL,
    scored_failed     BIGINT NOT NULL,
    success_rate      DOUBLE PRECISION
);
-- Optional LLM extension output (copied from gold/llm_extraction Parquet).
CREATE TABLE IF NOT EXISTS mart.llm_extraction (
    feedback_id      TEXT PRIMARY KEY,
    product          TEXT,
    issue_type       TEXT,
    complaint        TEXT,
    requested_action TEXT,
    llm_model        TEXT,
    extracted_at     TIMESTAMPTZ,
    status           TEXT,
    batch_id         TEXT NOT NULL
);

-- Overall KPI row for cards.
CREATE TABLE IF NOT EXISTS mart.kpi_overview (
    id                INT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    total_reviews     BIGINT NOT NULL,
    positive_reviews  BIGINT NOT NULL,
    neutral_reviews   BIGINT NOT NULL,
    negative_reviews  BIGINT NOT NULL,
    positive_pct      DOUBLE PRECISION,
    neutral_pct       DOUBLE PRECISION,
    negative_pct      DOUBLE PRECISION,
    avg_rating        DOUBLE PRECISION,
    avg_confidence    DOUBLE PRECISION,
    failed_inference  BIGINT NOT NULL,
    refreshed_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
