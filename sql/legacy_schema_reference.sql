-- =====================================================================================
-- AI-Enhanced Customer Feedback Pipeline: database schema
-- Dataset: Amazon Reviews 2023, Magazine_Subscriptions
--   Magazine_Subscriptions.jsonl       71,497 lines (71,496 valid reviews + 1 malformed line)
--   meta_Magazine_Subscriptions.jsonl   3,391 products (every reviewed parent_asin is here)
--
-- Layers (medallion):
--   source  raw data as loaded from the JSONL files (the "database" ingestion source)
--   bronze  every record exactly as ingested, one row per source record
--   silver  validated, cleaned, de-duplicated reviews + the product dimension
--   gold    model output: sentiment, probabilities, dead-letter, optional LLM fields
--   dq      data-quality check results
--   mart    summaries by product, category, date and sentiment for the dashboard
--
-- Run on an empty PostgreSQL database (15+):
--   psql -U pipeline -d feedback -f database/schema.sql
-- Every statement uses IF NOT EXISTS, so running it twice changes nothing.
-- =====================================================================================

CREATE SCHEMA IF NOT EXISTS source;
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS dq;
CREATE SCHEMA IF NOT EXISTS mart;


-- =====================================================================================
-- SOURCE: the JSONL files loaded as they are. Types follow the JSON, nothing is cleaned.
-- =====================================================================================

-- One row per line of Magazine_Subscriptions.jsonl. The file has no review id, and 575 lines
-- repeat the same (user_id, asin, timestamp), so the id is the file line number: unique,
-- stable across reloads, and it keeps the duplicates visible for the cleaning step.
CREATE TABLE IF NOT EXISTS source.reviews (
    review_id         TEXT PRIMARY KEY,      -- 'MS-' || line number, e.g. MS-000042
    rating            NUMERIC(2,1),          -- 1.0 .. 5.0 in the file
    title             TEXT,
    text              TEXT,                  -- 7,302 reviews contain <br /> HTML
    images            JSONB,
    asin              TEXT,
    parent_asin       TEXT,
    user_id           TEXT,
    timestamp_ms      BIGINT,                -- "timestamp": Unix epoch in milliseconds
    helpful_vote      INTEGER,
    verified_purchase BOOLEAN,
    raw_line          TEXT,                  -- the original line; the only content of a malformed line
    loaded_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS source_reviews_parent_asin_idx ON source.reviews (parent_asin);

-- One row per line of meta_Magazine_Subscriptions.jsonl.
CREATE TABLE IF NOT EXISTS source.products (
    parent_asin     TEXT PRIMARY KEY,
    main_category   TEXT,                    -- 'Magazine Subscriptions' (3,390) or 'Books' (1)
    title           TEXT,
    subtitle        TEXT,
    author          TEXT,
    average_rating  NUMERIC(2,1),
    rating_number   INTEGER,
    features        JSONB,
    description     JSONB,
    price           NUMERIC(10,2),
    images          JSONB,
    videos          JSONB,
    store           TEXT,                    -- the publisher, e.g. 'Hearst Magazines'
    categories      JSONB,
    details         JSONB,
    bought_together JSONB,
    loaded_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);


-- =====================================================================================
-- BRONZE: every record exactly as ingested, from any of the three ingestion paths.
-- =====================================================================================
CREATE TABLE IF NOT EXISTS bronze.feedback_raw (
    source           TEXT        NOT NULL CHECK (source IN ('csv', 'api', 'jdbc')),
    source_record_id TEXT        NOT NULL,   -- source.reviews.review_id
    raw_payload      JSONB,                  -- the record untouched; NULL when the line is not valid JSON
    raw_text         TEXT,                   -- kept for lines that do not parse
    ingested_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    batch_id         TEXT        NOT NULL,   -- b<YYYYMMDD>
    ingest_date      DATE        NOT NULL,
    PRIMARY KEY (source, source_record_id),
    CHECK (raw_payload IS NOT NULL OR raw_text IS NOT NULL)
);
CREATE INDEX IF NOT EXISTS feedback_raw_ingest_date_idx ON bronze.feedback_raw (ingest_date);


-- =====================================================================================
-- SILVER: clean data. Reconciliation per batch: raw = clean + rejected + duplicates.
-- =====================================================================================

-- Product dimension, from the meta file.
CREATE TABLE IF NOT EXISTS silver.products (
    product_id     TEXT PRIMARY KEY,         -- parent_asin
    product_title  TEXT NOT NULL,
    category       TEXT NOT NULL,            -- main_category
    store          TEXT,                     -- publisher; NULL for 177 products
    average_rating NUMERIC(2,1),
    rating_number  INTEGER,
    price          NUMERIC(10,2)
);
CREATE INDEX IF NOT EXISTS products_store_idx ON silver.products (store);

CREATE TABLE IF NOT EXISTS silver.feedback_clean (
    feedback_id       TEXT     PRIMARY KEY,  -- sha256(product_id | user_id | text_hash)
    source            TEXT     NOT NULL,
    source_record_id  TEXT     NOT NULL,     -- the bronze row this review was kept from
    product_id        TEXT     NOT NULL REFERENCES silver.products (product_id),
    user_id           TEXT     NOT NULL,
    review_date       DATE     NOT NULL,     -- from timestamp_ms, UTC
    rating            SMALLINT NOT NULL CHECK (rating BETWEEN 1 AND 5),
    review_title      TEXT,
    text_clean        TEXT     NOT NULL CHECK (length(text_clean) > 0),
    text_hash         TEXT     NOT NULL,     -- sha256(lower(text_clean))
    verified_purchase BOOLEAN,
    helpful_vote      INTEGER  CHECK (helpful_vote >= 0),
    batch_id          TEXT     NOT NULL,
    FOREIGN KEY (source, source_record_id) REFERENCES bronze.feedback_raw (source, source_record_id)
);
CREATE INDEX IF NOT EXISTS feedback_clean_product_idx ON silver.feedback_clean (product_id);
CREATE INDEX IF NOT EXISTS feedback_clean_date_idx ON silver.feedback_clean (review_date);
CREATE INDEX IF NOT EXISTS feedback_clean_batch_idx ON silver.feedback_clean (batch_id);

-- Bronze rows that failed validation, with the first rule they broke.
CREATE TABLE IF NOT EXISTS silver.feedback_rejected (
    source           TEXT NOT NULL,
    source_record_id TEXT NOT NULL,
    reason           TEXT NOT NULL CHECK (reason IN (
                         'malformed_record', 'missing_id', 'missing_product', 'unknown_product',
                         'empty_text', 'bad_date', 'future_date', 'bad_rating')),
    batch_id         TEXT NOT NULL,
    PRIMARY KEY (source, source_record_id),
    FOREIGN KEY (source, source_record_id) REFERENCES bronze.feedback_raw (source, source_record_id)
);


-- =====================================================================================
-- GOLD: Hugging Face model output (cardiffnlp/twitter-roberta-base-sentiment-latest).
-- =====================================================================================

-- 1 : 1 with silver.feedback_clean. A failed row keeps NULL scores.
CREATE TABLE IF NOT EXISTS gold.feedback_enriched (
    feedback_id  TEXT             PRIMARY KEY REFERENCES silver.feedback_clean (feedback_id),
    sentiment    TEXT             CHECK (sentiment IN ('negative', 'neutral', 'positive')),
    confidence   DOUBLE PRECISION CHECK (confidence BETWEEN 0 AND 1),
    prob_neg     DOUBLE PRECISION CHECK (prob_neg BETWEEN 0 AND 1),
    prob_neu     DOUBLE PRECISION CHECK (prob_neu BETWEEN 0 AND 1),   -- 0 with the 2-class fallback model
    prob_pos     DOUBLE PRECISION CHECK (prob_pos BETWEEN 0 AND 1),
    model_name   TEXT             NOT NULL,
    processed_at TIMESTAMPTZ      NOT NULL DEFAULT now(),
    status       TEXT             NOT NULL CHECK (status IN ('ok', 'failed')),
    batch_id     TEXT             NOT NULL,
    CHECK (status = 'failed' OR (sentiment IS NOT NULL AND confidence IS NOT NULL
                                 AND prob_neg IS NOT NULL AND prob_neu IS NOT NULL
                                 AND prob_pos IS NOT NULL)),
    CHECK (status = 'ok' OR sentiment IS NULL)
);
CREATE INDEX IF NOT EXISTS feedback_enriched_sentiment_idx ON gold.feedback_enriched (sentiment);

-- Dead-letter: exactly the feedback_enriched rows with status = 'failed'.
-- The retry job re-scores them up to 3 attempts; a recovered record leaves this table.
CREATE TABLE IF NOT EXISTS gold.inference_failures (
    feedback_id     TEXT        PRIMARY KEY REFERENCES gold.feedback_enriched (feedback_id),
    error_message   TEXT,
    attempts        INTEGER     NOT NULL DEFAULT 1 CHECK (attempts >= 1),
    last_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    batch_id        TEXT        NOT NULL
);

-- Optional LLM extraction (LangChain + Ollama), negative reviews only.
CREATE TABLE IF NOT EXISTS gold.llm_extraction (
    feedback_id      TEXT PRIMARY KEY REFERENCES gold.feedback_enriched (feedback_id),
    product          TEXT,
    issue_type       TEXT CHECK (issue_type IN ('delivery', 'quality', 'billing', 'support', 'other')),
    complaint        TEXT,
    requested_action TEXT CHECK (requested_action IN ('refund', 'replacement', 'info', 'none')),
    extracted_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);


-- =====================================================================================
-- DQ: one row per check, per layer, per pipeline run.
-- =====================================================================================
CREATE TABLE IF NOT EXISTS dq.check_results (
    run_id     TEXT        NOT NULL,
    stage      TEXT        NOT NULL CHECK (stage IN ('bronze', 'silver', 'gold')),
    check_name TEXT        NOT NULL,
    passed     BOOLEAN     NOT NULL,
    details    JSONB,                  -- the numbers behind the result
    checked_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, stage, check_name)
);


-- =====================================================================================
-- MART: summaries rebuilt from silver + gold (status = 'ok') on every run.
-- Almost every product has main_category 'Magazine Subscriptions', so the publisher
-- (store) is carried as a second grouping and gets its own mart.
-- =====================================================================================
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
    share          DOUBLE PRECISION,       -- of the category's reviews
    avg_rating     DOUBLE PRECISION,
    avg_confidence DOUBLE PRECISION,
    PRIMARY KEY (category, sentiment)
);
CREATE TABLE IF NOT EXISTS mart.summary_store (          -- publisher x sentiment
    store          TEXT NOT NULL,          -- 'Unknown' when the meta has no store
    sentiment      TEXT NOT NULL,
    reviews        BIGINT NOT NULL,
    share          DOUBLE PRECISION,
    avg_rating     DOUBLE PRECISION,
    PRIMARY KEY (store, sentiment)
);
CREATE TABLE IF NOT EXISTS mart.summary_date (           -- review month x category x sentiment
    review_month DATE NOT NULL,            -- reviews span 2001-10 .. 2023-08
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
    avg_confidence DOUBLE PRECISION
);
