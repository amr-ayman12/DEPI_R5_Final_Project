-- =====================================================================================
-- SOURCE SYSTEM: "Customer Support Database" (database: source_db)
-- Kept in its own database so operational source data never mixes with the warehouse.
-- Table definitions are the team's originals from sql/legacy_schema_reference.sql.
-- Run against source_db. Idempotent (IF NOT EXISTS).
-- =====================================================================================
CREATE SCHEMA IF NOT EXISTS source;

-- One row per line of Magazine_Subscriptions.jsonl assigned to the DB source.
-- review_id = 'MS-' || line number: unique, stable across reloads.
CREATE TABLE IF NOT EXISTS source.reviews (
    review_id         TEXT PRIMARY KEY,
    rating            NUMERIC(2,1),
    title             TEXT,
    text              TEXT,
    images            JSONB,
    asin              TEXT,
    parent_asin       TEXT,
    user_id           TEXT,
    timestamp_ms      BIGINT,
    helpful_vote      INTEGER,
    verified_purchase BOOLEAN,
    raw_line          TEXT,                  -- the original line; the only content of a malformed line
    loaded_at         TIMESTAMPTZ NOT NULL DEFAULT now()   -- watermark column for incremental reads
);
CREATE INDEX IF NOT EXISTS source_reviews_parent_asin_idx ON source.reviews (parent_asin);
CREATE INDEX IF NOT EXISTS source_reviews_loaded_at_idx ON source.reviews (loaded_at);
