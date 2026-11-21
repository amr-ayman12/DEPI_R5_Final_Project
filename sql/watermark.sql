-- Tracks what each ingestion run has read, per source and run date.
CREATE SCHEMA IF NOT EXISTS ingest;

CREATE TABLE IF NOT EXISTS ingest.watermark (
    source       TEXT        NOT NULL CHECK (source IN ('csv', 'api', 'jdbc')),
    run_date     DATE        NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,   -- read rows updated after this time
    window_end   TIMESTAMPTZ NOT NULL,   -- ... up to and including this time
    rows_read    INTEGER     NOT NULL DEFAULT 0,
    status       TEXT        NOT NULL CHECK (status IN ('success', 'failed')),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source, run_date)
);