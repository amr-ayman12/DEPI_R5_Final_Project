-- BI handoff contract for the supplied database/schema.sql.
-- Review with the database owner; run after the team has created its schemas.
-- These views do not change any source, silver, gold, or mart summary tables.
-- Grain: one accepted review. Preserves reviews awaiting or failing inference.
CREATE OR REPLACE VIEW mart.bi_reviews AS
SELECT c.feedback_id, c.source_record_id, c.product_id, c.review_date,
       c.rating, c.review_title, c.text_clean,
       CASE WHEN c.verified_purchase IS TRUE THEN 'Verified' ELSE 'Unverified' END AS verified_purchase,
       c.helpful_vote,
       CASE WHEN c.rating >= 4 THEN 'Favorable (4-5)'
            WHEN c.rating = 3 THEN 'Mixed (3)' ELSE 'Unfavorable (1-2)' END AS rating_band,
       CASE WHEN g.status = 'ok' THEN g.sentiment ELSE 'Pending' END AS sentiment,
       CASE WHEN g.status = 'ok' THEN g.confidence END AS confidence,
       COALESCE(g.status, 'pending') AS status,
       COALESCE(g.model_name, 'Not processed') AS model_name,
       g.processed_at, c.batch_id
FROM silver.feedback_clean c
LEFT JOIN gold.feedback_enriched g ON g.feedback_id = c.feedback_id;

CREATE OR REPLACE VIEW mart.bi_products AS
SELECT product_id, product_title,
       product_title || ' [' || product_id || ']' AS product_label,
       category, COALESCE(NULLIF(BTRIM(store),''),'Unknown') AS store,
       average_rating, rating_number, price
FROM silver.products;

-- The most recently checked run, selected by its actual check timestamp.
CREATE OR REPLACE VIEW mart.bi_dq_checks AS
WITH latest_run AS (
    SELECT run_id FROM dq.check_results
    GROUP BY run_id ORDER BY MAX(checked_at) DESC, run_id DESC LIMIT 1
)
SELECT d.run_id, d.stage, d.check_name,
       CASE WHEN d.passed THEN 'Passed' ELSE 'Failed' END AS result,
       COALESCE(d.details::text,'') AS details, d.checked_at::text AS checked_at
FROM dq.check_results d JOIN latest_run r USING (run_id);

-- Dataset-wide counts. Duplicate count is derived from the schema's reconciliation
-- invariant; it is not an independently logged duplicate counter. A negative count
-- indicates inconsistent/incomplete team outputs and must be resolved before release.
CREATE OR REPLACE VIEW mart.bi_build_info AS
WITH b AS (SELECT COUNT(*) AS raw, MAX(ingested_at) AS built_at FROM bronze.feedback_raw),
     c AS (SELECT COUNT(*) AS accepted, MIN(review_date) AS first_date, MAX(review_date) AS last_date FROM silver.feedback_clean),
     r AS (SELECT COUNT(*) AS rejected FROM silver.feedback_rejected)
SELECT 'PIPELINE | POSTGRESQL'::text AS mode,
       b.raw, c.accepted, r.rejected,
       b.raw-c.accepted-r.rejected AS duplicates,
       c.first_date, c.last_date, b.built_at::text AS built_at
FROM b CROSS JOIN c CROSS JOIN r;

-- Grant SELECT on these four views to a BI read-only role using your team's
-- established permissions process. No credentials are stored in the PBIP.
