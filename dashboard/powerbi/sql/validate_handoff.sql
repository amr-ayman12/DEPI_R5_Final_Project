-- All violation counts must be zero before switching SourceMode to PostgreSQL.
SELECT 'duplicate_review_id' AS check_name, COUNT(*) AS violations
FROM (SELECT feedback_id FROM mart.bi_reviews GROUP BY feedback_id HAVING COUNT(*) > 1) x
UNION ALL
SELECT 'missing_product_reference', COUNT(*)
FROM mart.bi_reviews r LEFT JOIN mart.bi_products p USING (product_id) WHERE p.product_id IS NULL
UNION ALL
SELECT 'invalid_rating', COUNT(*) FROM mart.bi_reviews WHERE rating NOT BETWEEN 1 AND 5 OR rating IS NULL
UNION ALL
SELECT 'missing_date', COUNT(*) FROM mart.bi_reviews WHERE review_date IS NULL
UNION ALL
SELECT 'invalid_successful_prediction', COUNT(*) FROM mart.bi_reviews
WHERE status='ok' AND (sentiment NOT IN ('positive','neutral','negative') OR sentiment IS NULL OR confidence IS NULL OR confidence NOT BETWEEN 0 AND 1)
UNION ALL
SELECT 'negative_derived_duplicate_count', COUNT(*) FROM mart.bi_build_info WHERE duplicates < 0;

-- Reconcile these overall values with unfiltered Power BI cards.
SELECT COUNT(*) AS reviews, AVG(rating) AS average_rating,
       COUNT(DISTINCT product_id) AS reviewed_products,
       COUNT(*) FILTER (WHERE verified_purchase='Verified')::numeric / NULLIF(COUNT(*),0) AS verified_share,
       COUNT(*) FILTER (WHERE rating>=4)::numeric / NULLIF(COUNT(*),0) AS favorable_share,
       COUNT(*) FILTER (WHERE status='ok') AS scored_reviews
FROM mart.bi_reviews;

-- Product / publisher / date slicers must reconcile with this same review grain.
SELECT date_trunc('month',r.review_date)::date AS review_month,
       p.store, p.product_id, COUNT(*) AS reviews, AVG(r.rating) AS average_rating
FROM mart.bi_reviews r JOIN mart.bi_products p USING(product_id)
GROUP BY 1,2,3;
