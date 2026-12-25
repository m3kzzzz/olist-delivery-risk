-- Run in psql after ingestion. All queries are read-only.
BEGIN READ ONLY;

SELECT 'orders' AS dataset, count(*) AS row_count, count(DISTINCT order_id) AS orders
FROM analytics.dashboard_orders
UNION ALL
SELECT 'items', count(*), count(DISTINCT order_id) FROM analytics.dashboard_items
UNION ALL
SELECT 'risk', count(*), count(DISTINCT order_id) FROM analytics.dashboard_risk;

-- All exception counts should be zero for the original exports.
SELECT 'order_id mismatch between raw and analytics' AS check_name, count(*) AS exceptions
FROM raw.olist_orders_dataset r FULL JOIN analytics.dashboard_orders a USING (order_id)
WHERE r.order_id IS NULL OR a.order_id IS NULL
UNION ALL
SELECT 'duplicate item keys', count(*) - count(DISTINCT (order_id, order_item_id))
FROM analytics.dashboard_items
UNION ALL
SELECT 'unmatched or inconsistent risk records', count(*)
FROM analytics.dashboard_risk r LEFT JOIN analytics.dashboard_orders a USING (order_id)
WHERE a.order_id IS NULL OR a.late_delivery IS DISTINCT FROM r.actual_late
   OR r.risk_score IS NULL OR r.risk_score NOT BETWEEN 0 AND 1
   OR r.actual_late IS NULL OR r.actual_late NOT IN (0, 1)
   OR r.predicted_late IS NULL OR r.predicted_late NOT IN (0, 1);

COMMIT;
