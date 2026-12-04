-- Run in Databricks SQL against catalog atliq, schema streaming.

-- 1. Raw Bronze records (includes deliberately malformed and duplicate rows).
SELECT COUNT(*) AS bronze_records
FROM atliq.streaming.bronze_order_events;

-- 2. Silver event counts by type.
SELECT event_type, COUNT(*) AS event_count
FROM atliq.streaming.silver_order_events
GROUP BY event_type
ORDER BY event_type;

-- 3. Event de-duplication check (should return zero rows).
SELECT event_id, event_ts, COUNT(*) AS copies
FROM atliq.streaming.silver_order_events
GROUP BY event_id, event_ts
HAVING COUNT(*) > 1;

-- 4. Confirm required Silver fields were validated (should return zero).
SELECT COUNT(*) AS invalid_silver_records
FROM atliq.streaming.silver_order_events
WHERE event_id IS NULL OR event_ts IS NULL OR order_amount IS NULL;

-- 5. Recent Gold revenue windows.
SELECT *
FROM atliq.streaming.gold_revenue_5min
ORDER BY window_start DESC
LIMIT 20;

-- 6. Daily summary created by Airflow.
SELECT *
FROM atliq.streaming.gold_daily_summary
ORDER BY event_date DESC;
