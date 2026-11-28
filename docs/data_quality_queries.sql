-- Summarise the Silver DQ log. Add a WHERE clause for the seed run_date
-- so that multiple nightly runs are not accidentally combined.
SELECT
    run_date,
    table_name,
    rule,
    SUM(rows_affected) AS rows_affected
FROM atliq.silver.dq_log
-- WHERE run_date = '<seed-run-date>'
GROUP BY run_date, table_name, rule
ORDER BY run_date, table_name, rule;

-- Seed-period order statuses. The guide's seed period ends 2026-08-31.
SELECT status, COUNT(*) AS order_count
FROM atliq.silver.orders
WHERE order_date <= DATE'2026-08-31'
GROUP BY status
ORDER BY status;

-- Core Gold checkpoint totals.
SELECT
    COUNT(*) AS fact_sales_rows,
    SUM(CASE WHEN status <> 'Cancelled' THEN gross_revenue ELSE 0 END) AS gross_revenue_ex_cancelled,
    SUM(CASE WHEN status = 'Returned' THEN gross_revenue ELSE 0 END) AS returned_revenue,
    SUM(CASE WHEN status NOT IN ('Cancelled', 'Returned') THEN gross_revenue ELSE 0 END) AS net_revenue
FROM atliq.gold.fact_sales
WHERE order_date <= DATE'2026-08-31';

-- Inspect the exact Delta locations before creating Fabric OneLake shortcuts.
DESCRIBE DETAIL atliq.gold.fact_sales;
DESCRIBE DETAIL atliq.gold.dim_customer;
DESCRIBE DETAIL atliq.gold.dim_product;
DESCRIBE DETAIL atliq.gold.dim_date;
DESCRIBE DETAIL atliq.gold.fact_web_sessions;
