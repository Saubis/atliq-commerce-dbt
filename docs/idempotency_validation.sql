-- M5 proof: execute after a successful full nightly run.
-- Run the full nightly chain a second time WITHOUT running the simulator.
-- Execute the same query again. fact_rows and total_gross_revenue must match.
SELECT
    COUNT(*) AS fact_rows,
    SUM(gross_revenue) AS total_gross_revenue
FROM atliq.gold.fact_sales;
