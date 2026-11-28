# M5 nightly runbook

## Required execution order

1. ADF parent pipeline `PL_Atliq_Bronze_Ingestion` starts and captures `run_start_at` once.
2. ADF Lookup reads `etl.control_table`; ForEach executes full/incremental copy branches.
3. Each successful source load advances its watermark to the captured `run_start_at`, not a later timestamp.
4. After all Bronze copy branches succeed, invoke the Silver notebook/job and pass the exact same `run_date = formatDateTime(run_start_at, 'yyyy-MM-dd')` used in Bronze folder names.
5. After Silver succeeds, run `JOB_Atliq_Gold_Build` (or the dbt task in the same Databricks Workflow).
6. Configure an ADF/Databricks failure notification (email or webhook); a green upstream copy alone must not be treated as a green end-to-end run.
7. Schedule the parent orchestration once nightly, e.g. 01:00 in `Asia/Kolkata`.

## Quiet-night test

Run the full chain on a day when the simulator is not run. Incremental Bronze tables may have no files. Silver must detect a missing/empty batch and leave its existing target unchanged; permission and storage errors must still fail.

## Idempotency test

Run the complete chain, record `COUNT(*)` and `SUM(gross_revenue)` from `atliq.gold.fact_sales`, run the chain again without running the simulator, and repeat the query. Both values must match exactly. Save both outputs in `docs/idempotency_proof.md` and a screenshot.
