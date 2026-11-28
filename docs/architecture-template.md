# Architecture and design decisions

## Why OLTP and OLAP are separated

Describe why user-facing transactional workloads remain in Azure SQL while analytical workloads are served from the lakehouse/Gold model. Explain the performance and workload-isolation benefit in terms of this AtliQ implementation.

## How the nightly sync works

Document the actual order:
1. ADF captures `run_start_at` once.
2. Lookup reads `etl.control_table`.
3. Full and incremental branches copy into Bronze; incremental paths use a dated `ingest_date=` folder.
4. Each source watermark advances to the captured run-start timestamp only after its copy succeeds.
5. Databricks receives the same `run_date`, cleans data, overwrites full tables and MERGEs incremental tables by business key.
6. dbt rebuilds/tests Gold.

## Quiet-night behaviour

Explain how the Silver notebook detects a missing/empty incremental batch and skips it cleanly. Distinguish no-new-data from permission or storage errors; the latter must fail the job.

## Idempotency proof

Add the two query outputs from a complete run and a second complete run with no simulator activity between them. Include exact values and timestamps in `docs/idempotency_proof.md` or a screenshot.

## Reliability and monitoring

Document the nightly alert destination, audit table columns, the `atliq.silver.dq_log` summary, and what action is taken if a stage fails.

## Known deviations

Explain any checkpoint difference. In this project, five historical status updates from `--update-existing` changed Delivered/Returned counts and shifted ₹20,887 between Returned and Net Revenue.
