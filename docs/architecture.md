# AtliQ Commerce — Architecture and Design Decisions

## Objective and architecture

AtliQ Commerce separates the live transactional workload from analytics. Azure SQL OLTP supports customer, product, order, order-item and payment writes. Heavy reporting is moved to a separate lakehouse path so analytics does not compete with the application database.

```mermaid
flowchart TD
    A[Azure SQL OLTP] --> B[ADF metadata-driven ingestion]
    C[Supplier + marketing CSVs] --> B
    D[Clickstream JSON Lines] --> B
    B --> E[ADLS Bronze - Parquet/raw files]
    E --> F[Databricks + Unity Catalog]
    F --> G[Silver Delta + dq_log]
    G --> H[dbt staging and Gold models]
    H --> I[Microsoft Fabric / Power BI]
```

Phase 2 is a separate Kafka/Structured Streaming speed lane in `Atliq_Phase2_Real_Time_Streaming/`; it does not replace the Phase 1 ADF → Bronze → Silver → dbt Gold batch path.

## Ingestion: ADF and watermarks

ADF reads `etl.control_table` and loops over source metadata. Customers and products are full loads; orders and payments are incremental on `updated_at`; order items are insert-only on `created_at`. Supplier-price and marketing CSVs are full file loads, and clickstream JSON is copied as raw files so malformed lines are not parsed in ADF.

The master pipeline captures `run_start_at` once. After a table's copy succeeds, its watermark should advance to that captured timestamp—not to a later end-of-run timestamp. Incremental Parquet batches use dated `ingest_date=yyyy-MM-dd` folders; a same-day retry replaces that date's folder. Bronze remains raw; parsing and business cleaning happen in Silver.

## Transformation: Databricks Silver

Databricks reads Bronze and writes governed Delta tables in Unity Catalog. Silver normalizes customer email/city values, flags `@atliq-test.com` accounts using `is_test`, standardizes product categories and order statuses, repairs the legacy `1900-01-01` order date using `created_at`, parses supplier currency/dates, cleans marketing channels while retaining negative corrections, and parses clickstream timestamps in ISO or epoch-millisecond form.

Malformed clickstream JSON is quarantined. Event/session processing removes duplicate events, records without sessions, bot sessions and events for unknown products. The notebook logs rule counts in `atliq.silver.dq_log` (`run_date`, `table_name`, `rule`, `rows_affected`). Incremental orders and payments use Delta MERGE with update-only-when-newer logic; order items are insert-only. On a quiet night, a missing/empty incremental partition should be skipped; permission and other unexpected errors should still fail the run.

The uploaded DQ extract is in `docs/evidence/01_silver_transformations.csv`. The observed 2026-11-21 counts and limitations are summarized in `data_quality_report.md`.

## Analytics: dbt Gold and business definitions

The root dbt project (`atliq_commerce_dbt`) builds five models: `dim_customer`, `dim_product`, `dim_date`, `fact_sales` and `fact_web_sessions`. The fact-sales grain is one row per order item; the customer dimension includes `first_order_date`; the date dimension is a generated calendar; and the web-session fact contains funnel-stage flags.

New versus returning customers must use `first_order_date`, not signup date. The guide's revenue definition excludes Cancelled orders from gross revenue and reports Returned revenue separately; Net Revenue = Gross Revenue − Returned Revenue.

## Nightly orchestration, idempotency and delivery

The intended nightly sequence is ADF Bronze ingestion → Databricks Silver transformations → dbt Gold build/tests. Idempotency relies on same-day Bronze folder replacement, Silver business-key MERGE and deterministic Gold rebuilds. The guide's test is to compare `COUNT(*)` and `SUM(gross_revenue)` after a full run and again after a second full run with no source changes between them.

The supplied before/after screenshots both show 23,047 fact rows and 39,735,000.0000 gross revenue. They show matching query outputs, but an ADF Monitor run ID/timestamp between the queries is not included. See `idempotency_results.md`; treat the comparison as provisional until the Monitor evidence is added. These values are not the guide's seed-only checkpoint results.

The target Fabric report has five visuals—monthly revenue, top products, top cities, new versus returning customers and the conversion funnel—with date and category slicers. The supplied Fabric screenshot currently shows data-fetch errors, so it is diagnostic evidence, not proof of a completed dashboard. The current GitHub Actions workflow performs offline dbt parsing; it does not prove a Databricks-connected `dbt build`.

## Status

This write-up documents the design and available artifacts, not blanket completion of all cloud milestones. ADF Monitor run details, full seed-period checkpoint comparison, successful Phase 1 dbt integration build, fully corroborated idempotency sequence and a working Fabric report should be attached before those items are marked complete.
