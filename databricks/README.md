# Phase 1 — Azure Databricks Silver transformations

This folder documents the **Phase 1 batch** transformation stage. It is distinct from the Phase 2 Kafka notebook under `Atliq_Phase2_Real_Time_Streaming/`. Phase 1 reads ADF Bronze Parquet batches and CSV/JSON landing files, cleans them, and writes Delta tables to Unity Catalog `atliq.silver`.

## Target flow

```text
Azure Data Factory
  └── ADLS Gen2 / lakehouse / bronze (Parquet + raw clickstream JSON)
        └── Azure Databricks notebook / Workflow
              ├── Full overwrite: customers, products, supplier_price_list, marketing_spend
              ├── Incremental MERGE: orders, order_items, payments
              ├── Full rebuild: web_events + web_events_quarantine
              └── atliq.silver.dq_log
```

## Required workspace and storage setup

1. Use the Phase 1 Azure Databricks workspace attached to the Unity Catalog metastore containing the `atliq` catalog. Do not use the Phase 2 Free Edition `workspace.default` catalog for this batch pipeline.
2. Create an Azure Databricks Access Connector and grant its managed identity `Storage Blob Data Contributor` on the ADLS Gen2 storage account.
3. Create a Unity Catalog storage credential using that Access Connector.
4. Create an external location for `abfss://lakehouse@<storage_account>.dfs.core.windows.net/` using the storage credential.
5. Create the catalog and schemas if they do not already exist:

```sql
CREATE CATALOG IF NOT EXISTS atliq;
CREATE SCHEMA IF NOT EXISTS atliq.silver;
CREATE SCHEMA IF NOT EXISTS atliq.gold;
```

6. Ensure the notebook/job identity has the required catalog/schema privileges and read access to Bronze storage and write access to Silver managed tables.

## Bronze paths and notebook parameters

ADF must keep Bronze as Parquet (not Delta) and use these conventions:

```text
abfss://lakehouse@<storage_account>.dfs.core.windows.net/bronze/
  customers/                         # full snapshot
  products/                          # full snapshot
  orders/ingest_date=yyyy-MM-dd/     # incremental batch
  order_items/ingest_date=yyyy-MM-dd/
  payments/ingest_date=yyyy-MM-dd/
  supplier_price_list/               # full snapshot
  marketing_spend/                   # full snapshot
  clickstream/                       # raw JSON Lines copied unchanged
```

The notebook must accept the ADF run's `run_date` widget in `yyyy-MM-dd` format. The orchestration should pass the same date used in the incremental Bronze folder names. Capture `run_start_at` once in ADF and advance each source watermark to that captured value only after its copy succeeds.

## Transformation design

### Full-overwrite tables

- **Customers:** trim/proper-case and map cities; lowercase/trim emails; deduplicate by `customer_id`; add `is_test` for the `@atliq-test.com` domain. Do not delete QA customers in Silver.
- **Products:** trim and collapse repeated whitespace; normalize product names and map the six canonical categories; deduplicate by `product_id`.
- **Supplier price list:** parse amounts that may include `₹`, `Rs.` and thousands separators; parse `effective_date` formats `yyyy-MM-dd`, `dd/MM/yyyy`, and `dd-MMM-yyyy`; remove exact duplicate rows; ignore unknown products. dbt staging keeps the latest effective date per product.
- **Marketing spend:** normalize to the five canonical channels; parse click values with thousands separators; remove exact duplicates and rows with blank spend; retain negative spend correction rows.
- **Web events:** read raw JSON lines as text; quarantine unparseable records; deduplicate by `event_id`; parse ISO timestamps and epoch milliseconds; normalize event types; remove missing-session records, entire bot sessions (`bot`, `crawler`, `spider`, `python-requests`) and events for unknown products. Treat `utm_source` as optional and derive event date from `event_ts`, not the source filename.

### Incremental MERGE tables

- **Orders:** read only `orders/ingest_date=<run_date>/`; keep latest `updated_at` per `order_id`; map the five canonical statuses; replace legacy `1900-01-01` order dates with `created_at`; MERGE by `order_id`; update matched rows only when incoming `updated_at` is newer.
- **Payments:** keep latest source row per `payment_id` in the batch and MERGE by `payment_id`; update matched rows only when incoming `updated_at` is newer. Business retry duplicates remain in Silver and are resolved in dbt staging.
- **Order items:** deduplicate the batch by `order_item_id` and insert only missing keys. Line items are treated as insert-only.

Do not append incremental orders/payments/order items directly to Silver. The business-key MERGE plus newer-timestamp condition makes a retried batch converge instead of duplicating data.

## Quiet-night handling

For each incremental table, check whether that run's Bronze folder exists and contains Parquet files before calling `spark.read.parquet`. If no folder or no files exist, log that the batch is empty and leave the corresponding Silver table unchanged. Treat permission, authentication and other storage errors as failures; do not suppress them as an empty batch.

## Data-quality logging

Record each rule's rows affected in `atliq.silver.dq_log` with at least:

- `run_date`
- `table_name`
- `rule`
- `rows_affected`

Keep the DQ rules in reusable functions or a single notebook section so full-overwrite and incremental paths use the same normalization logic. Review the log after every run; unexpected increases may indicate a source-system change.

## How to run the Phase 1 notebook

1. Export the notebook from the Phase 1 Azure Databricks workspace as source (`.py`) or `.ipynb` and keep the exported file in this folder. Do not export or substitute the Phase 2 Free Edition streaming notebook here.
2. Attach the notebook to a Unity Catalog-compatible compute resource.
3. Confirm the `atliq` catalog, `silver`/`gold` schemas, storage credential and external location are available.
4. Confirm ADF completed Bronze for the supplied `run_date`.
5. Run the notebook with `run_date` set to exactly that Bronze partition date.
6. Verify the full-load tables were rebuilt, the three incremental tables were MERGEd, clickstream quarantine was written, and DQ rules were logged.
7. Export the Databricks Workflow/Job JSON or add a screenshot showing task order and the `run_date` parameter mapping. Remove secrets and sensitive workspace credentials before committing.

## Validation queries

Run these in a Phase 1 SQL warehouse after Silver completes:

```sql
-- Core Silver row counts
SELECT 'customers' AS table_name, COUNT(*) AS row_count FROM atliq.silver.customers
UNION ALL SELECT 'products', COUNT(*) FROM atliq.silver.products
UNION ALL SELECT 'orders', COUNT(*) FROM atliq.silver.orders
UNION ALL SELECT 'order_items', COUNT(*) FROM atliq.silver.order_items
UNION ALL SELECT 'payments', COUNT(*) FROM atliq.silver.payments;

-- DQ log by rule for the selected seed run
SELECT run_date, table_name, rule, SUM(rows_affected) AS rows_affected
FROM atliq.silver.dq_log
GROUP BY run_date, table_name, rule
ORDER BY run_date, table_name, rule;

-- Clickstream quarantine count
SELECT COUNT(*) AS quarantined_lines
FROM atliq.silver.web_events_quarantine;

-- Clean web event and session counts
SELECT COUNT(*) AS clean_events,
       COUNT(DISTINCT session_id) AS sessions
FROM atliq.silver.web_events;
```

Compare the seed period (through 31 August 2026) with the checkpoint table in the root README. Save the actual outputs and DQ counts in `docs/data_quality_report.md`; do not enter expected values as actual values.

## Execution evidence to add

- Exported Phase 1 Silver notebook source.
- Databricks Workflow/Job export or screenshot showing the notebook task and `run_date` parameter.
- Successful run screenshot.
- Silver table row-count output.
- `dq_log` summary and clickstream quarantine count.
- Explanation for any difference from the guide's seed checkpoints.

The Phase 1 guide recommends a full rebuild of clickstream/web events at this data size; incremental clickstream processing is optional scale-up work, not required for the base milestones.
