# AtliQ Commerce — End-to-End Data Engineering Capstone

AtliQ Commerce is an end-to-end analytics engineering project. The Phase 1 batch lane separates the operational OLTP workload from analytical reporting. The independent Phase 2 streaming lane is maintained in [`Atliq_Phase2_Real_Time_Streaming/`](Atliq_Phase2_Real_Time_Streaming/README.md).

> **Status note:** This repository contains starter implementation assets and the Phase 2 project deliverables. Phase 1 should only be marked complete milestone-by-milestone after the execution evidence listed below has been committed. A checked-in SQL file or notebook is not, by itself, proof of a successful cloud run.

## Architecture

```text
Azure SQL OLTP + CSV + JSON clickstream
                 |
                 v
      Azure Data Factory (metadata-driven)
                 |
                 v
       ADLS Gen2 / lakehouse / Bronze
           (Parquet landing zone)
                 |
                 v
      Azure Databricks + Unity Catalog
       Silver: clean, validate, MERGE
                 |
                 v
             dbt Gold
   dim_customer, dim_product, dim_date,
   fact_sales, fact_web_sessions
                 |
                 v
       Microsoft Fabric / Power BI

GitHub: SQL, ADF exports, notebooks, dbt, CI and evidence
```

Phase 1 uses the `atliq.silver` and `atliq.gold` schemas. Phase 2 is a separate Kafka speed lane and must not be substituted for the Phase 1 batch pipeline or schemas.

## Project layout

```text
.
├── .github/workflows/ci.yml
├── sql/                       # OLTP DDL, seed scripts and ETL control table
├── scripts/                   # daily_order_simulator.py and .env.example
├── adf/                       # sanitized ADF factory/pipeline/dataset exports
├── databricks/                # Phase 1 Silver notebook and run documentation
├── models/
│   ├── staging/               # thin models over atliq.silver
│   └── gold/                  # dimensional and fact models
├── docs/                      # architecture, DQ, nightly and idempotency evidence
├── fabric/                    # Fabric implementation notes and dashboard evidence
└── Atliq_Phase2_Real_Time_Streaming/
                               # separate Phase 2 Kafka/streaming implementation
```

## Phase 1 data model and business rules

### OLTP source tables

The Azure SQL database is `atliq_commerce`, with five source tables: `customers`, `products`, `orders`, `order_items`, and `payments`. The supplied seed scripts must be run in this order:

1. `sql/01_schema_ddl.sql`
2. `sql/02_insert_customers.sql`
3. `sql/03_insert_products.sql`
4. `sql/04_insert_orders.sql`
5. `sql/05_insert_order_items.sql`
6. `sql/06_insert_payments.sql`
7. `sql/07_etl_control_table.sql`

The raw seed counts specified by the implementation guide are 1,008 customers, 60 products, 10,000 orders, 23,155 order items and 8,320 payments. `01_schema_ddl.sql` drops and recreates the source tables; run it only for an intentional initial build/rebuild after backing up any data you need to keep.

### Silver cleaning responsibilities

Databricks Silver should implement the source-system cleaning rules and record rows affected per rule in `atliq.silver.dq_log`:

- Normalize customer cities and emails; flag `@atliq-test.com` customers with `is_test` rather than deleting them.
- Normalize product names/categories and use the six canonical categories.
- Map order status to `Placed`, `Shipped`, `Delivered`, `Cancelled` or `Returned`; replace the legacy `1900-01-01` order date using `created_at`.
- MERGE incremental orders and payments by business key, updating only when the incoming `updated_at` is newer. Insert order items by `order_item_id` without updating existing lines.
- Parse supplier currency/date formats, remove exact duplicates, exclude unknown products, and retain the latest effective price downstream.
- Normalize marketing channels, remove exact duplicate and blank-spend rows, and retain negative spend correction rows.
- Quarantine malformed clickstream JSON, deduplicate by `event_id`, parse ISO and epoch-millisecond timestamps, remove missing-session events, drop whole bot sessions and exclude events for unknown products.

### Gold model grain

| Model | Grain / purpose |
|---|---|
| `dim_customer` | One row per non-test customer; includes `first_order_date` |
| `dim_product` | One row per product, enriched with current supplier cost and unit margin |
| `dim_date` | One row per calendar day, extending to 31 December of next year |
| `fact_sales` | One row per order item (`order_item_id`) with quantity, item price, revenue and status |
| `fact_web_sessions` | One row per `session_id` with funnel-stage flags |

Use `first_order_date`, not `signup_date`, to classify new versus returning customers. Gross revenue excludes Cancelled orders; Returned revenue is reported separately; Net Revenue = Gross Revenue − Returned Revenue.

## Phase 1 checkpoint values

These are the seed-run targets from the supplied guide, not a claim that the current cloud environment has already produced them. Filter to the seed period through 31 August 2026 and compare the actual results with these values before using `--update-existing` in the simulator.

| Check | Expected result |
|---|---:|
| Clean customers | 1,000 across 10 cities |
| Products | 60 across 6 categories |
| Orders excluding test accounts | 9,961 |
| Order status counts | Placed 47; Shipped 102; Delivered 6,838; Cancelled 1,778; Returned 1,196 |
| `fact_sales` rows | 22,959 |
| Payments, one per paid order | 8,183 |
| Payment total | 32,424,661.00 |
| Gross revenue (excluding Cancelled) | 32,424,661.00 |
| Returned revenue | 4,574,944.00 |
| Net revenue | 27,849,717.00 |
| Current supplier costs | 60 rows; total 56,871.53 |
| Marketing | 3,037 rows; spend 8,920,850.16; 3,274,996 clicks |
| Clickstream | 426 quarantined lines; 93,436 clean events; 23,193 sessions |
| Funnel | 23,193 → 13,309 → 7,391 → 4,442 → 3,446 |

Record actual values and explain any differences in `docs/data_quality_report.md`. Simulator-driven status changes can legitimately alter status-specific seed counts and returned/net revenue; keep the seed checkpoint run separate from simulator tests.

## How to run dbt

The dbt project name and profile name in the current `dbt_project.yml` are both `atliq_commerce_dbt`. Install the Databricks adapter and set the following environment variables locally:

- `DATABRICKS_HOST`: Databricks workspace hostname **without** `https://`.
- `DATABRICKS_HTTP_PATH`: SQL Warehouse HTTP Path from Connection details.
- `DATABRICKS_TOKEN`: a current Databricks token; never place it in Git.

Create a local `profiles.yml` under `~/.dbt/` with a `dev` target using catalog `atliq` and schema `gold`. Keep this file out of Git. Then run from the repository root:

```bash
python -m pip install "dbt-databricks>=1.10,<2.0"
dbt debug --target dev
dbt build --target dev
```

The checked-in `dbt_project.yml` uses `{{ target.schema }}` in the Gold external `location_root`. The CI target therefore writes under the separate `ci` location instead of the production `gold` location.

## GitHub Actions CI configuration

The pull-request workflow is `.github/workflows/ci.yml`. Add these repository secrets under **Settings → Secrets and variables → Actions**:

- `DATABRICKS_HOST` — workspace hostname without `https://`.
- `DATABRICKS_HTTP_PATH` — SQL Warehouse HTTP Path.
- `DATABRICKS_TOKEN` — a newly generated token with permission to use the Phase 1 SQL Warehouse and read `atliq.silver`, create/write the `ci` schema and write to the CI external table location.

The workflow creates a temporary profile named `atliq_commerce_dbt` under the runner's home directory, runs `dbt debug`, and builds/tests against catalog `atliq`, schema `ci`. It does not store credentials in the repository. A green pull-request check is required before M7 can be marked complete.

## Milestone status and evidence

| Milestone | Completion evidence required | Status |
|---|---|---|
| M1 — OLTP | DDL and all six seed/control scripts; simulator run; raw row-count proof | In progress until seed scripts and execution evidence are present |
| M2 — Bronze / ADF | Sanitized generic ADF pipeline, datasets, linked services and trigger exports; successful monitor run | In progress; add the actual exports and run evidence |
| M3 — Silver | Exported notebook, cleaned tables, DQ log and checkpoint comparison | In progress; attach actual execution evidence |
| M4 — Gold / dbt | Complete staging and marts, passing tests and successful `dbt build` | In progress until build/test evidence is committed |
| M5 — Nightly sync | Scheduled ADF/Databricks/dbt chain, failure notification and two-run idempotency proof | Pending execution evidence |
| M6 — Fabric | Lakehouse shortcuts, semantic relationships, five visuals and date/category slicers | Blocked until eligible Fabric capacity is available |
| M7 — Reliability / CI | PR workflow green, audit table, DQ log review and failure alert | In progress until successful PR run and evidence |

## Phase 2 — separate streaming lane

The Phase 2 implementation is in [`Atliq_Phase2_Real_Time_Streaming/`](Atliq_Phase2_Real_Time_Streaming/README.md). It contains the Kafka producer, Databricks streaming notebook, Airflow DAG, Phase 2 write-up and screenshots. It uses its own streaming tables and workflow and does not replace Phase 1's ADF → Silver → dbt batch flow.

## Security and repository hygiene

Commit `.env.example`, sanitized JSON exports, code, documentation and non-sensitive screenshots. Never commit `.env`, `profiles.yml` containing credentials, Databricks tokens, SQL passwords, storage keys, Airflow local configuration or API secrets. If a credential is exposed, revoke/rotate it; deleting it in a later commit does not remove it from Git history.
