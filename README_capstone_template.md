# AtliQ Commerce — End-to-End Data Engineering Capstone

> Replace this template with `README.md` after checking the resource names, screenshots, pipeline status and actual validation results. Do not claim a milestone is complete until its evidence is committed.

## Project overview

AtliQ Commerce is an end-to-end batch analytics platform. Azure SQL is the OLTP source; Azure Data Factory ingests source changes into ADLS Gen2 Bronze; Databricks cleans and merges data into Unity Catalog Silver; dbt builds the Gold star schema and web-session funnel; Microsoft Fabric/Power BI presents the business report.

## Architecture

```text
Azure SQL OLTP + CSV + JSON clickstream
                 |
                 v
       Azure Data Factory (metadata-driven)
                 |
                 v
        ADLS Gen2 / lakehouse / bronze
                 |
                 v
       Databricks + Unity Catalog Silver
          (cleaning, DQ, Delta MERGE)
                 |
                 v
             dbt Gold
       (dimensions, fact_sales,
        fact_web_sessions, tests)
                 |
                 v
        Fabric / Power BI report

GitHub stores source, exported configuration, CI workflow and evidence.
```

## Azure resources

| Resource | Name / value |
|---|---|
| Resource group | `rg-atliq-capstone` |
| Azure Data Factory | `adf-atliq-commerce` |
| Azure SQL Server | `atliq-sql-27.database.windows.net` |
| Azure SQL database | `atliq_commerce` |
| ADLS Gen2 account | `atliqcapstonedlgen2` |
| ADLS filesystem | `lakehouse` |
| Databricks workspace | `adb-atliq-commerce` |
| Unity Catalog | `atliq` |
| Silver schema | `atliq.silver` |
| Gold schema | `atliq.gold` |
| dbt project | `atliq_gold` (repository root in the current local layout) |

Review these values before publishing. Never put server passwords, access tokens, storage keys, connection strings or `.env` files in this repository.

## Repository structure

```text
.
├── .github/workflows/ci.yml
├── sql/
│   ├── 01_schema_ddl.sql
│   ├── 07_etl_control_table.sql
│   └── ...                         # Add audit-table DDL and other project SQL
├── scripts/
│   ├── daily_order_simulator.py
│   ├── .env.example
│   └── requirements.txt
├── adf/
│   ├── pipelines/                  # Exported pipeline JSON (sanitized)
│   ├── datasets/                   # Exported dataset JSON (sanitized)
│   ├── linkedServices/             # Sanitized only; no credentials
│   └── triggers/                   # Trigger JSON or screenshots
├── databricks/
│   ├── notebooks/                  # Exported Silver notebook source
│   └── jobs/                       # Job/workflow configuration or screenshots
├── models/                         # dbt staging and Gold models
├── tests/                          # dbt singular tests, if any
├── profiles.yml                    # env_var() only; no secret values
├── dbt_project.yml
├── packages.yml
├── docs/
│   ├── architecture.md
│   ├── data_quality_report.md
│   ├── idempotency_proof.png
│   ├── nightly_run.png
│   └── dashboard/                  # Report screenshots/exported evidence
└── README.md
```

## Milestone status

| Milestone | Evidence to retain | Status |
|---|---|---|
| M1 OLTP | Schema, ETL control table, simulator, source row-count proof | Update after final validation |
| M2 Bronze | Generic ADF pipeline JSON and successful run | Update after final validation |
| M3 Silver | Exported notebook, DQ log and Silver counts | Update after final validation |
| M4 Gold | dbt models, schema tests and successful `dbt build` | Update after final validation |
| M5 Nightly sync | Scheduled orchestration, alert, audit log, before/after idempotency query | Pending evidence |
| M6 Fabric report | Five visuals, date/category slicers, revenue-definition note | Blocked until a Fabric-capacity-backed workspace is available |
| M7 Reliability / CI | GitHub Actions PR run, secrets, audit and DQ evidence | Complete after green PR workflow |

## Data and business rules

- Exclude QA/test customers from Gold.
- Canonical order status values: `Placed`, `Shipped`, `Delivered`, `Cancelled`, `Returned`.
- `fact_sales` grain: one row per order item (`order_item_id`).
- `fact_web_sessions` grain: one row per web session (`session_id`).
- Gross Revenue excludes Cancelled orders; Returned orders are shown separately; Net Revenue = Gross Revenue - Returned Revenue.
- New vs Returning customers are determined by `first_order_date`, not `signup_date`.
- Web events with malformed payloads are quarantined; bot sessions and events for unknown products are excluded from clean events.

## Run locally

### dbt

Install Python and the adapter:

```powershell
python -m pip install "dbt-databricks>=1.10,<2.0"
```

Set the following environment variables in your terminal session (do not write actual values into this README):

```powershell
$env:DATABRICKS_HOST = "<workspace-host-without-https>"
$env:DATABRICKS_HTTP_PATH = "<SQL-warehouse-http-path>"
$env:DATABRICKS_TOKEN = "<personal-access-token-or-approved-token>"
```

Then from the repository root (where `dbt_project.yml` lives):

```powershell
dbt debug
dbt deps
dbt build --target dev
```

### Simulator

Copy `scripts/.env.example` to `scripts/.env`, fill in local Azure SQL connection details, and run the simulator from `scripts/`. The `.env` file is intentionally ignored by Git.

```powershell
python -m pip install -r scripts/requirements.txt
python scripts/daily_order_simulator.py --orders 20
```

Only run `--update-existing` when deliberately testing the order-status MERGE path; it changes historical statuses and therefore changes the seed checkpoint comparison.

## GitHub Actions CI

The pull-request workflow runs `dbt deps` and `dbt build --target ci`. The `ci` target writes to catalog `atliq`, schema `ci`; it must never write to production schema `gold`.

Configure these repository secrets in **Settings → Secrets and variables → Actions**:

- `DATABRICKS_HOST` — workspace host, without `https://`.
- `DATABRICKS_HTTP_PATH` — SQL warehouse HTTP path.
- `DATABRICKS_TOKEN` — token with access to read Silver and create/write/drop objects in `atliq.ci`.

Before enabling CI, create the schema once:

```sql
CREATE SCHEMA IF NOT EXISTS atliq.ci;
```

Confirm `dbt_project.yml` uses a `location_root` whose target schema resolves to `/gold` for `dev` and `/ci` for `ci`. Inspect actual table locations with `DESCRIBE DETAIL` before creating Fabric shortcuts.

## Evidence to add

- ADF parent and child pipeline JSON exports, datasets and sanitized linked-service JSON.
- Databricks Silver notebook source and job/workflow configuration.
- Screenshot of the nightly trigger and successful end-to-end run.
- `atliq.silver.dq_log` counts grouped by rule for the seed run.
- M5 `COUNT(*)` and `SUM(gross_revenue)` query output before and after a second full run without simulator input.
- Fabric report screenshot showing all five required visuals and the date/category slicers.
- Green GitHub Actions run for a pull request.

## Known checkpoint caveat to document

The supplied guide expects 6,838 Delivered and 1,196 Returned orders for the seed period ending 2026-08-31. In the current project history, five existing historical orders were moved from Delivered to Returned using the simulator's `--update-existing` option. This changes the observed counts to 6,833 Delivered and 1,201 Returned, and shifts ₹20,887 from Net Revenue to Returned Revenue. Do not silently alter the seed data to force a match; explain this simulator-driven difference in the final data-quality report and show the actual run results.

## Security checklist

- Commit `profiles.yml` only if it contains `env_var()` references and no literal secret.
- Commit `.env.example`, never `.env`.
- Do not commit Azure SQL passwords, Databricks tokens, storage account keys, SAS tokens, service-principal secrets or unredacted linked-service JSON.
- If any credential was pushed, rotate it. Deleting it in a later commit does not remove it from Git history.
