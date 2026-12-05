# Evidence folder — AtliQ Commerce Phase 1

This folder contains supplied evidence and is also the destination for remaining runtime screenshots.

## Included now

| File | What it shows | What it does not prove |
|---|---|---|
| `01_silver_transformations.csv` | Uploaded Silver DQ log export, with runs dated 2026-11-11, 2026-11-12 and 2026-11-21 | It does not contain every DQ rule or prove all guide checkpoint totals |
| `02_gold_before_pipeline.png` | `fact_sales` query result labelled before pipeline run: 23,047 rows / 39,735,000.0000 | Does not identify the intervening ADF run |
| `03_gold_after_pipeline.png` | `fact_sales` query result labelled after pipeline run: same values | Does not identify the intervening ADF run |
| `04_adf_master_pipeline_canvas.png` | Master pipeline canvas showing its visible activity sequence | It is a design/canvas screenshot, not the ADF Monitor run record |
| `05_fabric_report_current_errors.png` | Current report state where visuals show “Error fetching data for this visual” | This is troubleshooting evidence, not a completed Fabric dashboard |

## Add these screenshots when available

1. `06_adf_monitor_pipeline_run.png` — ADF Monitor → Pipeline runs → selected successful `PL_Atliq_Master_Orchestration` run. Include status, run ID, start/end time and duration.
2. `07_adf_activity_runs.png` — selected run's Activity runs showing Bronze and Databricks/Gold activities succeeded. Include the relevant child-pipeline result where possible.
3. `08_dbt_build_success.png` — actual successful `dbt build` output against a compatible Phase 1 dataset/warehouse. Do not use a `dbt parse` screenshot as dbt-build evidence.
4. `09_github_actions_success.png` — green Actions run. Label whether it is static parsing or a Databricks integration build; they are different tests.
5. `10_fabric_dashboard_success.png` — final working Fabric report with all five visuals and date/category slicers. Do not replace the current error screenshot until the report works; keep both if useful for documenting the fix.
6. `11_fabric_model_relationships.png` — semantic model showing the relationships between facts and dimensions, if available.

Use genuine screenshots from your own environment. Do not create synthetic run screenshots or edit error states to appear successful.
