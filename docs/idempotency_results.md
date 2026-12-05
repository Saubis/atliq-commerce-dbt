# AtliQ Commerce — Gold Query Before/After Comparison

## 1. Validation query

The two supplied screenshots show this query executed against `atliq.gold.fact_sales`:

```sql
SELECT
    COUNT(*) AS fact_rows,
    SUM(gross_revenue) AS total_gross_revenue
FROM atliq.gold.fact_sales;
```

## 2. Results shown in the supplied screenshots

| Metric | Before screenshot | After screenshot | Difference |
|---|---:|---:|---:|
| `fact_rows` | 23,047 | 23,047 | 0 |
| `total_gross_revenue` | 39,735,000.0000 | 39,735,000.0000 | 0.0000 |

Evidence files:

- `docs/evidence/02_gold_before_pipeline.png`
- `docs/evidence/03_gold_after_pipeline.png`

The screenshots are labelled Before Pipeline Run and After Pipeline Run. They show identical query results.

## 3. Interpretation and limitation

The unchanged row count and sum are consistent with idempotent Gold output. To fully corroborate the guide's end-to-end test sequence, also attach the ADF Monitor details showing the successful master pipeline run that occurred between these two query executions, and confirm that no simulator/source updates occurred between the query runs.

The supplied screenshots alone do not show the ADF run ID or an explicit timestamp tying the second query to a complete master-pipeline run. Therefore, report this as a matching before/after Gold query comparison until the Monitor evidence is attached.

These results are **not the guide's seed-only checkpoint values**. The guide expects 22,959 `fact_sales` rows and ₹32,424,661.00 gross revenue for the seed period through 2026-08-31. The supplied query has no seed-period date filter, and the screenshots show 23,047 rows and ₹39,735,000.00. Do not present the current values as seed-only results.

## 4. Additional seed-period comparison query

When the Phase 1 Gold warehouse is available, run a separate seed-period comparison using the guide's period cutoff:

```sql
SELECT
    COUNT(*) AS fact_rows,
    SUM(gross_revenue) AS total_gross_revenue
FROM atliq.gold.fact_sales
WHERE order_date <= DATE '2026-08-31';
```

Check the returned amount against the guide's business definition (Cancelled orders excluded; Returned revenue reported separately). Save the query result and explain any differences.

## 5. Evidence still to attach

Add a screenshot from ADF Studio → Monitor → Pipeline runs → selected `PL_Atliq_Master_Orchestration` run. It should show the successful run status, run ID, start/end time and duration. Add a second screenshot of the Activity runs view showing the Bronze child pipeline and the Databricks/Gold activity succeeded. These screenshots establish the pipeline execution between the two Gold query snapshots.
