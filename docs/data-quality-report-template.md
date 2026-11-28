# Data quality report

## Seed-run context

- Seed period: through 2026-08-31.
- Silver run date: `<insert run_date>`.
- Source: `atliq.silver.dq_log`.
- Generated on: `<insert timestamp>`.

## Rows affected by cleaning rule

Paste the output of the grouped `dq_log` query from `data_quality_queries.sql` here. Use the seed run only; do not combine multiple nightly runs unless clearly labeled.

| Table | Rule | Rows affected |
|---|---|---:|
| `<table>` | `<rule>` | `<count>` |

## Checkpoint comparison

| Check | Guide expected | Actual | Difference / explanation |
|---|---:|---:|---|
| Customers excluding QA | 1,000 | `<actual>` | `<explain>` |
| Products | 60 | `<actual>` | `<explain>` |
| Seed orders | 9,961 | `<actual>` | `<explain>` |
| Order items in fact_sales | 22,959 | `<actual>` | `<explain>` |
| Payments | 8,183 | `<actual>` | `<explain>` |
| Payment total | ₹32,424,661.00 | `<actual>` | `<explain>` |
| Gross revenue excluding Cancelled | ₹32,424,661.00 | `<actual>` | `<explain>` |
| Returned revenue | ₹4,574,944.00 | `<actual>` | `<explain>` |
| Net revenue | ₹27,849,717.00 | `<actual>` | `<explain>` |
| Current supplier cost rows | 60 | `<actual>` | `<explain>` |
| Marketing rows | 3,037 | `<actual>` | `<explain>` |
| Clean clickstream events | 93,436 | `<actual>` | `<explain>` |
| Quarantined clickstream lines | 426 | `<actual>` | `<explain>` |
| Sessions | 23,193 | `<actual>` | `<explain>` |
| Funnel | 23,193 → 13,309 → 7,391 → 4,442 → 3,446 | `<actual>` | `<explain>` |

## Known simulator-driven status difference

The guide warns to run checkpoint comparisons before `--update-existing`. The project history records five historical orders moved from Delivered to Returned. The resulting seed-period order status counts are 6,833 Delivered and 1,201 Returned, instead of 6,838 and 1,196. Returned revenue is ₹4,595,831 (+₹20,887); Net Revenue is ₹27,828,830 (-₹20,887), while Gross Revenue remains ₹32,424,661. State this as a documented source-state difference, not as a cleaning-rule defect.
