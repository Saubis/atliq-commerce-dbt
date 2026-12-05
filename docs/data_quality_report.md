# AtliQ Commerce — Data Quality Report

## 1. Scope and evidence source

This report summarizes the attached Silver DQ log export at `docs/evidence/01_silver_transformations.csv`.

- Latest run date present in the export: **2026-11-21**.
- Latest-date log rows: **16**.
- CSV columns: `run_date`, `table_name`, `rule`, `rows_affected`.
- The export also contains log rows for 2026-11-11 and 2026-11-12. Those earlier runs are not added to the latest-run counts.

The CSV does not independently establish whether the 2026-11-21 run used only the original seed data or also included simulator-generated data. Therefore, the values below are reported as observed log values for that run, not labelled as a seed-only result.

## 2. Latest recorded DQ results — 2026-11-21

| Table | Rule | Rows affected |
|---|---|---:|
| clickstream | Bot session events removed | 38,414 |
| clickstream | Events without session IDs removed | 638 |
| clickstream | Malformed JSON records quarantined | 426 |
| clickstream | Replayed events removed | 2,680 |
| customers | Duplicate customer IDs removed | 0 |
| customers | Null customer IDs removed | 0 |
| customers | Unknown city values after mapping | 0 |
| marketing_spend | Blank or invalid spend rows removed | 17 |
| marketing_spend | Exact duplicate records removed | 54 |
| order_items | Duplicate order_item_id records removed | 0 |
| order_items | Null order_item_id records removed | 0 |
| products | Duplicate product IDs removed | 0 |
| products | Null product IDs removed | 0 |
| products | Unknown product categories after mapping | 0 |
| supplier_price_list | Exact duplicate rows removed | 4 |
| supplier_price_list | Unknown products removed | 3 |

A zero means that the corresponding logged rule reported no rows affected during that run; it does not prove that every other possible quality issue was tested.

**Do not add the clickstream counts together to produce a total rejected-row count.** The rules may be sequential or refer to different populations, and the export does not establish that their counts are mutually exclusive.

## 3. Historical log rows

The export includes earlier runs on 2026-11-11 and 2026-11-12. Several rules appear more than once within those dates (for example, customer and product checks on 2026-11-11, and order-item checks on 2026-11-12). This report uses the latest date's one entry per rule and does not sum repeated records across run dates.

## 4. Guide checkpoint comparison

The implementation guide gives the following seed-period targets (through 2026-08-31). These are expected outputs, not actual values proven by the attached DQ CSV.

| Check | Guide expected | Actual evidence in supplied files |
|---|---:|---|
| Clean customers | 1,000 across 10 cities | Not present in the DQ CSV |
| Products | 60 across 6 categories | DQ log has zero duplicate/null/unknown-category rows; final product count not shown |
| Orders excluding test accounts | 9,961 | Not present in the DQ CSV |
| Order items in `fact_sales` | 22,959 | Current Gold query shows 23,047; it is not seed-period filtered |
| Payments | 8,183 | Not present in the DQ CSV |
| Payment total | ₹32,424,661.00 | Not present in the DQ CSV |
| Gross revenue excluding Cancelled | ₹32,424,661.00 | Current Gold query shows ₹39,735,000.00 without a seed-period filter |
| Returned revenue | ₹4,574,944.00 | Not present in the DQ CSV |
| Net revenue | ₹27,849,717.00 | Not present in the DQ CSV |
| Current supplier prices | 60 rows; ₹56,871.53 | DQ log records 4 duplicates and 3 unknown products removed; final count/amount not shown |
| Marketing | 3,037 rows; ₹8,920,850.16 spend; 3,274,996 clicks | DQ log records 17 blank/invalid spend rows and 54 exact duplicates; final count/amount not shown |
| Clickstream | 426 quarantined lines; 93,436 clean events; 23,193 sessions | 426 malformed rows quarantined; clean event/session totals not included in the CSV |
| Funnel | 23,193 → 13,309 → 7,391 → 4,442 → 3,446 | Not present in the DQ CSV |

The current Gold query screenshot has no `order_date <= '2026-08-31'` filter. It therefore cannot be compared directly with the seed-period targets. Re-run the guide's seed-period queries, or mark those comparisons pending if the Phase 1 warehouse is unavailable.

## 5. Coverage gaps to resolve when Phase 1 compute is available

The supplied export does not include logged results for all guide rules. In particular, it does not show rule counts for customer test-account flagging, email normalization, order-status standardization, legacy order-date correction, or payment retry handling. The order-item log is keyed on duplicate `order_item_id`, while the guide also calls for detecting duplicate business lines using the composite fields `(order_id, product_id, quantity, item_price, created_at)`. Confirm that the actual transformation implements and measures the required business rule.

## 6. Conclusion

The uploaded DQ log is valid evidence that the Silver notebook recorded multiple cleaning outcomes, including 426 malformed clickstream records quarantined, 2,680 replayed events removed, 38,414 bot-session events removed, 54 marketing duplicates removed and 4 supplier-price duplicates removed on 2026-11-21.

It is not, by itself, proof that all Phase 1 seed-period checkpoint totals were achieved. Complete the missing rule logging and run the checkpoint queries against a clean seed-period dataset when the Phase 1 data environment is available.
