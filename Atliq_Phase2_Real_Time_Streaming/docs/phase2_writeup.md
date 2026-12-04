# Phase 2 – Project Reflection

## 1. When does AtliQ need the speed lane, and when is nightly batch sufficient?

AtliQ needs the streaming speed lane for operational signals that may require a quick response, such as incoming order activity and a sudden drop in recent payment revenue. The Gold stream makes payment activity visible in five-minute windows. Nightly batch is sufficient for routine daily sales, customer and product reports, and management analysis that does not require second-by-second updates.

## 2. Why did Gold revenue windows appear late?

Gold aggregates `payment_received` events into five-minute tumbling event-time windows. Its ten-minute watermark allows delayed events to arrive; in append mode, Spark emits a window only after the watermark passes its end. The Free Edition notebook uses `availableNow=True`, so each run processes the available data and stops; subsequent runs process later events.

One actual row from `workspace.default.gold_revenue_5min`:

| Field | Observed value |
|---|---:|
| Window start (UTC) | `2026-12-04 11:35:00` |
| Window end (UTC) | `2026-12-04 11:40:00` |
| Orders paid | `168` |
| Revenue | `541521.00` |

The Gold cell completed at approximately **17:39:40 IST on 4 December 2026**; the validation output showed the row at about **17:39:43 IST**. Its event-time window had ended at 17:10 IST, so it appeared roughly 30 minutes later.

## 3. Why are Kafka events keyed by `order_id`?

Using `order_id` as the Kafka key routes events for the same order to the same partition. Kafka preserves order within a partition, helping downstream processing see events such as `order_placed`, `payment_received` and `order_shipped` in partition order. Random keys could distribute one order's events across different partitions, where Kafka does not guarantee cross-partition ordering.

## 4. What did Silver remove, and how did you verify it?

The notebook shows **4,759 Bronze rows** and **4,704 Silver rows** (55 fewer rows in Silver). The Bronze field audit found **0** missing `event_id` values, **8** missing or unparseable `event_ts` values, and **9** missing or invalid `order_amount` values. These are field-level counts that may overlap, not a total rejected-record count.

The Bronze duplicate audit returned **37 `(event_id, event_ts)` groups**, each occurring twice. The Silver duplicate query returned **no rows**, confirming that no duplicate combinations remained. Silver also applies a ten-minute watermark; events later than the watermark may be dropped. The notebook output does not isolate an exact late-event rejection count, so none is claimed. The 55-row difference is reported as a net difference, not assigned to one cause.
