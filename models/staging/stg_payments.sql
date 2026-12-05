-- Keep the first successful payment record for each order.
-- The source gateway can retry the same payment within a short interval;
-- this staging rule prevents retries from inflating paid-order counts/revenue.
SELECT
    payment_id,
    order_id,
    amount,
    method,
    paid_at
FROM {{ source('silver', 'payments') }}
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY order_id
    ORDER BY paid_at ASC, payment_id ASC
) = 1
