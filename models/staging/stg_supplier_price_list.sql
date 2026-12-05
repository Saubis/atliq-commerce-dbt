-- Keep the most recent supplier cost for each product.
-- Silver parses the supplier CSV's currency values and effective_date formats,
-- removes exact duplicate rows, and excludes unknown products.
SELECT
    product_id,
    supplier_name,
    supplier_cost,
    effective_date
FROM {{ source('silver', 'supplier_price_list') }}
WHERE product_id IS NOT NULL
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY product_id
    ORDER BY effective_date DESC
) = 1
