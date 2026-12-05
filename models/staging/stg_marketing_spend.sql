-- Silver is responsible for parsing the CSV columns, normalising the five
-- canonical marketing channels, removing exact duplicate rows, and excluding
-- blank-spend rows. Negative spend corrections are intentionally retained.
-- Keep this dbt model thin and source-driven, as specified by the Phase 1 guide.
SELECT
    spend_date,
    channel,
    campaign,
    spend_amount,
    clicks
FROM {{ source('silver', 'marketing_spend') }}
