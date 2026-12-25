{{ config(materialized='view') }}

SELECT
    o.order_id,
    o.customer_id,
    c.customer_unique_id,
    COALESCE(c.customer_state, 'UNKNOWN') AS customer_region,
    COALESCE(c.customer_city, 'unknown') AS customer_city,
    o.order_status,
    COALESCE(SUBSTR(o.order_purchase_timestamp, 1, 7), 'UNKNOWN') AS billing_month
FROM {{ source('raw_finops', 'orders') }} o
INNER JOIN {{ source('raw_finops', 'customers') }} c
    ON o.customer_id = c.customer_id
