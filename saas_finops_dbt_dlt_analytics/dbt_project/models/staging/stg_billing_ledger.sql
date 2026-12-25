{{ config(materialized='view') }}

SELECT
    p.order_id || '-' || CAST(p.payment_sequential AS VARCHAR) AS billing_txn_id,
    p.order_id,
    o.customer_id,
    p.payment_sequential,
    p.payment_type AS payment_method,
    p.payment_installments,
    o.order_status,
    COALESCE(SUBSTR(o.order_purchase_timestamp, 1, 7), 'UNKNOWN') AS billing_month,
    p.payment_cents AS billed_amount_cents,
    ROUND(p.payment_cents / 100.0, 2) AS billed_amount_usd,
    CASE WHEN p.payment_cents <= 0 THEN 1 ELSE 0 END AS is_zero_or_negative_anomaly,
    p._dlt_load_id
FROM {{ source('raw_finops', 'order_payments') }} p
INNER JOIN {{ source('raw_finops', 'orders') }} o
    ON p.order_id = o.order_id
