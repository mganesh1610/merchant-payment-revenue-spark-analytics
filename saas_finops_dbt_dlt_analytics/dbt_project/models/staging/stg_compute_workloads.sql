{{ config(materialized='view') }}

SELECT
    oi.order_id || '-' || CAST(oi.order_item_id AS VARCHAR) AS workload_line_id,
    oi.order_id,
    oi.order_item_id,
    c.customer_unique_id,
    COALESCE(c.customer_state, 'UNKNOWN') AS customer_region,
    oi.seller_id AS compute_node_id,
    COALESCE(s.seller_state, 'UNKNOWN') AS compute_region,
    oi.product_id AS workload_sku_id,
    COALESCE(pr.product_category_name, 'uncategorized') AS workload_category,
    pr.product_weight_g,
    CASE
        WHEN c.customer_state = s.seller_state THEN 'same_region'
        ELSE 'cross_region'
    END AS routing_topology,
    COALESCE(SUBSTR(o.order_purchase_timestamp, 1, 7), 'UNKNOWN') AS billing_month,
    oi.price_cents AS compute_revenue_cents,
    oi.freight_cents AS infra_egress_cost_cents,
    (oi.price_cents + oi.freight_cents) AS gross_workload_cents,
    (oi.price_cents - oi.freight_cents) AS unit_margin_cents,
    CASE WHEN oi.freight_cents > oi.price_cents THEN 1 ELSE 0 END AS is_unit_cost_anomaly
FROM {{ source('raw_finops', 'order_items') }} oi
INNER JOIN {{ source('raw_finops', 'orders') }} o
    ON oi.order_id = o.order_id
INNER JOIN {{ source('raw_finops', 'customers') }} c
    ON o.customer_id = c.customer_id
INNER JOIN {{ source('raw_finops', 'sellers') }} s
    ON oi.seller_id = s.seller_id
LEFT JOIN {{ source('raw_finops', 'products') }} pr
    ON oi.product_id = pr.product_id
