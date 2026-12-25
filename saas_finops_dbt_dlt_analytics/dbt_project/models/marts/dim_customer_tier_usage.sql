{{ config(materialized='table') }}

WITH account_rollup AS (
    SELECT
        customer_unique_id,
        MAX(customer_region) AS primary_region,
        COUNT(*) AS total_orders,
        SUM(workload_count) AS total_workloads,
        SUM(same_region_workloads) AS same_region_workloads,
        SUM(cross_region_workloads) AS cross_region_workloads,
        SUM(unit_cost_anomaly_count) AS unit_cost_anomaly_count,
        SUM(compute_revenue_cents) AS total_compute_revenue_cents,
        SUM(infra_egress_cost_cents) AS total_infra_egress_cents,
        SUM(invoiced_gross_cents) AS total_invoiced_gross_cents,
        SUM(settled_ledger_cents) AS total_settled_cents
    FROM {{ ref('fct_compute_unit_economics') }}
    GROUP BY customer_unique_id
)
SELECT
    customer_unique_id,
    primary_region,
    total_orders,
    total_workloads,
    same_region_workloads,
    cross_region_workloads,
    unit_cost_anomaly_count,
    total_compute_revenue_cents,
    total_infra_egress_cents,
    total_invoiced_gross_cents,
    total_settled_cents,
    ROUND(total_settled_cents / 100.0, 2) AS total_settled_usd,
    CASE
        WHEN total_settled_cents >= 50000 THEN 'Enterprise'
        WHEN total_settled_cents >= 15000 THEN 'Growth'
        ELSE 'Self-Serve'
    END AS usage_tier,
    CASE
        WHEN total_workloads > 0 THEN ROUND((same_region_workloads * 100.0) / total_workloads, 2)
        ELSE 0.0
    END AS same_region_adoption_pct
FROM account_rollup
