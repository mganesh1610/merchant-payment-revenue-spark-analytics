{{ config(materialized='table') }}

WITH workload_agg AS (
    SELECT
        order_id,
        COUNT(*) AS workload_count,
        SUM(CASE WHEN routing_topology = 'same_region' THEN 1 ELSE 0 END) AS same_region_workloads,
        SUM(CASE WHEN routing_topology = 'cross_region' THEN 1 ELSE 0 END) AS cross_region_workloads,
        SUM(is_unit_cost_anomaly) AS unit_cost_anomaly_count,
        SUM(compute_revenue_cents) AS compute_revenue_cents,
        SUM(infra_egress_cost_cents) AS infra_egress_cost_cents,
        SUM(gross_workload_cents) AS invoiced_gross_cents
    FROM {{ ref('stg_compute_workloads') }}
    GROUP BY order_id
),
ledger_agg AS (
    SELECT
        order_id,
        COUNT(*) AS settled_ledger_rows,
        SUM(billed_amount_cents) AS settled_ledger_cents,
        SUM(is_zero_or_negative_anomaly) AS zero_or_negative_payment_count
    FROM {{ ref('stg_billing_ledger') }}
    GROUP BY order_id
)
SELECT
    ca.order_id,
    ca.customer_unique_id,
    ca.customer_region,
    ca.billing_month,
    ca.order_status,
    COALESCE(w.workload_count, 0) AS workload_count,
    COALESCE(w.same_region_workloads, 0) AS same_region_workloads,
    COALESCE(w.cross_region_workloads, 0) AS cross_region_workloads,
    COALESCE(w.unit_cost_anomaly_count, 0) AS unit_cost_anomaly_count,
    COALESCE(w.compute_revenue_cents, 0) AS compute_revenue_cents,
    COALESCE(w.infra_egress_cost_cents, 0) AS infra_egress_cost_cents,
    COALESCE(w.invoiced_gross_cents, 0) AS invoiced_gross_cents,
    COALESCE(l.settled_ledger_rows, 0) AS settled_ledger_rows,
    COALESCE(l.settled_ledger_cents, 0) AS settled_ledger_cents,
    COALESCE(l.zero_or_negative_payment_count, 0) AS zero_or_negative_payment_count,
    (COALESCE(l.settled_ledger_cents, 0) - COALESCE(w.invoiced_gross_cents, 0)) AS invoice_to_ledger_variance_cents,
    CASE
        WHEN COALESCE(w.workload_count, 0) = 0 THEN 'MISSING_WORKLOAD_ITEMS'
        WHEN COALESCE(l.settled_ledger_rows, 0) = 0 THEN 'MISSING_LEDGER_PAYMENT'
        WHEN ABS(COALESCE(l.settled_ledger_cents, 0) - COALESCE(w.invoiced_gross_cents, 0)) = 0 THEN 'EXACT_CENT_MATCH'
        WHEN ABS(COALESCE(l.settled_ledger_cents, 0) - COALESCE(w.invoiced_gross_cents, 0)) <= 1 THEN 'ROUNDING_1C_MATCH'
        ELSE 'VARIANCE_REVIEW'
    END AS reconciliation_status,
    CASE
        WHEN COALESCE(w.invoiced_gross_cents, 0) > 0
            THEN ROUND((COALESCE(w.compute_revenue_cents, 0) - COALESCE(w.infra_egress_cost_cents, 0)) * 100.0 / w.invoiced_gross_cents, 2)
        ELSE 0.0
    END AS gross_margin_pct
FROM {{ ref('stg_customer_accounts') }} ca
LEFT JOIN workload_agg w
    ON ca.order_id = w.order_id
LEFT JOIN ledger_agg l
    ON ca.order_id = l.order_id
