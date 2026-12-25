-- Singular dbt conservation test: fails if customer tier dimension revenue differs from fact table
WITH tier_totals AS (
    SELECT COALESCE(SUM(total_settled_cents), 0) AS tier_cents
    FROM {{ ref('dim_customer_tier_usage') }}
),
fact_totals AS (
    SELECT COALESCE(SUM(settled_ledger_cents), 0) AS fact_cents
    FROM {{ ref('fct_compute_unit_economics') }}
)
SELECT
    t.tier_cents,
    f.fact_cents,
    ABS(t.tier_cents - f.fact_cents) AS variance_cents
FROM tier_totals t
CROSS JOIN fact_totals f
WHERE ABS(t.tier_cents - f.fact_cents) != 0
