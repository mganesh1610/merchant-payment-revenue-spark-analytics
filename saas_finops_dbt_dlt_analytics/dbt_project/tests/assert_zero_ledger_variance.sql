-- Singular dbt reconciliation test: fails if fact table settled cents differ from raw billing ledger
WITH fact_totals AS (
    SELECT COALESCE(SUM(settled_ledger_cents), 0) AS fact_cents
    FROM {{ ref('fct_compute_unit_economics') }}
),
stg_totals AS (
    SELECT COALESCE(SUM(billed_amount_cents), 0) AS stg_cents
    FROM {{ ref('stg_billing_ledger') }}
)
SELECT
    f.fact_cents,
    s.stg_cents,
    ABS(f.fact_cents - s.stg_cents) AS variance_cents
FROM fact_totals f
CROSS JOIN stg_totals s
WHERE ABS(f.fact_cents - s.stg_cents) != 0
