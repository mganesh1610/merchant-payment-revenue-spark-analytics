# SaaS Compute FinOps, `dlt` Ingestion & `dbt` Unit Economics (`P1` Extension)

Extension module (`P1`) inside `merchant-payment-revenue-spark-analytics` implementing declarative **`dlt` ingestion & schema contracts**, **`dbt` Snowflake-compatible staging and mart models** (`fct_compute_unit_economics`, `dim_customer_tier_usage`), **`23 / 23` automated dbt schema & singular reconciliation tests**, and **regional compute unit-economics optimization** over SHA-256-verified public Olist commerce & payment datasets (`451,464` total ingested rows across `6` tables).

---

## 1. Architecture & Tooling

- **`dlt_pipeline/` (`contracts.py`, `ingest_billing_usage.py`):**
  - Enforces explicit `ColumnContract` and `ResourceContract` definitions (`write_disposition="merge"`, composite primary keys, non-null guards, `_dlt_load_id`, `_dlt_id`, incremental order timestamp watermark) across all `6` Olist raw datasets with SHA-256 integrity verification.
- **`dbt_project/` (`dbt_project.yml`, `models/staging/`, `models/marts/`, `models/schema.yml`, `tests/`):**
  - **Staging Views:** `stg_billing_ledger` (`103,886` rows), `stg_compute_workloads` (`112,650` rows), `stg_customer_accounts` (`99,441` rows).
  - **Analytics Marts:** `fct_compute_unit_economics` (`99,441` order/invoice rows) and `dim_customer_tier_usage` (`96,096` unique customer accounts across `Self-Serve`, `Growth`, and `Enterprise` usage tiers).
  - **Automated Data Quality & Accounting Tests (`23 / 23` passing):** `21` column-level `schema.yml` assertions (`unique`, `not_null`, `accepted_values`, `relationships`) + `2` singular reconciliation tests (`assert_zero_ledger_variance.sql`, `assert_tier_revenue_conservation.sql`).
- **`run_finops_pipeline.py`:**
  - Compiles `dbt` Jinja SQL (`{{ source(...) }}`, `{{ ref(...) }}`) in DAG order into an executable SQLite analytical warehouse, runs all `23` `dbt` tests, flags unit-cost anomalies, and exports `outputs/validation_summary.json`, `outputs/customer_tier_scorecard.csv`, and `outputs/regional_unit_economics_mart.csv`.

---

## 2. Verified Execution Results (`451,464` Rows / `$16.01M` Settled Ledger)

| Metric / Reconciliation Dimension | Verified Pipeline Output |
| :--- | :--- |
| **Total `dlt` Rows Ingested (6 Contracts)** | `451,464` rows (`99,441` orders, `112,650` workloads, `103,886` payments, `96,096` unique accounts) |
| **Billing-to-Ledger Variance** | **`$0.00`** across `$16,008,872.12` settled revenue (`raw` vs. `fct_compute_unit_economics` vs. `dim_customer_tier_usage`) |
| **Invoice-to-Ledger Exact Cent Parity** | `98,026` exact cent matches (`98,299` within `$0.01`), `366` variance reviews, `775` missing items, `1` unpaid order |
| **`dbt` Model & Test Suite Pass Rate** | **`23 / 23` (`100.0%`)** schema & singular tests passed across `5` models |
| **Unit-Cost & Payment Anomalies Surfaced** | `4,119` negative-margin workloads (`infra_egress > compute_revenue`) & `9` zero/non-positive billing rows |
| **Regional Colocation Efficiency (`same_region` vs. `cross_region`)** | **`43.13%` lower unit egress cost** (`$13.50` vs. `$23.74`) & **`+7.97 pp` gross margin** (`77.08%` vs. `69.11%`) |
| **Projected Cross-Region Colocation Savings** | **`$440,325.02`** infrastructure cost savings at same-region cost efficiency |

---

## 3. Customer Usage Tier Distribution (`96,096` Unique Accounts)

| Usage Tier | Accounts | Workloads | Settled Revenue (USD) | ARPU (USD) | Same-Region Share |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **Growth** | `28,143` | `37,201` | `$6,800,387.97` | `$241.64` | `29.10%` |
| **Self-Serve** | `63,464` | `68,224` | `$5,033,930.89` | `$79.32` | `39.29%` |
| **Enterprise** | `4,489` | `7,225` | `$4,174,553.26` | `$929.95` | `25.68%` |

---

## 4. Reproducing Locally

```bash
cd saas_finops_dbt_dlt_analytics
python3 run_finops_pipeline.py
python3 -m unittest discover -s tests -v
```
