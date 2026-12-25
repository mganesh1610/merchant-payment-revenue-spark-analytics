#!/usr/bin/env python3
"""End-to-end SaaS FinOps dlt + dbt analytics pipeline and SQL reconciliation runner."""
from __future__ import annotations

import csv
import json
import re
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Tuple

from dlt_pipeline import DltFinOpsPipeline


MODULE_DIR = Path(__file__).resolve().parent
CACHE_DIR = MODULE_DIR / ".cache_raw"
DBT_DIR = MODULE_DIR / "dbt_project"
OUTPUT_DIR = MODULE_DIR / "outputs"

MODEL_EXECUTION_ORDER: Tuple[Tuple[str, Path, str], ...] = (
    ("stg_billing_ledger", DBT_DIR / "models" / "staging" / "stg_billing_ledger.sql", "view"),
    ("stg_compute_workloads", DBT_DIR / "models" / "staging" / "stg_compute_workloads.sql", "view"),
    ("stg_customer_accounts", DBT_DIR / "models" / "staging" / "stg_customer_accounts.sql", "view"),
    ("fct_compute_unit_economics", DBT_DIR / "models" / "marts" / "fct_compute_unit_economics.sql", "table"),
    ("dim_customer_tier_usage", DBT_DIR / "models" / "marts" / "dim_customer_tier_usage.sql", "table"),
)


def compile_dbt_sql(raw_sql: str) -> str:
    """Compile dbt Jinja SQL ({{ config }}, {{ source }}, {{ ref }}) into executable SQLite SQL."""
    sql = re.sub(r"\{\{\s*config\([^}]*\)\s*\}\}", "", raw_sql)
    sql = re.sub(
        r"\{\{\s*source\(\s*['\"]([^'\"]+)['\"]\s*,\s*['\"]([^'\"]+)['\"]\s*\)\s*\}\}",
        r"\1__\2",
        sql,
    )
    sql = re.sub(
        r"\{\{\s*ref\(\s*['\"]([^'\"]+)['\"]\s*\)\s*\}\}",
        r"\1",
        sql,
    )
    return sql.strip().rstrip(";")


def parse_schema_yml_tests(schema_path: Path) -> List[Dict[str, Any]]:
    """Parse dbt schema.yml column tests (unique, not_null, accepted_values, relationships)."""
    tests: List[Dict[str, Any]] = []
    current_model = ""
    current_col = ""
    section = ""
    in_values = False
    current_rel: Dict[str, str] | None = None
    model_indent = -1
    col_indent = -1
    test_indent = -1

    for raw_line in schema_path.read_text(encoding="utf-8").splitlines():
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        indent = len(raw_line) - len(raw_line.lstrip(" "))

        if stripped == "models:":
            section = "models"
            continue
        if stripped == "columns:":
            section = "columns"
            continue
        if stripped == "tests:":
            section = "tests"
            continue

        if stripped.startswith("- name:"):
            in_values = False
            current_rel = None
            if section == "models" or (model_indent != -1 and indent <= model_indent):
                model_indent = indent
                col_indent = -1
                test_indent = -1
                current_model = stripped.split(":", 1)[1].strip()
                current_col = ""
                section = "models"
            else:
                col_indent = indent
                test_indent = -1
                current_col = stripped.split(":", 1)[1].strip()
                section = "columns"
            continue

        if section == "tests" and stripped.startswith("- ") and (test_indent == -1 or indent == test_indent):
            test_indent = indent
            in_values = False
            current_rel = None
            test_token = stripped[2:].strip()
            if test_token in ("unique", "not_null"):
                tests.append({"model": current_model, "column": current_col, "type": test_token})
            elif test_token == "accepted_values:":
                tests.append({"model": current_model, "column": current_col, "type": "accepted_values", "values": []})
                in_values = True
            elif test_token == "relationships:":
                current_rel = {"model": current_model, "column": current_col, "type": "relationships"}
                tests.append(current_rel)
        elif in_values and "values:" in stripped:
            rhs = stripped.split("values:", 1)[1].strip()
            if rhs.startswith("[") and rhs.endswith("]"):
                vals = [v.strip().strip("\"'") for v in rhs[1:-1].split(",") if v.strip()]
                tests[-1]["values"] = vals
                in_values = False
        elif current_rel is not None and indent > test_indent:
            if stripped.startswith("to:"):
                to_val = stripped.split(":", 1)[1].strip()
                m = re.search(r"ref\(['\"]([^'\"]+)['\"]\)", to_val)
                current_rel["to_model"] = m.group(1) if m else to_val
            elif stripped.startswith("field:"):
                current_rel["to_field"] = stripped.split(":", 1)[1].strip()

    return tests


def execute_dbt_tests(conn: sqlite3.Connection) -> List[Dict[str, Any]]:
    """Run all schema.yml tests and singular SQL tests against materialized models."""
    cur = conn.cursor()
    results: List[Dict[str, Any]] = []

    for spec in parse_schema_yml_tests(DBT_DIR / "models" / "schema.yml"):
        model = spec["model"]
        col = spec["column"]
        ttype = spec["type"]

        if ttype == "unique":
            sql = f"SELECT COUNT(*) FROM (SELECT {col} FROM {model} WHERE {col} IS NOT NULL GROUP BY {col} HAVING COUNT(*) > 1)"
            failures = cur.execute(sql).fetchone()[0]
        elif ttype == "not_null":
            sql = f"SELECT COUNT(*) FROM {model} WHERE {col} IS NULL"
            failures = cur.execute(sql).fetchone()[0]
        elif ttype == "accepted_values":
            quoted = ", ".join(f"'{v}'" for v in spec["values"])
            sql = f"SELECT COUNT(*) FROM {model} WHERE {col} NOT IN ({quoted})"
            failures = cur.execute(sql).fetchone()[0]
        elif ttype == "relationships":
            to_model = spec["to_model"]
            to_field = spec["to_field"]
            sql = (
                f"SELECT COUNT(*) FROM {model} child "
                f"LEFT JOIN {to_model} parent ON child.{col} = parent.{to_field} "
                f"WHERE child.{col} IS NOT NULL AND parent.{to_field} IS NULL"
            )
            failures = cur.execute(sql).fetchone()[0]
        else:
            raise ValueError(f"Unsupported dbt test type: {ttype}")

        results.append(
            {
                "name": f"{ttype}_{model}_{col}",
                "kind": "schema",
                "failures": int(failures),
                "passed": int(failures) == 0,
            }
        )

    for sql_file in sorted((DBT_DIR / "tests").glob("*.sql")):
        compiled = compile_dbt_sql(sql_file.read_text(encoding="utf-8"))
        rows = cur.execute(compiled).fetchall()
        results.append(
            {
                "name": sql_file.stem,
                "kind": "singular",
                "failures": len(rows),
                "passed": len(rows) == 0,
            }
        )

    return results


def run_finops_pipeline() -> Dict[str, Any]:
    """Execute full dlt ingestion -> dbt SQL materialization -> dbt tests -> FinOps marts."""
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(":memory:")
    cur = conn.cursor()

    # 1. Run dlt ingestion & contract validation
    dlt_pipe = DltFinOpsPipeline()
    dlt_info = dlt_pipe.run(conn, CACHE_DIR)

    # 2. Materialize dbt staging views and mart tables
    model_counts: Dict[str, int] = {}
    for model_name, sql_path, materialization in MODEL_EXECUTION_ORDER:
        compiled_sql = compile_dbt_sql(sql_path.read_text(encoding="utf-8"))
        cur.execute(f"DROP {materialization.upper()} IF EXISTS {model_name};")
        cur.execute(f"CREATE {materialization.upper()} {model_name} AS {compiled_sql};")
        model_counts[model_name] = cur.execute(f"SELECT COUNT(*) FROM {model_name}").fetchone()[0]
    conn.commit()

    # 3. Execute all dbt schema & singular tests
    test_results = execute_dbt_tests(conn)
    tests_passed = sum(1 for t in test_results if t["passed"])

    # 4. Compute exact billing-to-ledger reconciliation & anomalies
    raw_ledger_cents = cur.execute("SELECT SUM(payment_cents) FROM raw_finops__order_payments").fetchone()[0]
    fact_ledger_cents = cur.execute("SELECT SUM(settled_ledger_cents) FROM fct_compute_unit_economics").fetchone()[0]
    tier_ledger_cents = cur.execute("SELECT SUM(total_settled_cents) FROM dim_customer_tier_usage").fetchone()[0]
    ledger_variance_cents = max(
        abs(raw_ledger_cents - fact_ledger_cents),
        abs(raw_ledger_cents - tier_ledger_cents),
    )

    reconcile_breakdown = dict(
        cur.execute(
            "SELECT reconciliation_status, COUNT(*) FROM fct_compute_unit_economics GROUP BY reconciliation_status"
        ).fetchall()
    )

    unit_cost_anomalies = cur.execute(
        "SELECT COUNT(*) FROM stg_compute_workloads WHERE is_unit_cost_anomaly = 1"
    ).fetchone()[0]
    zero_neg_payments = cur.execute(
        "SELECT COUNT(*) FROM stg_billing_ledger WHERE is_zero_or_negative_anomaly = 1"
    ).fetchone()[0]

    # 5. Customer Tier Usage Scorecard
    tier_rows = cur.execute(
        """
        SELECT
            usage_tier,
            COUNT(*) AS account_count,
            SUM(total_orders) AS order_count,
            SUM(total_workloads) AS workload_count,
            ROUND(SUM(total_compute_revenue_cents) / 100.0, 2) AS compute_revenue_usd,
            ROUND(SUM(total_infra_egress_cents) / 100.0, 2) AS infra_egress_cost_usd,
            ROUND(SUM(total_settled_cents) / 100.0, 2) AS settled_revenue_usd,
            ROUND(AVG(total_settled_cents) / 100.0, 2) AS arpu_usd,
            ROUND(AVG(same_region_adoption_pct), 2) AS avg_same_region_pct
        FROM dim_customer_tier_usage
        GROUP BY usage_tier
        ORDER BY settled_revenue_usd DESC
        """
    ).fetchall()

    tier_scorecard = [
        {
            "usage_tier": r[0],
            "account_count": r[1],
            "order_count": r[2],
            "workload_count": r[3],
            "compute_revenue_usd": r[4],
            "infra_egress_cost_usd": r[5],
            "settled_revenue_usd": r[6],
            "arpu_usd": r[7],
            "avg_same_region_pct": r[8],
        }
        for r in tier_rows
    ]
    with (OUTPUT_DIR / "customer_tier_scorecard.csv").open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(tier_scorecard[0].keys()))
        writer.writeheader()
        writer.writerows(tier_scorecard)

    # 6. Regional Topology & Gross-Margin Efficiency Mart
    topo_rows = cur.execute(
        """
        SELECT
            routing_topology,
            COUNT(*) AS workload_count,
            SUM(is_unit_cost_anomaly) AS unit_cost_anomalies,
            ROUND(SUM(compute_revenue_cents) / 100.0, 2) AS compute_revenue_usd,
            ROUND(SUM(infra_egress_cost_cents) / 100.0, 2) AS infra_egress_cost_usd,
            ROUND(SUM(gross_workload_cents) / 100.0, 2) AS gross_workload_usd,
            ROUND(AVG(infra_egress_cost_cents) / 100.0, 2) AS avg_egress_cost_usd,
            ROUND(SUM(infra_egress_cost_cents) * 100.0 / SUM(gross_workload_cents), 2) AS egress_cost_share_pct,
            ROUND((SUM(compute_revenue_cents) - SUM(infra_egress_cost_cents)) * 100.0 / SUM(gross_workload_cents), 2) AS gross_margin_pct
        FROM stg_compute_workloads
        GROUP BY routing_topology
        ORDER BY workload_count DESC
        """
    ).fetchall()

    topo_by_key = {r[0]: r for r in topo_rows}
    same_avg_cost = topo_by_key["same_region"][6]
    cross_avg_cost = topo_by_key["cross_region"][6]
    egress_unit_cost_reduction_pct = round((1.0 - (same_avg_cost / cross_avg_cost)) * 100.0, 2)

    same_margin_pct = topo_by_key["same_region"][8]
    cross_margin_pct = topo_by_key["cross_region"][8]
    margin_lift_pp = round(same_margin_pct - cross_margin_pct, 2)

    # Colocation optimization simulation: routing cross-region workloads at same-region cost-to-gross ratio
    same_cost_ratio = topo_by_key["same_region"][7] / 100.0
    cross_gross_usd = topo_by_key["cross_region"][5]
    cross_actual_egress_usd = topo_by_key["cross_region"][4]
    colocated_cross_egress_usd = round(cross_gross_usd * same_cost_ratio, 2)
    projected_egress_savings_usd = round(cross_actual_egress_usd - colocated_cross_egress_usd, 2)

    regional_state_rows = cur.execute(
        """
        SELECT
            customer_region,
            COUNT(*) AS workload_count,
            SUM(CASE WHEN routing_topology = 'same_region' THEN 1 ELSE 0 END) AS same_region_workloads,
            SUM(is_unit_cost_anomaly) AS unit_cost_anomalies,
            ROUND(SUM(compute_revenue_cents) / 100.0, 2) AS compute_revenue_usd,
            ROUND(SUM(infra_egress_cost_cents) / 100.0, 2) AS infra_egress_cost_usd,
            ROUND(AVG(infra_egress_cost_cents) / 100.0, 2) AS avg_egress_cost_usd,
            ROUND((SUM(compute_revenue_cents) - SUM(infra_egress_cost_cents)) * 100.0 / SUM(gross_workload_cents), 2) AS gross_margin_pct
        FROM stg_compute_workloads
        GROUP BY customer_region
        ORDER BY workload_count DESC
        """
    ).fetchall()

    regional_mart = [
        {
            "customer_region": r[0],
            "workload_count": r[1],
            "same_region_workloads": r[2],
            "same_region_pct": round((r[2] * 100.0) / r[1], 2),
            "unit_cost_anomalies": r[3],
            "compute_revenue_usd": r[4],
            "infra_egress_cost_usd": r[5],
            "avg_egress_cost_usd": r[6],
            "gross_margin_pct": r[7],
        }
        for r in regional_state_rows
    ]
    with (OUTPUT_DIR / "regional_unit_economics_mart.csv").open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(regional_mart[0].keys()))
        writer.writeheader()
        writer.writerows(regional_mart)

    summary = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "dlt_pipeline": dlt_info,
        "dbt_models": {
            "models_executed": len(MODEL_EXECUTION_ORDER),
            "row_counts": model_counts,
            "tests_total": len(test_results),
            "tests_passed": tests_passed,
            "test_pass_rate_pct": round((tests_passed * 100.0) / len(test_results), 2),
            "test_details": test_results,
        },
        "reconciliation": {
            "raw_ledger_settled_usd": round(raw_ledger_cents / 100.0, 2),
            "fact_table_settled_usd": round(fact_ledger_cents / 100.0, 2),
            "tier_dimension_settled_usd": round(tier_ledger_cents / 100.0, 2),
            "billing_to_ledger_variance_usd": round(ledger_variance_cents / 100.0, 2),
            "order_reconciliation_breakdown": reconcile_breakdown,
            "unit_cost_anomaly_workloads": unit_cost_anomalies,
            "zero_or_negative_payment_rows": zero_neg_payments,
        },
        "unit_economics": {
            "same_region_workloads": topo_by_key["same_region"][1],
            "cross_region_workloads": topo_by_key["cross_region"][1],
            "same_region_avg_egress_cost_usd": same_avg_cost,
            "cross_region_avg_egress_cost_usd": cross_avg_cost,
            "same_region_egress_cost_reduction_pct": egress_unit_cost_reduction_pct,
            "same_region_gross_margin_pct": same_margin_pct,
            "cross_region_gross_margin_pct": cross_margin_pct,
            "same_region_gross_margin_lift_pp": margin_lift_pp,
            "projected_colocation_egress_savings_usd": projected_egress_savings_usd,
        },
        "customer_tiers": tier_scorecard,
    }

    (OUTPUT_DIR / "validation_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    conn.close()
    return summary


if __name__ == "__main__":
    print(json.dumps(run_finops_pipeline(), indent=2))
