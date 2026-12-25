#!/usr/bin/env python3
"""Unit tests for SaaS FinOps dlt ingestion, dbt SQL models, and ledger reconciliation."""
from __future__ import annotations

import csv
import json
import sys
import unittest
from pathlib import Path


MODULE_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(MODULE_DIR))

import run_finops_pipeline as rfp  # noqa: E402


class TestSaasFinOpsDltDbtPipeline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        summary_path = rfp.OUTPUT_DIR / "validation_summary.json"
        if not summary_path.is_file():
            rfp.run_finops_pipeline()
        cls.summary = json.loads(summary_path.read_text(encoding="utf-8"))
        with (rfp.OUTPUT_DIR / "customer_tier_scorecard.csv").open("r", encoding="utf-8") as handle:
            cls.tiers = list(csv.DictReader(handle))
        with (rfp.OUTPUT_DIR / "regional_unit_economics_mart.csv").open("r", encoding="utf-8") as handle:
            cls.regions = list(csv.DictReader(handle))

    def test_dlt_ingestion_and_contracts(self) -> None:
        dlt_info = self.summary["dlt_pipeline"]
        self.assertEqual(dlt_info["contracts_validated"], 6)
        self.assertEqual(dlt_info["total_rows_loaded"], 451464)
        for res in dlt_info["resources"].values():
            self.assertEqual(res["duplicate_pks_detected"], 0)
            self.assertEqual(len(res["sha256"]), 64)

    def test_dbt_models_and_schema_tests(self) -> None:
        dbt_info = self.summary["dbt_models"]
        self.assertEqual(dbt_info["models_executed"], 5)
        self.assertEqual(dbt_info["row_counts"]["stg_billing_ledger"], 103886)
        self.assertEqual(dbt_info["row_counts"]["stg_compute_workloads"], 112650)
        self.assertEqual(dbt_info["row_counts"]["fct_compute_unit_economics"], 99441)
        self.assertEqual(dbt_info["row_counts"]["dim_customer_tier_usage"], 96096)
        self.assertEqual(dbt_info["tests_total"], 23)
        self.assertEqual(dbt_info["tests_passed"], 23)
        self.assertEqual(dbt_info["test_pass_rate_pct"], 100.0)

    def test_zero_billing_to_ledger_variance(self) -> None:
        rec = self.summary["reconciliation"]
        self.assertEqual(rec["billing_to_ledger_variance_usd"], 0.0)
        self.assertEqual(rec["raw_ledger_settled_usd"], 16008872.12)
        self.assertEqual(rec["fact_table_settled_usd"], 16008872.12)
        self.assertEqual(rec["tier_dimension_settled_usd"], 16008872.12)
        self.assertEqual(rec["unit_cost_anomaly_workloads"], 4119)
        self.assertEqual(rec["zero_or_negative_payment_rows"], 9)

    def test_unit_economics_and_tier_conservation(self) -> None:
        ue = self.summary["unit_economics"]
        self.assertEqual(ue["same_region_workloads"] + ue["cross_region_workloads"], 112650)
        self.assertLess(ue["same_region_avg_egress_cost_usd"], ue["cross_region_avg_egress_cost_usd"])
        self.assertGreater(ue["same_region_egress_cost_reduction_pct"], 40.0)
        self.assertGreater(ue["projected_colocation_egress_savings_usd"], 400000.0)

        self.assertEqual(sum(int(r["account_count"]) for r in self.tiers), 96096)
        self.assertEqual(sum(int(r["workload_count"]) for r in self.tiers), 112650)
        self.assertAlmostEqual(sum(float(r["settled_revenue_usd"]) for r in self.tiers), 16008872.12, places=2)
        self.assertEqual(sum(int(r["workload_count"]) for r in self.regions), 112650)


if __name__ == "__main__":
    unittest.main()
