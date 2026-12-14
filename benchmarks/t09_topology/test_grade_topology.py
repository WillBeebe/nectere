#!/usr/bin/env python3
"""Unit tests for Option C declarative spec and topology/gate grader."""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import grade_topology as gt  # noqa: E402


class SpecIntegrityTests(unittest.TestCase):
    def test_spec_contains_all_option_c_sections_and_thresholds(self) -> None:
        spec = gt.load_spec()
        self.assertEqual(spec["schema_version"], "t09_topology.v1")

        # (a) Sub-Exp A
        sub_a = spec["experiments"]["sub_exp_a"]
        self.assertEqual(set(sub_a["variants"].keys()), {"S2-Full", "S2-Stripped", "Style #3"})
        self.assertEqual(set(sub_a["pinning_arms"].keys()), {"pinned", "unpinned"})
        self.assertEqual(sub_a["readonly_isolation"]["tier_cap_multiplier"], 4)
        self.assertEqual(sub_a["readonly_isolation"]["read_only_arms"], [True, False])

        # (b) Sub-Exp B
        sub_b = spec["experiments"]["sub_exp_b"]
        self.assertTrue(sub_b["requires_local_tokens"])
        self.assertEqual(sub_b["axes"]["turn_cap"], [8, 16, 32, 64])
        self.assertEqual(sub_b["axes"]["verifier_rotation"], [5, 10, 20])
        self.assertEqual(sub_b["wtu_thresholds"], [48000, 64000, 80000])
        self.assertEqual(len(sub_b["cells"]), 12)
        self.assertIn("CacheReadTokens==0", sub_b["remote_comlink_rejection_note"])

        # (c) Topology matrix T1-T4
        topos = spec["experiments"]["topology_matrix"]["topologies"]
        self.assertEqual(set(topos.keys()), {"T1", "T2", "T3", "T4"})
        self.assertEqual(topos["T1"]["name"], "Flat Wide")
        self.assertTrue(topos["T1"]["sidecar_shard_required"])
        self.assertGreater(topos["T1"]["worst_case_concurrency"], topos["T1"]["sidecar_concurrency_cap"])
        self.assertEqual(topos["T1"]["worst_case_concurrency"], 18)
        self.assertEqual(topos["T1"]["sidecar_concurrency_cap"], 6)
        self.assertEqual(topos["T2"]["name"], "2-Level Fractal")
        self.assertEqual(topos["T3"]["name"], "Compactor-Reducer Fan-In")
        self.assertEqual(topos["T4"]["name"], "Generic Monolith")

        # (d) E-t04-1
        et04 = spec["experiments"]["e_t04_1"]
        self.assertEqual(set(et04["arms"].keys()), {"A0", "A1", "A2"})
        self.assertEqual(et04["arms"]["A2"]["dag_reflex_min_conf"], 0.70)
        gates = et04["kill_gates"]
        self.assertEqual(gates["swarm_churn"]["coordinator_mid_run_actions_gt_multiplier"], 2)
        self.assertEqual(gates["swarm_churn"]["min_violating_swarms"], 2)
        self.assertEqual(gates["p95_duration"]["max_relative_increase"], 0.25)
        self.assertEqual(gates["dag_reflex"]["max_error_rate"], 0.25)
        self.assertEqual(gates["dag_reflex"]["max_p95_seconds"], 5.0)
        self.assertEqual(gates["ddp_non_zero_prior"]["min_non_zero_prior_rate"], 0.15)


class GuardRejectionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.spec = gt.load_spec()

    def test_g_transport_rejects_comlink_and_zero_cache_read_when_local_required(self) -> None:
        ok, reason = gt.evaluate_g_transport_row(
            {"transport": "comlink", "input_tokens": 5000, "cache_read_tokens": 2000},
            requires_local_tokens=True,
        )
        self.assertFalse(ok)
        self.assertIn("comlink", reason or "")

        ok2, reason2 = gt.evaluate_g_transport_row(
            {"transport": "local", "input_tokens": 5000, "cache_read_tokens": 0},
            requires_local_tokens=True,
        )
        self.assertFalse(ok2)
        self.assertIn("cache_read_tokens==0", reason2 or "")

        # Style #3 zero-token exec rows pass.
        ok_exec, _ = gt.evaluate_g_transport_row(
            {"transport": "exec", "input_tokens": 0, "cache_read_tokens": 0},
            requires_local_tokens=True,
        )
        self.assertTrue(ok_exec)

        # Valid local row with CacheReadTokens > 0 passes.
        ok_local, _ = gt.evaluate_g_transport_row(
            {"transport": "local", "input_tokens": 1200, "cache_read_tokens": 4800},
            requires_local_tokens=True,
        )
        self.assertTrue(ok_local)

        # When requires_local_tokens=false, comlink is allowed.
        ok_remote_non_kv, _ = gt.evaluate_g_transport_row(
            {"transport": "comlink", "input_tokens": 5000, "cache_read_tokens": 0},
            requires_local_tokens=False,
        )
        self.assertTrue(ok_remote_non_kv)

    def test_g_quota_gap_and_verifier_reserve_halt(self) -> None:
        # Exact 0.20 gap and 30.1% reserve passes.
        w_ok = gt.evaluate_g_quota_window({
            "window_id": "w-ok",
            "own_tokens": 1200,
            "pool_delta": 1000,
            "verifier_remaining_pct": 30.1,
        })
        self.assertTrue(w_ok["valid"])
        self.assertFalse(w_ok["verifier_reserve_halt"])

        # Gap > 0.20 rejected.
        w_gap = gt.evaluate_g_quota_window({
            "window_id": "w-gap",
            "own_tokens": 1201,
            "pool_delta": 1000,
            "verifier_remaining_pct": 65.0,
        })
        self.assertTrue(w_gap["rejected"])
        self.assertFalse(w_gap["verifier_reserve_halt"])

        # Zero pool_delta with non-zero own_tokens rejected.
        w_zero = gt.evaluate_g_quota_window({
            "window_id": "w-zero",
            "own_tokens": 50,
            "pool_delta": 0,
            "verifier_remaining_pct": 65.0,
        })
        self.assertTrue(w_zero["rejected"])
        self.assertTrue(w_zero["gap_unbounded"])

        # Verifier reserve <= 30 triggers halt.
        w_low_res = gt.evaluate_g_quota_window({
            "window_id": "w-res30",
            "own_tokens": 1000,
            "pool_delta": 1000,
            "verifier_remaining_pct": 30.0,
        })
        self.assertTrue(w_low_res["rejected"])
        self.assertTrue(w_low_res["verifier_reserve_halt"])

        # Verifier reserve null triggers halt.
        w_null_res = gt.evaluate_g_quota_window({
            "window_id": "w-null",
            "own_tokens": 1000,
            "pool_delta": 1000,
            "verifier_remaining_pct": None,
        })
        self.assertTrue(w_null_res["rejected"])
        self.assertTrue(w_null_res["verifier_reserve_halt"])

        # Integration with dataset excludes trials in rejected window and surfaces HALT.
        report = gt.grade_dataset({
            "quota_windows": [
                {"window_id": "w-bad", "own_tokens": 1500, "pool_delta": 1000, "verifier_remaining_pct": 25.0},
            ],
            "trials": [
                {
                    "experiment": "sub_exp_b",
                    "window_id": "w-bad",
                    "turn_cap": 8,
                    "verifier_rotation": 10,
                    "transport": "local",
                    "input_tokens": 1000,
                    "cache_read_tokens": 500,
                }
            ],
        }, spec=self.spec)
        self.assertEqual(report["overall_status"], "HALT")
        self.assertTrue(report["guards"]["g_quota"]["verifier_reserve_halt"])
        self.assertEqual(report["experiments"]["sub_exp_b"]["valid_local_rows"], 0)
        self.assertEqual(len(report["experiments"]["sub_exp_b"]["g_quota_excluded"]), 1)

    def test_g_power_rule_of_three_descriptive_relabeling(self) -> None:
        # Undersized N=10 requesting confirmatory must be relabeled descriptive.
        p10 = gt.evaluate_g_power(n=10, failures=0, requested_claim_type="confirmatory")
        self.assertEqual(p10["claim_grade"], "descriptive")
        self.assertFalse(p10["confirmatory_allowed"])
        self.assertTrue(p10["relabelled_to_descriptive"])
        self.assertAlmostEqual(p10["rule_of_three_upper_bound"], 0.30, places=4)

        # N=29 still undersized.
        p29 = gt.evaluate_g_power(n=29, failures=0, requested_claim_type="confirmatory")
        self.assertEqual(p29["claim_grade"], "descriptive")
        self.assertTrue(p29["relabelled_to_descriptive"])

        # N=30 satisfies Rule-of-Three 0.10 bound.
        p30 = gt.evaluate_g_power(n=30, failures=0, requested_claim_type="confirmatory")
        self.assertEqual(p30["claim_grade"], "confirmatory")
        self.assertTrue(p30["confirmatory_allowed"])
        self.assertFalse(p30["relabelled_to_descriptive"])
        self.assertAlmostEqual(p30["rule_of_three_upper_bound"], 0.10, places=4)

    def test_g_isolation_refuses_pooled_and_cross_category_rows(self) -> None:
        # Pooled categories in the same default cohort refused.
        pooled_report = gt.grade_dataset({
            "requested_claim": "confirmatory",
            "trials": [
                {
                    "experiment": "sub_exp_a",
                    "style": "S2-Full",
                    "pinning_arm": "pinned",
                    "read_only": False,
                    "category": "thinking_effort",
                    "checkpoint_group": "opus",
                    "initial_model": "opus-high",
                    "transport": "local",
                    "input_tokens": 1000,
                    "cache_read_tokens": 500,
                },
                {
                    "experiment": "sub_exp_a",
                    "style": "S2-Stripped",
                    "pinning_arm": "pinned",
                    "read_only": False,
                    "category": "model_tier",
                    "checkpoint_group": "next-tier",
                    "initial_model": "pro-next",
                    "transport": "local",
                    "input_tokens": 400,
                    "cache_read_tokens": 200,
                },
            ],
        }, spec=self.spec)
        self.assertEqual(pooled_report["overall_status"], "REFUSED")
        self.assertEqual(pooled_report["guards"]["g_isolation"]["refused_count"], 2)
        self.assertEqual(len(pooled_report["guards"]["g_isolation"]["pooled_cohort_refusals"]), 1)

        # Row-level cross-category contamination refused.
        ok1, _ = gt.validate_taper_row_isolation({
            "category": "thinking_effort",
            "checkpoint_group": "opus",
            "initial_model": "pro-next",
        })
        self.assertFalse(ok1)

        ok2, _ = gt.validate_taper_row_isolation({
            "category": "model_tier",
            "checkpoint_group": "next-tier",
            "initial_model": "opus-high",
        })
        self.assertFalse(ok2)

        ok3, _ = gt.validate_taper_row_isolation({"category": "pooled"})
        self.assertFalse(ok3)

        # Cross-checkpoint thinking_effort switch refused.
        ok4, _ = gt.validate_taper_row_isolation({
            "category": "thinking_effort",
            "checkpoint_group": "alpha",
            "initial_model": "alpha-high",
            "switches": [{"from_model": "alpha-high", "to_model": "opus-high"}],
        })
        self.assertFalse(ok4)

        # Explicit pool_categories=True in metadata refused.
        pool_meta_rep = gt.grade_dataset({
            "pool_categories": True,
            "trials": [{"experiment": "sub_exp_a", "style": "S2-Full", "transport": "local", "input_tokens": 10, "cache_read_tokens": 10}],
        }, spec=self.spec)
        self.assertEqual(pool_meta_rep["overall_status"], "REFUSED")

        # Distinct cohort_ids keep thinking_effort and model_tier isolated and pass.
        isolated_report = gt.grade_dataset([
            {
                "experiment": "sub_exp_a",
                "cohort_id": "cohort-think",
                "style": "S2-Full",
                "pinning_arm": "pinned",
                "read_only": False,
                "category": "thinking_effort",
                "checkpoint_group": "opus",
                "initial_model": "opus-high",
                "transport": "local",
                "input_tokens": 1000,
                "cache_read_tokens": 500,
                "cost_usd": 0.05,
            },
            {
                "experiment": "sub_exp_a",
                "cohort_id": "cohort-tier",
                "style": "S2-Stripped",
                "pinning_arm": "unpinned",
                "read_only": True,
                "category": "model_tier",
                "checkpoint_group": "next-tier",
                "initial_model": "flash-lite",
                "transport": "local",
                "input_tokens": 300,
                "cache_read_tokens": 200,
                "cost_usd": 0.005,
            },
        ], spec=self.spec)
        self.assertEqual(isolated_report["guards"]["g_isolation"]["refused_count"], 0)
        self.assertEqual(isolated_report["experiments"]["sub_exp_a"]["valid_rows"], 2)


class SubExperimentsAndTopologyTests(unittest.TestCase):
    def setUp(self) -> None:
        self.spec = gt.load_spec()

    def test_sub_exp_a_happy_path_and_tier_cap_isolation(self) -> None:
        rows = [
            # Pinned RW
            {"experiment": "sub_exp_a", "style": "S2-Full", "pinning_arm": "pinned", "read_only": False,
             "transport": "local", "input_tokens": 2000, "cache_read_tokens": 1000, "turn1_prefill_tokens": 4000,
             "cost_usd": 0.08, "accepted": True, "generation": 1},
            {"experiment": "sub_exp_a", "style": "S2-Stripped", "pinning_arm": "pinned", "read_only": False,
             "transport": "local", "input_tokens": 700, "cache_read_tokens": 500, "turn1_prefill_tokens": 1000,
             "cost_usd": 0.04, "accepted": True, "generation": 1},
            {"experiment": "sub_exp_a", "style": "Style #3", "pinning_arm": "pinned", "read_only": False,
             "transport": "exec", "input_tokens": 0, "cache_read_tokens": 0, "turn1_prefill_tokens": 0,
             "cost_usd": 0.0, "accepted": True, "generation": 1},
            # Unpinned ReadOnly=false (4x complex) vs ReadOnly=true (capped trivial/standard)
            {"experiment": "sub_exp_a", "style": "S2-Stripped", "pinning_arm": "unpinned", "read_only": False,
             "cost_tier": "complex", "cost_rank": 3, "transport": "local", "input_tokens": 1000,
             "cache_read_tokens": 800, "cost_usd": 0.08, "accepted": True, "generation": 1},
            {"experiment": "sub_exp_a", "style": "S2-Stripped", "pinning_arm": "unpinned", "read_only": True,
             "cost_tier": "trivial", "cost_rank": 1, "transport": "local", "input_tokens": 400,
             "cache_read_tokens": 400, "cost_usd": 0.02, "accepted": True, "generation": 1},
        ]
        res = gt.grade_sub_exp_a(rows, self.spec, requested_claim_type="confirmatory")
        self.assertEqual(res["valid_rows"], 5)
        self.assertEqual(res["tier_cap_violations"], [])
        self.assertTrue(len(res["style_comparisons"]) >= 2)
        stripped_cmp = [c for c in res["style_comparisons"] if c["treatment_style"] == "S2-Stripped"][0]
        self.assertEqual(stripped_cmp["turn1_prefill_reduction_pct"], 75.0)
        self.assertEqual(stripped_cmp["claim_grade"], "descriptive")  # N=1 < 30 via G-POWER

        iso = [i for i in res["readonly_tier_cap_isolation"] if i["style"] == "S2-Stripped"][0]
        self.assertEqual(iso["unpinned_rw_to_ro_cost_ratio"], 4.0)

        # Verify ReadOnly=true tier cap violation detection.
        bad_rows = rows + [
            {"experiment": "sub_exp_a", "trial_id": "bad-ro", "style": "S2-Stripped", "pinning_arm": "unpinned",
             "read_only": True, "cost_tier": "complex", "cost_rank": 3, "transport": "local",
             "input_tokens": 900, "cache_read_tokens": 500, "cost_usd": 0.08},
        ]
        res_bad = gt.grade_sub_exp_a(bad_rows, self.spec)
        self.assertEqual(len(res_bad["tier_cap_violations"]), 1)

    def test_sub_exp_b_rejects_remote_and_computes_quadratic_growth(self) -> None:
        rows = [
            # Comlink remote row MUST be rejected even with CacheReadTokens > 0
            {"experiment": "sub_exp_b", "trial_id": "rem-1", "turn_cap": 8, "verifier_rotation": 10,
             "transport": "comlink", "input_tokens": 10000, "cache_read_tokens": 2000, "cost_usd": 0.10},
            # Remote/local row with CacheReadTokens==0 and InputTokens>0 MUST be rejected
            {"experiment": "sub_exp_b", "trial_id": "rem-2", "turn_cap": 16, "verifier_rotation": 10,
             "transport": "local", "input_tokens": 20000, "cache_read_tokens": 0, "cost_usd": 0.20},
            # Valid local rows showing quadratic O(T^2) token scaling across T=[8, 16, 32, 64]
            {"experiment": "sub_exp_b", "trial_id": "loc-8", "turn_cap": 8, "verifier_rotation": 10,
             "transport": "local", "input_tokens": 2000, "cache_read_tokens": 8000, "output_tokens": 500,
             "total_tokens": 10000, "est_ctx_tokens": 12000, "cost_usd": 0.01},
            {"experiment": "sub_exp_b", "trial_id": "loc-16", "turn_cap": 16, "verifier_rotation": 10,
             "transport": "local", "input_tokens": 8000, "cache_read_tokens": 32000, "output_tokens": 1000,
             "total_tokens": 40000, "est_ctx_tokens": 50000, "cost_usd": 0.04},
            {"experiment": "sub_exp_b", "trial_id": "loc-32", "turn_cap": 32, "verifier_rotation": 10,
             "transport": "local", "input_tokens": 32000, "cache_read_tokens": 128000, "output_tokens": 2000,
             "total_tokens": 160000, "est_ctx_tokens": 70000, "cost_usd": 0.16},
            {"experiment": "sub_exp_b", "trial_id": "loc-64", "turn_cap": 64, "verifier_rotation": 10,
             "transport": "local", "input_tokens": 128000, "cache_read_tokens": 512000, "output_tokens": 4000,
             "total_tokens": 640000, "est_ctx_tokens": 90000, "cost_usd": 0.64},
        ]
        # Even if caller passes requires_local_tokens=False, Sub-Exp B enforces True per spec.
        res = gt.grade_sub_exp_b(rows, self.spec, requires_local_tokens=False)
        self.assertTrue(res["requires_local_tokens"])
        self.assertEqual(res["rejected_remote_or_uncached_rows"], 2)
        self.assertEqual(res["valid_local_rows"], 4)

        overall_growth = res["quadratic_growth_summary"]["overall"]
        end_to_end = [g for g in overall_growth if g["t_from"] == 8 and g["t_to"] == 64][0]
        self.assertEqual(end_to_end["expected_quadratic_ratio"], 64.0)
        self.assertEqual(end_to_end["observed_token_ratio"], 64.0)
        self.assertEqual(end_to_end["quadratic_growth_ratio"], 1.0)
        self.assertEqual(end_to_end["empirical_scaling_exponent"], 2.0)
        self.assertEqual(end_to_end["scaling_regime"], "quadratic_or_superquadratic")

        # Verify WTU threshold exceedances (48000/64000/80000)
        by_id = {c["cell_id"]: c for c in res["cells"]}
        self.assertEqual(by_id["T16_VR10"]["wtu_threshold_exceedances"]["48000"]["count"], 1)
        self.assertEqual(by_id["T16_VR10"]["wtu_threshold_exceedances"]["64000"]["count"], 0)
        self.assertEqual(by_id["T32_VR10"]["wtu_threshold_exceedances"]["64000"]["count"], 1)
        self.assertEqual(by_id["T64_VR10"]["wtu_threshold_exceedances"]["80000"]["count"], 1)

    def test_topology_matrix_t1_t4_and_t1_sharding_violation(self) -> None:
        rows = [
            {"experiment": "topology_matrix", "topology": "T1", "worst_case_concurrency": 18,
             "sidecar_sharded": True, "duration_ms": 1200, "cost_usd": 0.05, "accepted": True},
            {"experiment": "topology_matrix", "topology": "T2", "duration_ms": 1000, "cost_usd": 0.04, "accepted": True},
            {"experiment": "topology_matrix", "topology": "T3", "duration_ms": 900, "cost_usd": 0.03, "accepted": True},
            {"experiment": "topology_matrix", "topology": "T4", "duration_ms": 1600, "cost_usd": 0.08, "accepted": True},
        ]
        res = gt.grade_topology_matrix(rows, self.spec)
        self.assertEqual(set(res["topologies"].keys()), {"T1", "T2", "T3", "T4"})
        self.assertTrue(res["topologies"]["T1"]["sidecar_shard_required"])
        self.assertEqual(res["t1_sidecar_shard_violations"], [])
        self.assertEqual(res["topologies"]["T3"]["vs_T4_monolith"]["cost_saved_pct"], 62.5)

        # T1 with 18 > 6 concurrency and sidecar_sharded=False triggers violation.
        bad_rows = rows + [
            {"experiment": "topology_matrix", "trial_id": "t1-unsharded", "topology": "T1",
             "worst_case_concurrency": 18, "sidecar_sharded": False, "duration_ms": 2000, "accepted": False},
        ]
        res_bad = gt.grade_topology_matrix(bad_rows, self.spec)
        self.assertEqual(len(res_bad["t1_sidecar_shard_violations"]), 1)


class ET041KillGateTests(unittest.TestCase):
    def setUp(self) -> None:
        self.spec = gt.load_spec()

    def _base_arm_rows(
        self,
        arm: str,
        count: int = 4,
        duration_ms: float = 1000.0,
        accepted: bool = True,
        non_zero_tasks: int = 2,
        total_tasks: int = 10,
    ) -> list[dict]:
        rows = []
        for i in range(count):
            rows.append({
                "experiment": "e_t04_1",
                "swarm_id": f"{arm}-sw-{i}",
                "arm": arm,
                "initial_nodes": 10,
                "coordinator_mid_run_actions": 4,
                "total_surgery_actions": 2,
                "duration_ms": duration_ms,
                "accepted": accepted,
                "gen1_accepted": accepted,
                "non_zero_prior_tasks": non_zero_tasks if arm != "A0" else 0,
                "total_tasks": total_tasks,
                "dag_reflex_error_rate": 0.05 if arm == "A2" else None,
                "dag_reflex_p95_ms": 800.0 if arm == "A2" else None,
                "dag_reflex_min_conf": 0.70 if arm == "A2" else None,
            })
        return rows

    def test_e_t04_1_happy_path_keep_and_g_power_relabeling(self) -> None:
        rows = (
            self._base_arm_rows("A0", count=5, duration_ms=1000.0)
            + self._base_arm_rows("A1", count=5, duration_ms=1050.0, non_zero_tasks=2, total_tasks=10)
            + self._base_arm_rows("A2", count=5, duration_ms=1100.0, non_zero_tasks=3, total_tasks=10)
        )
        res = gt.grade_e_t04_1(rows, self.spec, requested_claim_type="confirmatory")
        self.assertEqual(res["verdict"], "KEEP")
        self.assertEqual(res["recommended_arm"], "A2")
        self.assertEqual(res["arms"]["A0"]["verdict"], "BASELINE")
        self.assertEqual(res["arms"]["A1"]["verdict"], "KEEP")
        self.assertEqual(res["arms"]["A2"]["verdict"], "KEEP")
        self.assertEqual(res["arms"]["A2"]["g_power"]["claim_grade"], "descriptive")
        self.assertTrue(res["arms"]["A2"]["g_power"]["relabelled_to_descriptive"])

        # Powered N=30 allows confirmatory claim.
        rows_30 = (
            self._base_arm_rows("A0", count=30, duration_ms=1000.0)
            + self._base_arm_rows("A1", count=30, duration_ms=1000.0)
            + self._base_arm_rows("A2", count=30, duration_ms=1000.0)
        )
        res_30 = gt.grade_e_t04_1(rows_30, self.spec, requested_claim_type="confirmatory")
        self.assertEqual(res_30["verdict"], "KEEP")
        self.assertEqual(res_30["arms"]["A2"]["g_power"]["claim_grade"], "confirmatory")

    def test_e_t04_1_kill_gate_churn_on_two_or_more_swarms(self) -> None:
        a0 = self._base_arm_rows("A0", count=4)
        a1 = self._base_arm_rows("A1", count=4)
        # 1 violating swarm does NOT fire churn kill gate.
        a1[0]["coordinator_mid_run_actions"] = 21  # > 2 * 10
        res_one = gt.grade_e_t04_1(a0 + a1, self.spec)
        self.assertEqual(res_one["arms"]["A1"]["churn_violating_swarms"], 1)
        self.assertEqual(res_one["arms"]["A1"]["verdict"], "KEEP")

        # 2 violating swarms (1 coord breach + 1 surgery breach) FIRES kill gate.
        a1[1]["total_surgery_actions"] = 11  # > 10
        res_two = gt.grade_e_t04_1(a0 + a1, self.spec)
        self.assertEqual(res_two["arms"]["A1"]["churn_violating_swarms"], 2)
        self.assertTrue(res_two["arms"]["A1"]["kill_gates"]["swarm_churn_fired"])
        self.assertEqual(res_two["arms"]["A1"]["verdict"], "KILL")
        self.assertEqual(res_two["verdict"], "KILL")

    def test_e_t04_1_kill_gate_p95_duration_gt_25pct(self) -> None:
        a0 = self._base_arm_rows("A0", count=4, duration_ms=1000.0)
        # Exact +25.0% does NOT fire kill gate.
        a1_ok = self._base_arm_rows("A1", count=4, duration_ms=1250.0)
        res_ok = gt.grade_e_t04_1(a0 + a1_ok, self.spec)
        self.assertFalse(res_ok["arms"]["A1"]["kill_gates"]["p95_duration_fired"])
        self.assertEqual(res_ok["arms"]["A1"]["verdict"], "KEEP")

        # +26.0% (> +25%) fires kill gate.
        a1_slow = self._base_arm_rows("A1", count=4, duration_ms=1260.0)
        res_slow = gt.grade_e_t04_1(a0 + a1_slow, self.spec)
        self.assertTrue(res_slow["arms"]["A1"]["kill_gates"]["p95_duration_fired"])
        self.assertEqual(res_slow["arms"]["A1"]["verdict"], "KILL")

    def test_e_t04_1_kill_gate_dag_reflex_error_and_p95_latency(self) -> None:
        a0 = self._base_arm_rows("A0", count=4)
        # Boundary: error_rate == 0.25 passes, > 0.25 kills.
        a2_err_ok = self._base_arm_rows("A2", count=4)
        for r in a2_err_ok:
            r["dag_reflex_error_rate"] = 0.25
        res_err_ok = gt.grade_e_t04_1(a0 + a2_err_ok, self.spec)
        self.assertFalse(res_err_ok["arms"]["A2"]["kill_gates"]["dag_reflex_fired"])

        a2_err = self._base_arm_rows("A2", count=4)
        for r in a2_err:
            r["dag_reflex_error_rate"] = 0.26  # > 0.25
        res_err = gt.grade_e_t04_1(a0 + a2_err, self.spec)
        self.assertTrue(res_err["arms"]["A2"]["kill_gates"]["dag_reflex_fired"])
        self.assertEqual(res_err["arms"]["A2"]["verdict"], "KILL")

        # Via individual observations: linear-interpolated P95==5000ms passes, >5000ms kills.
        a2_lat = self._base_arm_rows("A2", count=4)
        for r in a2_lat:
            r["dag_reflex_error_rate"] = None
            r["dag_reflex_p95_ms"] = None
        obs_boundary = [
            {"hook": "dag_reflex", "swarm_id": "A2-sw-0", "latency_ms": 400.0},
            {"hook": "dag_reflex", "swarm_id": "A2-sw-1", "latency_ms": 500.0},
            {"hook": "dag_reflex", "swarm_id": "A2-sw-2", "latency_ms": 5500.0},  # P95 == 5000.0ms
        ]
        res_lat_ok = gt.grade_e_t04_1(a0 + a2_lat, self.spec, observations=obs_boundary)
        self.assertFalse(res_lat_ok["arms"]["A2"]["kill_gates"]["dag_reflex_fired"])

        obs_breach = [
            {"hook": "dag_reflex", "swarm_id": "A2-sw-0", "latency_ms": 400.0},
            {"hook": "dag_reflex", "swarm_id": "A2-sw-1", "latency_ms": 500.0},
            {"hook": "dag_reflex", "swarm_id": "A2-sw-2", "latency_ms": 5600.0},  # P95 == 5090.0ms > 5000ms
        ]
        res_lat = gt.grade_e_t04_1(a0 + a2_lat, self.spec, observations=obs_breach)
        self.assertTrue(res_lat["arms"]["A2"]["kill_gates"]["dag_reflex_fired"])
        self.assertEqual(res_lat["arms"]["A2"]["verdict"], "KILL")

    def test_e_t04_1_kill_gate_ddp_non_zero_prior_lt_15pct(self) -> None:
        a0 = self._base_arm_rows("A0", count=4)
        a1_low = self._base_arm_rows("A1", count=4, non_zero_tasks=1, total_tasks=10)  # 10% < 15%
        res_low = gt.grade_e_t04_1(a0 + a1_low, self.spec)
        self.assertTrue(res_low["arms"]["A1"]["kill_gates"]["ddp_non_zero_prior_fired"])
        self.assertEqual(res_low["arms"]["A1"]["verdict"], "KILL")
        # A0 control at 0% does NOT trigger DDP prior kill gate.
        self.assertEqual(res_low["arms"]["A0"]["verdict"], "BASELINE")

        a1_boundary = self._base_arm_rows("A1", count=4, non_zero_tasks=3, total_tasks=20)  # 15% exact passes
        res_boundary = gt.grade_e_t04_1(a0 + a1_boundary, self.spec)
        self.assertFalse(res_boundary["arms"]["A1"]["kill_gates"]["ddp_non_zero_prior_fired"])
        self.assertEqual(res_boundary["arms"]["A1"]["verdict"], "KEEP")

    def test_e_t04_1_toss_and_tune_verdicts(self) -> None:
        a0 = self._base_arm_rows("A0", count=4, accepted=True)
        a1_toss = self._base_arm_rows("A1", count=4, accepted=False)  # -100pp -> TOSS
        res_toss = gt.grade_e_t04_1(a0 + a1_toss, self.spec)
        self.assertEqual(res_toss["arms"]["A1"]["verdict"], "TOSS")
        self.assertEqual(res_toss["verdict"], "TOSS")

        a1_tune = self._base_arm_rows("A1", count=20, accepted=True)
        a1_tune[0]["accepted"] = False  # 95% vs 100% -> -5pp -> TUNE
        a0_20 = self._base_arm_rows("A0", count=20, accepted=True)
        res_tune = gt.grade_e_t04_1(a0_20 + a1_tune, self.spec)
        self.assertEqual(res_tune["arms"]["A1"]["verdict"], "TUNE")
        self.assertEqual(res_tune["verdict"], "TUNE")


class CLIIntegrationTests(unittest.TestCase):
    def test_cli_jsonl_happy_and_strict_exit(self) -> None:
        script = Path(__file__).with_name("grade_topology.py")
        jsonl_lines = [
            {"experiment": "sub_exp_b", "turn_cap": 8, "verifier_rotation": 10, "transport": "local",
             "input_tokens": 1000, "cache_read_tokens": 2000, "cost_usd": 0.01},
            {"experiment": "sub_exp_b", "turn_cap": 16, "verifier_rotation": 10, "transport": "local",
             "input_tokens": 4000, "cache_read_tokens": 8000, "cost_usd": 0.04},
            {"record_type": "quota_window", "window_id": "w1", "own_tokens": 1000, "pool_delta": 1000,
             "verifier_remaining_pct": 80.0},
        ]
        with tempfile.TemporaryDirectory() as tmpdir:
            in_path = Path(tmpdir) / "trials.jsonl"
            out_path = Path(tmpdir) / "report.json"
            in_path.write_text("\n".join(json.dumps(x) for x in jsonl_lines) + "\n", encoding="utf-8")

            proc = subprocess.run(
                [sys.executable, str(script), "--input", str(in_path), "--output", str(out_path), "--strict-exit"],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            report = json.loads(out_path.read_text(encoding="utf-8"))
            self.assertEqual(report["overall_status"], "PASS_DESCRIPTIVE")
            self.assertIn("sub_exp_b", report["experiments"])

            # Verify --strict-exit returns 2 on verifier reserve <= 30 halt.
            halt_path = Path(tmpdir) / "halt.json"
            halt_path.write_text(json.dumps({
                "quota_windows": [{"window_id": "w-halt", "own_tokens": 100, "pool_delta": 100, "verifier_remaining_pct": 25.0}],
                "trials": [],
            }), encoding="utf-8")
            proc_halt = subprocess.run(
                [sys.executable, str(script), "--input", str(halt_path), "--strict-exit"],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc_halt.returncode, 2)
            halt_report = json.loads(proc_halt.stdout)
            self.assertEqual(halt_report["overall_status"], "HALT")


if __name__ == "__main__":
    unittest.main()
