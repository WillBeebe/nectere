#!/usr/bin/env python3
"""Unit tests for scripts/analyze_taper_replay.py."""

from __future__ import annotations

import json
import math
import os
from pathlib import Path
import re
import sqlite3
import stat
import subprocess
import sys
import tempfile
import unittest

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import analyze_taper_replay as atr  # noqa: E402


def _extract_go_backtick_const(path: Path, const_name: str) -> str:
    text = path.read_text(encoding="utf-8")
    m = re.search(rf"{re.escape(const_name)}\s*=\s*`([^`]+)`", text, re.DOTALL)
    if not m:
        raise AssertionError(f"Could not find backtick constant {const_name!r} in {path}")
    return m.group(1)


def _create_exact_schema(conn: sqlite3.Connection, *, with_cost_valid: bool = False) -> None:
    store_sql = _extract_go_backtick_const(
        REPO_ROOT / "internal" / "decisions" / "store.go", "shadowStoreSchema"
    )
    taper_sql = _extract_go_backtick_const(
        REPO_ROOT / "internal" / "decisions" / "taper_store.go", "taperTrialsSchema"
    )
    if not with_cost_valid:
        taper_sql = re.sub(r"^\s*cost_valid\b[^\n]*,?\n", "", taper_sql, flags=re.MULTILINE)
    conn.executescript(store_sql)
    conn.executescript(taper_sql)
    if with_cost_valid:
        cols = {row[1] for row in conn.execute("PRAGMA table_info(jev_taper_trials)")}
        if "cost_valid" not in cols:
            conn.execute(
                "ALTER TABLE jev_taper_trials ADD COLUMN cost_valid INTEGER NOT NULL DEFAULT 1"
            )
    conn.commit()


def _insert_trial(
    conn: sqlite3.Connection,
    *,
    trial_id: str,
    experiment_id: str = "dynamic-model-taper-v1",
    category: str = "thinking_effort",
    checkpoint_group: str = "alpha",
    arm: str = "control",
    swarm_id: str = "swm-1",
    task_name: str = "t1",
    mode: str = "ab",
    initial_model: str = "MODEL_SYNTH_ALPHA_XHIGH",
    final_model: str = "MODEL_SYNTH_ALPHA_XHIGH",
    outcome_status: str = "accepted",
    notes: str = "",
    switches_json: str = "",
    cost_estimate_usd: float = 0.10,
    thinking_tokens: int = 1000,
    total_tokens: int = 5000,
    total_model_calls: int = 4,
    heavy_model_calls: int = 4,
    light_model_calls: int = 0,
    switch_count: int = 0,
    escalation_count: int = 0,
    generation: int = 1,
    dissent_count: int = 0,
    rework_count: int = 0,
    accepted: int = 1,
    gen1_accepted: int = 1,
    created_at_ns: int = 1_765_000_000_000_000_000,
    cost_valid: int | None = None,
) -> None:
    cols = [
        "trial_id",
        "experiment_id",
        "category",
        "checkpoint_group",
        "arm",
        "swarm_id",
        "task_name",
        "mode",
        "initial_model",
        "final_model",
        "outcome_status",
        "notes",
        "switches_json",
        "cost_estimate_usd",
        "thinking_tokens",
        "total_tokens",
        "total_model_calls",
        "heavy_model_calls",
        "light_model_calls",
        "switch_count",
        "escalation_count",
        "generation",
        "dissent_count",
        "rework_count",
        "accepted",
        "gen1_accepted",
        "created_at_ns",
    ]
    vals: list[object] = [
        trial_id,
        experiment_id,
        category,
        checkpoint_group,
        arm,
        swarm_id,
        task_name,
        mode,
        initial_model,
        final_model,
        outcome_status,
        notes,
        switches_json,
        cost_estimate_usd,
        thinking_tokens,
        total_tokens,
        total_model_calls,
        heavy_model_calls,
        light_model_calls,
        switch_count,
        escalation_count,
        generation,
        dissent_count,
        rework_count,
        accepted,
        gen1_accepted,
        created_at_ns,
    ]
    if cost_valid is not None:
        cols.append("cost_valid")
        vals.append(cost_valid)
    placeholders = ", ".join("?" for _ in cols)
    col_sql = ", ".join(cols)
    conn.execute(
        f"INSERT INTO jev_taper_trials ({col_sql}) VALUES ({placeholders})", vals
    )


def _insert_obs_and_outcome(
    conn: sqlite3.Connection,
    *,
    decision_id: str,
    hook: str,
    model: str,
    ab_group: str = "",
    swarm_id: str = "swm-obs",
    run_id: str = "swm-obs",
    question_type: str = "choice",
    predicted_label: str = "",
    predicted_bool: int | None = None,
    predicted_prob: float = 0.0,
    confidence: float = 0.85,
    blocked: int = 0,
    error_text: str = "",
    baseline_label: str = "",
    baseline_bool: int | None = None,
    actual_label: str = "",
    actual_bool: int | None = None,
    notes: str = "",
    ts_ns: int = 1_765_000_000_000_000_000,
) -> None:
    conn.execute(
        """INSERT INTO jev_observations (
            decision_id, hook, question_id, question_type, model, ab_group,
            swarm_id, task_name, run_id, node_id,
            predicted_label, predicted_bool, predicted_prob, confidence,
            blocked, error_text, created_at_ns
        ) VALUES (?, ?, 'q', ?, ?, ?, ?, 't', ?, 'n', ?, ?, ?, ?, ?, ?, ?)""",
        (
            decision_id,
            hook,
            question_type,
            model,
            ab_group,
            swarm_id,
            run_id,
            predicted_label,
            predicted_bool,
            predicted_prob,
            confidence,
            blocked,
            error_text,
            ts_ns,
        ),
    )
    if (
        baseline_label
        or baseline_bool is not None
        or actual_label
        or actual_bool is not None
        or notes
    ):
        conn.execute(
            """INSERT INTO jev_outcomes (
                decision_id, hook, baseline_label, baseline_bool,
                actual_label, actual_bool, notes, created_at_ns
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                decision_id,
                hook,
                baseline_label,
                baseline_bool,
                actual_label,
                actual_bool,
                notes,
                ts_ns,
            ),
        )


class AnalyzeTaperReplayTests(unittest.TestCase):
    def test_schema_compatibility_pre_and_post_migration_and_missing_taper_table(self) -> None:
        # 1) Pre-migration schema (no cost_valid column)
        pre_conn = sqlite3.connect(":memory:")
        _create_exact_schema(pre_conn, with_cost_valid=False)
        _insert_trial(
            pre_conn,
            trial_id="pre-1",
            notes="remote_aggregate_only",
            cost_estimate_usd=99.0,
        )
        _insert_trial(
            pre_conn,
            trial_id="pre-2",
            arm="treatment",
            cost_estimate_usd=0.04,
            final_model="MODEL_SYNTH_ALPHA_MED",
        )
        pre_rep = atr.analyze_connection(pre_conn)
        self.assertFalse(pre_rep["schema_info"]["has_cost_valid_column"])
        self.assertTrue(pre_rep["schema_info"]["has_taper_trials_table"])
        cohort = pre_rep["taper_cohorts"]["cohorts"][0]
        self.assertEqual(cohort["control"]["n"], 1)
        self.assertEqual(cohort["control"]["n_cost_valid"], 0)
        self.assertIsNone(cohort["control"]["mean_cost_usd"])
        self.assertAlmostEqual(cohort["treatments"][0]["mean_cost_usd"], 0.04)
        pre_conn.close()

        # 2) Post-migration schema (cost_valid column present)
        post_conn = sqlite3.connect(":memory:")
        _create_exact_schema(post_conn, with_cost_valid=True)
        _insert_trial(
            post_conn,
            trial_id="post-1",
            cost_estimate_usd=50.0,
            cost_valid=0,
        )
        _insert_trial(
            post_conn,
            trial_id="post-2",
            cost_estimate_usd=0.20,
            cost_valid=1,
        )
        post_rep = atr.analyze_connection(post_conn)
        self.assertTrue(post_rep["schema_info"]["has_cost_valid_column"])
        ctrl = post_rep["taper_cohorts"]["cohorts"][0]["control"]
        self.assertEqual(ctrl["n"], 2)
        self.assertEqual(ctrl["n_cost_valid"], 1)
        self.assertEqual(ctrl["n_cost_excluded"], 1)
        self.assertEqual(ctrl["cost_excluded_reasons"].get("cost_valid=0"), 1)
        self.assertAlmostEqual(ctrl["mean_cost_usd"], 0.20)
        post_conn.close()

        # 3) DB with only jev_observations/jev_outcomes (no jev_taper_trials table yet)
        obs_only = sqlite3.connect(":memory:")
        store_sql = _extract_go_backtick_const(
            REPO_ROOT / "internal" / "decisions" / "store.go", "shadowStoreSchema"
        )
        obs_only.executescript(store_sql)
        obs_rep = atr.analyze_connection(obs_only)
        self.assertFalse(obs_rep["schema_info"]["has_taper_trials_table"])
        self.assertEqual(obs_rep["totals"]["taper_trials_total"], 0)
        obs_only.close()

    def test_category_isolation_cost_exclusions_and_dissent_aware_gen1(self) -> None:
        conn = sqlite3.connect(":memory:")
        _create_exact_schema(conn, with_cost_valid=True)

        # thinking_effort / alpha cohort:
        # control: 2 clean gen1, 1 accepted gen1 WITH dissent_count=1 (must NOT count as dissent-aware gen1)
        _insert_trial(
            conn,
            trial_id="te-c1",
            category="thinking_effort",
            checkpoint_group="alpha",
            arm="control",
            cost_estimate_usd=0.10,
            dissent_count=0,
            accepted=1,
            gen1_accepted=1,
            cost_valid=1,
        )
        _insert_trial(
            conn,
            trial_id="te-c2",
            category="thinking_effort",
            checkpoint_group="alpha",
            arm="control",
            cost_estimate_usd=0.20,
            dissent_count=0,
            accepted=1,
            gen1_accepted=1,
            cost_valid=1,
        )
        _insert_trial(
            conn,
            trial_id="te-c3-dissent",
            category="thinking_effort",
            checkpoint_group="alpha",
            arm="control",
            cost_estimate_usd=0.30,
            dissent_count=1,
            rework_count=0,
            generation=1,
            accepted=1,
            gen1_accepted=1,  # stale raw flag must be rejected by dissent-aware gen-1 check
            cost_valid=1,
        )

        # treatment: 2 cost-valid + 4 cost-excluded (cost_valid=0, remote_aggregate_only,
        # remote_total_tokens_only, remote_tokens_unavailable)
        _insert_trial(
            conn,
            trial_id="te-t1",
            category="thinking_effort",
            checkpoint_group="alpha",
            arm="treatment",
            final_model="MODEL_SYNTH_ALPHA_MED",
            cost_estimate_usd=0.05,
            thinking_tokens=400,
            cost_valid=1,
        )
        _insert_trial(
            conn,
            trial_id="te-t2",
            category="thinking_effort",
            checkpoint_group="alpha",
            arm="treatment",
            final_model="MODEL_SYNTH_ALPHA_MED",
            cost_estimate_usd=0.15,
            thinking_tokens=600,
            cost_valid=1,
        )
        for idx, (note, cv) in enumerate(
            [
                ("remote_aggregate_only", 1),
                ("remote_total_tokens_only", 1),
                ("remote_tokens_unavailable", 1),
                ("", 0),
            ],
            start=3,
        ):
            _insert_trial(
                conn,
                trial_id=f"te-t{idx}-excl",
                category="thinking_effort",
                checkpoint_group="alpha",
                arm="treatment",
                final_model="MODEL_SYNTH_ALPHA_MED",
                notes=note,
                cost_estimate_usd=88.0,
                thinking_tokens=500,
                cost_valid=cv,
            )

        # Separate model_tier / next-tier cohort
        _insert_trial(
            conn,
            trial_id="mt-c1",
            experiment_id="exp-mt",
            category="model_tier",
            checkpoint_group="next-tier",
            arm="control",
            initial_model="MODEL_SYNTH_PRO_NEXT",
            final_model="MODEL_SYNTH_PRO_NEXT",
            cost_estimate_usd=0.40,
            cost_valid=1,
        )
        _insert_trial(
            conn,
            trial_id="mt-t1",
            experiment_id="exp-mt",
            category="model_tier",
            checkpoint_group="next-tier",
            arm="treatment",
            initial_model="MODEL_SYNTH_PRO_NEXT",
            final_model="MODEL_SYNTH_FLASH_NEXT",
            cost_estimate_usd=0.10,
            cost_valid=1,
        )

        # Cross-category contaminated trial (thinking_effort enrolled flash-next -> must be rejected!)
        _insert_trial(
            conn,
            trial_id="bad-cross-cat",
            category="thinking_effort",
            checkpoint_group="alpha",
            arm="treatment",
            initial_model="flash-next",
            final_model="flash-next",
            cost_estimate_usd=0.01,
            cost_valid=1,
        )

        rep = atr.analyze_connection(conn)
        self.assertEqual(rep["totals"]["cross_category_rejected"], 1)
        self.assertEqual(
            rep["taper_cohorts"]["rejected_trials"][0]["trial_id"], "bad-cross-cat"
        )
        te_cohorts = rep["taper_cohorts"]["cohorts_by_category"]["thinking_effort"]
        mt_cohorts = rep["taper_cohorts"]["cohorts_by_category"]["model_tier"]
        self.assertEqual(len(te_cohorts), 1)
        self.assertEqual(len(mt_cohorts), 1)

        te = te_cohorts[0]
        ctrl = te["control"]
        self.assertEqual(ctrl["n"], 3)
        self.assertEqual(ctrl["accepted_count"], 3)
        self.assertEqual(ctrl["raw_gen1_accepted_count"], 3)
        self.assertEqual(ctrl["dissent_aware_gen1_accepted_count"], 2)
        self.assertAlmostEqual(ctrl["dissent_aware_gen1_accept_rate_pct"], 200.0 / 3.0)
        self.assertAlmostEqual(ctrl["mean_cost_usd"], 0.20)

        treat = te["treatments"][0]
        self.assertEqual(treat["n"], 6)
        self.assertEqual(treat["n_cost_valid"], 2)
        self.assertEqual(treat["n_cost_excluded"], 4)
        self.assertAlmostEqual(treat["mean_cost_usd"], 0.10)
        self.assertAlmostEqual(treat["deltas_vs_control"]["cost_saved_pct"], 50.0)
        conn.close()

    def test_srm_chi_square_erfc_and_flagging(self) -> None:
        balanced = atr.compute_two_arm_srm(50, 50, expected_treatment_pct=50.0)
        self.assertAlmostEqual(balanced["chi_square"], 0.0)
        self.assertAlmostEqual(balanced["p_value"], 1.0)
        self.assertFalse(balanced["srm_flagged"])

        mild = atr.compute_two_arm_srm(60, 40, expected_treatment_pct=50.0)
        self.assertAlmostEqual(mild["chi_square"], 4.0)
        self.assertAlmostEqual(mild["p_value"], math.erfc(math.sqrt(2.0)))
        self.assertFalse(mild["srm_flagged"])

        severe = atr.compute_two_arm_srm(80, 20, expected_treatment_pct=50.0)
        self.assertAlmostEqual(severe["chi_square"], 36.0)
        self.assertAlmostEqual(severe["p_value"], math.erfc(math.sqrt(18.0)))
        self.assertLess(severe["p_value"], 0.001)
        self.assertTrue(severe["srm_flagged"])
        self.assertEqual(severe["status"], "SRM_ALERT")

        # Verify DB integration triggers SRM_ALERT on skewed cohort.
        conn = sqlite3.connect(":memory:")
        _create_exact_schema(conn, with_cost_valid=False)
        for i in range(45):
            _insert_trial(conn, trial_id=f"srm-c-{i}", arm="control", mode="ab")
        for i in range(5):
            _insert_trial(conn, trial_id=f"srm-t-{i}", arm="treatment", mode="ab")
        rep = atr.analyze_connection(conn)
        self.assertTrue(rep["srm"]["global_all_modes"]["srm_flagged"])
        self.assertTrue(rep["srm"]["cohorts"][0]["ab_mode_only"]["srm_flagged"])
        conn.close()

    def test_per_hook_swarm_calibration_no_baseline_fallback_and_model_split(self) -> None:
        conn = sqlite3.connect(":memory:")
        _create_exact_schema(conn, with_cost_valid=False)

        # swm-A / cost_router / v5xs: 2 actual-labeled (1 exact @ 0.9, 1 wrong @ 0.8) + 3 baseline-only!
        _insert_obs_and_outcome(
            conn,
            decision_id="d1",
            hook="cost_router",
            model="models/gemini-v5xs-decision",
            ab_group="v5xs",
            swarm_id="swm-A",
            predicted_label="complex",
            confidence=0.90,
            baseline_label="standard",
            actual_label="complex",
        )
        _insert_obs_and_outcome(
            conn,
            decision_id="d2",
            hook="cost_router",
            model="models/gemini-v5xs-decision",
            ab_group="v5xs",
            swarm_id="swm-A",
            predicted_label="standard",
            confidence=0.80,
            baseline_label="standard",
            actual_label="complex",
        )
        for i in range(3, 6):
            _insert_obs_and_outcome(
                conn,
                decision_id=f"d{i}-base-only",
                hook="cost_router",
                model="models/gemini-v5xs-decision",
                ab_group="v5xs",
                swarm_id="swm-A",
                predicted_label="standard",
                confidence=0.95,
                baseline_label="standard",
                actual_label="",  # NO actual label! Must NOT fall back to baseline_label!
            )

        # swm-A / cost_router / v4xs: baseline-only -> actual_accuracy and brier MUST be None!
        _insert_obs_and_outcome(
            conn,
            decision_id="d6-v4",
            hook="cost_router",
            model="models/gemini-v4xs-decisions",
            ab_group="v4xs",
            swarm_id="swm-A",
            predicted_label="standard",
            confidence=0.90,
            baseline_label="standard",
            actual_label="",
        )

        # swm-B / cost_router / v5xs: separate SwarmID must stay separate
        _insert_obs_and_outcome(
            conn,
            decision_id="d7-swmb",
            hook="cost_router",
            model="models/gemini-v5xs-decision",
            ab_group="v5xs",
            swarm_id="swm-B",
            predicted_label="trivial",
            confidence=1.0,
            baseline_label="trivial",
            actual_label="trivial",
        )

        # Distinct custom model in swm-A must NOT merge with v5xs/v4xs
        _insert_obs_and_outcome(
            conn,
            decision_id="d8-custom",
            hook="dissent_triage",
            model="models/custom-decision-v2",
            ab_group="",
            swarm_id="swm-A",
            predicted_label="override_accept",
            predicted_bool=1,
            confidence=0.70,
            actual_label="reject_or_abort",  # Distinct Choice labels must never conflate!
            actual_bool=1,
        )

        rep = atr.analyze_connection(conn)
        groups = rep["hook_calibration"]["by_swarm_and_model"]
        by_key = {
            (g["hook"], g["swarm_id"], g["model_arm"], g["model"]): g for g in groups
        }

        g_a_v5 = by_key[("cost_router", "swm-A", "v5xs", "models/gemini-v5xs-decision")]
        self.assertEqual(g_a_v5["n_total"], 5)
        self.assertEqual(g_a_v5["n_actual_labeled"], 2)
        self.assertEqual(g_a_v5["n_baseline_only"], 3)
        self.assertAlmostEqual(g_a_v5["actual_accuracy"], 0.5)
        # Brier strictly over the 2 actual-labeled rows: ((0.9-1)^2 + (0.8-0)^2)/2 = 0.325
        self.assertAlmostEqual(g_a_v5["brier"], 0.325)
        self.assertAlmostEqual(g_a_v5["baseline_agreement"], 0.8)

        g_a_v4 = by_key[("cost_router", "swm-A", "v4xs", "models/gemini-v4xs-decisions")]
        self.assertEqual(g_a_v4["n_actual_labeled"], 0)
        self.assertEqual(g_a_v4["n_baseline_only"], 1)
        self.assertIsNone(g_a_v4["actual_accuracy"])
        self.assertIsNone(g_a_v4["brier"])
        self.assertAlmostEqual(g_a_v4["baseline_agreement"], 1.0)

        g_b_v5 = by_key[("cost_router", "swm-B", "v5xs", "models/gemini-v5xs-decision")]
        self.assertEqual(g_b_v5["n_actual_labeled"], 1)
        self.assertAlmostEqual(g_b_v5["actual_accuracy"], 1.0)
        self.assertAlmostEqual(g_b_v5["brier"], 0.0)

        g_custom = by_key[("dissent_triage", "swm-A", "other", "models/custom-decision-v2")]
        self.assertEqual(g_custom["actual_correct"], 0)
        self.assertAlmostEqual(g_custom["actual_accuracy"], 0.0)
        self.assertEqual(rep["totals"]["outcomes_total"], 8)
        self.assertEqual(rep["totals"]["outcomes_joined"], 8)
        self.assertEqual(atr.classify_model_rank("gpt-5-mini"), 1)
        self.assertEqual(atr.classify_model_rank("gpt-5-nano"), 1)
        conn.close()

    def test_rank1_cheap_tier_rule_of_three_warnings_and_descriptive_flag(self) -> None:
        # 1) n = 10 (< 60 and < 300): both <=5% and <=1% warnings
        conn10 = sqlite3.connect(":memory:")
        _create_exact_schema(conn10, with_cost_valid=False)
        for i in range(10):
            _insert_trial(
                conn10,
                trial_id=f"r1-10-{i}",
                category="model_tier",
                checkpoint_group="next-tier",
                arm="control",
                initial_model="flash-lite",
                final_model="flash-lite",
            )
        rep10 = atr.analyze_connection(conn10)
        b10 = rep10["cheap_tier_baseline"]["buckets"]["rank_1_all"]
        self.assertTrue(b10["descriptive_only"])
        self.assertEqual(b10["n"], 10)
        self.assertFalse(b10["supports_le_5pct_failure_claim"])
        self.assertFalse(b10["supports_le_1pct_failure_claim"])
        self.assertEqual(len(b10["warnings"]), 1)
        self.assertIn("60", b10["warnings"][0])
        self.assertIn("300", b10["warnings"][0])
        conn10.close()

        # 2) n = 75 (60 <= n < 300): <=5% supported, <=1% warning emitted
        conn75 = sqlite3.connect(":memory:")
        _create_exact_schema(conn75, with_cost_valid=False)
        for i in range(75):
            _insert_trial(
                conn75,
                trial_id=f"r1-75-{i}",
                category="model_tier",
                checkpoint_group="next-tier",
                arm="control",
                initial_model="flash-lite",
                final_model="flash-lite",
            )
        rep75 = atr.analyze_connection(conn75)
        b75 = rep75["cheap_tier_baseline"]["buckets"]["rank_1_all"]
        self.assertTrue(b75["descriptive_only"])
        self.assertTrue(b75["supports_le_5pct_failure_claim"])
        self.assertFalse(b75["supports_le_1pct_failure_claim"])
        self.assertEqual(len(b75["warnings"]), 1)
        self.assertIn("300", b75["warnings"][0])
        conn75.close()

        # 3) n = 305 (>= 300): zero rule-of-three warnings, still descriptive_only=True
        conn305 = sqlite3.connect(":memory:")
        _create_exact_schema(conn305, with_cost_valid=False)
        for i in range(305):
            _insert_trial(
                conn305,
                trial_id=f"r1-305-{i}",
                category="model_tier",
                checkpoint_group="next-tier",
                arm="control",
                initial_model="flash-lite",
                final_model="flash-lite",
            )
        rep305 = atr.analyze_connection(conn305)
        b305 = rep305["cheap_tier_baseline"]["buckets"]["rank_1_all"]
        self.assertTrue(b305["descriptive_only"])
        self.assertTrue(b305["supports_le_5pct_failure_claim"])
        self.assertTrue(b305["supports_le_1pct_failure_claim"])
        self.assertEqual(b305["warnings"], [])
        conn305.close()

    def test_readonly_file_and_cli_execution(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "jev_shadow.db"
            conn = sqlite3.connect(db_path)
            _create_exact_schema(conn, with_cost_valid=True)
            for i in range(25):
                _insert_trial(
                    conn,
                    trial_id=f"cli-c-{i}",
                    category="model_tier",
                    checkpoint_group="next-tier",
                    arm="control",
                    initial_model="flash-lite",
                    final_model="flash-lite",
                    cost_estimate_usd=0.02,
                    cost_valid=1,
                )
            for i in range(5):
                _insert_trial(
                    conn,
                    trial_id=f"cli-t-{i}",
                    category="model_tier",
                    checkpoint_group="next-tier",
                    arm="treatment",
                    initial_model="MODEL_SYNTH_PRO_NEXT",
                    final_model="MODEL_SYNTH_FLASH_NEXT",
                    cost_estimate_usd=0.05,
                    cost_valid=1,
                )
            _insert_obs_and_outcome(
                conn,
                decision_id="cli-obs-1",
                hook="cost_router",
                model="models/gemini-v5xs-decision",
                ab_group="v5xs",
                swarm_id="swm-cli",
                predicted_label="trivial",
                confidence=0.92,
                baseline_label="trivial",
                actual_label="trivial",
            )
            conn.commit()
            conn.close()

            # Make file strictly read-only to confirm mode=ro never attempts writes.
            os.chmod(db_path, stat.S_IRUSR | stat.S_IRGRP | stat.S_IROTH)
            try:
                ro_conn = atr.open_sqlite_readonly(db_path)
                try:
                    with self.assertRaises(sqlite3.OperationalError):
                        ro_conn.execute(
                            "CREATE TABLE should_fail (x INTEGER)"
                        )
                finally:
                    ro_conn.close()

                proc_json = subprocess.run(
                    [
                        sys.executable,
                        str(SCRIPT_DIR / "analyze_taper_replay.py"),
                        "--db",
                        str(db_path),
                        "--json",
                    ],
                    capture_output=True,
                    text=True,
                    check=True,
                )
                payload = json.loads(proc_json.stdout)
                self.assertEqual(payload["totals"]["taper_trials_valid"], 30)
                self.assertTrue(payload["srm"]["global_all_modes"]["srm_flagged"])
                self.assertEqual(
                    payload["hook_calibration"]["by_swarm_and_model"][0]["swarm_id"],
                    "swm-cli",
                )
                self.assertTrue(
                    payload["cheap_tier_baseline"]["buckets"]["rank_1_all"][
                        "descriptive_only"
                    ]
                )

                proc_text = subprocess.run(
                    [
                        sys.executable,
                        str(SCRIPT_DIR / "analyze_taper_replay.py"),
                        "--db",
                        str(db_path),
                    ],
                    capture_output=True,
                    text=True,
                    check=True,
                )
                self.assertIn("Category-Isolated Taper Cohorts", proc_text.stdout)
                self.assertIn("SRM_ALERT", proc_text.stdout)
                self.assertIn("RULE-OF-THREE WARNING", proc_text.stdout)
                self.assertIn("swm-cli", proc_text.stdout)
            finally:
                os.chmod(db_path, stat.S_IWUSR | stat.S_IRUSR)

    def test_profile_index_fallback_arm_mode_isolation_and_strict_cost(self) -> None:
        prof_idx = atr.ProfileModelIndex.from_dict(
            {
                "buckets": [
                    {"bucket_id": "synth-lite", "roles": ["lite"]},
                    {"bucket_id": "synth-next", "roles": ["next"]},
                    {"bucket_id": "synth-zeta", "roles": ["secondary"]},
                ],
                "models": [
                    {
                        "code": "MODEL_SYNTH_Q1",
                        "alias": "q-lite",
                        "label": "Synth Q Lite",
                        "checkpoint": "q-lite",
                        "rank": 1,
                        "bucket_id": "synth-lite",
                    },
                    {
                        "code": "MODEL_SYNTH_Q2",
                        "alias": "q-flash",
                        "label": "Synth Q Flash",
                        "checkpoint": "zeta",
                        "rank": 2,
                        "bucket_id": "synth-next",
                    },
                    {
                        "code": "MODEL_SYNTH_Q4",
                        "alias": "q-pro",
                        "label": "Synth Q Pro",
                        "checkpoint": "q-pro",
                        "rank": 4,
                        "bucket_id": "synth-next",
                    },
                    {
                        "code": "MODEL_SYNTH_ZETA_LO",
                        "alias": "zeta-low",
                        "label": "Synth Zeta (Low)",
                        "checkpoint": "zeta",
                        "rank": 2,
                        "bucket_id": "synth-zeta",
                    },
                    {
                        "code": "MODEL_SYNTH_ZETA_HI",
                        "alias": "zeta-high",
                        "label": "Synth Zeta (High)",
                        "checkpoint": "zeta",
                        "rank": 3,
                        "bucket_id": "synth-zeta",
                    },
                ],
            },
            source_path="memory:synth",
        )
        self.assertEqual(atr.classify_model_rank("MODEL_SYNTH_Q1", prof_idx), 1)
        self.assertEqual(atr.classify_model_rank("MODEL_SYNTH_Q2", prof_idx), 2)
        self.assertEqual(atr.classify_model_rank("MODEL_SYNTH_Q4", prof_idx), 4)
        self.assertEqual(atr.classify_model_rank("MODEL_SYNTH_ZETA_HI", prof_idx), 3)
        self.assertEqual(
            atr.classify_obs_model_arm(
                "models/gemini-v4xs-decisions", "v5xs", fallback_used=True
            ),
            "v4xs_fallback",
        )
        self.assertEqual(
            atr.classify_obs_model_arm(
                "models/gemini-v4xs-decisions", "v5xs", fallback_used=False
            ),
            "v4xs",
        )

        conn = sqlite3.connect(":memory:")
        _create_exact_schema(conn, with_cost_valid=True)
        # Mode=shadow huge outlier must NOT pool into mode=ab treatment.
        _insert_trial(
            conn,
            trial_id="z-shadow",
            category="thinking_effort",
            checkpoint_group="zeta",
            arm="treatment",
            mode="shadow",
            initial_model="MODEL_SYNTH_ZETA_HI",
            final_model="MODEL_SYNTH_ZETA_HI",
            cost_estimate_usd=280.0,
            cost_valid=1,
        )
        # Mode=ab control & treatment with opaque IDs + escalated cross-tier final_model allowed.
        _insert_trial(
            conn,
            trial_id="z-c1",
            category="thinking_effort",
            checkpoint_group="zeta",
            arm="control",
            mode="ab",
            initial_model="MODEL_SYNTH_ZETA_HI",
            final_model="MODEL_SYNTH_ZETA_HI",
            cost_estimate_usd=2.0,
            cost_valid=1,
        )
        _insert_trial(
            conn,
            trial_id="z-t1",
            category="thinking_effort",
            checkpoint_group="zeta",
            arm="treatment",
            mode="ab",
            initial_model="MODEL_SYNTH_ZETA_HI",
            final_model="MODEL_SYNTH_Q4",  # escalated off-ladder -> allowed
            escalation_count=1,
            cost_estimate_usd=1.0,
            cost_valid=1,
        )
        # Zero-cost missing telemetry with NULL cost_valid -> excluded; non-token substring kept.
        _insert_trial(
            conn,
            trial_id="z-t2-zero",
            category="thinking_effort",
            checkpoint_group="zeta",
            arm="treatment",
            mode="ab",
            initial_model="MODEL_SYNTH_ZETA_HI",
            final_model="MODEL_SYNTH_ZETA_HI",
            cost_estimate_usd=0.0,
            total_tokens=0,
            thinking_tokens=0,
            total_model_calls=0,
            cost_valid=None,
        )
        _insert_trial(
            conn,
            trial_id="z-t3-null",
            category="thinking_effort",
            checkpoint_group="zeta",
            arm="treatment",
            mode="ab",
            initial_model="MODEL_SYNTH_ZETA_LO",
            final_model="MODEL_SYNTH_ZETA_LO",
            notes="not_remote_total_tokens_only",
            cost_estimate_usd=3.0,
            cost_valid=None,
        )
        # Unescalated cross-category opaque model mix -> rejected!
        _insert_trial(
            conn,
            trial_id="z-bad",
            category="model_tier",
            checkpoint_group="next-tier",
            arm="treatment",
            mode="ab",
            initial_model="MODEL_SYNTH_Q2",
            final_model="MODEL_SYNTH_ZETA_HI",
            escalation_count=0,
            cost_estimate_usd=1.0,
            cost_valid=1,
        )
        # Rank-1 opaque model trial
        _insert_trial(
            conn,
            trial_id="r1-q",
            category="model_tier",
            checkpoint_group="next-tier",
            arm="control",
            mode="ab",
            initial_model="MODEL_SYNTH_Q1",
            final_model="MODEL_SYNTH_Q1",
            cost_estimate_usd=0.05,
            cost_valid=1,
        )
        # v4xs fallback on v5xs-assigned row
        conn.execute(
            """INSERT INTO jev_observations (
                decision_id, hook, question_id, question_type, model, ab_group,
                fallback_used, swarm_id, task_name, run_id, node_id,
                predicted_label, confidence, created_at_ns
            ) VALUES ('fb-1', 'cost_router', 'q', 'choice', 'models/gemini-v4xs-decisions', 'v5xs',
                      1, 'swm-fb', 't', 'swm-fb', 'n', 'standard', 0.8, 1765000000000000000)"""
        )
        conn.commit()

        rep = atr.analyze_connection(conn, profile_index=prof_idx)
        self.assertEqual(rep["totals"]["cross_category_rejected"], 1)
        self.assertEqual(rep["taper_cohorts"]["rejected_trials"][0]["trial_id"], "z-bad")
        zeta_ab = [
            c
            for c in rep["taper_cohorts"]["cohorts"]
            if c["checkpoint_group"] == "zeta" and c["mode"] == "ab"
        ][0]
        tr = zeta_ab["treatments"][0]
        self.assertEqual(tr["n_cost_valid"], 2)  # 1.0 and 3.0; 0.0 excluded; $280 shadow isolated
        self.assertEqual(tr["n_cost_valid_null"], 2)
        self.assertAlmostEqual(tr["mean_cost_usd"], 2.0)
        self.assertAlmostEqual(tr["median_cost_usd"], 2.0)
        self.assertEqual(tr["cost_excluded_reasons"].get("zero_cost_missing_telemetry"), 1)
        self.assertEqual(rep["cheap_tier_baseline"]["buckets"]["rank_1_all"]["n"], 1)
        self.assertEqual(rep["srm"]["observations_v4xs_fallback_count"], 1)
        self.assertEqual(
            rep["hook_calibration"]["by_swarm_and_model"][0]["model_arm"], "v4xs_fallback"
        )

        # strict_cost_valid=True excludes NULL rows too.
        rep_strict = atr.analyze_connection(conn, profile_index=prof_idx, strict_cost_valid=True)
        zeta_ab_s = [
            c
            for c in rep_strict["taper_cohorts"]["cohorts"]
            if c["checkpoint_group"] == "zeta" and c["mode"] == "ab"
        ][0]
        self.assertEqual(zeta_ab_s["treatments"][0]["n_cost_valid"], 1)
        self.assertAlmostEqual(zeta_ab_s["treatments"][0]["mean_cost_usd"], 1.0)
        conn.close()


if __name__ == "__main__":
    unittest.main()
