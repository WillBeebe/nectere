#!/usr/bin/env python3
"""Unit and schema-compatibility tests for scripts/audit_fides_gate0.py."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import tempfile
import unittest

SCRIPTS_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPTS_DIR.parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import audit_fides_gate0 as gate0  # noqa: E402


def _extract_go_raw_const(go_file: Path, const_name: str) -> str:
    text = go_file.read_text(encoding="utf-8")
    pattern = re.compile(
        rf"\b{re.escape(const_name)}\s*=\s*`(.*?)`",
        re.DOTALL,
    )
    match = pattern.search(text)
    if not match:
        raise AssertionError(f"failed to locate `{const_name}` backtick literal in {go_file}")
    return match.group(1)


def _create_real_shadow_db(db_path: Path) -> tuple[str, str]:
    taper_schema = _extract_go_raw_const(
        REPO_ROOT / "internal" / "decisions" / "taper_store.go",
        "taperTrialsSchema",
    )
    shadow_schema = _extract_go_raw_const(
        REPO_ROOT / "internal" / "decisions" / "store.go",
        "shadowStoreSchema",
    )
    conn = sqlite3.connect(str(db_path))
    try:
        conn.executescript(shadow_schema)
        conn.executescript(taper_schema)
        conn.commit()
    finally:
        conn.close()
    return shadow_schema, taper_schema


def _insert_taper_trial(
    conn: sqlite3.Connection,
    *,
    trial_id: str,
    experiment_id: str = "exp-gate0",
    category: str = "model_tier",
    checkpoint_group: str = "next-tier",
    arm: str = "control",
    swarm_id: str = "swm-1",
    task_name: str = "task-a",
    mode: str = "ab",
    strategy: str = "model_tier",
    start_profile: str = "fast_standard",
    initial_model: str = "MODEL_SYNTH_PRO_NEXT",
    final_model: str = "MODEL_SYNTH_PRO_NEXT",
    start_decision_id: str = "",
    outcome_status: str = "accepted",
    notes: str = "",
    switches_json: str = "",
    cost_estimate_usd: float = 0.05,
    total_tokens: int = 1000,
    input_tokens: int = 700,
    output_tokens: int = 300,
    total_model_calls: int = 2,
    generation: int = 1,
    accepted: int = 1,
    gen1_accepted: int = 1,
    created_at_ns: int = 1_700_000_000_000_000_000,
) -> None:
    conn.execute(
        """
        INSERT INTO jev_taper_trials (
            trial_id, experiment_id, category, checkpoint_group, arm,
            swarm_id, task_name, mode, strategy, start_profile,
            initial_model, final_model, start_decision_id, outcome_status, notes, switches_json,
            cost_estimate_usd, total_tokens, input_tokens, output_tokens,
            total_model_calls, generation, accepted, gen1_accepted, created_at_ns
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            trial_id,
            experiment_id,
            category,
            checkpoint_group,
            arm,
            swarm_id,
            task_name,
            mode,
            strategy,
            start_profile,
            initial_model,
            final_model,
            start_decision_id,
            outcome_status,
            notes,
            switches_json,
            cost_estimate_usd,
            total_tokens,
            input_tokens,
            output_tokens,
            total_model_calls,
            generation,
            accepted,
            gen1_accepted,
            created_at_ns,
        ),
    )


def _write_jsonl(path: Path, records: list[dict]) -> None:
    lines = [json.dumps(rec) for rec in records]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


class AuditFidesGate0Tests(unittest.TestCase):
    def test_empty_db_insufficient_data(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)

            # 1. Completely blank SQLite file (no tables).
            blank_db = tmp / "blank.db"
            sqlite3.connect(str(blank_db)).close()
            proc_blank = subprocess.run(
                [sys.executable, str(SCRIPTS_DIR / "audit_fides_gate0.py"), "--db", str(blank_db), "--json"],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc_blank.returncode, 0, proc_blank.stderr)
            rep_blank = json.loads(proc_blank.stdout)
            self.assertEqual(rep_blank["verdict"], "INSUFFICIENT_DATA")
            self.assertEqual(rep_blank["totals"]["total_attempts"], 0)
            self.assertFalse(rep_blank["uses_model_names_as_live_routing_weights"])
            self.assertTrue(rep_blank["read_only"])
            self.assertIn("Single-operator trust domain", rep_blank["single_operator_domain_disclaimer"])

            # 2. Real Go schema tables with zero rows.
            empty_schema_db = tmp / "jev_shadow.db"
            _create_real_shadow_db(empty_schema_db)
            proc_schema = subprocess.run(
                [sys.executable, str(SCRIPTS_DIR / "audit_fides_gate0.py"), "--db", str(empty_schema_db), "--json"],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc_schema.returncode, 0, proc_schema.stderr)
            rep_schema = json.loads(proc_schema.stdout)
            self.assertEqual(rep_schema["verdict"], "INSUFFICIENT_DATA")
            self.assertEqual(rep_schema["totals"]["total_attempts"], 0)
            self.assertEqual(
                rep_schema["source"]["tables_present"],
                ["jev_taper_trials", "jev_observations", "jev_outcomes"],
            )

    def test_real_taper_store_schema_compatibility_and_read_only_safety(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "jev_shadow.db"
            _create_real_shadow_db(db_path)

            conn = sqlite3.connect(str(db_path))
            try:
                taper_cols = {
                    row[1]
                    for row in conn.execute("PRAGMA table_info(jev_taper_trials)").fetchall()
                }
                expected_cols = {
                    "trial_id",
                    "experiment_id",
                    "category",
                    "checkpoint_group",
                    "arm",
                    "swarm_id",
                    "task_name",
                    "mode",
                    "strategy",
                    "start_profile",
                    "initial_model",
                    "final_model",
                    "start_decision_id",
                    "outcome_status",
                    "notes",
                    "switches_json",
                    "cost_estimate_usd",
                    "interrupt_overhead_ms",
                    "duration_ms",
                    "total_tokens",
                    "input_tokens",
                    "output_tokens",
                    "thinking_tokens",
                    "total_model_calls",
                    "heavy_model_calls",
                    "light_model_calls",
                    "switch_count",
                    "shadow_switch_count",
                    "escalation_count",
                    "generation",
                    "dissent_count",
                    "rework_count",
                    "graph_difficulty_prior",
                    "initial_difficulty",
                    "accepted",
                    "gen1_accepted",
                    "started_at_ns",
                    "completed_at_ns",
                    "created_at_ns",
                }
                self.assertTrue(expected_cols.issubset(taper_cols), taper_cols ^ expected_cols)

                base_ns = 1_700_000_000_000_000_000
                # 50 trials in one dense cell: 35 train (>=30), 15 held-out.
                # Link start_decision_id into jev_observations + jev_outcomes to verify no double-counting.
                for i in range(50):
                    dec_id = f"dec-start-{i:03d}"
                    notes = ""
                    cost = 0.04
                    outcome_status = "accepted"
                    accepted = 1
                    if i == 0:
                        notes = "remote_total_tokens_only"
                        cost = 0.0
                    elif i == 1:
                        notes = "remote_tokens_unavailable"
                        cost = 0.0
                        outcome_status = "incomplete"
                        accepted = 0
                    _insert_taper_trial(
                        conn,
                        trial_id=f"exp:model_tier:swm-{i:03d}:task_alpha",
                        swarm_id=f"swm-{i:03d}",
                        task_name="task_alpha",
                        start_profile="fast_standard",
                        start_decision_id=dec_id,
                        outcome_status=outcome_status,
                        notes=notes,
                        cost_estimate_usd=cost,
                        total_tokens=0 if i == 1 else 2500,
                        accepted=accepted,
                        gen1_accepted=accepted,
                        created_at_ns=base_ns + i * 1_000_000_000,
                    )
                    conn.execute(
                        """
                        INSERT INTO jev_observations (
                            decision_id, hook, question_id, question_type, model,
                            swarm_id, task_name, predicted_label, confidence, created_at_ns
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            dec_id,
                            "task_start_router",
                            "start_profile",
                            "choice",
                            "models/gemini-v5xs-decision",
                            f"swm-{i:03d}",
                            "task_alpha",
                            "fast_standard",
                            0.91,
                            base_ns + i * 1_000_000_000,
                        ),
                    )
                    conn.execute(
                        """
                        INSERT INTO jev_outcomes (
                            decision_id, hook, baseline_label, actual_label, outcome_success, created_at_ns
                        ) VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        (
                            dec_id,
                            "task_start_router",
                            "frontier_heavy",
                            "fast_standard",
                            1 if accepted else 0,
                            base_ns + i * 1_000_000_000 + 100,
                        ),
                    )

                # Add unlinked jev_observations across two different hooks on the same task_name
                # to ensure distinct hooks do not cross-collide as F5 label flips.
                for hook_name, lbl in (("cost_router", "standard"), ("dag_reflex", "none")):
                    obs_id = f"obs-{hook_name}-1"
                    conn.execute(
                        """
                        INSERT INTO jev_observations (
                            decision_id, hook, question_id, question_type, model,
                            swarm_id, task_name, predicted_label, error_text, created_at_ns
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            obs_id,
                            hook_name,
                            "q",
                            "choice",
                            "models/gemini-v5xs-decision",
                            "swm-extra",
                            "task_shared",
                            lbl,
                            "deadline exceeded" if hook_name == "dag_reflex" else "",
                            base_ns + 100 * 1_000_000_000,
                        ),
                    )
                    conn.execute(
                        """
                        INSERT INTO jev_outcomes (
                            decision_id, hook, actual_label, outcome_success, created_at_ns
                        ) VALUES (?, ?, ?, ?, ?)
                        """,
                        (
                            obs_id,
                            hook_name,
                            lbl,
                            1,
                            base_ns + 100 * 1_000_000_000 + 100,
                        ),
                    )
                conn.commit()
            finally:
                conn.close()

            db_path.chmod(0o444)
            digest_before = hashlib.sha256(db_path.read_bytes()).hexdigest()

            proc = subprocess.run(
                [sys.executable, str(SCRIPTS_DIR / "audit_fides_gate0.py"), "--db", str(db_path), "--json"],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            digest_after = hashlib.sha256(db_path.read_bytes()).hexdigest()
            self.assertEqual(digest_before, digest_after)

            rep = json.loads(proc.stdout)
            self.assertEqual(rep["source"]["row_counts"]["jev_taper_trials"], 50)
            self.assertEqual(rep["source"]["row_counts"]["jev_observations"], 52)
            self.assertEqual(rep["source"]["row_counts"]["linked_observations_merged"], 50)
            self.assertEqual(rep["totals"]["total_attempts"], 52)
            self.assertEqual(rep["f5_label_stability"]["flipped_attempt_keys"], 0)
            # 2 remote_unbilled trials + 1 dag_reflex deadline error = 3/52.
            self.assertEqual(rep["infra_remote_unbilled"]["affected_attempts"], 3)
            self.assertEqual(rep["infra_remote_unbilled"]["remote_unbilled_attempts"], 2)
            self.assertEqual(rep["infra_remote_unbilled"]["infra_error_or_blocked_attempts"], 1)

    def test_pass_to_e_t08_1_happy_path(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "happy.db"
            _create_real_shadow_db(db_path)

            conn = sqlite3.connect(str(db_path))
            try:
                base_ns = 1_700_000_000_000_000_000
                # 100 rows in one dense cell -> 70 train (>= 30), 30 held-out (100% coverage).
                for i in range(100):
                    _insert_taper_trial(
                        conn,
                        trial_id=f"happy-{i:03d}",
                        swarm_id=f"swm-{i:03d}",
                        task_name="code_edit",
                        start_profile="fast_standard",
                        outcome_status="accepted",
                        accepted=1,
                        gen1_accepted=1,
                        created_at_ns=base_ns + i * 1_000_000_000,
                    )
                conn.commit()
            finally:
                conn.close()

            proc = subprocess.run(
                [sys.executable, str(SCRIPTS_DIR / "audit_fides_gate0.py"), "--db", str(db_path), "--json"],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            rep = json.loads(proc.stdout)
            self.assertEqual(rep["verdict"], "PASS_TO_E_T08_1")
            self.assertFalse(rep["f1_sparsity"]["killed"])
            self.assertFalse(rep["f5_label_stability"]["killed"])
            self.assertAlmostEqual(rep["f1_sparsity"]["heldout_coverage"], 1.0, places=6)
            self.assertEqual(rep["f1_sparsity"]["dense_train_cells"], 1)
            self.assertEqual(
                sum(b["train_attempts"] for b in rep["cell_coverage_histogram"]),
                rep["totals"]["train_attempts"],
            )
            self.assertEqual(
                sum(b["heldout_attempts"] for b in rep["cell_coverage_histogram"]),
                rep["totals"]["heldout_attempts"],
            )
            self.assertAlmostEqual(
                sum(b["heldout_share"] for b in rep["cell_coverage_histogram"]),
                1.0,
                places=6,
            )

    def test_f1_kill_below_30_percent_heldout_coverage(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            db_path = tmp / "f1_kill.db"
            _create_real_shadow_db(db_path)

            conn = sqlite3.connect(str(db_path))
            try:
                base_ns = 1_700_000_000_000_000_000
                # 100 attempts: 70 train, 30 held-out.
                # Train has 30 attempts in cell_dense and 40 sparse attempts across 40 distinct task kinds.
                # Held-out has 8 attempts in cell_dense and 22 in unseen cells -> 8/30 = 26.67% < 30%.
                for i in range(30):
                    _insert_taper_trial(
                        conn,
                        trial_id=f"dense-tr-{i:03d}",
                        swarm_id=f"swm-dtr-{i:03d}",
                        task_name="dense_kind",
                        start_profile="",
                        strategy="",
                        created_at_ns=base_ns + i * 1_000_000_000,
                    )
                for i in range(40):
                    _insert_taper_trial(
                        conn,
                        trial_id=f"sparse-tr-{i:03d}",
                        swarm_id=f"swm-str-{i:03d}",
                        task_name=f"sparse_kind_{i:03d}",
                        start_profile="",
                        strategy="",
                        created_at_ns=base_ns + (30 + i) * 1_000_000_000,
                    )
                for i in range(8):
                    _insert_taper_trial(
                        conn,
                        trial_id=f"dense-ho-{i:03d}",
                        swarm_id=f"swm-dho-{i:03d}",
                        task_name="dense_kind",
                        start_profile="",
                        strategy="",
                        created_at_ns=base_ns + (70 + i) * 1_000_000_000,
                    )
                for i in range(22):
                    _insert_taper_trial(
                        conn,
                        trial_id=f"unseen-ho-{i:03d}",
                        swarm_id=f"swm-uho-{i:03d}",
                        task_name=f"unseen_kind_{i:03d}",
                        start_profile="",
                        strategy="",
                        created_at_ns=base_ns + (78 + i) * 1_000_000_000,
                    )
                conn.commit()
            finally:
                conn.close()

            proc = subprocess.run(
                [sys.executable, str(SCRIPTS_DIR / "audit_fides_gate0.py"), "--db", str(db_path), "--json"],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            rep = json.loads(proc.stdout)
            self.assertEqual(rep["verdict"], "KILL_EARLY")
            self.assertTrue(rep["f1_sparsity"]["killed"])
            self.assertFalse(rep["f5_label_stability"]["killed"])
            self.assertEqual(rep["f1_sparsity"]["heldout_covered_attempts"], 8)
            self.assertEqual(rep["f1_sparsity"]["heldout_attempts"], 30)
            self.assertAlmostEqual(rep["f1_sparsity"]["heldout_coverage"], 8 / 30, places=6)
            self.assertEqual(rep["f1_sparsity"]["heldout_unseen_cell_attempts"], 22)

            # JSONL variant with sparse cells and --min-cell-attempts override.
            jsonl_path = tmp / "sparse.jsonl"
            records = [
                {
                    "model": "model-a",
                    "archetype": "review",
                    "domain": f"dom-{i % 5}",
                    "outcome": "accepted",
                    "timestamp": 1000 + i,
                }
                for i in range(50)
            ]
            _write_jsonl(jsonl_path, records)
            # With default min_cell_attempts=30, 35 train rows across 5 cells -> 7 per cell (<30) -> KILL.
            proc_kill = subprocess.run(
                [sys.executable, str(SCRIPTS_DIR / "audit_fides_gate0.py"), "--input-jsonl", str(jsonl_path), "--json"],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc_kill.returncode, 0, proc_kill.stderr)
            self.assertEqual(json.loads(proc_kill.stdout)["verdict"], "KILL_EARLY")

            # With --min-cell-attempts 7, all 5 cells qualify -> PASS.
            proc_pass = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPTS_DIR / "audit_fides_gate0.py"),
                    "--input-jsonl",
                    str(jsonl_path),
                    "--min-cell-attempts",
                    "7",
                    "--json",
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc_pass.returncode, 0, proc_pass.stderr)
            self.assertEqual(json.loads(proc_pass.stdout)["verdict"], "PASS_TO_E_T08_1")

    def test_f5_kill_above_5_percent_label_instability(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)

            # 1. JSONL test: dense cell (F1 passes at 100%), 20 repeated keys with 2 flips -> 10% > 5% -> KILL.
            jsonl_path = tmp / "f5_kill.jsonl"
            records = []
            # 20 repeated attempt keys (40 rows) + 20 singletons = 60 rows (42 train, 18 held-out).
            for k in range(20):
                records.append(
                    {
                        "attempt_key": f"key-{k:02d}",
                        "generation": 1,
                        "model": "model-pro-a",
                        "task_kind": "code_edit",
                        "domain": "backend",
                        "outcome_label": "accepted",
                        "timestamp_ns": (k * 2 + 1) * 1_000_000_000,
                    }
                )
                records.append(
                    {
                        "attempt_key": f"key-{k:02d}",
                        "generation": 2,
                        "model": "model-pro-a",
                        "task_kind": "code_edit",
                        "domain": "backend",
                        "outcome_label": "rejected" if k < 2 else "accepted",
                        "timestamp_ns": (k * 2 + 2) * 1_000_000_000,
                    }
                )
            for s in range(20):
                records.append(
                    {
                        "attempt_key": f"solo-{s:02d}",
                        "generation": 1,
                        "model": "model-pro-a",
                        "task_kind": "code_edit",
                        "domain": "backend",
                        "outcome_label": "accepted",
                        "timestamp_ns": (40 + s + 1) * 1_000_000_000,
                    }
                )
            _write_jsonl(jsonl_path, records)

            proc = subprocess.run(
                [sys.executable, str(SCRIPTS_DIR / "audit_fides_gate0.py"), "--input-jsonl", str(jsonl_path), "--json"],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            rep = json.loads(proc.stdout)
            self.assertEqual(rep["verdict"], "KILL_EARLY")
            self.assertFalse(rep["f1_sparsity"]["killed"])
            self.assertTrue(rep["f5_label_stability"]["killed"])
            self.assertEqual(rep["f5_label_stability"]["repeated_attempt_keys"], 20)
            self.assertEqual(rep["f5_label_stability"]["flipped_attempt_keys"], 2)
            self.assertAlmostEqual(rep["f5_label_stability"]["label_instability_rate"], 0.10, places=6)

            # 2. SQLite test: F5 flip across generations/re-checks in jev_taper_trials.
            db_path = tmp / "f5_sqlite.db"
            _create_real_shadow_db(db_path)
            conn = sqlite3.connect(str(db_path))
            try:
                base_ns = 1_700_000_000_000_000_000
                for k in range(20):
                    for gen in (1, 2):
                        flipped = k < 2 and gen == 2
                        _insert_taper_trial(
                            conn,
                            trial_id=f"exp:model_tier:swm-{k:02d}:t1:g{gen}",
                            swarm_id=f"swm-{k:02d}",
                            task_name="t1",
                            start_profile="fast_standard",
                            generation=gen,
                            outcome_status="rejected" if flipped else "accepted",
                            accepted=0 if flipped else 1,
                            gen1_accepted=0 if flipped else 1,
                            created_at_ns=base_ns + (k * 2 + gen) * 1_000_000_000,
                        )
                for s in range(20):
                    _insert_taper_trial(
                        conn,
                        trial_id=f"exp:model_tier:swm-solo-{s:02d}:t1",
                        swarm_id=f"swm-solo-{s:02d}",
                        task_name="t1",
                        start_profile="fast_standard",
                        created_at_ns=base_ns + (50 + s) * 1_000_000_000,
                    )
                conn.commit()
            finally:
                conn.close()

            proc_db = subprocess.run(
                [sys.executable, str(SCRIPTS_DIR / "audit_fides_gate0.py"), "--db", str(db_path), "--json"],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc_db.returncode, 0, proc_db.stderr)
            rep_db = json.loads(proc_db.stdout)
            self.assertEqual(rep_db["verdict"], "KILL_EARLY")
            self.assertTrue(rep_db["f5_label_stability"]["killed"])
            self.assertEqual(rep_db["f5_label_stability"]["flipped_attempt_keys"], 2)

    def test_chronological_split_tie_break_and_boundary_thresholds(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            # Identical timestamps -> deterministic tie-break on attempt_id puts id-000..id-029 in train (30),
            # id-030..id-039 in held-out (10), even when input order is reversed.
            records_forward = []
            for i in range(40):
                # First 30 IDs belong to dense_cell; next 10 split 3 in dense_cell (=30% exact), 7 in unseen_cell.
                in_dense = i < 33
                records_forward.append(
                    {
                        "attempt_id": f"id-{i:03d}",
                        "attempt_key": f"k-{i // 2:02d}",
                        "model": "model-a",
                        "task_kind": "dense" if in_dense else f"unseen-{i}",
                        "domain": "core",
                        "outcome_label": "rejected" if i == 0 else "accepted",
                        "timestamp_ns": 1_700_000_000_000_000_000,
                    }
                )
            records_reversed = list(reversed(records_forward))

            p1 = tmp / "fwd.jsonl"
            p2 = tmp / "rev.jsonl"
            _write_jsonl(p1, records_forward)
            _write_jsonl(p2, records_reversed)

            a1, e1, m1 = gate0.load_attempts_from_jsonl(p1)
            a2, e2, m2 = gate0.load_attempts_from_jsonl(p2)
            r1 = gate0.evaluate_gate0(a1, e1, m1, min_cell_attempts=30, train_frac=0.75)
            r2 = gate0.evaluate_gate0(a2, e2, m2, min_cell_attempts=30, train_frac=0.75)

            self.assertEqual(r1["f1_sparsity"], r2["f1_sparsity"])
            self.assertEqual(r1["f5_label_stability"], r2["f5_label_stability"])
            # 30 train in dense, 3/10 = 0.30 held-out coverage (exact threshold passes),
            # and 1/20 = 0.05 label instability (exact threshold passes).
            self.assertAlmostEqual(r1["f1_sparsity"]["heldout_coverage"], 0.30, places=9)
            self.assertFalse(r1["f1_sparsity"]["killed"])
            self.assertAlmostEqual(r1["f5_label_stability"]["label_instability_rate"], 0.05, places=9)
            self.assertFalse(r1["f5_label_stability"]["killed"])
            self.assertEqual(r1["verdict"], "PASS_TO_E_T08_1")

    def test_text_output_disclaimer_and_error_handling(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            jsonl_path = tmp / "sample.jsonl"
            _write_jsonl(
                jsonl_path,
                [
                    {
                        "model": "model-a",
                        "task_kind": "verify",
                        "domain": "schema",
                        "outcome_label": "accepted",
                        "timestamp": "2026-12-14T01:00:00Z",
                    }
                ],
            )
            proc = subprocess.run(
                [sys.executable, str(SCRIPTS_DIR / "audit_fides_gate0.py"), "--input-jsonl", str(jsonl_path)],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertIn("BOUNDARY DISCLAIMER:", proc.stdout)
            self.assertIn("Single-operator trust domain only", proc.stdout)
            self.assertIn("NEVER used as live routing weights", proc.stdout)
            self.assertIn("F1 sparsity:", proc.stdout)
            self.assertIn("F5 label stability:", proc.stdout)
            self.assertIn("Infra / remote-unbilled share:", proc.stdout)
            self.assertIn("Cell coverage histogram", proc.stdout)
            self.assertIn("VERDICT: KILL_EARLY", proc.stdout)

            # Missing DB path must exit non-zero and never create a file on disk.
            missing_db = tmp / "does_not_exist.db"
            proc_missing = subprocess.run(
                [sys.executable, str(SCRIPTS_DIR / "audit_fides_gate0.py"), "--db", str(missing_db)],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(proc_missing.returncode, 0)
            self.assertFalse(missing_db.exists())

    def test_observations_only_wal_mode_f5_flip_and_pass(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "wal_obs.db"
            _create_real_shadow_db(db_path)

            writer = sqlite3.connect(str(db_path))
            try:
                writer.execute("PRAGMA journal_mode=WAL")
                base_ns = 1_700_000_000_000_000_000
                # 50 observations in one dense cell, 20 repeated attempt keys (2 per key) with 2 flips -> 10% F5 kill.
                for i in range(50):
                    key_idx = i // 2 if i < 40 else i
                    flipped = i < 40 and (i % 2 == 1) and key_idx < 2
                    did = f"obs-wal-{i:03d}"
                    writer.execute(
                        """
                        INSERT INTO jev_observations (
                            decision_id, hook, question_id, question_type, model,
                            swarm_id, task_name, predicted_label, confidence, created_at_ns
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            did,
                            "cost_router",
                            "cost_tier",
                            "choice",
                            "models/gemini-v5xs-decision",
                            "swm-wal",
                            f"task-{key_idx:02d}",
                            "standard",
                            0.90,
                            base_ns + i * 1_000_000_000,
                        ),
                    )
                    writer.execute(
                        """
                        INSERT INTO jev_outcomes (
                            decision_id, hook, actual_label, outcome_success, created_at_ns
                        ) VALUES (?, ?, ?, ?, ?)
                        """,
                        (
                            did,
                            "cost_router",
                            "complex" if flipped else "standard",
                            0 if flipped else 1,
                            base_ns + i * 1_000_000_000 + 50,
                        ),
                    )
                # Leave transaction committed in WAL while writer remains open.
                writer.commit()

                proc = subprocess.run(
                    [sys.executable, str(SCRIPTS_DIR / "audit_fides_gate0.py"), "--db", str(db_path), "--json"],
                    capture_output=True,
                    text=True,
                    check=False,
                )
                self.assertEqual(proc.returncode, 0, proc.stderr)
                rep = json.loads(proc.stdout)
                self.assertEqual(rep["totals"]["total_attempts"], 50)
                self.assertEqual(rep["f1_sparsity"]["dense_train_cells"], 1)
                self.assertFalse(rep["f1_sparsity"]["killed"])
                self.assertTrue(rep["f5_label_stability"]["killed"])
                self.assertEqual(rep["f5_label_stability"]["repeated_attempt_keys"], 20)
                self.assertEqual(rep["f5_label_stability"]["flipped_attempt_keys"], 2)
                self.assertEqual(rep["verdict"], "KILL_EARLY")
            finally:
                writer.close()


if __name__ == "__main__":
    unittest.main()
