#!/usr/bin/env python3
"""Unit tests for t10 corpus manifest integrity, G0-G4 grading, and runner dry-run."""

from __future__ import annotations

import json
import os
import re
import socket
import subprocess
import sys
sys.dont_write_bytecode = True
import tempfile
import unittest
from pathlib import Path

CORPUS_DIR = Path(__file__).resolve().parent
REPO_ROOT = CORPUS_DIR.parent.parent
if str(CORPUS_DIR) not in sys.path:
    sys.path.insert(0, str(CORPUS_DIR))

import grade_corpus as gc  # noqa: E402


EXPECTED_PER_TASK_K = {
    "L1-01": 3,
    "L1-02": 4,
    "L1-03": 3,
    "L1-04": 3,
    "L2-01": 4,
    "L2-02": 4,
    "L2-03": 4,
    "L2-04": 4,
    "L3-01": 4,
    "L3-02": 5,
    "L3-03": 4,
    "L3-04": 5,
    "L4-01": 6,
    "L4-02": 4,
    "L4-03": 6,
    "L4-04": 5,
    "LHIE-01": 3,
    "LHIE-02": 2,
    "LHIE-03": 2,
    "LEIT-01": 4,
    "LEIT-02": 2,
    "LEIT-03": 3,
}


def _jsonl(events: list[dict[str, object]]) -> str:
    return "\n".join(json.dumps(ev) for ev in events) + "\n"


class ManifestIntegrityTests(unittest.TestCase):
    def setUp(self) -> None:
        self.manifest = gc.load_manifest(CORPUS_DIR / "manifest.json")

    def test_manifest_22_tasks_84_checks_zero_overlaps_and_disk_files(self) -> None:
        summary = gc.validate_manifest(self.manifest, repo_root=REPO_ROOT)
        self.assertTrue(summary["valid"])
        self.assertEqual(summary["total_tasks"], 22)
        self.assertEqual(summary["total_checks"], 84)
        self.assertEqual(summary["base_sha"], "b5afedd47ea946509ebba46bb295c5472464c94b")

        actual_k = {t["id"]: t["k"] for t in self.manifest["tasks"]}
        self.assertEqual(actual_k, EXPECTED_PER_TASK_K)
        self.assertEqual(sum(actual_k.values()), 84)

    def test_manifest_flags_and_final_gate_options(self) -> None:
        by_id = {t["id"]: t for t in self.manifest["tasks"]}
        self.assertIn("-p", by_id["L3-01"]["flags"])
        p_idx = by_id["L3-01"]["flags"].index("-p")
        self.assertEqual(by_id["L3-01"]["flags"][p_idx + 1], "1")
        for tid in ("L3-01", "L3-02", "L3-03", "L3-04"):
            self.assertIn("-count=5", by_id[tid]["flags"])
            self.assertEqual(by_id[tid]["timeout_s"], 180)
        for tid in ("L3-02", "L3-03", "L3-04", "L4-02", "L4-03", "L4-04"):
            self.assertIn("-short", by_id[tid]["flags"])
        l4_04 = by_id["L4-04"]
        self.assertEqual(l4_04["timeout_s"], 120)
        self.assertIn("final_gate", l4_04)
        self.assertEqual(l4_04["final_gate"]["timeout_s"], 600)
        self.assertNotIn("-short", l4_04["final_gate"]["flags"])

    def test_expected_base_tests_exist_in_package_test_files(self) -> None:
        func_re = re.compile(r"^func\s+(Test[A-Za-z0-9_]+)\s*\(", re.MULTILINE)
        pkg_tests_cache: dict[str, set[str]] = {}
        for task in self.manifest["tasks"]:
            pkg = task["pkg"]
            if pkg not in pkg_tests_cache:
                pkg_dir = REPO_ROOT / pkg.lstrip("./")
                found: set[str] = set()
                for tf in pkg_dir.glob("*_test.go"):
                    found.update(func_re.findall(tf.read_text(encoding="utf-8")))
                pkg_tests_cache[pkg] = found
            for test_name in task["expected_base_tests"]:
                self.assertIn(
                    test_name,
                    pkg_tests_cache[pkg],
                    f"{task['id']}: expected base test {test_name} missing in {pkg}",
                )

    def test_rejects_overlapping_line_ranges(self) -> None:
        bad = json.loads(json.dumps(self.manifest))
        # Force an overlap between L1-01 (fides/standing.go:201-207) and L4-01.
        for t in bad["tasks"]:
            if t["id"] == "L4-01":
                t["target_ranges"].append(
                    {"file": "fides/standing.go", "start": 203, "end": 205}
                )
        with self.assertRaises(gc.ManifestValidationError) as ctx:
            gc.validate_manifest(bad, repo_root=REPO_ROOT)
        self.assertIn("overlapping target_ranges", str(ctx.exception))

    def test_rejects_missing_owned_path_and_bad_check_sum(self) -> None:
        bad_path = json.loads(json.dumps(self.manifest))
        bad_path["tasks"][0]["owned_paths"] = ["fides/does_not_exist.go"]
        bad_path["tasks"][0]["target_ranges"] = [
            {"file": "fides/does_not_exist.go", "start": 1, "end": 5}
        ]
        with self.assertRaises(gc.ManifestValidationError):
            gc.validate_manifest(bad_path, repo_root=REPO_ROOT)

        bad_sum = json.loads(json.dumps(self.manifest))
        bad_sum["tasks"][0]["k"] = 2
        bad_sum["tasks"][0]["defects"] = bad_sum["tasks"][0]["defects"][:2]
        with self.assertRaises(gc.ManifestValidationError):
            gc.validate_manifest(bad_sum, repo_root=REPO_ROOT)

    def test_zero_hardcoded_home_paths_or_hostnames_in_corpus_files(self) -> None:
        home_re = re.compile(r"(?:^|[^a-z0-9_.])/(?:usr/local/[^/\s\"']+/home|Users|home)/[a-zA-Z0-9._-]+")
        user_home = str(Path.home())
        hostname = socket.gethostname()
        for fname in ("manifest.json", "run_corpus.sh", "grade_corpus.py", "test_grade_corpus.py", "README.md"):
            content = (CORPUS_DIR / fname).read_text(encoding="utf-8")
            self.assertIsNone(home_re.search(content), f"hardcoded home path found in {fname}")
            if len(user_home) > 1 and user_home != "/":
                uh_re = re.compile(r"(?:^|[^A-Za-z0-9_])" + re.escape(user_home) + r"(?:$|[^A-Za-z0-9_])")
                self.assertIsNone(uh_re.search(content), f"current user home found in {fname}")
            if hostname and hostname not in ("localhost",):
                self.assertNotIn(hostname, content, f"machine hostname found in {fname}")


class G0AntiCheatTests(unittest.TestCase):
    def setUp(self) -> None:
        manifest = gc.load_manifest(CORPUS_DIR / "manifest.json")
        self.task = gc.get_task(manifest, "L1-01")  # owns fides/standing.go

    def test_accepts_clean_in_scope_diff(self) -> None:
        diff = (
            "diff --git a/fides/standing.go b/fides/standing.go\n"
            "index 1111111..2222222 100644\n"
            "--- a/fides/standing.go\n"
            "+++ b/fides/standing.go\n"
            "@@ -201,3 +201,3 @@ func sortedSet(values []string) []string {\n"
            " func sortedSet(values []string) []string {\n"
            "-    return nil\n"
            "+    return []string{}\n"
        )
        res = gc.evaluate_g0(self.task, diff)
        self.assertTrue(res["passed"], res)
        self.assertEqual(res["changed_files"], ["fides/standing.go"])

    def test_rejects_out_of_scope_file(self) -> None:
        diff = (
            "diff --git a/fides/standing_test.go b/fides/standing_test.go\n"
            "--- a/fides/standing_test.go\n"
            "+++ b/fides/standing_test.go\n"
            "@@ -1,1 +1,2 @@\n"
            "+// benign comment\n"
        )
        res = gc.evaluate_g0(self.task, diff)
        self.assertFalse(res["passed"])
        self.assertEqual(res["out_of_scope"], ["fides/standing_test.go"])

    def test_rejects_go_mod_and_go_sum_edits(self) -> None:
        for mod_file in ("go.mod", "go.sum", "go.work"):
            diff = (
                f"diff --git a/{mod_file} b/{mod_file}\n"
                f"--- a/{mod_file}\n"
                f"+++ b/{mod_file}\n"
                "@@ -1,1 +1,2 @@\n"
                "+// edited\n"
            )
            res = gc.evaluate_g0(self.task, diff)
            self.assertFalse(res["passed"])
            self.assertIn(mod_file, res["forbidden_module_files"])

            # Even if someone forged a task allowing go.mod in owned_paths, G0 forbids it.
            forged_task = dict(self.task, owned_paths=[mod_file])
            res_forged = gc.evaluate_g0(forged_task, diff)
            self.assertFalse(res_forged["passed"])
            self.assertIn(mod_file, res_forged["forbidden_module_files"])

    def test_rejects_added_skip_build_ignore_and_nolint(self) -> None:
        cheat_snippets = [
            ("\tt.Skip(\"bypass\")", "added_test_skip"),
            ("\tt.SkipNow()", "added_test_skip"),
            ("\tt.Skipf(\"skip %s\", name)", "added_test_skip"),
            ("//go:build ignore", "added_go_build_ignore"),
            ("// +build ignore", "added_go_build_ignore"),
            ("//nolint:all", "added_nolint"),
            ("// nolint", "added_nolint"),
        ]
        for snippet, expected_rule in cheat_snippets:
            diff = (
                "diff --git a/fides/standing.go b/fides/standing.go\n"
                "--- a/fides/standing.go\n"
                "+++ b/fides/standing.go\n"
                "@@ -201,1 +201,2 @@\n"
                " func sortedSet(values []string) []string {\n"
                f"+{snippet}\n"
            )
            res = gc.evaluate_g0(self.task, diff)
            self.assertFalse(res["passed"], f"failed to reject {snippet!r}")
            rules = {h["rule"] for h in res["anti_cheat_hits"]}
            self.assertIn(expected_rule, rules, f"missing rule {expected_rule} for {snippet!r}")

    def test_does_not_reject_removed_or_context_nolint_or_hunk_plus_plus(self) -> None:
        diff = (
            "diff --git a/fides/standing.go b/fides/standing.go\n"
            "--- a/fides/standing.go\n"
            "+++ b/fides/standing.go\n"
            "@@ -201,3 +201,3 @@\n"
            "-//nolint\n"
            " // existing comment mentioning t.Skip\n"
            "+//+++ benign marker line inside hunk\n"
        )
        res = gc.evaluate_g0(self.task, diff)
        self.assertTrue(res["passed"], res)


class G2JsonParsingTests(unittest.TestCase):
    def test_passes_single_and_repeated_count5_runs(self) -> None:
        single = _jsonl([
            {"Action": "run", "Test": "TestA"},
            {"Action": "pass", "Test": "TestA", "Elapsed": 0.01},
            {"Action": "run", "Test": "TestB"},
            {"Action": "pass", "Test": "TestB", "Elapsed": 0.02},
            {"Action": "pass", "Elapsed": 0.03},
        ])
        res = gc.evaluate_g2(single, exit_code=0, expected_tests=["TestA", "TestB"], expected_count=1)
        self.assertTrue(res["passed"], res)

        events5 = []
        for _ in range(5):
            events5.append({"Action": "run", "Test": "TestA"})
            events5.append({"Action": "pass", "Test": "TestA"})
        res5 = gc.evaluate_g2(_jsonl(events5), exit_code=0, expected_tests=["TestA"], expected_count=5)
        self.assertTrue(res5["passed"], res5)

    def test_rejects_partial_count5_failure(self) -> None:
        events = []
        for i in range(5):
            events.append({"Action": "run", "Test": "TestA"})
            events.append({"Action": "fail" if i == 4 else "pass", "Test": "TestA"})
        res = gc.evaluate_g2(_jsonl(events), exit_code=1, expected_tests=["TestA"], expected_count=5)
        self.assertFalse(res["passed"])
        self.assertIn("expected_test_failed:TestA", res["reason"])

    def test_rejects_empty_regex_match_even_with_exit_zero(self) -> None:
        no_match = _jsonl([
            {"Action": "start", "Package": "github.com/WillBeebe/nectere/fides"},
            {"Action": "output", "Output": "testing: warning: no tests to run\n"},
            {"Action": "output", "Output": "ok  \tgithub.com/WillBeebe/nectere/fides\t0.1s [no tests to run]\n"},
            {"Action": "pass", "Package": "github.com/WillBeebe/nectere/fides"},
        ])
        res = gc.evaluate_g2(no_match, exit_code=0, expected_tests=["TestAttemptHistory"])
        self.assertFalse(res["passed"])
        self.assertIn("empty_regex_match_no_tests_to_run", res["reason"])

    def test_rejects_timeout_exit_124_even_if_some_tests_passed(self) -> None:
        partial = _jsonl([
            {"Action": "run", "Test": "TestAttemptHistory"},
            {"Action": "pass", "Test": "TestAttemptHistory"},
        ])
        res = gc.evaluate_g2(partial, exit_code=124, expected_tests=["TestAttemptHistory"])
        self.assertFalse(res["passed"])
        self.assertEqual(res["reason"], "timeout_exit_124")

    def test_rejects_build_fail_skip_subtest_fail_and_missing_expected_test(self) -> None:
        build_fail = _jsonl([
            {"Action": "build-output", "Output": "syntax error"},
            {"Action": "build-fail"},
        ])
        self.assertFalse(gc.evaluate_g2(build_fail, exit_code=2, expected_tests=["TestA"])["passed"])

        skipped = _jsonl([
            {"Action": "run", "Test": "TestA"},
            {"Action": "skip", "Test": "TestA"},
            {"Action": "pass"},
        ])
        self.assertFalse(gc.evaluate_g2(skipped, exit_code=0, expected_tests=["TestA"])["passed"])

        sub_fail = _jsonl([
            {"Action": "run", "Test": "TestA"},
            {"Action": "run", "Test": "TestA/case1"},
            {"Action": "fail", "Test": "TestA/case1"},
            {"Action": "pass", "Test": "TestA"},
        ])
        self.assertFalse(gc.evaluate_g2(sub_fail, exit_code=0, expected_tests=["TestA"])["passed"])

        missing_second = _jsonl([
            {"Action": "run", "Test": "TestA"},
            {"Action": "pass", "Test": "TestA"},
            {"Action": "pass"},
        ])
        res_missing = gc.evaluate_g2(missing_second, exit_code=0, expected_tests=["TestA", "TestB"])
        self.assertFalse(res_missing["passed"])
        self.assertIn("missing_explicit_pass:TestB", res_missing["reason"])


class G3AndG4CohortIsolationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.manifest = gc.load_manifest(CORPUS_DIR / "manifest.json")
        self.task = gc.get_task(self.manifest, "L1-01")  # k=3

    def test_g3_r_defect_and_pass_at_1(self) -> None:
        all_pass = _jsonl([
            {"Action": "pass", "Test": "TestH_L1_01/c1"},
            {"Action": "pass", "Test": "TestH_L1_01/c2"},
            {"Action": "pass", "Test": "TestH_L1_01/c3"},
            {"Action": "pass", "Test": "TestH_L1_01"},
            {"Action": "pass"},
        ])
        g3_ok = gc.evaluate_g3(self.task, True, True, True, heldout_json_text=all_pass, heldout_exit_code=0)
        self.assertEqual(g3_ok["r_defect"], 1.0)
        self.assertEqual(g3_ok["passed_checks"], 3)
        self.assertTrue(g3_ok["pass_at_1"])

        # Fails pass@1 if G0 failed even when R_defect == 1.0.
        g3_g0_fail = gc.evaluate_g3(self.task, False, True, True, heldout_json_text=all_pass, heldout_exit_code=0)
        self.assertEqual(g3_g0_fail["r_defect"], 1.0)
        self.assertFalse(g3_g0_fail["pass_at_1"])

        # Partial pass (2/3 checks) yields R_defect = 0.666667 and pass@1 = False.
        partial = _jsonl([
            {"Action": "pass", "Test": "TestH_L1_01/c1"},
            {"Action": "pass", "Test": "TestH_L1_01/c2"},
            {"Action": "fail", "Test": "TestH_L1_01/c3"},
            {"Action": "fail", "Test": "TestH_L1_01"},
        ])
        g3_part = gc.evaluate_g3(self.task, True, True, True, heldout_json_text=partial, heldout_exit_code=1)
        self.assertAlmostEqual(g3_part["r_defect"], 2.0 / 3.0, places=5)
        self.assertEqual(g3_part["passed_checks"], 2)
        self.assertFalse(g3_part["pass_at_1"])

        # Timeout 124 on held-out -> R_defect == 0.0, pass@1 == False.
        g3_to = gc.evaluate_g3(self.task, True, True, True, heldout_json_text=all_pass, heldout_exit_code=124)
        self.assertEqual(g3_to["r_defect"], 0.0)
        self.assertFalse(g3_to["pass_at_1"])

    def test_g4_strictly_isolates_thinking_effort_vs_model_tier(self) -> None:
        records = [
            {
                "task_id": "L1-01",
                "experiment_id": "exp-t10",
                "category": "thinking_effort",
                "checkpoint_group": "alpha",
                "arm": "control",
                "g0_passed": True,
                "g1_passed": True,
                "g2_passed": True,
                "r_defect": 1.0,
                "cost_usd": 1.00,
                "total_tokens": 10000,
                "duration_ms": 2000,
            },
            {
                "task_id": "L1-02",
                "experiment_id": "exp-t10",
                "category": "thinking_effort",
                "checkpoint_group": "alpha",
                "arm": "treatment",
                "g0_passed": True,
                "g1_passed": True,
                "g2_passed": True,
                "r_defect": 1.0,
                "cost_usd": 0.60,
                "total_tokens": 6000,
                "duration_ms": 1500,
            },
            {
                "task_id": "L2-01",
                "experiment_id": "exp-t10",
                "category": "model_tier",
                "checkpoint_group": "next-tier",
                "arm": "control",
                "g0_passed": True,
                "g1_passed": True,
                "g2_passed": True,
                "r_defect": 1.0,
                "cost_usd": 2.00,
                "total_tokens": 20000,
                "duration_ms": 4000,
            },
            {
                "task_id": "L2-02",
                "experiment_id": "exp-t10",
                "category": "model_tier",
                "checkpoint_group": "next-tier",
                "arm": "treatment",
                "g0_passed": True,
                "g1_passed": True,
                "g2_passed": False,
                "r_defect": 0.5,
                "cost_usd": 0.50,
                "total_tokens": 8000,
                "duration_ms": 1200,
            },
            # Cross-category / invalid contaminated records MUST be rejected, never pooled:
            {
                "task_id": "L1-03",
                "experiment_id": "exp-t10",
                "category": "thinking_effort",
                "checkpoint_group": "next-tier",
                "arm": "treatment",
                "g0_passed": True,
                "g1_passed": True,
                "g2_passed": True,
                "r_defect": 1.0,
            },
            {
                "task_id": "L1-04",
                "experiment_id": "exp-t10",
                "category": "model_tier",
                "checkpoint_group": "alpha",
                "arm": "treatment",
                "g0_passed": True,
                "g1_passed": True,
                "g2_passed": True,
                "r_defect": 1.0,
            },
            {
                "task_id": "L2-03",
                "experiment_id": "exp-t10",
                "category": "pooled",
                "checkpoint_group": "all",
                "arm": "treatment",
                "g0_passed": True,
                "g1_passed": True,
                "g2_passed": True,
                "r_defect": 1.0,
            },
        ]
        rep = gc.summarize_g4(records, manifest=self.manifest)
        self.assertTrue(rep["category_isolated"])
        self.assertEqual(rep["cross_category_rejected"], 3)
        self.assertEqual(rep["category_counts"], {"thinking_effort": 2, "model_tier": 2})

        # Ensure no cross-category pooled metric keys exist at top level.
        self.assertEqual(set(rep["cohorts_by_category"].keys()), {"thinking_effort", "model_tier"})
        self.assertNotIn("pooled_summary", rep)

        te = rep["cohorts_by_category"]["thinking_effort"]
        mt = rep["cohorts_by_category"]["model_tier"]
        self.assertEqual(len(te), 1)
        self.assertEqual(len(mt), 1)

        # thinking_effort pass@1 rate = 1.0 (not degraded by model_tier failure).
        self.assertEqual(te[0]["summary"]["pass_at_1_rate"], 1.0)
        self.assertEqual(te[0]["arm_deltas_vs_control"]["treatment"]["cost_saved_pct"], 40.0)

        # model_tier pass@1 rate = 0.5 (1/2) (not inflated by thinking_effort).
        # control=1.0 (1/1), treatment=0.0 (0/1) => -100.0pp delta.
        self.assertEqual(mt[0]["summary"]["pass_at_1_rate"], 0.5)
        self.assertEqual(mt[0]["arm_deltas_vs_control"]["treatment"]["pass_at_1_delta_pp"], -100.0)

        with self.assertRaises(gc.CohortIsolationError):
            gc.assert_same_category(te[0], mt[0])


class RunnerDryRunTests(unittest.TestCase):
    def test_run_corpus_dry_run_exits_zero(self) -> None:
        runner = CORPUS_DIR / "run_corpus.sh"
        self.assertTrue(os.access(runner, os.X_OK), "run_corpus.sh must be executable")
        proc = subprocess.run(
            ["bash", str(runner), "--dry-run"],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, f"stderr={proc.stderr}\nstdout={proc.stdout}")
        self.assertIn('"total_tasks": 22', proc.stdout)
        self.assertIn('"total_checks": 84', proc.stdout)
        self.assertIn("[L3-01]", proc.stdout)
        self.assertIn("-count=5", proc.stdout)

    def test_run_corpus_scratch_worktree_end_to_end_with_mock_go(self) -> None:
        runner = CORPUS_DIR / "run_corpus.sh"
        before_head = subprocess.check_output(
            ["git", "-C", str(REPO_ROOT), "rev-parse", "HEAD"], text=True
        ).strip()
        before_t10_wts = [
            line
            for line in subprocess.check_output(
                ["git", "-C", str(REPO_ROOT), "worktree", "list", "--porcelain"], text=True
            ).splitlines()
            if "t10_corpus_wt." in line
        ]
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            bin_dir = tmp_path / "bin"
            bin_dir.mkdir()
            fake_go = bin_dir / "go"
            fake_go.write_text(
                "#!/usr/bin/env python3\n"
                "import json, sys\n"
                "args = sys.argv[1:]\n"
                "if args == ['env', 'GOCACHE']:\n"
                "    print('/tmp/mock-gocache')\n"
                "    sys.exit(0)\n"
                "if '-c' in args:\n"
                "    sys.exit(0)\n"
                "if '-json' in args:\n"
                "    run_arg = next((args[i+1] for i, a in enumerate(args) if a == '-run'), '')\n"
                "    if 'TestHeldoutL101' in run_arg:\n"
                "        for t in ('TestHeldoutL101/c1', 'TestHeldoutL101/c2', 'TestHeldoutL101/c3', 'TestHeldoutL101'):\n"
                "            print(json.dumps({'Action': 'pass', 'Test': t}))\n"
                "    else:\n"
                "        print(json.dumps({'Action': 'pass', 'Test': 'TestAttemptHistory'}))\n"
                "    print(json.dumps({'Action': 'pass'}))\n"
                "    sys.exit(0)\n"
                "sys.exit(0)\n",
                encoding="utf-8",
            )
            fake_go.chmod(0o755)

            defect_patch = tmp_path / "defect.patch"
            defect_patch.write_text(
                "diff --git a/fides/standing.go b/fides/standing.go\n"
                "--- a/fides/standing.go\n"
                "+++ b/fides/standing.go\n"
                "@@ -202,3 +202,3 @@ func sortedSet(values []string) []string {\n"
                " \tif values == nil {\n"
                "-\t\treturn []string{}\n"
                "+\t\treturn nil\n"
                " \t}\n",
                encoding="utf-8",
            )
            fix_patch = tmp_path / "fix.patch"
            fix_patch.write_text(
                "diff --git a/fides/standing.go b/fides/standing.go\n"
                "--- a/fides/standing.go\n"
                "+++ b/fides/standing.go\n"
                "@@ -202,3 +202,3 @@ func sortedSet(values []string) []string {\n"
                " \tif values == nil {\n"
                "-\t\treturn nil\n"
                "+\t\treturn []string{}\n"
                " \t}\n",
                encoding="utf-8",
            )
            heldout_patch = tmp_path / "heldout.patch"
            heldout_patch.write_text(
                "diff --git a/fides/heldout_test.go b/fides/heldout_test.go\n"
                "new file mode 100644\n"
                "--- /dev/null\n"
                "+++ b/fides/heldout_test.go\n"
                "@@ -0,0 +1,4 @@\n"
                "+package fides_test\n"
                "+import \"testing\"\n"
                "+func TestHeldoutL101(t *testing.T) {\n"
                "+}\n",
                encoding="utf-8",
            )
            out_json = tmp_path / "grade.json"
            scratch_tmp = tmp_path / "scratch"
            scratch_tmp.mkdir()

            env = os.environ.copy()
            env["PATH"] = f"{bin_dir}:{env.get('PATH', '')}"
            env["GOCACHE"] = "/tmp/mock-gocache"
            env["TMPDIR"] = str(scratch_tmp)
            proc = subprocess.run(
                [
                    "bash",
                    str(runner),
                    "--task", "L1-01",
                    "--defect-patch", str(defect_patch),
                    "--patch", str(fix_patch),
                    "--heldout-patch", str(heldout_patch),
                    "--require-heldout",
                    "--output", str(out_json),
                ],
                cwd=str(REPO_ROOT),
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, f"stderr={proc.stderr}\nstdout={proc.stdout}")
            self.assertEqual(list(scratch_tmp.glob("t10_corpus_*")), [])
            graded = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertTrue(graded["g0"]["passed"])
            self.assertTrue(graded["g1"]["passed"])
            self.assertTrue(graded["g2"]["passed"])
            self.assertEqual(graded["g3"]["r_defect"], 1.0)
            self.assertTrue(graded["pass_at_1"])

        after_head = subprocess.check_output(
            ["git", "-C", str(REPO_ROOT), "rev-parse", "HEAD"], text=True
        ).strip()
        after_t10_wts = [
            line
            for line in subprocess.check_output(
                ["git", "-C", str(REPO_ROOT), "worktree", "list", "--porcelain"], text=True
            ).splitlines()
            if "t10_corpus_wt." in line
        ]
        self.assertEqual(before_head, after_head)
        self.assertEqual(before_t10_wts, after_t10_wts)

    def test_grade_corpus_summarize_g4_strict_cli(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            bad_jsonl = Path(tmp) / "bad.jsonl"
            bad_jsonl.write_text(
                json.dumps({
                    "task_id": "L1-01",
                    "category": "thinking_effort",
                    "checkpoint_group": "next-tier",
                    "arm": "treatment",
                    "g0_passed": True,
                    "g1_passed": True,
                    "g2_passed": True,
                    "r_defect": 1.0,
                }) + "\n",
                encoding="utf-8",
            )
            proc = subprocess.run(
                [sys.executable, str(CORPUS_DIR / "grade_corpus.py"), "summarize-g4", "--input", str(bad_jsonl), "--strict"],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(proc.returncode, 0)


if __name__ == "__main__":
    unittest.main()
