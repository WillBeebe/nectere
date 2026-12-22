#!/usr/bin/env python3
"""Unit tests for scripts/check-dependencies.py (stdlib only, zero Go builds)."""

from __future__ import annotations

from datetime import date
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

SCRIPT_PATH = Path(__file__).resolve().with_name("check-dependencies.py")


def _load_module():
    spec = importlib.util.spec_from_file_location("check_dependencies", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


cd = _load_module()


class SemverAndPseudoVersionTests(unittest.TestCase):
    def test_semver_range_matches_go_extension_rules(self) -> None:
        cases = [
            ("1.2.2", "1.2.3", "2.0.0", False),
            ("1.2.3-rc.1", "1.2.3", "2.0.0", False),
            ("1.2.3", "1.2.3", "2.0.0", True),
            ("1.9.9", "1.2.3", "2.0.0", True),
            ("2.0.0-rc.1", "1.2.3", "2.0.0", True),
            ("2.0.0", "1.2.3", "2.0.0", False),
            ("v3.4.1-0.20261214060003-fcae66aee440", "3.4.0", "4.0.0", True),
            ("v3.4.0-0.20261214060003-fcae66aee440", "3.4.0", "4.0.0", False),
        ]
        for ver, lo, hi, want in cases:
            with self.subTest(ver=ver, lo=lo, hi=hi):
                ok, _ = cd.check_semver_range(ver, lo, hi)
                self.assertEqual(ok, want)

    def test_parse_pseudo_version(self) -> None:
        p1 = cd.parse_pseudo_version("v0.0.0-20261214172032-27ebb9b19111")
        self.assertEqual(p1, {"timestamp": "20261214172032", "revision": "27ebb9b19111"})

        p2 = cd.parse_pseudo_version("v3.4.1-0.20261214060003-fcae66aee440")
        self.assertEqual(p2, {"timestamp": "20261214060003", "revision": "fcae66aee440"})

        self.assertIsNone(cd.parse_pseudo_version("v0.1.0"))
        self.assertIsNone(cd.parse_pseudo_version("v3.4.0"))


class GoModAndGraphTests(unittest.TestCase):
    def test_parse_go_mod_requires_and_replaces(self) -> None:
        sample = """
module github.com/WillBeebe/nectere/v2

go 1.26.0

require (
\tgithub.com/WillBeebe/fabrica v0.1.0
\tgithub.com/WillBeebe/nexum/v3 v3.4.1-0.20261214060003-fcae66aee440
\tgithub.com/google/uuid v1.6.0 // indirect
)

replace github.com/WillBeebe/nexum/v3 => ../nexum
"""
        parsed = cd.parse_go_mod(sample)
        self.assertEqual(parsed["module"], "github.com/WillBeebe/nectere/v2")
        self.assertEqual(parsed["go"], "1.26.0")
        self.assertEqual(len(parsed["requires"]), 3)
        self.assertFalse(parsed["requires"][0]["indirect"])
        self.assertTrue(parsed["requires"][2]["indirect"])
        self.assertEqual(parsed["replaces"], ["github.com/WillBeebe/nexum/v3 => ../nexum"])

    def test_parse_go_list_and_diff(self) -> None:
        base_out = "\n".join(
            [
                "github.com/WillBeebe/nectere/v2",
                "github.com/WillBeebe/fabrica v0.1.0",
                "github.com/WillBeebe/nexum/v3 v3.4.0",
                "gopkg.in/yaml.v3 v3.0.1",
            ]
        )
        cur_out = "\n".join(
            [
                "github.com/WillBeebe/nectere/v2",
                "github.com/WillBeebe/fabrica v0.1.0",
                "github.com/WillBeebe/nectere-extensions v0.0.0-20261214172032-27ebb9b19111",
                "github.com/WillBeebe/nexum/v3 v3.4.1-0.20261214060003-fcae66aee440",
            ]
        )
        main_b, map_b, rep_b = cd.parse_go_list_m_all(base_out)
        main_c, map_c, rep_c = cd.parse_go_list_m_all(cur_out)
        self.assertEqual(main_b, "github.com/WillBeebe/nectere/v2")
        self.assertEqual(main_c, "github.com/WillBeebe/nectere/v2")
        self.assertEqual(rep_b, [])
        self.assertEqual(rep_c, [])

        diff = cd.diff_module_maps(map_b, map_c)
        self.assertTrue(diff["has_changes"])
        self.assertEqual(diff["unchanged_count"], 1)
        self.assertEqual(
            diff["added"],
            [
                {
                    "path": "github.com/WillBeebe/nectere-extensions",
                    "version": "v0.0.0-20261214172032-27ebb9b19111",
                    "sibling": True,
                }
            ],
        )
        self.assertEqual(
            diff["removed"],
            [{"path": "gopkg.in/yaml.v3", "version": "v3.0.1", "sibling": False}],
        )
        self.assertEqual(
            diff["changed"],
            [
                {
                    "path": "github.com/WillBeebe/nexum/v3",
                    "before": "v3.4.0",
                    "after": "v3.4.1-0.20261214060003-fcae66aee440",
                    "sibling": True,
                }
            ],
        )

    def test_parse_go_list_detects_replacements(self) -> None:
        raw = (
            "github.com/WillBeebe/nectere/v2\n"
            "github.com/WillBeebe/nexum/v3 v3.4.0 => ../nexum\n"
        )
        _, selected, replacements = cd.parse_go_list_m_all(raw)
        self.assertEqual(len(replacements), 1)
        self.assertIn("github.com/WillBeebe/nexum/v3", selected)


class ScheduleAndRepoIntegrationTests(unittest.TestCase):
    def test_stable_2_0_selection(self) -> None:
        root = SCRIPT_PATH.parent.parent
        packages = []
        for entry in json.loads((root / "extensions.lock.json").read_bytes())["packages"]:
            manifest = json.loads((root / "extensions/objects" / entry["manifest_sha256"]).read_bytes())
            packages.append({
                "name": entry["name"],
                "version": "1.2.0",
                "revision": "c03d2f938b61fc55e1fb21789489b3be2d3a11ff",
                "witness": entry.get("witness", False),
                "capabilities": manifest["capabilities"],
                "nectere": {"min": "1.29.0", "max_exclusive": "3.0.0"},
                "nexum": {"min": "3.7.0", "max_exclusive": "4.0.0"},
            })
        check = cd.check_2_0_approvals
        self.assertEqual(check("v1.2.0", 3, packages), [])
        self.assertTrue(check("v1.0.1", 3, packages))
        self.assertTrue(check("v1.2.0", 2, packages))
        self.assertTrue(check("v1.2.0", 3, packages[:-1]))
        for change in [
            {"name": "replacement"}, {"version": "1.0.0"}, {"revision": "a" * 40},
            {"witness": True}, {"capabilities": ["agent", "verifier/witness"]},
            # All four changes still admit the current runtime or kernel.
            {"nectere": {"min": "1.30.0", "max_exclusive": "3.0.0"}},
            {"nectere": {"min": "1.29.0", "max_exclusive": "4.0.0"}},
            {"nexum": {"min": "3.4.0", "max_exclusive": "4.0.0"}},
            {"nexum": {"min": "3.7.0", "max_exclusive": "3.8.0"}},
        ]:
            with self.subTest(change=change):
                self.assertTrue(check("v1.2.0", 3, [{**packages[0], **change}, *packages[1:]]))

    def test_v2_preflight_scope(self) -> None:
        root = SCRIPT_PATH.parent.parent
        gomod = cd.parse_go_mod((root / "go.mod").read_text(encoding="utf-8"))
        companion = next(r for r in gomod["requires"] if r["path"] == cd.EXTENSIONS_MODULE_PATH)
        for runtime, version, required in [
            ("2.0.0-rc.1", "v1.0.1", False),
            ("2.0.0-rc.1", "v1.2.0", True),
            ("2.0.0", "v1.0.1", True),
            ("2.0.0", "v1.2.0", True),
            ("2.0.1", "v1.2.0", False),
        ]:
            companion["version"] = version
            with self.subTest(runtime=runtime, version=version), patch.object(
                cd, "read_nectere_versions", return_value=(runtime, [])
            ), patch.object(cd, "check_2_0_approvals", return_value=["review failed"]):
                result = cd.check_extensions(root, gomod)
                self.assertEqual("review failed" in result["errors"], required)

    def test_failed_base_graph_fallback_is_offline_only(self) -> None:
        mod = "module example.com/example\nrequire example.com/dep v1.0.0\n"
        failure = {"exit_code": 1, "stderr": "download failed"}
        with patch.object(cd, "git_read_optional", return_value=mod), patch.object(
            cd, "run_cmd", return_value=failure
        ):
            for mode in ("offline", "clean-cache"):
                selected, method, note = cd.resolve_base_module_graph(
                    Path("."), "HEAD", cd.MODULES[0], mode, {}, dry_run=False
                )
                self.assertIn("download failed", note)
                if mode == "offline":
                    self.assertEqual(method, "go.mod-fallback")
                    self.assertEqual(selected, {"example.com/dep": "v1.0.0"})
                else:
                    self.assertEqual(method, "error")
                    self.assertIsNone(selected)

    def test_schedule_drift_is_detected(self) -> None:
        gomod = {
            "requires": [
                {"path": "github.com/WillBeebe/fabrica", "version": "v0.1.0", "indirect": False},
                {
                    "path": "github.com/WillBeebe/nexum/v3",
                    "version": "v3.4.1-0.20261214060003-fcae66aee440",
                    "indirect": False,
                },
            ]
        }
        rows = [
            {
                "module": "github.com/WillBeebe/fabrica",
                "pinned_version": "v0.1.0",
                "kind": "tag",
                "revision": "v0.1.0",
                "capability": "Compute admission",
                "coupled": "None",
                "owner": "Release maintainer",
                "next_review": "2026-12-21",
            },
            {
                "module": "github.com/WillBeebe/nexum/v3",
                "pinned_version": "v3.4.0",
                "kind": "tag",
                "revision": "v3.4.0",
                "capability": "Kernel",
                "coupled": "None",
                "owner": "Release maintainer",
                "next_review": "2026-12-21",
            },
        ]
        res = cd.check_schedule_alignment(gomod, rows, today=date(2026, 12, 14))
        self.assertFalse(res["ok"])
        self.assertTrue(any("nexum/v3" in err for err in res["errors"]))

    def test_live_schedule_alignment_and_module_hygiene(self) -> None:
        repo_root = SCRIPT_PATH.parent.parent
        root_gomod = cd.parse_go_mod((repo_root / "go.mod").read_text(encoding="utf-8"))
        tui_gomod = cd.parse_go_mod((repo_root / "claude/tui/go.mod").read_text(encoding="utf-8"))

        self.assertEqual(root_gomod["replaces"], [])
        self.assertEqual(tui_gomod["replaces"], [])
        self.assertFalse(
            any(r["path"].startswith(cd.SIBLING_PREFIX) for r in tui_gomod["requires"]),
            msg="claude/tui/go.mod must not import github.com/WillBeebe/* siblings",
        )

        sched_rows = cd.parse_schedule_doc(
            (repo_root / "docs/dependencies.md").read_text(encoding="utf-8")
        )
        sched = cd.check_schedule_alignment(root_gomod, sched_rows, today=date(2026, 12, 14))
        self.assertTrue(sched["ok"], msg=f"schedule errors: {sched['errors']}")
        self.assertEqual(sched["sibling_count"], len(sched_rows))
        self.assertEqual(sched["tag_count"], sum(row["kind"] == "tag" for row in sched_rows))
        self.assertEqual(
            sched["pseudo_version_count"], sum(row["kind"] == "pseudo-version" for row in sched_rows)
        )

    def test_extension_compatibility_and_artifact_writing_fixture(self) -> None:
        with tempfile.TemporaryDirectory(prefix="nectere-deps-fixture-") as tmp:
            root = Path(tmp)
            (root / ".runtime_version").write_text("1.8.0\n", encoding="utf-8")
            (root / "internal/activeconv").mkdir(parents=True)
            (root / "internal/activeconv/env.go").write_text(
                'package activeconv\nvar BinaryVersion = "1.8.0"\n', encoding="utf-8"
            )

            agent_body = b"# Sample Agent\n"
            agent_sha = cd.sha256_bytes(agent_body)
            (root / "agents/sample-agent").mkdir(parents=True)
            (root / "agents/sample-agent/agent.md").write_bytes(agent_body)

            manifest_obj = {
                "schema": 1,
                "name": "sample-agent",
                "version": "1.0.0",
                "revision": "27ebb9b19111b767f601b6c62f7e812ccb163698",
                "nectere": {"min": "1.8.0", "max_exclusive": "2.0.0"},
                "nexum": {"min": "3.4.0", "max_exclusive": "4.0.0"},
                "capabilities": ["agent"],
                "entry": "agents/sample-agent/agent.md",
                "files": [{"path": "agents/sample-agent/agent.md", "sha256": agent_sha}],
            }
            manifest_bytes = json.dumps(manifest_obj).encode("utf-8")
            manifest_sha = cd.sha256_bytes(manifest_bytes)

            index_obj = {
                "schema": 1,
                "sequence": 1,
                "packages": [
                    {
                        "name": "sample-agent",
                        "version": "1.0.0",
                        "manifest_sha256": manifest_sha,
                    }
                ],
            }
            index_bytes = json.dumps(index_obj).encode("utf-8")
            index_sha = cd.sha256_bytes(index_bytes)

            (root / "extensions/objects").mkdir(parents=True)
            (root / "extensions/index.json").write_bytes(index_bytes)
            (root / "extensions/objects" / manifest_sha).write_bytes(manifest_bytes)
            (root / "extensions/objects" / agent_sha).write_bytes(agent_body)
            (root / "extensions.lock.json").write_text(
                json.dumps({"index_sha256": index_sha, "packages": index_obj["packages"]}),
                encoding="utf-8",
            )

            gomod = {
                "requires": [
                    {
                        "path": cd.NEXUM_MODULE_PATH,
                        "version": "v3.4.1-0.20261214060003-fcae66aee440",
                        "indirect": False,
                    },
                    {
                        "path": cd.EXTENSIONS_MODULE_PATH,
                        "version": "v0.0.0-20261214172032-27ebb9b19111",
                        "indirect": False,
                    },
                ]
            }

            res = cd.check_extensions(root, gomod)
            self.assertTrue(res["ok"], msg=f"unexpected errors: {res['errors']}")
            self.assertEqual(len(res["packages"]), 1)

            # Mutating the mirrored agent file must be caught.
            (root / "agents/sample-agent/agent.md").write_bytes(b"# Modified\n")
            res_dirty = cd.check_extensions(root, gomod)
            self.assertFalse(res_dirty["ok"])
            self.assertTrue(any("mirrored file" in err for err in res_dirty["errors"]))

            # Restore and verify incompatible Nectere version is caught.
            (root / "agents/sample-agent/agent.md").write_bytes(agent_body)
            (root / ".runtime_version").write_text("2.0.0\n", encoding="utf-8")
            (root / "internal/activeconv/env.go").write_text(
                'package activeconv\nvar BinaryVersion = "2.0.0"\n', encoding="utf-8"
            )
            res_incompat = cd.check_extensions(root, gomod)
            self.assertFalse(res_incompat["ok"])
            self.assertTrue(any("nectere range incompatible" in err for err in res_incompat["errors"]))

            # Verify write_artifacts produces manifest, module lists, report, and SHA256SUMS.
            out_dir = root / "out"
            sample_manifest = {
                "schema": 1,
                "ok": True,
                "environment": {
                    "timestamp_utc": "2026-12-14T18:00:00Z",
                    "mode": "static",
                    "git_sha": "deadbeef",
                    "git_ref": "main",
                    "go_version": "",
                    "platform": "test/test",
                },
                "modules": {
                    "root": {
                        "go_version": "1.26.0",
                        "selected_count": 2,
                        "selected_modules": {cd.NEXUM_MODULE_PATH: "v3.4.1-0.20261214060003-fcae66aee440"},
                        "sibling_modules": {cd.NEXUM_MODULE_PATH: "v3.4.1-0.20261214060003-fcae66aee440"},
                        "verify_ok": None,
                        "tidy_diff_clean": None,
                        "ok": True,
                    },
                    "claude/tui": {
                        "go_version": "1.26.0",
                        "selected_count": 1,
                        "selected_modules": {"github.com/charmbracelet/bubbletea": "v1.3.11"},
                        "sibling_modules": {},
                        "verify_ok": None,
                        "tidy_diff_clean": None,
                        "ok": True,
                    },
                },
                "schedule": {
                    "ok": True,
                    "sibling_count": 1,
                    "tag_count": 0,
                    "pseudo_version_count": 1,
                    "warnings": [],
                },
                "extensions": {
                    "ok": True,
                    "module_version": "v0.0.0-20261214172032-27ebb9b19111",
                    "nectere_version": "1.8.0",
                    "sequence": 1,
                    "packages": [{"name": "sample-agent", "version": "1.0.0", "manifest_sha256": manifest_sha}],
                },
                "comparisons": [],
                "tests": [],
                "errors": [],
            }
            report_md = cd.format_markdown_report(sample_manifest)
            written = cd.write_artifacts(
                out_dir,
                sample_manifest,
                {
                    "root": "github.com/WillBeebe/nectere/v2\n",
                    "claude/tui": "github.com/WillBeebe/nectere/claude/tui\n",
                },
                report_md,
            )
            for fname in (
                "dependencies-manifest.json",
                "root-modules.txt",
                "claude-tui-modules.txt",
                "dependencies-report.md",
                "SHA256SUMS",
            ):
                self.assertIn(fname, written)
                self.assertTrue((out_dir / fname).is_file())

            # Verify every line in SHA256SUMS matches its file on disk.
            for line in (out_dir / "SHA256SUMS").read_text(encoding="utf-8").splitlines():
                digest, fname = line.split("  ", 1)
                self.assertEqual(digest, cd.sha256_file(out_dir / fname))


if __name__ == "__main__":
    unittest.main()
