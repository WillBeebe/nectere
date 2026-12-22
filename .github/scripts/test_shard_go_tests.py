#!/usr/bin/env python3
"""Unit tests for shard_go_tests.py partition completeness and fail-closed guarantees."""

from __future__ import annotations

import io
import os
from pathlib import Path
import re
import sys
import unittest
from unittest import mock

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import shard_go_tests as sgt  # noqa: E402


class TestParseTestList(unittest.TestCase):
    def test_parses_tests_fuzz_examples_and_ignores_ok_summary(self) -> None:
        raw = "\n".join([
            "TestAlpha",
            "TestBeta_Sub",
            "FuzzTruncateTextV3Purpose",
            "ExampleUsage",
            "ok  \tgithub.com/WillBeebe/nectere/v2/internal/swarm\t0.250s",
        ])
        self.assertEqual(
            sgt.parse_test_list(raw),
            ["TestAlpha", "TestBeta_Sub", "FuzzTruncateTextV3Purpose", "ExampleUsage"],
        )

    def test_rejects_unexpected_line_fail_closed(self) -> None:
        raw = "TestAlpha\nBenchmarkFoo\nok  \texample.com/pkg\t0.1s\n"
        with self.assertRaises(sgt.ShardError):
            sgt.parse_test_list(raw)

    def test_rejects_duplicate_tests(self) -> None:
        with self.assertRaises(sgt.ShardError):
            sgt.parse_test_list("TestAlpha\nTestAlpha\n")

    def test_rejects_empty_output(self) -> None:
        with self.assertRaises(sgt.ShardError):
            sgt.parse_test_list("?\texample.com/pkg\t[no test files]\n")


class TestPartitionTests(unittest.TestCase):
    def test_100_percent_partition_completeness_and_regex_uniqueness(self) -> None:
        names = [f"TestCase_{i:03d}" for i in range(103)] + [
            "TestCase",  # Prefix of TestCase_000 — must NOT cross-match!
            "FuzzSeed",
            "ExampleBasic",
        ]
        shards = sgt.partition_tests(names, total=6)
        self.assertEqual(len(shards), 6)

        # Strict +/-1 cardinality balance across shards.
        sizes = [len(s) for s in shards]
        self.assertLessEqual(max(sizes) - min(sizes), 1)
        self.assertEqual(sum(sizes), len(names))

        # Every test matches EXACTLY ONE compiled shard regex.
        regexes = [re.compile(sgt.build_test_regex(s)) for s in shards]
        for name in names:
            hits = [idx for idx, rx in enumerate(regexes) if rx.fullmatch(name)]
            self.assertEqual(len(hits), 1, f"{name} matched shards {hits}")

        # Unlisted prefix/suffix names must not match any shard.
        for non_member in ("TestCase_000_Extra", "TestCas", "BenchmarkCase"):
            self.assertFalse(any(rx.fullmatch(non_member) for rx in regexes))

    def test_deterministic_across_input_orderings(self) -> None:
        names = [f"TestItem_{i}" for i in range(40)]
        a = sgt.partition_tests(names, total=4)
        b = sgt.partition_tests(list(reversed(names)), total=4)
        self.assertEqual(a, b)

    def test_fails_closed_when_fewer_tests_than_shards(self) -> None:
        with self.assertRaises(sgt.ShardError):
            sgt.partition_tests(["TestA", "TestB"], total=4)

    def test_verify_test_partition_catches_drop_and_overlap(self) -> None:
        all_names = ["TestA", "TestB", "TestC", "TestD"]
        with self.assertRaises(sgt.ShardError):
            sgt.verify_test_partition(all_names, [["TestA", "TestB"], ["TestC"]])
        with self.assertRaises(sgt.ShardError):
            sgt.verify_test_partition(all_names, [["TestA", "TestB"], ["TestB", "TestC", "TestD"]])
        with self.assertRaises(sgt.ShardError):
            sgt.verify_test_partition(all_names, [["TestA", "TestB", "TestC", "TestD"], []])

    def test_regex_byte_limit_enforced(self) -> None:
        huge = [f"TestVeryLongFunctionName_{i:06d}_" + ("X" * 100) for i in range(1500)]
        with self.assertRaises(sgt.ShardError):
            sgt.build_test_regex(huge)


class TestPartitionPackages(unittest.TestCase):
    def test_parses_go_list_output(self) -> None:
        raw = "\n".join([
            "example.com/mod/a\t5\t2",
            "example.com/mod/b\t0\t0",
            "example.com/mod/c\t1\t0",
        ])
        pkgs = sgt.parse_package_list(raw)
        self.assertEqual(
            pkgs,
            [
                sgt.PackageInfo("example.com/mod/a", 7),
                sgt.PackageInfo("example.com/mod/b", 0),
                sgt.PackageInfo("example.com/mod/c", 1),
            ],
        )

    def test_balanced_lpt_partition_separates_heavy_packages_and_covers_all(self) -> None:
        pkgs = [
            sgt.PackageInfo("example.com/mod/internal/swarm", 269),
            sgt.PackageInfo("example.com/mod/internal/comlinkbridge", 101),
            sgt.PackageInfo("example.com/mod/internal/server", 96),
            sgt.PackageInfo("example.com/mod/internal/mcp", 63),
            sgt.PackageInfo("example.com/mod/internal/lifecycle", 25),
            sgt.PackageInfo("example.com/mod/internal/decisions", 22),
            sgt.PackageInfo("example.com/mod/cmd/dag-ctl", 20),
            *[sgt.PackageInfo(f"example.com/mod/pkg{i}", i % 4) for i in range(30)],
        ]
        excluded = ["example.com/mod/internal/swarm"]
        shards = sgt.partition_packages(pkgs, excluded, total=4)

        # Top 3 heaviest remaining packages must land in distinct shards.
        heavy = [
            "example.com/mod/internal/comlinkbridge",
            "example.com/mod/internal/server",
            "example.com/mod/internal/mcp",
        ]
        heavy_shards = {
            idx for idx, shard in enumerate(shards) for name in heavy if name in shard
        }
        self.assertEqual(len(heavy_shards), 3)

        # Exact partition completeness (no drops, no duplicates, excluded absent).
        flattened = [p for shard in shards for p in shard]
        self.assertEqual(len(flattened), len(set(flattened)))
        self.assertNotIn("example.com/mod/internal/swarm", flattened)
        self.assertEqual(
            set(flattened) | set(excluded),
            {p.import_path for p in pkgs},
        )

    def test_new_package_automatically_assigned_to_a_shard(self) -> None:
        base = [sgt.PackageInfo(f"example.com/mod/p{i}", 2) for i in range(8)]
        extended = base + [sgt.PackageInfo("example.com/mod/brand_new_pkg", 1)]
        shards = sgt.partition_packages(extended, [], total=4)
        hits = [idx for idx, shard in enumerate(shards) if "example.com/mod/brand_new_pkg" in shard]
        self.assertEqual(len(hits), 1)

    def test_fails_closed_on_unknown_excluded_package(self) -> None:
        pkgs = [sgt.PackageInfo(f"example.com/mod/p{i}", 1) for i in range(5)]
        with self.assertRaises(sgt.ShardError):
            sgt.partition_packages(pkgs, ["example.com/mod/does-not-exist"], total=4)

    def test_fails_closed_when_fewer_packages_than_shards(self) -> None:
        pkgs = [sgt.PackageInfo(f"example.com/mod/p{i}", 1) for i in range(3)]
        with self.assertRaises(sgt.ShardError):
            sgt.partition_packages(pkgs, [], total=4)


class TestCLI(unittest.TestCase):
    def test_cli_tests_mode(self) -> None:
        fake_out = "\n".join([f"TestFn{i}" for i in range(12)] + ["ok  \texample.com/pkg\t0.1s"])
        seen_args: list[list[str]] = []

        def fake_go(args, cwd=None):
            seen_args.append(list(args))
            return fake_out

        with mock.patch.object(sgt, "_run_go", side_effect=fake_go):
            buf = io.StringIO()
            with mock.patch.object(sys, "stdout", buf):
                rc = sgt.main(["tests", "--pkg", "./pkg", "--shard", "2", "--total", "4"])
        self.assertEqual(rc, 0)
        self.assertEqual(seen_args, [["test", "-list", sgt.DEFAULT_TEST_LIST_PATTERN, "./pkg"]])
        pattern = buf.getvalue().strip()
        rx = re.compile(pattern)
        matched = [f"TestFn{i}" for i in range(12) if rx.fullmatch(f"TestFn{i}")]
        self.assertEqual(len(matched), 3)

    def test_cli_tests_mode_with_race_propagates_flag_and_discovers_race_tests(self) -> None:
        seen_args: list[list[str]] = []

        def fake_go(args, cwd=None):
            seen_args.append(list(args))
            names = ["TestRegularA", "TestRegularB"]
            if "-race" in args:
                names.extend(["TestRaceOnlyA", "TestRaceOnlyB"])
            return "\n".join(names + ["ok  \texample.com/pkg\t0.1s"])

        matched: list[str] = []
        with mock.patch.object(sgt, "_run_go", side_effect=fake_go):
            for shard in range(2):
                buf = io.StringIO()
                with mock.patch.object(sys, "stdout", buf):
                    rc = sgt.main(["tests", "--pkg", "./pkg", "--race", "--shard", str(shard), "--total", "2"])
                self.assertEqual(rc, 0)
                rx = re.compile(buf.getvalue().strip())
                matched.extend(
                    name for name in ("TestRegularA", "TestRegularB", "TestRaceOnlyA", "TestRaceOnlyB")
                    if rx.fullmatch(name)
                )
        self.assertEqual(
            seen_args,
            [
                ["test", "-race", "-list", sgt.DEFAULT_TEST_LIST_PATTERN, "./pkg"],
                ["test", "-race", "-list", sgt.DEFAULT_TEST_LIST_PATTERN, "./pkg"],
            ],
        )
        self.assertEqual(
            sorted(matched),
            ["TestRaceOnlyA", "TestRaceOnlyB", "TestRegularA", "TestRegularB"],
        )

    def test_cli_packages_mode(self) -> None:
        pkg_list = "\n".join([
            "example.com/m/swarm\t50\t0",
            "example.com/m/a\t10\t0",
            "example.com/m/b\t10\t0",
            "example.com/m/c\t10\t0",
            "example.com/m/d\t10\t0",
        ])

        def fake_go(args, cwd=None):
            if args[:2] == ["list", "-f"]:
                return pkg_list
            if args == ["list", "./swarm"]:
                return "example.com/m/swarm\n"
            raise AssertionError(f"unexpected go args: {args}")

        seen: list[str] = []
        with mock.patch.object(sgt, "_run_go", side_effect=fake_go):
            for shard in range(4):
                buf = io.StringIO()
                with mock.patch.object(sys, "stdout", buf):
                    rc = sgt.main([
                        "packages",
                        "--exclude",
                        "./swarm",
                        "--shard",
                        str(shard),
                        "--total",
                        "4",
                    ])
                self.assertEqual(rc, 0)
                lines = [ln for ln in buf.getvalue().splitlines() if ln.strip()]
                self.assertEqual(len(lines), 1)
                seen.extend(lines)
        self.assertEqual(
            sorted(seen),
            ["example.com/m/a", "example.com/m/b", "example.com/m/c", "example.com/m/d"],
        )

    def test_cli_packages_mode_with_race_propagates_to_both_go_list_calls(self) -> None:
        seen_calls: list[list[str]] = []

        def fake_go(args, cwd=None):
            seen_calls.append(list(args))
            if args[:3] == ["list", "-race", "-f"]:
                return "\n".join([
                    "example.com/m/swarm\t50\t0",
                    "example.com/m/a\t10\t0",
                    "example.com/m/b\t10\t0",
                    "example.com/m/c\t10\t0",
                    "example.com/m/raceonly\t3\t0",
                ])
            if args == ["list", "-race", "./swarm"]:
                return "example.com/m/swarm\n"
            raise AssertionError(f"unexpected go args: {args}")

        seen_pkgs: list[str] = []
        with mock.patch.object(sgt, "_run_go", side_effect=fake_go):
            for shard in range(4):
                buf = io.StringIO()
                with mock.patch.object(sys, "stdout", buf):
                    rc = sgt.main([
                        "packages",
                        "--exclude",
                        "./swarm",
                        "--race",
                        "--shard",
                        str(shard),
                        "--total",
                        "4",
                    ])
                self.assertEqual(rc, 0)
                seen_pkgs.extend(ln for ln in buf.getvalue().splitlines() if ln.strip())

        self.assertEqual(
            seen_calls[:2],
            [
                ["list", "-race", "-f", "{{.ImportPath}}\t{{len .TestGoFiles}}\t{{len .XTestGoFiles}}", "./..."],
                ["list", "-race", "./swarm"],
            ],
        )
        self.assertEqual(
            sorted(seen_pkgs),
            ["example.com/m/a", "example.com/m/b", "example.com/m/c", "example.com/m/raceonly"],
        )

    def test_cli_invalid_shard_returns_nonzero(self) -> None:
        err = io.StringIO()
        with mock.patch.object(sys, "stderr", err):
            rc = sgt.main(["tests", "--pkg", "./pkg", "--shard", "4", "--total", "4"])
        self.assertEqual(rc, 2)
        self.assertIn("--shard", err.getvalue())


if __name__ == "__main__":
    unittest.main()
