#!/usr/bin/env python3
"""Repeatable warm-build Go test timing helper for Nectere swarm suites.

Implements the baseline and before/after measurement protocol from
docs/plans/nectere-consolidation.md:
  1. Warm the Go build cache per (suite, mode) without running tests
     (`go test [-race] -run '^$' <packages...>`).
  2. Run N uncached (`-count=1`) timed `go test -json` executions.
  3. Report non-race and `-race` runs separately with median/min/max wall times
     and rank the slowest top-level tests across runs.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import platform
import shlex
import statistics
import subprocess
import sys
import time
from typing import Any

FAST_SWARM_PACKAGES: tuple[str, ...] = (
    "./internal/swarm/model",
    "./internal/swarm/placement",
    "./internal/swarm/reviewpolicy",
    "./internal/swarm/lifecycle",
    "./internal/swarm/resources",
)

ROOT_SWARM_PACKAGES: tuple[str, ...] = ("./internal/swarm",)

SUITE_PRESETS: dict[str, tuple[tuple[str, tuple[str, ...]], ...]] = {
    "swarm": (("swarm", ROOT_SWARM_PACKAGES),),
    "fast": (("fast", FAST_SWARM_PACKAGES),),
    "both": (
        ("fast", FAST_SWARM_PACKAGES),
        ("swarm", ROOT_SWARM_PACKAGES),
    ),
}


@dataclass
class RunResult:
    run_index: int
    wall_seconds: float
    exit_code: int
    top_level_tests: dict[str, dict[str, Any]] = field(default_factory=dict)
    package_elapsed: dict[str, float] = field(default_factory=dict)
    passed: int = 0
    failed: int = 0
    skipped: int = 0
    failed_tests: list[str] = field(default_factory=list)
    non_json_lines: int = 0
    jsonl_path: str | None = None


def parse_go_test_json(raw_output: str) -> dict[str, Any]:
    """Parse `go test -json` output into top-level test and package timings."""
    top_level_tests: dict[str, dict[str, Any]] = {}
    package_elapsed: dict[str, float] = {}
    failed_tests: list[str] = []
    passed = 0
    failed = 0
    skipped = 0
    non_json_lines = 0

    for line in raw_output.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        if not stripped.startswith("{"):
            non_json_lines += 1
            continue
        try:
            ev = json.loads(stripped)
        except json.JSONDecodeError:
            non_json_lines += 1
            continue

        action = ev.get("Action")
        pkg = ev.get("Package", "")
        test_name = ev.get("Test")
        elapsed = ev.get("Elapsed")

        if action not in ("pass", "fail", "skip"):
            continue

        if test_name:
            # Rank top-level tests only; subtests contain "/".
            if "/" in test_name:
                continue
            key = f"{pkg}::{test_name}" if pkg else test_name
            top_level_tests[key] = {
                "package": pkg,
                "test": test_name,
                "action": action,
                "elapsed": float(elapsed) if elapsed is not None else 0.0,
            }
            if action == "pass":
                passed += 1
            elif action == "fail":
                failed += 1
                failed_tests.append(key)
            elif action == "skip":
                skipped += 1
        elif pkg and elapsed is not None:
            package_elapsed[pkg] = float(elapsed)

    return {
        "top_level_tests": top_level_tests,
        "package_elapsed": package_elapsed,
        "passed": passed,
        "failed": failed,
        "skipped": skipped,
        "failed_tests": failed_tests,
        "non_json_lines": non_json_lines,
    }


def collect_environment(repo_root: Path) -> dict[str, Any]:
    """Capture non-mutating toolchain and host metadata for repeatable baselines."""

    def capture(cmd: list[str]) -> str:
        try:
            proc = subprocess.run(
                cmd,
                cwd=repo_root,
                capture_output=True,
                text=True,
                check=False,
            )
            return proc.stdout.strip()
        except OSError:
            return ""

    go_version = capture(["go", "version"])
    goos = capture(["go", "env", "GOOS"])
    goarch = capture(["go", "env", "GOARCH"])
    git_head = capture(["git", "rev-parse", "--short", "HEAD"])
    git_dirty = bool(capture(["git", "status", "--porcelain"]))
    return {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "go_version": go_version,
        "goos": goos,
        "goarch": goarch,
        "platform": platform.platform(),
        "cpus": os.cpu_count() or 0,
        "git_head": git_head,
        "git_dirty": git_dirty,
    }


def build_warm_command(packages: tuple[str, ...], race: bool) -> list[str]:
    """Build the warm-build command that populates the Go test build cache."""
    cmd = ["go", "test"]
    if race:
        cmd.append("-race")
    cmd.extend(["-run", "^$"])
    cmd.extend(packages)
    return cmd


def build_timed_command(
    packages: tuple[str, ...],
    race: bool,
    short: bool,
    timeout: str,
    run_filter: str | None,
) -> list[str]:
    """Build an uncached `go test -json` command for timing measurement."""
    cmd = ["go", "test", "-json", "-count=1"]
    if short:
        cmd.append("-short")
    if race:
        cmd.append("-race")
    if timeout:
        cmd.extend(["-timeout", timeout])
    if run_filter:
        cmd.extend(["-run", run_filter])
    cmd.extend(packages)
    return cmd


def summarize_runs(
    suite_name: str,
    mode_name: str,
    packages: tuple[str, ...],
    warm_seconds: float,
    runs: list[RunResult],
    top_n: int,
) -> dict[str, Any]:
    """Aggregate wall-clock timings and rank top-level tests across runs."""
    wall_times = [r.wall_seconds for r in runs]
    by_test: dict[str, list[float]] = defaultdict(list)
    test_meta: dict[str, dict[str, str]] = {}

    for r in runs:
        for key, info in r.top_level_tests.items():
            by_test[key].append(float(info["elapsed"]))
            test_meta[key] = {
                "package": str(info["package"]),
                "test": str(info["test"]),
                "last_action": str(info["action"]),
            }

    ranked: list[dict[str, Any]] = []
    for key, samples in by_test.items():
        meta = test_meta[key]
        ranked.append(
            {
                "key": key,
                "package": meta["package"],
                "test": meta["test"],
                "last_action": meta["last_action"],
                "median_seconds": round(statistics.median(samples), 4),
                "min_seconds": round(min(samples), 4),
                "max_seconds": round(max(samples), 4),
                "samples": [round(s, 4) for s in samples],
            }
        )
    ranked.sort(key=lambda item: (-item["median_seconds"], item["key"]))

    return {
        "suite": suite_name,
        "mode": mode_name,
        "packages": list(packages),
        "warm_build_seconds": round(warm_seconds, 4),
        "runs": len(runs),
        "all_passed": all(r.exit_code == 0 for r in runs),
        "wall_seconds": {
            "median": round(statistics.median(wall_times), 4) if wall_times else 0.0,
            "min": round(min(wall_times), 4) if wall_times else 0.0,
            "max": round(max(wall_times), 4) if wall_times else 0.0,
            "samples": [round(w, 4) for w in wall_times],
        },
        "per_run": [
            {
                "run": r.run_index,
                "wall_seconds": round(r.wall_seconds, 4),
                "exit_code": r.exit_code,
                "passed": r.passed,
                "failed": r.failed,
                "skipped": r.skipped,
                "failed_tests": r.failed_tests,
                "non_json_lines": r.non_json_lines,
                "jsonl_path": r.jsonl_path,
            }
            for r in runs
        ],
        "slowest_top_level_tests": ranked[:top_n],
        "total_top_level_tests": len(ranked),
    }


def format_report(
    report: dict[str, Any],
    baseline: dict[str, Any] | None = None,
) -> str:
    """Render a readable Markdown/text timing summary separating race and non-race."""
    env = report["environment"]
    lines: list[str] = [
        "# Swarm Warm-Build Timing Report",
        "",
        f"- **Timestamp (UTC):** {env['timestamp_utc']}",
        f"- **Toolchain:** {env['go_version'] or 'unknown'} ({env['goos']}/{env['goarch']})",
        f"- **Host:** {env['platform']} ({env['cpus']} CPUs)",
        f"- **Revision:** `{env['git_head'] or 'unknown'}`"
        + (" (dirty)" if env.get("git_dirty") else ""),
        f"- **Options:** short={report['options']['short']}, runs={report['options']['runs']}, timeout={report['options']['timeout']}",
        "",
    ]

    baseline_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    if baseline:
        for res in baseline.get("results", []):
            baseline_by_key[(res.get("suite", ""), res.get("mode", ""))] = res

    for res in report["results"]:
        wall = res["wall_seconds"]
        status = "PASS" if res["all_passed"] else "FAIL"
        lines.append(f"## {res['suite']} ({res['mode']}) — {status}")
        lines.append("")
        lines.append(f"- **Packages:** `{' '.join(res['packages'])}`")
        lines.append(f"- **Warm build:** {res['warm_build_seconds']:.2f}s")
        samples_fmt = ", ".join(f"{s:.2f}s" for s in wall["samples"])
        lines.append(
            f"- **Uncached runs ({res['runs']}):** median **{wall['median']:.2f}s** "
            f"(min {wall['min']:.2f}s, max {wall['max']:.2f}s; samples: {samples_fmt})"
        )

        base = baseline_by_key.get((res["suite"], res["mode"]))
        if base:
            base_med = float(base.get("wall_seconds", {}).get("median", 0.0))
            if base_med > 0:
                delta = wall["median"] - base_med
                pct = (delta / base_med) * 100.0
                lines.append(
                    f"- **Vs baseline:** {base_med:.2f}s -> {wall['median']:.2f}s "
                    f"({delta:+.2f}s, {pct:+.1f}%)"
                )

        if not res["all_passed"]:
            failed = sorted({t for r in res["per_run"] for t in r["failed_tests"]})
            if failed:
                lines.append(f"- **Failed tests:** {', '.join(failed)}")

        slowest = res["slowest_top_level_tests"]
        if slowest:
            lines.append("")
            lines.append("| Rank | Median (s) | Min (s) | Max (s) | Status | Top-level test |")
            lines.append("| ---: | ---: | ---: | ---: | --- | --- |")
            for idx, item in enumerate(slowest, start=1):
                lines.append(
                    f"| {idx} | {item['median_seconds']:.2f} | {item['min_seconds']:.2f} "
                    f"| {item['max_seconds']:.2f} | {item['last_action']} | `{item['test']}` |"
                )
        lines.append("")

    return "\n".join(lines)


def execute_suite_mode(
    repo_root: Path,
    suite_name: str,
    packages: tuple[str, ...],
    race: bool,
    args: argparse.Namespace,
) -> dict[str, Any]:
    """Run warm build + N uncached timed `go test -json` executions."""
    mode_name = "race" if race else "non-race"
    warm_cmd = build_warm_command(packages, race=race)
    timed_cmd = build_timed_command(
        packages=packages,
        race=race,
        short=args.short,
        timeout=args.timeout,
        run_filter=args.run,
    )

    if args.dry_run:
        print(f"[dry-run] {suite_name}/{mode_name} warm:  {shlex.join(warm_cmd)}")
        for i in range(1, args.runs + 1):
            print(f"[dry-run] {suite_name}/{mode_name} run {i}: {shlex.join(timed_cmd)}")
        return {
            "suite": suite_name,
            "mode": mode_name,
            "packages": list(packages),
            "warm_build_seconds": 0.0,
            "runs": args.runs,
            "all_passed": True,
            "wall_seconds": {"median": 0.0, "min": 0.0, "max": 0.0, "samples": []},
            "per_run": [],
            "slowest_top_level_tests": [],
            "total_top_level_tests": 0,
        }

    print(f"==> Warming build ({suite_name}, {mode_name}): {shlex.join(warm_cmd)}", file=sys.stderr)
    warm_start = time.monotonic()
    warm_proc = subprocess.run(
        warm_cmd,
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    warm_elapsed = time.monotonic() - warm_start
    if warm_proc.returncode != 0:
        sys.stderr.write(warm_proc.stdout)
        sys.stderr.write(warm_proc.stderr)
        raise RuntimeError(
            f"warm build failed for {suite_name}/{mode_name} with exit code {warm_proc.returncode}"
        )
    print(f"    Warm build complete in {warm_elapsed:.2f}s", file=sys.stderr)

    out_dir: Path | None = Path(args.out_dir) if args.out_dir else None
    if out_dir is not None:
        out_dir.mkdir(parents=True, exist_ok=True)

    runs: list[RunResult] = []
    for run_idx in range(1, args.runs + 1):
        print(
            f"==> Run {run_idx}/{args.runs} ({suite_name}, {mode_name}): {shlex.join(timed_cmd)}",
            file=sys.stderr,
        )
        t0 = time.monotonic()
        proc = subprocess.run(
            timed_cmd,
            cwd=repo_root,
            capture_output=True,
            text=True,
            check=False,
        )
        wall = time.monotonic() - t0
        combined = proc.stdout
        if proc.stderr:
            combined = f"{combined}\n{proc.stderr}" if combined else proc.stderr

        jsonl_path: str | None = None
        if out_dir is not None:
            log_file = out_dir / f"{suite_name}-{mode_name}-run-{run_idx}.jsonl"
            log_file.write_text(combined, encoding="utf-8")
            jsonl_path = str(log_file)

        parsed = parse_go_test_json(proc.stdout)
        result = RunResult(
            run_index=run_idx,
            wall_seconds=wall,
            exit_code=proc.returncode,
            top_level_tests=parsed["top_level_tests"],
            package_elapsed=parsed["package_elapsed"],
            passed=parsed["passed"],
            failed=parsed["failed"],
            skipped=parsed["skipped"],
            failed_tests=parsed["failed_tests"],
            non_json_lines=parsed["non_json_lines"],
            jsonl_path=jsonl_path,
        )
        runs.append(result)
        print(
            f"    Run {run_idx}: {wall:.2f}s (exit={proc.returncode}, "
            f"pass={result.passed}, fail={result.failed}, skip={result.skipped})",
            file=sys.stderr,
        )

    return summarize_runs(
        suite_name=suite_name,
        mode_name=mode_name,
        packages=packages,
        warm_seconds=warm_elapsed,
        runs=runs,
        top_n=args.top,
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Run repeatable warm-build uncached Go test timings, capture go test -json, "
            "and rank the slowest top-level tests (reporting race and non-race separately)."
        )
    )
    parser.add_argument(
        "--suite",
        choices=tuple(SUITE_PRESETS.keys()),
        default="swarm",
        help="Target suite preset when no explicit packages are passed (default: swarm).",
    )
    parser.add_argument(
        "--mode",
        choices=("both", "non-race", "race"),
        default="both",
        help="Whether to run non-race, -race, or both separately (default: both).",
    )
    parser.add_argument(
        "--runs",
        type=int,
        default=3,
        help="Number of uncached (-count=1) timed runs per mode (default: 3).",
    )
    parser.add_argument(
        "--short",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Pass -short to timed go test runs (default: --short; use --no-short for full runs).",
    )
    parser.add_argument(
        "--timeout",
        default="45m",
        help="Per-package go test timeout (default: 45m).",
    )
    parser.add_argument(
        "--run",
        default=None,
        help="Optional -run regex filter forwarded to timed go test runs.",
    )
    parser.add_argument(
        "--top",
        type=int,
        default=20,
        help="Number of slowest top-level tests to display per mode (default: 20).",
    )
    parser.add_argument(
        "--out-dir",
        default=None,
        help="Optional directory to write raw go test -json logs and summary.json.",
    )
    parser.add_argument(
        "--summary-json",
        default=None,
        help="Optional explicit path to write the structured JSON summary.",
    )
    parser.add_argument(
        "--compare",
        default=None,
        help="Optional baseline summary.json path to compute median deltas against.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print exact warm-build and timed go test commands without executing them.",
    )
    parser.add_argument(
        "packages",
        nargs="*",
        help="Optional explicit Go package patterns overriding --suite.",
    )
    args = parser.parse_args(argv)
    if args.runs < 1:
        parser.error("--runs must be >= 1")
    if args.top < 1:
        parser.error("--top must be >= 1")
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    repo_root = Path(__file__).resolve().parent.parent

    if args.packages:
        suites: tuple[tuple[str, tuple[str, ...]], ...] = (("custom", tuple(args.packages)),)
    else:
        suites = SUITE_PRESETS[args.suite]

    modes: tuple[bool, ...]
    if args.mode == "both":
        modes = (False, True)
    elif args.mode == "non-race":
        modes = (False,)
    else:
        modes = (True,)

    baseline: dict[str, Any] | None = None
    if args.compare:
        baseline = json.loads(Path(args.compare).read_text(encoding="utf-8"))

    results: list[dict[str, Any]] = []
    any_failed = False
    for suite_name, packages in suites:
        for race in modes:
            try:
                res = execute_suite_mode(repo_root, suite_name, packages, race, args)
            except RuntimeError as exc:
                print(f"error: {exc}", file=sys.stderr)
                return 1
            results.append(res)
            if not res["all_passed"]:
                any_failed = True

    if args.dry_run:
        return 0

    report = {
        "environment": collect_environment(repo_root),
        "options": {
            "suite": args.suite if not args.packages else "custom",
            "mode": args.mode,
            "runs": args.runs,
            "short": args.short,
            "timeout": args.timeout,
            "run": args.run,
            "top": args.top,
        },
        "results": results,
    }

    summary_targets: list[Path] = []
    if args.out_dir:
        summary_targets.append(Path(args.out_dir) / "summary.json")
    if args.summary_json:
        summary_targets.append(Path(args.summary_json))
    for target in summary_targets:
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

    print(format_report(report, baseline=baseline))
    return 1 if any_failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
