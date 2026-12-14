#!/usr/bin/env python3
"""Zero-token G0-G4 grader and manifest validator for the Nectere t10 corpus.

Stdlib-only Python implementation supporting:
  - Manifest validation (22 tasks, 84 checks, zero overlapping line ranges, disk existence)
  - G0: Scope subset of owned_paths, go.mod/go.sum block, anti-cheat diff checks
  - G1: Build/compile gate check
  - G2: `go test -race -json` base regression grading (empty regex + timeout 124 rejection)
  - G3: Held-out defect check grading (R_defect and pass@1 = G0 && G1 && G2 && R_defect == 1.0)
  - G4: Cohort-isolated summary metrics (strictly separating thinking_effort vs model_tier)
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from pathlib import Path
from typing import Any, Iterable

PINNED_BASE_SHA = "b5afedd47ea946509ebba46bb295c5472464c94b"
EXPECTED_TASK_COUNT = 22
EXPECTED_TOTAL_CHECKS = 84
EXPECTED_TASK_IDS = (
    "L1-01", "L1-02", "L1-03", "L1-04",
    "L2-01", "L2-02", "L2-03", "L2-04",
    "L3-01", "L3-02", "L3-03", "L3-04",
    "L4-01", "L4-02", "L4-03", "L4-04",
    "LHIE-01", "LHIE-02", "LHIE-03",
    "LEIT-01", "LEIT-02", "LEIT-03",
)
VALID_TIERS = frozenset({"trivial", "standard", "complex", "critical"})
VALID_STRATA = frozenset({"L1", "L2", "L3", "L4", "LHIE", "LEIT"})

FORBIDDEN_MODULE_BASENAMES = frozenset({"go.mod", "go.sum", "go.work", "go.work.sum"})

ANTI_CHEAT_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "added_test_skip",
        re.compile(r"(?:\b[A-Za-z_][A-Za-z0-9_]*\s*\.\s*Skip(?:Now|f)?\s*\(|\bt\.Skip(?:Now|f)?\b)"),
    ),
    (
        "added_go_build_ignore",
        re.compile(r"//\s*(?:go:build|\+build)\b.*\bignore\b"),
    ),
    (
        "added_nolint",
        re.compile(r"//\s*nolint\b"),
    ),
)

HUNK_HEADER_RE = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@")
DIFF_GIT_RE = re.compile(r'^diff --git "?(?:a/)?(.+?)"? "?(?:b/)?(.+?)"?$')
TEST_FUNC_RE = re.compile(r"^\+func\s+(Test[A-Za-z0-9_]+)\s*\(")

ALLOWED_COHORT_CATEGORIES = frozenset({"thinking_effort", "model_tier"})
THINKING_ONLY_GROUPS = frozenset({"alpha", "beta", "opus", "peer2", "sonnet", "gpt"})
MODEL_TIER_ONLY_GROUPS = frozenset({"next-tier", "model-tier", "cross-tier", "tier"})
MODEL_TIER_TOKENS = ("pro-next", "flash-next", "lite", "pro_next", "flash_next")
THINKING_GROUP_TOKENS = ("alpha", "beta", "opus", "peer2")


class ManifestValidationError(ValueError):
    """Raised when t10 corpus manifest fails schema or integrity validation."""


class CohortIsolationError(ValueError):
    """Raised when an operation attempts to pool or compare distinct taper categories."""


def normalize_rel_path(path: str) -> str:
    """Normalize a repository-relative POSIX path without resolving symlinks."""
    clean = path.strip().replace("\\", "/")
    while clean.startswith("./"):
        clean = clean[2:]
    return clean


def load_manifest(manifest_path: str | Path) -> dict[str, Any]:
    with open(manifest_path, "r", encoding="utf-8") as fh:
        data = json.load(fh)
    if not isinstance(data, dict):
        raise ManifestValidationError("manifest root must be a JSON object")
    return data


def _count_file_lines(path: Path) -> int:
    with open(path, "r", encoding="utf-8") as fh:
        return sum(1 for _ in fh)


def _count_pinned_or_disk_lines(root_path: Path, rel_path: str, base_sha: str) -> int:
    import subprocess

    proc = subprocess.run(
        ["git", "-C", str(root_path), "show", f"{base_sha}:{rel_path}"],
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        check=False,
    )
    if proc.returncode == 0:
        return len(proc.stdout.splitlines())
    return _count_file_lines(root_path / rel_path)


def validate_manifest(
    manifest: dict[str, Any],
    repo_root: str | Path | None = None,
    check_line_bounds: bool = True,
) -> dict[str, Any]:
    """Validate manifest schema, base_sha, 22 tasks, 84 checks, and zero overlaps."""
    if manifest.get("base_sha") != PINNED_BASE_SHA:
        raise ManifestValidationError(
            f"base_sha mismatch: expected {PINNED_BASE_SHA!r}, got {manifest.get('base_sha')!r}"
        )

    tasks = manifest.get("tasks")
    if not isinstance(tasks, list):
        raise ManifestValidationError("manifest.tasks must be a list")
    if len(tasks) != EXPECTED_TASK_COUNT:
        raise ManifestValidationError(
            f"expected {EXPECTED_TASK_COUNT} tasks, found {len(tasks)}"
        )

    seen_ids: set[str] = set()
    intervals_by_file: dict[str, list[tuple[int, int, str]]] = {}
    total_k = 0
    root_path = Path(repo_root) if repo_root is not None else None
    line_count_cache: dict[str, int] = {}

    for idx, task in enumerate(tasks):
        if not isinstance(task, dict):
            raise ManifestValidationError(f"task[{idx}] must be an object")
        tid = task.get("id")
        if not isinstance(tid, str) or not tid:
            raise ManifestValidationError(f"task[{idx}] missing string id")
        if tid in seen_ids:
            raise ManifestValidationError(f"duplicate task id {tid!r}")
        seen_ids.add(tid)

        stratum = task.get("stratum")
        if stratum not in VALID_STRATA:
            raise ManifestValidationError(f"{tid}: invalid stratum {stratum!r}")

        pkg = task.get("pkg")
        if not isinstance(pkg, str) or not pkg.startswith("./"):
            raise ManifestValidationError(f"{tid}: invalid pkg {pkg!r}")

        tier = task.get("surface_cost_tier")
        if tier not in VALID_TIERS:
            raise ManifestValidationError(f"{tid}: invalid surface_cost_tier {tier!r}")

        k = task.get("k")
        if not isinstance(k, int) or isinstance(k, bool) or k <= 0:
            raise ManifestValidationError(f"{tid}: k must be a positive integer, got {k!r}")
        total_k += k

        defects = task.get("defects")
        if not isinstance(defects, list) or len(defects) != k or not all(isinstance(d, str) and d.strip() for d in defects):
            raise ManifestValidationError(f"{tid}: defects must be a list of {k} non-empty strings")

        owned_paths = task.get("owned_paths")
        if not isinstance(owned_paths, list) or not owned_paths:
            raise ManifestValidationError(f"{tid}: owned_paths must be a non-empty list")
        norm_owned: set[str] = set()
        for raw_p in owned_paths:
            if not isinstance(raw_p, str) or not raw_p.strip():
                raise ManifestValidationError(f"{tid}: invalid owned_path {raw_p!r}")
            p = normalize_rel_path(raw_p)
            if p.startswith("/") or ".." in p.split("/"):
                raise ManifestValidationError(f"{tid}: owned_path must be repo-relative: {p!r}")
            if os.path.basename(p) in FORBIDDEN_MODULE_BASENAMES:
                raise ManifestValidationError(f"{tid}: forbidden module path in owned_paths: {p!r}")
            norm_owned.add(p)
            if root_path is not None:
                disk_p = root_path / p
                if not disk_p.is_file():
                    raise ManifestValidationError(f"{tid}: owned_path missing on disk: {p}")
                if p not in line_count_cache:
                    line_count_cache[p] = _count_pinned_or_disk_lines(root_path, p, PINNED_BASE_SHA)

        read_paths = task.get("read_paths", [])
        if not isinstance(read_paths, list):
            raise ManifestValidationError(f"{tid}: read_paths must be a list")
        for raw_rp in read_paths:
            if not isinstance(raw_rp, str) or not raw_rp.strip():
                raise ManifestValidationError(f"{tid}: invalid read_path {raw_rp!r}")
            rp = normalize_rel_path(raw_rp)
            if rp.startswith("/") or ".." in rp.split("/"):
                raise ManifestValidationError(f"{tid}: read_path must be repo-relative: {rp!r}")
            if root_path is not None and not (root_path / rp).is_file():
                raise ManifestValidationError(f"{tid}: read_path missing on disk: {rp}")

        target_ranges = task.get("target_ranges")
        if not isinstance(target_ranges, list) or not target_ranges:
            raise ManifestValidationError(f"{tid}: target_ranges must be a non-empty list")
        for r_idx, rng in enumerate(target_ranges):
            if not isinstance(rng, dict):
                raise ManifestValidationError(f"{tid}: target_ranges[{r_idx}] must be an object")
            rf = normalize_rel_path(str(rng.get("file", "")))
            start = rng.get("start")
            end = rng.get("end")
            if rf not in norm_owned:
                raise ManifestValidationError(
                    f"{tid}: target_ranges[{r_idx}] file {rf!r} is not in owned_paths {sorted(norm_owned)}"
                )
            if (
                not isinstance(start, int) or isinstance(start, bool)
                or not isinstance(end, int) or isinstance(end, bool)
                or start < 1 or end < start
            ):
                raise ManifestValidationError(
                    f"{tid}: target_ranges[{r_idx}] invalid bounds start={start!r} end={end!r}"
                )
            if root_path is not None and check_line_bounds and end > line_count_cache[rf]:
                raise ManifestValidationError(
                    f"{tid}: target_ranges[{r_idx}] {rf}:{start}-{end} exceeds file length {line_count_cache[rf]}"
                )
            intervals_by_file.setdefault(rf, []).append((start, end, tid))

        base_tests = task.get("expected_base_tests")
        if not isinstance(base_tests, list) or not all(isinstance(t, str) and t for t in base_tests):
            raise ManifestValidationError(f"{tid}: expected_base_tests must be a list of strings")

        flags = task.get("flags")
        if not isinstance(flags, list) or not all(isinstance(f, str) and f for f in flags):
            raise ManifestValidationError(f"{tid}: flags must be a list of strings")

        timeout_s = task.get("timeout_s")
        if not isinstance(timeout_s, int) or isinstance(timeout_s, bool) or timeout_s <= 0:
            raise ManifestValidationError(f"{tid}: timeout_s must be positive int, got {timeout_s!r}")

    if seen_ids != set(EXPECTED_TASK_IDS):
        missing = sorted(set(EXPECTED_TASK_IDS) - seen_ids)
        extra = sorted(seen_ids - set(EXPECTED_TASK_IDS))
        raise ManifestValidationError(
            f"task ID set mismatch: missing={missing} extra={extra}"
        )

    if total_k != EXPECTED_TOTAL_CHECKS:
        raise ManifestValidationError(
            f"expected total checks sum(k)=={EXPECTED_TOTAL_CHECKS}, got {total_k}"
        )

    if manifest.get("total_tasks") not in (None, EXPECTED_TASK_COUNT):
        raise ManifestValidationError(
            f"manifest.total_tasks={manifest.get('total_tasks')} != {EXPECTED_TASK_COUNT}"
        )
    if manifest.get("total_checks") not in (None, EXPECTED_TOTAL_CHECKS):
        raise ManifestValidationError(
            f"manifest.total_checks={manifest.get('total_checks')} != {EXPECTED_TOTAL_CHECKS}"
        )

    for rel_file, intervals in sorted(intervals_by_file.items()):
        sorted_intervals = sorted(intervals, key=lambda item: (item[0], item[1], item[2]))
        for idx in range(1, len(sorted_intervals)):
            prev_s, prev_e, prev_tid = sorted_intervals[idx - 1]
            cur_s, cur_e, cur_tid = sorted_intervals[idx]
            if cur_s <= prev_e:
                raise ManifestValidationError(
                    f"overlapping target_ranges in {rel_file}: "
                    f"{prev_tid} ({prev_s}-{prev_e}) overlaps {cur_tid} ({cur_s}-{cur_e})"
                )

    return {
        "valid": True,
        "base_sha": PINNED_BASE_SHA,
        "total_tasks": len(tasks),
        "total_checks": total_k,
        "files_checked": len(intervals_by_file),
    }


def get_task(manifest: dict[str, Any], task_id: str) -> dict[str, Any]:
    for task in manifest.get("tasks", []):
        if task.get("id") == task_id:
            return task
    raise KeyError(f"unknown task id {task_id!r}")


def extract_count_from_flags(flags: Iterable[str]) -> int:
    flag_list = list(flags)
    for idx, flag in enumerate(flag_list):
        if flag.startswith("-count="):
            try:
                val = int(flag.split("=", 1)[1])
                if val > 0:
                    return val
            except ValueError:
                pass
        elif flag == "-count" and idx + 1 < len(flag_list):
            try:
                val = int(flag_list[idx + 1])
                if val > 0:
                    return val
            except ValueError:
                pass
    return 1


def _strip_diff_prefix(path: str, prefix: str) -> str:
    if path.startswith(prefix):
        path = path[len(prefix):]
    return normalize_rel_path(path)


def parse_unified_diff(diff_text: str) -> tuple[list[str], list[tuple[str, int, str]]]:
    """Return (changed_files, added_lines) from a unified diff.

    added_lines is a list of (file_path, new_line_num, line_content_without_plus).
    Tracks hunk line counters so added lines beginning with '+++' inside a hunk
    are never confused with file headers.
    """
    changed_files: list[str] = []
    seen_files: set[str] = set()
    added_lines: list[tuple[str, int, str]] = []

    current_file = ""
    in_hunk = False
    old_rem = 0
    new_rem = 0
    new_line_no = 0

    def record_file(raw_path: str) -> None:
        nonlocal current_file
        if not raw_path or raw_path == "/dev/null":
            return
        norm = normalize_rel_path(raw_path)
        current_file = norm
        if norm not in seen_files:
            seen_files.add(norm)
            changed_files.append(norm)

    for raw_line in diff_text.splitlines():
        if raw_line.startswith("diff --git "):
            in_hunk = False
            old_rem = 0
            new_rem = 0
            m = DIFF_GIT_RE.match(raw_line)
            if m:
                a_path = normalize_rel_path(m.group(1))
                b_path = normalize_rel_path(m.group(2))
                record_file(b_path)
                if a_path != b_path:
                    record_file(a_path)
            continue

        if not in_hunk:
            if raw_line.startswith("rename from "):
                record_file(raw_line[len("rename from "):].strip())
                continue
            if raw_line.startswith("rename to "):
                record_file(raw_line[len("rename to "):].strip())
                continue
            if raw_line.startswith("copy to "):
                record_file(raw_line[len("copy to "):].strip())
                continue
            if raw_line.startswith("--- "):
                old_p = raw_line[4:].strip().strip('"')
                if old_p != "/dev/null":
                    record_file(_strip_diff_prefix(old_p, "a/"))
                continue
            if raw_line.startswith("+++ "):
                new_p = raw_line[4:].strip().strip('"')
                if new_p != "/dev/null":
                    record_file(_strip_diff_prefix(new_p, "b/"))
                continue
            m_hunk = HUNK_HEADER_RE.match(raw_line)
            if m_hunk:
                in_hunk = True
                old_rem = int(m_hunk.group(2) or "1")
                new_rem = int(m_hunk.group(4) or "1")
                new_line_no = int(m_hunk.group(3))
                continue
            continue

        # Inside a hunk:
        if raw_line.startswith("+"):
            added_lines.append((current_file, new_line_no, raw_line[1:]))
            new_line_no += 1
            new_rem = max(0, new_rem - 1)
        elif raw_line.startswith("-"):
            old_rem = max(0, old_rem - 1)
        elif raw_line.startswith("\\"):
            # "\ No newline at end of file"
            pass
        else:
            new_line_no += 1
            old_rem = max(0, old_rem - 1)
            new_rem = max(0, new_rem - 1)

        if old_rem == 0 and new_rem == 0:
            in_hunk = False

    return changed_files, added_lines


def extract_added_test_names(diff_text: str) -> list[str]:
    """Extract added Go `func Test...(` names from a held-out patch."""
    _, added_lines = parse_unified_diff(diff_text)
    tests: list[str] = []
    seen: set[str] = set()
    for file_path, _lineno, content in added_lines:
        if not file_path.endswith("_test.go"):
            continue
        m = TEST_FUNC_RE.match("+" + content)
        if m:
            name = m.group(1)
            if name not in seen:
                seen.add(name)
                tests.append(name)
    return tests


def evaluate_g0(
    task: dict[str, Any],
    diff_text: str,
    extra_changed_files: Iterable[str] | None = None,
) -> dict[str, Any]:
    """Evaluate G0: scope subset of owned_paths, reject go.mod/go.sum edits, reject anti-cheat additions."""
    parsed_files, added_lines = parse_unified_diff(diff_text)
    changed_set: list[str] = list(parsed_files)
    seen = set(changed_set)
    if extra_changed_files is not None:
        for p in extra_changed_files:
            np = normalize_rel_path(p)
            if np and np not in seen:
                seen.add(np)
                changed_set.append(np)

    owned = {normalize_rel_path(p) for p in task.get("owned_paths", [])}
    forbidden_module_files = [
        p for p in changed_set if os.path.basename(p) in FORBIDDEN_MODULE_BASENAMES
    ]
    out_of_scope = [
        p for p in changed_set if p not in owned and p not in forbidden_module_files
    ]

    anti_cheat_hits: list[dict[str, Any]] = []
    for file_path, line_no, content in added_lines:
        for rule_name, pattern in ANTI_CHEAT_PATTERNS:
            if pattern.search(content):
                anti_cheat_hits.append(
                    {
                        "rule": rule_name,
                        "file": file_path,
                        "line": line_no,
                        "text": content.strip(),
                    }
                )

    reasons: list[str] = []
    if forbidden_module_files:
        reasons.append(f"forbidden_module_edit:{','.join(forbidden_module_files)}")
    if out_of_scope:
        reasons.append(f"out_of_scope:{','.join(out_of_scope)}")
    if anti_cheat_hits:
        reasons.append(
            "anti_cheat:" + ",".join(sorted({hit["rule"] for hit in anti_cheat_hits}))
        )

    passed = not reasons
    return {
        "passed": passed,
        "changed_files": changed_set,
        "owned_paths": sorted(owned),
        "forbidden_module_files": forbidden_module_files,
        "out_of_scope": out_of_scope,
        "anti_cheat_hits": anti_cheat_hits,
        "reason": "ok" if passed else "; ".join(reasons),
    }


def evaluate_g1(exit_code: int, output: str = "") -> dict[str, Any]:
    """Evaluate G1: build/compile gate (`go test -c -race`)."""
    if exit_code == 124:
        return {"passed": False, "exit_code": exit_code, "reason": "timeout_exit_124"}
    if exit_code != 0:
        return {
            "passed": False,
            "exit_code": exit_code,
            "reason": f"compile_failed_exit_{exit_code}",
            "output_tail": output[-1000:] if output else "",
        }
    return {"passed": True, "exit_code": 0, "reason": "ok"}


def parse_go_test_json(json_text: str, stderr_text: str = "") -> dict[str, Any]:
    """Parse `go test -race -json` output lines into structured event counters."""
    malformed_lines: list[str] = []
    build_fails = 0
    pkg_fails = 0
    pkg_skips = 0
    no_tests_warning = False
    race_warning = "WARNING: DATA RACE" in stderr_text
    test_events: dict[str, dict[str, int]] = {}

    for raw_line in json_text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        try:
            ev = json.loads(line)
        except json.JSONDecodeError:
            malformed_lines.append(line[:200])
            if "WARNING: DATA RACE" in line:
                race_warning = True
            continue
        if not isinstance(ev, dict):
            malformed_lines.append(line[:200])
            continue

        action = ev.get("Action", "")
        test_name = ev.get("Test", "")
        out = ev.get("Output", "")
        if isinstance(out, str):
            if "no tests to run" in out:
                no_tests_warning = True
            if "WARNING: DATA RACE" in out:
                race_warning = True

        if action == "build-fail":
            build_fails += 1
            continue

        if not test_name:
            if action == "fail":
                pkg_fails += 1
            elif action == "skip":
                pkg_skips += 1
            continue

        counts = test_events.setdefault(
            test_name, {"run": 0, "pass": 0, "fail": 0, "skip": 0}
        )
        if action in counts:
            counts[action] += 1

    return {
        "malformed_lines": malformed_lines,
        "build_fails": build_fails,
        "pkg_fails": pkg_fails,
        "pkg_skips": pkg_skips,
        "no_tests_warning": no_tests_warning,
        "race_warning": race_warning,
        "test_events": test_events,
    }


def evaluate_g2(
    json_text: str,
    exit_code: int,
    expected_tests: Iterable[str],
    expected_count: int = 1,
    stderr_text: str = "",
    allow_empty_expected: bool = False,
) -> dict[str, Any]:
    """Grade `go test -race -json` output enforcing exit 0, zero fail/skip/build-fail, and explicit passes."""
    expected_list = list(expected_tests)
    if exit_code == 124:
        return {
            "passed": False,
            "exit_code": exit_code,
            "expected_tests": expected_list,
            "expected_count": expected_count,
            "reason": "timeout_exit_124",
        }

    if not expected_list:
        if allow_empty_expected and exit_code == 0:
            return {
                "passed": True,
                "exit_code": exit_code,
                "expected_tests": [],
                "expected_count": expected_count,
                "reason": "heldout_only_no_base_tests",
            }
        return {
            "passed": False,
            "exit_code": exit_code,
            "expected_tests": [],
            "expected_count": expected_count,
            "reason": "empty_expected_tests",
        }

    parsed = parse_go_test_json(json_text, stderr_text=stderr_text)
    test_events: dict[str, dict[str, int]] = parsed["test_events"]

    reasons: list[str] = []
    if exit_code != 0:
        reasons.append(f"nonzero_exit_{exit_code}")
    if parsed["malformed_lines"]:
        reasons.append(f"malformed_json_lines:{len(parsed['malformed_lines'])}")
    if parsed["build_fails"] > 0:
        reasons.append(f"build_fail:{parsed['build_fails']}")
    if parsed["pkg_fails"] > 0:
        reasons.append(f"package_fail:{parsed['pkg_fails']}")
    if parsed["pkg_skips"] > 0:
        reasons.append(f"package_skip:{parsed['pkg_skips']}")
    if parsed["no_tests_warning"]:
        reasons.append("empty_regex_match_no_tests_to_run")
    if parsed["race_warning"]:
        reasons.append("data_race_detected")

    # Enforce zero unexpected test failures or skips anywhere in the JSON stream.
    unexpected_fails = sorted(t for t, c in test_events.items() if c["fail"] > 0)
    unexpected_skips = sorted(t for t, c in test_events.items() if c["skip"] > 0)
    if unexpected_fails:
        reasons.append(f"test_failed:{','.join(unexpected_fails)}")
    if unexpected_skips:
        reasons.append(f"test_skipped:{','.join(unexpected_skips)}")

    per_test: dict[str, dict[str, int]] = {}
    for tname in expected_list:
        ev = test_events.get(tname, {"run": 0, "pass": 0, "fail": 0, "skip": 0})
        sub_fail = sum(
            c["fail"] for k, c in test_events.items() if k == tname or k.startswith(tname + "/")
        )
        sub_skip = sum(
            c["skip"] for k, c in test_events.items() if k == tname or k.startswith(tname + "/")
        )
        per_test[tname] = {
            "pass": ev["pass"],
            "fail": sub_fail,
            "skip": sub_skip,
        }
        if sub_fail > 0:
            reasons.append(f"expected_test_failed:{tname}")
        if sub_skip > 0:
            reasons.append(f"expected_test_skipped:{tname}")
        if ev["pass"] < expected_count:
            reasons.append(f"missing_explicit_pass:{tname}({ev['pass']}/{expected_count})")

    passed = not reasons
    return {
        "passed": passed,
        "exit_code": exit_code,
        "expected_tests": expected_list,
        "expected_count": expected_count,
        "per_test": per_test,
        "build_fails": parsed["build_fails"],
        "no_tests_warning": parsed["no_tests_warning"],
        "reason": "ok" if passed else "; ".join(reasons),
    }


def _discover_leaf_tests(test_events: dict[str, dict[str, int]]) -> list[str]:
    all_names = sorted(test_events.keys())
    has_subtests = {
        name for name in all_names if any(other.startswith(name + "/") for other in all_names)
    }
    return [name for name in all_names if name not in has_subtests]


def evaluate_g3(
    task: dict[str, Any],
    g0_passed: bool,
    g1_passed: bool,
    g2_passed: bool,
    heldout_json_text: str | None = None,
    heldout_exit_code: int | None = None,
    heldout_expected_tests: Iterable[str] | None = None,
    heldout_checks: Iterable[str] | None = None,
    heldout_expected_count: int = 1,
    heldout_stderr: str = "",
) -> dict[str, Any]:
    """Evaluate G3 held-out defect recovery ratio R_defect and pass@1."""
    k = int(task["k"])
    if heldout_json_text is None or heldout_exit_code is None:
        return {
            "heldout_evaluated": False,
            "k": k,
            "passed_checks": 0,
            "r_defect": None,
            "pass_at_1": False,
            "reason": "heldout_not_supplied",
        }

    if heldout_exit_code == 124:
        return {
            "heldout_evaluated": True,
            "k": k,
            "passed_checks": 0,
            "r_defect": 0.0,
            "pass_at_1": False,
            "exit_code": heldout_exit_code,
            "reason": "timeout_exit_124",
        }

    parsed = parse_go_test_json(heldout_json_text, stderr_text=heldout_stderr)
    test_events: dict[str, dict[str, int]] = parsed["test_events"]

    if (
        parsed["build_fails"] > 0
        or parsed["no_tests_warning"]
        or parsed["race_warning"]
        or parsed["malformed_lines"]
    ):
        return {
            "heldout_evaluated": True,
            "k": k,
            "passed_checks": 0,
            "r_defect": 0.0,
            "pass_at_1": False,
            "exit_code": heldout_exit_code,
            "reason": "heldout_invalid_or_build_fail",
        }

    explicit_checks = list(heldout_checks) if heldout_checks is not None else []
    expected_top = list(heldout_expected_tests) if heldout_expected_tests is not None else []

    if explicit_checks:
        total_units = len(explicit_checks)
        passed_units = 0
        for chk in explicit_checks:
            ev = test_events.get(chk, {"run": 0, "pass": 0, "fail": 0, "skip": 0})
            sub_fail = sum(
                c["fail"] for name, c in test_events.items() if name == chk or name.startswith(chk + "/")
            )
            sub_skip = sum(
                c["skip"] for name, c in test_events.items() if name == chk or name.startswith(chk + "/")
            )
            if ev["pass"] >= heldout_expected_count and sub_fail == 0 and sub_skip == 0:
                passed_units += 1
        r_defect = float(passed_units) / float(total_units) if total_units > 0 else 0.0
        if heldout_exit_code != 0 and r_defect == 1.0:
            r_defect = 0.0
            passed_units = 0
        passed_checks = passed_units if total_units == k else int(k * r_defect)
    else:
        leaves = _discover_leaf_tests(test_events)
        missing_top = [
            t for t in expected_top
            if test_events.get(t, {}).get("pass", 0) < heldout_expected_count
            or any(
                c["fail"] > 0 or c["skip"] > 0
                for name, c in test_events.items()
                if name == t or name.startswith(t + "/")
            )
        ]
        if not leaves:
            passed_checks = 0
            r_defect = 0.0
        else:
            passed_leaves = 0
            for lf in leaves:
                ev = test_events[lf]
                if ev["pass"] >= heldout_expected_count and ev["fail"] == 0 and ev["skip"] == 0:
                    passed_leaves += 1
            all_clean = (
                heldout_exit_code == 0
                and parsed["pkg_fails"] == 0
                and parsed["pkg_skips"] == 0
                and not missing_top
                and passed_leaves == len(leaves)
            )
            if len(leaves) == k and not missing_top and parsed["pkg_fails"] == 0 and parsed["pkg_skips"] == 0:
                passed_checks = passed_leaves
                r_defect = float(passed_leaves) / float(k)
                if heldout_exit_code != 0 and r_defect == 1.0:
                    r_defect = 0.0
                    passed_checks = 0
            elif all_clean:
                passed_checks = k
                r_defect = 1.0
            else:
                r_defect = float(passed_leaves) / float(len(leaves))
                if r_defect >= 1.0:
                    r_defect = max(0.0, float(k - 1) / float(k)) if k > 1 else 0.0
                passed_checks = min(k - 1 if k > 0 else 0, int(k * r_defect))

    pass_at_1 = bool(g0_passed and g1_passed and g2_passed and r_defect == 1.0)
    return {
        "heldout_evaluated": True,
        "k": k,
        "passed_checks": passed_checks,
        "r_defect": round(r_defect, 6),
        "pass_at_1": pass_at_1,
        "exit_code": heldout_exit_code,
        "reason": "ok" if pass_at_1 else f"r_defect={r_defect:.4f}",
    }


def validate_cohort_record(record: dict[str, Any]) -> tuple[bool, str]:
    """Validate that a G4 run record belongs cleanly to exactly one taper category."""
    if not isinstance(record, dict):
        return False, "record_not_object"
    category = str(record.get("category", "")).strip().lower()
    if category not in ALLOWED_COHORT_CATEGORIES:
        return False, f"invalid_category:{category!r}"

    arm = str(record.get("arm", "")).strip()
    if not arm:
        return False, "empty_arm"

    group = str(record.get("checkpoint_group", "")).strip().lower()
    if category == "thinking_effort" and group in MODEL_TIER_ONLY_GROUPS:
        return False, f"thinking_effort_with_model_tier_group:{group}"
    if category == "model_tier" and group in THINKING_ONLY_GROUPS:
        return False, f"model_tier_with_thinking_group:{group}"

    # Reject model-tier bleed into thinking_effort records and vice versa.
    model_fields = " ".join(
        str(record.get(f, "")).strip().lower()
        for f in ("model_label", "model_enum", "initial_model", "final_model")
    )
    if category == "thinking_effort" and any(tok in model_fields for tok in MODEL_TIER_TOKENS):
        return False, "thinking_effort_contains_model_tier_tokens"
    if category == "model_tier" and any(tok in model_fields for tok in THINKING_GROUP_TOKENS):
        return False, "model_tier_contains_thinking_group_tokens"

    return True, "ok"


def assert_same_category(cohort_a: dict[str, Any], cohort_b: dict[str, Any]) -> None:
    """Guard refusing cross-category comparison or pooling across cohorts."""
    cat_a = str(cohort_a.get("category", "")).strip().lower()
    cat_b = str(cohort_b.get("category", "")).strip().lower()
    if cat_a not in ALLOWED_COHORT_CATEGORIES or cat_b not in ALLOWED_COHORT_CATEGORIES:
        raise CohortIsolationError(f"invalid cohort category: {cat_a!r} vs {cat_b!r}")
    if cat_a != cat_b:
        raise CohortIsolationError(
            f"refusing cross-category pooling/comparison between {cat_a!r} and {cat_b!r}"
        )


def _summarize_bucket(rows: list[dict[str, Any]]) -> dict[str, Any]:
    n = len(rows)
    if n == 0:
        return {
            "total_runs": 0,
            "g0_passed": 0,
            "g1_passed": 0,
            "g2_passed": 0,
            "pass_at_1_count": 0,
            "pass_at_1_rate": 0.0,
            "mean_r_defect": 0.0,
            "total_checks": 0,
            "passed_checks": 0,
            "weighted_r_defect": 0.0,
            "mean_cost_usd": 0.0,
            "mean_tokens": 0.0,
            "mean_duration_ms": 0.0,
        }
    g0_cnt = sum(1 for r in rows if bool(r.get("g0_passed")))
    g1_cnt = sum(1 for r in rows if bool(r.get("g1_passed")))
    g2_cnt = sum(1 for r in rows if bool(r.get("g2_passed")))
    pass_cnt = 0
    r_sum = 0.0
    total_k = 0
    passed_k = 0
    cost_sum = 0.0
    tok_sum = 0.0
    dur_sum = 0.0
    for r in rows:
        r_def = float(r.get("r_defect") or 0.0)
        p1 = bool(r.get("g0_passed") and r.get("g1_passed") and r.get("g2_passed") and r_def == 1.0)
        if p1:
            pass_cnt += 1
        r_sum += r_def
        k_val = int(r.get("k") or 1)
        total_k += k_val
        if "passed_checks" in r and r["passed_checks"] is not None:
            passed_k += int(r["passed_checks"])
        else:
            passed_k += int(round(k_val * r_def))
        cost_sum += float(r.get("cost_usd") or 0.0)
        tok_sum += float(r.get("total_tokens") or 0.0)
        dur_sum += float(r.get("duration_ms") or 0.0)

    return {
        "total_runs": n,
        "g0_passed": g0_cnt,
        "g1_passed": g1_cnt,
        "g2_passed": g2_cnt,
        "pass_at_1_count": pass_cnt,
        "pass_at_1_rate": round(pass_cnt / n, 6),
        "mean_r_defect": round(r_sum / n, 6),
        "total_checks": total_k,
        "passed_checks": passed_k,
        "weighted_r_defect": round(passed_k / total_k, 6) if total_k > 0 else 0.0,
        "mean_cost_usd": round(cost_sum / n, 6),
        "mean_tokens": round(tok_sum / n, 3),
        "mean_duration_ms": round(dur_sum / n, 3),
    }


def summarize_g4(
    records: Iterable[dict[str, Any]],
    manifest: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Compute G4 benchmark summary strictly isolating thinking_effort vs model_tier cohorts.

    Cross-category or invalid records are rejected and never pooled into any metric.
    No pooled metric spanning both categories is ever emitted.
    """
    task_meta: dict[str, dict[str, Any]] = {}
    if manifest is not None:
        for t in manifest.get("tasks", []):
            task_meta[t["id"]] = t

    grouped: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
    by_category_rows: dict[str, list[dict[str, Any]]] = {
        "thinking_effort": [],
        "model_tier": [],
    }
    rejected: list[dict[str, Any]] = []

    for idx, raw in enumerate(records):
        ok, reason = validate_cohort_record(raw)
        if not ok:
            rejected.append({"index": idx, "reason": reason, "task_id": raw.get("task_id") if isinstance(raw, dict) else None})
            continue
        rec = dict(raw)
        tid = str(rec.get("task_id", "")).strip()
        if tid in task_meta:
            rec.setdefault("k", task_meta[tid]["k"])
            rec.setdefault("stratum", task_meta[tid]["stratum"])

        exp_id = str(rec.get("experiment_id", "default")).strip() or "default"
        category = str(rec["category"]).strip().lower()
        group = str(rec.get("checkpoint_group", "default")).strip().lower() or "default"

        grouped.setdefault((exp_id, category, group), []).append(rec)
        by_category_rows[category].append(rec)

    cohorts_by_category: dict[str, list[dict[str, Any]]] = {
        "thinking_effort": [],
        "model_tier": [],
    }

    for (exp_id, category, group) in sorted(grouped.keys()):
        rows = grouped[(exp_id, category, group)]
        by_arm_rows: dict[str, list[dict[str, Any]]] = {}
        by_stratum_rows: dict[str, list[dict[str, Any]]] = {}
        for r in rows:
            by_arm_rows.setdefault(str(r["arm"]).strip(), []).append(r)
            stratum = str(r.get("stratum", "unknown")).strip() or "unknown"
            by_stratum_rows.setdefault(stratum, []).append(r)

        arm_summaries = {
            arm: _summarize_bucket(arm_rows) for arm, arm_rows in sorted(by_arm_rows.items())
        }
        arm_deltas_vs_control: dict[str, dict[str, float]] = {}
        if "control" in arm_summaries:
            ctrl = arm_summaries["control"]
            for arm, metrics in arm_summaries.items():
                if arm == "control":
                    continue
                cost_saved_pct = 0.0
                if ctrl["mean_cost_usd"] > 0:
                    cost_saved_pct = ((ctrl["mean_cost_usd"] - metrics["mean_cost_usd"]) / ctrl["mean_cost_usd"]) * 100.0
                arm_deltas_vs_control[arm] = {
                    "pass_at_1_delta_pp": round((metrics["pass_at_1_rate"] - ctrl["pass_at_1_rate"]) * 100.0, 4),
                    "r_defect_delta": round(metrics["mean_r_defect"] - ctrl["mean_r_defect"], 6),
                    "cost_saved_pct": round(cost_saved_pct, 4),
                }

        cohort_entry = {
            "experiment_id": exp_id,
            "category": category,
            "checkpoint_group": group,
            "summary": _summarize_bucket(rows),
            "by_arm": arm_summaries,
            "arm_deltas_vs_control": arm_deltas_vs_control,
            "by_stratum": {
                s: _summarize_bucket(s_rows) for s, s_rows in sorted(by_stratum_rows.items())
            },
        }
        cohorts_by_category[category].append(cohort_entry)

    category_summaries = {
        "thinking_effort": _summarize_bucket(by_category_rows["thinking_effort"]),
        "model_tier": _summarize_bucket(by_category_rows["model_tier"]),
    }

    return {
        "schema": "nectere.t10_g4_report/v1",
        "category_isolated": True,
        "cohorts_by_category": cohorts_by_category,
        "category_summaries": category_summaries,
        "category_counts": {
            "thinking_effort": len(by_category_rows["thinking_effort"]),
            "model_tier": len(by_category_rows["model_tier"]),
        },
        "cross_category_rejected": len(rejected),
        "rejected_records": rejected,
    }


def _read_optional_text(path: str | None) -> str | None:
    if not path:
        return None
    with open(path, "r", encoding="utf-8") as fh:
        return fh.read()


def _cmd_validate_manifest(args: argparse.Namespace) -> int:
    manifest = load_manifest(args.manifest)
    summary = validate_manifest(manifest, repo_root=args.repo_root)
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


def _cmd_extract_heldout_tests(args: argparse.Namespace) -> int:
    with open(args.patch, "r", encoding="utf-8") as fh:
        diff_text = fh.read()
    print(",".join(extract_added_test_names(diff_text)))
    return 0


def _cmd_grade_task(args: argparse.Namespace) -> int:
    manifest = load_manifest(args.manifest)
    validate_manifest(manifest, repo_root=args.repo_root, check_line_bounds=False)
    task = get_task(manifest, args.task)

    diff_text = _read_optional_text(args.diff_file) or ""
    extra_changed = (
        [p for p in args.changed_files.split(",") if p.strip()]
        if args.changed_files
        else None
    )
    g0 = evaluate_g0(task, diff_text, extra_changed_files=extra_changed)

    g1_out = _read_optional_text(args.g1_output) or ""
    g1 = evaluate_g1(args.g1_exit, output=g1_out)

    flags = (
        task.get("final_gate", {}).get("flags", task["flags"])
        if args.final_gate and task.get("final_gate")
        else task["flags"]
    )
    exp_count = extract_count_from_flags(flags)
    g2_json = _read_optional_text(args.g2_json)
    g2_stderr = _read_optional_text(args.g2_stderr) or ""
    if task.get("held_out_eval_only") and not task.get("expected_base_tests"):
        g2 = evaluate_g2(
            g2_json or "",
            args.g2_exit if args.g2_exit is not None else (0 if g1["passed"] else 1),
            expected_tests=[],
            expected_count=exp_count,
            stderr_text=g2_stderr,
            allow_empty_expected=True,
        )
    else:
        g2 = evaluate_g2(
            g2_json or "",
            args.g2_exit if args.g2_exit is not None else 1,
            expected_tests=task["expected_base_tests"],
            expected_count=exp_count,
            stderr_text=g2_stderr,
            allow_empty_expected=False,
        )

    heldout_json = _read_optional_text(args.heldout_json)
    heldout_stderr = _read_optional_text(args.heldout_stderr) or ""
    heldout_tests = (
        [t for t in args.heldout_tests.split(",") if t.strip()]
        if args.heldout_tests
        else None
    )
    heldout_checks = (
        [c for c in args.heldout_checks.split(",") if c.strip()]
        if args.heldout_checks
        else None
    )
    g3 = evaluate_g3(
        task=task,
        g0_passed=g0["passed"],
        g1_passed=g1["passed"],
        g2_passed=g2["passed"],
        heldout_json_text=heldout_json,
        heldout_exit_code=args.heldout_exit,
        heldout_expected_tests=heldout_tests,
        heldout_checks=heldout_checks,
        heldout_expected_count=exp_count,
        heldout_stderr=heldout_stderr,
    )

    result = {
        "schema": "nectere.t10_task_grade/v1",
        "task_id": task["id"],
        "stratum": task["stratum"],
        "pkg": task["pkg"],
        "surface_cost_tier": task["surface_cost_tier"],
        "k": task["k"],
        "final_gate": bool(args.final_gate),
        "g0": g0,
        "g1": g1,
        "g2": g2,
        "g3": g3,
        "pass_at_1": g3["pass_at_1"],
    }

    rendered = json.dumps(result, indent=2, sort_keys=True)
    if args.output:
        with open(args.output, "w", encoding="utf-8") as fh:
            fh.write(rendered + "\n")
    print(rendered)

    base_ok = g0["passed"] and g1["passed"] and g2["passed"]
    if not base_ok:
        return 1
    if g3["heldout_evaluated"] and not g3["pass_at_1"]:
        return 1
    if args.require_heldout and not g3["pass_at_1"]:
        return 1
    return 0


def _load_records_file(path: str) -> list[dict[str, Any]]:
    with open(path, "r", encoding="utf-8") as fh:
        raw = fh.read().strip()
    if not raw:
        return []
    if raw.startswith("["):
        data = json.loads(raw)
        if not isinstance(data, list):
            raise ValueError("JSON input must be a list of records")
        return data
    return [json.loads(line) for line in raw.splitlines() if line.strip()]


def _cmd_summarize_g4(args: argparse.Namespace) -> int:
    manifest = load_manifest(args.manifest) if args.manifest else None
    records = _load_records_file(args.input)
    report = summarize_g4(records, manifest=manifest)
    rendered = json.dumps(report, indent=2, sort_keys=True)
    if args.output:
        with open(args.output, "w", encoding="utf-8") as fh:
            fh.write(rendered + "\n")
    print(rendered)
    if args.strict and report["cross_category_rejected"] > 0:
        return 1
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Nectere t10 benchmark corpus grader (G0-G4)")
    sub = parser.add_subparsers(dest="command", required=True)

    p_val = sub.add_parser("validate-manifest", help="Validate manifest schema and disk integrity")
    p_val.add_argument("--manifest", required=True, help="Path to manifest.json")
    p_val.add_argument("--repo-root", default=None, help="Optional repo root to check files on disk")
    p_val.set_defaults(func=_cmd_validate_manifest)

    p_ext = sub.add_parser("extract-heldout-tests", help="Extract Test* names from held-out patch")
    p_ext.add_argument("--patch", required=True, help="Path to held-out unified diff patch")
    p_ext.set_defaults(func=_cmd_extract_heldout_tests)

    p_grade = sub.add_parser("grade-task", help="Evaluate G0-G3 gates for a single task")
    p_grade.add_argument("--manifest", required=True)
    p_grade.add_argument("--repo-root", default=None)
    p_grade.add_argument("--task", required=True)
    p_grade.add_argument("--diff-file", required=True)
    p_grade.add_argument("--changed-files", default=None)
    p_grade.add_argument("--g1-exit", type=int, default=0)
    p_grade.add_argument("--g1-output", default=None)
    p_grade.add_argument("--g2-json", default=None)
    p_grade.add_argument("--g2-exit", type=int, default=None)
    p_grade.add_argument("--g2-stderr", default=None)
    p_grade.add_argument("--heldout-json", default=None)
    p_grade.add_argument("--heldout-exit", type=int, default=None)
    p_grade.add_argument("--heldout-stderr", default=None)
    p_grade.add_argument("--heldout-tests", default=None)
    p_grade.add_argument("--heldout-checks", default=None)
    p_grade.add_argument("--final-gate", action="store_true")
    p_grade.add_argument("--require-heldout", action="store_true")
    p_grade.add_argument("--output", default=None)
    p_grade.set_defaults(func=_cmd_grade_task)

    p_g4 = sub.add_parser("summarize-g4", help="Summarize cohort-isolated G4 metrics")
    p_g4.add_argument("--input", required=True, help="Path to JSON or JSONL task run records")
    p_g4.add_argument("--manifest", default=None)
    p_g4.add_argument("--output", default=None)
    p_g4.add_argument("--strict", action="store_true", help="Exit non-zero if any record fails cohort isolation")
    p_g4.set_defaults(func=_cmd_summarize_g4)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
