#!/usr/bin/env python3
"""Deterministic, self-verifying Go test and package sharder.

Guarantees 100% partition completeness (zero dropped or duplicated tests/packages)
before printing a shard's `-run` regex (for single-package test sharding) or
package import paths (for multi-package sharding).
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import hashlib
import re
import subprocess
import sys
from typing import Sequence


# Top-level Go test functions matched by `go test` without `-bench`.
DEFAULT_TEST_LIST_PATTERN = "^(Test|Fuzz|Example)"
TEST_NAME_RE = re.compile(r"^(?:Test|Fuzz|Example)\w*$")
SUMMARY_LINE_RE = re.compile(r"^(?:ok|\?)\s+\S+(?:\s+.*)?$")
# Keep single argv regex well below Linux MAX_ARG_STRLEN (131072 bytes).
MAX_REGEX_BYTES = 120_000


class ShardError(ValueError):
    """Raised when test/package discovery or partition verification fails."""


@dataclass(frozen=True)
class PackageInfo:
    import_path: str
    test_files: int

    @property
    def weight(self) -> int:
        # Base compile weight (1) plus weighted test-file count for balanced LPT packing.
        return 1 + (10 * self.test_files)


def validate_shard_args(shard: int, total: int) -> None:
    if total < 1:
        raise ShardError(f"--total must be >= 1, got {total}")
    if shard < 0 or shard >= total:
        raise ShardError(f"--shard must satisfy 0 <= shard < total ({total}), got {shard}")


def parse_test_list(output: str) -> list[str]:
    """Parse `go test -list` stdout strictly, failing closed on unknown lines or duplicates."""
    names: list[str] = []
    seen: set[str] = set()
    for raw_line in output.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if SUMMARY_LINE_RE.match(line):
            continue
        if not TEST_NAME_RE.match(line):
            raise ShardError(f"unexpected line from `go test -list`: {raw_line!r}")
        if line in seen:
            raise ShardError(f"duplicate test name from `go test -list`: {line!r}")
        seen.add(line)
        names.append(line)
    if not names:
        raise ShardError("`go test -list` returned zero tests")
    return names


def _stable_test_key(name: str) -> tuple[str, str]:
    digest = hashlib.sha256(name.encode("utf-8")).hexdigest()
    return (digest, name)


def build_test_regex(names: Sequence[str]) -> str:
    if not names:
        raise ShardError("cannot build regex for an empty test shard")
    ordered = sorted(names)
    pattern = "^(" + "|".join(re.escape(name) for name in ordered) + ")$"
    encoded_len = len(pattern.encode("utf-8"))
    if encoded_len > MAX_REGEX_BYTES:
        raise ShardError(
            f"generated -run regex is {encoded_len} bytes (limit {MAX_REGEX_BYTES}); increase --total"
        )
    return pattern


def partition_tests(names: Sequence[str], total: int) -> list[list[str]]:
    """Deterministically partition test names into `total` balanced, disjoint shards."""
    validate_shard_args(0, total)
    unique_names = list(names)
    if not unique_names:
        raise ShardError("cannot shard zero tests")
    if len(set(unique_names)) != len(unique_names):
        raise ShardError("duplicate test names in input")
    if len(unique_names) < total:
        raise ShardError(
            f"cannot create {total} non-empty shards from only {len(unique_names)} test(s)"
        )

    # Permute deterministically via SHA-256 to break up alphabetical clustering of
    # slow tests, then deal round-robin for strict +/-1 cardinality balance.
    permuted = sorted(unique_names, key=_stable_test_key)
    shards: list[list[str]] = [[] for _ in range(total)]
    for idx, name in enumerate(permuted):
        shards[idx % total].append(name)

    shards = [sorted(shard) for shard in shards]
    verify_test_partition(unique_names, shards)
    return shards


def verify_test_partition(all_names: Sequence[str], shards: Sequence[Sequence[str]]) -> None:
    """Fail closed unless `shards` is an exact, non-empty, regex-complete partition."""
    expected = set(all_names)
    if not expected:
        raise ShardError("empty test universe")
    if len(expected) != len(all_names):
        raise ShardError("duplicate entries in test universe")

    seen: set[str] = set()
    compiled: list[re.Pattern[str]] = []
    for idx, shard in enumerate(shards):
        if not shard:
            raise ShardError(f"test shard {idx} is empty")
        shard_set = set(shard)
        if len(shard_set) != len(shard):
            raise ShardError(f"test shard {idx} contains duplicate test names")
        overlap = seen & shard_set
        if overlap:
            raise ShardError(f"test shard {idx} overlaps earlier shards: {sorted(overlap)[:5]}")
        seen |= shard_set
        regex_text = build_test_regex(shard)
        compiled.append(re.compile(regex_text))

    if seen != expected:
        missing = sorted(expected - seen)
        extra = sorted(seen - expected)
        raise ShardError(
            f"test partition incomplete: missing={missing[:5]} extra={extra[:5]}"
        )

    # Verify every discovered top-level test matches EXACTLY ONE shard regex.
    for name in expected:
        matches = sum(1 for rx in compiled if rx.fullmatch(name))
        if matches != 1:
            raise ShardError(
                f"test {name!r} matched {matches} shard regexes (expected exactly 1)"
            )


def parse_package_list(output: str) -> list[PackageInfo]:
    """Parse `go list -f '{{.ImportPath}}\\t{{len .TestGoFiles}}\\t{{len .XTestGoFiles}}' ./...`."""
    packages: list[PackageInfo] = []
    seen: set[str] = set()
    for raw_line in output.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        parts = line.split("\t")
        if len(parts) != 3:
            raise ShardError(f"unexpected line from `go list`: {raw_line!r}")
        import_path = parts[0].strip()
        if not import_path or any(ch.isspace() for ch in import_path):
            raise ShardError(f"invalid import path from `go list`: {raw_line!r}")
        try:
            test_count = int(parts[1]) + int(parts[2])
        except ValueError as err:
            raise ShardError(f"invalid test file counts in `go list`: {raw_line!r}") from err
        if test_count < 0:
            raise ShardError(f"negative test file count in `go list`: {raw_line!r}")
        if import_path in seen:
            raise ShardError(f"duplicate package from `go list`: {import_path!r}")
        seen.add(import_path)
        packages.append(PackageInfo(import_path=import_path, test_files=test_count))
    if not packages:
        raise ShardError("`go list` returned zero packages")
    return packages


def partition_packages(
    all_packages: Sequence[PackageInfo],
    excluded: Sequence[str],
    total: int,
) -> list[list[str]]:
    """Deterministically pack non-excluded packages into `total` balanced shards via LPT."""
    validate_shard_args(0, total)
    by_path: dict[str, PackageInfo] = {}
    for pkg in all_packages:
        if pkg.import_path in by_path:
            raise ShardError(f"duplicate package {pkg.import_path!r}")
        by_path[pkg.import_path] = pkg

    excluded_set = set(excluded)
    unknown_excluded = sorted(excluded_set - set(by_path))
    if unknown_excluded:
        raise ShardError(
            f"excluded package(s) not found in `go list ./...`: {', '.join(unknown_excluded)}"
        )

    remaining = [pkg for pkg in all_packages if pkg.import_path not in excluded_set]
    if len(remaining) < total:
        raise ShardError(
            f"cannot create {total} non-empty shards from only {len(remaining)} remaining package(s)"
        )

    # Deterministic Longest-Processing-Time (LPT) bin packing:
    # place heaviest test packages first into the lightest shard.
    ordered = sorted(remaining, key=lambda p: (-p.weight, -p.test_files, p.import_path))
    weights = [0] * total
    shards: list[list[str]] = [[] for _ in range(total)]
    for pkg in ordered:
        target = min(range(total), key=lambda i: (weights[i], len(shards[i]), i))
        shards[target].append(pkg.import_path)
        weights[target] += pkg.weight

    shards = [sorted(shard) for shard in shards]
    verify_package_partition(all_packages, excluded_set, shards)
    return shards


def verify_package_partition(
    all_packages: Sequence[PackageInfo],
    excluded_set: set[str],
    shards: Sequence[Sequence[str]],
) -> None:
    """Fail closed unless `shards` + `excluded_set` is an exact partition of `all_packages`."""
    by_path = {pkg.import_path: pkg for pkg in all_packages}
    expected_remaining = set(by_path) - excluded_set
    if not expected_remaining:
        raise ShardError("no remaining packages after exclusions")

    seen: set[str] = set()
    test_pkg_count = sum(1 for p in expected_remaining if by_path[p].test_files > 0)
    for idx, shard in enumerate(shards):
        if not shard:
            raise ShardError(f"package shard {idx} is empty")
        shard_set = set(shard)
        if len(shard_set) != len(shard):
            raise ShardError(f"package shard {idx} contains duplicate packages")
        overlap = seen & shard_set
        if overlap:
            raise ShardError(f"package shard {idx} overlaps earlier shards: {sorted(overlap)[:5]}")
        excluded_leak = shard_set & excluded_set
        if excluded_leak:
            raise ShardError(f"package shard {idx} includes excluded package(s): {sorted(excluded_leak)}")
        if test_pkg_count >= len(shards) and not any(by_path[p].test_files > 0 for p in shard):
            raise ShardError(f"package shard {idx} has zero packages with tests")
        seen |= shard_set

    if seen != expected_remaining:
        missing = sorted(expected_remaining - seen)
        extra = sorted(seen - expected_remaining)
        raise ShardError(
            f"package partition incomplete: missing={missing[:5]} extra={extra[:5]}"
        )


def _run_go(args: Sequence[str], cwd: str | None = None) -> str:
    proc = subprocess.run(
        ["go", *args],
        cwd=cwd,
        check=False,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    if proc.returncode != 0:
        detail = proc.stderr.strip() or proc.stdout.strip()
        raise ShardError(f"`go {' '.join(args)}` failed (exit {proc.returncode}): {detail}")
    return proc.stdout


def discover_tests(
    pkg: str,
    list_pattern: str = DEFAULT_TEST_LIST_PATTERN,
    cwd: str | None = None,
    race: bool = False,
) -> list[str]:
    cmd = ["test"]
    if race:
        cmd.append("-race")
    cmd.extend(["-list", list_pattern, pkg])
    out = _run_go(cmd, cwd=cwd)
    return parse_test_list(out)


def discover_packages(
    pattern: str = "./...",
    cwd: str | None = None,
    race: bool = False,
) -> list[PackageInfo]:
    fmt = "{{.ImportPath}}\t{{len .TestGoFiles}}\t{{len .XTestGoFiles}}"
    cmd = ["list"]
    if race:
        cmd.append("-race")
    cmd.extend(["-f", fmt, pattern])
    out = _run_go(cmd, cwd=cwd)
    return parse_package_list(out)


def resolve_packages(
    specs: Sequence[str],
    cwd: str | None = None,
    race: bool = False,
) -> list[str]:
    if not specs:
        return []
    cmd = ["list"]
    if race:
        cmd.append("-race")
    cmd.extend(specs)
    out = _run_go(cmd, cwd=cwd)
    resolved = [line.strip() for line in out.splitlines() if line.strip()]
    if not resolved:
        raise ShardError(f"could not resolve package spec(s): {', '.join(specs)}")
    return resolved


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Deterministic, self-verifying Go test and package sharder."
    )
    subparsers = parser.add_subparsers(dest="mode", required=True)

    p_tests = subparsers.add_parser("tests", help="Emit -run regex for one shard of a Go package.")
    p_tests.add_argument("--pkg", required=True, help="Go package spec (e.g. ./internal/swarm)")
    p_tests.add_argument("--shard", required=True, type=int, help="0-indexed shard number")
    p_tests.add_argument("--total", required=True, type=int, help="Total number of shards")
    p_tests.add_argument(
        "--list-pattern",
        default=DEFAULT_TEST_LIST_PATTERN,
        help=f"Regex passed to `go test -list` (default: {DEFAULT_TEST_LIST_PATTERN})",
    )
    p_tests.add_argument(
        "--race",
        action="store_true",
        help="Pass -race during `go test -list` discovery to include race-tagged tests",
    )
    p_tests.add_argument("--cwd", default=None, help="Working directory for Go commands")

    p_pkgs = subparsers.add_parser("packages", help="Emit import paths for one package shard.")
    p_pkgs.add_argument("--pattern", default="./...", help="Package pattern (default: ./...)")
    p_pkgs.add_argument(
        "--exclude",
        action="append",
        default=[],
        help="Package spec to exclude (repeatable; e.g. ./internal/swarm)",
    )
    p_pkgs.add_argument("--shard", required=True, type=int, help="0-indexed shard number")
    p_pkgs.add_argument("--total", required=True, type=int, help="Total number of shards")
    p_pkgs.add_argument(
        "--race",
        action="store_true",
        help="Pass -race during `go list` discovery to include race-tagged packages",
    )
    p_pkgs.add_argument("--cwd", default=None, help="Working directory for Go commands")

    args = parser.parse_args(argv)
    try:
        validate_shard_args(args.shard, args.total)
        if args.mode == "tests":
            names = discover_tests(
                args.pkg,
                list_pattern=args.list_pattern,
                cwd=args.cwd,
                race=args.race,
            )
            shards = partition_tests(names, args.total)
            print(build_test_regex(shards[args.shard]))
            return 0
        if args.mode == "packages":
            all_pkgs = discover_packages(pattern=args.pattern, cwd=args.cwd, race=args.race)
            excluded = resolve_packages(args.exclude, cwd=args.cwd, race=args.race)
            shards = partition_packages(all_pkgs, excluded, args.total)
            for import_path in shards[args.shard]:
                print(import_path)
            return 0
        raise ShardError(f"unsupported mode: {args.mode}")
    except ShardError as err:
        print(f"shard_go_tests: {err}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
