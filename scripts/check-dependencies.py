#!/usr/bin/env python3
"""Verify Nectere Go module dependencies, sibling schedule, and extensions.

Implements the dependency verification and manifest workflow documented in
docs/dependencies.md and docs/plans/nectere-consolidation.md:
  - Static checks (no Go execution): go.mod hygiene (no replace directives,
    TUI module isolation), docs/dependencies.md pinned sibling schedule
    alignment, and extensions.lock.json / signed manifest version ranges.
  - Offline normal verification (--mode offline): runs with GOWORK=off,
    GOPROXY=off, and GOSUMDB=off across both root and claude/tui modules
    (go mod verify, go mod tidy -diff, go list -mod=readonly -m all) plus
    signed handoff, cooperation/Fides, compute contract, nectere-extensions
    consumer, and TUI test suites.
  - Clean-cache verification (--mode clean-cache): downloads all modules for
    root and claude/tui into a fresh empty GOMODCACHE with GOWORK=off, then
    runs all verification, graph comparison, and integration test steps.
  - Graph comparison: compares selected module graphs against a base Git ref
    (--compare-base) and/or a saved dependencies-manifest.json
    (--compare-manifest).
  - Manifest recording (--out-dir): writes dependencies-manifest.json,
    root-modules.txt, claude-tui-modules.txt, dependencies-report.md, and
    SHA256SUMS for CI and release archival.
"""

from __future__ import annotations

from dependency_versions import check_semver_range, compare_semver, parse_pseudo_version

import argparse
from dataclasses import dataclass
from datetime import date, datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile
import time
from typing import Any

SIBLING_PREFIX = "github.com/WillBeebe/"
ROOT_MODULE_PATH = "github.com/WillBeebe/nectere/v2"
TUI_MODULE_PATH = "github.com/WillBeebe/nectere/claude/tui"
NEXUM_MODULE_PATH = "github.com/WillBeebe/nexum/v3"
EXTENSIONS_MODULE_PATH = "github.com/WillBeebe/nectere-extensions"

SCHEDULE_DOC = "docs/dependencies.md"
RUNTIME_VERSION_FILE = ".runtime_version"
BINARY_VERSION_GO_FILE = "internal/activeconv/env.go"
EXTENSIONS_LOCK_FILE = "extensions.lock.json"
EXTENSIONS_INDEX_FILE = "extensions/index.json"
EXTENSIONS_OBJECTS_DIR = "extensions/objects"

BINARY_VERSION_RE = re.compile(r'^var BinaryVersion = "([^"]+)"$', re.MULTILINE)
ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


@dataclass(frozen=True)
class ModuleTarget:
    name: str
    rel_dir: str
    expected_module: str
    artifact_file: str
    allow_siblings: bool


MODULES: tuple[ModuleTarget, ...] = (
    ModuleTarget(
        name="root",
        rel_dir=".",
        expected_module=ROOT_MODULE_PATH,
        artifact_file="root-modules.txt",
        allow_siblings=True,
    ),
    ModuleTarget(
        name="claude/tui",
        rel_dir="claude/tui",
        expected_module=TUI_MODULE_PATH,
        artifact_file="claude-tui-modules.txt",
        allow_siblings=False,
    ),
)


@dataclass(frozen=True)
class TestSuite:
    name: str
    module: str
    description: str
    args: tuple[str, ...]


TEST_SUITES: tuple[TestSuite, ...] = (
    TestSuite(
        name="signed-handoff",
        module="root",
        description="Signed handoff integration (nexum_integration / TestNexumRequiredMethods)",
        args=(
            "go",
            "test",
            "-mod=readonly",
            "-tags=nexum_integration",
            "-count=1",
            "./internal/swarm",
            "-run",
            "^TestNexumRequiredMethods$",
        ),
    ),
    TestSuite(
        name="obligation-handoff",
        module="root",
        description="Nexum obligation replication through Comlink and Nectere claim recovery",
        args=(
            "go",
            "test",
            "-mod=readonly",
            "-count=1",
            "./cmd/nectere-obligations",
            "./internal/swarm",
            "-run",
            "^Test(InitiativeAcrossComlinkAndNectere|ObligationClaimAfterRestart)$",
        ),
    ),
    TestSuite(
        name="cooperation-and-fides",
        module="root",
        description="Fides, reproduction, aggregation, discovery, recheck, provenance, and admission",
        args=(
            "go",
            "test",
            "-mod=readonly",
            "-count=1",
            "./fides",
            "./internal/reproduction",
            "./internal/aggregation",
            "./internal/discovery",
            "./internal/recheck",
            "./internal/provenance",
            "./internal/fabricaadmit",
        ),
    ),
    TestSuite(
        name="compute-contracts",
        module="root",
        description="Pactum, Fabrica, Speculum, and Vestigium compute contract and evidence checks",
        args=(
            "go",
            "test",
            "-mod=readonly",
            "-count=1",
            "./internal/compute",
            "-run",
            "^Test(ContractEndToEndAndDeterminism|VerifyRequestTamperAndPinFailures|CheckProtocolTamperMatrix|BuildAndVerifyEvidenceWithSmallFiles|VerifyEvidenceRejectsSignedBadVestigiumGraphAndNullFields)$",
        ),
    ),
    TestSuite(
        name="extensions-consumer",
        module="root",
        description="Signed extensions, pilot mirrors, exthelper, and nectere-extensions helper consumers",
        args=(
            "go",
            "test",
            "-mod=readonly",
            "-count=1",
            # The full offline proof verifier creates a fresh threshold key.
            "-timeout=30m",
            "./internal/extension",
            "./internal/extdata",
            "./internal/extcheck",
            "./cmd/nectere-ext",
            "./exthelper",
            "./internal/execagents",
        ),
    ),
    TestSuite(
        name="extensions-mcp-auth",
        module="root",
        description="MCP helper authentication and nectere-extensions consumer E2E tests",
        args=(
            "go",
            "test",
            "-mod=readonly",
            "-count=1",
            "./internal/mcp",
            "-run",
            "^Test(ExecAuth_.*|MCP_HealerActionsDispatchAndSchema|Wave1AgentManifests_MCPConfigAndCommandSpec)$",
        ),
    ),
    TestSuite(
        name="claude-tui",
        module="claude/tui",
        description="Nested Claude TUI module test suite",
        args=(
            "go",
            "test",
            "-mod=readonly",
            "-count=1",
            "./...",
        ),
    ),
)


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _strip_quotes(token: str) -> str:
    if len(token) >= 2 and token[0] == token[-1] and token[0] in ('"', "`"):
        return token[1:-1]
    return token


def parse_go_mod(text: str) -> dict[str, Any]:
    """Parse module path, go version, require entries, and replace directives."""
    module_path = ""
    go_version = ""
    toolchain = ""
    requires: list[dict[str, Any]] = []
    replaces: list[str] = []
    block: str | None = None

    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("//"):
            continue
        comment = ""
        if "//" in line:
            code_part, _, comment = line.partition("//")
            code_part = code_part.strip()
            comment = comment.strip()
        else:
            code_part = line
        if not code_part:
            continue

        if block is not None:
            if code_part == ")":
                block = None
                continue
            if block == "require":
                parts = code_part.split()
                if len(parts) >= 2:
                    requires.append(
                        {
                            "path": _strip_quotes(parts[0]),
                            "version": _strip_quotes(parts[1]),
                            "indirect": "indirect" in comment.split(),
                        }
                    )
            elif block == "replace":
                replaces.append(code_part)
            continue

        if code_part.startswith("module "):
            parts = code_part.split()
            if len(parts) >= 2:
                module_path = _strip_quotes(parts[1])
        elif code_part.startswith("go "):
            parts = code_part.split()
            if len(parts) >= 2:
                go_version = parts[1]
        elif code_part.startswith("toolchain "):
            parts = code_part.split()
            if len(parts) >= 2:
                toolchain = parts[1]
        elif re.match(r"^(require|replace|exclude|retract)\s*\($", code_part):
            block = code_part.split()[0]
        elif code_part.startswith("require "):
            parts = code_part[len("require ") :].strip().split()
            if len(parts) >= 2:
                requires.append(
                    {
                        "path": _strip_quotes(parts[0]),
                        "version": _strip_quotes(parts[1]),
                        "indirect": "indirect" in comment.split(),
                    }
                )
        elif code_part.startswith("replace "):
            replaces.append(code_part[len("replace ") :].strip())

    return {
        "module": module_path,
        "go": go_version,
        "toolchain": toolchain,
        "requires": requires,
        "replaces": replaces,
    }


def parse_schedule_doc(text: str) -> list[dict[str, str]]:
    """Parse the pinned sibling module table from docs/dependencies.md."""
    rows: list[dict[str, str]] = []
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not (line.startswith("|") and line.endswith("|")):
            continue
        cells = [cell.strip() for cell in line.strip("|").split("|")]
        if len(cells) < 8:
            continue
        mod_cell = cells[0].strip("`")
        if not mod_cell.startswith(SIBLING_PREFIX):
            continue
        rows.append(
            {
                "module": mod_cell,
                "pinned_version": cells[1].strip("`"),
                "kind": cells[2].strip("`"),
                "revision": cells[3].strip("`"),
                "capability": cells[4],
                "coupled": cells[5],
                "owner": cells[6],
                "next_review": cells[7].strip("`"),
            }
        )
    return rows


def check_schedule_alignment(
    root_gomod: dict[str, Any],
    schedule_rows: list[dict[str, str]],
    today: date | None = None,
) -> dict[str, Any]:
    """Validate that go.mod sibling pins match docs/dependencies.md."""
    today = today or datetime.now(timezone.utc).date()
    errors: list[str] = []
    warnings: list[str] = []

    gomod_siblings: dict[str, str] = {
        r["path"]: r["version"]
        for r in root_gomod["requires"]
        if r["path"].startswith(SIBLING_PREFIX)
    }
    doc_by_mod: dict[str, dict[str, str]] = {}
    for row in schedule_rows:
        mod = row["module"]
        if mod in doc_by_mod:
            errors.append(f"duplicate schedule row for {mod} in {SCHEDULE_DOC}")
        doc_by_mod[mod] = row

    for mod, ver in sorted(gomod_siblings.items()):
        if mod not in doc_by_mod:
            errors.append(f"{mod} {ver} is required in go.mod but missing from {SCHEDULE_DOC}")
            continue
        row = doc_by_mod[mod]
        if row["pinned_version"] != ver:
            errors.append(
                f"{mod}: go.mod pins {ver} but {SCHEDULE_DOC} records {row['pinned_version']}"
            )
        pseudo = parse_pseudo_version(ver)
        if pseudo is not None:
            if row["kind"] != "pseudo-version":
                errors.append(
                    f"{mod}: pseudo-version {ver} must be marked kind=pseudo-version in {SCHEDULE_DOC}"
                )
            if row["revision"] != pseudo["revision"]:
                errors.append(
                    f"{mod}: pseudo-version commit {pseudo['revision']} != documented revision {row['revision']}"
                )
        else:
            if row["kind"] != "tag":
                errors.append(
                    f"{mod}: tagged version {ver} must be marked kind=tag in {SCHEDULE_DOC}"
                )
            if row["revision"] != ver:
                errors.append(
                    f"{mod}: tagged version {ver} != documented revision {row['revision']}"
                )
        if not row["capability"]:
            errors.append(f"{mod}: missing required capability in {SCHEDULE_DOC}")
        if not row["owner"]:
            errors.append(f"{mod}: missing owner in {SCHEDULE_DOC}")
        if not ISO_DATE_RE.fullmatch(row["next_review"]):
            errors.append(
                f"{mod}: next review date {row['next_review']!r} must be YYYY-MM-DD in {SCHEDULE_DOC}"
            )
        else:
            review_dt = date.fromisoformat(row["next_review"])
            if review_dt < today:
                warnings.append(
                    f"{mod}: next review date {row['next_review']} is overdue (today is {today.isoformat()})"
                )

    for mod in sorted(doc_by_mod):
        if mod not in gomod_siblings:
            errors.append(f"{mod} is listed in {SCHEDULE_DOC} but not required in go.mod")

    pseudo_count = sum(1 for v in gomod_siblings.values() if parse_pseudo_version(v) is not None)
    tag_count = len(gomod_siblings) - pseudo_count

    return {
        "ok": len(errors) == 0,
        "sibling_count": len(gomod_siblings),
        "tag_count": tag_count,
        "pseudo_version_count": pseudo_count,
        "siblings": [
            {
                "module": mod,
                "version": ver,
                "kind": "pseudo-version" if parse_pseudo_version(ver) else "tag",
                "owner": doc_by_mod.get(mod, {}).get("owner", ""),
                "next_review": doc_by_mod.get(mod, {}).get("next_review", ""),
            }
            for mod, ver in sorted(gomod_siblings.items())
        ],
        "errors": errors,
        "warnings": warnings,
    }


def read_nectere_versions(repo_root: Path) -> tuple[str, list[str]]:
    """Read Nectere version from .runtime_version and internal/activeconv/env.go."""
    errors: list[str] = []
    runtime_path = repo_root / RUNTIME_VERSION_FILE
    env_path = repo_root / BINARY_VERSION_GO_FILE
    runtime_ver = runtime_path.read_text(encoding="utf-8").strip() if runtime_path.exists() else ""
    env_ver = ""
    if env_path.exists():
        m = BINARY_VERSION_RE.search(env_path.read_text(encoding="utf-8"))
        if m:
            env_ver = m.group(1)
    if not runtime_ver:
        errors.append(f"missing or empty {RUNTIME_VERSION_FILE}")
    if not env_ver:
        errors.append(f"missing BinaryVersion in {BINARY_VERSION_GO_FILE}")
    if runtime_ver and env_ver and runtime_ver != env_ver:
        errors.append(
            f"version mismatch: {RUNTIME_VERSION_FILE}={runtime_ver!r} vs {BINARY_VERSION_GO_FILE}={env_ver!r}"
        )
    return env_ver or runtime_ver, errors


def check_2_0_approvals(
    module: str, sequence: int, packages: list[dict[str, Any]]
) -> list[str]:
    """Check the reviewed 2.0.0 migration independently of the RC's mixed versions."""
    approved = {
        "emergent-knowledge-crystallizer": ["agent"],
        "federated-verifier-guild": ["agent", "verifier/witness"],
        "mobile-accord-concierge": ["agent"],
        "throughput-pacer-daemon": ["zero-token-helper"],
        "zero-token-gate-witness": ["zero-token-helper", "verifier/witness"],
    }
    errors = []
    if module != "v1.2.0":
        errors.append("Nectere 2.0.0 requires the reviewed nectere-extensions v1.2.0 pin")
    if type(sequence) is not int or sequence <= 2:
        errors.append("Nectere 2.0.0 requires a registry sequence newer than 2")
    if [p["name"] for p in packages] != list(approved):
        errors.append("Nectere 2.0.0 requires exactly the five reviewed extensions in order")
    for p in packages:
        name = p["name"]
        capabilities = approved.get(name, [])
        if p.get("capabilities") != capabilities or p["witness"] != ("verifier/witness" in capabilities):
            errors.append(f"{name}: extension capabilities or witness assignment changed")
        if p["version"] != "1.2.0" or p.get("revision") != "c03d2f938b61fc55e1fb21789489b3be2d3a11ff":
            errors.append(f"{name}: extension version or revision differs from reviewed v1.2.0")
        if p.get("nectere") != {"min": "1.29.0", "max_exclusive": "3.0.0"}:
            errors.append(f"{name}: Nectere range differs from reviewed v1.2.0")
        if p.get("nexum") != {"min": "3.7.0", "max_exclusive": "4.0.0"}:
            errors.append(f"{name}: Nexum range differs from reviewed v1.2.0")
    return errors


def check_extensions(repo_root: Path, root_gomod: dict[str, Any]) -> dict[str, Any]:
    """Statically verify extensions.lock.json, index, manifests, and version ranges."""
    errors: list[str] = []
    warnings: list[str] = []

    nectere_ver, ver_errors = read_nectere_versions(repo_root)
    errors.extend(ver_errors)

    reqs = {r["path"]: r["version"] for r in root_gomod["requires"]}
    nexum_ver = reqs.get(NEXUM_MODULE_PATH, "")
    ext_mod_ver = reqs.get(EXTENSIONS_MODULE_PATH, "")
    if not nexum_ver:
        errors.append(f"missing {NEXUM_MODULE_PATH} in go.mod")
    if not ext_mod_ver:
        errors.append(f"missing {EXTENSIONS_MODULE_PATH} in go.mod")

    ext_pseudo = parse_pseudo_version(ext_mod_ver) if ext_mod_ver else None

    lock_path = repo_root / EXTENSIONS_LOCK_FILE
    index_path = repo_root / EXTENSIONS_INDEX_FILE
    objects_dir = repo_root / EXTENSIONS_OBJECTS_DIR

    if not lock_path.exists():
        errors.append(f"missing {EXTENSIONS_LOCK_FILE}")
        return {
            "ok": False,
            "module_version": ext_mod_ver,
            "nectere_version": nectere_ver,
            "nexum_version": nexum_ver,
            "packages": [],
            "errors": errors,
            "warnings": warnings,
        }
    if not index_path.exists():
        errors.append(f"missing {EXTENSIONS_INDEX_FILE}")
        return {
            "ok": False,
            "module_version": ext_mod_ver,
            "nectere_version": nectere_ver,
            "nexum_version": nexum_ver,
            "packages": [],
            "errors": errors,
            "warnings": warnings,
        }

    lock_data = json.loads(lock_path.read_text(encoding="utf-8"))
    index_bytes = index_path.read_bytes()
    actual_index_sha = sha256_bytes(index_bytes)
    index_data = json.loads(index_bytes.decode("utf-8"))

    if lock_data.get("index_sha256") != actual_index_sha:
        errors.append(
            f"{EXTENSIONS_LOCK_FILE} index_sha256={lock_data.get('index_sha256')} != "
            f"{EXTENSIONS_INDEX_FILE} sha256={actual_index_sha}"
        )

    index_packages = index_data.get("packages", [])
    index_by_name = {p["name"]: p for p in index_packages}
    lock_packages = lock_data.get("packages", [])
    if len(index_by_name) != len(index_packages):
        errors.append(f"duplicate package names in {EXTENSIONS_INDEX_FILE}")
    if lock_packages != index_packages:
        errors.append(f"{EXTENSIONS_LOCK_FILE} packages must exactly match {EXTENSIONS_INDEX_FILE}")
    if len(lock_packages) != len(index_by_name):
        errors.append(
            f"package count mismatch: {EXTENSIONS_LOCK_FILE} has {len(lock_packages)}, "
            f"{EXTENSIONS_INDEX_FILE} has {len(index_by_name)}"
        )

    package_reports: list[dict[str, Any]] = []
    for pkg in lock_packages:
        name = pkg.get("name", "")
        ver = pkg.get("version", "")
        manifest_sha = pkg.get("manifest_sha256", "")
        witness = bool(pkg.get("witness", False))
        pkg_errors: list[str] = []

        idx_entry = index_by_name.get(name)
        if idx_entry is None:
            pkg_errors.append(f"missing from {EXTENSIONS_INDEX_FILE}")
        else:
            if idx_entry.get("version") != ver:
                pkg_errors.append(
                    f"version {ver} != index version {idx_entry.get('version')}"
                )
            if idx_entry.get("manifest_sha256") != manifest_sha:
                pkg_errors.append("manifest_sha256 differs from index")
            if bool(idx_entry.get("witness", False)) != witness:
                pkg_errors.append("witness flag differs from index")

        manifest_obj_path = objects_dir / manifest_sha
        manifest_info: dict[str, Any] = {
            "name": name,
            "version": ver,
            "manifest_sha256": manifest_sha,
            "witness": witness,
        }

        if not manifest_obj_path.is_file():
            pkg_errors.append(f"missing manifest object {EXTENSIONS_OBJECTS_DIR}/{manifest_sha}")
        else:
            raw_manifest = manifest_obj_path.read_bytes()
            actual_manifest_sha = sha256_bytes(raw_manifest)
            if actual_manifest_sha != manifest_sha:
                pkg_errors.append(
                    f"manifest object digest {actual_manifest_sha} != {manifest_sha}"
                )
            manifest = json.loads(raw_manifest.decode("utf-8"))
            manifest_info["revision"] = manifest.get("revision", "")
            manifest_info["capabilities"] = manifest.get("capabilities", [])
            manifest_info["nectere"] = manifest.get("nectere", {})
            manifest_info["nexum"] = manifest.get("nexum", {})

            if manifest.get("name") != name or manifest.get("version") != ver:
                pkg_errors.append("manifest name/version does not match lockfile entry")

            nectere_range = manifest.get("nectere") or {}
            if nectere_ver:
                ok_n, msg_n = check_semver_range(
                    nectere_ver,
                    nectere_range.get("min", ""),
                    nectere_range.get("max_exclusive", ""),
                )
                if not ok_n:
                    pkg_errors.append(f"nectere range incompatible: {msg_n}")

            nexum_range = manifest.get("nexum") or {}
            if nexum_ver:
                ok_x, msg_x = check_semver_range(
                    nexum_ver,
                    nexum_range.get("min", ""),
                    nexum_range.get("max_exclusive", ""),
                )
                if not ok_x:
                    pkg_errors.append(f"nexum range incompatible: {msg_x}")

            if ext_pseudo is not None:
                rev = manifest.get("revision", "")
                if not rev.startswith(ext_pseudo["revision"]):
                    pkg_errors.append(
                        f"manifest revision {rev!r} does not match go.mod {EXTENSIONS_MODULE_PATH} "
                        f"commit {ext_pseudo['revision']!r}"
                    )

            for file_entry in manifest.get("files", []):
                if file_entry.get("target"):
                    continue
                rel_path = file_entry.get("path", "")
                expected_sha = file_entry.get("sha256", "")
                obj_file = objects_dir / expected_sha
                if not obj_file.is_file():
                    pkg_errors.append(
                        f"missing signed object {EXTENSIONS_OBJECTS_DIR}/{expected_sha} for {rel_path}"
                    )
                else:
                    actual_obj_sha = sha256_file(obj_file)
                    if actual_obj_sha != expected_sha:
                        pkg_errors.append(
                            f"signed object {EXTENSIONS_OBJECTS_DIR}/{expected_sha} sha256={actual_obj_sha}"
                        )
                local_file = repo_root / rel_path
                if not local_file.is_file():
                    pkg_errors.append(f"missing untargeted mirrored file {rel_path}")
                else:
                    actual_sha = sha256_file(local_file)
                    if actual_sha != expected_sha:
                        pkg_errors.append(
                            f"mirrored file {rel_path} sha256={actual_sha} != signed {expected_sha} "
                            "(republish with nectere-ext publish --pin or restore mirrored copy)"
                        )

        manifest_info["ok"] = len(pkg_errors) == 0
        if pkg_errors:
            manifest_info["errors"] = pkg_errors
            for err in pkg_errors:
                errors.append(f"extension {name}: {err}")
        package_reports.append(manifest_info)

    # The RC can verify the old and incoming snapshots. Once its companion
    # module advances, preflight the same approval set required at 2.0.0.
    if nectere_ver == "2.0.0" or (nectere_ver == "2.0.0-rc.1" and ext_mod_ver == "v1.2.0"):
        errors.extend(check_2_0_approvals(ext_mod_ver, index_data.get("sequence"), package_reports))

    return {
        "ok": len(errors) == 0,
        "module_version": ext_mod_ver,
        "nectere_version": nectere_ver,
        "nexum_version": nexum_ver,
        "index_sha256": actual_index_sha,
        "sequence": index_data.get("sequence"),
        "packages": package_reports,
        "errors": errors,
        "warnings": warnings,
    }


def parse_go_list_m_all(output: str) -> tuple[str, dict[str, str], list[str]]:
    """Parse `go list -mod=readonly -m all` into (main_module, selected_map, replacements)."""
    main_module = ""
    selected: dict[str, str] = {}
    replacements: list[str] = []

    for raw_line in output.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if "=>" in line:
            replacements.append(line)
            left, _, _ = line.partition("=>")
            parts = left.strip().split()
            if len(parts) >= 2:
                selected[parts[0]] = parts[1]
            continue
        parts = line.split()
        if len(parts) == 1:
            if not main_module:
                main_module = parts[0]
        elif len(parts) >= 2:
            selected[parts[0]] = parts[1]

    return main_module, selected, replacements


def diff_module_maps(
    base_map: dict[str, str],
    current_map: dict[str, str],
) -> dict[str, Any]:
    """Diff two {module_path: version} maps."""
    added: list[dict[str, Any]] = []
    removed: list[dict[str, Any]] = []
    changed: list[dict[str, Any]] = []
    unchanged = 0

    all_keys = sorted(set(base_map) | set(current_map))
    for path in all_keys:
        in_base = path in base_map
        in_cur = path in current_map
        is_sibling = path.startswith(SIBLING_PREFIX)
        if not in_base and in_cur:
            added.append({"path": path, "version": current_map[path], "sibling": is_sibling})
        elif in_base and not in_cur:
            removed.append({"path": path, "version": base_map[path], "sibling": is_sibling})
        elif base_map[path] != current_map[path]:
            changed.append(
                {
                    "path": path,
                    "before": base_map[path],
                    "after": current_map[path],
                    "sibling": is_sibling,
                }
            )
        else:
            unchanged += 1

    return {
        "added": added,
        "removed": removed,
        "changed": changed,
        "unchanged_count": unchanged,
        "has_changes": bool(added or removed or changed),
    }


def diff_extension_locks(
    base_lock: dict[str, Any] | None,
    current_lock: dict[str, Any] | None,
) -> dict[str, Any]:
    """Diff two extensions.lock.json structures."""
    base_pkgs = {
        p["name"]: p for p in (base_lock or {}).get("packages", []) if isinstance(p, dict)
    }
    cur_pkgs = {
        p["name"]: p for p in (current_lock or {}).get("packages", []) if isinstance(p, dict)
    }
    added: list[dict[str, Any]] = []
    removed: list[dict[str, Any]] = []
    changed: list[dict[str, Any]] = []

    for name in sorted(set(base_pkgs) | set(cur_pkgs)):
        if name not in base_pkgs:
            p = cur_pkgs[name]
            added.append(
                {
                    "name": name,
                    "version": p.get("version", ""),
                    "manifest_sha256": p.get("manifest_sha256", ""),
                }
            )
        elif name not in cur_pkgs:
            p = base_pkgs[name]
            removed.append(
                {
                    "name": name,
                    "version": p.get("version", ""),
                    "manifest_sha256": p.get("manifest_sha256", ""),
                }
            )
        else:
            bp, cp = base_pkgs[name], cur_pkgs[name]
            if (
                bp.get("version") != cp.get("version")
                or bp.get("manifest_sha256") != cp.get("manifest_sha256")
                or bool(bp.get("witness", False)) != bool(cp.get("witness", False))
            ):
                changed.append(
                    {
                        "name": name,
                        "before_version": bp.get("version", ""),
                        "after_version": cp.get("version", ""),
                        "before_manifest_sha256": bp.get("manifest_sha256", ""),
                        "after_manifest_sha256": cp.get("manifest_sha256", ""),
                    }
                )

    return {
        "base_present": base_lock is not None,
        "added": added,
        "removed": removed,
        "changed": changed,
        "has_changes": bool(added or removed or changed),
    }


def _rmtree_readonly(path: Path) -> None:
    """Remove a directory tree even when Go sets module cache files read-only."""
    if not path.exists():
        return

    def _make_writable(func: Any, target: str, _exc: Any) -> None:
        try:
            os.chmod(target, stat.S_IRWXU)
            parent = os.path.dirname(target)
            if parent:
                os.chmod(parent, stat.S_IRWXU)
        except OSError:
            pass
        func(target)

    if sys.version_info >= (3, 12):
        shutil.rmtree(path, onexc=_make_writable)
    else:
        shutil.rmtree(path, onerror=_make_writable)


def run_cmd(
    args: list[str] | tuple[str, ...],
    cwd: Path,
    env: dict[str, str],
    *,
    dry_run: bool = False,
) -> dict[str, Any]:
    cmd_str = " ".join(shlex.quote(a) for a in args)
    if dry_run:
        print(f"[dry-run] (cd {cwd} && {cmd_str})")
        return {
            "command": cmd_str,
            "cwd": str(cwd),
            "exit_code": 0,
            "elapsed_seconds": 0.0,
            "stdout": "",
            "stderr": "",
            "dry_run": True,
        }
    started = time.monotonic()
    proc = subprocess.run(
        list(args),
        cwd=str(cwd),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    elapsed = round(time.monotonic() - started, 3)
    return {
        "command": cmd_str,
        "cwd": str(cwd),
        "exit_code": proc.returncode,
        "elapsed_seconds": elapsed,
        "stdout": proc.stdout,
        "stderr": proc.stderr,
        "dry_run": False,
    }


def git_read_optional(repo_root: Path, ref: str, rel_path: str) -> str | None:
    proc = subprocess.run(
        ["git", "show", f"{ref}:{rel_path}"],
        cwd=str(repo_root),
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        return None
    return proc.stdout


def git_resolve_ref(repo_root: Path, ref: str) -> str | None:
    proc = subprocess.run(
        ["git", "rev-parse", "--verify", ref],
        cwd=str(repo_root),
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        return None
    return proc.stdout.strip()


def build_go_env(mode: str, modcache: Path | None) -> dict[str, str]:
    env = os.environ.copy()
    env["GOWORK"] = "off"
    if modcache is not None:
        env["GOMODCACHE"] = str(modcache)
    if mode == "offline":
        env["GOPROXY"] = "off"
        env["GOSUMDB"] = "off"
    return env


def resolve_base_module_graph(
    repo_root: Path,
    base_ref: str,
    target: ModuleTarget,
    mode: str,
    go_env: dict[str, str],
    *,
    dry_run: bool,
) -> tuple[dict[str, str] | None, str, str | None]:
    """Resolve the module graph at base_ref for a single module."""
    mod_rel = "go.mod" if target.rel_dir == "." else f"{target.rel_dir}/go.mod"
    sum_rel = "go.sum" if target.rel_dir == "." else f"{target.rel_dir}/go.sum"
    gomod_text = git_read_optional(repo_root, base_ref, mod_rel)
    if gomod_text is None:
        return None, "missing", f"{mod_rel} not found at {base_ref}"
    gosum_text = git_read_optional(repo_root, base_ref, sum_rel)

    parsed_base = parse_go_mod(gomod_text)
    fallback_map = {r["path"]: r["version"] for r in parsed_base["requires"]}

    if mode == "static" or dry_run:
        return fallback_map, "go.mod-static", None

    # Resolve the full MVS selected graph using go list -mod=readonly -m all
    # in an isolated temporary directory containing only base go.mod & go.sum.
    with tempfile.TemporaryDirectory(prefix="nectere-base-graph-") as tmp:
        tmp_dir = Path(tmp)
        (tmp_dir / "go.mod").write_text(gomod_text, encoding="utf-8")
        if gosum_text is not None:
            (tmp_dir / "go.sum").write_text(gosum_text, encoding="utf-8")
        res = run_cmd(
            ["go", "list", "-mod=readonly", "-m", "all"],
            cwd=tmp_dir,
            env=go_env,
            dry_run=False,
        )
        if res["exit_code"] == 0:
            _, selected, _ = parse_go_list_m_all(res["stdout"])
            return selected, "selected-graph", None
        reason = res["stderr"].strip().splitlines() or ["nonzero"]
        note = f"base go list -m all failed ({reason[0]})"
        # An offline cache can legitimately omit old dependencies. The
        # clean-cache release check must compare both resolved graphs.
        if mode == "clean-cache":
            return None, "error", note
        return fallback_map, "go.mod-fallback", note + ", using base go.mod requirements"


def collect_environment(repo_root: Path, mode: str, dry_run: bool) -> dict[str, Any]:
    git_sha = git_resolve_ref(repo_root, "HEAD") or ""
    git_ref = os.environ.get("GITHUB_REF_NAME", "")
    if not git_ref:
        proc = subprocess.run(
            ["git", "rev-parse", "--abbrev-ref", "HEAD"],
            cwd=str(repo_root),
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode == 0:
            git_ref = proc.stdout.strip()
    go_ver = ""
    if mode != "static" and not dry_run:
        proc = subprocess.run(
            ["go", "version"],
            cwd=str(repo_root),
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode == 0:
            go_ver = proc.stdout.strip()
    return {
        "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "mode": mode,
        "git_sha": git_sha,
        "git_ref": git_ref,
        "go_version": go_ver,
        "platform": f"{platform.system().lower()}/{platform.machine().lower()}",
    }


def verify_module(
    repo_root: Path,
    target: ModuleTarget,
    mode: str,
    go_env: dict[str, str],
    *,
    dry_run: bool,
) -> tuple[dict[str, Any], str]:
    """Run static and (unless static mode) Go module checks for one module."""
    mod_dir = repo_root if target.rel_dir == "." else repo_root / target.rel_dir
    gomod_path = mod_dir / "go.mod"
    gosum_path = mod_dir / "go.sum"

    errors: list[str] = []
    if not gomod_path.is_file():
        return (
            {
                "name": target.name,
                "dir": target.rel_dir,
                "ok": False,
                "errors": [f"missing {gomod_path.relative_to(repo_root)}"],
            },
            "",
        )

    parsed = parse_go_mod(gomod_path.read_text(encoding="utf-8"))
    if parsed["module"] != target.expected_module:
        errors.append(
            f"module path {parsed['module']!r} != expected {target.expected_module!r}"
        )
    if parsed["replaces"]:
        errors.append(
            f"committed go.mod contains disallowed replace directives: {parsed['replaces']}"
        )
    if not gosum_path.is_file():
        errors.append(f"missing {gosum_path.relative_to(repo_root)}")

    direct_requires = [r for r in parsed["requires"] if not r["indirect"]]
    sibling_requires = [
        r for r in parsed["requires"] if r["path"].startswith(SIBLING_PREFIX)
    ]
    if not target.allow_siblings and sibling_requires:
        errors.append(
            f"{target.name} must stay isolated from sibling modules, found: "
            + ", ".join(r["path"] for r in sibling_requires)
        )

    download_ok: bool | None = None
    verify_ok: bool | None = None
    tidy_clean: bool | None = None
    selected_modules: dict[str, str] = {
        r["path"]: r["version"] for r in parsed["requires"]
    }
    raw_list_output = ""
    graph_source = "go.mod-static"

    if mode in ("offline", "clean-cache"):
        if mode == "clean-cache":
            dl_res = run_cmd(["go", "mod", "download"], mod_dir, go_env, dry_run=dry_run)
            if not dry_run:
                download_ok = dl_res["exit_code"] == 0
                if not download_ok:
                    errors.append(
                        f"go mod download failed (exit {dl_res['exit_code']}): {dl_res['stderr'].strip()}"
                    )

        ver_res = run_cmd(["go", "mod", "verify"], mod_dir, go_env, dry_run=dry_run)
        if not dry_run:
            verify_ok = ver_res["exit_code"] == 0
            if not verify_ok:
                errors.append(
                    f"go mod verify failed (exit {ver_res['exit_code']}): {ver_res['stderr'].strip() or ver_res['stdout'].strip()}"
                )

        tidy_res = run_cmd(["go", "mod", "tidy", "-diff"], mod_dir, go_env, dry_run=dry_run)
        if not dry_run:
            tidy_clean = tidy_res["exit_code"] == 0 and tidy_res["stdout"].strip() == ""
            if not tidy_clean:
                detail = tidy_res["stdout"].strip() or tidy_res["stderr"].strip()
                errors.append(
                    f"go mod tidy -diff reported drift (exit {tidy_res['exit_code']}): {detail[:400]}"
                )

        list_res = run_cmd(
            ["go", "list", "-mod=readonly", "-m", "all"],
            mod_dir,
            go_env,
            dry_run=dry_run,
        )
        if not dry_run:
            if list_res["exit_code"] != 0:
                errors.append(
                    f"go list -mod=readonly -m all failed (exit {list_res['exit_code']}): {list_res['stderr'].strip()}"
                )
            else:
                raw_list_output = list_res["stdout"]
                _, selected_modules, list_replacements = parse_go_list_m_all(raw_list_output)
                graph_source = "go-list-m-all"
                if list_replacements:
                    errors.append(
                        f"selected module graph contains replacements: {list_replacements}"
                    )

    if not raw_list_output:
        lines = [parsed["module"]] + [
            f"{path} {ver}" for path, ver in sorted(selected_modules.items())
        ]
        raw_list_output = "\n".join(lines) + "\n"

    selected_siblings = {
        k: v for k, v in sorted(selected_modules.items()) if k.startswith(SIBLING_PREFIX)
    }

    report = {
        "name": target.name,
        "dir": target.rel_dir,
        "module": parsed["module"],
        "go_version": parsed["go"],
        "go_mod_sha256": sha256_file(gomod_path),
        "go_sum_sha256": sha256_file(gosum_path) if gosum_path.is_file() else "",
        "direct_require_count": len(direct_requires),
        "replace_directives": parsed["replaces"],
        "graph_source": graph_source,
        "selected_count": len(selected_modules),
        "selected_modules": dict(sorted(selected_modules.items())),
        "sibling_modules": selected_siblings,
        "download_ok": download_ok,
        "verify_ok": verify_ok,
        "tidy_diff_clean": tidy_clean,
        "artifact_file": target.artifact_file,
        "ok": len(errors) == 0,
        "errors": errors,
    }
    return report, raw_list_output


def format_markdown_report(manifest: dict[str, Any]) -> str:
    """Render a concise human-readable Markdown summary for PRs and CI."""
    env = manifest["environment"]
    lines: list[str] = [
        "# Nectere Dependency Verification Report",
        "",
        f"- **Status:** {'PASS' if manifest['ok'] else 'FAIL'}",
        f"- **Mode:** `{env['mode']}`",
        f"- **Git SHA:** `{env['git_sha'] or 'unknown'}` ({env['git_ref'] or 'detached'})",
        f"- **Nectere version:** `{manifest['extensions'].get('nectere_version', 'unknown')}`",
    ]
    if env.get("go_version"):
        lines.append(f"- **Go toolchain:** `{env['go_version']}`")
    lines.append(f"- **Timestamp (UTC):** `{env['timestamp_utc']}`")
    lines.append("")

    lines.append("## Modules")
    lines.append("")
    lines.append("| Module | Go | Selected | Siblings | Verify | Tidy Diff | Status |")
    lines.append("| --- | --- | ---: | ---: | --- | --- | --- |")
    for mod_name, m in manifest["modules"].items():
        verify_str = "skipped" if m["verify_ok"] is None else ("pass" if m["verify_ok"] else "FAIL")
        tidy_str = (
            "skipped"
            if m["tidy_diff_clean"] is None
            else ("clean" if m["tidy_diff_clean"] else "DRIFT")
        )
        lines.append(
            f"| `{mod_name}` | `{m.get('go_version', '')}` | {m.get('selected_count', 0)} "
            f"| {len(m.get('sibling_modules', {}))} | {verify_str} | {tidy_str} "
            f"| {'PASS' if m['ok'] else 'FAIL'} |"
        )
    lines.append("")

    sched = manifest["schedule"]
    lines.append("## Pinned Sibling Schedule")
    lines.append("")
    lines.append(
        f"- Siblings in `go.mod`: **{sched['sibling_count']}** "
        f"({sched['tag_count']} tagged, {sched['pseudo_version_count']} pseudo-versions) — "
        f"schedule alignment: **{'PASS' if sched['ok'] else 'FAIL'}**"
    )
    for w in sched.get("warnings", []):
        lines.append(f"- Warning: {w}")
    lines.append("")

    ext = manifest["extensions"]
    lines.append("## Signed Extensions (`nectere-extensions`)")
    lines.append("")
    lines.append(
        f"- Module pin: `{ext.get('module_version', '')}` | "
        f"Lockfile packages: **{len(ext.get('packages', []))}** | "
        f"Index sequence: `{ext.get('sequence')}` | "
        f"Compatibility: **{'PASS' if ext['ok'] else 'FAIL'}**"
    )
    lines.append("")

    if manifest.get("comparisons"):
        lines.append("## Selected Graph Comparison")
        lines.append("")
        for comp in manifest["comparisons"]:
            lines.append(f"### Against `{comp['label']}` ({comp['kind']})")
            lines.append("")
            for mod_name, diff in comp["modules"].items():
                method = comp.get("methods", {}).get(mod_name, "")
                method_tag = f" (`{method}`)" if method else ""
                if not diff["has_changes"]:
                    lines.append(
                        f"- `{mod_name}`{method_tag}: no module changes ({diff['unchanged_count']} unchanged)"
                    )
                else:
                    lines.append(
                        f"- `{mod_name}`{method_tag}: +{len(diff['added'])} added, "
                        f"-{len(diff['removed'])} removed, ~{len(diff['changed'])} changed"
                    )
                    for item in diff["added"]:
                        tag = " [sibling]" if item["sibling"] else ""
                        lines.append(f"  - Added `{item['path']}` `{item['version']}`{tag}")
                    for item in diff["removed"]:
                        tag = " [sibling]" if item["sibling"] else ""
                        lines.append(f"  - Removed `{item['path']}` `{item['version']}`{tag}")
                    for item in diff["changed"]:
                        tag = " [sibling]" if item["sibling"] else ""
                        lines.append(
                            f"  - Changed `{item['path']}`: `{item['before']}` -> `{item['after']}`{tag}"
                        )
            ext_diff = comp.get("extensions")
            if ext_diff:
                if not ext_diff["has_changes"]:
                    lines.append("- `extensions.lock.json`: no package changes")
                else:
                    lines.append(
                        f"- `extensions.lock.json`: +{len(ext_diff['added'])} added, "
                        f"-{len(ext_diff['removed'])} removed, ~{len(ext_diff['changed'])} changed"
                    )
            for note in comp.get("notes", []):
                lines.append(f"- Note: {note}")
            lines.append("")

    if manifest.get("tests"):
        lines.append("## Integration & Consumer Tests")
        lines.append("")
        lines.append("| Suite | Module | Status | Elapsed (s) |")
        lines.append("| --- | --- | --- | ---: |")
        for t in manifest["tests"]:
            status = "DRY-RUN" if t.get("dry_run") else ("PASS" if t["ok"] else "FAIL")
            lines.append(
                f"| `{t['name']}` | `{t['module']}` | {status} | {t['elapsed_seconds']:.2f} |"
            )
        lines.append("")

    if manifest.get("errors"):
        lines.append("## Errors")
        lines.append("")
        for err in manifest["errors"]:
            lines.append(f"- {err}")
        lines.append("")

    return "\n".join(lines)


def write_artifacts(
    out_dir: Path,
    manifest: dict[str, Any],
    module_lists: dict[str, str],
    markdown_report: str,
) -> list[str]:
    """Write manifest JSON, resolved module lists, Markdown report, and SHA256SUMS."""
    out_dir.mkdir(parents=True, exist_ok=True)
    written: list[tuple[str, bytes]] = []

    manifest_bytes = (json.dumps(manifest, indent=2, sort_keys=False) + "\n").encode("utf-8")
    (out_dir / "dependencies-manifest.json").write_bytes(manifest_bytes)
    written.append(("dependencies-manifest.json", manifest_bytes))

    for target in MODULES:
        content_bytes = module_lists[target.name].encode("utf-8")
        (out_dir / target.artifact_file).write_bytes(content_bytes)
        written.append((target.artifact_file, content_bytes))

    report_bytes = (markdown_report.rstrip("\n") + "\n").encode("utf-8")
    (out_dir / "dependencies-report.md").write_bytes(report_bytes)
    written.append(("dependencies-report.md", report_bytes))

    checksum_lines = [
        f"{sha256_bytes(content)}  {filename}"
        for filename, content in sorted(written, key=lambda item: item[0])
    ]
    (out_dir / "SHA256SUMS").write_text("\n".join(checksum_lines) + "\n", encoding="utf-8")
    return [name for name, _ in written] + ["SHA256SUMS"]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Verify Nectere Go dependencies, pinned sibling schedule, and extensions."
    )
    parser.add_argument(
        "--mode",
        choices=("offline", "clean-cache", "static"),
        default="offline",
        help="Verification mode: offline (default), clean-cache (empty GOMODCACHE), or static.",
    )
    parser.add_argument(
        "--compare-base",
        default=None,
        help="Optional Git ref (e.g. origin/main, HEAD, or a previous tag) to compare module graphs against.",
    )
    parser.add_argument(
        "--compare-manifest",
        default=None,
        help="Optional path to a prior dependencies-manifest.json to compare selected module graphs against.",
    )
    parser.add_argument(
        "--out-dir",
        default=None,
        help="Directory to write dependencies-manifest.json, module lists, report, and SHA256SUMS.",
    )
    parser.add_argument(
        "--modcache",
        default=None,
        help="Optional explicit GOMODCACHE directory (for clean-cache, must be absent or empty).",
    )
    parser.add_argument(
        "--keep-cache",
        action="store_true",
        help="Keep temporary GOMODCACHE created in clean-cache mode instead of deleting it.",
    )
    parser.add_argument(
        "--skip-tests",
        action="store_true",
        help="Skip Go integration and consumer test suites (still runs module checks and manifest output).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print Go commands without executing them; still runs static checks.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        dest="emit_json",
        help="Print the structured manifest JSON to stdout instead of the Markdown summary.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    repo_root = Path(__file__).resolve().parent.parent

    temp_modcache: Path | None = None
    active_modcache: Path | None = None
    if args.modcache:
        active_modcache = Path(args.modcache).resolve()
        if args.mode == "clean-cache":
            if active_modcache.exists() and any(active_modcache.iterdir()):
                print(
                    f"error: --modcache {active_modcache} is not empty for clean-cache mode",
                    file=sys.stderr,
                )
                return 2
            active_modcache.mkdir(parents=True, exist_ok=True)
    elif args.mode == "clean-cache" and not args.dry_run:
        temp_modcache = Path(tempfile.mkdtemp(prefix="nectere-gomodcache-"))
        active_modcache = temp_modcache

    go_env = build_go_env(args.mode, active_modcache)

    try:
        all_errors: list[str] = []
        module_reports: dict[str, dict[str, Any]] = {}
        module_lists: dict[str, str] = {}

        for target in MODULES:
            mod_report, raw_list = verify_module(
                repo_root, target, args.mode, go_env, dry_run=args.dry_run
            )
            module_reports[target.name] = mod_report
            module_lists[target.name] = raw_list
            for err in mod_report.get("errors", []):
                all_errors.append(f"[{target.name}] {err}")

        root_gomod = parse_go_mod((repo_root / "go.mod").read_text(encoding="utf-8"))
        sched_path = repo_root / SCHEDULE_DOC
        if sched_path.is_file():
            sched_rows = parse_schedule_doc(sched_path.read_text(encoding="utf-8"))
            schedule_report = check_schedule_alignment(root_gomod, sched_rows)
        else:
            schedule_report = {
                "ok": False,
                "sibling_count": 0,
                "tag_count": 0,
                "pseudo_version_count": 0,
                "siblings": [],
                "errors": [f"missing {SCHEDULE_DOC}"],
                "warnings": [],
            }
        for err in schedule_report["errors"]:
            all_errors.append(f"[schedule] {err}")

        extensions_report = check_extensions(repo_root, root_gomod)
        for err in extensions_report["errors"]:
            all_errors.append(f"[extensions] {err}")

        current_lock: dict[str, Any] | None = None
        lock_file = repo_root / EXTENSIONS_LOCK_FILE
        if lock_file.is_file():
            current_lock = json.loads(lock_file.read_text(encoding="utf-8"))

        comparisons: list[dict[str, Any]] = []
        if args.compare_base:
            resolved_sha = git_resolve_ref(repo_root, args.compare_base)
            if not resolved_sha:
                all_errors.append(
                    f"[compare-base] unable to resolve git ref {args.compare_base!r}"
                )
            else:
                comp_mods: dict[str, Any] = {}
                comp_methods: dict[str, str] = {}
                comp_notes: list[str] = []
                for target in MODULES:
                    base_map, method, note = resolve_base_module_graph(
                        repo_root,
                        resolved_sha,
                        target,
                        args.mode,
                        go_env,
                        dry_run=args.dry_run,
                    )
                    comp_methods[target.name] = method
                    if note:
                        comp_notes.append(f"{target.name}: {note}")
                    if method == "error":
                        all_errors.append(f"[compare-base] {target.name}: {note}")
                        continue
                    comp_mods[target.name] = diff_module_maps(
                        base_map or {},
                        module_reports[target.name]["selected_modules"],
                    )
                base_lock_raw = git_read_optional(repo_root, resolved_sha, EXTENSIONS_LOCK_FILE)
                base_lock = json.loads(base_lock_raw) if base_lock_raw else None
                comparisons.append(
                    {
                        "kind": "git-ref",
                        "label": f"{args.compare_base} ({resolved_sha[:12]})",
                        "ref": args.compare_base,
                        "sha": resolved_sha,
                        "methods": comp_methods,
                        "modules": comp_mods,
                        "extensions": diff_extension_locks(base_lock, current_lock),
                        "notes": comp_notes,
                    }
                )

        if args.compare_manifest:
            prior_path = Path(args.compare_manifest)
            if not prior_path.is_file():
                all_errors.append(f"[compare-manifest] missing file {prior_path}")
            else:
                prior = json.loads(prior_path.read_text(encoding="utf-8"))
                comp_mods = {}
                comp_methods = {}
                for target in MODULES:
                    prior_mod = prior.get("modules", {}).get(target.name, {})
                    prior_selected = prior_mod.get("selected_modules", {})
                    comp_methods[target.name] = "saved-manifest"
                    comp_mods[target.name] = diff_module_maps(
                        prior_selected,
                        module_reports[target.name]["selected_modules"],
                    )
                prior_ext_pkgs = prior.get("extensions", {}).get("packages")
                prior_lock_view = (
                    {"packages": prior_ext_pkgs} if isinstance(prior_ext_pkgs, list) else None
                )
                comparisons.append(
                    {
                        "kind": "manifest",
                        "label": str(prior_path),
                        "methods": comp_methods,
                        "modules": comp_mods,
                        "extensions": diff_extension_locks(prior_lock_view, current_lock),
                        "notes": [],
                    }
                )

        test_results: list[dict[str, Any]] = []
        if args.mode in ("offline", "clean-cache") and not args.skip_tests:
            module_dirs = {
                target.name: (repo_root if target.rel_dir == "." else repo_root / target.rel_dir)
                for target in MODULES
            }
            for suite in TEST_SUITES:
                res = run_cmd(
                    suite.args,
                    cwd=module_dirs[suite.module],
                    env=go_env,
                    dry_run=args.dry_run,
                )
                ok = res["exit_code"] == 0
                entry: dict[str, Any] = {
                    "name": suite.name,
                    "module": suite.module,
                    "description": suite.description,
                    "command": res["command"],
                    "exit_code": res["exit_code"],
                    "elapsed_seconds": res["elapsed_seconds"],
                    "ok": ok,
                    "dry_run": res["dry_run"],
                }
                if not ok:
                    tail = (res["stderr"] or res["stdout"]).strip().splitlines()[-15:]
                    entry["output_tail"] = "\n".join(tail)
                    all_errors.append(
                        f"[test:{suite.name}] exited with code {res['exit_code']}"
                    )
                test_results.append(entry)

        manifest: dict[str, Any] = {
            "schema": 1,
            "ok": len(all_errors) == 0,
            "environment": collect_environment(repo_root, args.mode, args.dry_run),
            "modules": module_reports,
            "schedule": schedule_report,
            "extensions": extensions_report,
            "comparisons": comparisons,
            "tests": test_results,
            "errors": all_errors,
        }

        markdown_report = format_markdown_report(manifest)

        if args.out_dir:
            write_artifacts(Path(args.out_dir), manifest, module_lists, markdown_report)

        if args.emit_json:
            print(json.dumps(manifest, indent=2))
        else:
            print(markdown_report)

        return 0 if manifest["ok"] else 1
    finally:
        if temp_modcache is not None and not args.keep_cache:
            _rmtree_readonly(temp_modcache)


if __name__ == "__main__":
    raise SystemExit(main())
