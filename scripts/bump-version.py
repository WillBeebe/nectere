#!/usr/bin/env python3
"""Bump and verify Nectere release version across tracked plugin manifests."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import re
import sys

SEMVER_CORE = r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
SEMVER_PRERELEASE = r"(?:0|[1-9][0-9]*|[0-9]*[a-zA-Z-][0-9a-zA-Z-]*)"
SEMVER_PATTERN = rf"{SEMVER_CORE}(?:-{SEMVER_PRERELEASE}(?:\.{SEMVER_PRERELEASE})*)?"
SEMVER_RE = re.compile(rf"^{SEMVER_PATTERN}$")
NECTERE_BANNER_RE = re.compile(r"\bNectere v([0-9A-Za-z+-]+(?:\.[0-9A-Za-z+-]+)*)")

RUNTIME_VERSION_FILE = ".runtime_version"
BINARY_VERSION_GO_FILE = "internal/activeconv/env.go"
BINARY_VERSION_RE = re.compile(r'^(var BinaryVersion = ")([^"]+)(")$', re.MULTILINE)
SIDECAR_MANIFEST_FILE = "sidecars/dag_runner/sidecar.json"

# Tracked JSON manifests within the Nectere plugin tree.
# Each entry maps relative path -> check_marketplace_plugins flag.
TRACKED_JSON_MANIFESTS: tuple[tuple[str, bool], ...] = (
    ("plugin.json", False),
    ("agent-plugins/plugin.json", False),
    (".claude-plugin/marketplace.json", True),
    ("claude/.claude-plugin/plugin.json", False),
    ("claude/mcpb/manifest.json", False),
    ("codex/plugin.json", False),
    ("codex/.codex-plugin/plugin.json", False),
    ("cursor/.cursor-plugin/plugin.json", False),
)

# Tracked Markdown guides whose title banner embeds "Nectere v<version>".
TRACKED_MARKDOWN_GUIDES: tuple[str, ...] = (
    "codex/AGENTS.md",
    "opencode/AGENTS.md",
)


def validate_semver(version: str) -> str:
    """Validate semver X.Y.Z with optional pre-release (no leading 'v')."""
    if not SEMVER_RE.fullmatch(version):
        raise ValueError(
            f"invalid semver {version!r}: expected X.Y.Z or X.Y.Z-prerelease without leading 'v'"
        )
    return version


def _read_json_object(path: Path) -> dict:
    raw = path.read_text(encoding="utf-8")
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError(f"{path}: expected top-level JSON object")
    return data


def _write_json_object(path: Path, data: dict) -> bool:
    rendered = json.dumps(data, indent=2, ensure_ascii=False) + "\n"
    existing = path.read_text(encoding="utf-8") if path.exists() else None
    if existing == rendered:
        return False
    path.write_text(rendered, encoding="utf-8")
    return True


def _write_text_if_changed(path: Path, content: str) -> bool:
    existing = path.read_text(encoding="utf-8") if path.exists() else None
    if existing == content:
        return False
    path.write_text(content, encoding="utf-8")
    return True


def _replace_nectere_banners(text: str, version: str) -> str:
    return NECTERE_BANNER_RE.sub(f"Nectere v{version}", text)


def _check_nectere_banners(
    label: str, text: str, expected: str, *, require_present: bool
) -> list[str]:
    matches = NECTERE_BANNER_RE.findall(text)
    if require_present and not matches:
        return [f"{label}: missing 'Nectere v{expected}' banner"]
    return [
        f"{label}: banner has Nectere v{found}, expected Nectere v{expected}"
        for found in matches
        if found != expected
    ]


def _update_json_manifest(
    path: Path, version: str, *, has_plugins_array: bool, require_banner: bool
) -> bool:
    data = _read_json_object(path)
    if "version" not in data:
        raise ValueError(f"{path}: missing 'version' field")
    data["version"] = version

    desc = data.get("description")
    if isinstance(desc, str):
        if require_banner and not NECTERE_BANNER_RE.search(desc):
            raise ValueError(f"{path}: description missing 'Nectere v...' banner")
        if NECTERE_BANNER_RE.search(desc):
            data["description"] = _replace_nectere_banners(desc, version)

    if has_plugins_array:
        plugins = data.get("plugins")
        if not isinstance(plugins, list) or not plugins:
            raise ValueError(f"{path}: missing non-empty 'plugins' array")
        for idx, entry in enumerate(plugins):
            if not isinstance(entry, dict) or "version" not in entry:
                raise ValueError(f"{path}: plugins[{idx}] missing 'version' field")
            entry["version"] = version
            entry_desc = entry.get("description")
            if isinstance(entry_desc, str) and NECTERE_BANNER_RE.search(entry_desc):
                entry["description"] = _replace_nectere_banners(entry_desc, version)

    return _write_json_object(path, data)


def _check_json_manifest(
    label: str,
    path: Path,
    expected: str,
    *,
    has_plugins_array: bool,
    require_banner: bool,
) -> list[str]:
    if not path.is_file():
        return [f"{label}: missing file ({path})"]
    try:
        data = _read_json_object(path)
    except (OSError, json.JSONDecodeError, ValueError) as exc:
        return [f"{label}: {exc}"]

    errors: list[str] = []
    got_ver = data.get("version")
    if got_ver != expected:
        errors.append(f"{label}: version={got_ver!r}, expected {expected!r}")

    desc = data.get("description")
    if isinstance(desc, str):
        errors.extend(
            _check_nectere_banners(
                f"{label}.description", desc, expected, require_present=require_banner
            )
        )
    elif require_banner:
        errors.append(f"{label}: missing string 'description' field")

    if has_plugins_array:
        plugins = data.get("plugins")
        if not isinstance(plugins, list) or not plugins:
            errors.append(f"{label}: missing non-empty 'plugins' array")
        else:
            for idx, entry in enumerate(plugins):
                if not isinstance(entry, dict):
                    errors.append(f"{label}.plugins[{idx}]: expected object")
                    continue
                p_ver = entry.get("version")
                if p_ver != expected:
                    errors.append(
                        f"{label}.plugins[{idx}]: version={p_ver!r}, expected {expected!r}"
                    )
                p_desc = entry.get("description")
                if isinstance(p_desc, str):
                    errors.extend(
                        _check_nectere_banners(
                            f"{label}.plugins[{idx}].description",
                            p_desc,
                            expected,
                            require_present=require_banner,
                        )
                    )
                elif require_banner:
                    errors.append(
                        f"{label}.plugins[{idx}]: missing string 'description' field"
                    )
    return errors


def _update_markdown_guide(path: Path, version: str) -> bool:
    raw = path.read_text(encoding="utf-8")
    if not NECTERE_BANNER_RE.search(raw):
        raise ValueError(f"{path}: missing 'Nectere v...' header banner")
    updated = _replace_nectere_banners(raw, version)
    return _write_text_if_changed(path, updated)


def _check_markdown_guide(label: str, path: Path, expected: str) -> list[str]:
    if not path.is_file():
        return [f"{label}: missing file ({path})"]
    try:
        raw = path.read_text(encoding="utf-8")
    except OSError as exc:
        return [f"{label}: {exc}"]
    return _check_nectere_banners(label, raw, expected, require_present=True)


def _update_binary_version_go(path: Path, version: str) -> bool:
    raw = path.read_text(encoding="utf-8")
    matches = BINARY_VERSION_RE.findall(raw)
    if len(matches) != 1:
        raise ValueError(
            f"{path}: expected exactly 1 'var BinaryVersion = \"...\"' line, found {len(matches)}"
        )
    updated = BINARY_VERSION_RE.sub(rf"\g<1>{version}\g<3>", raw, count=1)
    return _write_text_if_changed(path, updated)


def _check_binary_version_go(label: str, path: Path, expected: str) -> list[str]:
    if not path.is_file():
        return [f"{label}: missing file ({path})"]
    try:
        raw = path.read_text(encoding="utf-8")
    except OSError as exc:
        return [f"{label}: {exc}"]
    matches = BINARY_VERSION_RE.findall(raw)
    if len(matches) != 1:
        return [
            f"{label}: expected exactly 1 'var BinaryVersion = \"...\"' line, found {len(matches)}"
        ]
    got = matches[0][1]
    if got != expected:
        return [f"{label}: BinaryVersion={got!r}, expected {expected!r}"]
    return []


def _update_sidecar_manifest(path: Path, version: str) -> bool:
    data = _read_json_object(path)
    desc = data.get("description")
    if not isinstance(desc, str):
        raise ValueError(f"{path}: missing string 'description' field")
    if not NECTERE_BANNER_RE.search(desc):
        return False
    data["description"] = _replace_nectere_banners(desc, version)
    return _write_json_object(path, data)


def _check_sidecar_manifest(label: str, path: Path, expected: str) -> list[str]:
    if not path.is_file():
        return [f"{label}: missing file ({path})"]
    try:
        data = _read_json_object(path)
    except (OSError, json.JSONDecodeError, ValueError) as exc:
        return [f"{label}: {exc}"]
    desc = data.get("description")
    if not isinstance(desc, str):
        return [f"{label}: missing string 'description' field"]
    return _check_nectere_banners(
        f"{label}.description", desc, expected, require_present=False
    )


def bump_version(repo_root: Path, version: str, overlay_dir: Path | None) -> list[str]:
    """Update .runtime_version and all tracked manifests to version."""
    validate_semver(version)
    changed: list[str] = []

    rv_path = repo_root / RUNTIME_VERSION_FILE
    if _write_text_if_changed(rv_path, f"{version}\n"):
        changed.append(RUNTIME_VERSION_FILE)

    bv_path = repo_root / BINARY_VERSION_GO_FILE
    if not bv_path.is_file():
        raise FileNotFoundError(f"tracked Go version file missing: {bv_path}")
    if _update_binary_version_go(bv_path, version):
        changed.append(BINARY_VERSION_GO_FILE)

    sc_path = repo_root / SIDECAR_MANIFEST_FILE
    if not sc_path.is_file():
        raise FileNotFoundError(f"tracked sidecar manifest missing: {sc_path}")
    if _update_sidecar_manifest(sc_path, version):
        changed.append(SIDECAR_MANIFEST_FILE)

    for rel, has_plugins in TRACKED_JSON_MANIFESTS:
        path = repo_root / rel
        if not path.is_file():
            raise FileNotFoundError(f"tracked manifest missing: {path}")
        if _update_json_manifest(
            path, version, has_plugins_array=has_plugins, require_banner=False
        ):
            changed.append(rel)

    for rel in TRACKED_MARKDOWN_GUIDES:
        path = repo_root / rel
        if not path.is_file():
            raise FileNotFoundError(f"tracked guide missing: {path}")
        if _update_markdown_guide(path, version):
            changed.append(rel)

    if overlay_dir is not None:
        overlay_manifest = overlay_dir / "plugin.json"
        if not overlay_manifest.is_file():
            raise FileNotFoundError(f"overlay plugin.json missing: {overlay_manifest}")
        if _update_json_manifest(
            overlay_manifest, version, has_plugins_array=False, require_banner=False
        ):
            changed.append(str(overlay_manifest))
        overlay_sidecar = overlay_dir / SIDECAR_MANIFEST_FILE
        if overlay_sidecar.is_file() and _update_sidecar_manifest(overlay_sidecar, version):
            changed.append(str(overlay_sidecar))

    return changed


def check_versions(repo_root: Path, overlay_dir: Path | None) -> tuple[str, list[str]]:
    """Verify all tracked version fields match .runtime_version."""
    rv_path = repo_root / RUNTIME_VERSION_FILE
    if not rv_path.is_file():
        return "", [f"{RUNTIME_VERSION_FILE}: missing file ({rv_path})"]

    expected = rv_path.read_text(encoding="utf-8").strip()
    try:
        validate_semver(expected)
    except ValueError as exc:
        return expected, [f"{RUNTIME_VERSION_FILE}: {exc}"]

    errors: list[str] = []
    errors.extend(
        _check_binary_version_go(
            BINARY_VERSION_GO_FILE, repo_root / BINARY_VERSION_GO_FILE, expected
        )
    )
    errors.extend(
        _check_sidecar_manifest(
            SIDECAR_MANIFEST_FILE, repo_root / SIDECAR_MANIFEST_FILE, expected
        )
    )
    for rel, has_plugins in TRACKED_JSON_MANIFESTS:
        errors.extend(
            _check_json_manifest(
                rel,
                repo_root / rel,
                expected,
                has_plugins_array=has_plugins,
                require_banner=False,
            )
        )

    for rel in TRACKED_MARKDOWN_GUIDES:
        errors.extend(_check_markdown_guide(rel, repo_root / rel, expected))

    if overlay_dir is not None:
        overlay_manifest = overlay_dir / "plugin.json"
        errors.extend(
            _check_json_manifest(
                str(overlay_manifest),
                overlay_manifest,
                expected,
                has_plugins_array=False,
                require_banner=False,
            )
        )
        overlay_sidecar = overlay_dir / SIDECAR_MANIFEST_FILE
        if overlay_sidecar.is_file():
            errors.extend(
                _check_sidecar_manifest(str(overlay_sidecar), overlay_sidecar, expected)
            )

    return expected, errors


def build_parser() -> argparse.ArgumentParser:
    default_repo = Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(
        description="Bump or verify Nectere release version across tracked manifests."
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--version",
        help="Target semver X.Y.Z (with optional -prerelease, no leading 'v').",
    )
    mode.add_argument(
        "--check",
        action="store_true",
        help="Verify all tracked version fields match .runtime_version.",
    )
    parser.add_argument(
        "--overlay-dir",
        type=Path,
        default=None,
        help="Optional overlay directory containing plugin.json to bump or check.",
    )
    parser.add_argument(
        "--repo",
        type=Path,
        default=default_repo,
        help=argparse.SUPPRESS,
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    repo_root = args.repo.resolve()
    overlay_dir = args.overlay_dir.resolve() if args.overlay_dir is not None else None

    if args.check:
        expected, errors = check_versions(repo_root, overlay_dir)
        if errors:
            for err in errors:
                print(f"version-check: {err}", file=sys.stderr)
            return 1
        checked_count = (
            3 + len(TRACKED_JSON_MANIFESTS) + len(TRACKED_MARKDOWN_GUIDES)
        )
        if overlay_dir is not None:
            checked_count += 1
        print(
            f"version-check: OK ({expected} across {checked_count} tracked manifests)"
        )
        return 0

    try:
        validate_semver(args.version)
    except ValueError as exc:
        parser.error(str(exc))

    try:
        changed = bump_version(repo_root, args.version, overlay_dir)
    except (OSError, json.JSONDecodeError, ValueError) as exc:
        print(f"bump-version: {exc}", file=sys.stderr)
        return 1

    if changed:
        print(f"bump-version: set {args.version} (updated: {', '.join(changed)})")
    else:
        print(f"bump-version: already at {args.version}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
