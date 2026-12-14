"""Version ordering and revision extraction for the dependency report."""

from __future__ import annotations

import re

SEMVER_RE = re.compile(
    r"^v?(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)"
    r"(?:-([0-9A-Za-z.-]+))?(?:\+([0-9A-Za-z.-]+))?$"
)
PSEUDO_VERSION_RE = re.compile(
    r"^v(?:0\.0\.0-|(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)-(?:[0-9A-Za-z.-]+\.)?0\.)"
    r"(\d{14})-([0-9a-f]{12})(?:\+incompatible)?$"
)


def parse_semver(raw: str) -> tuple[int, int, int, tuple[tuple[int, int | str], ...]]:
    """Parse SemVer 2.0.0 with optional leading 'v' into a sortable key."""
    m = SEMVER_RE.fullmatch(raw.strip())
    if not m:
        raise ValueError(f"invalid semver: {raw!r}")
    major, minor, patch = int(m.group(1)), int(m.group(2)), int(m.group(3))
    pre_raw = m.group(4)
    if not pre_raw:
        # Sentinel (2,) sorts higher than any prerelease (1, ...).
        return (major, minor, patch, ((2, ""),))
    parts: list[tuple[int, int | str]] = [(1, "")]
    for ident in pre_raw.split("."):
        if ident.isdigit():
            parts.append((0, int(ident)))
        else:
            parts.append((1, ident))
    return (major, minor, patch, tuple(parts))


def compare_semver(a: str, b: str) -> int:
    """Compare two SemVer strings; returns -1, 0, or 1."""
    ka, kb = parse_semver(a), parse_semver(b)
    return (ka > kb) - (ka < kb)


def check_semver_range(version: str, min_v: str, max_exclusive: str) -> tuple[bool, str]:
    """Check inclusive min_v <= version < max_exclusive."""
    try:
        if compare_semver(version, min_v) < 0:
            return False, f"{version} < min {min_v}"
        if compare_semver(version, max_exclusive) >= 0:
            return False, f"{version} >= max_exclusive {max_exclusive}"
    except ValueError as exc:
        return False, str(exc)
    return True, f"{version} in [{min_v}, {max_exclusive})"


def parse_pseudo_version(version: str) -> dict[str, str] | None:
    """Extract timestamp and 12-hex revision from a Go pseudo-version, or None."""
    m = PSEUDO_VERSION_RE.fullmatch(version.strip())
    if not m:
        return None
    return {"timestamp": m.group(1), "revision": m.group(2)}
