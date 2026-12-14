"""Check bundled docs and executables without running cross-built code."""

import gzip
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import zipfile


BUNDLE_DOCS = (
    "README.md", "docs/first-swarm.md", "docs/FIDES.md",
    "fides/testdata/handoff.json", "fides/testdata/pins.json", "fides/testdata/standing.json",
    "fides/testdata/portable/proofs.json", "fides/testdata/portable/pins.json",
    "fides/testdata/portable/binding-a.json", "fides/testdata/portable/binding-b.json",
    "fides/testdata/portable/attestation.json", "fides/testdata/portable/standing.json",
    "docs/images/swarm.svg", "docs/images/task-review.svg", "docs/images/plugin.svg",
)

COMMANDS = (
    "dag-ctl", "fides", "nectere-mcp", "nectere-hook", "nectere-gate-witness",
    "nectere-proof-verifier", "nectere-pacer", "nectere-budget-treasurer",
    "nectere-liveness-detector", "nectere-actuator", "nectere-mesh-broker",
    "nectere-event-sentinel", "nectere-exec", "nectere-compute",
)


def verify_binary(reader, command, expected_settings):
    with tempfile.NamedTemporaryFile() as binary:
        shutil.copyfileobj(reader, binary)
        binary.flush()
        info = json.loads(subprocess.check_output(["go", "version", "-m", "-json", binary.name]))
    settings = {setting["Key"]: setting["Value"] for setting in info["Settings"]}
    if info["Path"] != "github.com/WillBeebe/nectere/cmd/" + command:
        raise ValueError(f"{command} contains the wrong command: {info['Path']}")
    for key, value in expected_settings.items():
        if settings.get(key) != value:
            raise ValueError(f"{command} has {key}={settings.get(key)!r}, expected {value!r}")


def verify_archive(dist_dir, host, target_os, arch, revision):
    archive = dist_dir / f"{host}-{target_os}-{arch}.tar.gz"
    settings = {"GOOS": target_os, "GOARCH": arch, "CGO_ENABLED": "0"}
    if revision:
        settings.update({"vcs.revision": revision, "vcs.modified": "false"})
    binaries = {f"bin/{command}": command for command in COMMANDS}
    required = {".runtime_version", *BUNDLE_DOCS}
    if host == "nectere":
        binaries["sidecars/dag_runner/dag-runner"] = "dag-runner"
        required.update({"plugin.json", "hooks.json", "mcp_config.json", "sidecars/dag_runner/sidecar.json"})
    elif host == "cursor-nectere":
        binaries["bin/dag-runner"] = "dag-runner"
        required.update({".cursor-plugin/plugin.json", ".mcp.json", "hooks/hooks.json", "docs/CURSOR_DRIVER.md"})
    elif host == "claude-nectere":
        binaries["bin/dag-runner"] = "dag-runner"
        required.update({".claude-plugin/plugin.json", ".mcp.json", "claude_desktop_config.example.json", "hooks/hooks.json", "docs/CLAUDE_DRIVER.md"})
    elif host == "opencode-nectere":
        binaries["bin/dag-runner"] = "dag-runner"
        required.update({"opencode.json", "AGENTS.md", "plugins/nectere.ts", "commands/nectere.md", "docs/OPENCODE_DRIVER.md"})
    else:
        binaries["bin/dag-runner"] = "dag-runner"
        required.update({"plugin.json", "hooks.json", ".mcp.json", "AGENTS.md", "docs/CODEX_DRIVER.md"})

    required.update(binaries)
    seen = set()
    with gzip.open(archive, "rb") as stream, tarfile.open(fileobj=stream, mode="r|") as bundle:
        for entry in bundle:
            root, _, member = entry.name.partition("/")
            if root != host or member not in required:
                continue
            if member in seen or not entry.isfile() or entry.size == 0:
                raise ValueError(f"invalid or duplicate archive member: {entry.name}")
            seen.add(member)
            if member in binaries:
                if not entry.mode & 0o100:
                    raise ValueError(f"{entry.name} lacks execute permission")
                with bundle.extractfile(entry) as reader:
                    verify_binary(reader, binaries[member], settings)
        # Tar ends before the gzip trailer. Read through it to validate the CRC.
        while stream.read(1024 * 1024):
            pass
    if missing := required - seen:
        raise ValueError("missing archive members: " + ", ".join(sorted(missing)))
    print(f"Verified {archive.name} ({len(binaries)} executables)")


def verify_mcpb(dist_dir, target_os, arch, revision):
    archive = dist_dir / f"claude-nectere-{target_os}-{arch}.mcpb"
    settings = {"GOOS": target_os, "GOARCH": arch, "CGO_ENABLED": "0"}
    if revision:
        settings.update({"vcs.revision": revision, "vcs.modified": "false"})
    binaries = {"bin/dag-runner": "dag-runner"}
    binaries.update({f"bin/{command}": command for command in COMMANDS})
    required = {"manifest.json", ".runtime_version", *BUNDLE_DOCS}
    required.update(binaries)
    seen = set()
    with zipfile.ZipFile(archive, "r") as bundle:
        for info in bundle.infolist():
            member = info.filename
            if member not in required:
                continue
            if member in seen or info.is_dir() or info.file_size == 0:
                raise ValueError(f"invalid or duplicate archive member: {member}")
            seen.add(member)
            if member == "manifest.json":
                manifest = json.loads(bundle.read(info).decode("utf-8"))
                if manifest.get("manifest_version") != "0.3":
                    raise ValueError(f"unexpected manifest_version: {manifest.get('manifest_version')!r}")
                entry = (manifest.get("server") or {}).get("entry_point")
                if entry != "bin/nectere-mcp":
                    raise ValueError(f"unexpected server.entry_point: {entry!r}")
            elif member in binaries:
                mode = (info.external_attr >> 16) & 0o777
                if not mode & 0o100:
                    raise ValueError(f"{member} lacks execute permission (mode={oct(mode)})")
                with bundle.open(info, "r") as reader:
                    verify_binary(reader, binaries[member], settings)
    if missing := required - seen:
        raise ValueError("missing archive members: " + ", ".join(sorted(missing)))
    print(f"Verified {archive.name} ({len(binaries)} executables)")


if __name__ == "__main__":
    dist, target_os, arch = sys.argv[1:]
    revision = os.environ.get("GITHUB_SHA")
    if revision:
        try:
            revision = subprocess.check_output(
                ["git", "rev-parse", "--verify", "--end-of-options", revision + "^{commit}"],
                text=True,
            ).strip()
        except subprocess.CalledProcessError:
            sys.exit(f"could not resolve GITHUB_SHA {revision} to a commit in this checkout")
    for host in ("nectere", "codex-nectere", "cursor-nectere", "claude-nectere", "opencode-nectere"):
        try:
            verify_archive(Path(dist), host, target_os, arch, revision)
        except (OSError, EOFError, ValueError, tarfile.TarError, subprocess.CalledProcessError) as error:
            sys.exit(f"{host}-{target_os}-{arch}.tar.gz: {error}")
    try:
        verify_mcpb(Path(dist), target_os, arch, revision)
    except (OSError, EOFError, ValueError, zipfile.BadZipFile, subprocess.CalledProcessError) as error:
        sys.exit(f"claude-nectere-{target_os}-{arch}.mcpb: {error}")
