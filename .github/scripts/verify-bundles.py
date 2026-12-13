"""Check the executables shipped to each host without running cross-built code."""

import gzip
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile


COMMANDS = (
    "dag-ctl", "nectere-mcp", "nectere-hook", "nectere-gate-witness",
    "nectere-proof-verifier", "nectere-pacer", "nectere-budget-treasurer",
    "nectere-liveness-detector", "nectere-actuator", "nectere-mesh-broker",
    "nectere-event-sentinel", "nectere-exec",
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
    required = {".runtime_version", "docs/first-swarm.md"}
    if host == "nectere":
        binaries["sidecars/dag_runner/dag-runner"] = "dag-runner"
        required.update({"plugin.json", "hooks.json", "mcp_config.json", "sidecars/dag_runner/sidecar.json"})
    elif host == "cursor-nectere":
        binaries["bin/dag-runner"] = "dag-runner"
        required.update({".cursor-plugin/plugin.json", ".mcp.json", "hooks/hooks.json", "docs/CURSOR_DRIVER.md"})
    else:
        binaries["bin/dag-runner"] = "dag-runner"
        required.update({"plugin.json", "hooks.json", ".mcp.json", "AGENTS.md"})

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
    for host in ("nectere", "codex-nectere", "cursor-nectere"):
        try:
            verify_archive(Path(dist), host, target_os, arch, revision)
        except (OSError, EOFError, ValueError, tarfile.TarError, subprocess.CalledProcessError) as error:
            sys.exit(f"{host}-{target_os}-{arch}.tar.gz: {error}")
