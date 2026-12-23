"""Check bundled docs and executables without running cross-built code."""

import argparse
import concurrent.futures
import gzip
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import threading
import zipfile


CORE_HOSTS = ("nectere",)
HOST_TAR_BUNDLES = (
    "codex-nectere",
    "cursor-nectere",
    "claude-nectere",
    "opencode-nectere",
    "agent-plugins-nectere",
)

BUNDLE_DOCS = (
    "README.md", "docs/first-swarm.md", "docs/FIDES.md", "docs/EXTENSIONS.md",
    "docs/fari.md", "docs/fari-gateway.md", "docs/model-guides.md", "docs/model-tapers.md",
    "internal/modelguide/guides/catalog.json",
    "internal/modeltaper/tapers/catalog.json",
    "internal/recordpolicy/recording.fari",
    *(f"internal/modelguide/guides/{guide}.fari" for guide in
      json.loads(Path("internal/modelguide/guides/catalog.json").read_bytes())),
    *(f"internal/modeltaper/tapers/{taper}.fari" for taper in
      json.loads(Path("internal/modeltaper/tapers/catalog.json").read_bytes())),
    "docs/agent-catalog.md", "docs/ecosystem.md", "docs/obligations.md",
    "docs/nectere-extension.schema.json", "docs/nectere-2.md", "extensions.lock.json",
    "fides/testdata/handoff.json", "fides/testdata/pins.json", "fides/testdata/standing.json",
    "fides/testdata/portable/proofs.json", "fides/testdata/portable/pins.json",
    "fides/testdata/portable/binding-a.json", "fides/testdata/portable/binding-b.json",
    "fides/testdata/portable/attestation.json", "fides/testdata/portable/standing.json",
    "docs/images/swarm.svg", "docs/images/task-review.svg", "docs/images/plugin.svg",
)

COMMANDS = (
    "nectere-ext", "dag-ctl", "fides", "nectere-guides", "nectere-tapers", "nectere-fari-gateway", "nectere-mcp", "nectere-hook", "nectere-gate-witness",
    "nectere-proof-verifier", "nectere-pacer", "nectere-budget-treasurer",
    "nectere-liveness-detector", "nectere-actuator", "nectere-mesh-broker",
    "nectere-event-sentinel", "nectere-exec", "nectere-compute", "nectere-obligations", "nectere-voice",
)

_PRINT_LOCK = threading.Lock()


def pinned_manifests():
    for entry in json.loads(Path("extensions.lock.json").read_bytes())["packages"]:
        path = Path("extensions/objects") / entry["manifest_sha256"]
        yield json.loads(path.read_bytes())


def verify_binary_path(binary_path, command, expected_settings):
    info = json.loads(subprocess.check_output(["go", "version", "-m", "-json", str(binary_path)]))
    settings = {setting["Key"]: setting.get("Value", "") for setting in info["Settings"]}
    if command == "dag-runner":
        deps = {dep["Path"]: dep for dep in info["Deps"]}
        for name, version in (
            ("comlink", "v1.6.0"),
            ("eventum", "v0.1.1"),
            ("fari/wire", "v0.0.0-20261223010157-3c7ceace12a8"),
            ("nexum/v3", "v3.8.0"),
        ):
            dep = deps.get(f"github.com/WillBeebe/{name}", {})
            if dep.get("Version") != version or dep.get("Replace"):
                raise ValueError(f"{command} must link the reviewed {name} {version}")
    external = command in {"nectere-pacer", "nectere-gate-witness"}
    module = "nectere-extensions" if external else "nectere/v2"
    if command == "nectere-tui":
        module = "nectere/claude/tui"
    if info["Path"] != f"github.com/WillBeebe/{module}/cmd/" + command:
        raise ValueError(f"{command} contains the wrong command: {info['Path']}")
    if external:
        revisions = [m["revision"] for m in pinned_manifests()
                     if any(f["path"] == f"bin/{command}" for f in m["files"])]
        if len(revisions) != 1:
            raise ValueError(f"missing or ambiguous revision for {command}")
        expected_settings = {**expected_settings, "vcs.revision": revisions[0], "vcs.modified": "false"}
    for key, value in expected_settings.items():
        if settings.get(key) != value:
            raise ValueError(f"{command} has {key}={settings.get(key)!r}, expected {value!r}")


def verify_binary(reader, command, expected_settings):
    with tempfile.NamedTemporaryFile() as binary:
        shutil.copyfileobj(reader, binary)
        binary.flush()
        verify_binary_path(binary.name, command, expected_settings)


def selected(member):
    return (member in {"bin/nectere-pacer", "bin/nectere-gate-witness",
                       "extensions.lock.json", "extensions/index.json"}
            or member.startswith(("extensions/objects/", "agents/",
                                  "sidecars/dag_runner/executable-agents/")))


def save_selected(root, member, reader, mode, seen):
    parts = member.split("/")
    if any(part in ("", ".", "..") for part in parts) or "\\" in member or member in seen:
        raise ValueError(f"unsafe or duplicate member: {member}")
    seen.add(member)
    target = root.joinpath(*parts)
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("xb") as output:
        shutil.copyfileobj(reader, output)
    target.chmod(mode & 0o777)


def _host_go_env():
    return {key: value for key, value in os.environ.items() if key not in {"GOOS", "GOARCH"}}


def build_nectere_ext(temp_dir):
    exe_name = "nectere-ext.exe" if os.name == "nt" else "nectere-ext"
    out_path = Path(temp_dir) / exe_name
    subprocess.run(
        ["go", "build", "-o", str(out_path), "./cmd/nectere-ext"],
        check=True,
        env=_host_go_env(),
    )
    return out_path


def verify_extensions(root, target_os, arch, host, ext_bin=None):
    if (root / "extensions.lock.json").read_bytes() != Path("extensions.lock.json").read_bytes():
        raise ValueError("bundled extensions.lock.json differs from checkout")
    # Flat host renditions are generated by the core build from the signed input.
    if host not in {"nectere", "agent-plugins-nectere"}:
        generator = host.removesuffix("-nectere")
        suffix = ".toml" if generator == "codex" else ".md"
        for manifest in pinned_manifests():
            if "agent" in manifest["capabilities"]:
                profile = Path("agents") / (manifest["name"] + suffix)
                if (root / profile).read_bytes() != (generator / profile).read_bytes():
                    raise ValueError(f"bundled {profile} differs from {generator} generator output")
    # The verifier runs on the host even when the archive is cross-built.
    cmd = (
        [str(ext_bin), "verify", "--plugin", str(root), "--target", f"{target_os}/{arch}"]
        if ext_bin is not None
        else ["go", "run", "./cmd/nectere-ext", "verify", "--plugin", str(root),
              "--target", f"{target_os}/{arch}"]
    )
    subprocess.run(cmd, check=True, env=_host_go_env())


def verify_portable_config(configs):
    base = "https://agent-plugins.org/schemas/1.1.0/"
    for filename, schema in (("plugin.json", "plugin"), ("mcp.json", "mcp"), ("hooks.json", "hooks")):
        if configs[filename].get("$schema") != base + schema + ".schema.json":
            raise ValueError(f"incorrect portable schema in {filename}")
    if configs["plugin.json"].get("name") != "nectere":
        raise ValueError("incorrect portable plugin name")
    server = configs["mcp.json"].get("mcpServers", {}).get("nectere", {})
    if server.get("type") != "stdio" or server.get("command") != "./bin/nectere-mcp":
        raise ValueError("incorrect portable MCP configuration")
    hooks = configs["hooks.json"].get("hooks", {})
    if set(hooks) != {"SessionStart", "UserPromptSubmit", "PreToolUse", "PostToolUse", "Stop"}:
        raise ValueError("incorrect portable hook events")
    for handlers in hooks.values():
        if not handlers or any(h.get("command") != "./bin/nectere-hook" for h in handlers):
            raise ValueError("incorrect portable hook handler")


def _submit_binary_check(binary_executor, futures, binary_path, command, settings):
    if binary_executor is None:
        verify_binary_path(binary_path, command, settings)
    else:
        futures.append(binary_executor.submit(verify_binary_path, binary_path, command, settings))


def verify_archive(dist_dir, host, target_os, arch, revision, *, binary_executor=None, ext_bin=None):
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
        binaries["bin/nectere-tui"] = "nectere-tui"
        binaries["bin/dag-runner"] = "dag-runner"
        required.update({".claude-plugin/plugin.json", ".mcp.json", "claude_desktop_config.example.json", "hooks/hooks.json", "docs/CLAUDE_DRIVER.md"})
    elif host == "agent-plugins-nectere":
        binaries["bin/dag-runner"] = "dag-runner"
        required.update({"plugin.json", "mcp.json", "hooks.json",
                         "skills/nectere/SKILL.md", "docs/AGENT_PLUGINS.md"})
    elif host == "opencode-nectere":
        binaries["bin/dag-runner"] = "dag-runner"
        required.update({"opencode.json", "AGENTS.md", "plugins/nectere.ts", "commands/nectere.md", "docs/OPENCODE_DRIVER.md"})
    else:
        binaries["bin/dag-runner"] = "dag-runner"
        required.update({"plugin.json", ".codex-plugin/plugin.json", "hooks.json", ".mcp.json", "AGENTS.md", "docs/CODEX_DRIVER.md"})

    required.update(binaries)
    seen = set()
    selected_seen = set()
    portable_configs = {}
    with tempfile.TemporaryDirectory() as temp:
        root_dir = Path(temp) / "root"
        root_dir.mkdir()
        bin_dir = Path(temp) / "bins"
        bin_dir.mkdir()
        binary_futures = []
        bin_index = 0
        try:
            with gzip.open(archive, "rb") as stream, tarfile.open(fileobj=stream, mode="r|") as bundle:
                for entry in bundle:
                    root, _, member = entry.name.partition("/")
                    if root != host:
                        continue
                    if selected(member):
                        if entry.isdir():
                            continue
                        if not entry.isfile():
                            raise ValueError(f"invalid selected archive member: {entry.name}")
                        with bundle.extractfile(entry) as reader:
                            save_selected(root_dir, member, reader, entry.mode, selected_seen)
                    if member not in required:
                        continue
                    if member in seen or not entry.isfile() or entry.size == 0:
                        raise ValueError(f"invalid or duplicate archive member: {entry.name}")
                    seen.add(member)
                    if host == "agent-plugins-nectere" and member in {"plugin.json", "mcp.json", "hooks.json"}:
                        with bundle.extractfile(entry) as reader:
                            portable_configs[member] = json.load(reader)
                    if member == ".codex-plugin/plugin.json":
                        with bundle.extractfile(entry) as reader:
                            if json.load(reader).get("hooks") != "./hooks.json":
                                raise ValueError(f"{entry.name} must declare ./hooks.json")
                    if member in binaries:
                        if not entry.mode & 0o100:
                            raise ValueError(f"{entry.name} lacks execute permission")
                        if selected(member):
                            _submit_binary_check(
                                binary_executor, binary_futures,
                                root_dir / member, binaries[member], settings,
                            )
                        else:
                            bin_index += 1
                            bin_path = bin_dir / f"{bin_index:03d}-{binaries[member]}"
                            with bundle.extractfile(entry) as reader, bin_path.open("wb") as out:
                                shutil.copyfileobj(reader, out)
                            _submit_binary_check(
                                binary_executor, binary_futures,
                                bin_path, binaries[member], settings,
                            )
                # Tar ends before the gzip trailer. Read through it to validate the CRC.
                while stream.read(1024 * 1024):
                    pass
            if missing := required - seen:
                raise ValueError("missing archive members: " + ", ".join(sorted(missing)))
            if host == "agent-plugins-nectere":
                verify_portable_config(portable_configs)
            verify_extensions(root_dir, target_os, arch, host, ext_bin=ext_bin)
            for fut in binary_futures:
                fut.result()
        finally:
            if binary_futures:
                concurrent.futures.wait(binary_futures)
    with _PRINT_LOCK:
        print(f"Verified {archive.name} ({len(binaries)} executables)", flush=True)


def verify_mcpb(dist_dir, target_os, arch, revision, *, binary_executor=None, ext_bin=None):
    archive = dist_dir / f"claude-nectere-{target_os}-{arch}.mcpb"
    settings = {"GOOS": target_os, "GOARCH": arch, "CGO_ENABLED": "0"}
    if revision:
        settings.update({"vcs.revision": revision, "vcs.modified": "false"})
    binaries = {"bin/dag-runner": "dag-runner"}
    binaries.update({f"bin/{command}": command for command in COMMANDS})
    required = {"manifest.json", ".runtime_version", *BUNDLE_DOCS}
    required.update(binaries)
    seen = set()
    selected_seen = set()
    with tempfile.TemporaryDirectory() as temp:
        root_dir = Path(temp) / "root"
        root_dir.mkdir()
        bin_dir = Path(temp) / "bins"
        bin_dir.mkdir()
        binary_futures = []
        bin_index = 0
        try:
            with zipfile.ZipFile(archive, "r") as bundle:
                for info in bundle.infolist():
                    member = info.filename
                    if selected(member):
                        if info.is_dir():
                            continue
                        mode = info.external_attr >> 16
                        if not stat.S_ISREG(mode):
                            raise ValueError(f"invalid selected archive member: {member}")
                        with bundle.open(info) as reader:
                            save_selected(root_dir, member, reader, mode, selected_seen)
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
                        if selected(member):
                            _submit_binary_check(
                                binary_executor, binary_futures,
                                root_dir / member, binaries[member], settings,
                            )
                        else:
                            bin_index += 1
                            bin_path = bin_dir / f"{bin_index:03d}-{binaries[member]}"
                            with bundle.open(info, "r") as reader, bin_path.open("wb") as out:
                                shutil.copyfileobj(reader, out)
                            _submit_binary_check(
                                binary_executor, binary_futures,
                                bin_path, binaries[member], settings,
                            )
            if missing := required - seen:
                raise ValueError("missing archive members: " + ", ".join(sorted(missing)))
            verify_extensions(root_dir, target_os, arch, "claude-nectere", ext_bin=ext_bin)
            for fut in binary_futures:
                fut.result()
        finally:
            if binary_futures:
                concurrent.futures.wait(binary_futures)
    with _PRINT_LOCK:
        print(f"Verified {archive.name} ({len(binaries)} executables)", flush=True)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description="Verify packaged Nectere release bundles without executing cross-built binaries."
    )
    parser.add_argument("dist", help="Directory containing built release archives")
    parser.add_argument("target_os", help="Target GOOS (e.g. linux, darwin)")
    parser.add_argument("target_arch", help="Target GOARCH (e.g. amd64, arm64)")
    parser.add_argument(
        "--only",
        choices=("core", "hosts", "all"),
        default="all",
        help="Subset of bundles to verify (default: all)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=0,
        help="Max concurrent verification worker threads (0 = auto)",
    )
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    dist_dir = Path(args.dist)
    target_os = args.target_os
    arch = args.target_arch

    revision = os.environ.get("GITHUB_SHA")
    if revision:
        try:
            revision = subprocess.check_output(
                ["git", "rev-parse", "--verify", "--end-of-options", revision + "^{commit}"],
                text=True,
            ).strip()
        except subprocess.CalledProcessError:
            sys.exit(f"could not resolve GITHUB_SHA {revision} to a commit in this checkout")

    tasks = []
    if args.only in ("core", "all"):
        for host in CORE_HOSTS:
            tasks.append(("tar", host, f"{host}-{target_os}-{arch}.tar.gz"))
    if args.only in ("hosts", "all"):
        for host in HOST_TAR_BUNDLES:
            tasks.append(("tar", host, f"{host}-{target_os}-{arch}.tar.gz"))
        tasks.append(("mcpb", "claude-nectere", f"claude-nectere-{target_os}-{arch}.mcpb"))

    cpus = os.cpu_count() or 4
    bin_workers = args.workers if args.workers > 0 else min(16, max(4, cpus * 2))
    archive_workers = min(len(tasks), args.workers if args.workers > 0 else max(2, cpus))

    errors = []
    with tempfile.TemporaryDirectory() as tool_tmp:
        try:
            ext_bin = build_nectere_ext(tool_tmp)
        except (OSError, subprocess.CalledProcessError) as error:
            sys.exit(f"build nectere-ext verifier: {error}")

        with (
            concurrent.futures.ThreadPoolExecutor(max_workers=bin_workers) as binary_executor,
            concurrent.futures.ThreadPoolExecutor(max_workers=archive_workers) as archive_executor,
        ):
            future_map = {}
            for kind, host, label in tasks:
                if kind == "tar":
                    fut = archive_executor.submit(
                        verify_archive, dist_dir, host, target_os, arch, revision,
                        binary_executor=binary_executor, ext_bin=ext_bin,
                    )
                else:
                    fut = archive_executor.submit(
                        verify_mcpb, dist_dir, target_os, arch, revision,
                        binary_executor=binary_executor, ext_bin=ext_bin,
                    )
                future_map[fut] = label

            for fut in concurrent.futures.as_completed(future_map):
                label = future_map[fut]
                try:
                    fut.result()
                except (
                    OSError, EOFError, ValueError,
                    tarfile.TarError, zipfile.BadZipFile,
                    subprocess.CalledProcessError,
                ) as error:
                    errors.append(f"{label}: {error}")

    if errors:
        sys.exit("\n".join(sorted(errors)))


if __name__ == "__main__":
    main()
