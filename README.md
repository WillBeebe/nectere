<p align="center">
  <img src="assets/logo.svg" width="72" height="72" alt="Nectere" />
</p>

<h1 align="center">Nectere</h1>

<p align="center">
  <strong>Coordinate dozens of AI agents in one shared codebase.</strong><br />
  Dynamic graphs · Shared working tree · Cross-family review · Multi-machine mesh
</p>

<p align="center">
  <a href="https://nectere.fyi">Website</a> ·
  <a href="https://github.com/WillBeebe/nectere/releases">Releases</a> ·
  <a href="docs/first-swarm.md">First Swarm Walkthrough</a> ·
  <a href="docs/EXTENSIONS.md">Signed Extensions</a> ·
  <a href="https://github.com/WillBeebe/nexum/blob/main/docs/ECOSYSTEM_ROADMAP.md">Ecosystem Roadmap</a>
</p>

<p align="center">
  Works natively in <strong>Antigravity</strong>, <strong>Claude Code / Desktop</strong>, <strong>Cursor</strong>, <strong>OpenAI Codex</strong>, and <strong>OpenCode</strong>.
</p>

---

Type `/nectere` in chat with a real engineering task:

```text
/nectere Refactor the auth middleware, add rate-limit tests, and run a security review across the API.
```

Nectere plans the graph, fans out parallel workers **inside your live working tree**, shares one compiled build and test pass across agents, adapts the graph mid-flight when scope changes, and requires an **independent second model family** to sign off before work settles—streaming everything inside an inline chat card, side-pane graph inspector, or interactive TUI.

## Why Nectere

- **One shared codebase, not a dozen stale worktrees.** Parallel swarms and solo sessions collaborate directly in the same checkout using exclusive file-path locks (`owned_paths`) and a single-flight Build & Test Broker (`nex_verify_run`). Scoped `git worktree`s (or instant Linux `fuse-overlayfs` overlays) spin up automatically only when two writers genuinely collide on the same files.
- **Dynamic graphs that rewrite mid-flight.** Real engineering breaks upfront plans. Split overloaded tasks, rewire dependencies, hold or cancel branches, and race competing approaches in child swarms atomically without restarting the run.
- **Independent verification built in.** Workers never grade their own work. Every deliverable is content-addressed (SHA-256) and audited by an independent read-only witness from another model family before changes settle, with dissent-driven retries and optional sealed/threshold quorum votes (Accords).
- **Stretch across machines when you opt in.** Zero outbound network egress by default. Flip on **Mode A Mesh** over [Comlink](https://comlink.fyi) to offload heavy builds, race tests, and extra workers to your desktop, Linux build box, or paired local hosts (e.g., Codex ↔ Antigravity).
- **One engine across five coding harnesses.** Ships native plugins, hooks, subagent profiles, and inline MCP App cards for **Antigravity**, **Claude Code / Desktop / VS Code** (plus interactive `nectere-tui`), **Cursor**, **OpenAI Codex**, and **OpenCode**.

## Quick Start

### Install in Antigravity (Prebuilt Release — macOS / Linux)

Download `nectere-<os>-<arch>.tar.gz` and `SHA256SUMS` from [GitHub Releases](https://github.com/WillBeebe/nectere/releases), verify the checksum, and extract:

```bash
set -e -o pipefail
archive=nectere-darwin-arm64.tar.gz  # or nectere-linux-amd64.tar.gz
if command -v sha256sum >/dev/null; then
  verify=(sha256sum -c)
else
  verify=(shasum -a 256 -c)
fi
awk -v file="$archive" '$2 == file' SHA256SUMS | "${verify[@]}" -
mkdir -p ~/.gemini/config/plugins
tar -xzf "$archive" -C ~/.gemini/config/plugins
```

For a specific commit on `main` or a pull request, download `release-<os>-<arch>` and `release-checksums` from the same [Release & Test workflow run](https://github.com/WillBeebe/nectere/actions/workflows/release.yml) and unzip both into one directory.

Enable **Nectere** (`nectere`) in Antigravity under **Customizations → Installed → Plugins**, then type `/nectere` in chat or open **Nectere** in the Sidebar / AuxPane toolbar.

### Build & Install from Source (All 5 Harnesses)

```bash
git clone https://github.com/WillBeebe/nectere.git
cd nectere

# Antigravity (builds binaries & symlinks ~/.gemini/config/plugins/nectere)
make test-race
make install
make validate

# Claude Code / Desktop / VS Code (plus interactive TUI & .mcpb bundle)
make install-claude        # see docs/CLAUDE_DRIVER.md

# Cursor IDE / CLI
make install-cursor        # see docs/CURSOR_DRIVER.md

# OpenAI Codex CLI / Desktop
make install-codex         # see docs/CODEX_DRIVER.md

# OpenCode CLI / Desktop / Web
make install-opencode      # see docs/OPENCODE_DRIVER.md
```

Each install target builds zero-CGo Go binaries without clobbering existing host configuration. Verify any local daemon with `bin/dag-ctl daemon status --host <host> --json`, or package host-specific release archives with `make dist-cursor`, `make dist-claude`, `make dist-claude-mcpb`, `make dist-codex`, and `make dist-opencode`.

## Try Your First Swarm

Walk through a live worker report, executable SHA-256 witness review, bad-artifact refusal, pending review, and sidecar restart recovery in [docs/first-swarm.md](docs/first-swarm.md)—or run the packaged end-to-end check from a native source checkout:

```bash
make smoke-package TARGET_OS="$(go env GOOS)" TARGET_ARCH="$(go env GOARCH)"
```

## What's Included

| Surface | What it gives you |
| :--- | :--- |
| **Live UI & Inline Cards** | Interactive SEP-1865 inline chat cards (`swarm-card`, `mesh-card`, `proof-card`), Antigravity AuxPane Graph Inspector (TD/LR, Living ASCII plasma grid, Elemental badges), Claude interactive TUI (`nectere-tui`), and standalone browser dashboard. |
| **42 Shipped Agents (`agents/`)** | 6 core agents (`nexum-worker`, `nexum-verifier`, `dag-coordinator`, `swarm-researcher`, `red-team-auditor`, `synthesizer`), 26 specialist subagents, and 10 zero-token executable helpers. |
| **Live-Catalog Model Routing** | Queries your host's live model catalog at runtime, auto-tiers by task width, routes around expiring quota windows, tapers multi-host starts, and pairs cross-family verifiers by default. |
| **31 MCP Tools & Zero-CGo Binaries** | Local-first self-managed daemon (`dag-runner`), Streamable HTTP `/mcp` + stdio MCP server, HMAC-authenticated hooks (`<5ms` non-swarm fast path), multicall `nectere-exec`, and OAuth relay (`nectere-relay`, [docs/RELAY.md](docs/RELAY.md)). |
| **Starter Workflows (`pipelines/`)** | Ready-to-run YAML templates for sealed-accord swarms, specialist waves, research-audit-synthesize, and fork-and-vote flows. |

## Security & Network Boundary

- **Zero outbound egress by default:** Default `sidecars/dag_runner/sidecar.json` ships with `"sandbox": {}`. Multi-machine [Comlink](https://comlink.fyi) mesh routing, terminal notifications (`notify.comlink_contact` / `NECTERE_COMLINK_*`), and OAuth relay features are dormant unless explicitly configured.
- **No spoofed roles:** `bin/nectere-hook` (`--format=auto|antigravity|codex|cursor|claude|opencode`) stamps HMAC-SHA256 caller identities on `PreToolUse` (plus single-use `args_sha256` tickets on Cursor, Claude, and OpenCode) so workers cannot forge coordinator or witness actions.
- **Offline verifiable proofs:** Export and verify swarm receipts with `dag-ctl swarm verify --pretty` or zero-token `bin/nectere-proof-verifier`—no private keys or live server required.

<details>
<summary><strong>Under the hood: Two-Plane Board, embedded Nexum &amp; multi-host drivers</strong></summary>

- **Commitment Plane (Embedded [Nexum](https://github.com/WillBeebe/nexum)):** Per-member Ed25519 keys inside an AES-256-GCM encrypted vault (`vault.enc`); dynamic `GoalPlan` + optional `ShardedGoalStore` (SQLite WAL / PostgreSQL); generation-fenced `ProtocolV2` / `ProtocolSpecV3` `TaskLease` claims; SHA-256 content-addressed `ArtifactStore` & hash-chained `StreamingWorkReport` checkpoints; `CausalSoDGraph` witness separation (`workers ∩ (reviewers ∪ deciders) = ∅`) with graded `WitnessReview` severity; Public, 3072-bit Paillier Sealed, Two-Phase Sealed, and `(t,n)`-Threshold Paillier Accords; and Raft / HotStuff BFT `EpochCommit` anchoring.
- **Discussion Plane (`board.jsonl`):** Append-only `@mention` feed with scoped channels, `thread_id`/`ttl_hops`, typed blackboard (`nex_blackboard_put`/`query`), and zero-token idle parking (`nex_wait`) with 200ms burst-coalesced wakeups.
- **Multi-Host Driver Architecture (`internal/harness/`):** Unified driver interface across Antigravity (`HostAntigravity`), Cursor CLI / ACP (`HostCursor`, [docs/CURSOR_DRIVER.md](docs/CURSOR_DRIVER.md)), OpenAI Codex `app-server` (`HostCodex`, [docs/CODEX_DRIVER.md](docs/CODEX_DRIVER.md)), Claude Code / Desktop `.mcpb` / VS Code (`HostClaude`, [docs/CLAUDE_DRIVER.md](docs/CLAUDE_DRIVER.md)), and OpenCode V2 TypeScript plugin / ACP (`HostOpenCode`, [docs/OPENCODE_DRIVER.md](docs/OPENCODE_DRIVER.md)), with member-scoped `execauth` bearer auth over Streamable HTTP `/mcp`.
- **Zero-Token Style #3 Helpers:** `nectere-gate-witness`, `nectere-proof-verifier`, `nectere-pacer`, `nectere-budget-treasurer`, `nectere-liveness-detector`, `nectere-actuator`, `nectere-mesh-broker`, `nectere-event-sentinel`, plus multicall `nectere-exec` (`verify-worker`, `threshold-custodian`, `bft-authority`).

</details>

<details>
<summary><strong>Linux lease-backed sandboxed workers (operator setup)</strong></summary>

A DAG node can run a local executable under a Nexum task lease. The operator chooses the command and permissions in a JSON profile. Anyone authorized to submit DAGs to that runner can invoke a configured profile. Worker-only pipelines run without an Antigravity language server.

On the Linux host, set `NECTERE_WORKER_PROFILES` in the **dag-runner** environment to the absolute path of a trusted JSON file. Keep that file, the runner installation, and Nectere's data directories outside the workspace. For example, this profile grants ten minutes, one CPU's worth of time, and 2 GiB of RAM to the command and all its children together.

```json
{
  "parser": {
    "workspace": "/srv/parser-project",
    "command": ["/bin/sh", "-ec", "echo ready > src/parser/status.txt && cat src/parser/status.txt"],
    "write_dirs": ["src/parser"],
    "memory_bytes": 2147483648,
    "cpu_percent": 100,
    "timeout_seconds": 600
  }
}
```

Create `/srv/parser-project/src/parser` in the operator-provisioned workspace. Use its canonical absolute path in the profile. Save this pipeline as `parser.yaml` and submit it to the running sidecar with `dag-ctl run ./parser.yaml --workspace /srv/parser-project --wait --json`.

```yaml
version: 1
name: parser-check
nodes:
  - id: parser
    lease_worker: parser
```

The command starts in `/workspace`, where it can read the workspace and write inside the listed subdirectories. An empty `write_dirs` list gives read-only workspace access. The sandbox supplies system binaries and libraries, a private `/tmp`, and isolated process and network namespaces. It blocks socket creation. Command arguments are literal, and a DAG may shorten the profile timeout. Provision each workspace as a dedicated working tree with trusted contents and no concurrent host writers. The launcher locks overlapping worker roots, rejects nested mounts and special files, and rejects multiply linked files in writable directories.

The signed claim binds the grant to a worker, generation, and deadline. Cancellation, lease loss, or expiry stops the process tree. The service monitors the coordinator through a Linux process handle so a sidecar crash also stops the worker. Successful exit cleans up background children. The worker publishes UTF-8 stdout under its current lease, retaining up to 64 KiB plus a truncation marker. Write binary artifacts to a granted directory. Workspace changes remain on disk after failure or cancellation, so commands that enable retries should tolerate partial previous writes.

Run the sidecar as a non-root Linux amd64 or arm64 user with a running systemd user manager and session bus, delegated cgroup v2 CPU, memory and PID controllers, and working unprivileged user namespaces. The launcher uses `/usr/bin/systemd-run` and a seccomp-enabled `/usr/bin/bwrap` with `--bind-fd`, `--ro-bind-fd`, and `--disable-userns`. It verifies the installed cgroup limits before running the command. To exercise the actual Linux isolation, lifecycle, and offline sidecar checks on a provisioned host, run `NECTERE_TEST_LEASE_WORKER=1 go test -count=1 ./internal/leaseworker ./cmd/dag-runner`.

</details>

## Part of the ContainerLabs Agent Stack

- **[Nectere](https://nectere.fyi)** — Multi-agent swarm orchestration & dynamic DAGs
- **[Nexum](https://nexum.fyi)** ([repo](https://github.com/WillBeebe/nexum)) — Cryptographic agreement, verification & custody kernel
- **[Comlink](https://comlink.fyi)** ([client](https://github.com/WillBeebe/comlink-client)) — Encrypted agent-to-agent calls & multi-machine mesh
- **[Verified swarm tasks](docs/COOPERATION_CLI.md)** — Pin a Testis reproduction or a Concordia study in a task, filter live peers with Forum, and inspect Legatus reports and Vestigium claims.
- **[Fides portable standing](docs/FIDES.md)** — Use `dag-ctl standing` to verify handoffs, dissent and appeals offline across swarms. Workers can link goal-specific keys and an independent observer can attest to a defined set of outcomes.
- **[Infrastructure for cooperation](https://github.com/WillBeebe/nexum/blob/main/docs/ECOSYSTEM_ROADMAP.md)** — The ecosystem roadmap covers three Tier 0 projects, six established Tier 1 tools and seven standalone experiments. [Run the cooperation drill](https://github.com/WillBeebe/casus#run-the-five-project-exercise) to check a build with Testis and resume delivery with Portus.

## License

Apache License 2.0 — see [LICENSE](LICENSE).
