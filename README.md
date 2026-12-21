<p align="center">
  <img src="assets/logo.svg" width="72" height="72" alt="Nectere" />
</p>

<h1 align="center">Nectere</h1>

<p align="center">
  <em>nec·te·re — to weave · The live loom</em>
</p>

<p align="center">
  <strong>Here's what happens between two model calls.</strong><br />
  Multi-host swarms, independent witnesses, and 16 in-process neural models in 361 KB.
</p>

<p align="center">
  <a href="https://nectere.fyi">Website</a> ·
  <a href="https://nectere.fyi/engineering.html">Engineering &amp; Blueprints</a> ·
  <a href="https://github.com/WillBeebe/nectere/releases">Releases</a> ·
  <a href="docs/first-swarm.md">First Swarm Walkthrough</a> ·
  <a href="docs/agent-catalog.md">43 Agents</a> ·
  <a href="docs/EXTENSIONS.md">Signed Extensions</a> ·
  <a href="docs/ecosystem.md">Optional Ecosystem Tools</a> ·
  <a href="https://catena.fyi">Catena</a> ·
  <a href="https://github.com/WillBeebe/catena/blob/main/ROADMAP.md">Roadmap</a>
</p>

<p align="center">
  Works natively in <strong>Antigravity</strong>, <strong>Claude Code / Desktop</strong>, <strong>Cursor</strong>, <strong>OpenAI Codex</strong>, and <strong>OpenCode</strong>.
</p>

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/stack-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset="assets/stack-light.svg" />
    <img src="assets/stack-light.svg" width="840" alt="Nectere light header plate: The live loom — emerald and cobalt woven routing threads on archival mint ground" />
  </picture>
</p>

> **The live loom.** The patch is ready. A reviewer needs the original request back in context. The next task could run on a smaller model, but switching now would throw away a warm cache. Is there enough work left to earn that cost back?
>
> Inside Nectere, **16 neural models fit in 361 KB** (`361,358 B`). They help plan the work, route it, and decide what each agent needs in front of it. Those decisions take zero LLM calls on the hot path—leaving transcripts intact while cross-family witnesses verify every handoff over embedded Nexum, Fari, and Comlink.

![Example plan with two parallel steps, model icons, review status and coordinator chat](docs/graph-preview.png)

> [!NOTE]
> **Layer 04 · Tier 0 · `16` Embedded `.f32` Models (`361 KB`) · `43` Shipped Agents · `35` `nex_*` MCP Tools** · **[Apache-2.0](LICENSE)** · Zero-CGo Go `1.26+` binaries + `modernc.org/sqlite`. Default scale ceilings: `MaxConcurrentActive = 2048` (`4096` hard tree cap), `MaxBatchSpawnMembers = 2048`. Local swarms run egress-free by default (`"sandbox": {}`). Cryptography has not received an independent third-party audit.

---

**Upgrading from 1.x?** Read the [Nectere 2 migration guide](docs/nectere-2.md) for Go imports, voice continuations and signed helper compatibility.

## Run Your First Local Task

After [installing Nectere](#quick-start), open a project in your coding host. Explore the example graph by selecting a step. Describe your goal, review the request and start the plan. You can also start in chat.

```text
/nectere Find a repeated date formatter, consolidate it and add tests for the current output.
```

1. The coordinator assigns the task and reserves the files the worker expects to edit. These reservations help agents coordinate in a shared checkout.
2. The worker makes the change, runs the relevant tests and submits a report with evidence.
3. An independent verifier checks the result. A blocking objection can send the task back for another attempt.

The live graph shows each step, its dependencies, status and assigned model. Select a step for details. Chat with the coordinator alongside the graph. Open **Progress** or **Result** to see what was verified. [Why this team?](docs/outcomes-and-specialists.md) explains specialist suggestions and the evidence behind each result. The [first swarm walkthrough](docs/first-swarm.md) shows how to inspect a signed handoff, retry a failed check and recover after a restart.

## When to use more than one worker

Use parallel workers when changes can proceed independently, such as updating a parser and writing integration fixtures. Set dependencies when one worker needs another’s result. You can split a task or change its dependencies while the run is in progress.

Start with the standard worker and verifier. The [agent catalog](docs/agent-catalog.md) explains when a specialist or executable helper is useful. [Companion tools](docs/ecosystem.md) cover optional tasks such as sharing builds with another machine.

[Durable obligations](docs/obligations.md) let a swarm enforce a signed priority, reserve a repair for its performer and keep a capacity charge across worker restarts.

### Brainstorm Swarm

**Brainstorm Swarm** is Nectere’s deep research workflow. Low-cost models gather evidence in parallel across several questions. Larger models dig into missing evidence and conflicting claims that could change the answer. Independent verifiers check the findings, and you get a brief with citations and open questions.

```text
/nectere Run a Brainstorm Swarm on what slows down our CI builds and which fix would save the most time.
```

## Engineering & Blueprints

Inspect schematic cutaways for the Cogitamus Fari v1 model boundary, `nex_workspace` trie locking, the five-plane Comlink bridge, and multipath scheduling on [nectere.fyi/engineering.html](https://nectere.fyi/engineering.html):

| Subsystem | Verified Facts & Bounds | Reference |
| :--- | :--- | :--- |
| **In-Process Fari / Cogitamus** | `16` committed `.f32` models in `361 KB` (`361,358 B`: `plan.f32`, `graph.f32`, `listener.f32`, `explorers.f32`, `start.f32`, `start_v2.f32`, `cost_v2.f32`, `taper_v2.f32`, `arbiter.f32`, `6` `context_*.f32` elasticity models, and `cogitamus/meaning/intent.f32`) behind Ed25519 Fari v1 frames (`0.70 µs` `StartInference`, `40.57 ms` p50 `GoalToReady` in ecosystem verification). | [`internal/cogitamus/peer.go`](internal/cogitamus/peer.go) |
| **Scale, Concurrency & Scriptum** | `MaxConcurrentActive = 2048` (`4096` hard cap), `MaxBatchSpawnMembers = 2048`; `nex_workspace` (`9` actions incl. `expand_lease`) with leaf-locked `PathIndex`; `Scriptum` 1,000-agent ring (`20` processes, `190` calls in `2.34 s`); `BuildBroker`, `ShardedGoalStore`. | [`internal/swarm/model/types.go`](internal/swarm/model/types.go) · [`internal/swarm/workspace/paths.go`](internal/swarm/workspace/paths.go) |
| **Five-Plane Comlink Bridge** | Negotiated bridge (not all traffic is Fari): Plane 1 signed Fari v1 grammar (`coordination.Encode` `1.35×–2.03×` raw encode, `1.19×` 8-op `SayFrame` batch); Plane 2 raw JSON telemetry; Plane 3 `CLKD\x02` bulk xfer (`DualLane` `BindBulkCall`); Plane 4 `fari/stream/v1` (`7.25×` symbolic tokens vs prose); Plane 5 ActionCards. | [`internal/comlinkbridge/fari_wire.go`](internal/comlinkbridge/fari_wire.go) · [`internal/comlinkbridge/federation_facade.go`](internal/comlinkbridge/federation_facade.go) |
| **Multipath Mesh & Annealing** | `PacketRouter` + `MultipathPacketScheduler` (opt-in congestion scheduling & hedging above Comlink); Mode A mesh, Reversible Annealing *(independent verifiers never anneal cross-family)*, and mid-task tapering (`comlink/mid-task-taper-v1`). | [`internal/comlinkbridge/packet_router.go`](internal/comlinkbridge/packet_router.go) · [`internal/comlinkbridge/packet_scheduler_dispatch.go`](internal/comlinkbridge/packet_scheduler_dispatch.go) · [`internal/comlinkbridge/federation.go`](internal/comlinkbridge/federation.go) |
| **43 Agents, `35` Tools & Rollups** | `43` shipped agents (`6` core, `16` specialist, `11` experimental, `10` executable; `5` signed extensions), `35` `nex_*` MCP tools, embedded Fides, and `ChildSwarmProofRollup` pinned by SHA-256 digest into embedded Nexum manifests. | [`internal/swarm/agent_inventory.json`](internal/swarm/agent_inventory.json) |

> [!CAUTION]
> **Precision Notes:**
> - **Compression boundaries:** Gorilla XOR `.ftm`/`FGI1` timeline compression lives exclusively in **[Fari](https://github.com/WillBeebe/fari)**, not Nectere (whereas hierarchical `ChildSwarmProofRollup` proofs are assembled in Nectere).
> - **Comlink framing:** Nectere routes bulk transfers, ActionCards, and raw telemetry over dedicated planes alongside signed Fari v1 coordination—Comlink does not claim blanket compression on arbitrary JSON-RPC frames.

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

Enable **Nectere** (`nectere`) in your host's installed plugins settings, then type `/nectere` in chat or open **Nectere** in the Sidebar / AuxPane toolbar.

### Build & Install from Source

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

# Portable Agent Plugins 1.1 bundle
make dist-agent-plugins    # see docs/AGENT_PLUGINS.md
```

Each install target builds zero-CGo Go binaries without clobbering existing host configuration. Verify any local daemon with `bin/dag-ctl daemon status --host <host> --json`, or package host-specific release archives with `make dist-cursor`, `make dist-claude`, `make dist-claude-mcpb`, `make dist-codex`, and `make dist-opencode`.

The [portable plugin](docs/AGENT_PLUGINS.md) is distributed as a separate archive from this repository.

For a quick check while editing swarm policy, run `make test-swarm-fast`. It exercises eight packages without starting a swarm. Use `go test -short -count=1 ./internal/swarm` for the manager and integration tests. The [consolidation plan](docs/plans/nectere-consolidation.md) explains the full cryptography, race and scale checks.

## What's Included

| Surface | What it gives you |
| :--- | :--- |
| **Live UI & Inline Cards** | Interactive SEP-1865 inline chat cards (`swarm-card`, `mesh-card`, `proof-card`), Antigravity AuxPane Graph Inspector (TD/LR, Living ASCII plasma grid, Elemental badges), Claude interactive TUI (`nectere-tui`), and standalone browser dashboard with [live Fari audio and animated run replay](docs/fari.md#listen-to-a-swarm-and-replay-a-run), a [local flight recorder](docs/fari.md#flight-recorder) and [shared history controls](docs/shared-history.md). |
| **6 Core Profiles + Optional Catalog (`agents/`)** | Start with **Worker** (`nexum-worker`) and **Verifier** (`nexum-verifier`). The other core profiles cover pipeline supervision, research, adversarial review and synthesis. Add from **27 optional specialists/experimental subagents** (`16` specialists + `11` experimental) and **10 zero-token executable helpers** (including 5 [signed extensions](docs/EXTENSIONS.md)) for **43 shipped agents** total when a task calls for them — see [docs/agent-catalog.md](docs/agent-catalog.md) for plain-language labels, roles, limits, and fallbacks. |
| [**Fari gateway over Comlink**](docs/fari-gateway.md) | Stream external model output as signed Fari messages to a designated member and return a verified reply. |
| [**Fari model guides**](docs/model-guides.md) | Match work to eligible models, tailor worker and reviewer briefs, and replay signed outcomes before changing a guide. |
| [**Fari model tapers**](docs/model-tapers.md) | Editable Fari 2 tapering profiles, KV-cache pair tables, signed codifiable events (`.fari` export and `fari/stream/v1` over Comlink), and an in-process policy optimizer with hash-chained rollback snapshots. |
| [**Live-Catalog Model Routing**](docs/token-efficiency.md) | Queries your host's live model catalog at runtime, auto-tiers by task width, routes around expiring quota windows, tapers multi-host starts, and pairs cross-family verifiers by default. |
| **35 MCP Tools & Zero-CGo Binaries** | Local-first self-managed daemon (`dag-runner`), Streamable HTTP `/mcp` + stdio MCP server (`35` `nex_*` MCP tools), HMAC-authenticated hooks with a local fast path for passive events, multicall `nectere-exec`, signed extension verifier (`nectere-ext`, [docs/EXTENSIONS.md](docs/EXTENSIONS.md)), and OAuth relay (`nectere-relay`, [docs/RELAY.md](docs/RELAY.md)). |
| **Starter Workflows (`pipelines/`)** | Ready-to-run YAML templates for sealed-accord swarms, specialist waves, [Brainstorm Swarm with an independent audit](pipelines/research_audit_synthesize.yaml), and fork-and-vote flows. |
| [**Fari dashboard**](docs/fari.md#render-task-progress-with-fari-4) | Five Fari 4 surfaces define task selection, filters and the progress style picker. Compile typed components and transitions to Go and browser plans with `make generate-fari-ui`. |
| [**Fari**](docs/fari.md) ([fari.fyi](https://fari.fyi)) | Nectere coordinates tasks over signed Fari streams on local and cross-machine Comlink calls. Agents can ask questions and verify replies with `nex_fari`. The [public Go package](fari/README.md) also connects to answered Comlink calls. |
| [**Memoria**](https://fari.fyi/memoria/) ([repo](https://github.com/WillBeebe/memoria)) | An optional Fari memory bank lets new agents forecast from versioned outcome counts. [Try the replay](https://fari.fyi/memoria/replay.html) or [coordinate readers and publishers](https://github.com/WillBeebe/memoria/blob/main/docs/usage.md). |
| [**Codex**](docs/codex.md) | Nectere’s in-memory ring database. Share signed records with `nex_codex` or use the [public Go package](codex/) to replicate across Comlink peers. |
| [**Scriptum**](docs/scriptum.md) | The edit protocol verifies signed changes and publishes one reviewed diff. Select `backend="codex"` for one simultaneous round or `replicated=true` for three workers editing over multiple rounds. |

### Keeping source files manageable

By default in every project, Nectere asks the editing agent to try **one cleanup pass** when a hand-written production source file grows to **1,500 lines or more**. The agent can remove duplication or extract a cohesive unit within its assignment, then run focused tests. If that would expand the task or risk behavior, the agent can move on. The hook never rewrites code or blocks completion.

The edit hook checks reported paths locally, including during solo work. It compares tracked files with local Git `HEAD` and skips unchanged or shrinking files. With no baseline, it prompts on the first observed edit at or above the limit. A reminder normally appears once per file per conversation and resets after an edit below the limit. Workspace warnings take priority. Workers also receive the rule at startup so they can apply it when a host omits edit events.

The check covers common source extensions and skips likely tests, generated files, dependencies, symlinks and files over 4 MiB. Multi-file edits check up to 20 paths on a best-effort basis. Set `NECTERE_FILE_LENGTH_ADVISORIES=0` in the host and daemon environments to disable the reminders and worker instruction.

### Cleaning up after agents

Nectere applies the same "leave no trace" pattern to the leftovers agents create on a host: the Go build cache, dead Go temp dirs in `/tmp`, and per-run scratch roots. Brokered runs (`nex_verify_run`) build with `-trimpath`, so worktrees share Go cache entries, and each run gets a private temp root under `/tmp/nx-<uid>/` that is removed however the run ends. Workers are asked at startup to remove what they created before they report.

`dag-ctl hygiene status|scan|reclaim|report|doctor` measures and reclaims these leftovers. Every rule ships in `shadow` mode, which only logs what it would remove; set `NECTERE_ADV_GOCACHE=auto` or `NECTERE_ADV_GOTMP=auto` once you have read `dag-ctl hygiene report`. See [docs/hygiene.md](docs/hygiene.md) for the modes, budgets and safety rules. Set `NECTERE_HYGIENE_ADVISORIES=0` to turn off the reminders.

## Security & Network Boundary

- **Zero outbound egress by default:** Default `sidecars/dag_runner/sidecar.json` ships with `"sandbox": {}`. Multi-machine [Comlink](https://comlink.fyi) mesh routing, terminal notifications (`notify.comlink_contact` / `NECTERE_COMLINK_*`), and OAuth relay features are dormant unless explicitly configured.
- **No spoofed roles:** `bin/nectere-hook` (`--format=auto|antigravity|codex|cursor|claude|opencode`) stamps HMAC-SHA256 caller identities on `PreToolUse` (plus single-use `args_sha256` tickets on Cursor, Claude, and OpenCode) so workers cannot forge coordinator or witness actions.
- **Offline verifiable proofs:** Export and verify swarm receipts with `dag-ctl swarm verify --pretty` or zero-token `bin/nectere-proof-verifier`—no private keys or live server required.

<details>
<summary><strong>Under the hood: Two-Plane Board, embedded Nexum &amp; multi-host drivers</strong></summary>

- **Commitment Plane (Embedded [Nexum](https://github.com/WillBeebe/nexum)):** Per-member Ed25519 keys inside an AES-256-GCM encrypted vault (`vault.enc`); dynamic `GoalPlan` + optional `ShardedGoalStore` (SQLite WAL / PostgreSQL); generation-fenced `ProtocolV2` / `ProtocolSpecV3` `TaskLease` claims; SHA-256 content-addressed `ArtifactStore` & hash-chained `StreamingWorkReport` checkpoints; `CausalSoDGraph` witness separation (`workers ∩ (reviewers ∪ deciders) = ∅`) with graded `WitnessReview` severity; Public, 3072-bit Paillier Sealed, Two-Phase Sealed, and `(t,n)`-Threshold Paillier Accords *(setup-time trusted-dealer keygen via `GenerateThresholdKey`, not interactive DKG)*; and Raft / HotStuff BFT `EpochCommit` anchoring.
- **Discussion Plane (`board.jsonl`):** Append-only `@mention` feed with scoped channels, `thread_id`/`ttl_hops`, typed blackboard (`nex_blackboard_put`/`query`), and zero-token idle parking (`nex_wait`) with 200ms burst-coalesced wakeups.
- **Multi-Host Driver Architecture (`internal/harness/`):** Unified driver interface across Antigravity (`HostAntigravity`), Cursor CLI / ACP (`HostCursor`, [docs/CURSOR_DRIVER.md](docs/CURSOR_DRIVER.md)), OpenAI Codex `app-server` (`HostCodex`, [docs/CODEX_DRIVER.md](docs/CODEX_DRIVER.md)), Claude Code / Desktop `.mcpb` / VS Code (`HostClaude`, [docs/CLAUDE_DRIVER.md](docs/CLAUDE_DRIVER.md)), and OpenCode V2 TypeScript plugin / ACP (`HostOpenCode`, [docs/OPENCODE_DRIVER.md](docs/OPENCODE_DRIVER.md)), with member-scoped `execauth` bearer auth over Streamable HTTP `/mcp`.
- **Zero-Token Style #3 Helpers:** `nectere-gate-witness`, `nectere-proof-verifier`, `nectere-pacer`, `nectere-budget-treasurer`, `nectere-liveness-detector`, `nectere-actuator`, `nectere-mesh-broker`, `nectere-event-sentinel`, plus multicall `nectere-exec` (`verify-worker`, `threshold-custodian`, `bft-authority`).

</details>

<details>
<summary><strong>Linux lease-backed sandboxed workers (operator setup)</strong></summary>

A DAG node can run a local executable under a Nexum task lease. See the [Conspectus experiment](docs/conspectus.md) to verify scoped file changes across worker attempts. For a restricted view, see [file, directory and repository grants](docs/worker-grants.md). The operator chooses the command and permissions in a JSON profile. Anyone authorized to submit DAGs to that runner can invoke a configured profile. Worker-only pipelines run without an Antigravity language server.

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

## The first task graph

On new local roots, `nex_swarm_init` turns the goal and constraints into a signed, read-only graph before returning. The resident Cogitamus model runs in process. Inspect the assignments and dependencies before enrolling workers. Use `"planner": "manual"` for your own task batch.

Cost-tier and taper decisions also use local Cogitamus/Fari by default. The coordinator can teach future drafts by repeating a verified read-only correction across different goals in one workspace. [Inspect the correction lab](experiments/latent-coordination/cogito/lessons/corrections/README.md) to see when this helps and where it misses.

Read the [planner guide](docs/cogitamus-planning.md) for routing controls and limits, or [compare local graphs with independent plans](experiments/latent-coordination/cogito/lessons/planquality/README.md). The [free-form transfer lab](experiments/latent-coordination/cogito/lessons/freeform/README.md) measures how well a separate experimental planner applies corrections to unfamiliar requests.

[Consilium](experiments/consilium/README.md) runs two local Nectere swarms in one process. They exchange proposals and choose one distant peer to ask. The experiment compares this pair with a solo reader that learns when to try a familiar contact.

## Optional Ecosystem Tools

Local swarms need no extra services or sibling installs—Nectere embeds [Nexum](https://github.com/WillBeebe/nexum) and ships pinned [signed extensions](docs/EXTENSIONS.md) out of the box. When you need multi-machine execution ([Comlink](https://comlink.fyi)), reproducible-build verification, [signed Instantia checks](docs/COOPERATION_CLI.md#require-a-behavioral-check), cross-lab aggregation, peer discovery, or offline worker standing ([Fides](docs/FIDES.md)), see **[docs/ecosystem.md](docs/ecosystem.md)** for optional [Catena](https://catena.fyi) tools organized by job.

The [Cogitamus research project](https://cogitamus.fyi/) asks whether two teachers can use brief Fari messages to help a frozen listener solve new problems. Its companion study, [Cogito](https://cogitamus.fyi/#cogito), explores how one model chooses what to ask before it acts.

## License

Apache License 2.0 — see [LICENSE](LICENSE).

---

## Part of the Catena Ecosystem

[00 · Catena](https://catena.fyi) · [01 · Comlink](https://comlink.fyi) · [02 · Nexum](https://nexum.fyi) · [03 · Fari / faric](https://fari.fyi) · **[04 · Nectere](https://nectere.fyi)**

- **[Catena](https://catena.fyi)** ([repo](https://github.com/WillBeebe/catena) · [roadmap](https://github.com/WillBeebe/catena/blob/main/ROADMAP.md)) — Ecosystem architecture, 23-component collection manifest, and conformance suite.
- **[Comlink](https://comlink.fyi)** ([repo](https://github.com/WillBeebe/comlink)) — Optional encrypted call transport and five-plane relay for multi-machine swarms.
- **[Nexum](https://nexum.fyi)** ([repo](https://github.com/WillBeebe/nexum)) — Embedded cryptographic agreement, `CausalSoDGraph` witness separation, and sealed Accord kernel.
- **[Fari](https://fari.fyi)** ([repo](https://github.com/WillBeebe/fari)) — Grammar-checked dialogue protocol, `faric` compiler, and embedded acoustic/stream layer.
