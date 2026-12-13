# Nectere

Nectere is an Antigravity plugin for running multi-agent swarms and declarative DAGs. A coordinator assigns work, a worker reports an artifact, and an independent witness signs a review. The sidecar embeds [Nexum](https://github.com/WillBeebe/nexum) to verify the resulting handoff.

For collaboration across hosts, [Comlink](https://github.com/WillBeebe/comlink-client) connects approved peers over encrypted calls. The [ecosystem roadmap](https://github.com/WillBeebe/nexum/blob/main/docs/ECOSYSTEM_ROADMAP.md) describes the shared plan and runnable examples.

## Your first swarm

Have one worker report a small text artifact and a separate executable witness check its SHA-256 digest. You will see a signed review, then an accepted handoff. The walkthrough also covers an incorrect artifact, a pending review, and a sidecar restart. [Run your first swarm](docs/first-swarm.md)

From a native source checkout, run the same packaged review with `make smoke-package TARGET_OS="$(go env GOOS)" TARGET_ARCH="$(go env GOARCH)"`.

## Core Architecture: The Two-Plane Board

1. **Commitment Plane (Embedded Nexum v3.1.0):**
   - Persistent per-member Ed25519 identities stored inside an AES-256-GCM encrypted swarm vault (`vault.enc`).
   - Dynamic `GoalPlan` + optional **`ShardedGoalStore`** (`goal_store_mode: "sharded"` / `NECTERE_GOAL_STORE=sharded`) + `CoordinationStore` + generation-fenced `ProtocolV2` / **`ProtocolSpecV3`** `TaskLease` claims + SQLite WAL / optional PostgreSQL persistence (`NECTERE_POSTGRES_DSN`).
   - Content-addressed SHA-256 `ArtifactStore` work reports (`nex_work_report` / `nex_artifact_read`) plus signed hash-chained **`StreamingWorkReport`** checkpoints (`WorkCheckpoint` + `SealSigned`).
   - Cryptographically enforced witness separation (`workers ∩ (reviewers ∪ deciders) = ∅`) backed by **`CausalSoDGraph`** multi-hop `SubLease` fork-taint closure, Anti-Dissent-to-Seize causal replay, and graded **`WitnessReview`** severity (`advisory|minor|major|critical|blocking`).
   - Verifiable multi-agent **Accords**:
     - **Public Accords (`privacy: "public"`):** dynamic proposals (`allow_proposals: true`), weighted tallies, bounded vetoes, and evidence-guarded options.
     - **3072-bit Paillier Sealed & Two-Phase Sealed Accords (`privacy: "sealed_paillier"` | `"two_phase_sealed"`):** 3072-bit Paillier keypair persisted across restarts (`ExportPrivateState`/`RestoreSealedTallyKey`), binary `NXOR\x01` CDS94 zero-knowledge ballot validity proofs, two-phase proposal freeze (`freeze_proposals=true`), non-equivocating veto openings, and verifiable GMR homomorphic tallies.
     - **Non-Custodial `(t,n)-Threshold Paillier` Accords (`privacy: "threshold_paillier"`):** `(t,n)` threshold DKG (`threshold_public_bundle` / `threshold_authorities`) with isolated Chaum-Pedersen partial decryptions (`prepare_threshold_snapshot`, `contribute_partial`, `threshold_partial`).
   - **Raft & HotStuff BFT `EpochCommit` Anchoring:** Authority clusters (`consensus_mode: "majority"` | `"bft"`) anchor streaming reports, `ProtocolSpecV3` transcripts, and threshold Accords via authority-held Ed25519 signers.
   - Full offline proof verification (`nex_proof_export`, `POST /api/swarms/{id}/verify`, `dag-ctl swarm verify --pretty`, and zero-token `bin/nectere-proof-verifier`).
2. **Discussion Plane (`board.jsonl` + Debounced Wake Router):**
   - Append-only `@mention` collaboration feed with scoped channels, `thread_id`/`ttl_hops`, and typed blackboard (`nex_blackboard_put`/`query`), interleaved with signed Nexum Commitment Cards.
   - Zero-token parking (`nex_wait`) with automatic 200ms burst-coalesced wakeups via Language Server RPCs.
3. **Zero-Spoofing Security, `27` MCP Tools, `12` Binaries & Lifecycle Hooks:**
   - `bin/nectere-mcp` exposes **27 `nex_*` MCP tools** over JSON-RPC 2.0 stdio to `dag-runner` (with `4` eager `antigravity/alwaysLoad` tools: `nex_swarm_status`, `nex_wait`, `nex_work_report`, `nex_board_read`).
   - `bin/nectere-hook` (`hooks.json`, `--format=auto|antigravity|codex|cursor|claude|opencode`) stamps HMAC-SHA256 caller identities on `PreToolUse` (plus single-use `args_sha256` ticket registration on Cursor, Claude, and OpenCode), injects live board deltas & AuxPane status on `SessionStart`/`PreInvocation` with a `<5ms` non-swarm fast path, and guards open leases/ballots on `Stop`.
   - **8 zero-token Style #3 executable binaries + multicall `bin/nectere-exec` (`11` roles)** (`nectere-gate-witness`, `nectere-proof-verifier`, `nectere-pacer`, `nectere-budget-treasurer`, `nectere-liveness-detector`, `nectere-actuator`, `nectere-mesh-broker`, `nectere-event-sentinel`, plus `nectere-exec --role verify-worker|threshold-custodian|bft-authority`) run deterministic verification, pacing, budget accounting, Tarjan SCC deadlock detection, fenced Accord actuation, Comlink peer placement, Phase 0B brokered verification, `(t,n)` threshold partial decryption, and Raft/HotStuff BFT authority consensus using member-scoped NC-2 execauth tokens.
4. **Native Antigravity Integration (Tiers 1–4) & UI:**
   - **Tier 1 (`@nectere` Context Provider & Portable Agents):** Persistent `bin/dag-ctl context-serve` provider matching `nectere://` & `sidecar://nectere/dag_runner` URIs plus 32 portable `agents/*/agent.md` + 10 Style #3 `agents/*/agent.json` manifests (42 agents total).
   - **Tier 2 (SEP-1865 MCP Apps `ui://` Inline Cards):** Self-contained `< 100 KB` interactive HTML cards (`ui://nectere/swarm-card.html` defaulting to `Graph TD`, `ui://nectere/mesh-card.html`, and `ui://nectere/proof-card.html` with Nexum v3 sections).
   - **Tier 3 (Model-Decision Routing Rule):** `rules/nectere-routing.md` (`trigger: model_decision`) + compact `skills/nectere/SKILL.md`.
   - **Tier 4 (AuxPane Inspector, Element Icons UI & Active-Member Hooks):** Role-scoped AuxPane attention banners, Element Icons & Nerd Physics model badges with persisted preferences, superseded-incomplete / bypassed downstream lineage visualization, live Nexum v3 proof/consensus badges (`Sharded`, `BFT`, `Threshold`, `CausalSoD`, `Streaming`), Blackboard & Lineage tabs, and Comlink v3 mesh federation (`comlink-agreement-v3`).
5. **Workspace Isolation & Zero-HITL Supervision:**
   - Shared-filesystem `owned_paths` exclusive path leases (`workspace: "inherit"`) or isolated `git worktree` branches (`workspace: "worktree"`) with dirty/unmerged kill protection (`ErrUnmergedChanges`) and disjoint dirty merges (`merge_child`).
   - Full Zero-HITL default (`permission_policy: "yolo"` + read-only `dag-coordinator` auto-answering worker `ask_question` prompts), with live AuxPane Attention logging and manual override for `strict` mode.

## First-Class & Specialist Agents (`agents/`)

- **6 Core Main Agents:** `nexum-worker`, `nexum-verifier`, `dag-coordinator`, `swarm-researcher`, `red-team-auditor`, `synthesizer`.
- **26 Specialist LLM Subagents:** Read-only scouts (`micro-shard-scout`), batch witnesses (`batch-fast-witness`), reducers (`context-compactor-reducer`), Accord councilors & mediators (`sealed-veto-councilor`, `split-verdict-mediator`, `accord-stage-architect`), workspace/worktree specialists (`workspace-conflict-arbiter`, `worktree-merge-train`, `cross-repo-conductor`), liveness healer (`liveness-deadlock-healer`), CI incident responder (`external-ci-incident-responder`), L3–L5 steering controller (`dynamic-steering-controller`), and more.
- **10 Zero-Token Style #3 Executable Agents:** `zero-token-gate-witness`, `crypto-proof-verifier`, `throughput-pacer-daemon`, `tree-budget-treasurer`, `binding-actuation-executor`, `comlink-mesh-broker`, `comlink-event-sentinel`, `brokered-verify-worker`, `threshold-decrypt-custodian`, `bft-authority-node`.

## Dynamic Live-Catalog Model Routing & Escalation Ladder

Nectere queries the active Language Server model catalog dynamically at runtime (`nex_worker_manage(action="models")` / `dag-ctl models`) and supports `model: "auto"` width-aware tiering plus reversible intelligence annealing (`annealing_mode: "balanced"|"aggressive"|"off"`):

- **Configurable escalation ladder:** `['flash-lite', 'flash', 'pro', 'pro-max']` (declaratively configured via `ModelProfile` / `NECTERE_MODEL_PROFILE_FILE`, with `flash-next` and `pro-next` supported whenever present in the live catalog).
- **Horizontal quota-exhaustion fallback:** `flash-lite` spills to `flash` -> `pro` -> `pro-max` when Flash Lite remaining quota drops to or below `NECTERE_LITE_QUOTA_FLOOR_PCT` (default `5%`).
- **Dual-family adversarial verifiers:** `opus-high` (Anthropic) + `pro` / `pro-next` (Google) via `default_witness_strategy: "cross_family"`.

## Starter Pipelines (`pipelines/`)

- **`nexum_swarm_sealed_accord.yaml`**: Interactive Nectere Nexum Swarm (`swarm_mode: nexum`) with dual-family witnesses, 3072-bit Paillier Sealed Accord, and `synthesizer` executive brief.
- **`specialist_tier0_swarm.yaml`**: Wave-0 specialist swarm showcasing `micro-shard-scout`, `batch-fast-witness`, `context-compactor-reducer`, `sealed-veto-councilor`, and Stage-1 -> Stage-2 Accord promotion.
- **`swarm_then_continue.yaml`**: `swarm-researcher` Nexum Swarm -> `continue_session` (`executive_synthesis`) on `Gemini Pro Max`.
- **`research_audit_synthesize.yaml`**: `swarm-researcher` Nexum Swarm -> composable `uses: ./components/audit_and_synthesize.yaml` sub-DAG (`red-team-auditor` -> `synthesizer`) with `incomplete` recovery branch.
- **`swarm_fork_accord.yaml`**: Nectere Nexum Swarm -> parallel `fork_session` audits (`Gemini Pro` & `Claude Opus (High)`) -> Nexum `AccordGate` consensus vote -> synthesis or targeted remediation.

## Quick Start

### Option A: Prebuilt Release Bundle (macOS / Linux)

Download the `nectere-<os>-<arch>.tar.gz` archive for your platform and `SHA256SUMS`. Tagged releases include binaries for macOS and Linux on arm64 and amd64. [GitHub Releases](https://github.com/WillBeebe/nectere/releases)

For a specific commit on `main` or a pull request, download `release-<os>-<arch>` and `release-checksums` from the same workflow run and unzip both into one directory. Each platform artifact contains the Antigravity and Codex archives. [Release & Test runs](https://github.com/WillBeebe/nectere/actions/workflows/release.yml)

Verify the checksum and install the Antigravity archive.

```bash
set -e -o pipefail
archive=nectere-darwin-arm64.tar.gz  # set this to your downloaded archive
if command -v sha256sum >/dev/null; then
  verify=(sha256sum -c)
else
  verify=(shasum -a 256 -c)
fi
awk -v file="$archive" '$2 == file' SHA256SUMS | "${verify[@]}" -
mkdir -p ~/.gemini/config/plugins
tar -xzf "$archive" -C ~/.gemini/config/plugins
```

### Option B: Build from Source

```bash
git clone https://github.com/WillBeebe/nectere.git
cd nectere
make test-race
make install    # builds the binaries & symlinks ~/.gemini/config/plugins/nectere
make validate   # validates the public distribution with the Antigravity CLI
```

Enable **Nectere** (`nectere`) in Antigravity under **Customizations -> Installed -> Plugins**, then type `/nectere` or `/dag list` in chat (or open **Nectere** in the Sidebar / AuxPane toolbar).

## Multi-Host Drivers & Plugins (Cursor, Codex, Claude & OpenCode)

Beyond Antigravity (`HostAntigravity`), Nectere runs natively across **Cursor IDE / CLI** (`HostCursor`), **OpenAI Codex CLI / Desktop** (`HostCodex`), **Claude Code / Desktop / VS Code** (`HostClaude`), and **OpenCode CLI / Desktop / Web** (`HostOpenCode`) over a unified `internal/harness` driver interface, self-managed flock-guarded daemon (`internal/daemon` + `dag-ctl daemon`), **Streamable HTTP MCP** (`/mcp`) with member-scoped `execauth` bearer auth, portable **SEP-1865 MCP Apps** (`ui://` cards with `io.modelcontextprotocol/ui` and zero-egress CSP), and standalone browser transcript/deep-link viewer:

- **Cursor Driver & Plugin (`cursor/`, [`docs/CURSOR_DRIVER.md`](docs/CURSOR_DRIVER.md)):**
  - `internal/harness/cursor` runs headless Cursor CLI (`agent` / `cursor-agent` `create-chat`, `--list-models`, `-p --output-format stream-json`) or opt-in ACP (`NECTERE_CURSOR_TRANSPORT=acp`) with `Setpgid: true` process-group teardown, `0700` per-worker `CURSOR_CONFIG_DIR/mcp.json` isolation (`Bearer ${env:NECTERE_EXEC_TOKEN}`), and `~/.cursor/projects/*/agent-transcripts` JSONL tail fallback.
  - `cmd/cursor-gen` deterministically builds the `cursor/` plugin bundle (`32` `.md` subagents + `10` Style #3 `agent.json` manifests, `.cursor-plugin/plugin.json`, `.mcp.json`, flat `hooks/hooks.json`, `rules/nectere-routing.mdc`, `skills/nectere/`).
- **Codex Driver & Plugin (`codex/`, [`docs/CODEX_DRIVER.md`](docs/CODEX_DRIVER.md)):**
  - `internal/harness/codex` drives `codex app-server` JSON-RPC 2.0 with `cmd/codex-gen` generating the Agent Plugins 1.0.0 bundle under `codex/`.
- **Claude Driver, Plugin & Desktop `.mcpb` (`claude/`, `.claude-plugin/marketplace.json`, [`docs/CLAUDE_DRIVER.md`](docs/CLAUDE_DRIVER.md)):**
  - `internal/harness/claude` drives headless `claude -p` workers with `--strict-mcp-config`, `0700` per-worker `mcp.json` (`Bearer ${NECTERE_EXEC_TOKEN}`) + `settings.json` (`{"disableAllHooks":true}`), `--permission-mode bypassPermissions` / `plan --disallowedTools Edit,Write,NotebookEdit` verifiers, and `claude -p --resume <id> --fork-session` thread forking.
  - `cmd/nectere-hook --format=claude` supports all `6` nested Claude hook events (`SessionStart`, `UserPromptSubmit`, single `PreToolUse` entry, `PostToolUse`, `PostToolUseFailure`, `Stop`) with `NECTERE_WORKER_BEARER=1` bypass, `mcp__plugin_claude-nectere_nectere__nex_*` normalization, and single-use `POST /api/hooks/pre-tool-ticket` fallback.
  - `DefaultClaudeEscalationLadder` (`haiku`, `sonnet`, `opus`) provides Claude tier routing; `cmd/claude-gen` builds the `claude/` bundle (`32` `.md` subagents + `10` Style #3 `agent.json` manifests, `.mcp.json`, `claude_desktop_config.example.json`, `mcpb/manifest.json`) plus `.claude-plugin/marketplace.json` (`source: "./claude"`).
- **OpenCode Driver & Plugin (`opencode/`, [`docs/OPENCODE_DRIVER.md`](docs/OPENCODE_DRIVER.md)):**
  - `internal/harness/opencode` drives headless `opencode run --format json` (and opt-in `opencode acp` via `NECTERE_OPENCODE_TRANSPORT=acp`) with `0700` per-worker `OPENCODE_CONFIG` isolation (`type: "remote"`, `oauth: false`, `Bearer {env:NECTERE_EXEC_TOKEN}`) and `NECTERE_WORKER_BEARER=1` bypass.
  - OpenCode V2 `opencode/plugins/nectere.ts` (`Plugin.define`, type-only `@opencode/plugin`) pipes `ctx.mcp.transform`, `ctx.tool.hook("execute.before"|"execute.after")`, `ctx.session.hook("context")`, and `ctx.event.subscribe` (`session.idle`) to `cmd/nectere-hook --format=opencode` (`POST /api/hooks/pre-tool-ticket`).
  - `DefaultOpenCodeEscalationLadder` (`anthropic/claude-haiku-5-5`, `google/gemini-3-flash`, `anthropic/claude-sonnet-5-5`, `anthropic/claude-opus-5-5`) enables native multi-provider cross-family verification (`CrossFamilyNative: true`); `cmd/opencode-gen` builds the `opencode/` bundle (`opencode.json`, `AGENTS.md`, `plugins/nectere.ts`, `commands/nectere.md`, `skills/nectere/`, `32` `.md` subagents + `10` Style #3 `agent.json`).

### Cursor, Claude & OpenCode Plugin Build, Verify & Install

```bash
# Cursor
make cursor-check
make dist-cursor TARGET_OS=linux TARGET_ARCH=amd64      # or darwin/arm64
make install-cursor                                     # installs to $CURSOR_CONFIG_DIR/plugins/local/cursor-nectere (or ~/.cursor/plugins/local/cursor-nectere)

# Claude (Code CLI, VS Code, Marketplace & Desktop .mcpb)
make claude-check
make dist-claude TARGET_OS=linux TARGET_ARCH=amd64      # or darwin/arm64
make dist-claude-mcpb TARGET_OS=darwin TARGET_ARCH=arm64  # or linux/amd64
make install-claude                                     # installs to $CLAUDE_CONFIG_DIR/plugins/local/claude-nectere (or ~/.claude/plugins/local/claude-nectere)

# OpenCode (CLI, Desktop & Web)
make opencode-check
make dist-opencode TARGET_OS=linux TARGET_ARCH=amd64    # or darwin/arm64
make install-opencode                                   # installs to $OPENCODE_CONFIG_DIR/plugins/opencode-nectere (never clobbers existing opencode.json)
```

1. **Cursor:** Run `make install-cursor`, enable `cursor-nectere` in Cursor Plugins/MCP settings, and verify `bin/dag-ctl daemon status --host cursor --json`.
2. **Claude:** Run `make install-claude` (or install `dist/claude-nectere-<os>-<arch>.mcpb` in Claude Desktop / register `.claude-plugin/marketplace.json`), and verify `bin/dag-ctl daemon status --host claude --json`.
3. **OpenCode:** Run `make install-opencode` (links `plugins/nectere.ts` cleanly and prints an `mcp.nectere` snippet if `~/.config/opencode/opencode.json` already exists), and verify `bin/dag-ctl daemon status --host opencode --json`.

## Linux lease-backed workers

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

## Opt-In Comlink Federation & Notifications

Comlink v3 mesh federation and terminal notifications (`notify.comlink_contact` in DAGs or `NECTERE_COMLINK_*` environment variables) are **dormant unless explicitly configured**. Default `sidecars/dag_runner/sidecar.json` ships with `"sandbox": {}` and zero outbound network egress.

## License

Apache License 2.0 — see [LICENSE](LICENSE).
