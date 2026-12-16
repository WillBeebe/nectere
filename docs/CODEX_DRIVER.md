# Nectere Multi-Host Driver Architecture & OpenAI Codex Plugin Guide

Ask Codex to run a [small swarm](../README.md#your-first-swarm). Select **Open** on the Nectere card to see the board, then select a worker to read its transcript. In the CLI, `bin/dag-ctl daemon url --host codex` gives you the board link.

![Describe a goal in Codex chat, open the swarm board to follow each task, then select a worker to read its transcript.](images/plugin.svg)

## How the Codex plugin works

Nectere supports running interactive **Nexum v3.3.0** multi-agent swarms across both **Antigravity** (`HostAntigravity`) and **OpenAI Codex CLI / Desktop** (`HostCodex`) using a unified Go driver abstraction (`internal/harness`), a self-managed local daemon (`internal/daemon` + `dag-ctl daemon`), **Streamable HTTP MCP** (`/mcp`) with member-scoped `execauth` bearer identity, a standalone browser dashboard and transcript viewer, dual-format lifecycle hooks (`cmd/nectere-hook`), host-aware model/tier routing, cross-family / Comlink federation interop, and an **Agent Plugins 1.0.0** bundle under `codex/`.

---

## Driving Antigravity from Codex

The key to driving Antigravity from Codex is `nex_swarm_init(host_peer=...)`, followed by worker calls targeting the returned remote swarm ID.

Keep the local coordination swarm and the attached Antigravity swarm separate. Use an approved full Comlink number for the peer. Configure Codex's worker allowlist and Antigravity's parent and operator allowlists before attaching.

1. From Codex, check `nex_swarm_join(action="list", peer=peer_number)`. An empty list is a successful reply.
2. Call `nex_swarm_init(host_peer=peer_number, placement_policy="local_only", ...)`. Confirm the attachment and save the returned `swarm_id` as `remote_id`.
3. Read `nex_worker_manage(action="models", swarm_id=remote_id)`. Use the current model identifier from Antigravity. These identifiers can change between host versions.
4. Create the task with `nex_task_create(swarm_id=remote_id, ...)`. Spawn with `nex_worker_spawn(swarm_id=remote_id, transport="local", model=chosen_id, strict_model_pin=true, ...)`. The worker runs locally **on Antigravity**. Codex remains the coordinator.
5. Use `remote_id` to check progress, read the results and resolve the task. Verify the work before finishing the remote swarm. Detach with `nex_swarm_join(action="leave", swarm_id=remote_id)` and finish any local swarm separately.

### Choosing a route

Leave `NECTERE_COMLINK_LOCAL_CONFIG` unset for the public exchange at `https://api.comlink.fyi/mcp`. For a same-machine pair, set it in each host's `nectere.env` to the absolute path of that handset's private JSON file. Use a handset supporting `mcp --local-config`. Create a short, shared directory owned by the same OS user with mode 0700. Keep each file at mode 0600.

```json
{"dir":"/absolute/private/ipc","peers":["FULL_NUMBER_OF_OTHER_HOST"],"only":false}
```

With `only=false`, listed numbers use Unix sockets for outgoing calls and discovery. Other numbers use the exchange. A listed peer that is unavailable stays unavailable. With `only=true`, both handsets can work offline after enrollment. This requires explicit pairing on both sides. Local calls check the pinned issuer and the peer's identity locally and cannot observe public revocations while offline. Remove a local pairing on both sides and restart the handsets to revoke local access. Public inbound policy and Nectere permissions remain separate.

---

## 1. Multi-Host Runtime Driver (`internal/harness`)

`internal/harness` defines the host-agnostic runtime interface (`Driver`) and factory registry consumed by the Nectere engine, coordinator, server, MCP executor, and Comlink bridge:

- **Driver & Capabilities (`internal/harness/driver.go`):**
  - `Driver` embeds `lsclient.API` for drop-in compatibility and adds `DriverMeta() Meta` and `Close() error`.
  - `Capabilities` declares runtime support flags (`SupportsAuxPane`, `SupportsProactiveQuota`, `SupportsStreamableHTTPMCP`, `SupportsThreadFork`, `SupportsTranscriptRead`, `CrossFamilyNative`, `ModelProfile`).
  - `TranscriptProvider` exposes `GetTranscript(ctx, conversationID) (*Transcript, error)` returning normalized `TranscriptItem` entries, backed by `ParseTranscriptJSONL` for JSONL session logs.
  - `Config` configures `Host`, `PluginRoot`, `DataDir`, `AgentsDir`, `CodexBin`, `ApprovalPolicy`, `MCPURL`, `CodexArgs`, `ExtraEnv`, `AgentPromptResolver`, `LSClient`, and `AuthToken`.
- **Host Resolution (`internal/harness/registry.go`):**
  - `Register(name, factory)`, `RegisterAlias(alias, canonical)`, `Registered()`, `ResolveHost(explicit)`, and `Open(ctx, cfg)`.
  - `NormalizeHost` maps `"antigravity"` / `"agy"` to the stable `HostAntigravity` wire ID, `"openai-codex"` -> `"codex"` (`HostCodex`), `"cursor"` -> `"cursor"` (`HostCursor`), and `""` / `"default"` -> `"auto"` (`HostAuto`), plus any overlay aliases registered via `RegisterAlias`.
  - `ResolveHost` checks explicit overrides, then `NECTERE_HOST`, then Antigravity environment markers (`ANTIGRAVITY_*`, `NECTERE_RUNTIME_FILE`), then Codex environment markers (`CODEX_THREAD_ID`, `CODEX_SANDBOX`, `CODEX_APP_SERVER_URL`, `CODEX_CI`, `CODEX_MANAGED_BY_NPM`, `CODEX_HOME`), defaulting to Antigravity.
- **Antigravity Driver (`internal/harness/antigravity`):**
  - Wraps `*lsclient.Client` (nil-safe degraded offline mode) and preserves optional Language Server interfaces (`TokenUsageProvider`, `FreshTrajectoriesProvider`, `ModelsCacheInvalidator`, `RateLimitHookSetter`, `ModelStatusProvider`).

---

## 2. `codex app-server` JSON-RPC 2.0 Driver (`internal/harness/codex`)

`internal/harness/codex` implements `harness.Driver`, `harness.TranscriptProvider`, and the optional `lsclient` capability interfaces against OpenAI's `codex app-server` JSON-RPC 2.0 protocol:

- **Transport Abstraction:** Defaults to `SubprocessTransport` (launching `codex app-server` over stdio NDJSON with sanitized subprocess env and clean teardown on `Close()`), while accepting an injectable `Transport` interface for deterministic offline unit/race tests.
- **Session & Thread Lifecycle Mapping:**
  - `initialize` handshake negotiates app-server capabilities and populates `DriverMeta()`.
  - `StartCascade` -> `thread/start` (passing working directory, `ApprovalPolicy`, sandbox mode derived from `codex/agents/<name>.toml` or `Config.AgentsDir`, and developer instructions from `AgentPromptResolver` / `codex/agents/*.toml`).
  - `SendUserCascadeMessage` -> `turn/start` (injecting the MCP Streamable HTTP endpoint `MCPURL` and member-scoped `Authorization: Bearer nexexec1.*` auth so spawned workers authenticate directly).
  - `ForkCascade` -> `thread/fork` (enabling `kv-prefix-primer` worker prefix reuse while honoring `RoleVerifier` `fork_from` bans).
  - `GetModels` -> `model/list` (discovered dynamically as a Codex catalog without Antigravity language-server enum placeholders).
  - `GetTranscript` / `GetCascadeTrajectory` -> `thread/read` + JSONL transcript normalization via `harness.ParseTranscriptJSONL`.
  - Notification events (`turn/completed`, `item/*`, `error`) wake idle swarm members cleanly without Antigravity Language Server polling.

---

## 3. Self-Managed Daemon Lifecycle (`internal/daemon` & `dag-ctl daemon`)

Unlike Antigravity Hub (which manages `sidecars/dag_runner/dag-runner` internally), standalone Codex sessions run Nectere via a flock-guarded self-managed daemon (`internal/daemon/daemon.go`):

- **Lifecycle API (`internal/daemon`):** `EnsureRunning(ctx, opts)`, `Status(ctx, opts)`, `Stop(ctx, opts)`, `DashboardURL(rt, swarmID)`, `ResolveHost(explicit)`, `ResolveDataDir(opts)`, `NormalizeHost(raw)`, `RegisterHostAlias(alias, canonical, defaultDataDir)`.
- **CLI Commands (`cmd/dag-ctl/daemon.go`):**
  ```bash
  dag-ctl daemon start  [--host auto|antigravity|codex] [--data-dir DIR] [--port N] [--timeout 15s] [--json]
  dag-ctl daemon ensure [--host auto|antigravity|codex] [--json]   # alias for start
  dag-ctl daemon status [--host auto|antigravity|codex] [--swarm ID] [--json]
  dag-ctl daemon stop   [--host auto|antigravity|codex] [--timeout 5s] [--json]
  dag-ctl daemon url    [--host auto|antigravity|codex] [--ensure] [--swarm ID] [--json]
  ```
- **Data & Runtime Discovery (`internal/activeconv/meta.go`):**
  - `RuntimeInfo` records `Host string` (the stable driver ID) alongside `Port`, `Token`, `HMACKey`, and `PID`.
  - Codex state defaults to `DefaultCodexDataDir(home)` (`~/.codex/plugin_data/codex-nectere`) or `$CODEX_HOME/plugin_data/codex-nectere`, overridden by `NECTERE_DATA_DIR`, `NECTERE_RUNTIME_FILE`, or `ANTIGRAVITY_DAG_RUNTIME_FILE`.
  - The first start publishes `hmac.key` using a hard link, so use a data directory on a filesystem that supports hard links. If the runner cannot load or create the key, it logs a warning and uses its bearer token for signing until restart.
  - When `codex/.mcp.json` launches `./bin/nectere-mcp` with `NECTERE_HOST=codex` and `NECTERE_AUTO_DAEMON=1`, `nectere-mcp` automatically ensures the daemon is running before bridging tool calls.

---

## 4. Streamable HTTP MCP (`/mcp`), `execauth` Bearer Identity & Hooks

### Streamable HTTP MCP (`internal/server/mcp_http.go`)
`RegisterDriverAndMCPRoutes(mux)` registers **MCP 2025-03-26 Streamable HTTP** (`POST`, `GET`, `DELETE /mcp`) with `Mcp-Session-Id` session tracking, `MCP-Protocol-Version` negotiation, and strict loopback `Origin` DNS-rebinding checks (`isLoopbackOrigin`):

1. **Interactive Codex Session (`codex/.mcp.json`)** uses `"cwd": "."` to start in the installed plugin directory. Codex treats the MCP executable path as a literal, so keep `${PLUGIN_ROOT}` in hook commands only. The session connects via stdio `./bin/nectere-mcp`, which bridges requests to `dag-runner` using `X-Sidecar-Token`; `PreToolUse` hooks (`./bin/nectere-hook --format=codex`) stamp HMAC-SHA256 `_caller_conv_id`, `_caller_step_idx`, and `_caller_sig`.
2. **Spawned `codex app-server` Workers & Verifiers:** Connect directly to `http://127.0.0.1:<port>/mcp` presenting `Authorization: Bearer nexexec1.<payload>.<sig>` (`execauth` member-scoped bearer tokens). This provides spoof-proof per-member identity (`SwarmID`, `MemberName`, `Role`, `PublicID`, `ConversationID`, `Generation`) without requiring `PreToolUse` hooks on worker sub-processes.
3. **Zero-Token Style #3 Executable Agents (`bin/nectere-exec`):** Resolved via `Config.AgentsDir` from `codex/agents/<name>/agent.json` (`10` pure Style #3 roles + `1` hybrid companion role across `11` multicall roles) and authenticated over `Authorization: Bearer nexexec1.*` / `X-Nectere-Exec-Token` (`POST /mcp`, `POST /api/verify/run`, `/api/swarms/{id}/authority/*`).

### Dual-Format Lifecycle Hooks (`cmd/nectere-hook/codex.go`)
```bash
./bin/nectere-hook [--format=auto|antigravity|codex] <session-start|user-prompt-submit|pre-invocation|pre-tool-use|post-tool-use|stop>
```
- `--format=auto` (default, or `NECTERE_HOOK_FORMAT`) inspects JSON stdin for Codex snake_case keys (`session_id`, `hook_event_name`, `tool_name`, `tool_input`, `tool_use_id`, `tool_response`, `transcript_path`, `stop_hook_active`, `cwd`) vs. Antigravity camelCase keys.
- Codex mode always exits `0`: `{}` on `<5ms` O(1) fast-path skip, `hookSpecificOutput` (`additionalContext` on `SessionStart`/`UserPromptSubmit`/`PostToolUse`; `permissionDecision: "allow"` + `updatedInput` merging `tool_input` + `_caller_*` on `PreToolUse`), and `{"decision": "block", "reason": "..."}` on `Stop` when leases or unvoted Accords remain open.

---

## 5. Driver Inspection & Browser Transcript Viewer

- **`GET /api/driver` (`internal/server/transcript_routes.go`):** Returns JSON matching `harness.Meta` (active driver name, connection state, and `Capabilities` via `DriverMeta()` with Antigravity metadata as the fallback).
- **`GET /api/transcripts/{conv_id}` (`?limit=N`):** Returns normalized `harness.Transcript` entries (`conversation_id`, `driver`, `title`, `status`, `items[]`) via `TranscriptProvider.GetTranscript` or `GetCascadeTrajectory` / `GetAllCascadeTrajectories` fallback.
- **Standalone Browser Dashboard (`dag-ctl daemon url`):**
  - URL format: `http://127.0.0.1:<port>/?token=<token>[&swarm=<swarm_id>]`.
  - When running outside Antigravity Hub (`window.sidecar?.ui?.toggleConversation` absent), `internal/server/assets/js/02_api.js` calls `N.api.getDriver()` and `N.api.getTranscript(convId)` to render an in-browser transcript viewer modal from member rows and task inspector links.

---

## 6. Codex Model Routing, Cross-Family Verification & Comlink Interop

### Codex Model & Cost-Tier Routing (`internal/swarm/host_models.go`)
Inspect the current catalog with `nex_worker_manage(action="models")` or `dag-ctl models`. The Codex driver pages through `model/list` and caches the result for 60 seconds. On the first lookup after expiry, the local driver opens a short-lived Codex app-server to read the latest catalog for the configured account. Active workers keep their original connection. A missing quota percentage means the host did not supply one.

Set `cost_tier` on a task and spawn its worker with `model: "auto"`. Nectere uses the same four task tiers as Antigravity. Codex uses the following preferences.

| Task tier | Preferred model family | Target reasoning effort |
| --- | --- | --- |
| `trivial` | Luna, mini, nano or spark | low |
| `standard` | Terra | medium |
| `complex` | Sol | high |
| `critical` | Astra, pro or max | xhigh |

When the preferred tier is unavailable, the scheduler considers other eligible models in the catalog. It prefers newer generations within a tier and picks the closest supported reasoning effort. Model size and reasoning effort are independent. A small model can support a high effort setting.

Use `model: "astra"` for the newest available Astra at spawn time, or `model: "auto:critical"` to allow tier-based fallback. A family name resolves to a concrete model ID for that worker. To pin a particular generation and effort, use an ID and an advertised effort from the catalog, such as `gpt-6.3-astra:persistent`. Offline drivers can format explicit IDs. Automatic selection requires a live catalog.

### Cross-Family Verification & Comlink v3 Mesh Interop
- **True Cross-Family via Comlink v3 (`comlink-agreement-v3`):** When a Codex coordinator connects to Comlink mesh peers (`nex_federation_peers`, `comlink_peer: "auto"`), `default_witness_strategy: "cross_family"` dispatches independent `verifier_farm` reviews across Antigravity (Google/Anthropic) peers while keeping `workers ∩ (reviewers ∪ deciders) = ∅`, `CausalSoDGraph` fork-taint closure, and `ExecutionAttestation` (`provider_family`, `model_id`, `cost_tier`) intact.
- **Standalone Codex Distinct-Checkpoint Fallback:** When running Codex standalone without external Anthropic/Google peers (`3p` unavailable), `InferCodexCheckpoint` selects a verifier checkpoint distinct from the task's worker model unless `require_strict_cross_family: true` is set on `nex_swarm_init` (which fails closed until a cross-family Comlink peer is online).
- **Mixed-Host Peer Workspace Bus (`nex_workspace`):** Codex and Antigravity sessions operating on the same repository (or symmetric remote checkouts matched by `repo_fingerprint`) coordinate soft claims, dirty files, and handoffs through `nex_workspace`.

---

## 7. Agent Plugins 1.0.0 Bundle (`codex/`), Generator (`cmd/codex-gen`), & Packaging (`Makefile`)

The `codex/` directory packages Nectere as a self-contained **Agent Plugins 1.0.0** bundle generated deterministically from `agents/`, `agents_portable/`, `skills/nectere/SKILL.md`, `plugin.json`, and `.runtime_version`:

```text
codex/
├── plugin.json                     # Agent Plugins 1.0.0 manifest + extensions.com.openai
├── .codex-plugin/plugin.json       # Native Codex manifest declaring ./hooks.json
├── marketplace.json                # Local marketplace template for make install-codex
├── .mcp.json                       # Stdio ./bin/nectere-mcp (NECTERE_HOST=codex, NECTERE_AUTO_DAEMON=1)
├── hooks.json                      # Codex hooks calling ./bin/nectere-hook --format=codex
├── AGENTS.md                       # Codex Nectere swarm instructions & 42-agent catalog
├── skills/
│   └── nectere/
│       └── SKILL.md                # Codex-adapted /nectere coordinator playbook
└── agents/
    ├── *.toml                      # 32 LLM subagent TOMLs (read-only vs workspace-write + effort)
    └── <exec-agent>/agent.json     # 10 copied Style #3 zero-token command_spec manifests
```

### Regenerating & Verifying the Bundle

```bash
# Regenerate codex/ deterministically from agents/, agents_portable/, skills/nectere/, plugin.json, .runtime_version
go run ./cmd/codex-gen

# Verify checked-in codex/ is byte-for-byte in sync (exits non-zero on drift or stale entries)
go run ./cmd/codex-gen -check

# Run generator unit, schema, TOML parser, Style #3 copy, and race tests
go test -race -count=1 ./cmd/codex-gen/...
```

### Packaging & Installing (`dist-codex` / `install-codex`)

```bash
# Package the plugin under dist/
make dist-codex

# Build for this host and install through the Codex CLI
make install-codex
codex plugin list --marketplace nectere-local
```

The default install registers the local marketplace under `$CODEX_HOME/plugins/nectere-local` (default `~/.codex/plugins/nectere-local`). It refreshes the installed copy of `codex-nectere@nectere-local` on each run. To copy the bundle to a separate directory without changing Codex settings, set `CODEX_PLUGIN_LINK` to that directory.

1. If the tools appear but hooks are missing, run `make install-codex` again. Codex reads `.codex-plugin/plugin.json` to locate the top-level `hooks.json`. Copying files outside the registered marketplace leaves the active plugin cache unchanged.
2. Open **Settings > Hooks** in Codex desktop or `/hooks` in the CLI. Review the commands for `SessionStart`, `UserPromptSubmit`, `PreToolUse`, `PostToolUse`, and `Stop`. Trust the hooks you approve. The installer leaves hook trust to you. Start a new session to pick up the changes.
3. The first Nectere tool call starts the local daemon if needed. From the installed bundle, verify health with `bin/dag-ctl daemon status --host codex --json`.
