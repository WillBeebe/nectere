# Nectere Multi-Host Driver Architecture & Cursor Plugin Guide

Ask Cursor to run a [small swarm](../README.md#your-first-swarm). Open the board from the swarm card to follow each task. If the card is unavailable, run `bin/dag-ctl daemon url --host cursor` and open the link in a browser.

![Describe a goal in Cursor chat, open the swarm board to follow each task, then select a worker to read its transcript.](images/plugin.svg)

## How the Cursor plugin works

Nectere supports running interactive **Nexum v3.1.0** multi-agent swarms across **Antigravity** (`HostAntigravity`), **OpenAI Codex CLI / Desktop** (`HostCodex`), **Cursor IDE / CLI** (`HostCursor`), **Claude** (`HostClaude`), and **OpenCode** (`HostOpenCode`) using a unified Go driver abstraction (`internal/harness`), a self-managed local daemon (`internal/daemon` + `dag-ctl daemon`), **Streamable HTTP MCP** (`/mcp`) with member-scoped `execauth` bearer identity, single-use `args_sha256` hook ticket fallback (`POST /api/hooks/cursor-pre-tool`), portable **SEP-1865 MCP Apps** (`ui://`) + standalone browser transcript/deep-link viewer, lifecycle hooks (`cmd/nectere-hook --format=auto|antigravity|codex|cursor|claude|opencode`), multi-vendor model/tier routing, Comlink v3 `HostKinds` federation interop, and a generated **Cursor Plugin** bundle under `cursor/`.

---

## 1. Multi-Host Runtime Driver (`internal/harness`)

`internal/harness` defines the host-agnostic runtime interface (`Driver`) and factory registry consumed by the Nectere engine, coordinator, server, MCP executor, and Comlink bridge:

- **Driver, Capabilities & Config (`internal/harness/driver.go`):**
  - `Driver` embeds `lsclient.API` and adds `DriverMeta() Meta` and `Close() error`.
  - `Capabilities` declares runtime support flags (`SupportsAuxPane`, `SupportsProactiveQuota`, `SupportsStreamableHTTPMCP`, `SupportsThreadFork`, `SupportsTranscriptRead`, `CrossFamilyNative`, `ModelProfile`).
  - `TranscriptProvider` (`GetTranscript`) and `TailTranscriptProvider` (`GetTranscriptTail`) expose normalized `Transcript` items, backed by `ParseTranscriptJSONL` and bounded reverse tail-scanning (`ReadTranscriptTailFile`) with nested `message.role` and `message.content[]` decoding for Cursor JSONL logs.
  - `Config` includes `Host`, `PluginRoot`, `DataDir`, `AgentsDir`, `CursorBin`, `CursorArgs`, `ApprovalPolicy`, `MCPURL`, `ExtraEnv`, `AgentPromptResolver`, `ExecTokenResolver`, `LSClient`, and `AuthToken`.
- **Host Resolution & Overlay Alias Seam (`internal/harness/registry.go`):**
  - `Register(name, factory)`, `RegisterAlias(alias, canonical)`, `Registered()`, `ResolveHost(explicit)`, and `Open(ctx, cfg)`.
  - `NormalizeHost` maps `"cursor"` / `"cursor-cli"` / `"cursor-agent"` -> `"cursor"` (`HostCursor`), `"agy"` -> `"antigravity"` (`HostAntigravity`), `"openai-codex"` -> `"codex"` (`HostCodex`), `""` / `"default"` -> `"auto"` (`HostAuto`), plus any overlay aliases registered via `RegisterAlias`.
  - `ResolveHost` precedence checks:
    1. Explicit host override (`--host` / `Config.Host`).
    2. `NECTERE_HOST`.
    3. Antigravity env markers (`ANTIGRAVITY_LS_ADDRESS`, `ANTIGRAVITY_CSRF_TOKEN`, `ANTIGRAVITY_SIDECAR_UI_TOKEN`, `ANTIGRAVITY_EXECUTABLE_DATA_DIR`, `NECTERE_RUNTIME_FILE`, `ANTIGRAVITY_DAG_RUNTIME_FILE`).
    4. Codex env markers (`CODEX_THREAD_ID`, `CODEX_SANDBOX`, `CODEX_APP_SERVER_URL`, `CODEX_CI`, `CODEX_MANAGED_BY_NPM`, `CODEX_HOME`).
    5. Cursor env markers (`CURSOR_AGENT`, `CURSOR_CLI`, `CURSOR_TRACE_ID`, `CURSOR_CONFIG_DIR`, `CURSOR_INVOKED_AS`, `CURSOR_API_KEY`) or `TERM_PROGRAM=cursor` (case-insensitive; bare `TERM_PROGRAM=vscode` is explicitly excluded).
    6. Fallback default `antigravity`.

---

## 2. Cursor Headless CLI & ACP Driver (`internal/harness/cursor`)

`internal/harness/cursor` self-registers `HostCursor` in `init()` and provides compile-time assertions for `harness.Driver`, `harness.TranscriptProvider`, `harness.TailTranscriptProvider`, `lsclient.API`, `lsclient.TokenUsageProvider`, `lsclient.FreshTrajectoriesProvider`, `lsclient.ModelsCacheInvalidator`, `lsclient.RateLimitHookSetter`, and `lsclient.ModelStatusProvider`.

`DriverMeta()` advertises `Name: "cursor"`, `DisplayName: "Cursor Agent"`, and:
- `SupportsStreamableHTTPMCP: true`, `SupportsTranscriptRead: true`, `CrossFamilyNative: true`, `ModelProfile: "cursor"`.
- `SupportsAuxPane: false`, `SupportsProactiveQuota: false`, `SupportsThreadFork: false`.

### Transport Modes (`internal/harness/cursor/transport.go`)
- **Headless CLI Transport (`CLITransport`, default):**
  - Resolves `CursorBin` from `Config.CursorBin` / `NECTERE_CURSOR_BIN`, then `agent` / `cursor-agent` in `PATH` or `~/.local/bin`, `~/.cursor/bin`, `/usr/local/bin`, `/opt/homebrew/bin`.
  - Runs `create-chat`, `--list-models`, and streaming turns with:
    `agent -p --output-format stream-json --stream-partial-output --trust --approve-mcps` (`--mode plan` for read-only/verifiers or strict `ApprovalPolicy`; `--force --sandbox enabled` for workers).
- **Opt-In ACP Transport (`ACPTransport`):**
  - Enabled via `NECTERE_CURSOR_TRANSPORT=acp` (or `Options["cursor_transport"] = "acp"`), spawning `agent acp` over JSON-RPC stdio and routing `session/request_permission` to `HandlePermission`.
- **Process Hygiene & Rate-Limit Detection:**
  - Subprocesses run in isolated process groups (`Setpgid: true`) terminated via `SIGTERM` -> `2s` grace -> `SIGKILL` (`terminateProcessGroup`), with `activeconv.SanitizedSubprocessEnv` stripping host/sidecar credentials.
  - HTTP 429 / quota errors wrap into `RateLimitError` (unwrapping `lsclient`'s canonical 429 sentinel for `lsclient.IsRateLimitErr`) and trigger `SetOnRateLimit` + `InvalidateModelsCache()`.

### Per-Worker Scoped `CURSOR_CONFIG_DIR` (`internal/harness/cursor/mcp_scope.go`)
- Before starting a turn, `SendUserCascadeMessage` resolves the member's `execauth` bearer token in memory via `Config.ExecTokenResolver` (`Manager.LookupExecTokenByConv`) and stages a `0700` per-worker directory `<DataDir>/cursor-workers/<slug>/`.
- Copies read-only symlinks for auth files (`auth.json`, `cli-config.json`, `credentials.json`, `auth`, `.auth`) from the source Cursor config directory while omitting global `mcp.json`, and writes an atomic `0600` worker-local `mcp.json` pointing at `MCPURL` with `"Authorization": "Bearer ${env:NECTERE_EXEC_TOKEN}"` (never writing raw secrets to disk).
- Worker directories are cleaned up automatically on `CancelCascadeInvocation(..., true)` and `Driver.Close()`.

### Session, Model & Transcript Lifecycle (`models.go`, `sessions.go`)
- `StartCascade` creates a session via `create-chat`, loads role instructions from `AgentPromptResolver` -> `<AgentsDir>/<name>.md` -> `cursor/agents/<name>.md` -> `agents/<name>/{config.yaml,agent.json}` -> `agents/<name>/agent.md`, infers read-only mode, and records `ForkFromID` lineage (`parentID`/`rootID`) on fresh sessions.
- `SendUserCascadeMessage` prepends `<agent_instructions>` on the first turn, deduplicates NDJSON deltas against consolidated assistant messages, aggregates `result.usage` for `GetCascadeTokenUsage`, and wakes `WaitForConversationFullyIdle` via event-driven `stateCh`.
- `GetModels` caches `agent --list-models` for `60s` behind `lsclient.FlightGroup` with ANSI/text/JSON parsing and `cli-config.json` / `staticCursorCatalog()` fallback; `ResolveModel` handles `auto:trivial|standard|complex|critical|auto`, aliases (`fast`, `standard`, `complex`, `critical`, `inherit`, etc.), and multi-vendor slugs.
- `GetTranscript` / `GetTranscriptTail` serve in-memory items or fall back to `$CURSOR_CONFIG_DIR/projects`, `<DataDir>/projects`, and `~/.cursor/projects/*/agent-transcripts/**/<id>.jsonl` with symlink guards and bounded `128 MiB` tail reads.

---

## 3. Self-Managed Daemon Lifecycle (`internal/daemon` & `dag-ctl daemon`)

Standalone Cursor sessions run Nectere via a flock-guarded self-managed daemon (`internal/daemon/daemon.go`) wired through `cmd/dag-ctl/daemon.go`, `cmd/dag-runner/main.go`, and `cmd/nectere-mcp/main.go`:

- **CLI Commands (`cmd/dag-ctl/daemon.go`):**
  ```bash
  dag-ctl daemon start  [--host auto|antigravity|codex|cursor] [--data-dir DIR] [--port N] [--timeout 15s] [--json]
  dag-ctl daemon ensure [--host auto|antigravity|codex|cursor] [--json]
  dag-ctl daemon status [--host auto|antigravity|codex|cursor] [--swarm ID] [--json]
  dag-ctl daemon stop   [--host auto|antigravity|codex|cursor] [--timeout 5s] [--json]
  dag-ctl daemon url    [--host auto|antigravity|codex|cursor] [--ensure] [--swarm ID] [--json]
  ```
- **Data, Alias & Plugin Root Discovery (`internal/daemon/daemon.go`):**
  - Cursor state defaults to `~/.cursor/plugin_data/cursor-nectere` or `$CURSOR_CONFIG_DIR/plugin_data/cursor-nectere` (or any custom default data directory registered via `RegisterHostAlias`), overridden by `NECTERE_DATA_DIR`, `NECTERE_RUNTIME_FILE`, or `ANTIGRAVITY_DAG_RUNTIME_FILE`.
  - `inferPluginRoot` checks `PLUGIN_ROOT`, `CURSOR_PLUGIN_ROOT`, and parent markers including `.cursor-plugin/plugin.json` and `cursor/.cursor-plugin/plugin.json`.
  - `cursor/.mcp.json` launches `${CURSOR_PLUGIN_ROOT}/bin/nectere-mcp` with `NECTERE_HOST=cursor`, `NECTERE_AUTO_DAEMON=1`, and `PLUGIN_ROOT=${CURSOR_PLUGIN_ROOT}` so the daemon auto-starts on first MCP request.
- **Runner Wiring (`cmd/dag-runner/main.go`):**
  - Blank-imports `_ "github.com/WillBeebe/nectere/v2/internal/harness/cursor"`, honors `NECTERE_CURSOR_BIN` and `NECTERE_CURSOR_APPROVAL_POLICY`, strips frontmatter when loading `<agentsDir>/<name>.md`, and binds `ExecTokenResolver` to `Manager.LookupExecTokenByConv`.

---

## 4. Streamable HTTP MCP (`/mcp`), `execauth`, Cursor Hooks & Single-Use Tickets

### Interactive & Spawned MCP Authentication (`internal/server/`, `internal/mcp/executor.go`)
1. **Interactive Cursor Session (`cursor/.mcp.json`):** Connects via stdio `${CURSOR_PLUGIN_ROOT}/bin/nectere-mcp`, which bridges to `dag-runner` with `X-Sidecar-Token`. Both stdio (`cmd/nectere-mcp/main.go`) and Streamable HTTP (`internal/server/mcp_http.go`) advertise SEP-1865 `capabilities.extensions["io.modelcontextprotocol/ui"] = {"mimeTypes": ["text/html;profile=mcp-app"]}` in `initialize`.
2. **Single-Use `args_sha256` Ticket Fallback (`POST /api/hooks/cursor-pre-tool`):**
   - Because Cursor may drop undeclared `_caller_*` keys injected via `preToolUse.updated_input` (and `beforeMCPExecution` has no `updated_input`), `cmd/nectere-hook/cursor.go` signs `_caller_*` in `updated_input` *and* posts a ticket over `X-Sidecar-Token` to `POST /api/hooks/cursor-pre-tool` containing `{conversation_id, root_conversation_id, tool_name, args_sha256, alt_args_sha256, generation_id, tool_use_id, mcp_server_name, hook_event_name, workspace_paths}` (where `args_sha256` is the lowercase SHA-256 hex digest of Go-canonical `json.Marshal(args minus _caller_*)`).
   - `mcp.CursorTicketStore` (bounded-LRU `2048` entries, `30s` TTL) in `internal/mcp/executor.go` enforces atomic single-use fail-closed ticket consumption **only** when `WithSidecarTokenAuth(ctx)` is active (`X-Sidecar-Token` verified by `isSidecarHeaderAuth`) and `_caller_exec_token` / `_caller_sig` / `_caller_conv_id` are absent. Replays, expired tickets, forged signatures, mismatched tool/args, and non-sidecar requests all fail closed.
3. **Spawned Cursor Workers & Verifiers (`POST /mcp`):** Authenticate directly to `http://127.0.0.1:<port>/mcp` using per-worker `CURSOR_CONFIG_DIR/mcp.json` with `Authorization: Bearer ${env:NECTERE_EXEC_TOKEN}` (`nexexec1.*` from `Manager.LookupExecTokenByConv`, persisted with `ConversationID` before turn dispatch).
4. **Zero-Token Style #3 Executable Agents (`bin/nectere-exec` & role binaries):** Resolved via `Config.AgentsDir` (`cursor/agents/<slug>/agent.json`) and authenticated with `Authorization: Bearer nexexec1.*` / `X-Nectere-Exec-Token`.

### Tri-Format Lifecycle Hooks (`cmd/nectere-hook/{main.go,codex.go,cursor.go}`)
```bash
./bin/nectere-hook [--format=auto|antigravity|codex|cursor] <event>
```
- `--format=auto` (or `NECTERE_HOOK_FORMAT`) inspects Cursor stdin fields (`workspace_roots`, `generation_id`, `loop_count`, `tool_output`, `cursor_version`) and unique Cursor `hook_event_name` values ahead of Codex and Antigravity.
- `cmd/nectere-hook/main.go` supports `RegisterHostAlias` / `RegisterHostAliases` and loads optional `host_aliases` from `NECTERE_MODEL_PROFILE_FILE` using pure stdlib JSON decoding so `cmd/nectere-hook` keeps zero external/swarm link dependencies.
- `cursor/hooks/hooks.json` uses flat `version: 1` syntax across all 8 camelCase events (`cmd/nectere-hook` also accepts kebab-case and `afterMCPExecution` no-ops):
  - `sessionStart`: `<5ms` fast-path `{}` for non-enrolled sessions; otherwise injects `additional_context` via `/api/hooks/session-start`.
  - `beforeSubmitPrompt`: returns `{"continue": true}`.
  - `preToolUse` (wildcard): stamps `updated_input`, registers `POST /api/hooks/cursor-pre-tool` ticket, drains queued file-edit advisories and `/api/hooks/pre-invocation` board deltas into `additional_context`, and exits **`2`** with `{"permission":"deny","user_message":...,"agent_message":...}` on policy denial.
  - `beforeMCPExecution` (`matcher: ".*nectere.*|.*nex_.*"`): performs policy enforcement and ticket registration; exits **`2`** on denial.
  - `postToolUse` (`matcher: "Write|Edit|StrReplace|MultiEdit|Delete|Shell|Bash|apply_patch|MCP:.*|.*nectere.*|.*nex_.*"`): deduplicates by `tool_use_id`, calls `/api/hooks/post-tool-use`, appends advisories via `updated_mcp_tool_output` for MCP tools, or queues them atomically in `cursor_hook_state` for non-MCP tools.
  - `afterFileEdit`: records file edits and queues advisories atomically.
  - `postToolUseFailure` (`matcher: "MCP:.*|.*nectere.*|.*nex_.*"`): drains queued advisories and unread deltas into `additional_context`.
  - `stop`: emits `followup_message` gated on `status == "completed" && loop_count < 5` and activeconv enrollment.

---

## 5. Portable SEP-1865 MCP Apps & Standalone Browser Dashboard

- **Portable SEP-1865 MCP App Cards (`internal/mcp/{mcp_apps.go,tools.go,assets/base.{js,css}}`):**
  - Inline HTML cards (`ui://nectere/swarm-card.html`, `mesh-card.html`, `proof-card.html`, each `< 100 KiB`) embed zero-egress CSP (`_meta.ui.csp` and `openai/widgetCSP` with empty `connectDomains`/`resourceDomains`), `openai/outputTemplate`, `openai/widgetAccessible: true`, and `openai/widgetPrefersBorder: true`.
  - `base.js` / `base.css` gate `[data-act="open-board"]` visibility via host capabilities (re-syncing `su()` on every local `sr()` re-render), strip Antigravity `_meta` on non-Antigravity `ui/update-model-context` with `ui/message` / `window.openai.sendFollowUpMessage` fallback, clamp to `containerDimensions.maxHeight || 800`, and bind `safeAreaInsets` (`--sa-{top,right,bottom,left}`).
- **Driver Inspection & Browser Viewer (`internal/server/{transcript_routes.go,assets/}`):**
  - `GET /api/driver` returns active `harness.Meta`; `GET /api/transcripts/{conv_id}` serves live or `Swarms.ReadArchivedTranscript` fallback items.
  - When `window.sidecar.isHosted === false` (or `supports_aux_pane === false`), `02_api.js` renders an in-browser transcript modal, emits `cursor://file/<path>` deep links when `driver == "cursor"` (`vscode://file/` otherwise), copies follow-up prompts via `handoffToChat`, and hydrates workspace paths from `activeSwarm.workspace_uris` and `/api/workspaces`.

---

## 6. Cursor Model Routing, Cross-Family Verification & Comlink v3 Interop

### Multi-Vendor Model & Cost-Tier Routing (`internal/swarm/host_models.go`, `cost.go`)
- **Catalog Detection & Gating:** `IsCursorModelID` and `IsCursorModelCatalog(models, profile)` recognize `composer-*`, `claude-*`, and `gemini-*` models. Gate sites pass `ModelProfile` (`"cursor"` vs `"codex"`), ensuring `gpt-*`-only or `"auto"`-only enterprise Cursor catalogs route via Cursor rather than Codex while preserving the declarative `ModelProfile` seam (`internal/swarm/modelprofile`).
- **Escalation Ladder & Cascades:** `DefaultCursorEscalationLadder` (`["composer-2-fast", "gemini-3-flash", "claude-4.6-sonnet", "claude-4.6-opus-max"]`), `InferCursorModelRank`, `InferCursorCheckpoint`, and `CursorModelRoleTag` map `trivial` / `standard` / `complex` / `critical` tiers onto Cursor models; `resolveCursorCascade` prefers concrete catalog models over virtual `"auto"` (`cursor_auto_fallback` only if no concrete models are eligible), and `selectNextCursorVerticalRung` / `selectNextCursorAnnealRung` drive upward escalation and top-down annealing.

### Cross-Family Verification & Comlink v3 `HostKinds` (`engine.go`, `lineage.go`, `internal/comlinkbridge/`)
- **Multi-Vendor Native Cross-Family:** `inferModelFamily` classifies `"composer"` and exact `"auto"` cleanly; `cross_family` witness selection excludes virtual `"auto"` and checks `["anthropic", "google", "openai", "composer", "other"]`. Single-family verifier reserve exemption generalizes to `len(liveEnabledByFamily) > 1` (excluding `"auto"`).
- **Comlink v3 `HostKinds` & `Capabilities`:** `HostCapacity` and `FederationPeerInfo` carry additive `HostKinds []string` (alongside `ComlinkAgreementV3`), while `ListFederationPeers` and `SelectBestRemotePeer` support zero-alloc `PreferredHostKind`, `RequiredHostKind`, and `RequiredCapabilities` filtering.

---

## 7. Cursor Plugin Bundle (`cursor/`), `cmd/cursor-gen`, `cmd/plugin-gen`, & POSIX `Makefile` Packaging

The `cursor/` directory packages Nectere as a self-contained Cursor plugin generated deterministically from `agents/`, `skills/nectere/`, `rules/nectere-routing.md`, `assets/logo.svg`, `plugin.json`, and `.runtime_version` via `cmd/cursor-gen` (or profile-driven via `cmd/plugin-gen --target=cursor`):

```text
cursor/
├── .cursor-plugin/plugin.json      # name: "cursor-nectere", author object, relative ./ fields
├── .mcp.json                       # Stdio ${CURSOR_PLUGIN_ROOT}/bin/nectere-mcp (NECTERE_HOST=cursor)
├── hooks/hooks.json                # Flat v1 hooks across all 8 events -> nectere-hook --format=cursor
├── rules/nectere-routing.mdc       # Cursor routing rule (alwaysApply: false)
├── assets/logo.svg                 # Copied plugin logo
├── skills/nectere/
│   ├── SKILL.md                    # Cursor-adapted /nectere playbook
│   └── references/*.md             # 3 Cursor-adapted deep reference guides
└── agents/
    ├── *.md                        # LLM subagents (5-key YAML frontmatter; fast / inherit; RO / RW)
    └── <exec-agent>/agent.json     # Style #3 zero-token command_spec manifests
```

### Regenerating, Verifying & Packaging
```bash
# Regenerate cursor/ deterministically (and verify byte-for-byte sync without modifying files)
go run ./cmd/cursor-gen
make cursor-check                   # runs: go run ./cmd/cursor-gen -check

# Or render a ModelProfile-customized Cursor plugin bundle via cmd/plugin-gen
go run ./cmd/plugin-gen --target=cursor --profile=/path/to/profile.json --out=/tmp/cursor-bundle

# Package Cursor tarball under dist/
make dist-cursor TARGET_OS=linux TARGET_ARCH=amd64
make dist-cursor TARGET_OS=darwin TARGET_ARCH=arm64

# Build & install locally to $CURSOR_CONFIG_DIR/plugins/local/cursor-nectere (or ~/.cursor/plugins/local/cursor-nectere)
make install-cursor
```

### Cursor IDE / CLI Installation Checklist
1. Run `make install-cursor` (or extract the `make dist-cursor` tarball into `~/.cursor/plugins/local/cursor-nectere` or `$CURSOR_CONFIG_DIR/plugins/local/cursor-nectere`) so `bin/dag-runner`, `bin/dag-ctl`, `bin/nectere-mcp`, `bin/nectere-hook`, `bin/nectere-exec`, and the Style #3 exec binaries sit alongside `.cursor-plugin/`, `.mcp.json`, `hooks/`, `rules/`, `skills/`, `agents/`, and `assets/`.
2. Enable **Nectere** (`cursor-nectere`) in Cursor Plugins / MCP settings so `${CURSOR_PLUGIN_ROOT}/bin/nectere-mcp` and `hooks/hooks.json` load.
3. Verify headless Cursor CLI (`agent --version` or `NECTERE_CURSOR_BIN=/path/to/agent`) is executable if spawning worker sub-agents via `internal/harness/cursor`.
4. Verify daemon health and driver metadata:
   ```bash
   bin/dag-ctl daemon start --host cursor
   bin/dag-ctl daemon status --host cursor --json
   bin/dag-ctl daemon url --host cursor
   ```
