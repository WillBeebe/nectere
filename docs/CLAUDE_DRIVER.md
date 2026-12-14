# Nectere Multi-Host Driver Architecture & Claude Plugin Guide

Ask Claude to run a [small swarm](../README.md#your-first-swarm). Open the dashboard from the swarm card and select a worker to see how it reached its answer. In Claude Code CLI, `bin/dag-ctl daemon url --host claude` gives you the dashboard link.

![Describe a goal in Claude chat, open the swarm board to follow each task, then select a worker to read its transcript.](images/plugin.svg)

## How the Claude plugin works

Nectere supports running interactive **Nexum v3.1.0** multi-agent swarms across **Antigravity** (`HostAntigravity`), **OpenAI Codex** (`HostCodex`), **Cursor IDE / CLI** (`HostCursor`), **Claude** (`HostClaude` — `nectere-tui` live terminal client, Claude Code CLI, Claude Desktop Code tab + `.mcpb` binary bundle + `claude_desktop_config.json`, Claude Code VS Code, `claude.ai` Web via `nectere-relay`, and root `.claude-plugin/marketplace.json`), and **OpenCode** (`HostOpenCode`) using a unified Go driver abstraction (`internal/harness`), a self-managed local daemon (`internal/daemon` + `dag-ctl daemon`), **Streamable HTTP MCP** (`/mcp`) with member-scoped `execauth` bearer identity and HMAC `X-Nectere-Conv-*` headers, single-use `args_sha256` hook ticket fallback (`POST /api/hooks/pre-tool-ticket`), portable **SEP-1865 MCP Apps** (`ui://`) + standalone browser transcript/deep-link viewer, multi-format lifecycle hooks (`cmd/nectere-hook --format=claude`), `haiku`/`sonnet`/`opus` model tier routing, Comlink v3 `HostKinds` federation interop, and a generated **Claude Plugin** bundle under `claude/` indexed by `.claude-plugin/marketplace.json` (`source: "./claude"`).

---

## Visual Surface Matrix

| Surface | Inline `ui://` MCP Apps | Display Modes & Dashboard Links | Lifecycle Hooks & MCP Transport |
| --- | --- | --- | --- |
| **Claude Desktop** (Chat + Code tab + `.mcpb` / `claude_desktop_config.json` on macOS, Linux, Windows) | Renders SEP-1865 inline `ui://` iframes (`ui://nectere/swarm-card.html`, `mesh-card.html`, `proof-card.html`) + flat `ui/resourceUri` alias | `pip` / `fullscreen` modes + tokenless `_meta.dashboard_url` link to standalone browser dashboard | `.mcpb` binary bundle (`manifest_version: "0.3"`) or `claude_desktop_config.json` stdio `bin/nectere-mcp`; Code tab loads `claude/hooks/hooks.json` |
| **Claude Code VS Code** | Renders SEP-1865 inline `ui://` iframes + flat `ui/resourceUri` alias | `pip` / `fullscreen` modes + tokenless `_meta.dashboard_url` link | `claude/.mcp.json` stdio `${CLAUDE_PLUGIN_ROOT}/bin/nectere-mcp` + `claude/hooks/hooks.json` |
| **Claude Code CLI (`nectere-tui` & stock `claude`)** | `nectere-tui`: live 60/40 split Chat + 4-tab Swarm/Board/Mesh/Proofs TUI panes + idle push-wake; stock `claude`: structured text fallback | `nectere-tui` `/url` + live inspector panes; standalone browser dashboard URL via `dag-ctl daemon url --host claude` | `nectere-tui`: bidirectional `stream-json` + Streamable HTTP `/mcp` (`X-Nectere-Conv-ID`/`Sig`) + `GET /api/sessions/{conv_id}/wakes`; stock `claude`: stdio `bin/nectere-mcp` + `claude/hooks/hooks.json` |
| **`claude.ai` Web (`nectere-relay`)** | Renders inline SEP-1865 `ui://` cards (`swarm-card.html`, `mesh-card.html`, `proof-card.html`) | `pip` / `fullscreen` modes + inline card rendering (`nex_dashboard_link` hard-blocked on relay) | `nectere-relay` HTTPS Streamable HTTP `POST\|GET\|DELETE /mcp` (and `/peers/{peer}/mcp`) + OAuth 2.1 / PKCE `S256` + RFC 9728 PRM + `OpMemberWake` SSE; see [`docs/RELAY.md`](RELAY.md) |

---

## 1. Multi-Host Runtime Driver & Host Resolution (`internal/harness`)

`internal/harness` defines the host-agnostic runtime interface (`Driver`) and factory registry consumed by the Nectere engine, coordinator, server, MCP executor, and Comlink bridge:

- **Driver, Capabilities & Config (`internal/harness/driver.go`):**
  - `Driver` embeds `lsclient.API` and adds `DriverMeta() Meta` and `Close() error`.
  - `Capabilities` declares runtime support flags (`SupportsAuxPane`, `SupportsProactiveQuota`, `SupportsStreamableHTTPMCP`, `SupportsThreadFork`, `SupportsTranscriptRead`, `CrossFamilyNative`, `ModelProfile`).
  - `TranscriptProvider` (`GetTranscript`) and `TailTranscriptProvider` (`GetTranscriptTail`) expose normalized `Transcript` items, backed by `ParseTranscriptJSONL` and bounded reverse tail-scanning (`ReadTranscriptTailFile`).
  - `Config` includes `Host`, `PluginRoot`, `DataDir`, `AgentsDir`, `ClaudeBin`, `ClaudeArgs`, `ApprovalPolicy`, `MCPURL`, `ExtraEnv`, `AgentPromptResolver`, `ExecTokenResolver`, `LSClient`, and `AuthToken`.
- **Host Resolution (`internal/harness/registry.go`):**
  - `Register(name, factory)`, `Registered()`, `ResolveHost(explicit)`, and `Open(ctx, cfg)`.
  - `NormalizeHost` maps `"claude"` / `"claude-code"` / `"claude-cli"` -> `"claude"` (`HostClaude`), alongside `"antigravity"` (`"agy"`), `"codex"` (`"openai-codex"`), `"cursor"` (`"cursor-cli"` / `"cursor-agent"`), `"opencode"` (`"opencode-cli"`), and `"auto"` (`""` / `"default"`).
  - `ResolveHost` precedence checks:
    1. Explicit host override (`--host` / `Config.Host`).
    2. `NECTERE_HOST`.
    3. Antigravity env markers (`ANTIGRAVITY_*`).
    4. Codex env markers (`CODEX_*`).
    5. Cursor env markers (`CURSOR_*`, `TERM_PROGRAM=cursor`).
    6. Claude env markers (`CLAUDECODE`, `CLAUDE_CODE_ENTRYPOINT`, `CLAUDE_CONFIG_DIR`, `CLAUDE_PLUGIN_ROOT`, `CLAUDE_PLUGIN_DATA`, `CLAUDE_CODE_SESSION_ID`; bare `ANTHROPIC_API_KEY` is **never** matched so standalone API keys do not misroute other hosts).
    7. OpenCode env markers (`OPENCODE`, `OPENCODE_CONFIG`, `OPENCODE_CONFIG_DIR`, `OPENCODE_CONFIG_CONTENT`, `OPENCODE_CLIENT`, `OPENCODE_SERVER_URL`, `OPENCODE_BIN_PATH`).
    8. Fallback default `antigravity`.

---

## 2. Claude Driver & Worker Subprocess Architecture (`internal/harness/claude`)

`internal/harness/claude` implements the `HostClaude` (`"claude"`) driver for headless `claude -p` worker and verifier subprocesses:

- **Driver Capabilities & Thread Forking:**
  - Advertises `ModelProfile: "claude"`, `CrossFamilyNative: false`, and `SupportsThreadFork: true`.
  - Supports native session forking via `claude -p --resume <session_id> --fork-session` (used by `kv-prefix-primer` when `role: "worker"`; `RoleVerifier` `fork_from` calls remain strictly banned).
- **Per-Worker Isolated MCP & Hook Config (`0700` `<DataDir>/claude-workers/<slug>/`):**
  - Before dispatching a worker turn, the driver stages a `0700` per-worker directory `<DataDir>/claude-workers/<slug>/` containing:
    - `0600` `mcp.json` pointing to `MCPURL` (`http://127.0.0.1:<port>/mcp`) with `"Authorization": "Bearer ${NECTERE_EXEC_TOKEN}"` (never writing raw `nexexec1.*` tokens to disk).
    - `0600` `settings.json` containing `{"disableAllHooks":true}` so spawned workers do not re-enter interactive Claude hooks.
  - Passes `--strict-mcp-config` targeting the per-worker `mcp.json` so workers connect only to the scoped Nectere Streamable HTTP MCP endpoint.
- **Process Hygiene & Permission Modes:**
  - Strips outer Claude session variables (`CLAUDECODE`, `CLAUDE_CODE_ENTRYPOINT`, `CLAUDE_CODE_SSE_PORT`, `CLAUDE_CODE_SESSION_ID`) from the child environment and injects `NECTERE_EXEC_TOKEN` and `NECTERE_WORKER_BEARER=1` in child env only.
  - Default `yolo` worker policy maps to `--permission-mode bypassPermissions` (overridable via `NECTERE_CLAUDE_APPROVAL_POLICY=auto|acceptEdits|dontAsk|plan`).
  - Read-only verifiers always run with `--permission-mode plan --disallowedTools Edit,Write,NotebookEdit` (matching read-only `claude/agents/*.md` subagent frontmatter).
- **Runner Environment Variables:**
  - `NECTERE_CLAUDE_BIN`: path/binary override for the `claude` CLI executable.
  - `NECTERE_CLAUDE_APPROVAL_POLICY`: worker approval policy override (`auto` | `acceptEdits` | `dontAsk` | `plan`).
  - `NECTERE_CLAUDE_EFFORT`: reasoning effort override for Claude workers.
- **Supported Provider Auth:**
  - Works with Anthropic API keys (`ANTHROPIC_API_KEY`), Claude Pro/Max subscription login, Amazon Bedrock, and Google Cloud Vertex AI configured in the host `claude` environment.

---

## 3. Self-Managed Daemon Lifecycle (`internal/daemon` & `dag-ctl daemon`)

Standalone Claude sessions manage `dag-runner` via the flock-guarded daemon API (`internal/daemon/daemon.go`) exposed by `cmd/dag-ctl/daemon.go` and `cmd/nectere-mcp/main.go`:

- **CLI Commands (`cmd/dag-ctl/daemon.go`):**
  ```bash
  dag-ctl daemon start  [--host auto|antigravity|codex|cursor|claude|opencode] [--data-dir DIR] [--port N] [--timeout 15s] [--json]
  dag-ctl daemon ensure [--host auto|antigravity|codex|cursor|claude|opencode] [--json]
  dag-ctl daemon status [--host auto|antigravity|codex|cursor|claude|opencode] [--swarm ID] [--json]
  dag-ctl daemon stop   [--host auto|antigravity|codex|cursor|claude|opencode] [--timeout 5s] [--json]
  dag-ctl daemon url    [--host auto|antigravity|codex|cursor|claude|opencode] [--ensure] [--swarm ID] [--json]
  ```
- **Data & Plugin Root Discovery (`internal/activeconv/meta.go`, `internal/daemon/daemon.go`):**
  - Claude data directory priority:
    1. Explicit `Options.DataDir` / `NECTERE_DATA_DIR` (or `NECTERE_RUNTIME_FILE` / `ANTIGRAVITY_DAG_RUNTIME_FILE` for runtime lookup).
    2. `CLAUDE_PLUGIN_DATA`.
    3. `$CLAUDE_CONFIG_DIR/plugin_data/claude-nectere`.
    4. `DefaultClaudeDataDir(home)` (`~/.claude/plugin_data/claude-nectere`).
  - `inferPluginRoot` checks `PLUGIN_ROOT` and `CLAUDE_PLUGIN_ROOT` (alongside sibling markers), as well as `.claude-plugin/plugin.json` and `claude/.claude-plugin/plugin.json`.
  - `claude/.mcp.json` launches `${CLAUDE_PLUGIN_ROOT}/bin/nectere-mcp` with `NECTERE_AUTO_DAEMON=1`, `NECTERE_HOST=claude`, and `PLUGIN_ROOT=${CLAUDE_PLUGIN_ROOT}` (`cmd/nectere-mcp/main.go` prioritizes `CLAUDE_PLUGIN_ROOT` and falls back to `CLAUDE_PLUGIN_DATA` when `NECTERE_DATA_DIR` is unset).
  - `internal/daemon/daemon.go` (`buildDaemonEnv`) strips `CLAUDECODE`, `CLAUDE_CODE_ENTRYPOINT`, `CLAUDE_CODE_SSE_PORT`, and `CLAUDE_CODE_SESSION_ID` when spawning `dag-runner` so a standalone daemon never inherits interactive session locks.

---

## 4. Streamable HTTP MCP (`/mcp`), `execauth`, Claude Hooks & Single-Use Tickets

### Interactive & Spawned MCP Authentication
1. **Interactive Claude Sessions (`claude/.mcp.json`, `.mcpb`, `claude_desktop_config.json`):** Connect over stdio to `bin/nectere-mcp`, which advertises SEP-1865 `capabilities.extensions["io.modelcontextprotocol/ui"] = {"mimeTypes": ["text/html;profile=mcp-app"]}` and bridges `tools/call` requests to `dag-runner` with `X-Sidecar-Token`.
2. **Single-Use `args_sha256` Ticket Fallback (`POST /api/hooks/pre-tool-ticket`):**
   - `cmd/nectere-hook/claude.go` signs `_caller_conv_id`, `_caller_step_idx`, and `_caller_sig` into `PreToolUse.hookSpecificOutput.updatedInput` *and* posts a single-use ticket over `X-Sidecar-Token` to `POST /api/hooks/pre-tool-ticket` (alias of `/api/hooks/cursor-pre-tool`) containing `{conversation_id, root_conversation_id, tool_name, args_sha256, alt_args_sha256, tool_use_id, mcp_server_name, hook_event_name, workspace_paths}`.
   - `internal/mcp/executor.go` (`CursorTicketStore`: bounded LRU `2048` entries, `30s` TTL) consumes the ticket atomically and fail-closed on sidecar-authenticated requests if `updatedInput` keys are stripped or reshaped.
3. **Spawned Claude Workers & Verifiers (`POST|GET|DELETE /mcp`):** Authenticate directly over Streamable HTTP MCP using per-worker `mcp.json` with `"Authorization": "Bearer ${NECTERE_EXEC_TOKEN}"` (`nexexec1.*`).
4. **Zero-Token Style #3 Executable Agents (`bin/nectere-exec`):** Resolved via `claude/agents/<slug>/agent.json` (`10` pure Style #3 manifests + `11` `EXEC_ROLES` symlinks) and authenticated via `Authorization: Bearer nexexec1.*` / `X-Nectere-Exec-Token`.

### Multi-Format Lifecycle Hooks (`cmd/nectere-hook/claude.go`, `claude/hooks/hooks.json`)
```bash
./bin/nectere-hook [--format=auto|antigravity|codex|cursor|claude|opencode] <Event>
```
- **Worker Bypass & Zero `net/http` Fast Path:**
  - When `NECTERE_WORKER_BEARER=1` is set (spawned workers), `handleClaudeHook` immediately returns `{}` with exit code `0` and zero sidecar traffic.
  - Non-enrolled sessions exit in `<5ms` via O(1) `activeconv` disk checks (`net.DialTimeout` HTTP/1.0 loopback only when needed; zero `net/http` link dependency).
- **Format Disambiguation & Tool Normalization (`cmd/nectere-hook/main.go`, `claude.go`):**
  - Accepts `--format=claude` / `claude-code` / `claude-cli` (or `NECTERE_HOOK_FORMAT`). In `--format=auto`, checks `CLAUDE_PROJECT_DIR` and `CLAUDE*` markers (never bare `ANTHROPIC_API_KEY`); explicit Cursor strong keys (`workspace_roots`, `generation_id`, `loop_count`, `tool_output`, `cursor_version`) still win if present so shared events like `PostToolUseFailure` never collide.
  - Normalizes `mcp__plugin_claude-nectere_nectere__nex_*` (plus `mcp__nectere__*`, `nectere_nex_*`, `claude-nectere_nex_*`, and `call_mcp_tool`) to canonical `nex_*` names before HMAC signing and ticket registration.
- **6 Nested Hook Events (`claude/hooks/hooks.json`):**
  - `SessionStart`: injects `hookSpecificOutput` (`hookEventName: "SessionStart"`, `additionalContext`) from `/api/hooks/session-start`.
  - `UserPromptSubmit`: injects unread board deltas / pending actions from `/api/hooks/pre-invocation` into `hookSpecificOutput.additionalContext`.
  - `PreToolUse` (single `matcher: "mcp__.*nectere.*|.*nex_.*"` entry — intentionally single-entry to avoid Claude Code's multi-hook `updatedInput` clobbering quirk): stamps HMAC `_caller_*` fields, `workspace_uris`, and trusted `_caller_root_conv_id` (clearing spoofed values) in `updatedInput`, registers the `POST /api/hooks/pre-tool-ticket` ticket, drains queued file-edit advisories into `additionalContext`, and returns `permissionDecision: "allow"` or `"deny"` (`permissionDecisionReason`).
  - `PostToolUse` (`matcher: "Write|Edit|MultiEdit|NotebookEdit|Bash|mcp__.*nectere.*|.*nex_.*"`): forwards workspace edits to `/api/hooks/post-tool-use`, drains queued advisories, and returns `additionalContext` only (leaving MCP tool output and MCP App UI intact).
  - `PostToolUseFailure` (`matcher: "mcp__.*nectere.*|.*nex_.*"`): drains queued advisories and `/api/hooks/pre-invocation` deltas into `additionalContext`.
  - `Stop`: guards on `stop_hook_active` / `ContinuationActive` and `activeconv` enrollment, calls `/api/hooks/stop`, and returns `{"decision": "block", "reason": "..."}` while leases or unvoted Accords remain open.

---

## 5. Portable SEP-1865 MCP Apps & Standalone Browser Dashboard

- **SEP-1865 Inline Cards (`internal/mcp/{mcp_apps.go,tools.go,assets/base.js}`):**
  - `ui://nectere/swarm-card.html`, `ui://nectere/mesh-card.html`, and `ui://nectere/proof-card.html` (`< 100 KiB` each, `text/html;profile=mcp-app`, zero-egress CSP) expose both `_meta.ui.resourceUri` and flat `ui/resourceUri` / `openai/outputTemplate` metadata.
  - Claude Desktop and Claude Code VS Code render inline `ui://` iframes with `pip` / `fullscreen` display modes and tokenless `_meta.dashboard_url` links (`base.js` `ui/open-link` / `openExternal`); Claude Code CLI renders structured text plus the browser dashboard URL.
- **Standalone Browser Dashboard & Transcript Viewer (`internal/server/{transcript_routes.go,assets/}`):**
  - `dag-ctl daemon url --host claude` prints `http://127.0.0.1:<port>/?token=<token>[&swarm=<swarm_id>]`.
  - `GET /api/driver` exposes active `harness.Meta`, and `GET /api/transcripts/{conv_id}` powers the in-browser transcript modal (`02_api.js`).

---

## 6. Interactive Terminal Client (`nectere-tui` — `claude/tui/`)

`bin/nectere-tui` provides a dedicated Bubble Tea terminal UI for Claude Code CLI with live Swarm/Board/Mesh/Proofs inspector panes and real-time coordinator idle push-wakes:

- **Isolated Nested Go Module (`claude/tui/go.mod`):**
  - `github.com/WillBeebe/nectere/claude/tui` lives in its own nested Go module (`claude/tui/go.mod`) containing `github.com/charmbracelet/bubbletea`, `bubbles`, and `lipgloss`.
  - Keeping UI dependencies inside `claude/tui/` ensures the root `github.com/WillBeebe/nectere` module (`go.mod` / `go.sum`) stays pure with **zero** Charmbracelet dependencies in `dag-runner` or `nectere-relay`.
- **Bidirectional `stream-json` Subprocess (`claude/tui/internal/claudebidi`):**
  - Spawns `claude -p --input-format stream-json --output-format stream-json --verbose --include-partial-messages --permission-prompt-tool stdio`.
  - Strips outer Claude/Antigravity session environment variables, stages a `0700` per-session MCP/settings config directory pointing to `dag-runner`'s Streamable HTTP `/mcp` endpoint (`X-Sidecar-Token` + `X-Nectere-Conv-ID` / HMAC `X-Nectere-Conv-Sig`), handles interactive `can_use_tool` permission modals, and supports live `set_model`, `set_permission_mode`, and interrupt control requests.
- **Live Split Panes & Idle Push-Wake Delivery (`claude/tui/internal/tui`, `internal/server/interactive_wakes.go`):**
  - Discovers or starts the daemon via `dag-ctl daemon ensure --host claude --json` (or reads `runtime.json` directly with `--no-daemon`) over a loopback-only HTTP transport (`Proxy: nil`).
  - Subscribes to dual SSE streams: `/api/events` (swarm/board/mesh/proof updates) and `/api/sessions/{conv_id}/wakes` (ordered coordinator `wake` and `cancel` frames acknowledged via `POST /api/sessions/{conv_id}/wakes/{id}/ack`).
  - When idle, incoming coordinator wakes are automatically injected as prompts into the live Claude session (or queued while a turn is busy); `--no-wake` / `/wakes off` switches wakes to toast-only notifications with `/wakes flush` for manual drain.
  - Renders a `60/40` split **Claude Chat + 4-tab Inspector** (`1:Swarm`, `2:Board`, `3:Mesh`, `4:Proofs`) at `>= 110` terminal columns (falling back to single-pane `Ctrl+B` toggle below `110` cols), interactive Swarm controls (`h` hold, `r` resume, `s` skip, `x` cancel, `k` kill, `f` finish, `a` attention modal, `v` verify proofs, `Enter`/`t` transcript), slash commands (`/swarm`, `/model`, `/effort`, `/mode`, `/interrupt`, `/board`, `/mesh`, `/proofs`, `/wakes`, `/url`, `/clear`, `/quit`, `/help`), and a Stop-guard exit modal when open task leases or unvoted Accords remain.
- **Build & Packaging:**
  - `make build-tui` builds `claude/tui` with `CGO_ENABLED=0` -> `bin/nectere-tui`.
  - `make dist-claude` and `make install-claude` automatically cross-compile and bundle `bin/nectere-tui` into `claude-nectere-<os>-<arch>.tar.gz` (`make dist-claude-mcpb` leaves `.mcpb` desktop extension packaging unchanged).

---

## 7. Claude Model Tiering & Comlink v3 Recipes

### Model Profile & Escalation Ladder (`internal/swarm/host_models.go`)
- **Profile:** `ModelProfile: "claude"`, `CrossFamilyNative: false`, `SupportsThreadFork: true`.
- **Default Ladder (`DefaultClaudeEscalationLadder`):** `["haiku", "sonnet", "opus"]`:
  - `trivial`: `haiku` (`micro-shard-scout`, `context-compactor-reducer`, `effort: low`, `permissionMode: plan`).
  - `standard`: `sonnet` (`effort: medium`).
  - `complex`: `opus` (`effort: medium`, stepped down via Reversible Annealing / `auto_depth_decay` at `depth >= 3`).
  - `critical`: `opus` (`effort: high`).

### Comlink v3 Cross-Host "Opus plans -> Antigravity codes" Recipes
Because Claude's local catalog is single-family (`CrossFamilyNative: false`), standalone Claude verifies across distinct Claude checkpoints (`InferClaudeCheckpoint`), while Comlink v3 (`preferred_host_kind` / `required_host_kind` on `nex_worker_spawn` and `nex_federation_peers`, backed by `HostKinds` in `internal/comlinkbridge`) pairs Claude Opus planning with Antigravity / OpenCode / Codex coding and cross-family verification (see `claude/skills/nectere/SKILL.md` and `claude/skills/nectere/references/routing-and-cascades.md`):

- **Recipe 1 — Claude-Anchored ("Opus plans, Antigravity codes"):**
  ```json
  nex_swarm_init(title="Claude Opus + Antigravity Swarm", auto_settle=true, auto_dispatch=true, default_witness_strategy="cross_family", default_witness_count=2)
  nex_worker_spawn(pools=[
    {"name": "ver-claude", "role": "verifier", "model": "opus", "n": 1, "start_parked": true, "preferred_host_kind": "claude"},
    {"name": "ver-antigravity", "role": "verifier", "model": "auto", "n": 1, "start_parked": true, "transport": "auto", "comlink_peer": "auto", "required_host_kind": "antigravity"},
    {"name": "planner", "role": "planner", "agent": "accord-stage-architect", "model": "opus", "n": 1, "task_prefix": "t0_", "required_host_kind": "claude"},
    {"name": "coders", "role": "worker", "model": "auto", "n": 2, "task_prefix": "t1_|t2_", "transport": "auto", "comlink_peer": "auto", "preferred_host_kind": "antigravity"}
  ])
  ```
- **Recipe 2 — Antigravity-Anchored ("Antigravity codes, Claude Opus plans"):**
  ```json
  nex_worker_spawn(pools=[
    {"name": "ver-claude", "role": "verifier", "model": "sonnet", "n": 1, "start_parked": true, "transport": "auto", "comlink_peer": "auto", "required_host_kind": "claude"},
    {"name": "ver-antigravity", "role": "verifier", "model": "auto", "n": 1, "start_parked": true, "preferred_host_kind": "antigravity"},
    {"name": "opus-leads", "role": "worker", "agent": "red-team-auditor", "model": "opus", "n": 1, "task_prefix": "t0_|t2_", "transport": "auto", "comlink_peer": "auto", "required_host_kind": "claude"},
    {"name": "coders", "role": "worker", "model": "auto", "n": 2, "task_prefix": "t1_", "preferred_host_kind": "antigravity"}
  ])
  ```

---

## 8. Claude Plugin Bundle (`claude/`), Marketplace, `cmd/claude-gen`, & `Makefile` Packaging

`cmd/claude-gen` deterministically generates the `52` plugin files under `claude/` (alongside the standalone nested `claude/tui/` Go module) plus root `.claude-plugin/marketplace.json` (`source: "./claude"`):

```text
.claude-plugin/
└── marketplace.json                     # Marketplace index ("nectere" -> claude-nectere @ ./claude)
claude/
├── .claude-plugin/plugin.json           # name: "claude-nectere", relative ./skills/, ./agents/, ./hooks/, ./.mcp.json
├── .mcp.json                            # Stdio ${CLAUDE_PLUGIN_ROOT}/bin/nectere-mcp (NECTERE_HOST=claude, NECTERE_AUTO_DAEMON=1)
├── claude_desktop_config.example.json   # Claude Desktop MCP snippet (absolute bin/nectere-mcp + PLUGIN_ROOT)
├── mcpb/manifest.json                   # .mcpb v0.3 binary manifest (entry_point: bin/nectere-mcp, win32 override)
├── hooks/hooks.json                     # Nested hooks across 6 events -> nectere-hook --format=claude
├── assets/logo.svg                      # Copied plugin logo
├── skills/nectere/
│   ├── SKILL.md                         # Claude-adapted /nectere playbook
│   └── references/*.md                  # 3 Claude-adapted reference guides
└── agents/
    ├── *.md                             # 32 LLM subagents (2 haiku / 30 inherit; 24 plan+disallowedTools / 8 RW)
    └── <exec-agent>/agent.json          # 10 Style #3 zero-token command_spec manifests
```

### Regenerating, Verifying & Packaging
```bash
# Regenerate claude/ and .claude-plugin/marketplace.json (and check byte-for-byte sync)
go run ./cmd/claude-gen
make claude-check                        # runs: go run ./cmd/claude-gen -check

# Package Claude plugin tarballs (core static binaries + bin/nectere-tui + 11 EXEC_ROLES symlinks + manifests)
make dist-claude TARGET_OS=linux TARGET_ARCH=amd64
make dist-claude TARGET_OS=darwin TARGET_ARCH=arm64

# Build standalone TUI or HTTPS OAuth relay binaries and relay tarball
make build-tui
make build-relay
make dist-relay TARGET_OS=linux TARGET_ARCH=amd64

# Package Claude Desktop .mcpb ZIP bundle (unchanged; POSIX 0755 bin/* + 0o120777 symlinks; .exe + win32 manifest validation on TARGET_OS=windows)
make dist-claude-mcpb TARGET_OS=linux TARGET_ARCH=amd64
make dist-claude-mcpb TARGET_OS=darwin TARGET_ARCH=arm64

# Build & install locally to $CLAUDE_CONFIG_DIR/plugins/local/claude-nectere (or ~/.claude/plugins/local/claude-nectere)
make install-claude
```

### Installation Checklists

#### Claude Code CLI / VS Code & Marketplace
1. Run `make install-claude` (or extract a `make dist-claude` tarball into `~/.claude/plugins/local/claude-nectere` or `$CLAUDE_CONFIG_DIR/plugins/local/claude-nectere`) so `bin/{dag-runner,dag-ctl,nectere-mcp,nectere-hook,nectere-exec,nectere-tui}` and all other bundled binaries sit alongside `.claude-plugin/`, `.mcp.json`, `hooks/`, `skills/`, `agents/`, and `assets/`.
2. Register the local marketplace (`.claude-plugin/marketplace.json`, pointing `"source": "./claude"`) or load the installed `claude-nectere` plugin directory in Claude Code CLI / VS Code, or launch `bin/nectere-tui` directly for live split panes and idle push-wakes.
3. Verify daemon health:
   ```bash
   bin/dag-ctl daemon start --host claude
   bin/dag-ctl daemon status --host claude --json
   bin/dag-ctl daemon url --host claude
   ```

#### Claude Desktop (`.mcpb` Bundle or `claude_desktop_config.json`)
1. **`.mcpb` Desktop Extension (macOS / Linux / Windows):** Build `make dist-claude-mcpb TARGET_OS=<darwin|linux|windows> TARGET_ARCH=<amd64|arm64>` to generate `dist/claude-nectere-<os>-<arch>.mcpb` (`manifest.json` at root, `bin/nectere-mcp` or `bin/nectere-mcp.exe` matching `entry_point` / `platform_overrides.win32`), and open/install it in Claude Desktop.
2. **Manual `claude_desktop_config.json`:** Extract `make dist-claude` (or run `make install-claude`) and copy `claude/claude_desktop_config.example.json` into your platform's Claude Desktop config (`~/Library/Application Support/Claude/claude_desktop_config.json` on macOS, `~/.config/Claude/claude_desktop_config.json` on Linux, `%APPDATA%\Claude\claude_desktop_config.json` on Windows) replacing `/ABSOLUTE/PATH/TO/claude-nectere` with your installed plugin path.

---

## 9. Known Limitations & Caveats

- **Idle Interactive REPL Wake Caveat (Stock `claude` CLI / VS Code):** Stock interactive `claude` CLI and Claude Code VS Code REPL sessions cannot be push-woken by an external daemon while idle; on swarms anchored in those clients, pass `auto_settle: true, auto_dispatch: true` or anchor the coordinator on `antigravity` over Comlink v3. Use **`bin/nectere-tui`** on Claude Code CLI when live idle coordinator push-wakes (`GET /api/sessions/{conv_id}/wakes`) and live terminal panes are required.
- **Single-Family Local Catalog (`CrossFamilyNative: false`):** Standalone Claude uses distinct local checkpoints (`InferClaudeCheckpoint`) rather than multi-vendor providers. Pair with Comlink v3 peers (`antigravity`, `opencode`, `cursor`, `codex`) when `require_strict_cross_family: true` or true cross-vendor witness verification is required.
- **`claude.ai` Web Requires Self-Hosted `nectere-relay`:** `claude.ai` Web connects over HTTPS Streamable HTTP (`/mcp`, `/peers/{peer}/mcp`) + OAuth 2.1 via self-hosted `nectere-relay` (see [`docs/RELAY.md`](RELAY.md) and [`deploy/relay/`](../deploy/relay/)). Local stdio `.mcp.json` / `.mcpb` bundles cannot serve `claude.ai` Web directly, and relay direct `--upstream` mode targets a single sidecar without `/peers/{peer}/mcp` routing or Comlink `OpMemberWake` push events.
- **Phase 2 Binary Auto-Downloader Deferred:** Prebuilt binaries are not auto-fetched at plugin install time; build or package them locally via `make install-claude`, `make dist-claude`, `make dist-claude-mcpb`, `make build-tui`, `make build-relay`, or `make dist-relay`.
- **Windows Cross-Build Note:** `claude/mcpb/manifest.json` declares `platform_overrides.win32` (`bin/nectere-mcp.exe`) and `make dist-claude-mcpb` handles `.exe` staging when `TARGET_OS=windows`, though the underlying Go daemon/activeconv packages currently require POSIX syscalls (`syscall.O_NOFOLLOW`, `syscall.Kill`, `Setpgid`).
