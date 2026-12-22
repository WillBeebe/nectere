# Nectere Multi-Host Driver Architecture & OpenCode Plugin Guide

Ask OpenCode to run a [small swarm](../README.md#your-first-swarm). Open the dashboard from the swarm card or use the link in the CLI response. You can also get the link with `bin/dag-ctl daemon url --host opencode`.

![Describe a goal in OpenCode chat, open the swarm board to follow each task, then select a worker to read its transcript.](images/plugin.svg)

## How the OpenCode plugin works

Nectere supports running interactive **Nexum v3.1.0** multi-agent swarms across **Antigravity** (`HostAntigravity`), **OpenAI Codex** (`HostCodex`), **Cursor IDE / CLI** (`HostCursor`), **Claude** (`HostClaude`), and **OpenCode CLI / Desktop / Web** (`HostOpenCode`) using a unified Go driver abstraction (`internal/harness`), a self-managed local daemon (`internal/daemon` + `dag-ctl daemon`), **Streamable HTTP MCP** (`/mcp`) with member-scoped `execauth` bearer identity, single-use `args_sha256` hook ticket fallback (`POST /api/hooks/pre-tool-ticket`), portable **SEP-1865 MCP Apps** (`ui://`) + standalone browser transcript/deep-link viewer, zero-dependency TypeScript lifecycle hooks (`opencode/plugins/nectere.ts` + `cmd/nectere-hook --format=opencode`), multi-provider `<provider>/<model>` routing with native cross-family verification, Comlink v3 `HostKinds` federation interop, and a generated **OpenCode Plugin** bundle under `opencode/`.

---

## Visual Surface Matrix

| Surface | Inline `ui://` MCP Apps | Dashboard & Transcript Viewer | Hooks & MCP Transport |
| --- | --- | --- | --- |
| **OpenCode Desktop** | Renders SEP-1865 inline `ui://` cards (`ui://nectere/swarm-card.html`, `mesh-card.html`, `proof-card.html`) + flat `ui/resourceUri` where supported | Tokenless `_meta.dashboard_url` link + standalone browser dashboard (`dag-ctl daemon url --host opencode`, `GET /api/driver`, `GET /api/transcripts/{conv_id}`) | `opencode.json` `mcp.servers.nectere` + `plugins/nectere.ts` delegating to `bin/nectere-hook --format=opencode` |
| **OpenCode Web** | Renders SEP-1865 inline `ui://` cards + flat `ui/resourceUri` where supported | Tokenless `_meta.dashboard_url` link + standalone browser dashboard & transcript modal | `opencode.json` `mcp.servers.nectere` + `plugins/nectere.ts` + `bin/nectere-hook --format=opencode` |
| **OpenCode CLI** | Structured text fallback (with `ui://` inline cards where client surface supports them) | Standalone browser dashboard URL (`dag-ctl daemon url --host opencode`) | `opencode.json` `mcp.servers.nectere` + `plugins/nectere.ts` + `bin/nectere-hook --format=opencode` |

---

## 1. Multi-Host Runtime Driver & Host Resolution (`internal/harness`)

`internal/harness` defines the host-agnostic runtime interface (`Driver`) and factory registry consumed by the Nectere engine, coordinator, server, MCP executor, and Comlink bridge:

- **Driver, Capabilities & Config (`internal/harness/driver.go`):**
  - `Driver` embeds `lsclient.API` and adds `DriverMeta() Meta` and `Close() error`.
  - `Capabilities` declares runtime support flags (`SupportsAuxPane`, `SupportsProactiveQuota`, `SupportsStreamableHTTPMCP`, `SupportsThreadFork`, `SupportsTranscriptRead`, `CrossFamilyNative`, `ModelProfile`).
  - `TranscriptProvider` (`GetTranscript`) and `TailTranscriptProvider` (`GetTranscriptTail`) expose normalized `Transcript` items, backed by `ParseTranscriptJSONL` and `ReadTranscriptTailFile`.
  - `Config` includes `Host`, `PluginRoot`, `DataDir`, `AgentsDir`, `OpenCodeBin`, `OpenCodeArgs`, `ApprovalPolicy`, `MCPURL`, `ExtraEnv`, `AgentPromptResolver`, `ExecTokenResolver`, `LSClient`, and `AuthToken`.
- **Host Resolution (`internal/harness/registry.go`):**
  - `Register(name, factory)`, `Registered()`, `ResolveHost(explicit)`, and `Open(ctx, cfg)`.
  - `NormalizeHost` maps `"opencode"` / `"opencode-cli"` -> `"opencode"` (`HostOpenCode`), alongside `"antigravity"`, `"codex"`, `"cursor"`, `"claude"`, and `"auto"` (`""` / `"default"`).
  - `ResolveHost` precedence checks:
    1. Explicit host override (`--host` / `Config.Host`).
    2. `NECTERE_HOST`.
    3. Antigravity env markers (`ANTIGRAVITY_*`).
    4. Codex env markers (`CODEX_*`).
    5. Cursor env markers (`CURSOR_*`, `TERM_PROGRAM=cursor`).
    6. Claude env markers (`CLAUDECODE`, `CLAUDE_CODE_ENTRYPOINT`, `CLAUDE_CONFIG_DIR`, `CLAUDE_PLUGIN_ROOT`, `CLAUDE_PLUGIN_DATA`, `CLAUDE_CODE_SESSION_ID`).
    7. OpenCode env markers (`OPENCODE`, `OPENCODE_CONFIG`, `OPENCODE_CONFIG_DIR`, `OPENCODE_CONFIG_CONTENT`, `OPENCODE_CLIENT`, `OPENCODE_SERVER_URL`, `OPENCODE_BIN_PATH`).
    8. Fallback default `antigravity`.

---

## 2. OpenCode Driver & Worker Subprocess Architecture (`internal/harness/opencode`)

`internal/harness/opencode` implements the `HostOpenCode` (`"opencode"`) driver for headless worker and verifier subprocesses:

- **Driver Capabilities:**
  - Advertises `ModelProfile: "opencode"`, `CrossFamilyNative: true`, and `SupportsThreadFork: true`.
- **Transport Modes (`cli` default & opt-in `acp`):**
  - **Headless CLI Transport (default):** Executes `opencode run --format json` for worker turns and `opencode models` for live multi-provider model discovery.
  - **Opt-In ACP Transport:** Enabled via `NECTERE_OPENCODE_TRANSPORT=acp`, communicating with `opencode acp` inside `internal/harness/opencode`.
- **Per-Worker Scoped `OPENCODE_CONFIG` (`0700` `<DataDir>/opencode-workers/<slug>/`):**
  - Before starting a worker turn, the driver creates a `0700` per-worker directory `<DataDir>/opencode-workers/<slug>/` and writes a `0600` worker-local `opencode.json` pointed to via `OPENCODE_CONFIG`:
    - Uses OpenCode V2's `mcp.servers.nectere` schema (`type: "remote"`, `url: "<MCPURL>"`, `disabled: false`, `oauth: false`, `"Authorization": "Bearer {env:NECTERE_EXEC_TOKEN}"` — using OpenCode's single-brace `{env:VAR}` substitution so raw tokens are never written to disk) and V2 `permissions` rules (`edit` and `shell` set to `deny`, `ask`, or `allow`).
  - Injects `NECTERE_EXEC_TOKEN` and `NECTERE_WORKER_BEARER=1` into the child process environment only, ensuring `opencode/plugins/nectere.ts` and `nectere-hook` immediately no-op on spawned workers while `/mcp` authenticates the bearer identity directly.
- **Runner Environment Variables:**
  - `NECTERE_OPENCODE_BIN`: path/binary override for the `opencode` executable.
  - `NECTERE_OPENCODE_APPROVAL_POLICY`: worker permission/approval policy override.
  - `NECTERE_OPENCODE_TRANSPORT`: transport selector (`cli` | `acp`; defaults to `cli`).
  - `NECTERE_OPENCODE_URL`: optional OpenCode server URL override.
  - `NECTERE_OPENCODE_MODELS`: optional comma/list fallback for `<provider>/<model>` catalog discovery when `opencode models` is offline.
- **Multi-Provider Auth:**
  - Supports all OpenCode-configured provider backends concurrently, including **Anthropic**, **Google**, **OpenAI**, **Amazon Bedrock**, **Google Cloud Vertex AI**, **OpenRouter**, and **local Ollama**.

---

## 3. Self-Managed Daemon Lifecycle (`internal/daemon` & `dag-ctl daemon`)

Standalone OpenCode sessions run Nectere via the flock-guarded self-managed daemon (`internal/daemon/daemon.go`, `cmd/dag-ctl/daemon.go`, `cmd/nectere-mcp/main.go`):

- **CLI Commands (`cmd/dag-ctl/daemon.go`):**
  ```bash
  dag-ctl daemon start  [--host auto|antigravity|codex|cursor|claude|opencode] [--data-dir DIR] [--port N] [--timeout 15s] [--json]
  dag-ctl daemon ensure [--host auto|antigravity|codex|cursor|claude|opencode] [--json]
  dag-ctl daemon status [--host auto|antigravity|codex|cursor|claude|opencode] [--swarm ID] [--json]
  dag-ctl daemon stop   [--host auto|antigravity|codex|cursor|claude|opencode] [--timeout 5s] [--json]
  dag-ctl daemon url    [--host auto|antigravity|codex|cursor|claude|opencode] [--ensure] [--swarm ID] [--json]
  ```
- **Data & Plugin Root Discovery (`internal/activeconv/meta.go`, `internal/daemon/daemon.go`):**
  - OpenCode data directory priority:
    1. Explicit `Options.DataDir` / `NECTERE_DATA_DIR` (or `NECTERE_RUNTIME_FILE` / `ANTIGRAVITY_DAG_RUNTIME_FILE` for runtime lookup).
    2. `$OPENCODE_CONFIG_DIR/plugin_data/opencode-nectere`.
    3. `$XDG_DATA_HOME/opencode/plugin_data/opencode-nectere`.
    4. Fallback `~/.local/share/opencode/plugin_data/opencode-nectere` (`DefaultOpenCodeDataDir`).
  - `inferPluginRoot` checks `PLUGIN_ROOT` and `OPENCODE_NECTERE_ROOT` (alongside sibling markers), as well as `plugins/nectere.ts` and `opencode/plugins/nectere.ts`.
  - `opencode/opencode.json` registers `mcp.servers.nectere` (`type: "local"`, `command: ["{env:OPENCODE_NECTERE_ROOT}/bin/nectere-mcp"]`, `disabled: false`, `NECTERE_AUTO_DAEMON=1`, `NECTERE_HOST=opencode`, `PLUGIN_ROOT: "{env:OPENCODE_NECTERE_ROOT}"`) so the daemon starts on first MCP tool call.

---

## 4. OpenCode Config Schema, Zero-Dep Plugin (`nectere.ts`), Hooks & Tickets

### OpenCode V2 `mcp.servers.nectere` Schema (`opencode/opencode.json`)
OpenCode V2 nests MCP servers under `mcp.servers.<name>` (using `disabled: false` rather than V1's `enabled: true`), supports single-brace `{env:VAR}` interpolation (NOT `${VAR}`), and requires `oauth: false` on static-header remote servers:
```json
{
  "$schema": "https://opencode.ai/config.json",
  "mcp": {
    "servers": {
      "nectere": {
        "type": "local",
        "command": ["{env:OPENCODE_NECTERE_ROOT}/bin/nectere-mcp"],
        "disabled": false,
        "environment": {
          "NECTERE_AUTO_DAEMON": "1",
          "NECTERE_HOST": "opencode",
          "PLUGIN_ROOT": "{env:OPENCODE_NECTERE_ROOT}"
        }
      }
    }
  }
}
```
Spawned worker configs use `mcp.servers.nectere` with `"type": "remote"`, `"url": "<MCPURL>"`, `"disabled": false`, `"oauth": false`, and `"headers": {"Authorization": "Bearer {env:NECTERE_EXEC_TOKEN}"}` alongside a V2 `permissions` ruleset (`edit` and `shell`).

### OpenCode V2 Plugin (`opencode/plugins/nectere.ts`)
`opencode/plugins/nectere.ts` is an OpenCode V2 plugin using `Plugin.define({ id: "nectere", setup })` from OpenCode's host-provided `@opencode/plugin` runtime module alongside Node/Bun built-ins only (`node:child_process`, `node:fs`, `node:path`, `node:url`), so no extra `npm install` or bundler step is required. V1 hook objects do not load on OpenCode V2. The plugin registers:
- `ctx.mcp.transform`: bypasses when `NECTERE_WORKER_BEARER=1`; otherwise sets `mcp.servers.nectere` (`type: "local"`, concrete `bin/nectere-mcp`, `disabled: false`) when `editor.get("nectere")` is absent. Any hand-written `mcp.servers.nectere` (or migrated V1 `mcp.nectere`) entry is left alone.
- `ctx.tool.hook("execute.before")`: caches call args for builtin mutating tools (`edit`, `write`, `patch`, `bash`, `shell`, `apply_patch`, `multiedit`, `multi_edit`, `strreplace`) and Nectere tools; for Nectere tools, pipes snake_case JSON to `bin/nectere-hook --format=opencode pre-tool-use`, throws on `decision === "deny"`, and merges `updatedInput` (clearing empty `_caller_root_conv_id`).
- `ctx.tool.hook("execute.after")`: pipes completed builtin mutating tools and Nectere tools to `nectere-hook --format=opencode post-tool-use` and appends `additionalContext` to builtin mutating tool output while leaving Nectere MCP output and MCP App UI intact.
- `ctx.session.hook("context")`: tracks `started` / `parentID` / `rootID` per session, invoking `session-start` once and `pre-invocation` per turn, pushing returned `additionalContext` into `event.system` as `{ type: "text", text }`.
- `ctx.event.subscribe`: reads V2 `event.data` payloads (with `event.properties` fallback) across `session.created`, `session.deleted`, `session.execution.started`, `session.execution.failed`, `session.execution.interrupted`, `session.status`, and `session.idle` — calling `nectere-hook --format=opencode stop` (guarded by `abortedOrErrored`, `stoppingInFlight`, and `MAX_STOP_LOOPS = 5` max nudges) and prompting continuation via `ctx.session.prompt`. The subscription is aborted when the plugin unloads.

### `cmd/nectere-hook --format=opencode` & Single-Use Tickets
```bash
./bin/nectere-hook [--format=auto|antigravity|codex|cursor|claude|opencode] <session-start|pre-invocation|pre-tool-use|post-tool-use|stop>
```
- **Worker Bypass & `<5ms` O(1) Fast Path:** `NECTERE_WORKER_BEARER=1` returns `{}` immediately with zero network traffic; non-enrolled sessions short-circuit in `<5ms` via `activeconv` disk checks with zero `net/http` link dependency.
- **Format Detection & Tool Normalization (`cmd/nectere-hook/main.go`, `opencode.go`):** `--format=auto` checks `OPENCODE*` (and `OPENCODE_NECTERE_ROOT`) markers behind Cursor strong keys. Normalizes `nectere_nex_*`, `opencode_nectere_nex_*`, `mcp_nectere_*`, `mcp__*nectere*`, and `call_mcp_tool` to canonical `nex_*`.
- **Single-Use `args_sha256` Ticket Fallback (`POST /api/hooks/pre-tool-ticket`):** `pre-tool-use` stamps `_caller_*` in `updatedInput` and registers a single-use `args_sha256` / `alt_args_sha256` ticket at `POST /api/hooks/pre-tool-ticket` (alias of `/api/hooks/cursor-pre-tool`) over `X-Sidecar-Token`, verified fail-closed in `internal/mcp/executor.go` (`CursorTicketStore`, `2048`-entry LRU, `30s` TTL).

---

## 5. Portable SEP-1865 MCP Apps & Standalone Browser Dashboard

- **SEP-1865 Inline Cards (`internal/mcp/{mcp_apps.go,tools.go,assets/base.js}`):**
  - `ui://nectere/swarm-card.html`, `ui://nectere/mesh-card.html`, and `ui://nectere/proof-card.html` (`< 100 KiB` each, `text/html;profile=mcp-app`, zero-egress CSP) advertise both `_meta.ui.resourceUri` and flat `ui/resourceUri` / `openai/outputTemplate` alongside tokenless `_meta.dashboard_url`.
  - Supported OpenCode Desktop/Web/CLI surfaces render inline `ui://` cards; OpenCode CLI otherwise falls back to structured text plus the browser dashboard URL.
- **Standalone Browser Viewer (`internal/server/{transcript_routes.go,assets/}`):**
  - `dag-ctl daemon url --host opencode` prints `http://127.0.0.1:<port>/?token=<token>[&swarm=<swarm_id>]`.
  - `GET /api/driver` returns `harness.Meta`, and `GET /api/transcripts/{conv_id}` powers the in-browser transcript viewer modal (`02_api.js`).

---

## 6. OpenCode Multi-Provider Routing & Comlink v3 Recipes

### Model Profile & Escalation Ladder (`internal/swarm/host_models.go`)
- **Profile & Catalog Isolation:** `ModelProfile: "opencode"`, `CrossFamilyNative: true`, `SupportsThreadFork: true`. `IsOpenCodeModelCatalog(models, profile)` runs ahead of `IsCursorModelCatalog` across all `5` dispatch gates in `internal/swarm/cost.go`, recognizing `<provider>/<model>` slugs from `opencode models` (or `NECTERE_OPENCODE_MODELS`) while rejecting Antigravity `MODEL_PLACEHOLDER_*` identifiers.
- **Default Ladder (`DefaultOpenCodeEscalationLadder`):**
  1. `trivial`: `anthropic/claude-haiku-5-5` (`micro-shard-scout`, `context-compactor-reducer`, read-only `permissions` denying `edit` and `shell`).
  2. `standard`: `google/gemini-3-flash`.
  3. `complex`: `anthropic/claude-sonnet-5-5` (stepped down cleanly at `depth >= 3` via `annealing_mode: "balanced"` and `auto_depth_decay: true`).
  4. `critical` / cross-family verifiers: `anthropic/claude-opus-5-5` for critical workers; independent witnesses pair distinct concrete vendor families (`google`, `anthropic`, `openai`) natively (`"auto"` excluded from `cross_family`).

### Comlink v3 "Opus plans -> OpenCode / Antigravity codes" Recipes
Pair OpenCode's multi-provider fleet with Claude (`opus` planning) or Antigravity/Codex peers via `preferred_host_kind` / `required_host_kind` on `nex_worker_spawn` and `nex_federation_peers` (`HostKinds` in `internal/comlinkbridge`; full examples in `opencode/skills/nectere/SKILL.md` and `opencode/skills/nectere/references/routing-and-cascades.md`):

```json
nex_federation_peers(require_online=true, require_verified_profile=true)
nex_worker_spawn(members=[
  {"name": "opus-architect", "role": "worker", "agent": "accord-stage-architect", "model": "opus", "required_host_kind": "claude", "brief": "Architecture planner on Claude peer"},
  {"name": "opencode-coder", "role": "worker", "agent": "nexum-worker", "model": "google/gemini-3-flash", "preferred_host_kind": "opencode", "brief": "Standard OpenCode implementation lane"},
  {"name": "ver-anthropic", "role": "verifier", "model": "anthropic/claude-sonnet-5-5", "start_parked": true},
  {"name": "ver-openai", "role": "verifier", "model": "openai/gpt-5.3-codex", "preferred_host_kind": "opencode", "start_parked": true}
])
```

---

## 7. OpenCode Plugin Bundle (`opencode/`), `cmd/opencode-gen`, & `Makefile` Packaging

`cmd/opencode-gen` deterministically generates the `52`-file `opencode/` bundle:

```text
opencode/
├── opencode.json                    # V2 mcp.servers.nectere ({env:OPENCODE_NECTERE_ROOT}/bin/nectere-mcp)
├── AGENTS.md                        # OpenCode Nectere Swarm guide & 43-agent catalog
├── commands/nectere.md              # /nectere slash command prompt
├── plugins/nectere.ts               # OpenCode V2 Plugin.define -> nectere-hook --format=opencode
├── assets/logo.svg                  # Copied plugin logo
├── skills/nectere/
│   ├── SKILL.md                     # OpenCode-adapted /nectere playbook
│   └── references/*.md              # 3 OpenCode-adapted reference guides
└── agents/
    ├── *.md                         # 33 LLM subagents (24 read-only edit/shell:deny; 9 workspace-write allow)
    └── <exec-agent>/agent.json      # 10 Style #3 zero-token command_spec manifests
```

### Regenerating, Verifying & Packaging
```bash
# Regenerate opencode/ deterministically (and verify byte-for-byte sync)
go run ./cmd/opencode-gen
make opencode-check                  # runs: go run ./cmd/opencode-gen -check

# Package OpenCode tarball under dist/ (5 static binaries + 11 EXEC_ROLES symlinks)
make dist-opencode TARGET_OS=linux TARGET_ARCH=amd64
make dist-opencode TARGET_OS=darwin TARGET_ARCH=arm64

# Install locally to $OPENCODE_CONFIG_DIR/plugins/opencode-nectere (or ~/.config/opencode/plugins/opencode-nectere)
make install-opencode
```

### Installation Options (Non-Clobbering)
1. **`make install-opencode` (Recommended):**
   - Builds and installs the staged bundle into `OPENCODE_PLUGIN_LINK` (`$OPENCODE_CONFIG_DIR/plugins/opencode-nectere`, defaulting to `~/.config/opencode/plugins/opencode-nectere`).
   - Removes a legacy `<OPENCODE_CONFIG_BASE>/plugins/nectere.ts` file (OpenCode V2 skips single-file `plugins` entries and does not load a directory that has no `package.json`). Installs `<OPENCODE_CONFIG_BASE>/plugins/nectere/` as a local package (`package.json` `exports["."]` -> `index.ts` copied from the bundle). `bin/` is resolved from `OPENCODE_NECTERE_ROOT` / `PLUGIN_ROOT`, which `make install-opencode` prints for `mcp.servers.nectere`.
   - **Never clobbers an existing `<OPENCODE_CONFIG_BASE>/opencode.json`:** writes a concrete `opencode.json` (`mcp.servers.nectere.command` -> `$(OPENCODE_PLUGIN_LINK)/bin/nectere-mcp`) only if absent; if one already exists, leaves it untouched and prints the minimal `mcp.servers.nectere` snippet to merge.
2. **Tarball Extraction (`make dist-opencode`):**
   - Unpack `dist/opencode-nectere-<os>-<arch>.tar.gz` to any prefix, set `OPENCODE_NECTERE_ROOT=/path/to/opencode-nectere` (or write concrete paths in `opencode.json`), copy `plugins/nectere.ts` to `~/.config/opencode/plugins/nectere/index.ts` next to a `package.json` whose `exports["."]` points at `./index.ts`, add that directory to `plugins`, and merge `mcp.servers.nectere` into `~/.config/opencode/opencode.json`.
3. **Manual Wiring & Daemon Health Check:**
   ```bash
   bin/dag-ctl daemon start --host opencode
   bin/dag-ctl daemon status --host opencode --json
   bin/dag-ctl daemon url --host opencode
   ```

---

## 8. Caveats & Notes

- **OpenCode V2 Plugin:** `opencode/plugins/nectere.ts` imports `Plugin` from OpenCode's host-provided `@opencode/plugin` runtime module and otherwise uses only Node/Bun standard library modules (`node:child_process`, `node:fs`, `node:path`, `node:url`), so no `npm install` or bundler step is needed at install time. Load it from `plugins` in `opencode.json(c)` (a directory, not the `.ts` file) or by discovery under `~/.config/opencode/plugins/`.
- **`session.idle` Fallback Behavior:** Stop-guard continuation relies on `ctx.session.prompt` and is strictly capped at `MAX_STOP_LOOPS = 5` nudges per session (`aborted` / `error` turns skip nudges).
- **ACP Transport Is Opt-In:** The driver defaults to headless CLI transport (`opencode run --format json`); set `NECTERE_OPENCODE_TRANSPORT=acp` to opt into `opencode acp`.
