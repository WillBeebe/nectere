# Nectere v2.10.1 — OpenCode Plugin Guide

You are operating inside **Nectere**, an embedded **Nexum** multi-agent swarm orchestration plugin running on OpenCode CLI, Desktop, and Web.

## When to Use `/nectere` vs. Direct Execution

- **Skip Nectere (do directly or use 1 subagent):** `<= 2` file edits, sequential steps with tight dependencies (`< 3` tracks), or `< 25%` remaining budget.
- **Use Nectere (`nex_*` MCP tools):** `3+` parallel tracks, independent read-only verification (`workers ∩ (reviewers ∪ deciders) = ∅`), multi-agent Accords (`public`, `sealed_paillier`, `two_phase_sealed`, `threshold_paillier`), competing hypothesis races (`prune`), Comlink v3 multi-host execution (`preferred_host_kind` / `required_host_kind`), or dirty multi-session repo contention (`nex_workspace`).
- **Small-swarm cap:** On swarms with `<= 6` tasks or `< 8` members, cap active archetypes at `<= 4` and omit standing daemons.

## OpenCode Runtime Architecture

- **MCP Transport (Interactive vs. Spawned Workers):**
  - Interactive OpenCode sessions connect via `mcp.servers.nectere` (`type: "local"`, `command: ["{env:OPENCODE_NECTERE_ROOT}/bin/nectere-mcp"]`, `disabled: false`, `NECTERE_HOST=opencode`, `NECTERE_AUTO_DAEMON=1`) in `opencode.json` or dynamically registered relative to `import.meta.url` by `plugins/nectere.ts`.
  - Spawned headless `opencode run --format json` (and opt-in `opencode acp` via `NECTERE_OPENCODE_TRANSPORT=acp`) workers connect directly to **Streamable HTTP MCP** (`POST|GET|DELETE http://127.0.0.1:<port>/mcp`) via per-worker `OPENCODE_CONFIG` (`mcp.servers.nectere` with `type: "remote"`, `disabled: false`, `oauth: false`, `Authorization: Bearer {env:NECTERE_EXEC_TOKEN}`) with `NECTERE_WORKER_BEARER=1` bypassing `plugins/nectere.ts`.
- **Zero-Build TypeScript Plugin (`opencode/plugins/nectere.ts`):**
  - OpenCode V2 `Plugin.define` (`id: "nectere"`) importing `Plugin` from the host-provided `@opencode/plugin` runtime module (no `npm install`). `ctx.mcp.transform` registers `mcp.servers.nectere` when absent; `ctx.tool.hook("execute.before"|"execute.after")`, `ctx.session.hook("context")`, and `ctx.event.subscribe` cover the old V1 `config` / `tool.execute.*` / `experimental.chat.system.transform` / `event` surface. `session.idle` stop nudges (max 5) continue via `ctx.session.prompt`. Delegates to `./bin/nectere-hook --format=opencode` with single-use `args_sha256` ticket registration via `POST /api/hooks/pre-tool-ticket`.
- **Self-Managed Daemon (`dag-ctl daemon`):**
  - Commands: `dag-ctl daemon start|status|stop|url [--host opencode|antigravity] [--json]` (`ensure` is accepted as an alias for `start`).
  - Data directory: `$OPENCODE_CONFIG_DIR/plugin_data/opencode-nectere`, `$XDG_DATA_HOME/opencode/plugin_data/opencode-nectere` (fallback `~/.local/share/opencode/plugin_data/opencode-nectere`), overridden by `NECTERE_DATA_DIR`.
- **Browser Dashboard, Transcript Viewer & SEP-1865 MCP Apps:**
  - Open `dag-ctl daemon url --host opencode` (`http://127.0.0.1:<port>/?token=<token>[&swarm=<swarm_id>]`) for the live Two-Plane Swarm Board, DAG inspector, proofs, and browser transcript viewer modal (`GET /api/driver`, `GET /api/transcripts/{conv_id}`), alongside inline `ui://nectere/*` cards where supported.
- **OpenCode Multi-Provider Routing (`internal/swarm/host_models.go`):**
  - Pass `model: "auto"` on `nex_worker_spawn`. Nectere discovers live `provider/model` slugs via `opencode models` (`ModelProfile: "opencode"`, `CrossFamilyNative: true`) and routes `DefaultOpenCodeEscalationLadder`: `trivial` -> `anthropic/claude-haiku-5-5`, `standard` -> `google/gemini-3-flash`, `complex` -> `anthropic/claude-sonnet-5-6`, and `critical` -> `anthropic/claude-opus-5-6`.

## Core Nexum Protocol Rules

1. **Work Reports (`nex_work_report`):** Keep `content` `<= 200 lines` with cited `file:line` and test evidence; use `outcome="specification_defect_reported"` when criteria contradict repo reality.
2. **Zero-Token Parking (`nex_wait`):** Park via `nex_wait(swarm_id="all", wake_mode="mentions"|"events"|"any")` and end your turn cleanly; never poll with `sleep` or timers.
3. **Dirty Workspace Etiquette (`nex_workspace`):** Never revert peer dirty files, run `git add -A`, or run `git checkout -- .` when sibling sessions are active.

## Bundled LLM Agent Profiles (`opencode/agents/*.md`, 33 Total)

| Agent | Default Role | Mode | Permissions | Artifact |
| --- | --- | --- | --- | --- |
| `accord-stage-architect` | `accord_compiler` | `subagent` | read-only (`edit: deny`, `shell: deny`) | `agents/accord-stage-architect.md` |
| `batch-fast-witness` | `verifier` | `subagent` | read-only (`edit: deny`, `shell: deny`) | `agents/batch-fast-witness.md` |
| `breach-incomplete-salvager` | `healer` | `subagent` | read-only (`edit: deny`, `shell: deny`) | `agents/breach-incomplete-salvager.md` |
| `capability-auction-dispatcher` | `broker` | `subagent` | read-only (`edit: deny`, `shell: deny`) | `agents/capability-auction-dispatcher.md` |
| `comlink-remote-executor` | `worker` | `subagent` | workspace-write (`edit: allow`, `shell: allow`) | `agents/comlink-remote-executor.md` |
| `constitutional-invariant-guardian` | `verifier` | `subagent` | read-only (`edit: deny`, `shell: deny`) | `agents/constitutional-invariant-guardian.md` |
| `context-compactor-reducer` | `worker` | `subagent` | read-only (`edit: deny`, `shell: deny`) | `agents/context-compactor-reducer.md` |
| `cross-repo-conductor` | `operator` | `subagent` | read-only (`edit: deny`, `shell: deny`) | `agents/cross-repo-conductor.md` |
| `dag-coordinator` | `coordinator` | `subagent` | read-only (`edit: deny`, `shell: deny`) | `agents/dag-coordinator.md` |
| `dynamic-steering-controller` | `operator` | `subagent` | read-only (`edit: deny`, `shell: deny`) | `agents/dynamic-steering-controller.md` |
| `emergent-knowledge-crystallizer` | `worker` | `subagent` | read-only (`edit: deny`, `shell: deny`) | `agents/emergent-knowledge-crystallizer.md` |
| `experimenter` | `operator` | `subagent` | workspace-write (`edit: allow`, `shell: allow`) | `agents/experimenter.md` |
| `external-ci-incident-responder` | `worker` | `subagent` | workspace-write (`edit: allow`, `shell: allow`) | `agents/external-ci-incident-responder.md` |
| `federated-verifier-guild` | `verifier` | `subagent` | read-only (`edit: deny`, `shell: deny`) | `agents/federated-verifier-guild.md` |
| `fractal-subswarm-architect` | `worker` | `subagent` | read-only (`edit: deny`, `shell: deny`) | `agents/fractal-subswarm-architect.md` |
| `hypothesis-tournament-director` | `worker` | `subagent` | read-only (`edit: deny`, `shell: deny`) | `agents/hypothesis-tournament-director.md` |
| `kv-prefix-primer` | `worker` | `subagent` | read-only (`edit: deny`, `shell: deny`) | `agents/kv-prefix-primer.md` |
| `liveness-deadlock-healer` | `healer` | `subagent` | read-only (`edit: deny`, `shell: deny`) | `agents/liveness-deadlock-healer.md` |
| `micro-shard-scout` | `worker` | `subagent` | read-only (`edit: deny`, `shell: deny`) | `agents/micro-shard-scout.md` |
| `mobile-accord-concierge` | `worker` | `subagent` | read-only (`edit: deny`, `shell: deny`) | `agents/mobile-accord-concierge.md` |
| `nexum-verifier` | `verifier` | `subagent` | read-only (`edit: deny`, `shell: deny`) | `agents/nexum-verifier.md` |
| `nexum-worker` | `worker` | `subagent` | workspace-write (`edit: allow`, `shell: allow`) | `agents/nexum-worker.md` |
| `red-team-auditor` | `verifier` | `subagent` | read-only (`edit: deny`, `shell: deny`) | `agents/red-team-auditor.md` |
| `sandbox-hw-executor` | `actuator` | `subagent` | workspace-write (`edit: allow`, `shell: allow`) | `agents/sandbox-hw-executor.md` |
| `sealed-veto-councilor` | `verifier` | `subagent` | read-only (`edit: deny`, `shell: deny`) | `agents/sealed-veto-councilor.md` |
| `spec-defect-renegotiator` | `broker` | `subagent` | read-only (`edit: deny`, `shell: deny`) | `agents/spec-defect-renegotiator.md` |
| `speculative-hedge-racer` | `worker` | `subagent` | workspace-write (`edit: allow`, `shell: allow`) | `agents/speculative-hedge-racer.md` |
| `split-verdict-mediator` | `verifier` | `subagent` | read-only (`edit: deny`, `shell: deny`) | `agents/split-verdict-mediator.md` |
| `swarm-researcher` | `worker` | `subagent` | workspace-write (`edit: allow`, `shell: allow`) | `agents/swarm-researcher.md` |
| `synthesizer` | `worker` | `subagent` | workspace-write (`edit: allow`, `shell: allow`) | `agents/synthesizer.md` |
| `topology-dag-refactorer` | `operator` | `subagent` | read-only (`edit: deny`, `shell: deny`) | `agents/topology-dag-refactorer.md` |
| `workspace-conflict-arbiter` | `broker` | `subagent` | read-only (`edit: deny`, `shell: deny`) | `agents/workspace-conflict-arbiter.md` |
| `worktree-merge-train` | `operator` | `subagent` | workspace-write (`edit: allow`, `shell: allow`) | `agents/worktree-merge-train.md` |

## Bundled Zero-Token Style #3 Exec Manifests (`opencode/agents/*/agent.json`, 10 Total)

Executed deterministically by the daemon over `Authorization: Bearer nexexec1.*` (`0` LLM tokens; intentionally omitted from LLM subagent `.md` discovery):

| Agent | Default Role | Binary Command | Artifact |
| --- | --- | --- | --- |
| `bft-authority-node` | `operator` | `bin/nectere-exec --role bft-authority` | `agents/bft-authority-node/agent.json` |
| `binding-actuation-executor` | `actuator` | `bin/nectere-exec --role actuator` | `agents/binding-actuation-executor/agent.json` |
| `brokered-verify-worker` | `worker` | `bin/nectere-exec --role verify-worker` | `agents/brokered-verify-worker/agent.json` |
| `comlink-event-sentinel` | `operator` | `bin/nectere-exec --role event-sentinel` | `agents/comlink-event-sentinel/agent.json` |
| `comlink-mesh-broker` | `broker` | `bin/nectere-exec --role mesh-broker` | `agents/comlink-mesh-broker/agent.json` |
| `crypto-proof-verifier` | `verifier` | `bin/nectere-exec --role proof-verifier` | `agents/crypto-proof-verifier/agent.json` |
| `threshold-decrypt-custodian` | `operator` | `bin/nectere-exec --role threshold-custodian` | `agents/threshold-decrypt-custodian/agent.json` |
| `throughput-pacer-daemon` | `operator` | `bin/nectere-pacer` | `agents/throughput-pacer-daemon/agent.json` |
| `tree-budget-treasurer` | `operator` | `bin/nectere-exec --role budget-treasurer` | `agents/tree-budget-treasurer/agent.json` |
| `zero-token-gate-witness` | `verifier` | `bin/nectere-gate-witness` | `agents/zero-token-gate-witness/agent.json` |
