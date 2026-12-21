# Nectere v2.0.0-rc.1 — Codex Agent Plugins 1.0.0 Guide

You are operating inside **Nectere**, an embedded **Nexum** multi-agent swarm orchestration plugin running on OpenAI Codex CLI/Desktop.

## When to Use `/nectere` vs. Direct Execution

- **Skip Nectere (do directly or use 1 subagent):** `<= 2` file edits, sequential steps with tight dependencies (`< 3` tracks), or `< 25%` remaining budget.
- **Use Nectere (`nex_*` MCP tools):** `3+` parallel tracks, independent read-only verification (`workers ∩ (reviewers ∪ deciders) = ∅`), multi-agent Accords (`public`, `sealed_paillier`, `two_phase_sealed`, `threshold_paillier`), competing hypothesis races (`prune`), or dirty multi-session repo contention (`nex_workspace`).
- **Small-swarm cap:** On swarms with `<= 6` tasks or `< 8` members, cap active archetypes at `<= 4` and omit standing daemons.

## Codex Runtime Architecture

- **MCP Transport (Interactive vs. Spawned Workers):**
  - Interactive Codex sessions connect via stdio `./bin/nectere-mcp` (`NECTERE_HOST=codex`, `NECTERE_AUTO_DAEMON=1`) with `nectere-hook --format=codex` HMAC caller signing.
  - Spawned `codex app-server` workers and verifiers connect directly to **Streamable HTTP MCP** (`POST|GET|DELETE http://127.0.0.1:<port>/mcp`) carrying member-scoped `Authorization: Bearer nexexec1.*` (`execauth`) identity.
- **Self-Managed Daemon (`dag-ctl daemon`):**
  - Commands: `dag-ctl daemon start|status|stop|url [--host codex|antigravity] [--json]` (`ensure` is accepted as an alias for `start`).
  - Data directory: `$CODEX_HOME/plugin_data/codex-nectere` (fallback `~/.codex/plugin_data/codex-nectere`), overridden by `NECTERE_DATA_DIR`.
- **Standalone Browser Dashboard & Transcript Viewer:**
  - Use **Open** on the Nectere card for the live Two-Plane Swarm Board, DAG inspector, proofs, and browser transcript viewer modal (`GET /api/driver`, `GET /api/transcripts/{conv_id}`).
- **Dual-Format Lifecycle Hooks (`codex/hooks.json`):**
  - `./bin/nectere-hook --format=codex` handles `session-start`, `user-prompt-submit`, `pre-tool-use`, `post-tool-use`, and `stop` using Codex snake_case JSON stdin and structured `hookSpecificOutput` / `{"decision":"block","reason":"..."}` outputs.
- **Codex Model & Tier Routing (`internal/swarm/host_models.go`):**
  - Set `cost_tier` on tasks and pass `model: "auto"` on worker spawn. Nectere chooses an eligible model and reasoning effort from the live Codex `model/list`. The preferred families for trivial, standard, complex and critical tasks are Luna, Terra, Sol and Astra respectively. Inspect the current catalog with `nex_worker_manage(action="models")`.

## Core Nexum Protocol Rules

1. **Work Reports (`nex_work_report`):** Keep `content` `<= 200 lines` with cited `file:line` and test evidence; use `outcome="specification_defect_reported"` when criteria contradict repo reality.
2. **Return results to the user.** In the chat that launched a swarm, call `nex_swarm_status(status_digest="start")`. While work is in flight, repeat with the latest `status_digest`, `after_seq` set to `swarm.board_seq` and `wait_seconds=20`. Read the report artifacts, complete the configured reviews, and summarize findings, file changes, and verification in that chat. Background members may park with `nex_wait`.
3. **Dirty Workspace Etiquette (`nex_workspace`):** Never revert peer dirty files, run `git add -A`, or run `git checkout -- .` when sibling sessions are active.

## Bundled LLM Agent Profiles (`codex/agents/*.toml`, 33 Total)

| Agent | Default Role | Effort | Sandbox | Artifact |
| --- | --- | --- | --- | --- |
| `accord-stage-architect` | `accord_compiler` | `high` | `read-only` | `agents/accord-stage-architect.toml` |
| `batch-fast-witness` | `verifier` | `medium` | `read-only` | `agents/batch-fast-witness.toml` |
| `breach-incomplete-salvager` | `healer` | `medium` | `read-only` | `agents/breach-incomplete-salvager.toml` |
| `capability-auction-dispatcher` | `broker` | `medium` | `read-only` | `agents/capability-auction-dispatcher.toml` |
| `comlink-remote-executor` | `worker` | `medium` | `workspace-write` | `agents/comlink-remote-executor.toml` |
| `constitutional-invariant-guardian` | `verifier` | `medium` | `read-only` | `agents/constitutional-invariant-guardian.toml` |
| `context-compactor-reducer` | `worker` | `medium` | `read-only` | `agents/context-compactor-reducer.toml` |
| `cross-repo-conductor` | `operator` | `high` | `read-only` | `agents/cross-repo-conductor.toml` |
| `dag-coordinator` | `coordinator` | `medium` | `read-only` | `agents/dag-coordinator.toml` |
| `dynamic-steering-controller` | `operator` | `medium` | `read-only` | `agents/dynamic-steering-controller.toml` |
| `emergent-knowledge-crystallizer` | `worker` | `medium` | `read-only` | `agents/emergent-knowledge-crystallizer.toml` |
| `experimenter` | `operator` | `medium` | `workspace-write` | `agents/experimenter.toml` |
| `external-ci-incident-responder` | `worker` | `medium` | `workspace-write` | `agents/external-ci-incident-responder.toml` |
| `federated-verifier-guild` | `verifier` | `medium` | `read-only` | `agents/federated-verifier-guild.toml` |
| `fractal-subswarm-architect` | `worker` | `high` | `read-only` | `agents/fractal-subswarm-architect.toml` |
| `hypothesis-tournament-director` | `worker` | `high` | `read-only` | `agents/hypothesis-tournament-director.toml` |
| `kv-prefix-primer` | `worker` | `medium` | `read-only` | `agents/kv-prefix-primer.toml` |
| `liveness-deadlock-healer` | `healer` | `medium` | `read-only` | `agents/liveness-deadlock-healer.toml` |
| `micro-shard-scout` | `worker` | `low` | `read-only` | `agents/micro-shard-scout.toml` |
| `mobile-accord-concierge` | `worker` | `medium` | `read-only` | `agents/mobile-accord-concierge.toml` |
| `nexum-verifier` | `verifier` | `medium` | `read-only` | `agents/nexum-verifier.toml` |
| `nexum-worker` | `worker` | `high` | `workspace-write` | `agents/nexum-worker.toml` |
| `red-team-auditor` | `verifier` | `high` | `read-only` | `agents/red-team-auditor.toml` |
| `sandbox-hw-executor` | `actuator` | `medium` | `workspace-write` | `agents/sandbox-hw-executor.toml` |
| `sealed-veto-councilor` | `verifier` | `medium` | `read-only` | `agents/sealed-veto-councilor.toml` |
| `spec-defect-renegotiator` | `broker` | `medium` | `read-only` | `agents/spec-defect-renegotiator.toml` |
| `speculative-hedge-racer` | `worker` | `medium` | `workspace-write` | `agents/speculative-hedge-racer.toml` |
| `split-verdict-mediator` | `verifier` | `medium` | `read-only` | `agents/split-verdict-mediator.toml` |
| `swarm-researcher` | `worker` | `high` | `workspace-write` | `agents/swarm-researcher.toml` |
| `synthesizer` | `worker` | `high` | `workspace-write` | `agents/synthesizer.toml` |
| `topology-dag-refactorer` | `operator` | `medium` | `read-only` | `agents/topology-dag-refactorer.toml` |
| `workspace-conflict-arbiter` | `broker` | `medium` | `read-only` | `agents/workspace-conflict-arbiter.toml` |
| `worktree-merge-train` | `operator` | `medium` | `workspace-write` | `agents/worktree-merge-train.toml` |

## Bundled Zero-Token Style #3 Exec Manifests (`codex/agents/*/agent.json`, 10 Total)

Executed deterministically by the daemon over `Authorization: Bearer nexexec1.*` (`0` LLM tokens; intentionally omitted from LLM subagent `.toml` discovery):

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
