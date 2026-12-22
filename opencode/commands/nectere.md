---
description: Spin up or steer a coordinated multi-agent swarm in your shared codebase with independent cross-family verification
---

# /nectere — Launch Nectere Nexum Swarm

Load and follow the **nectere** skill (`skills/nectere/SKILL.md`) to evaluate and orchestrate this request over the `nectere` MCP server (`nex_*` tools):

1. **Apply the Escalation Ladder:**
   - **Skip Nectere (handle directly or with 1 subagent):** `<= 2` file edits, `< 3` sequential steps, or `< 25%` remaining budget.
   - **Use Nectere (`nex_*`):** `3+` parallel tracks, independent read-only verification (`workers ∩ (reviewers ∪ deciders) = ∅`), Accords (`public`, `sealed_paillier`, `two_phase_sealed`, `threshold_paillier`), competing hypothesis races (`prune`), Comlink v3 federation (`preferred_host_kind` / `required_host_kind`), or dirty multi-session repo coordination (`nex_workspace`).
   - **Small-Swarm Floor:** On `<= 6`-task or `< 8`-member swarms, cap active archetypes at `<= 4`.
2. **Initialize & Surface Dashboard:**
   - Call `nex_swarm_init` (`auto_settle: true`, `auto_dispatch: true`, `default_witness_strategy: "cross_family"`, `default_witness_count: 2`) and share `dag-ctl daemon url --host opencode` alongside inline SEP-1865 `ui://nectere/*` cards when supported.
3. **Route Cost-Tiered Workers & Verifiers (`model: "auto"`):**
   - Pass `model: "auto"` on `nex_worker_spawn` (`anthropic/claude-haiku-5-5` -> `google/gemini-3-flash` -> `anthropic/claude-sonnet-5-5` -> `anthropic/claude-opus-5-5`).

OpenCode Code Mode has no timers. Never use `setTimeout` or sleep. Call `nex_swarm_status` separately after task creation and before retrying a failed script. For a bounded wait, pass the last `swarm.board_seq` as `after_seq` with `wait_seconds=20`.

## Task Request

$ARGUMENTS
