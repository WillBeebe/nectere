# Claude Model Tiering & Comlink v3 Routing Reference

Detailed routing reference supporting [SKILL.md](../SKILL.md) Step 2.4 for Claude (`ModelProfile: "claude"`, `CrossFamilyNative: false`, `SupportsThreadFork: true`). Default workers to omitted `model`, `model: "auto"`, or `model: "auto:<tier>"` on `nex_worker_spawn` to route `DefaultClaudeEscalationLadder` automatically via `internal/swarm/host_models.go`; a bare concrete worker `model` is a soft starting hint (`allow_spillover: true` implied), so pass `strict_model_pin: true` (or `allow_spillover: false`) to hard-pin exact-model runs while concrete verifier models stay fixed.

## Default Claude Escalation Ladder (`DefaultClaudeEscalationLadder`)

`DefaultClaudeEscalationLadder = ["haiku", "sonnet", "opus"]`:

1. **Stage 1 Warm Recon (`trivial`):** `haiku` (`micro-shard-scout` / `context-compactor-reducer` use `model: haiku`, `effort: low`, `permissionMode: plan`, `disallowedTools: Edit, Write, NotebookEdit`) — atomic `<=3`-file read-only extraction shards, symbol/URL inventories, JSON/YAML parsing, and single-check smoke validations. Never route multi-file refactors, concurrency/crypto reasoning, or critical witness verification here.
2. **Stage 2 Standard Execution (`standard` & untagged non-read-only):** `sonnet` (`effort: medium`, `model: inherit` on `agents/*.md`).
3. **Stage 3 Complex Build & Synthesis (`complex`):** `opus` (`effort: medium`; `annealing_mode: "balanced"` and `auto_depth_decay: true` step child swarms down cleanly at `depth >= 3`).
4. **Stage 4 Critical & Verification (`critical` / verifiers):** `opus` (`effort: high`) for critical workers; standalone verifiers pick distinct Claude checkpoints (`haiku` / `sonnet` / `opus` via `InferClaudeCheckpoint`) or escalate to remote cross-family Comlink v3 `verifier_farm` peers (`antigravity`, `opencode`, `cursor`, `codex`) when `require_strict_cross_family: true`.

## Comlink v3 Cross-Host Recipes (`preferred_host_kind` / `required_host_kind`)

### Recipe 1: Claude-Anchored ("Opus plans, Antigravity codes")

Interactive Claude Code (`opus`) runs `dag-runner --host claude` with `auto_settle: true, auto_dispatch: true`, plans architecture locally, and delegates coding shards onto a paired `antigravity` Comlink v3 peer running Gemini Pro/Flash coding workers with cross-family witnesses:

```json
nex_swarm_init(
  title="Claude Opus + Antigravity Swarm",
  goal_purpose="Design, implement and verify a scoped module change",
  planner="manual",
  auto_settle=true,
  auto_dispatch=true,
  default_witness_strategy="cross_family",
  default_witness_count=2
)
nex_task_create(tasks=[
  {"name": "t0_plan", "purpose": "Design module contract", "cost_tier": "critical", "read_only": true, "required_agent": "accord-stage-architect", "witnesses": ["ver-claude", "ver-antigravity"]},
  {"name": "t1_impl_a", "purpose": "Implement engine patch", "cost_tier": "complex", "depends_on": ["t0_plan"], "owned_paths": ["internal/a"], "witnesses": ["ver-claude", "ver-antigravity"]},
  {"name": "t2_impl_b", "purpose": "Implement tests & wiring", "cost_tier": "standard", "depends_on": ["t0_plan"], "owned_paths": ["internal/b"], "witnesses": ["ver-claude", "ver-antigravity"]}
])
nex_worker_spawn(pools=[
  {"name": "ver-claude", "role": "verifier", "model": "opus", "n": 1, "start_parked": true, "preferred_host_kind": "claude"},
  {"name": "ver-antigravity", "role": "verifier", "model": "auto", "n": 1, "start_parked": true, "transport": "auto", "comlink_peer": "auto", "required_host_kind": "antigravity"},
  {"name": "planner", "role": "planner", "agent": "accord-stage-architect", "model": "opus", "n": 1, "task_prefix": "t0_", "required_host_kind": "claude"},
  {"name": "coders", "role": "worker", "model": "auto", "n": 2, "task_prefix": "t1_|t2_", "transport": "auto", "comlink_peer": "auto", "preferred_host_kind": "antigravity"}
])
```

### Recipe 2: Antigravity-Anchored ("Antigravity codes, Claude Opus plans")

Interactive Antigravity host runs `dag-runner --host antigravity` with reactive coordinator wakeup, executes Gemini Pro/Flash coding workers locally, and dispatches planning/architecture/red-team leaves onto a paired `claude` Comlink v3 peer pinned explicitly to `model: "opus"`:

```json
nex_swarm_init(
  title="Antigravity + Claude Opus Swarm",
  goal_purpose="Design, implement and verify a scoped module change",
  planner="manual",
  auto_settle=true,
  auto_dispatch=true,
  default_witness_strategy="cross_family",
  default_witness_count=2
)
nex_task_create(tasks=[
  {"name": "t0_arch", "purpose": "Author architecture & edge-case spec", "cost_tier": "critical", "read_only": true, "required_agent": "accord-stage-architect", "witnesses": ["ver-claude", "ver-antigravity"]},
  {"name": "t1_code", "purpose": "Implement & test core module", "cost_tier": "complex", "depends_on": ["t0_arch"], "owned_paths": ["internal/core"], "witnesses": ["ver-claude", "ver-antigravity"]},
  {"name": "t2_redteam", "purpose": "Adversarial Opus review", "cost_tier": "critical", "read_only": true, "depends_on": ["t1_code"], "required_agent": "red-team-auditor", "witnesses": ["ver-claude", "ver-antigravity"]}
])
nex_worker_spawn(pools=[
  {"name": "ver-claude", "role": "verifier", "model": "sonnet", "n": 1, "start_parked": true, "transport": "auto", "comlink_peer": "auto", "required_host_kind": "claude"},
  {"name": "ver-antigravity", "role": "verifier", "model": "auto", "n": 1, "start_parked": true, "preferred_host_kind": "antigravity"},
  {"name": "opus-leads", "role": "worker", "agent": "red-team-auditor", "model": "opus", "n": 1, "task_prefix": "t0_|t2_", "transport": "auto", "comlink_peer": "auto", "required_host_kind": "claude"},
  {"name": "coders", "role": "worker", "model": "auto", "n": 2, "task_prefix": "t1_", "preferred_host_kind": "antigravity"}
])
```

## Standalone Claude Single-Call Spawn Example

```json
nex_swarm_init(
  title="Feature Swarm",
  goal_purpose="Design, implement and verify a scoped module change",
  planner="manual",
  auto_settle=true,
  auto_dispatch=true,
  auto_escalate=true,
  annealing_mode="balanced",
  auto_depth_decay=true
)
nex_task_create(tasks=[
  {"name": "t0_map", "purpose": "Map target files", "acceptance_criteria": "<=80 line inventory", "cost_tier": "trivial", "read_only": true, "required_agent": "micro-shard-scout", "witnesses": ["ver-sonnet", "ver-opus"]},
  {"name": "t1_impl", "purpose": "Implement scoped fix", "acceptance_criteria": "Clean diff & checks", "cost_tier": "standard", "depends_on": ["t0_map"], "witnesses": ["ver-sonnet", "ver-opus"]},
  {"name": "t2_arch", "purpose": "Integrate & harden", "acceptance_criteria": "Verified cross-module invariants", "cost_tier": "complex", "depends_on": ["t1_impl"], "witnesses": ["ver-sonnet", "ver-opus"]}
])
nex_worker_spawn(pools=[
  {"name": "ver-sonnet", "role": "verifier", "model": "sonnet", "n": 1, "start_parked": true, "brief": "Distinct-checkpoint Sonnet witness"},
  {"name": "ver-opus", "role": "verifier", "model": "opus", "n": 1, "start_parked": true, "brief": "Distinct-checkpoint Opus witness"},
  {"name": "scout", "role": "worker", "agent": "micro-shard-scout", "model": "haiku", "n": 2, "task_prefix": "t0_", "brief": "Atomic <=3-file / single-check read-only trivial shards"},
  {"name": "std", "role": "worker", "model": "sonnet", "n": 2, "task_prefix": "t1_", "brief": "Standard Claude Sonnet execution worker pool"},
  {"name": "builder", "role": "worker", "model": "auto", "n": 1, "task_prefix": "t2_", "brief": "Complex Claude Opus lane with Reversible Annealing"}
])
```
