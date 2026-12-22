# OpenCode Multi-Provider Model Routing & Comlink v3 Reference

Detailed routing reference supporting [SKILL.md](../SKILL.md) Step 2.4 for OpenCode (`ModelProfile: "opencode"`, `CrossFamilyNative: true`). Default workers to omitted `model`, `model: "auto"`, or `model: "auto:<tier>"` on `nex_worker_spawn` to route `DefaultOpenCodeEscalationLadder` automatically via `internal/swarm/host_models.go`; a bare concrete worker `model` is a soft starting hint (`allow_spillover: true` implied), so pass `strict_model_pin: true` (or `allow_spillover: false`) to hard-pin exact-model runs while concrete verifier models stay fixed.

## Default OpenCode Escalation Ladder (`DefaultOpenCodeEscalationLadder`)

1. **Stage 1 Warm Recon (`trivial`):** `anthropic/claude-haiku-5-5` (`micro-shard-scout` / `context-compactor-reducer`, `tools: {write: false, edit: false, bash: false}`, `permission: {edit: deny, bash: deny}`) — atomic `<=3`-file read-only extraction shards, symbol/URL inventories, JSON/YAML parsing, and single-check smoke validations. Never route multi-file refactors, concurrency/crypto reasoning, or witness verification here.
2. **Stage 2 Standard Execution (`standard` & untagged non-read-only):** `google/gemini-3-flash`.
3. **Stage 3 Complex Build & Synthesis (`complex`):** `anthropic/claude-sonnet-5-6` (`annealing_mode: "balanced"` and `auto_depth_decay: true` step child swarms down cleanly at `depth >= 3`).
4. **Stage 4 Critical & Native Cross-Family Verification (`critical` / verifiers):** `anthropic/claude-opus-5-6` for critical workers; tier-matched independent verifiers span distinct concrete vendor families (`google`, `anthropic`, `openai`).

## Catalog Isolation

- **OpenCode Catalog Isolation:** `IsOpenCodeModelCatalog(models, profile)` (`internal/swarm/host_models.go` & `internal/swarm/cost.go`) runs ahead of `IsCursorModelCatalog` across all 5 dispatch gates, recognizing `<provider>/<model>` slugs from `opencode models` (`NECTERE_OPENCODE_MODELS` fallback) while rejecting host placeholder IDs.

## Single-Call OpenCode Multi-Pool Spawn Example

```json
nex_swarm_init(
  title="OpenCode Feature Swarm",
  goal_purpose="Design, implement and verify a scoped module change",
  planner="manual",
  auto_settle=true,
  auto_dispatch=true,
  auto_escalate=true,
  annealing_mode="balanced",
  auto_depth_decay=true
)
nex_task_create(tasks=[
  {"name": "t0_map", "purpose": "Map target files", "acceptance_criteria": "<=80 line inventory", "cost_tier": "trivial", "read_only": true, "required_agent": "micro-shard-scout", "witnesses": ["ver-claude", "ver-gemini"]},
  {"name": "t1_impl", "purpose": "Implement scoped fix", "acceptance_criteria": "Clean diff & checks", "cost_tier": "standard", "depends_on": ["t0_map"], "witnesses": ["ver-claude", "ver-gemini"]},
  {"name": "t2_arch", "purpose": "Integrate & harden", "acceptance_criteria": "Verified cross-module invariants", "cost_tier": "complex", "depends_on": ["t1_impl"], "witnesses": ["ver-claude-max", "ver-gemini-complex"]}
])
nex_worker_spawn(pools=[
  {"name": "ver-claude", "role": "verifier", "model": "anthropic/claude-sonnet-5-6", "n": 1, "start_parked": true, "brief": "Cross-family Anthropic witness (trivial/standard)"},
  {"name": "ver-gemini", "role": "verifier", "model": "google/gemini-3-flash", "n": 1, "start_parked": true, "brief": "Cross-family Google witness (trivial/standard)"},
  {"name": "ver-claude-max", "role": "verifier", "model": "anthropic/claude-opus-5-6", "n": 1, "start_parked": true, "brief": "Cross-family Anthropic witness (complex)"},
  {"name": "ver-gemini-complex", "role": "verifier", "model": "google/gemini-3-flash", "n": 1, "start_parked": true, "brief": "Cross-family Google witness (complex)"},
  {"name": "scout", "role": "worker", "agent": "micro-shard-scout", "model": "anthropic/claude-haiku-5-5", "n": 2, "task_prefix": "t0_", "brief": "Atomic <=3-file / single-check read-only trivial shards"},
  {"name": "std", "role": "worker", "model": "google/gemini-3-flash", "n": 2, "task_prefix": "t1_", "brief": "Standard OpenCode execution worker pool"},
  {"name": "builder", "role": "worker", "model": "auto", "n": 1, "task_prefix": "t2_", "brief": "Complex OpenCode lane with Reversible Annealing"}
])
```

## Comlink v3 Multi-Host Recipes ("Opus Plans, OpenCode / Antigravity Codes")

Use `preferred_host_kind` and `required_host_kind` on `nex_federation_peers` and `nex_worker_spawn` (`"claude"`, `"opencode"`, `"cursor"`, `"codex"`, `"antigravity"`) to pair Claude Opus planners with OpenCode, Codex, or Antigravity execution lanes and cross-family witnesses:

### Recipe 1 — OpenCode Coordinator Offloading Planning to Claude (`required_host_kind: "claude"`)

```json
nex_federation_peers(require_online=true, require_verified_profile=true)
nex_worker_spawn(members=[
  {"name": "opus-architect", "role": "worker", "agent": "accord-stage-architect", "model": "opus", "required_host_kind": "claude", "brief": "Architecture planner on Claude peer"},
  {"name": "opencode-coder", "role": "worker", "agent": "nexum-worker", "model": "google/gemini-3-flash", "preferred_host_kind": "opencode", "brief": "Standard OpenCode implementation lane"},
  {"name": "ver-anthropic", "role": "verifier", "model": "anthropic/claude-sonnet-5-6", "start_parked": true},
  {"name": "ver-openai", "role": "verifier", "model": "openai/gpt-5.3-codex", "preferred_host_kind": "opencode", "start_parked": true}
])
```

### Recipe 2 — Multi-Host Cross-Fleet Execution (OpenCode + Antigravity/Codex Peers)

```json
nex_worker_spawn(pools=[
  {"name": "planner-opus", "role": "worker", "model": "anthropic/claude-opus-5-6", "preferred_host_kind": "opencode", "n": 1, "task_prefix": "t0_plan_", "brief": "Opus contract author"},
  {"name": "exec-opencode", "role": "worker", "model": "auto", "preferred_host_kind": "opencode", "n": 2, "task_prefix": "t1_oc_", "brief": "OpenCode standard/complex pool"},
  {"name": "exec-codex", "role": "worker", "model": "auto", "required_host_kind": "codex", "n": 1, "task_prefix": "t1_cx_", "brief": "Codex execution peer"},
  {"name": "ver-farm", "role": "verifier", "model": "auto", "preferred_host_kind": "opencode", "n": 2, "start_parked": true, "brief": "Cross-family remote verifier pool"}
])
```

- **Read-only CLI verifier / mid-session switch:** Use `agent: "synthesizer"` with `permission_policy: "bounded_research"` while keeping `role: "verifier"`; switch waiting models via `nex_worker_manage(action="switch_model", name=..., model=...)`.
