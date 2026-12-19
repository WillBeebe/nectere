# Cursor Multi-Vendor Model & Cost-Tier Routing Reference

Detailed routing reference supporting [SKILL.md](../SKILL.md) Step 2.4 for Cursor (`ModelProfile: "cursor"`, `CrossFamilyNative: true`). Default workers to omitted `model`, `model: "auto"`, or `model: "auto:<tier>"` on `nex_worker_spawn` to route `DefaultCursorEscalationLadder` automatically via `internal/swarm/host_models.go`; a bare concrete worker `model` is a soft starting hint (`allow_spillover: true` implied), so pass `strict_model_pin: true` (or `allow_spillover: false`) to hard-pin exact-model runs while concrete verifier models stay fixed.

## Default Cursor Escalation Ladder (`DefaultCursorEscalationLadder`)

1. **Stage 1 Warm Recon (`trivial`):** `composer-2-fast` (`micro-shard-scout` / `context-compactor-reducer` use `model: fast` in `agents/*.md`, `readonly: true`) — atomic `<=3`-file read-only extraction shards, symbol/URL inventories, JSON/YAML parsing, and single-check smoke validations. Never route multi-file refactors, concurrency/crypto reasoning, or witness verification here.
2. **Stage 2 Standard Execution (`standard` & untagged non-read-only):** `gemini-3-flash` (`model: inherit` in `agents/*.md`).
3. **Stage 3 Complex Build & Synthesis (`complex`):** `claude-4.6-sonnet` (`annealing_mode: "balanced"` and `auto_depth_decay: true` step child swarms down cleanly at `depth >= 3`).
4. **Stage 4 Critical & Native Cross-Family Verification (`critical` / verifiers):** `claude-4.6-opus-max` for critical workers; tier-matched independent verifiers span distinct model families (`google`, `anthropic`, `openai`, `composer`).

## Cursor Catalog Detection, `auto` Exclusion & Enterprise Policy Isolation

- **Profile-Gated Catalog Detection:** `IsCursorModelCatalog(models, profile)` respects `ModelProfile == "cursor"` (`internal/swarm/host_models.go` and `internal/swarm/cost.go`) so Cursor enterprise policies restricted to `gpt-*` models never misclassify as OpenAI Codex.
- **Concrete Cross-Family Pairing:** `inferModelFamily` recognizes `composer`, `google`, `anthropic`, and `openai` while excluding `"auto"` from `cross_family` witness selection so Cursor's `"auto"` router never satisfies a cross-family requirement without a concrete distinct family.
- **Comlink v3 Federation Fallback:** When local vendor families are policy-restricted, `require_strict_cross_family: true` routes witness tasks onto verified Comlink v3 `verifier_farm` peers (`PreferredHostKind` / `RequiredHostKind`).
- **Read-only CLI verifier / mid-session switch:** Use `agent: "synthesizer"` with `permission_policy: "bounded_research"` while keeping `role: "verifier"`; switch waiting models via `nex_worker_manage(action="switch_model", name=..., model=...)`.

## Single-Call Task Declaration & Multi-Pool Spawn Example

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
  {"name": "t0_map", "purpose": "Map target files", "acceptance_criteria": "<=80 line inventory", "cost_tier": "trivial", "read_only": true, "required_agent": "micro-shard-scout", "witnesses": ["ver-claude", "ver-gemini"]},
  {"name": "t1_impl", "purpose": "Implement scoped fix", "acceptance_criteria": "Clean diff & checks", "cost_tier": "standard", "depends_on": ["t0_map"], "witnesses": ["ver-claude", "ver-gemini"]},
  {"name": "t2_arch", "purpose": "Integrate & harden", "acceptance_criteria": "Verified cross-module invariants", "cost_tier": "complex", "depends_on": ["t1_impl"], "witnesses": ["ver-claude-max", "ver-gemini-complex"]}
])
nex_worker_spawn(pools=[
  {"name": "ver-claude", "role": "verifier", "model": "claude-4.6-sonnet", "n": 1, "start_parked": true, "brief": "Cross-family Anthropic witness (trivial/standard)"},
  {"name": "ver-gemini", "role": "verifier", "model": "gemini-3-flash", "n": 1, "start_parked": true, "brief": "Cross-family Google witness (trivial/standard)"},
  {"name": "ver-claude-max", "role": "verifier", "model": "claude-4.6-opus-max", "n": 1, "start_parked": true, "brief": "Cross-family Anthropic witness (complex)"},
  {"name": "ver-gemini-complex", "role": "verifier", "model": "gemini-3-flash", "n": 1, "start_parked": true, "brief": "Cross-family Google witness (complex)"},
  {"name": "scout", "role": "worker", "agent": "micro-shard-scout", "model": "composer-2-fast", "n": 2, "task_prefix": "t0_", "brief": "Atomic <=3-file / single-check read-only trivial shards"},
  {"name": "std", "role": "worker", "model": "gemini-3-flash", "n": 2, "task_prefix": "t1_", "brief": "Standard Cursor execution worker pool"},
  {"name": "builder", "role": "worker", "model": "auto", "n": 1, "task_prefix": "t2_", "brief": "Complex Cursor lane with Reversible Annealing"}
])
```
