package mcp

import (
	"encoding/json"
	"sync"

	"github.com/WillBeebe/nectere/fari"
	"github.com/WillBeebe/nectere/internal/swarm"
)

// ToolDef matches the MCP 2025-03-26 tools/list Tool schema with optional
// SEP-1865 / Antigravity _meta extensions.
type ToolDef struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
	Meta        map[string]any `json:"_meta,omitempty"`
}

var (
	cachedToolDefinitions = sync.OnceValue(buildToolDefinitions)
	cachedToolsListJSON   = sync.OnceValue(func() json.RawMessage {
		raw, err := json.Marshal(struct {
			Tools []ToolDef `json:"tools"`
		}{Tools: cachedToolDefinitions()})
		if err != nil {
			return json.RawMessage(`{"tools":[]}`)
		}
		return json.RawMessage(raw)
	})
)

// ToolDefinitions returns the Nectere Nexum Swarm MCP tools (cached once via sync.OnceValue).
func ToolDefinitions() []ToolDef {
	return cachedToolDefinitions()
}

// ToolDefinitionsListJSON returns the pre-marshaled {"tools":[...]} JSON payload
// for MCP tools/list responses, cached once via sync.OnceValue.
func ToolDefinitionsListJSON() json.RawMessage {
	return cachedToolsListJSON()
}

func buildToolDefinitions() []ToolDef {
	obj := func(props map[string]any, required ...string) map[string]any {
		s := map[string]any{
			"type":       "object",
			"properties": props,
		}
		if len(required) > 0 {
			s["required"] = required
		}
		return s
	}
	str := func(desc string) map[string]any { return map[string]any{"type": "string", "description": desc} }
	enumStr := func(desc string, values ...string) map[string]any {
		return map[string]any{"type": "string", "enum": values, "description": desc}
	}
	boolP := func(desc string) map[string]any { return map[string]any{"type": "boolean", "description": desc} }
	intP := func(desc string) map[string]any { return map[string]any{"type": "integer", "description": desc} }
	numP := func(desc string) map[string]any { return map[string]any{"type": "number", "description": desc} }
	strArr := func(desc string) map[string]any {
		return map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": desc}
	}
	intArr := func(desc string) map[string]any {
		return map[string]any{"type": "array", "items": map[string]any{"type": "integer"}, "description": desc}
	}

	roleReqItem := obj(map[string]any{
		"role":          str("Domain role name required on voters' AccordPermitVote grants"),
		"min_approvals": intP("Minimum approving voters holding this role (default 1)"),
		"min_weight":    intP("Optional minimum approval weight from voters holding this role"),
	}, "role")

	evidencePredicateItem := obj(map[string]any{
		"evidence_id":    str("Declared evidence_tasks slot ID to evaluate"),
		"op":             str("GuardOp: attested | not_attested | outcome_in | artifact_slot | no_witness_dissent | has_witness_dissent | witness_reviewed | witness_approved | participant_present | authority_match | disposition_in | min_generation"),
		"outcomes":       strArr("For outcome_in: allowed TaskOutcome values (accepted, rejected, incomplete, breached)"),
		"slot":           str("For artifact_slot: required output slot name"),
		"digest":         str("For artifact_slot: optional expected 64-char SHA-256 hex digest"),
		"actor_id":       str("For witness_reviewed/witness_approved/participant_present/authority_match: swarm member name or 64-char public ID"),
		"dispositions":   strArr("For disposition_in: allowed disposition strings"),
		"min_generation": intP("For min_generation: minimum TaskHandoff lease generation"),
	}, "evidence_id", "op")

	optionGuardSchema := map[string]any{
		"type":        "object",
		"description": "OptionGuard satisfied iff every all_of predicate holds AND (when any_of is non-empty) at least one any_of predicate holds",
		"properties": map[string]any{
			"all_of": map[string]any{
				"type":        "array",
				"description": "Predicates that must ALL hold (AND)",
				"items":       evidencePredicateItem,
			},
			"any_of": map[string]any{
				"type":        "array",
				"description": "Predicates where AT LEAST ONE must hold when non-empty (OR)",
				"items":       evidencePredicateItem,
			},
		},
	}

	optionBindingSchema := map[string]any{
		"type":        "object",
		"description": "OptionBinding committing an option to a disposition, TaskSpec, or ProtocolSpec",
		"properties": map[string]any{
			"kind":            str("BindingKind: disposition (default), task_spec, or protocol_spec"),
			"disposition":     str("For kind=disposition: policy disposition (continue, remediate, retry, hold, refuse, renegotiate)"),
			"task_spec":       map[string]any{"type": "object", "description": "For kind=task_spec: Nexum TaskSpec committed by this option"},
			"protocol_spec":   map[string]any{"type": "object", "description": "For kind=protocol_spec: Nexum ProtocolSpec committed by this option"},
			"action_hash":     str("Optional deterministic action hash for kind=disposition"),
			"parameters_hash": str("Optional deterministic parameters hash for kind=disposition"),
		},
	}

	contextRefItem := obj(map[string]any{
		"task_name":     str("Upstream/sibling task name whose artifact slot provides advisory non-blocking context"),
		"slot":          str("Optional artifact slot name on task_name (default 'output')"),
		"blackboard_id": str("Optional blackboard entry ID providing advisory context"),
		"note":          str("Optional short hint explaining why this reference is relevant"),
	})

	depItem := obj(map[string]any{
		"task_name": str("Upstream task name"),
		"input":     str("Optional input slot label"),
		"outcome":   str("Required outcome: accepted (default), incomplete, or rejected"),
		"slot":      str("Artifact slot name (default 'output')"),
		"on_skip":   str("Optional soft-dependency handling: '' (strict, default) or 'continue' (unlock if upstream is skipped, cancelled, superseded, or bypassed)"),
	}, "task_name")

	gateDepItem := obj(map[string]any{
		"gate_id":        str("Accord gate_id"),
		"required_phase": str("decided (default), deadlocked, or expired"),
		"option_id":      str("Required winning option_id when required_phase=decided"),
	}, "gate_id")

	const counterexampleDescription = "Pin an independently approved Instantia claim SHA-256. Submit the signed evidence JSON as content. Only no_counterexample_in_suite passes the installed calendar checks."
	taskBatchItem := obj(map[string]any{
		"name":                  str("Unique task slug"),
		"purpose":               str("Concrete task objective"),
		"acceptance_criteria":   str("Explicit verification criteria"),
		"reproduction_sha256":   str("Pin a staged Testis policy. Submit sha256:<owner digest> as content. Nectere verifies both builds and publishes the verified binary and reproduction proof to this swarm."),
		"aggregation_sha256":    str("Pin a Concordia study, lab keys and thresholds. Submit the full approved aggregation JSON as content. Nectere verifies the summaries and publishes the aggregate and aggregation evidence."),
		"counterexample_sha256": str(counterexampleDescription),
		"cost_tier":             str("Optional complexity/cost tier (auto-classified when omitted: read_only/recon/explore/audit -> trivial, test/doc/fmt/config/chore -> standard, unclassified untagged -> flash-next on auto): trivial (flash-lite; quota fallback: flash-next; balanced R1 anneal eligible) | standard (flash-next primary; spillover: flash / pro) | complex (pro / flash-next width-aware routing, annealing down to flash-next) | critical (pro-max / pro-next, offloading overflow to flash-next / pro with fallback)"),
		"required_agent":        str("Optional required agent archetype restricting auto-dispatch, next_ready claims, and steals to matching members"),
		"reserve_for_agent":     str("Alias for required_agent"),
		"capability_tags":       strArr("Optional required capability tags matched against worker capabilities"),
		"owned_paths":           strArr("Optional exclusive shared-filesystem path leases (files or dir/** globs)"),
		"read_paths":            strArr("Optional shared-filesystem read-only path leases"),
		"read_only":             boolP("Explicitly allow empty owned_paths on workspace=inherit child tasks"),
		"heavy_compute":         boolP("Mark this task as CPU/RAM/disk-intensive (builds, race tests, benchmarks, fuzz, cross-compiles) for ScoreHost Mode A remote offloading (auto-inferred when omitted)"),
		"outputs":               strArr("Output slot names (supports multi-slot contribution outputs)"),
		"witnesses":             strArr("Required independent witness member names"),
		"dissent_policy":        str("block_fast (default when >=2 witnesses), block, or record"),
		"depends_on":            map[string]any{"type": "array", "items": depItem},
		"context_refs":          map[string]any{"type": "array", "items": contextRefItem},
		"gate_dependencies":     map[string]any{"type": "array", "items": gateDepItem},
	}, "name", "purpose")

	taskNameOrItemSchema := map[string]any{
		"type":        "array",
		"description": "Batch mode: list of task names OR {task_name, swarm_id?, slot?} objects to read and SHA-256 verify in one call",
		"items": map[string]any{
			"oneOf": []any{
				map[string]any{"type": "string"},
				obj(map[string]any{
					"task_name": str("Reported/finalized task name"),
					"swarm_id":  str("Optional per-item target swarm ID"),
					"slot":      str("Optional per-item output slot name"),
				}, "task_name"),
			},
		},
	}
	digestOrItemSchema := map[string]any{
		"type":        "array",
		"description": "Batch mode: list of 64-char SHA-256 digests (or 12+ char prefixes) OR {digest, swarm_id?} objects to read and verify in one call",
		"items": map[string]any{
			"oneOf": []any{
				map[string]any{"type": "string"},
				obj(map[string]any{
					"digest":   str("64-char hex SHA-256 artifact digest or unique 12+ char hex prefix"),
					"swarm_id": str("Optional per-item target swarm ID"),
				}, "digest"),
			},
		},
	}

	const modelSelection = "Optional model ID or alias from nex_worker_manage(action=models). Workers default to omitted/'auto' (inherit task cost_tier) or 'auto:<tier>' (trivial/standard/complex/critical). A concrete model on a worker is a soft starting hint (spillover, annealing, and tapering eligible) unless strict_model_pin=true or allow_spillover=false; verifiers and Codex explicit pins stay hard-pinned. Codex picks an available model/effort; Antigravity uses its quota-aware cascade."
	const allowSpilloverDesc = "Allow automatic cross-bucket/cross-model quota & congestion spillover. Enabled by default for auto/flash-lite, verifiers, and soft concrete worker models; pass false on a concrete worker model to hard-pin it (conflicts with strict_model_pin=true)."
	const strictModelPinDesc = "Hard-pin a concrete non-auto worker model (disables spillover, annealing, and tapering; conflicts with allow_spillover=true). No effect on omitted/'auto' models; verifiers and Codex explicit pins already hard-pin."
	memberSpecProps := map[string]any{
		"name":                    str("Lowercase unique member name (e.g. ver-a, coder-1)"),
		"role":                    str("Role: worker (default), verifier (read-only witness/voter), planner, or attenuated sub-role (broker, healer, operator, accord_compiler, actuator)"),
		"agent":                   str("Optional custom agent name (defaults to nexum-worker, nexum-verifier, or liveness-deadlock-healer; resolves role/quota_class/capability_tags via AgentRegistry)"),
		"quota_class":             str("Optional quota_class override: zero_token, trivial, standard, complex, critical, verifier, or worker"),
		"permissions":             strArr("Optional coordinator-only explicit permission grants: assign_witnesses, external_effects, or steer_l3_l5 (grants RoleOperator scoped L3..L5 nex_steer authority)"),
		"capability_tags":         strArr("Optional capability tags advertised by this member for specialist task matching"),
		"model":                   str(modelSelection),
		"provider_family":         str("Optional target model provider family hint (e.g. 'google', 'anthropic', 'openai', 'composer')"),
		"annealing_mode":          str("Optional per-member Reversible Annealing policy: off, balanced (default when swarm annealing_mode=balanced), or aggressive"),
		"workspace":               str("Workspace mode: inherit (default) or worktree (isolated git worktree + branch)"),
		"transport":               str("Execution transport: local (default Antigravity conversation), comlink (remote federated agent over E2EE Comlink circuit), exec (NC-2 Style #3 zero-LLM-token executable agent with member-scoped execauth token), or auto (auto-selects healthiest verified Comlink v2 peer via SelectBestRemotePeer and falls back fail-closed to local when 0 verified v2 peers exist)"),
		"comlink_peer":            str("Remote 128-char Comlink number, saved contact name, or 'auto' (SelectBestRemotePeer / PickHostForTask; defaults to 'auto' when omitted with transport=comlink or transport=auto)"),
		"host_kind":               str("Optional hard remote host kind requirement for cross-host placement (e.g. 'cursor', 'claude', 'codex', 'opencode', 'antigravity')"),
		"preferred_host_kind":     str("Optional soft remote host kind preference for Comlink peer selection (e.g. 'cursor', 'claude', 'codex', 'opencode', 'antigravity')"),
		"required_host_kind":      str("Optional hard remote host kind requirement for Comlink peer selection; fails closed if no eligible online peer advertises this host kind"),
		"placement_policy":        enumStr("Optional per-member mesh placement policy override: auto_resource (default), prefer_mesh, local_only, or mesh_only", MeshPlacementAutoResource, MeshPlacementPreferMesh, MeshPlacementLocalOnly, MeshPlacementMeshOnly),
		"fork_from":               str("Optional existing member name whose conversation history to fork"),
		"permission_policy":       str("Optional per-member override: yolo, bounded_research, or strict"),
		"brief":                   str("Concrete assignment brief and definition of done"),
		"task_prefix":             str("Optional task name prefix bound to this worker/integrator pool for auto-dispatch (e.g. 'integ_')"),
		"task_name":               str("Optional single existing task name to lease immediately to this member"),
		"witness":                 str("Optional single witness override when claiming task_name (omit to preserve declared task witnesses)"),
		"witnesses":               strArr("Optional plural independent witness member names when claiming task_name"),
		"witness_strategy":        str("Optional witness selection strategy: least_loaded (default), cross_family (guarantees >=1 Anthropic + >=1 Google least-loaded), round_robin, or all_verifiers"),
		"witness_count":           intP("Optional number of independent witnesses to auto-select (defaults to 2 for cross_family, 1 otherwise)"),
		"start_parked":            boolP("Enroll parked with zero cold-start LLM turn until first wake (defaults true for verifiers when no task is reported; pass false to boot immediately)"),
		"allow_spillover":         boolP(allowSpilloverDesc),
		"strict_model_pin":        boolP(strictModelPinDesc),
		"subscriptions":           strArr("Optional scoped channel subscriptions (auto-merged with contracts, hazards, and claimed task channels)"),
		"scoped_paths":            strArr("Optional relative paths for scoped dirty snapshot / disjoint worktree creation when workspace='worktree'"),
		"include_dirty_paths":     boolP("When workspace='worktree' and scoped_paths[] is set, snapshot only matching dirty files via temporary GIT_INDEX_FILE without mutating main HEAD or .git/index"),
		"allow_disjoint_dirty":    boolP("Allow worktree creation when base checkout has dirty files disjoint from scoped_paths (auto-enabled when scoped_paths[] is set)"),
		"node_selector":           str(nodeSelectorDesc),
		"preferred_node_selector": str(preferredNodeSelectorDesc),
		"tolerations":             str(tolerationsDesc),
	}
	memberSpecItem := obj(memberSpecProps, "name", "brief")
	poolSpecProps := make(map[string]any, len(memberSpecProps)+4)
	for k, v := range memberSpecProps {
		poolSpecProps[k] = v
	}
	poolSpecProps["n"] = intP("Optional homogeneous worker count for this pool")
	poolSpecProps["count"] = intP("Alias for n")
	poolSpecProps["tasks"] = strArr("Optional list of task names to shard across members in this pool")
	poolSpecProps["witness_pool"] = strArr("Optional verifier pool distributed across tasks[] in this pool")
	poolSpecItem := obj(poolSpecProps)

	return []ToolDef{
		{
			Name:        "nex_swarm_init",
			Description: "Initialize an encrypted Nexum swarm as @coordinator. New local roots use Cogitamus to sign a read-only task graph by default. Inspect the returned tasks before adding more. Use planner=manual to declare your own graph. Remote hosts and nested children use manual planning. Default permission_policy is yolo. Enable auto_settle for automated settlement and dispatch. The dynamic_model_policy supports parent-driven mid-task tapering for local and remote workers.",
			Meta: map[string]any{
				"ui": map[string]any{
					"resourceUri": MCPAppSwarmCardURI,
				},
				"ui/resourceUri":             MCPAppSwarmCardURI,
				"openai/outputTemplate":      MCPAppSwarmCardURI,
				"openai/widgetAccessible":    true,
				"openai/widgetPrefersBorder": true,
			},
			InputSchema: obj(map[string]any{
				"title":        str("Short human-readable swarm title"),
				"goal_purpose": str("Overarching swarm objective committed into Nexum GoalSpec"),
				"planner":      enumStr("New local roots default to cogitamus. The coordinator signs read-only tasks from the goal and constraints. Use manual for an empty task graph or when supplying your own tasks. Remote and nested swarms support manual only.", swarm.PlannerCogitamus, "manual"),
				"refine_plan":  boolP("Only with explicit planner=cogitamus, allow the configured loopback model to review the goal, constraints and updated signed graph in the background. Each review question may add one dependent read-only task. Empty answers leave the graph unchanged. Errors and superseded plans stop the sequence."),
				"refinement_passes": map[string]any{
					"type": "integer", "minimum": 1, "maximum": swarm.MaxRefinementPasses,
					"description": "Optional pass limit when refine_plan=true. Defaults to three passes.",
				},
				"delivery_targets": map[string]any{
					"type": "array", "maxItems": 8,
					"description": "Optional delivery checklist for the local root coordinator. Each exact target is stored as a digest. Declarations do not authorize or initiate an effect.",
					"items": obj(map[string]any{
						"namespace":             enumStr("External effect namespace", "release", "git_push", "ci", "webhook"),
						"target":                str("Exact external effect target, 1–1024 bytes. Do not include credentials."),
						"expected_input_sha256": str("Optional SHA-256 of the canonical JSON effect payload."),
						"required":              boolP("Required for delivery (default true)."),
					}, "namespace", "target"),
				},
				"constraints":                     str("Optional explicit constraints committed by hash into GoalSpec"),
				"permission_policy":               str("Default worker permission policy: yolo (default), bounded_research, or strict"),
				"placement_policy":                enumStr("Swarm-wide mesh placement policy: auto_resource (default: keep light work local when idle and offload HeavyCompute/degraded hosts), prefer_mesh, local_only, or mesh_only", MeshPlacementAutoResource, MeshPlacementPreferMesh, MeshPlacementLocalOnly, MeshPlacementMeshOnly),
				"auto_settle":                     boolP("Enable autonomous engine-level Nexum settlement on unanimous witness approval and automatic gen+1 rework on blocking dissent (up to max_auto_rework), eliminating coordinator round-trips"),
				"auto_dispatch":                   boolP("Automatically claim and wake idle parked workers/integrators when downstream tasks unlock (defaults true when auto_settle=true)"),
				"auto_escalate":                   boolP("Automatically re-heat annealed workers (including balanced R1 read_only/trivial lanes and complex workers annealed down to flash-next) or promote a worker one rung up escalation_ladder (default: flash-lite -> flash -> pro -> pro-max, with quota/congestion spillover across tiers) on blocking witness dissent or active-lease IDLE stall (defaults true whenever auto_settle=true)"),
				"escalation_ladder":               strArr("Custom ordered model escalation ladder (defaults to ['flash-lite', 'flash', 'pro', 'pro-max'] when auto_escalate=true)"),
				"max_auto_rework":                 intP("Maximum automatic gen+1 rework cycles on blocking witness dissent when auto_settle=true before escalating to @coordinator (default 3)"),
				"infra_retry_budget":              intP("Separate maximum automatic gen+1 retry cycles for infrastructure/remote/auth/code_sync failures when auto_settle=true without burning max_auto_rework or escalating worker models (default 3)"),
				"annealing_mode":                  str("Top-down Reversible Intelligence Annealing mode: balanced (default when auto_settle=true; steps workers down at safe dispatch/claim boundaries after contracts/tasks/steps (6 for read_only/trivial, 12 default)/WTU context, allowing R1 flash-lite annealing on read_only/trivial tasks while preserving a Rank-2 warm-lease floor for writable standard+ work and symmetrically re-heating on escalation), aggressive (allows R1 lite floor broadly & 48k WTU offload), or off"),
				"auto_depth_decay":                boolP("Enable automatic Spatial Depth Decay on nested child swarms (defaults true when auto_settle=true and annealing_mode != 'off'; sets child MaxCostTierRank = max(2, parentRank-1) at depth <= 2, Rank 2 at depth >= 3, and Rank 1 when read_only=true or parent task is read_only+trivial)"),
				"parent_mid_task_comlink_enabled": boolP("Shorthand to enable or disable parent-driven mid-task tapering for remote Comlink workers (default true; equivalent to dynamic_model_policy.parent_mid_task_comlink_enabled and preserves inherited parent dynamic_model_policy fields on nested child swarms)"),
				"wtu_offload_ctx_tokens":          intP("Estimated context token threshold above which WTU-metered workers soft-offload to call-metered Flash capacity (default 80000; 48000 in aggressive mode)"),
				"default_witness_strategy":        str("Swarm-wide default witness strategy when tasks omit explicit witnesses: least_loaded (default), cross_family (guarantees >=1 Anthropic + >=1 Google), round_robin, or all_verifiers"),
				"default_witness_count":           intP("Swarm-wide default number of independent witnesses per task (default 2 when default_witness_strategy=cross_family, 1 otherwise)"),
				"require_strict_cross_family":     boolP("Opt-in strict cross-family enforcement: block/error instead of automatically cascading 3P-exhausted verifiers to equivalent-rank checkpoint-diverse Google models (default false)"),
				"guided_review":                   boolP("Opt-in per-swarm guided review safeguards: refuse implicit @coordinator witness fallback, silent witness count clipping, strict cross-family/quorum weakening, pre-claim pinned verifier rotation, and partial-pin rework for this swarm independent of NECTERE_GUIDED_REVIEW (default false; NECTERE_GUIDED_REVIEW=1 always wins; unsupported with host_peer)"),
				"allow_prefix_steal_after_sec":    intP("Seconds a prefix-dedicated ready task may wait before idle capable workers outside its TaskPrefix pool may steal it (default 0 = disabled)"),
				"auto_pause_policy": func() map[string]any {
					s := obj(map[string]any{
						"max_failed_tasks":            intP("Auto-pause swarm when failed tasks >= max_failed_tasks (0 = disabled)"),
						"max_issue_ratio":             numP("Auto-pause swarm when issue_count / effective_total >= max_issue_ratio in [0.0, 1.0] (0 = disabled)"),
						"pause_on_tampered_rationale": boolP("Auto-pause swarm when any Accord reports tampered rationales"),
					})
					s["description"] = "Optional opt-in circuit-breaker thresholds evaluated atomically in auto-dispatch"
					return s
				}(),
				"dynamic_model_policy": func() map[string]any {
					s := obj(map[string]any{
						"mode":                            enumStr("Dynamic model tapering mode: off, shadow (default), ab (deterministic A/B treatment split), or active", "off", "shadow", "ab", "active"),
						"experiment_id":                   str("Optional experiment ID used to salt deterministic A/B arm assignment and tag taper trials (empty falls back to default dynamic-model-taper-v1; max 128 bytes, no control chars)"),
						"min_conf_thinking":               numP("Minimum confidence in (0, 1] required for thinking-effort taper decisions (default 0.68)"),
						"min_conf_model":                  numP("Minimum confidence in (0, 1] required for model-tier taper decisions (default 0.75)"),
						"min_conf_escalate":               numP("Minimum confidence in (0, 1] required for escalation decisions (default 0.75)"),
						"min_model_calls_before_taper":    intP("Minimum model calls (>= 1) before tapering may evaluate (default 2)"),
						"min_steps_before_taper":          intP("Minimum execution steps (>= 1) before tapering may evaluate (default 6)"),
						"check_interval_calls":            intP("Model-call cadence (>= 1) between taper checks (default 2)"),
						"check_interval_steps":            intP("Step cadence (>= 1) between taper checks (default 6)"),
						"switch_cooldown_sec":             intP("Minimum cooldown in seconds (>= 1) between dynamic model switches (default 30)"),
						"max_switches_per_gen":            intP("Maximum dynamic model switches (>= 1) permitted per task generation (default 2)"),
						"sync_decision_timeout_ms":        intP("Synchronous taper decision timeout in milliseconds (>= 1; default 2500)"),
						"treatment_pct":                   intP("Deterministic A/B treatment arm percentage in [0, 100] (default 50)"),
						"safe_step_gate":                  boolP("Require a safe-step boundary before applying mid-turn switches (default true)"),
						"start_routing_enabled":           boolP("Enable dynamic model policy routing at worker start/dispatch boundaries (default true)"),
						"graph_propagation_enabled":       boolP("Propagate dynamic model policy signals across dependent swarm graph tasks (default true)"),
						"allow_lite_tail":                 boolP("Allow tapering into lite-tier models during tail execution (default false)"),
						"parent_mid_task_comlink_enabled": boolP("Enable parent-driven mid-task tapering for remote Comlink workers using cached remote progress and safe-step remote switches (default true)"),
						"cache_break_even_gate":           boolP("Block downward mid-task switches whose immediate KV-cache re-prefill bust cost exceeds expected remaining savings (default true; never blocks escalations)"),
						"single_jump_on_cache_bust":       boolP("When a warm cache-busting downward switch is allowed, jump directly to the lowest eligible rung above the task rank floor in one switch instead of staircasing (default true)"),
						"cross_tier_escalation":           boolP("Allow upward escalation to cross from the top rung of a cheaper checkpoint onto a higher-tier model when stuck (default true; never crosses provider family for verifiers)"),
						"escalation_all_roles":            boolP("Allow opt-in same-family upward-only mid-task escalation for verifiers in addition to worker-like roles (default false; never downgrades verifiers or interrupts coordinators)"),
					})
					s["additionalProperties"] = false
					s["description"] = "Optional per-swarm dynamic thinking-effort and model-tier tapering policy with confidence/cooldown gates and deterministic A/B splits. Parent-driven mid-task tapering is enabled by default for both local and remote Comlink workers (parent_mid_task_comlink_enabled=true) and is recommended to maximize quality-safe cost savings across federated swarms. Note: thinking_effort vs model_tier experiment categories remain strictly isolated automatically by model classification."
					return s
				}(),
				"constitutional_l0": str("Optional immutable Layer-0 constitutional rule text locked at swarm initialization (protected by ErrConstitutionalLock)"),
				"host_peer":         str("Remote Comlink peer number or approved contact name. Creates the swarm on that host and attaches this conversation. Pass the returned swarm_id explicitly to subsequent task, worker and status calls. transport=local on that swarm runs workers on the remote host."),
				"path_lease_mode":   str("Shared-filesystem path lease mode on ReportWork: downgrade_to_read_on_report (default), hold_through_review, or release_on_report"),
				"workspace_uris":    strArr("Optional workspace file:// URIs (defaults to current workspace)"),
				"parent_swarm_id":   str("Optional parent swarm ID when sprouting a nested child swarm"),
				"child_request_id":  str("Optional stable ID for a nested child creation when operation journaling is enabled. Reuse it with the original request after a lost acknowledgement."),
				"parent_task_name":  str("Optional parent task name whose active lease authorizes this nested child swarm"),
				"read_only":         boolP("Mark this swarm (particularly nested child swarms) as read-only so automatic Spatial Depth Decay sets MaxCostTierRank = 1 (flash-lite) and read-only auto-routing favors trivial/lite capacity"),
				"budget_share":      intP("Optional child TreeBudget share in basis points (0..10000; default 0 = draw from shared root pool)"),
				"inherit_verifiers": boolP("For nested child swarms: lazily attach ancestor verifier pool on demand (default true)"),
				"idle_ttl_seconds":  intP("Inactivity TTL in seconds before reaping idle child swarm (default 900; paused while admission-queued)"),
				"ttl_seconds":       intP("Optional hard wall-clock TTL in seconds for child swarm (default 0 = disabled)"),
				"path_envelope":     strArr("Optional narrowed sub-path envelope for nested child swarm tasks (relative paths/globs under parent owned_paths)"),
				"recursion_policy": obj(map[string]any{
					"max_depth":               intP("Maximum nesting depth (1..10)"),
					"max_children_per_node":   intP("Maximum children per parent swarm (1..20)"),
					"max_active_swarms":       intP("Maximum active swarms across the tree (1..500)"),
					"max_tree_members":        intP("Maximum unique members across the tree (1..4096)"),
					"max_concurrent_active":   intP("Maximum concurrent active members across the tree (1..4096)"),
					"max_cost_tier_rank":      intP("Maximum cost tier rank (1..4)"),
					"default_child_share_bps": intP("Default child share in basis points (0..10000)"),
					"idle_ttl_seconds":        intP("Default child idle TTL seconds"),
					"ttl_seconds":             intP("Default child hard TTL seconds"),
					"allow_parallel_branches": boolP("Allow multiple active child swarms under the same parent task"),
				}),
				"tree_budget": obj(map[string]any{
					"max_tokens":          intP("Shared root token ceiling across the swarm tree"),
					"max_weighted_units":  intP("Shared root weighted-unit ceiling across the swarm tree"),
					"optional_cap_tokens": intP("Optional child token cap"),
					"optional_cap_units":  intP("Optional child weighted-unit cap"),
				}),
				"goal_store_mode":   str("Goal store mode: default (v2) or sharded (Nexum v3 ShardedGoalStore; also selectable via NECTERE_GOAL_STORE=sharded)"),
				"shard_count":       intP("ShardedGoalStore partition count (enables sharded mode when >0; e.g. 64 or 256)"),
				"protocol_version":  intP("Protocol version: 2 (default ProtocolV2) or 3 (Nexum v3 ProtocolSpecV3, CausalSoD, streaming reports)"),
				"consensus_mode":    str("Authority consensus mode: single (default), majority (Raft), or bft (HotStuff BFT)"),
				"threshold_t":       intP("Optional swarm default (t,n)-Threshold Paillier quorum t (>=2)"),
				"threshold_n":       intP("Optional swarm default (t,n)-Threshold Paillier authority count n (>=t)"),
				"authority_members": strArr("Optional swarm member names forming the Raft/HotStuff BFT AuthorityCluster (defaults to ['coordinator'] when omitted under majority/bft)"),
			}, "goal_purpose"),
		},
		{
			Name:        "nex_swarm_status",
			Description: "Inspect the live Nexum Swarm roster, models, active TaskLeases, ready tasks (CoordinationStore.ReadyTasks), unified effective_stats & orphan_hints, DiscoverSwarmGoal reclaimable/dependency/gate mismatch diagnostics, open Accords, and Zero-HITL attention log. ONLY call from a conversation that started or is actively enrolled in a Nexum Swarm (never call for unrelated sibling swarms shown in <nectere_workspace>).",
			Meta: map[string]any{
				"antigravity/alwaysLoad":  true,
				"openai/widgetAccessible": true,
			},
			InputSchema: obj(map[string]any{
				"swarm_id":      str("Optional swarm ID (inferred from current conversation when omitted)"),
				"after_seq":     intP("Previous swarm.board_seq returned by status. Pair with wait_seconds to keep the current conversation waiting for board activity."),
				"status_digest": str("Pass 'start' for a full status with a digest. Echo it with after_seq for a short unchanged reply when coordination is unchanged. Ignores heartbeat and sampling counters. Omit for a full refresh."),
				"include_quota": boolP("Include owning harness quota pools, remaining percentages, resets, member assignments and observed tree tokens. Shared readings can include concurrent work."),
				"wait_seconds":  intP("Wait for a change from after_seq for up to 1–20 seconds. Default 0 returns immediately. Paused or finished swarms return immediately."),
			}),
		},
		{
			Name:        "nex_worker_spawn",
			Description: "Spawn a named worker/verifier/planner, a homogeneous or task-sharded batch (via n or tasks[]), or a heterogeneous roster (via members[], enrolling verifiers first and booting workers concurrently, max 2048) with persistent Ed25519 identities, dynamic model selection, optional start_parked enrollment, scoped channel subscriptions, task_prefix pool binding, git worktree isolation, and atomic task claims.",
			InputSchema: obj(map[string]any{
				"swarm_id":                str("Optional swarm ID (inferred from conversation)"),
				"name":                    str("Lowercase worker name or base prefix when n>1 or tasks[] is set (required unless members[] or pools[] is provided)"),
				"members":                 map[string]any{"type": "array", "description": "Heterogeneous batch spawn list (max 2048): enrolls verifiers first (default start_parked=true), then boots workers/planners concurrently", "items": memberSpecItem},
				"pools":                   map[string]any{"type": "array", "description": "Compact multi-pool batch spawn list (max 2048 total members): spawns multiple verifier and cost-tiered worker pools concurrently in ONE RPC (each item accepts name, role, model, provider_family, annealing_mode, n/count, tasks[], task_prefix, brief, transport, comlink_peer, host_kind, preferred_host_kind, required_host_kind, placement_policy, node_selector, preferred_node_selector, tolerations, start_parked, allow_spillover, strict_model_pin, workspace, subscriptions[])", "items": poolSpecItem},
				"n":                       intP("Optional homogeneous worker count (spawns <name>-1..<name>-N concurrently, max 2048; also accepts count alias)"),
				"tasks":                   strArr("Optional list of task names to shard across <name>-1..<name>-K (each claims one task atomically, max 2048)"),
				"role":                    str("Role: worker (default), verifier (read-only witness/voter), planner, or attenuated sub-role (broker, healer, operator, accord_compiler, actuator)"),
				"agent":                   str("Optional custom agent name (defaults to nexum-worker, nexum-verifier, or liveness-deadlock-healer; resolves role/quota_class/capability_tags via AgentRegistry)"),
				"quota_class":             str("Optional quota_class override: zero_token, trivial, standard, complex, critical, verifier, or worker"),
				"permissions":             strArr("Optional coordinator-only explicit permission grants: assign_witnesses, external_effects, or steer_l3_l5 (grants RoleOperator scoped L3..L5 nex_steer authority)"),
				"capability_tags":         strArr("Optional capability tags advertised by this member for specialist task matching"),
				"model":                   str(modelSelection),
				"provider_family":         str("Optional target model provider family hint (e.g. 'google', 'anthropic', 'openai', 'composer')"),
				"annealing_mode":          str("Optional per-member Reversible Annealing policy: off, balanced, or aggressive (defaults to swarm annealing_mode)"),
				"workspace":               str("Workspace mode: inherit (default) or worktree (isolated git worktree + branch)"),
				"transport":               str("Execution transport: local (default), comlink (remote federated worker/verifier over E2EE Comlink circuit), exec (NC-2 Style #3 zero-LLM-token executable agent), or auto (auto-selects healthiest verified Comlink v2 peer via SelectBestRemotePeer and falls back fail-closed to local when 0 verified v2 peers exist)"),
				"comlink_peer":            str("Remote 128-char Comlink number, saved contact name, or 'auto' (SelectBestRemotePeer / PickHostForTask; defaults to 'auto' when omitted with transport=comlink or transport=auto)"),
				"host_kind":               str("Optional hard remote host kind requirement for cross-host placement (e.g. 'cursor', 'claude', 'codex', 'opencode', 'antigravity')"),
				"preferred_host_kind":     str("Optional soft remote host kind preference for Comlink peer selection (e.g. 'cursor', 'claude', 'codex', 'opencode', 'antigravity')"),
				"required_host_kind":      str("Optional hard remote host kind requirement for Comlink peer selection; fails closed if no eligible online peer advertises this host kind"),
				"placement_policy":        enumStr("Mesh placement policy override: auto_resource (default), prefer_mesh, local_only, or mesh_only (fail closed when 0 eligible peers)", MeshPlacementAutoResource, MeshPlacementPreferMesh, MeshPlacementLocalOnly, MeshPlacementMeshOnly),
				"node_selector":           str(nodeSelectorDesc + " (top-level default for every spawned member/pool)"),
				"preferred_node_selector": str(preferredNodeSelectorDesc + " (top-level default)"),
				"tolerations":             str(tolerationsDesc + " (top-level default)"),
				"fork_from":               str("Optional existing member name whose conversation history to fork"),
				"permission_policy":       str("Optional override: yolo, bounded_research, or strict"),
				"brief":                   str("Concrete assignment brief and definition of done (required unless members[] is provided)"),
				"task_prefix":             str("Optional task name prefix bound to this worker/integrator pool for auto-dispatch (e.g. 'integ_')"),
				"task_name":               str("Optional single existing task name to lease immediately to this worker"),
				"witness":                 str("Optional single witness override when claiming task_name or tasks[] (omit to preserve declared task witnesses)"),
				"witnesses":               strArr("Optional plural independent witness member names when claiming task_name"),
				"witness_pool":            strArr("Optional verifier pool distributed across batch-spawned tasks[] or members[]"),
				"witness_strategy":        str("Optional witness selection strategy: least_loaded (default), cross_family (>=1 Anthropic + >=1 Google), round_robin, or all_verifiers"),
				"witness_count":           intP("Optional number of independent witnesses to auto-select per claimed task (default 2 for cross_family, 1 otherwise)"),
				"start_parked":            boolP("Skip cold-boot kickoff LLM turn until first wake (defaults true for role=verifier when no task is reported; pass false to boot immediately)"),
				"allow_spillover":         boolP(allowSpilloverDesc),
				"strict_model_pin":        boolP(strictModelPinDesc),
				"subscriptions":           strArr("Optional scoped channel subscriptions (auto-merged with contracts, hazards, and claimed task channels)"),
				"scoped_paths":            strArr("Optional relative paths for scoped dirty snapshot / disjoint worktree creation when workspace='worktree'"),
				"include_dirty_paths":     boolP("When workspace='worktree' and scoped_paths[] is set, snapshot only matching dirty files via temporary GIT_INDEX_FILE without mutating main HEAD or .git/index"),
				"allow_disjoint_dirty":    boolP("Allow worktree creation when base checkout has dirty files disjoint from scoped_paths (auto-enabled when scoped_paths[] is set)"),
			}),
		},
		{
			Name:        "nex_worker_manage",
			Description: "Manage swarm workers and lifecycle: action=models (live model catalog + quota), switch_model, kill (single name or batch names[]/kill_all/kill_role; optionally cascade=true to prune owned child swarms), finish (mark swarm completed/cancelled, optionally kill_members=true and cascade=true), prune (cancel child swarm branch cleanly keeping partial artifacts), merge_child (merge child worktree commits into parent worktree), dismiss_attention (coordinator-only dismissal of superseded non-human-gated alerts), swap_stalled_witness (RoleHealer/coordinator attenuated recovery: kernel-enforces >90s stall, cross-tree witness SoD, RequireStrictCrossFamily, Nexum gen+1 rollover, and Ed25519 signed log), or break_review_pin_livelock (RoleHealer/coordinator attenuated recovery: drops contested review_pin with signed log and drains waiting_paths).",
			InputSchema: obj(map[string]any{
				"swarm_id":            str("Optional swarm ID (for prune: target child swarm ID)"),
				"action":              str("Action: models | switch_model | kill | finish | prune | merge_child | dismiss_attention | swap_stalled_witness | break_review_pin_livelock"),
				"name":                str("Target member name for switch_model, single kill, or merge_child"),
				"names":               strArr("For batch kill: list of member names to terminate concurrently. For switch_model: list of members to switch to the same model (per-member errors are reported, not fatal)"),
				"kill_all":            boolP("For batch kill: terminate all active non-coordinator members"),
				"kill_role":           str("For batch kill: terminate all active members with this role (worker, verifier, planner, broker, healer, operator, accord_compiler, or actuator)"),
				"model":               str("New model label/alias for switch_model"),
				"force":               boolP("For kill: discard uncommitted/unmerged worktree edits. For finish: allow status='completed' even when non-terminal tasks or open accord gates remain"),
				"status":              str("For finish: completed (default) or cancelled"),
				"kill_members":        boolP("For finish: cleanly kill all active non-coordinator members (archiving transcripts) before marking the swarm terminal"),
				"cascade":             boolP("For finish or kill: cascade teardown to active child swarms bottom-up (default true)"),
				"event_id":            str("For dismiss_attention: pending attention event ID (e.g. accord-deadlock-... or rework-exhausted-...)"),
				"task_name":           str("For swap_stalled_witness or break_review_pin_livelock: target task name"),
				"stalled_witness":     str("For swap_stalled_witness: stalled required witness member name (>90s without review)"),
				"replacement_witness": str("For swap_stalled_witness: optional explicit disjoint verifier name (auto-selected when omitted)"),
				"swaps": map[string]any{
					"type":        "array",
					"description": "For swap_stalled_witness batch mode: list of {task_name, stalled_witness, replacement_witness?} swaps applied in order (per-item errors are reported, not fatal; shared reason applies)",
					"items": obj(map[string]any{
						"task_name":           str("Target task name"),
						"stalled_witness":     str("Stalled required witness member name"),
						"replacement_witness": str("Optional explicit disjoint verifier name"),
					}, "task_name", "stalled_witness"),
				},
				"reason":               str("For prune, dismiss_attention, swap_stalled_witness, or break_review_pin_livelock: rationale or superseding context"),
				"keep_partial":         boolP("For prune: close open child tasks with IncompleteReturn and keep partial artifacts (default true)"),
				"child_swarm_id":       str("For merge_child or prune: target child swarm ID"),
				"allow_disjoint_dirty": boolP("For merge_child: allow merging child worktree commits when parent checkout has dirty files disjoint from the child branch diff (default true)"),
			}, "action"),
		},
		{
			Name:        "nex_task_create",
			Description: "Declare one task (via name+purpose) or a batch of tasks (via tasks[], anchored upfront via PlannedDependencies in <=256-task Nexum PlanRevisions) in the Nexum GoalPlan with acceptance criteria, owned/read paths, non-blocking context_refs, multi-slot outputs, pinned upstream dependencies, AccordGate dependencies, and witness dissent policy.",
			InputSchema: obj(map[string]any{
				"swarm_id":              str("Optional swarm ID"),
				"name":                  str("Unique task slug (required for single-task mode)"),
				"purpose":               str("Concrete task objective (required for single-task mode)"),
				"acceptance_criteria":   str("Explicit verification criteria enforced by witness"),
				"reproduction_sha256":   str("Pin a staged Testis policy. Submit sha256:<owner digest> as content. Nectere verifies both builds and publishes the verified binary and reproduction proof to this swarm."),
				"aggregation_sha256":    str("Pin a Concordia study, lab keys and thresholds. Submit the full approved aggregation JSON as content. Nectere verifies the summaries and publishes the aggregate and aggregation evidence."),
				"counterexample_sha256": str(counterexampleDescription),
				"cost_tier":             str("Optional complexity/cost routing tier (auto-classified when omitted: read_only or recon/explore/audit/inventory/summary/extract/lint -> trivial; test/doc/fmt/config/chore without complex signals -> standard; unclassified untagged -> auto routes to flash-next): trivial (flash-lite; quota fallback: flash-next; balanced R1 anneal eligible), standard (flash-next primary; spillover: flash / pro), complex (pro / flash-next width-aware routing, annealing down to flash-next), or critical (pro-max / pro-next, offloading overflow to flash-next / pro)"),
				"required_agent":        str("Optional required agent archetype (e.g. 'security-auditor', 'go-specialist'); restricts auto-dispatch, next_ready claims, and MarkWait steals to matching members"),
				"reserve_for_agent":     str("Alias for required_agent"),
				"capability_tags":       strArr("Optional required capability tags that an assigned worker must advertise"),
				"owned_paths":           strArr("Optional exclusive shared-filesystem path leases (files or dir/** globs) preventing concurrent edits on the same file when parallel workers/integrators share workspace=inherit"),
				"read_paths":            strArr("Optional shared-filesystem read-only path leases (compatible with review_pin and other concurrent readers)"),
				"read_only":             boolP("Explicitly allow empty owned_paths on workspace=inherit child tasks"),
				"heavy_compute":         boolP("Mark this task as CPU/RAM/disk-intensive (builds, race tests, benchmarks, fuzz, cross-compiles) for ScoreHost Mode A remote offloading (auto-inferred via InferHeavyCompute when omitted)"),
				"outputs":               strArr("Output slot names (default ['output']; declare multiple slots like ['output', 'test_patch'] for contribution sub-slots)"),
				"witnesses":             strArr("Required independent witness member names (e.g. ['verifier'])"),
				"dissent_policy":        str("Witness dissent behavior: block_fast (default when >=2 witnesses), block (default when <2 witnesses), or record"),
				"depends_on": map[string]any{
					"type":        "array",
					"description": "Upstream task dependencies pinned by exact SHA-256 TaskHandoff digest (accepts shorthand task-name strings like 't0_01' or objects with optional on_skip='continue')",
					"items":       depItem,
				},
				"context_refs": map[string]any{
					"type":        "array",
					"description": "Non-blocking advisory upstream context references (task artifact slot or blackboard entry ID)",
					"items":       contextRefItem,
				},
				"gate_dependencies": map[string]any{
					"type":        "array",
					"description": "AccordGate dependencies unlocking this task on a terminal Accord outcome",
					"items":       gateDepItem,
				},
				"tasks": map[string]any{
					"type":        "array",
					"description": "Optional batch list of tasks (each with name, purpose, acceptance_criteria, an optional verification digest, cost_tier, heavy_compute, owned_paths, read_paths, read_only, outputs, witnesses, depends_on, context_refs, gate_dependencies, dissent_policy) anchored upfront via PlannedDependencies in <=256-task Nexum PlanRevisions",
					"items":       taskBatchItem,
				},
			}),
		},
		{
			Name:        "nex_task_claim",
			Description: "Claim or assign generation-fenced Nexum TaskLease(s) (ProtocolVersionV2): single task_name, collision-free work-stealing via next_ready=true (optional task_prefix), or batch via claims[] (with optional per-item swarm_id). Enforces strict worker != witness independence and preserves multi-witness declarations.",
			InputSchema: obj(map[string]any{
				"swarm_id":          str("Optional swarm ID"),
				"task_name":         str("Task name to lease (required for single-task mode unless next_ready=true or claims[] is provided)"),
				"assignee":          str("Worker member name (defaults to caller)"),
				"witness":           str("Optional single witness override (omit to preserve declared task witnesses)"),
				"witnesses":         strArr("Optional plural independent witness member names"),
				"witness_strategy":  str("Witness auto-selection strategy when task has no witnesses: least_loaded (default), cross_family (>=1 Anthropic + >=1 Google), round_robin, or all_verifiers"),
				"witness_count":     intP("Optional number of independent witnesses to auto-select (default 2 for cross_family, 1 otherwise)"),
				"next_ready":        boolP("Collision-free work-stealing: atomically claim the next ready unclaimed task (skips waiting_deps/waiting_gate)"),
				"task_prefix":       str("Optional task name prefix filter when next_ready=true"),
				"allow_multi_lease": boolP("Set true only to explicitly allow a dispatchable worker to hold multiple concurrent active task leases (default false enforces one active lease per worker)"),
				"claims": map[string]any{
					"type":        "array",
					"description": "Batch list of task claims executed per target swarm",
					"items": obj(map[string]any{
						"swarm_id":          str("Optional per-item target swarm ID"),
						"task_name":         str("Task name to lease (optional when next_ready=true)"),
						"assignee":          str("Worker member name (defaults to caller or top-level assignee)"),
						"witness":           str("Optional single witness override"),
						"witnesses":         strArr("Optional plural independent witness member names"),
						"witness_strategy":  str("Optional witness strategy: least_loaded, cross_family, round_robin, or all_verifiers"),
						"witness_count":     intP("Optional witness count"),
						"allow_multi_lease": boolP("Optional per-item override allowing multiple concurrent active leases on a worker"),
						"next_ready":        boolP("Claim next ready unclaimed task"),
						"task_prefix":       str("Optional task name prefix filter when next_ready=true"),
					}),
				},
			}),
		},
		{
			Name:        "nex_work_report",
			Description: "Submit a leased worker's deliverable into the content-addressed SHA-256 ArtifactStore and sign a Nexum ProtocolVersionV2 WorkReport with verified EvidenceManifest (attaching ChildSwarmProofRollups for delegated child swarms). Wakes required witnesses, reports remaining ready_tasks, and supports compound claim_next_ready=true or park=true (multi-swarm aware).",
			Meta: map[string]any{
				"antigravity/alwaysLoad":  true,
				"openai/widgetAccessible": true,
			},
			InputSchema: obj(map[string]any{
				"swarm_id":                str("Optional swarm ID"),
				"task_name":               str("Leased task name"),
				"content":                 str("Deliverable text, or sha256:<owner digest> for reproduction, or the complete Concordia input JSON for aggregation. The server produces the reserved evidence slot."),
				"slot":                    str("Output slot name (default 'output')"),
				"additional_slots":        map[string]any{"type": "object", "description": "Optional secondary contribution slot_name -> content map", "additionalProperties": map[string]any{"type": "string"}},
				"media_type":              str("MIME type (default 'text/markdown')"),
				"outcome":                 str("WorkOutcome: completed (default), attempted, failed_safely, or specification_defect_reported"),
				"summary":                 str("Short 1-2 sentence summary shown on the Two-Plane board"),
				"child_swarm_ids":         strArr("Optional child swarm IDs whose signed ChildSwarmProofRollups are attached (auto-attached from delegated tasks when omitted)"),
				"auto_finish_children":    boolP("Automatically finish any active delegated child swarms owned by this task before computing rollups"),
				"claim_next_ready":        boolP("Compound action: immediately claim the next ready unclaimed task after submitting this report"),
				"task_prefix":             str("Optional task name prefix filter when claim_next_ready=true"),
				"park":                    boolP("Compound action: park cleanly via MarkWaitMulti after submitting this report (or if claim_next_ready finds queue empty)"),
				"wake_mode":               str("Wake mode when park=true: mentions (default for workers), events, or any"),
				"protocol_version":        intP("Optional explicit Nexum Protocol version (2 or 3)"),
				"streaming_seal_signed":   boolP("Seal deliverables into a cryptographic Nexum v3 hash-chained StreamingWorkReport stored in ArtifactStore"),
				"streaming_final_summary": str("Optional final summary sealed into StreamingWorkReport.FinalSummary"),
				"streaming_checkpoints": map[string]any{
					"type":        "array",
					"description": "Optional ordered WorkCheckpoint chunks [{content, summary?, timestamp?}] sealed via SealSigned",
					"items": obj(map[string]any{
						"content":   str("Checkpoint payload bytes"),
						"summary":   str("Checkpoint step summary"),
						"timestamp": str("Optional RFC3339Nano monotonic UTC timestamp"),
					}, "content"),
				},
				"streaming_report": map[string]any{
					"type":        "object",
					"description": "Optional pre-signed sealed nex.StreamingWorkReport verified strictly offline before storage",
				},
				"causal_stage_id":        str("Optional Nexum v3 CausalSoDGraph stage_id bound to this work report"),
				"speculative_group":      str("Optional ProtocolSpecV3 speculative execution hedge group ID"),
				"speculative_attempt_id": str("Optional speculative execution attempt ID"),
				"speculative_winner":     boolP("Mark this attempt as the selected speculative winner"),
			}, "task_name", "content"),
		},
		{
			Name:        "nex_witness_review",
			Description: "Sign one or a batch (reviews[], optionally spanning multiple swarm_ids) of independent Nexum WitnessReviews on reported tasks. Setting dissent=true under dissent_policy=block|block_fast cryptographically prevents @coordinator from accepting without remediation. Supports 1-turn challenge_assessment and compound park=true (via MarkWaitMulti).",
			InputSchema: obj(map[string]any{
				"swarm_id":             str("Optional swarm ID"),
				"expected_report_hash": str("Review only this signed report"),
				"task_name":            str("Reported task name to witness-review (required for single-review mode)"),
				"dissent":              boolP("true to dissent (blocks accept under dissent_policy=block|block_fast), false to approve"),
				"assessment":           str("Evidence-cited verification assessment (hashed into WitnessReview; required for single-review mode)"),
				"challenge_assessment": str("Optional 1-turn challenge calibration assessment (capped at 1 exchange per generation)"),
				"protocol_version":     intP("Optional Nexum Protocol version (2 or 3)"),
				"review_severity":      str("Optional Nexum v3 graded review severity: advisory | minor | major | critical | blocking"),
				"review_score":         numP("Optional Nexum v3 confidence/quality score in [0.0, 1.0]"),
				"challenge_digest":     str("Optional SHA-256 ChallengeDigest pinning ProtocolSpecV3, stage_id, and target_digest"),
				"reviews": map[string]any{
					"type":        "array",
					"description": "Batch list of independent witness reviews (supporting optional per-item swarm_id) committed with coalesced coordinator wakes",
					"items": obj(map[string]any{
						"swarm_id":             str("Optional per-item target swarm ID"),
						"task_name":            str("Reported task name to witness-review"),
						"dissent":              boolP("true to dissent, false to approve"),
						"assessment":           str("Evidence-cited verification assessment"),
						"challenge_assessment": str("Optional 1-turn challenge calibration assessment"),
						"protocol_version":     intP("Optional Nexum Protocol version (2 or 3)"),
						"review_severity":      str("Optional Nexum v3 graded severity: advisory | minor | major | critical | blocking"),
						"review_score":         numP("Optional Nexum v3 confidence/quality score in [0.0, 1.0]"),
						"challenge_digest":     str("Optional SHA-256 ChallengeDigest"),
					}, "task_name", "assessment"),
				},
				"park":      boolP("Compound action: park cleanly via MarkWaitMulti after submitting review(s)"),
				"wake_mode": str("Wake mode when park=true: mentions (default), events, or any"),
			}),
		},
		{
			Name:        "nex_task_resolve",
			Description: "Finalize one or a batch (tasks[] or accept_all_reviewed=true) of tasks as accept, reject, breach, incomplete, skip, cancel, or supersede (verifying TaskHandoff or signing TaskLifecycleReceipt offline). Supports superseded_by[] replacement lineage, cascade=true downstream dead-branch auto-bypass, NX-1 ReturnManifest disposition (continue | retry | renegotiate | refuse) and successor_specs[] SHA-256 ProtocolSpec IDs, plus atomic auto_reclaim=true (with optional reassign_to) or wake_assignee=true on reject.",
			InputSchema: obj(map[string]any{
				"swarm_id":            str("Optional swarm ID"),
				"task_name":           str("Task name to finalize (required for single-task mode)"),
				"outcome":             str("accept | reject | breach | incomplete | skip | cancel | supersede (required for single-task mode)"),
				"superseded_by":       strArr("Optional replacement task names when outcome=supersede"),
				"cascade":             boolP("Optional downstream dead-branch auto-bypass when outcome=skip|cancel|supersede"),
				"disposition":         str("Optional ReturnManifest disposition: continue | retry | renegotiate | refuse"),
				"successor_specs":     strArr("Optional 0..16 unique 64-char SHA-256 successor ProtocolSpec IDs proposed in ReturnManifest.SuccessorSpecs"),
				"reason":              str("Resolution rationale (also applied as default reason for batch items / accept_all_reviewed)"),
				"partial_content":     str("Optional partial artifact text when outcome=incomplete"),
				"auto_reclaim":        boolP("When outcome=reject, atomically claim gen+1 lease and wake the worker in one call"),
				"reassign_to":         str("Optional new worker member name when outcome=reject and auto_reclaim=true"),
				"wake_assignee":       boolP("When outcome=reject without auto_reclaim, notify the previous assignee on the board"),
				"accept_all_reviewed": boolP("Batch mode: accept all clean reviewed tasks where every required witness approved with zero blocking dissents"),
				"dry_run":             boolP("Optional dry-run preview mode for skip | supersede | cancel: validates and simulates inside surgeryTx with zero mutations, returning would_affect, would_bypass, and effective_stats_before/after"),
				"tasks": map[string]any{
					"type":        "array",
					"description": "Batch list of task resolutions committed with a single downstream unlock pass and state write",
					"items": obj(map[string]any{
						"task_name":       str("Task name to finalize"),
						"outcome":         str("accept | reject | breach | incomplete | skip | cancel | supersede"),
						"superseded_by":   strArr("Optional replacement task names when outcome=supersede"),
						"cascade":         boolP("Optional downstream dead-branch auto-bypass when outcome=skip|cancel|supersede"),
						"disposition":     str("Optional ReturnManifest disposition: continue | retry | renegotiate | refuse"),
						"successor_specs": strArr("Optional 0..16 unique 64-char SHA-256 successor ProtocolSpec IDs"),
						"reason":          str("Resolution rationale"),
						"partial_content": str("Optional partial artifact text when outcome=incomplete"),
						"auto_reclaim":    boolP("When outcome=reject, atomically claim gen+1 lease and wake assignee"),
						"reassign_to":     str("Optional new assignee when auto_reclaim=true"),
						"wake_assignee":   boolP("When outcome=reject without auto_reclaim, notify previous assignee"),
					}, "task_name", "outcome"),
				},
			}),
		},
		{
			Name:        "nex_task_mutate",
			Description: "Perform consolidated mid-flight DAG surgery mutations (coordinator/planner): split (atomically decompose an unclaimed/waiting task into replacement subtasks and rewire downstream), rewire (replace/update depends_on with optional on_skip='continue' and gate_dependencies with DFS acyclicity & PlanRevision re-anchoring), update (edit owned_paths/read_paths/read_only/purpose/acceptance_criteria/required_witnesses/cost_tier/heavy_compute before claim), hold (place a task in waiting_hold or pause swarm-wide claiming with swarm_wide=true), or resume (re-evaluate live deps/gates or resume swarm-wide claiming).",
			InputSchema: obj(map[string]any{
				"swarm_id":            str("Optional swarm ID"),
				"action":              enumStr("DAG surgery action: split | rewire | update | hold | resume", "split", "rewire", "update", "hold", "resume"),
				"task_name":           str("Target task name (required for split, rewire, update, and per-task hold/resume)"),
				"reason":              str("Optional rationale recorded on the commitment board and lifecycle receipt"),
				"subtasks":            map[string]any{"type": "array", "description": "For split: replacement subtasks created atomically", "items": taskBatchItem},
				"rewire_downstream":   boolP("For split: rewire downstream waiting_deps tasks from task_name to replacement subtasks (default true)"),
				"rewire_to":           strArr("For split: explicit replacement subtask names that downstream tasks should depend on (defaults to terminal leaf subtasks)"),
				"depends_on":          map[string]any{"type": "array", "description": "For rewire: replacement upstream task dependencies (shorthand task names or {task_name, input?, outcome?, slot?, on_skip?} objects)", "items": depItem},
				"replace_depends_on":  boolP("For rewire: explicitly replace/clear depends_on even when empty"),
				"gate_dependencies":   map[string]any{"type": "array", "description": "For rewire: replacement AccordGate dependencies (alias: gate_deps)", "items": gateDepItem},
				"gate_deps":           map[string]any{"type": "array", "description": "Alias for gate_dependencies", "items": gateDepItem},
				"replace_gate_deps":   boolP("For rewire: explicitly replace/clear gate_dependencies even when empty"),
				"owned_paths":         strArr("For update: replacement exclusive owned_paths"),
				"read_paths":          strArr("For update: replacement shared read_paths"),
				"read_only":           boolP("For update: toggle read_only flag"),
				"purpose":             str("For update: updated task purpose (re-anchors PlanRevision when registered)"),
				"acceptance_criteria": str("For update: updated acceptance criteria (re-anchors PlanRevision when registered)"),
				"required_witnesses":  strArr("For update: updated required witness names (alias: witnesses)"),
				"cost_tier":           str("For update: updated cost_tier (trivial | standard | complex | critical)"),
				"heavy_compute":       boolP("For update: updated heavy_compute flag"),
				"swarm_wide":          boolP("For hold/resume: pause or resume swarm-wide auto-claiming/auto-dispatch instead of a single task"),
				"dry_run":             boolP("Optional dry-run preview mode: validates and simulates inside surgeryTx with zero state/disk/board/wake mutations, returning would_affect, would_bypass, and effective_stats_before/after"),
			}, "action"),
		},
		{
			Name:        "nex_accord_open",
			Description: "Open a collective Nexum Accord + AccordGate over pinned or deferred upstream TaskHandoffs and EvidenceProtocolBundles. Supports privacy=public (optionally allow_proposals=true with closure/min/deadline guards) or privacy=sealed_paillier (CDS94 anti-groupthink homomorphic tally; requires fixed genesis options), domain sub-committees (subcommittee_members / derive_from_tasks, up to 255 voters), overridable/role-gated vetoes, all 12 OptionGuard predicates (all_of/any_of), TaskSpec/ProtocolSpec/Disposition OptionBindings, auto_actuate_binding=true offline-verified actuation, and allow_successors/successor_specs.",
			InputSchema: obj(map[string]any{
				"swarm_id":                  str("Optional swarm ID"),
				"gate_id":                   str("Unique Accord gate slug"),
				"purpose":                   str("Decision question"),
				"domain":                    str("Optional domain scope label for sub-committee Accords"),
				"privacy":                   str("public (default), sealed_paillier, two_phase_sealed (Nexum v3 commit-reveal+Paillier), or threshold_paillier ((t,n)-Threshold Paillier DKG)"),
				"ballot_mode":               str("single_choice (default) or approval"),
				"allow_proposals":           boolP("Allow dynamic nex_accord_propose options (supported on public and v3 two_phase_sealed/threshold_paillier Accords)"),
				"require_proposal_close":    boolP("When allow_proposals=true, require @coordinator to close/freeze proposals before voting opens"),
				"min_proposals":             intP("When allow_proposals=true, minimum newly proposed options before voting opens"),
				"proposal_deadline_seconds": intP("When allow_proposals=true, seconds before proposal window allows early voting"),
				"proposal_close_at":         intP("Optional Nexum v3 two-phase proposal freeze cutoff timestamp"),
				"threshold_enabled":         boolP("Enable non-custodial (t,n)-Threshold Paillier DKG tallying (implied by privacy=threshold_paillier or threshold>=2)"),
				"threshold":                 intP("Threshold t (>=2) verified authority partial decryptions required to tally"),
				"threshold_authorities":     strArr("Member names or authority IDs serving as independent threshold key custodians"),
				"threshold_bits":            intP("Paillier modulus bit width for (t,n) threshold DKG (e.g. 3072 or 4096)"),
				"paillier_bits":             intP("Optional Paillier modulus bit width"),
				"threshold_public_bundle": map[string]any{
					"type":        "object",
					"description": "Optional externally supplied pure-public ThresholdPublicBundle ({public_key, threshold, authorities}) with zero single-host private key custody",
				},
				"allow_veto":            boolP("Enable bounded evidence-cited blocking vetoes"),
				"veto_overridable":      boolP("Enable overridable vetoes (requires override_weight > min_approval_weight)"),
				"override_weight":       intP("Approval weight needed to override a veto when veto_overridable=true"),
				"veto_allowed_roles":    strArr("Domain roles permitted to cast vetoes (empty = all voters)"),
				"veto_require_evidence": boolP("Require veto_evidence_ids citing attested evidence (defaults true when evidence_tasks or evidence_protocols non-empty)"),
				"max_vetoes_per_actor":  intP("Maximum vetoes per voter (default 1)"),
				"auto_resolve":          boolP("Automatically resolve once all voters cast ballots and all deferred evidence is attested (default true)"),
				"auto_actuate_binding":  boolP("When decided, run offline VerifyAccordBundle + Authorize*FromAccord and actuate WinningBinding (create task/protocol or apply disposition)"),
				"allow_successors":      boolP("Enable NX-1 AuthorizeSuccessorsFromAccord / CreateSuccessorsFromAccord actuation against attested ReturnManifest.SuccessorSpecs"),
				"successor_specs": map[string]any{
					"type":        "array",
					"description": "Optional 1..16 v2 ProtocolSpec objects authorized when allow_successors=true and a BindingDisposition(continue|retry) option wins",
					"items":       map[string]any{"type": "object"},
				},
				"voters":                   strArr("Active member names authorized to vote (cannot include independent resolver @coordinator; optional when subcommittee_members or derive_from_tasks is provided; up to 255 voters)"),
				"subcommittee_members":     strArr("Optional domain sub-committee voter member names (alternative/union with voters; clamped 1..255 non-coordinators)"),
				"derive_from_tasks":        strArr("Optional task names whose workers & witnesses automatically populate sub-committee voters (1..255 non-coordinators)"),
				"reveal_rationale_authors": boolP("For sealed_paillier Accords: false (default) omits author/hash/salt and CSPRNG-shuffles released rationales; true attributes authors post-tally"),
				"weights":                  map[string]any{"type": "object", "description": "Optional voter_name -> integer weight map"},
				"voter_roles":              map[string]any{"type": "object", "description": "Optional voter_name -> string[] domain roles map"},
				"mandatory_roles":          map[string]any{"type": "array", "description": "Global RoleRequirements that winning options must satisfy", "items": roleReqItem},
				"evidence_tasks":           strArr("Upstream task names to attest immediately if finalized, or declare as deferred EvidenceSlots (attested later via nex_accord_attest or task finalization)"),
				"evidence_protocols": map[string]any{
					"type":        "array",
					"description": "Optional upstream EvidenceProtocolBundle slots (string protocol_id/task_name or {id?, protocol_id?, task_name?, expected_head?, expected_authority?})",
					"items": map[string]any{
						"oneOf": []any{
							map[string]any{"type": "string"},
							obj(map[string]any{
								"id":                 str("EvidenceSlot ID"),
								"protocol_id":        str("64-char hex v2 ProtocolID"),
								"task_name":          str("Alternative to protocol_id: swarm task name whose ProtocolID is bound"),
								"expected_head":      str("Optional pinned terminal Protocol head SHA-256"),
								"expected_authority": str("Optional expected protocol initiator member name or 64-char pub ID"),
							}),
						},
					},
				},
				"quorum":                     intP("Minimum voter participation count"),
				"min_participation_weight":   intP("Minimum participating voter weight"),
				"min_approval_count":         intP("Minimum approving voter count for a winning option"),
				"min_approval_weight":        intP("Minimum winning approval weight"),
				"min_approval_margin_weight": intP("Minimum approval weight margin over runner-up option"),
				"tie_break":                  str("deadlock (default), lowest_priority, fewest_dissents, or lexicographic_id"),
				"options": map[string]any{
					"type":        "array",
					"description": "Competing candidate options",
					"items": obj(map[string]any{
						"id":                         str("Option slug (e.g. approve, revise, option_a)"),
						"title":                      str("Human-readable title"),
						"disposition":                str("Optional disposition (continue, remediate, retry, hold, refuse, renegotiate)"),
						"require_evidence_tasks":     strArr("Optional evidence task names guarded on this option"),
						"require_accepted":           boolP("Guard: required evidence tasks must have outcome=accepted"),
						"require_no_witness_dissent": boolP("Guard: fails closed on witness dissent or incomplete handoffs"),
						"extra_mandatory_roles":      strArr("Optional extra domain role names required specifically for this option"),
					}, "id"),
				},
				"option_guards": map[string]any{
					"type":                 "object",
					"description":          "Optional option_id -> OptionGuard ({all_of, any_of}) supporting all 12 Nexum GuardOps",
					"additionalProperties": optionGuardSchema,
				},
				"option_bindings": map[string]any{
					"type":                 "object",
					"description":          "Optional option_id -> OptionBinding ({kind: disposition|task_spec|protocol_spec, ...})",
					"additionalProperties": optionBindingSchema,
				},
				"option_extra_mandatory_roles": map[string]any{
					"type":        "object",
					"description": "Optional option_id -> RoleRequirement[] ({role, min_approvals, min_weight}) for rich per-option role thresholds",
					"additionalProperties": map[string]any{
						"type":  "array",
						"items": roleReqItem,
					},
				},
			}, "gate_id", "purpose"),
		},
		{
			Name:        "nex_accord_propose",
			Description: "Propose a new candidate option (optionally with OptionGuard, OptionBinding, and extra_mandatory_roles) on an open public Accord with allow_proposals=true, OR set close_proposals=true (coordinator only) to close the proposal window and open voting.",
			InputSchema: obj(map[string]any{
				"swarm_id":                   str("Optional swarm ID"),
				"gate_id":                    str("Open public Accord gate_id"),
				"id":                         str("New option slug (required unless close_proposals=true)"),
				"title":                      str("Human-readable option title"),
				"disposition":                str("Optional disposition (continue, remediate, retry, hold, refuse, renegotiate)"),
				"require_evidence_tasks":     strArr("Optional evidence task names guarded on this option"),
				"require_accepted":           boolP("Guard shorthand: required evidence tasks must have outcome=accepted"),
				"require_no_witness_dissent": boolP("Guard shorthand: fail closed on witness dissent"),
				"guard":                      optionGuardSchema,
				"binding":                    optionBindingSchema,
				"extra_mandatory_roles":      map[string]any{"type": "array", "description": "Optional extra RoleRequirements ({role, min_approvals, min_weight}) or role name strings required for this option", "items": roleReqItem},
				"close_proposals":            boolP("Coordinator only: close/freeze the dynamic proposal window on gate_id and wake voters"),
				"freeze_proposals":           boolP("Coordinator only: freeze v3 TwoPhaseSealed/Threshold proposals (alias for close_proposals) and commit FreezeOptionsCommitment"),
				"reason":                     str("Optional rationale note when close_proposals=true"),
			}, "gate_id"),
		},
		{
			Name:        "nex_accord_vote",
			Description: "Cast a signed ballot (automatically Paillier+CDS94 encrypted on sealed Accords) and/or a bounded evidence-cited veto on an open Accord. Auto-infers gate_id when omitted and exactly one Accord is open. Supports compound park=true.",
			InputSchema: obj(map[string]any{
				"swarm_id":          str("Optional swarm ID"),
				"gate_id":           str("Accord gate_id (auto-inferred when omitted and exactly 1 Accord is open)"),
				"option_id":         str("Chosen option slug (shorthand for single choice)"),
				"position":          str("approve (default), dissent, or abstain"),
				"choices":           map[string]any{"type": "object", "description": "Optional full option_id -> approve|dissent|abstain map"},
				"finalize_ballot":   boolP("For ballot_mode='approval': explicitly mark this voter's ballot complete for auto_resolve (default true for choices{} map, false for single option_id shorthand until all options voted or finalize_ballot=true)"),
				"veto_option_id":    str("Optional option slug to issue a blocking evidence-cited veto against"),
				"veto_evidence_ids": strArr("Evidence task names cited by the veto"),
				"veto_reason":       str("Optional explicit plaintext reason for veto_option_id (kept strictly separate from sealed ballot rationale so veto cards never leak sealed ballot reasoning pre-tally)"),
				"rationale":         str("Concise evidence-backed rationale"),
				"park":              boolP("Compound action: park cleanly via MarkWaitMulti after casting ballot"),
				"wake_mode":         str("Wake mode when park=true: mentions (default), events, or any"),
			}, "rationale"),
		},
		{
			Name:        "nex_accord_resolve",
			Description: "Resolve an open Accord deterministically (computing homomorphic GMR Paillier proof for sealed Accords, or contributing/finalizing non-custodial (t,n)-Threshold Paillier partial decryptions), verify AccordBundle offline, and unlock downstream AccordGate tasks. Raft/HotStuff BFT EpochCommit anchoring requires authority-held signers through the Go engine API.",
			InputSchema: obj(map[string]any{
				"swarm_id":                   str("Optional swarm ID"),
				"gate_id":                    str("Accord gate_id to resolve or contribute a threshold partial for"),
				"reason":                     str("Resolution note"),
				"prepare_threshold_snapshot": boolP("Return the frozen pure-public TwoPhaseThresholdSnapshot for off-host authority partial decryption without mutating state"),
				"contribute_partial":         boolP("Threshold authority only: compute & submit only caller's own isolated Chaum-Pedersen partial decryption toward (t,n) quorum"),
				"threshold_partial": map[string]any{
					"type":        "object",
					"description": "Optional externally computed TwoPhaseThresholdPartialDecryption submitted toward (t,n) threshold quorum",
				},
			}, "gate_id"),
		},
		{
			Name:        "nex_accord_attest",
			Description: "Attest a finalized upstream TaskHandoff or EvidenceProtocolBundle onto an open Accord whose EvidenceSlot was declared upfront for deferred attestation (coordinator only). Automatically resolves the Accord when auto_resolve=true and all ballots + deferred evidence are ready.",
			InputSchema: obj(map[string]any{
				"swarm_id":    str("Optional swarm ID"),
				"gate_id":     str("Open Accord gate_id"),
				"task_name":   str("Finalized upstream task name matching a declared deferred evidence_tasks (or task-backed evidence_protocols) slot"),
				"evidence_id": str("Optional EvidenceProtocolBundle slot ID to attest"),
				"protocol_id": str("Optional 64-char hex ProtocolID matching a declared evidence_protocols slot"),
			}, "gate_id"),
		},
		{
			Name:        "nex_codex",
			Description: "Keep one signed record per writer in a local, in-memory Codex session. The coordinator opens and closes the session. Writers put their own records. Participants and the coordinator can get records. Use status to inspect the session. Only get returns a value.",
			Meta:        map[string]any{"antigravity/alwaysLoad": true},
			InputSchema: obj(map[string]any{
				"swarm_id": str("Active local swarm ID"),
				"action":   enumStr("Open, inspect, write, read or close a session", "open", "status", "put", "get", "close"),
				"writers":  strArr("Exact swarm member names invited to write, required for open"),
				"session":  str("Session ID returned by open or status, required for put, get and close"),
				"writer":   str("Exact name of the member whose record to read, required for get"),
				"value":    map[string]any{"type": "string", "minLength": 1, "maxLength": swarm.MaxCodexValueBytes, "description": "UTF-8 text of 1–8192 bytes, required for put. Retrying identical text is safe. A different value cannot replace it."},
			}, "swarm_id", "action"),
		},
		{
			Name:        "nex_fari",
			Description: "Exchange signed, private Fari frames (fari/stream/v1) with another active swarm member. Active local threads outside a Scriptum draft persist encrypted across daemon restarts unless NECTERE_FARI_DURABLE=0; remote and draft threads stay in memory. Remote attachments and enabled worker or review assignments require a negotiated Fari connection. A remote task can use this tool only for its assigned swarm while the task runs. Limits: up to 4096 tokens or UTF-8 bytes per frame, 65536 tokens per multipart stream, 2048 threads and 65536 frames per swarm. Use inbox to discover your threads (including each thread's acked cursor), read to fetch frames, or send to speak. A frame grants no approval or authority.",
			Meta:        map[string]any{"antigravity/alwaysLoad": true},
			InputSchema: obj(map[string]any{
				"swarm_id": str("Active local, attached remote or assigned task swarm ID"),
				"action":   enumStr("List threads, read a thread, or send a frame", "inbox", "read", "send"),
				"peer":     str("Other member's name, required for read and send"),
				"kind":     enumStr("Required for send. Use say for a statement, which to ask about a peer's frame, or clarify to answer", "say", "part", "end", "cancel", "which", "clarify", "echo", "teach", "refer"),
				"text":     str("Plain UTF-8 text, up to 4096 bytes per frame. Omit when using tokens"),
				"tokens": map[string]any{
					"type": "array", "maxItems": fari.MaxTokensV1,
					"items":       map[string]any{"type": "integer", "minimum": 0, "maximum": 65535},
					"description": "Fari vocabulary tokens in place of text, up to 4096 per frame (65536 per assembled multipart stream)",
				},
				"reply_to":  str("Frame ID to cite, including the previous part for a continuation or a which frame for clarify"),
				"task_name": str("Optional Scriptum task shared by both participants"),
				"decision":  str("Optional signed Scriptum proposal ID to discuss. Requires task_name"),
				"after_seq": map[string]any{"type": "integer", "minimum": 0, "description": "Read frames strictly after this sequence number. Also cumulatively acknowledges frames up to this number (reported as acked by inbox). Pass next_after_seq from the previous page, or acked after a restart, to continue."},
				"limit":     map[string]any{"type": "integer", "minimum": 0, "maximum": swarm.MaxFariReadLimit, "description": "Maximum frames to read (default 256, max 1024). Pages also stop at 4 MiB of JSON. A next_after_seq value means more frames are available."},
			}, "swarm_id", "action"),
		},
		{
			Name:        "nex_board_post",
			Description: "Post a Discussion Plane message with optional @mentions, scoped channel/thread_id/intent/ttl_hops routing, silent=true (zero wakes for crisp 1-line check-ins), explicit notify[] targets, and optional task/accord links.",
			InputSchema: obj(map[string]any{
				"swarm_id":       str("Optional swarm ID"),
				"text":           str("Message content with optional @member or @all mentions"),
				"task_name":      str("Optional linked task name"),
				"accord_gate_id": str("Optional linked Accord gate_id"),
				"channel":        str("Optional scoped channel name (e.g. contracts, hazards, task:<name>, domain:<name>)"),
				"thread_id":      str("Optional thread slug for server-monotonic ttl_hops tracking"),
				"intent":         str("Optional routing intent: fyi (default; alias: status), contract (auto-targets contracts channel; alias: handoff), request_reply (alias: question), or critique (alias: blocker)"),
				"ttl_hops":       intP("Optional remaining hop budget (0..6; default 2 for thread root; server enforces monotonic decrement and downgrades to silent=true at 0)"),
				"silent":         boolP("Post without waking any parked members (delivered passively on subscribed channels)"),
				"notify":         strArr("Explicit member names to wake (overrides implicit @mention fan-out unless silent=true)"),
			}, "text"),
		},
		{
			Name:        "nex_board_read",
			Description: "Read Discussion Plane messages and Nexum Commitment Cards (leases, SHA-256 reports, witness reviews, Accords) with unread-aware defaults, author/task/accord/channel/thread/intent/kind/action/mention filters, format=compact|full|digest, optional artifact previews, and explicit mode/truncation/cursor metadata. Advances your LastReadSeq cursor ONLY on unfiltered reads (filtered reads—including channel/thread/intent filters—never advance LastReadSeq; tail mode advances to head_seq; forward mode advances only to the last returned entry seq).",
			Meta: map[string]any{
				"antigravity/alwaysLoad":  true,
				"openai/widgetAccessible": true,
			},
			InputSchema: obj(map[string]any{
				"swarm_id":        str("Optional swarm ID"),
				"since_seq":       intP("Return entries strictly after this sequence number (0 from start; when >0, reads forward oldest-first and ignores tail=true)"),
				"unread_only":     boolP("Only return entries strictly after your LastReadSeq (defaults to true when your cursor > 0 and since_seq/tail are omitted)"),
				"author":          str("Optional filter by author name (filtered reads never advance LastReadSeq)"),
				"task_name":       str("Optional filter by task name (filtered reads never advance LastReadSeq)"),
				"accord_gate_id":  str("Optional filter by Accord gate_id (filtered reads never advance LastReadSeq)"),
				"channel":         str("Optional filter by scoped channel name (filtered reads never advance LastReadSeq)"),
				"thread_id":       str("Optional filter by thread_id (filtered reads never advance LastReadSeq)"),
				"intent":          str("Optional filter by board intent: fyi, contract, request_reply, critique (filtered reads never advance LastReadSeq)"),
				"kinds":           strArr("Optional filter by entry kinds: chat, commitment, system (filtered reads never advance LastReadSeq)"),
				"actions":         strArr("Optional filter by entry actions e.g. post, work_reported, witness_reviewed (filtered reads never advance LastReadSeq)"),
				"mention":         str("Optional filter by @mentioned member name or 'me' (filtered reads never advance LastReadSeq)"),
				"format":          str("Output format: compact (default, capped entry text & lean StructuredContent), full, or digest (counts + pending_actions + mentions_for_me)"),
				"include_preview": intP("Optional verified artifact preview length (chars) attached to work_reported entries"),
				"limit":           intP("Max entries to return (default 50, max 1000)"),
				"tail":            boolP("When since_seq=0, return the latest `limit` entries instead of oldest-first (defaults to true when since_seq=0 and not unread_only; set false for oldest-first forward paging; ignored/falls back to forward mode when since_seq>0)"),
			}),
		},
		{
			Name:        "nex_artifact_read",
			Description: "Read and SHA-256 verify one or a batch (task_names[]/digests[], optionally carrying per-item swarm_id) of task artifacts stored in content-addressed ArtifactStore(s) (supports exact 64-char SHA-256 digest, unique 12+ char hex prefix, deterministic slot lookup, and offset/max_bytes slicing; works even for read-only verifiers).",
			InputSchema: obj(map[string]any{
				"swarm_id":   str("Optional swarm ID"),
				"digest":     str("64-char hex SHA-256 artifact digest or unique 12+ char hex prefix"),
				"task_name":  str("Alternative to digest: read the deterministic primary (or slot) artifact of a reported/finalized task"),
				"slot":       str("Optional output slot name when reading by task_name/task_names (defaults to task's primary output slot)"),
				"task_names": taskNameOrItemSchema,
				"digests":    digestOrItemSchema,
				"max_bytes":  intP("Optional max bytes to return per artifact (default 65536; pass -1 for unbounded)"),
				"offset":     intP("Optional starting byte offset when slicing a large artifact"),
			}),
		},
		{
			Name:        "nex_wait",
			Description: "Park cleanly in zero-token idle state until woken by an @mention, Nexum task/review commitment, or Accord ballot request. When swarm_id is omitted (when enrolled in >1 active swarm) or set to \"all\", atomically checks and parks across all active swarms via MarkWaitMulti (WakeModeEvents on child swarms, WakeModeMentions on parents). Refuses to park with parked=false, has_blocking=true when actionable work or a non-delegated active lease exists (pass allow_park_with_active_lease=true only when intentionally parking while holding a non-delegated active lease); delegated active leases with an active child swarm park cleanly with an advisory note. A Codex root coordinator with one active swarm stays in the current chat (parked=false). Use nex_swarm_status to wait for reports and deliver the final findings here. End your turn on parked=true.",
			Meta: map[string]any{
				"antigravity/alwaysLoad":  true,
				"openai/widgetAccessible": true,
			},
			InputSchema: obj(map[string]any{
				"swarm_id":                     str("Optional swarm ID, or \"all\" to park across all active swarms (defaults to \"all\" when enrolled in >1 active swarm)"),
				"wake_mode":                    str("mentions (default for workers), events (default for coordinator), or any"),
				"allow_park_with_active_lease": boolP("Set true only when intentionally parking while holding a non-delegated active task lease (e.g. blocked on a peer); delegated active leases awaiting an active child swarm always park cleanly"),
			}),
		},
		{
			Name:        "nex_blackboard_put",
			Description: "Append a tamper-evident SHA-256 hash-chained typed entry (finding, contract, hazard, or interface_reservation) to the swarm's Blackboard, optionally promoting into the immediate parent swarm and/or posting a passive silent channel notification.",
			InputSchema: obj(map[string]any{
				"swarm_id":          str("Optional swarm ID"),
				"kind":              str("BlackboardKind: finding | contract | hazard | interface_reservation"),
				"domain":            str("Domain/module label (e.g. auth, db, mcp, api)"),
				"title":             str("Short descriptive entry title"),
				"body":              str("Detailed entry body / contract / finding"),
				"id":                str("Optional caller-chosen unique entry ID (auto-generated when omitted)"),
				"files":             strArr("Optional list of affected file paths or prefixes"),
				"status":            str("Lifecycle status: open (default), confirmed, superseded, or resolved"),
				"supersedes_id":     str("Optional prior entry ID superseded by this new entry"),
				"evidence_ref":      str("Optional supporting artifact digest or task reference"),
				"promote_to_parent": boolP("Mirror this entry into the immediate parent swarm's blackboard (requires active parent delegated lease)"),
				"notify_channel":    str("Optional scoped board channel to emit a passive silent notification onto"),
			}, "kind", "domain", "title", "body"),
		},
		{
			Name:        "nex_blackboard_query",
			Description: "Query the swarm's typed Blackboard filtered by kind, domain, status, file prefix, or sequence number. Defaults include_ancestors=true for nested child swarms (depth > 0) so parent contracts and hazards remain visible offline.",
			InputSchema: obj(map[string]any{
				"swarm_id":                str("Optional swarm ID"),
				"kind":                    str("Optional filter by kind: finding | contract | hazard | interface_reservation"),
				"domain":                  str("Optional filter by domain"),
				"status":                  str("Optional filter by status: open | confirmed | superseded | resolved"),
				"file":                    str("Optional file path or prefix filter"),
				"since_seq":               intP("Return entries strictly after this sequence number"),
				"limit":                   intP("Max entries to return"),
				"include_ancestors":       boolP("Include ancestor swarm blackboards (defaults to true when depth > 0)"),
				"include_workspace_peers": boolP("Include sibling active swarms' contract/hazard/interface_reservation entries and workspace-scoped notes sharing this repository (default false)"),
			}),
		},
		{
			Name:        "nex_accord_promote",
			Description: "Promote a terminal decided or deadlocked (unbroken_tie) Stage-1 public brainstorm Accord into a fixed-option Stage-2 Accord (default privacy=sealed_paillier) after offline VerifyAccordBundle verification, freezing 1..32 options (tied finalists by default on unbroken_tie) and committing Stage-1 lineage into Stage-2 PolicyHash (coordinator only).",
			InputSchema: obj(map[string]any{
				"swarm_id":                 str("Optional swarm ID"),
				"source_gate_id":           str("Terminal decided or deadlocked(unbroken_tie) Stage-1 public Accord gate_id"),
				"target_gate_id":           str("New Stage-2 Accord gate_id"),
				"title":                    str("Optional Stage-2 Accord title/purpose override"),
				"top_k":                    intP("Deterministic top-K winning Stage-1 options to freeze (1..32)"),
				"option_ids":               strArr("Explicit Stage-1 option IDs to freeze into Stage-2"),
				"voters":                   strArr("Explicit non-coordinator voters (1..255)"),
				"derive_from_tasks":        strArr("Optional task names whose workers & witnesses populate Stage-2 voters"),
				"carry_guards":             boolP("Carry over Stage-1 OptionGuards, OptionBindings, and ExtraMandatoryRoles atomically (default false)"),
				"evidence_tasks":           strArr("Optional evidence task names attested or deferred on Stage-2"),
				"privacy":                  str("Stage-2 ballot privacy: sealed_paillier (default) or public"),
				"quorum":                   intP("Minimum voter participation count"),
				"threshold":                intP("Minimum approval threshold"),
				"allow_veto":               boolP("Enable bounded evidence-cited vetoes on Stage-2"),
				"reveal_rationale_authors": boolP("For sealed_paillier: false (default) omits author/hash/salt and CSPRNG-shuffles rationales"),
			}, "source_gate_id", "target_gate_id"),
		},
		{
			Name:        "nex_workspace",
			Description: "Coordinate workspace peers, claims, notes and messages. Scriptum lets local workers edit one shared file in memory and publish a reviewed patch. Scriptum actions require swarm_id and task_name.",
			InputSchema: obj(map[string]any{
				"action": map[string]any{
					"type":        "string",
					"enum":        []string{"status", "join", "claim", "release", "note", "message", "read", "leave", "scriptum_open", "scriptum_read", "scriptum_edit", "scriptum_sync", "scriptum_resolve", "scriptum_report", "scriptum_apply", "scriptum_discard"},
					"description": "Coordinator opens, applies or discards. Invited workers edit. Coordinator or writers sync replicas. If conflicts arise, the leased worker uses scriptum_resolve to replace the entire pending round with one edit on the last common text, then syncs again before reporting. Read replays submitted evidence. Apply only after task acceptance.",
				},
				"task_name":      str("Scriptum integration task with an independent witness, owned_paths and outputs [patch, scriptum]"),
				"contributors":   strArr("For scriptum_open: additional local worker names. The leased worker is included automatically."),
				"backend":        enumStr("For scriptum_open, choose codex for one signed edit per writer against a common base", "codex"),
				"replicated":     boolP("For scriptum_open, give the leased worker and exactly two invited local workers independent in-memory drafts. Use scriptum_sync to reconcile before reporting."),
				"revision":       str("Scriptum revision returned by open, read, edit or sync. Required for edit, resolve, report and apply."),
				"offset":         intP("Scriptum edit or resolution, zero-based UTF-8 byte offset in revision"),
				"before":         str("Scriptum edit or resolution, exact text at offset, empty for insertion"),
				"after":          str("Scriptum edit or resolution, replacement text, empty for deletion"),
				"reason":         str("Decision to sign with the Scriptum edit or resolution"),
				"fari_id":        str("Optional verified nex_fari frame ID to cite in a Scriptum decision. Resolution must cite a conversation about a currently withheld proposal."),
				"workspace_uris": strArr("Optional workspace path or file:// URI overrides (auto-attached by PreToolUse hook)"),
				"ws_key":         str("Optional canonical workspace path key override"),
				"swarm_id":       str("Optional enrolled swarm ID when acting on behalf of a swarm (verified against caller membership)"),
				"label":          str("For join/claim: short human-readable label for this session"),
				"goal":           str("For join/claim: brief goal description for sibling peers"),
				"paths":          strArr("Relative repo paths or dir/** globs (for join, claim, release, note, message)"),
				"ttl_seconds":    intP("For join/claim: soft-claim lease TTL in seconds (default 900, min 60, max 3600)"),
				"kind":           str("For note: contract | hazard | interface_reservation | handoff; for read: optional event kind or intent filter"),
				"title":          str("For note: short descriptive title"),
				"body":           str("For note: detailed note body"),
				"status":         str("For note: lifecycle status open (default) | confirmed | superseded | resolved"),
				"supersedes_id":  str("For note: optional prior note ID superseded by this note"),
				"id":             str("For note: optional caller-chosen unique note ID"),
				"to":             str("For message: target swarm_id, conv:<id>, peer:<peer12>:<id>, or all (default)"),
				"to_member":      str("For message: optional target member name inside target swarm (default coordinator)"),
				"text":           str("For message: message text body"),
				"intent":         str("For message: fyi (default) | request_reply | lease_request | lease_yielded | handoff"),
				"thread_id":      str("For message: optional thread slug for monotonic ttl_hops tracking"),
				"ttl_hops":       intP("For message: hop budget (0..6, default 2; decrements per thread and downgrades to silent=true at 0)"),
				"silent":         boolP("For message: deliver passively without waking target peer"),
				"wake":           boolP("For message: explicitly request waking target local solo session"),
				"from_label":     str("For note/message: optional sender display label override"),
				"artifact_ref": func() map[string]any {
					s := obj(map[string]any{
						"swarm_id":  str("Source swarm ID"),
						"task_name": str("Source task name"),
						"slot":      str("Optional output slot name (default 'output')"),
						"sha256":    str("64-char hex SHA-256 artifact digest"),
					}, "swarm_id", "task_name", "sha256")
					s["description"] = "Optional read-only artifact reference ({swarm_id, task_name, slot?, sha256}) for note or message"
					return s
				}(),
				"branch":        str("Optional git branch name attached to note or message"),
				"commit_sha":    str("Optional git commit SHA attached to note or message"),
				"since_seq":     intP("For read: return events strictly after this workspace sequence number"),
				"unread_only":   boolP("For read: return only events strictly after caller's LastReadSeq"),
				"path":          str("For read: optional path/prefix filter (filtered reads never advance LastReadSeq). For scriptum_open: one existing workspace-relative file."),
				"from":          str("For read: optional sender session/label filter (filtered reads never advance LastReadSeq)"),
				"limit":         intP("For read: max events to return (default 50, max 500)"),
				"include_dirty": boolP("For status: run hardened git status to attribute dirty working-tree files to owners (default true)"),
			}, "action"),
		},
		{
			Name:        "nex_proof_export",
			Description: "Read-only offline-verifiable cryptographic proof export returning verified TaskHandoffs, AccordBundles, EvidenceProtocolBundles, and optional descendant ChildSwarmProofRollups (allowed for read-only verifiers and Style #3 crypto-proof-verifier).",
			Meta: map[string]any{
				"ui": map[string]any{
					"resourceUri": MCPAppProofCardURI,
				},
				"ui/resourceUri":             MCPAppProofCardURI,
				"openai/outputTemplate":      MCPAppProofCardURI,
				"openai/widgetAccessible":    true,
				"openai/widgetPrefersBorder": true,
			},
			InputSchema: obj(map[string]any{
				"swarm_id":                  str("Optional swarm ID (required when unverified or enrolled in multiple swarms)"),
				"task_names":                strArr("Optional subset of finalized task names to export verified TaskHandoffs for (omitted = all finalized tasks)"),
				"accord_gate_ids":           strArr("Optional subset of Accord gate IDs to export verified AccordBundles and EvidenceProtocolBundles for (omitted = all Accords)"),
				"include_children":          boolP("Also export verified ChildSwarmProofRollups and nested descendant proof bundles (default false)"),
				"include_v3_proofs":         boolP("Include all Nexum v3.1.0 offline proofs (StreamingWorkReports, CausalSoDProofBundle, TwoPhaseSealed/Threshold Accords, ProtocolV3Transcripts, EpochCommits)"),
				"verify_causal_sod":         boolP("Build, verify, and include Nexum v3 CausalSoDProofBundle"),
				"verify_epoch_chain":        boolP("Verify and include Raft/HotStuff BFT EpochCommits and CertifiedCheckpoints"),
				"include_streaming_reports": boolP("Include verified sealed StreamingWorkReports"),
				"include_protocol_v3":       boolP("Include verified ProtocolV3Transcripts"),
				"include_threshold_accords": boolP("Include verified TwoPhaseSealedAccordBundle / TwoPhaseThresholdAccordBundle objects"),
			}),
		},
		{
			Name:        "nex_external_effect",
			Description: "Execute, inspect, and crash-reconcile capability-fenced external effects backed by nexum/adapter EffectAdapter, AEAD Outbox, DurableCoordinator, and EpochSealer (intended -> dispatching -> confirmed | unknown | quarantined). Allowed strictly for @coordinator, RoleActuator, or explicitly capability-scoped workers; fail-closed denied for read-only verifiers and unregistered namespaces.",
			InputSchema: obj(map[string]any{
				"swarm_id":           str("Optional swarm ID"),
				"action":             map[string]any{"type": "string", "enum": []string{"intend", "apply", "status", "list", "reconcile"}, "description": "Effect lifecycle action: intend | apply | status | list | reconcile (defaults to apply, or intend when dry_run=true, if omitted alongside namespace/effect_type)"},
				"effect_id":          str("Stable effect identifier (1..128 chars; deterministically derived from idempotency_key or payload if omitted)"),
				"namespace":          str("Registered capability-fenced destination namespace (e.g. blackboard, accord_actuation, comlink_dispatch, webhook, ci); unregistered namespaces fail closed"),
				"payload":            map[string]any{"description": "Structured JSON object or string payload for the external effect"},
				"accord_gate_id":     str("Optional Accord gate_id authorizing or linked to this external effect"),
				"accord_id":          str("Optional Nexum AccordID authorizing this external effect"),
				"accord_head":        str("Optional verified Accord head hash bound to this external effect"),
				"winning_option_id":  str("Optional decided Accord winning_option_id bound to this external effect"),
				"winning_commitment": str("Optional decided Accord winning_commitment SHA-256 bound to this external effect"),
				"idempotency_key":    str("Optional idempotency key for deterministic deduplication across retries and daemon restarts"),
				"effect_type":        str("Optional effect type / destination subtype (e.g. ci_trigger, pr_comment, webhook, release_tag)"),
				"target":             str("Optional external target identifier (e.g. PR, workflow, peer, channel)"),
				"parameters":         map[string]any{"type": "object", "description": "Optional structured parameters object (alias/merged into payload)"},
				"dry_run":            boolP("When true, validate authorization/namespace and record intent without executing destination side effects"),
				"task_name":          str("Optional linked task name"),
				"evidence":           str("Optional supporting evidence digest or reference bound into EffectIntent.Evidence"),
				"phase":              str("For list: optional phase filter (intended | dispatching | confirmed | unknown | quarantined)"),
			}),
		},
		{
			Name:        "nex_federation_peers",
			Description: "List and rank live Nectere Comlink v2 federation peers combining HostCapacity, signed introduction.Profile capability metadata, circuit verification state, and DualLane bulk-lane status for multi-host Nexum Swarm worker/verifier routing. ONLY for Nectere swarm federation — do NOT call for unrelated SSH, SCP, Mac, or local file sync requests.",
			Meta: map[string]any{
				"ui": map[string]any{
					"resourceUri": MCPAppMeshCardURI,
				},
				"ui/resourceUri":             MCPAppMeshCardURI,
				"openai/outputTemplate":      MCPAppMeshCardURI,
				"openai/widgetAccessible":    true,
				"openai/widgetPrefersBorder": true,
			},
			InputSchema: obj(map[string]any{
				"swarm_id":                 str("Optional swarm ID context (not required; federation peer directory is global across the daemon)"),
				"target_family":            str("Optional model family filter/ranking boost (e.g. 'google', 'anthropic')"),
				"target_bucket":            str("Optional virtual quota bucket filter/ranking boost"),
				"preferred_role":           str("Optional preferred host role hint ('general', 'worker', 'verifier_farm', 'edge')"),
				"preferred_host_kind":      str("Optional preferred remote host kind ranking boost (e.g. 'cursor', 'claude', 'codex', 'opencode', 'antigravity')"),
				"required_host_kind":       str("Optional required remote host kind filter (e.g. 'cursor', 'claude', 'codex', 'opencode', 'antigravity')"),
				"require_git_ref":          boolP("Require remote host git_ref support (default false)"),
				"require_online":           boolP("Return only online verified circuits (default false)"),
				"require_verified_profile": boolP("Return only peers with Ed25519-verified introduction.Profile records (default false)"),
				"min_free_slots":           intP("Minimum free worker slots required (default 0 for discovery; >=1 for routing)"),
				"max_staleness_sec":        intP("Maximum capacity telemetry age in seconds (default 90)"),
				"include_offline":          boolP("Include known offline/reconnecting/directory-only peers (default false)"),
				"refresh_profiles":         boolP("Actively query handset whois to refresh signed introduction.Profile records before ranking (default false)"),
				"forum":                    boolP("Filter and rank live eligible peers using the daemon operator’s NECTERE_FORUM_INPUT configuration; never refreshes or contacts peers"),
				"limit":                    intP("Maximum ranked peers to return (default 50, max 256)"),
				"node_selector":            str(nodeSelectorDesc),
				"tolerations":              str(tolerationsDesc),
				"show_labels":              boolP("Include system nectere.io/* labels in each peer's label list (default false shows operator/self labels only)"),
			}),
		},
		{
			Name:        "nex_budget_transfer",
			Description: "Transfer or reclaim token budget strictly within the caller's authorized swarm subtree under deterministic chargeledger conservation (sum child_grants <= root/parent available) with Ed25519-signed ScopeReceipts, or inspect subtree ledger status and conservation proofs. Gated to coordinator, broker, or operator roles (denied for verifiers, workers, and out-of-subtree targets).",
			InputSchema: obj(map[string]any{
				"swarm_id":      str("Optional swarm ID (inferred from current conversation)"),
				"action":        str("Action: transfer | reclaim | status (defaults to transfer when amount>0 & to_swarm_id set, else status)"),
				"from_swarm_id": str("Source swarm scope ID within caller's authorized subtree (for transfer defaults to caller's authorized swarm; required for reclaim)"),
				"to_swarm_id":   str("Destination swarm scope ID within caller's authorized subtree (required for transfer; for reclaim defaults to caller's authorized swarm)"),
				"amount":        intP("Token budget amount to transfer or reclaim (for reclaim, 0 reclaims all remaining available balance)"),
				"reason":        str("Optional human-readable reason recorded on the commitment board"),
			}),
		},
		{
			Name:        "nex_steer",
			Description: "Manage cryptographically signed L1-L5 dynamic steering directives (nex.SignSteerDirective / VerifySteerDirective / ComposeContextStack) persisted on the swarm and injected on member wake/context composition. Layer 0 is constitutionally immutable and ALWAYS fails closed with ErrConstitutionalLock. Mutating actions (set, revoke) are gated to @coordinator (L1-L5) or RoleOperator members holding explicit PermitSteer ('steer_l3_l5') permission (strictly capped to L3-L5; L1-L2 remain coordinator-only).",
			InputSchema: obj(map[string]any{
				"swarm_id":                 str("Optional swarm ID (inferred from current conversation)"),
				"action":                   str("Action: set | revoke | compose | list (default list)"),
				"directive_id":             str("Unique directive slug (auto-generated on set if omitted; required on revoke)"),
				"layer":                    intP("Steering layer 1..5 (Layer 0 is immutable and ALWAYS rejected with ErrConstitutionalLock; non-coordinator operators with PermitSteer 'steer_l3_l5' are capped to L3..L5)"),
				"op":                       str("For set: append (default) | replace; for revoke: revoke"),
				"content":                  str("Directive UTF-8 text payload (committed by SHA-256 digest in SteerDirective.PayloadSHA256)"),
				"priority":                 intP("Priority within layer (higher wins on replace; ties break by lowest directive_id)"),
				"ttl_turns":                intP("Optional TTL in turns (>= 0)"),
				"expires_height":           intP("Optional expiry swarm height (0 = non-expiring)"),
				"reason":                   str("Optional audit rationale for the steering directive"),
				"ratification_protocol_id": str("Optional 64-hex Nexum protocol hash ratifying this directive"),
				"selector": obj(map[string]any{
					"roles":           strArr("Target member roles (empty = wildcard)"),
					"micro_roles":     strArr("Target agent names / micro-roles (empty = wildcard)"),
					"subsystems":      strArr("Target subsystem tags (empty = wildcard)"),
					"model_families":  strArr("Target model families, e.g. google, anthropic, openai (empty = wildcard)"),
					"tags":            strArr("Target capability tags (OR match within tags; empty = wildcard)"),
					"agent_ids":       strArr("Target member names / agent IDs (empty = wildcard)"),
					"shards":          intArr("Target non-negative shard indices (empty = wildcard)"),
					"min_fail_streak": intP("Minimum failure/escalation streak (0 = wildcard)"),
				}),
				"member": str("For compose: swarm member name whose AgentProfile is composed against verified directives"),
				"profile": obj(map[string]any{
					"agent_id":     str("Agent/member ID"),
					"role":         str("Member role"),
					"micro_role":   str("Agent micro-role"),
					"subsystem":    str("Subsystem identifier"),
					"model_family": str("Model family"),
					"shard":        intP("Shard index"),
					"tags":         strArr("Capability tags"),
					"fail_streak":  intP("Current fail/escalation streak"),
				}),
			}),
		},
		{
			Name:        "nex_verify_run",
			Description: "Execute a fail-closed, single-flight coalesced build or test command through the host BuildBroker with host-wide CPU semaphore gating and Ed25519-signed ExecutionReceipt caching. Callable by BOTH workers AND read-only verifiers (allowlisted executables: go, make, antigravity, python3, npm, pytest, cargo; auto-injects GOMAXPROCS=4, GOCACHE=$HOME/.cache/go-build, and -p 2 for go test/build).",
			InputSchema: obj(map[string]any{
				"swarm_id":         str("Optional swarm ID (used to infer workspace_dir from caller's worktree or swarm workspace when omitted)"),
				"workspace_dir":    str("Target workspace directory path or file:// URI (defaults to caller's worktree or swarm workspace when omitted)"),
				"argv":             strArr("Command argv tokens [exe, args...] executed directly without shell (allowlist: go, make, antigravity, python3, npm, pytest, cargo)"),
				"env":              map[string]any{"type": "object", "description": "Optional allowlisted environment overrides (forbidden loader/toolchain/git overrides are rejected)", "additionalProperties": map[string]any{"type": "string"}},
				"timeout_seconds":  intP("Optional execution timeout in seconds (default 300, max 900)"),
				"bypass_cache":     boolP("Force fresh execution instead of returning a cached Ed25519 ExecutionReceipt"),
				"workspace_key":    str("Optional canonical workspace key override for ExecutionReceipt"),
				"base_commit_sha":  str("Optional base git commit SHA hint"),
				"tree_sha256":      str("Optional workspace tree SHA-256 hint"),
				"pkg_closure_hash": str("Optional package closure digest hint"),
			}, "argv"),
		},
		{
			Name:        "nex_swarm_join",
			Description: "List, join, or leave swarms hosted on remote Comlink v2 peers over the composable mesh control plane (OpSwarmList / OpSwarmJoin / local attachment detach).",
			InputSchema: obj(map[string]any{
				"action":          enumStr("Action: list (default), join, or leave", "list", "join", "leave"),
				"peer":            str("Remote Comlink v2 peer number, short ID, or saved contact name"),
				"swarm_id":        str("Target remote swarm ID (required for join and leave)"),
				"role":            str("Optional member role when action=join: worker (default), verifier, planner, or operator"),
				"name":            str("Optional lowercase member name when action=join"),
				"model":           str("Optional model ID or alias advertised when action=join"),
				"host_kind":       str("Optional caller host kind (e.g. 'cursor', 'claude', 'codex', 'opencode', 'antigravity')"),
				"provider_family": str("Optional provider family preference (e.g. 'google', 'anthropic', 'openai', 'composer')"),
				"brief":           str("Optional capability brief sent when action=join"),
				"capability_tags": strArr("Optional capability tags sent when action=join"),
				"status_filter":   str("Optional swarm status filter when action=list"),
				"parent_swarm_id": str("Optional parent swarm filter when action=list"),
				"active_only":     boolP("Return only active swarms when action=list"),
				"limit":           intP("Maximum swarms returned when action=list"),
			}),
		},
		{
			Name:        "nex_decision_eval",
			Description: "Run an explicit bounded Beyond Decisions evaluation locally or over a Comlink decisions_api peer (Manager.EvaluateDecision).",
			InputSchema: obj(map[string]any{
				"hook":                str("Decision hook name (e.g. cost_router, dag_reflex, dissent_triage, plan_lint, branch_prune, task_start_router, model_taper, custom)"),
				"swarm_id":            str("Optional swarm ID context"),
				"task_name":           str("Optional task name context"),
				"prompt":              str("Decision prompt or primary input text"),
				"context":             str("Optional structured or plain-text context appended to the decision input"),
				"peer":                str("Optional explicit remote Comlink peer with decisions_api capability"),
				"local_only":          boolP("Restrict evaluation to the local Beyond Decisions runner without remote peer fallback"),
				"model":               str("Optional Beyond Decisions recipe model override"),
				"primary_question_id": str("Optional primary question ID when supplying custom questions"),
				"timeout_ms":          intP("Optional bounded timeout in milliseconds"),
				"questions":           map[string]any{"type": "object", "description": "Optional typed Beyond Decisions question map ({qid: {instructions, choice|noul|score}})"},
				"meta":                map[string]any{"type": "object", "description": "Optional ShadowMeta correlation metadata"},
			}),
		},
		{
			Name:        "nex_compute",
			Description: "Interact with the local shared compute exchange over compute.sock (discover paired peers, quotes/profiles, reciprocity balances, and run or fetch leased compute jobs).",
			InputSchema: obj(map[string]any{
				"action":       enumStr("Compute exchange action to perform", "paired", "availability", "profiles", "offer", "reserve", "start", "status", "release", "report", "run", "balances", "fetch"),
				"peer":         str("Optional paired peer ID or alias, or 'auto' for deterministic selection"),
				"profile":      str("Optional execution profile name for availability, offer, or run"),
				"request_id":   str("Request ID for start, status, release, report, or fetch"),
				"fence":        intP("Monotonic reservation fence token required for action=start"),
				"job":          map[string]any{"type": "object", "description": "Signed compute.Job offer payload required for action=reserve"},
				"out_dir":      str("Destination directory for detached artifacts (required for action=fetch, optional on action=run)"),
				"max_wait_sec": intP("Maximum bounded wait in seconds for action=run (default 60, max 300)"),
			}, "action"),
		},
	}
}
