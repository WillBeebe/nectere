package mcp

// ToolDef matches the MCP 2025-03-26 tools/list Tool schema.
type ToolDef struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
}

// ToolDefinitions returns all 18 Nectere Nexum Swarm MCP tools.
func ToolDefinitions() []ToolDef {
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
	boolP := func(desc string) map[string]any { return map[string]any{"type": "boolean", "description": desc} }
	intP := func(desc string) map[string]any { return map[string]any{"type": "integer", "description": desc} }
	strArr := func(desc string) map[string]any {
		return map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": desc}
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

	memberSpecItem := obj(map[string]any{
		"name":              str("Lowercase unique member name (e.g. ver-a, coder-1)"),
		"role":              str("Role: worker (default), verifier (read-only witness/voter), or planner"),
		"agent":             str("Optional custom agent name (defaults to nexum-worker or nexum-verifier)"),
		"model":             str("Optional model alias/label (e.g. 'flash-lite', 'hydrogen-medium', 'hydrogen-high', 'neon-high', 'neon-xhigh', 'carbon-high', 'opus-high', 'sonnet-high'), 'auto:<tier>' (e.g. 'auto:trivial', 'auto:standard'), or 'auto' (inherits bound task_name or uniform task_prefix cost_tier before width-aware fallback: hydrogen-high for wide >=6 workers, neon-xhigh for deep <=5 workers; verifiers alternate opus-high + hydrogen-high for dual-family coverage)"),
		"workspace":         str("Workspace mode: inherit (default) or worktree (isolated git worktree + branch)"),
		"transport":         str("Execution transport: local (default Antigravity conversation) or comlink (remote federated agent over E2EE Comlink circuit)"),
		"comlink_peer":      str("Remote 128-char Comlink number or saved contact name (required when transport=comlink)"),
		"fork_from":         str("Optional existing member name whose conversation history to fork"),
		"permission_policy": str("Optional per-member override: yolo, bounded_research, or strict"),
		"brief":             str("Concrete assignment brief and definition of done"),
		"task_prefix":       str("Optional task name prefix bound to this worker/integrator pool for auto-dispatch (e.g. 'integ_')"),
		"task_name":         str("Optional single existing task name to lease immediately to this member"),
		"witness":           str("Optional single witness override when claiming task_name (omit to preserve declared task witnesses)"),
		"witnesses":         strArr("Optional plural independent witness member names when claiming task_name"),
		"witness_strategy":  str("Optional witness selection strategy: least_loaded (default), cross_family (guarantees >=1 Anthropic + >=1 Google least-loaded), round_robin, or all_verifiers"),
		"witness_count":     intP("Optional number of independent witnesses to auto-select (defaults to 2 for cross_family, 1 otherwise)"),
		"start_parked":      boolP("Enroll parked with zero cold-start LLM turn until first wake (defaults true for verifiers when no task is reported; pass false to boot immediately)"),
		"allow_spillover":   boolP("Allow automatic cross-bucket/cross-model quota & congestion spillover even for explicit model pins"),
	}, "name", "brief")

	return []ToolDef{
		{
			Name:        "nex_swarm_init",
			Description: "Initialize a Two-Plane Nexum Swarm anchored on this conversation as @coordinator (creates an encrypted Nexum GoalSpec). Default permission_policy is yolo (Full Zero-HITL). Enable auto_settle=true for zero-coordinator-bottleneck autonomous Nexum settlement & auto-dispatch.",
			InputSchema: obj(map[string]any{
				"title":                       str("Short human-readable swarm title"),
				"goal_purpose":                str("Overarching swarm objective committed into Nexum GoalSpec"),
				"constraints":                 str("Optional explicit constraints committed by hash into GoalSpec"),
				"permission_policy":           str("Default worker permission policy: yolo (default), bounded_research, or strict"),
				"auto_settle":                 boolP("Enable autonomous engine-level Nexum settlement on unanimous witness approval and automatic gen+1 rework on blocking dissent (up to max_auto_rework), eliminating coordinator round-trips"),
				"auto_dispatch":               boolP("Automatically claim and wake idle parked workers/integrators when downstream tasks unlock (defaults true when auto_settle=true)"),
				"auto_escalate":               boolP("Automatically promote a worker one rung up escalation_ladder (default: flash-lite -> hydrogen-medium -> hydrogen-high -> neon-xhigh) on blocking witness dissent or active-lease IDLE stall (defaults true whenever auto_settle=true)"),
				"escalation_ladder":           strArr("Custom ordered model escalation ladder (defaults to ['flash-lite', 'hydrogen-medium', 'hydrogen-high', 'neon-xhigh'] when auto_escalate=true)"),
				"max_auto_rework":             intP("Maximum automatic gen+1 rework cycles on blocking witness dissent when auto_settle=true before escalating to @coordinator (default 2)"),
				"default_witness_strategy":    str("Swarm-wide default witness strategy when tasks omit explicit witnesses: least_loaded (default), cross_family (guarantees >=1 Anthropic + >=1 Google), round_robin, or all_verifiers"),
				"default_witness_count":       intP("Swarm-wide default number of independent witnesses per task (default 2 when default_witness_strategy=cross_family, 1 otherwise)"),
				"require_strict_cross_family": boolP("Opt-in strict cross-family enforcement: block/error instead of automatically cascading 3P-exhausted verifiers to equivalent-rank checkpoint-diverse Google models (default false)"),
				"workspace_uris":              strArr("Optional workspace file:// URIs (defaults to current workspace)"),
			}, "goal_purpose"),
		},
		{
			Name:        "nex_swarm_status",
			Description: "Inspect the live Nexum Swarm roster, models, active TaskLeases, ready tasks (CoordinationStore.ReadyTasks), DiscoverSwarmGoal reclaimable/dependency/gate mismatch diagnostics, open Accords, and Zero-HITL attention log.",
			InputSchema: obj(map[string]any{
				"swarm_id": str("Optional swarm ID (inferred from current conversation when omitted)"),
			}),
		},
		{
			Name:        "nex_worker_spawn",
			Description: "Spawn a named worker/verifier/planner, a homogeneous or task-sharded batch (via n or tasks[]), or a heterogeneous roster (via members[], enrolling verifiers first and booting workers concurrently, max 128) with persistent Ed25519 identities, dynamic model selection, optional start_parked enrollment, task_prefix pool binding, git worktree isolation, and atomic task claims.",
			InputSchema: obj(map[string]any{
				"swarm_id":          str("Optional swarm ID (inferred from conversation)"),
				"name":              str("Lowercase worker name or base prefix when n>1 or tasks[] is set (required unless members[] or pools[] is provided)"),
				"members":           map[string]any{"type": "array", "description": "Heterogeneous batch spawn list (max 128): enrolls verifiers first (default start_parked=true), then boots workers/planners concurrently", "items": memberSpecItem},
				"pools":             map[string]any{"type": "array", "description": "Compact multi-pool batch spawn list (max 128 total members): spawns multiple verifier and cost-tiered worker pools concurrently in ONE RPC (each item accepts name, role, model, n/count, tasks[], task_prefix, brief, start_parked, allow_spillover, workspace)"},
				"n":                 intP("Optional homogeneous worker count (spawns <name>-1..<name>-N concurrently, max 128; also accepts count alias)"),
				"tasks":             strArr("Optional list of task names to shard across <name>-1..<name>-K (each claims one task atomically, max 128)"),
				"role":              str("Role: worker (default), verifier (read-only witness/voter), or planner"),
				"agent":             str("Optional custom agent name (defaults to nexum-worker or nexum-verifier)"),
				"model":             str("Optional model alias/label (e.g. 'flash-lite', 'hydrogen-medium', 'hydrogen-high', 'neon-high', 'neon-xhigh', 'carbon-high', 'opus-high', 'sonnet-high'), 'auto:<tier>' (e.g. 'auto:trivial', 'auto:standard'), or 'auto' (inherits bound task_name or uniform task_prefix cost_tier before width-aware fallback: hydrogen-high for wide >=6 workers, neon-xhigh for deep <=5 workers; verifiers alternate opus-high + hydrogen-high for balanced Anthropic + Google coverage)"),
				"workspace":         str("Workspace mode: inherit (default) or worktree (isolated git worktree + branch)"),
				"transport":         str("Execution transport: local (default) or comlink (remote federated worker/verifier over E2EE Comlink circuit)"),
				"comlink_peer":      str("Remote 128-char Comlink number or saved contact name (required when transport=comlink)"),
				"fork_from":         str("Optional existing member name whose conversation history to fork"),
				"permission_policy": str("Optional override: yolo, bounded_research, or strict"),
				"brief":             str("Concrete assignment brief and definition of done (required unless members[] is provided)"),
				"task_prefix":       str("Optional task name prefix bound to this worker/integrator pool for auto-dispatch (e.g. 'integ_')"),
				"task_name":         str("Optional single existing task name to lease immediately to this worker"),
				"witness":           str("Optional single witness override when claiming task_name or tasks[] (omit to preserve declared task witnesses)"),
				"witnesses":         strArr("Optional plural independent witness member names when claiming task_name"),
				"witness_pool":      strArr("Optional verifier pool distributed across batch-spawned tasks[] or members[]"),
				"witness_strategy":  str("Optional witness selection strategy: least_loaded (default), cross_family (>=1 Anthropic + >=1 Google), round_robin, or all_verifiers"),
				"witness_count":     intP("Optional number of independent witnesses to auto-select per claimed task (default 2 for cross_family, 1 otherwise)"),
				"start_parked":      boolP("Skip cold-boot kickoff LLM turn until first wake (defaults true for role=verifier when no task is reported; pass false to boot immediately)"),
				"allow_spillover":   boolP("Allow automatic cross-bucket/cross-model quota & congestion spillover even for explicit model pins (auto/flash-lite/verifiers enable spillover by default)"),
			}),
		},
		{
			Name:        "nex_worker_manage",
			Description: "Manage swarm workers and lifecycle: action=models (live model catalog + quota), switch_model, kill (single name or batch names[]/kill_all/kill_role; archives transcripts and checks dirty worktrees unless force=true), or finish (mark swarm completed/cancelled, optionally with kill_members=true).",
			InputSchema: obj(map[string]any{
				"swarm_id":     str("Optional swarm ID"),
				"action":       str("Action: models | switch_model | kill | finish"),
				"name":         str("Target member name for switch_model or single kill"),
				"names":        strArr("For batch kill: list of member names to terminate concurrently"),
				"kill_all":     boolP("For batch kill: terminate all active non-coordinator members"),
				"kill_role":    str("For batch kill: terminate all active members with this role (worker, verifier, or planner)"),
				"model":        str("New model label/alias for switch_model"),
				"force":        boolP("For kill: discard uncommitted/unmerged worktree edits"),
				"status":       str("For finish: completed (default) or cancelled"),
				"kill_members": boolP("For finish: cleanly kill all active non-coordinator members (archiving transcripts) before marking the swarm terminal"),
			}, "action"),
		},
		{
			Name:        "nex_task_create",
			Description: "Declare one task (via name+purpose) or a batch of tasks (via tasks[], anchored upfront via PlannedDependencies in <=256-task Nexum PlanRevisions) in the Nexum GoalPlan with acceptance criteria, pinned upstream dependencies, AccordGate dependencies, and witness dissent policy.",
			InputSchema: obj(map[string]any{
				"swarm_id":            str("Optional swarm ID"),
				"name":                str("Unique task slug (required for single-task mode)"),
				"purpose":             str("Concrete task objective (required for single-task mode)"),
				"acceptance_criteria": str("Explicit verification criteria enforced by witness"),
				"cost_tier":           str("Optional complexity/cost routing tier: trivial (flash-lite: recon/exploration, inventories, extraction, summaries, lint/mechanical edits), standard (hydrogen-medium), complex (hydrogen-high / neon-high), or critical (neon-xhigh)"),
				"owned_paths":         strArr("Optional exclusive shared-filesystem path leases (files or dir/** globs) preventing concurrent edits on the same file when parallel workers/integrators share workspace=inherit"),
				"outputs":             strArr("Success artifact slot names (default ['output'])"),
				"witnesses":           strArr("Required independent witness member names (e.g. ['verifier'])"),
				"dissent_policy":      str("Witness dissent behavior: block (default), block_fast (immediate reject on first witness dissent; auto-selected for multi-witness auto_settle), or record"),
				"depends_on": map[string]any{
					"type":        "array",
					"description": "Upstream task dependencies pinned by exact SHA-256 TaskHandoff digest (accepts shorthand task-name strings like 't0_01' or objects)",
					"items": obj(map[string]any{
						"task_name": str("Upstream task name"),
						"input":     str("Optional input slot label"),
						"outcome":   str("Required outcome: accepted (default), incomplete, or rejected"),
						"slot":      str("Artifact slot name (default 'output')"),
					}, "task_name"),
				},
				"gate_dependencies": map[string]any{
					"type":        "array",
					"description": "AccordGate dependencies unlocking this task on a terminal Accord outcome",
					"items": obj(map[string]any{
						"gate_id":        str("Accord gate_id"),
						"required_phase": str("decided (default), deadlocked, or expired"),
						"option_id":      str("Required winning option_id when required_phase=decided"),
					}, "gate_id"),
				},
				"tasks": map[string]any{
					"type":        "array",
					"description": "Optional batch list of tasks (each with name, purpose, acceptance_criteria, cost_tier, owned_paths, witnesses, depends_on, gate_dependencies, dissent_policy) anchored upfront via PlannedDependencies in <=256-task Nexum PlanRevisions",
					"items": obj(map[string]any{
						"name":                str("Unique task slug"),
						"purpose":             str("Concrete task objective"),
						"acceptance_criteria": str("Explicit verification criteria"),
						"cost_tier":           str("Optional complexity/cost tier: trivial (flash-lite: recon/exploration, inventories, extraction, summaries, lint/mechanical edits) | standard (hydrogen-medium) | complex (hydrogen-high / neon-high) | critical (neon-xhigh)"),
						"owned_paths":         strArr("Optional exclusive shared-filesystem path leases (files or dir/** globs)"),
						"outputs":             strArr("Success artifact slot names"),
						"witnesses":           strArr("Required independent witness member names"),
						"dissent_policy":      str("block (default), block_fast, or record"),
						"depends_on":          map[string]any{"type": "array"},
						"gate_dependencies":   map[string]any{"type": "array"},
					}, "name", "purpose"),
				},
			}),
		},
		{
			Name:        "nex_task_claim",
			Description: "Claim or assign generation-fenced Nexum TaskLease(s) (ProtocolVersionV2): single task_name, collision-free work-stealing via next_ready=true (optional task_prefix), or batch via claims[]. Enforces strict worker != witness independence and preserves multi-witness declarations.",
			InputSchema: obj(map[string]any{
				"swarm_id":         str("Optional swarm ID"),
				"task_name":        str("Task name to lease (required for single-task mode unless next_ready=true or claims[] is provided)"),
				"assignee":         str("Worker member name (defaults to caller)"),
				"witness":          str("Optional single witness override (omit to preserve declared task witnesses)"),
				"witnesses":        strArr("Optional plural independent witness member names"),
				"witness_strategy": str("Witness auto-selection strategy when task has no witnesses: least_loaded (default), cross_family (>=1 Anthropic + >=1 Google), round_robin, or all_verifiers"),
				"witness_count":    intP("Optional number of independent witnesses to auto-select (default 2 for cross_family, 1 otherwise)"),
				"next_ready":       boolP("Collision-free work-stealing: atomically claim the next ready unclaimed task (skips waiting_deps/waiting_gate)"),
				"task_prefix":      str("Optional task name prefix filter when next_ready=true"),
				"claims": map[string]any{
					"type":        "array",
					"description": "Batch list of task claims executed in one locked pass",
					"items": obj(map[string]any{
						"task_name":        str("Task name to lease (optional when next_ready=true)"),
						"assignee":         str("Worker member name (defaults to caller or top-level assignee)"),
						"witness":          str("Optional single witness override"),
						"witnesses":        strArr("Optional plural independent witness member names"),
						"witness_strategy": str("Optional witness strategy: least_loaded, round_robin, or all_verifiers"),
						"next_ready":       boolP("Claim next ready unclaimed task"),
						"task_prefix":      str("Optional task name prefix filter when next_ready=true"),
					}),
				},
			}),
		},
		{
			Name:        "nex_work_report",
			Description: "Submit a leased worker's deliverable into the content-addressed SHA-256 ArtifactStore and sign a Nexum ProtocolVersionV2 WorkReport with verified EvidenceManifest. Wakes required witnesses, reports remaining ready_tasks, and supports compound claim_next_ready=true or park=true.",
			InputSchema: obj(map[string]any{
				"swarm_id":         str("Optional swarm ID"),
				"task_name":        str("Leased task name"),
				"content":          str("Full deliverable text/markdown stored by SHA-256 digest (target <=200 lines unless brief requires more)"),
				"slot":             str("Output slot name (default 'output')"),
				"media_type":       str("MIME type (default 'text/markdown')"),
				"outcome":          str("WorkOutcome: completed (default), attempted, failed_safely, or specification_defect_reported"),
				"summary":          str("Short 1-2 sentence summary shown on the Two-Plane board"),
				"claim_next_ready": boolP("Compound action: immediately claim the next ready unclaimed task after submitting this report"),
				"task_prefix":      str("Optional task name prefix filter when claim_next_ready=true"),
				"park":             boolP("Compound action: park cleanly via nex_wait after submitting this report (or if claim_next_ready finds queue empty)"),
				"wake_mode":        str("Wake mode when park=true: mentions (default for workers), events, or any"),
			}, "task_name", "content"),
		},
		{
			Name:        "nex_witness_review",
			Description: "Sign one or a batch (reviews[]) of independent Nexum WitnessReviews on reported tasks. Setting dissent=true under dissent_policy=block cryptographically prevents @coordinator from accepting without remediation. Supports compound park=true.",
			InputSchema: obj(map[string]any{
				"swarm_id":   str("Optional swarm ID"),
				"task_name":  str("Reported task name to witness-review (required for single-review mode)"),
				"dissent":    boolP("true to dissent (blocks accept under dissent_policy=block), false to approve"),
				"assessment": str("Evidence-cited verification assessment (hashed into WitnessReview; required for single-review mode)"),
				"reviews": map[string]any{
					"type":        "array",
					"description": "Batch list of independent witness reviews committed in one pass with a single coalesced coordinator wake",
					"items": obj(map[string]any{
						"task_name":  str("Reported task name to witness-review"),
						"dissent":    boolP("true to dissent, false to approve"),
						"assessment": str("Evidence-cited verification assessment"),
					}, "task_name", "assessment"),
				},
				"park":      boolP("Compound action: park cleanly via nex_wait after submitting review(s)"),
				"wake_mode": str("Wake mode when park=true: mentions (default), events, or any"),
			}),
		},
		{
			Name:        "nex_task_resolve",
			Description: "Finalize one or a batch (tasks[] or accept_all_reviewed=true) of reviewed tasks as accept, reject, breach, or incomplete (verifying TaskHandoff offline). On reject, supports atomic auto_reclaim=true (with optional reassign_to) or wake_assignee=true.",
			InputSchema: obj(map[string]any{
				"swarm_id":            str("Optional swarm ID"),
				"task_name":           str("Task name to finalize (required for single-task mode)"),
				"outcome":             str("accept | reject | breach | incomplete (required for single-task mode)"),
				"reason":              str("Resolution rationale (also applied as default reason for batch items / accept_all_reviewed)"),
				"partial_content":     str("Optional partial artifact text when outcome=incomplete"),
				"auto_reclaim":        boolP("When outcome=reject, atomically claim gen+1 lease and wake the worker in one call"),
				"reassign_to":         str("Optional new worker member name when outcome=reject and auto_reclaim=true"),
				"wake_assignee":       boolP("When outcome=reject without auto_reclaim, notify the previous assignee on the board"),
				"accept_all_reviewed": boolP("Batch mode: accept all clean reviewed tasks where every required witness approved with zero blocking dissents"),
				"tasks": map[string]any{
					"type":        "array",
					"description": "Batch list of task resolutions committed with a single downstream unlock pass and state write",
					"items": obj(map[string]any{
						"task_name":       str("Task name to finalize"),
						"outcome":         str("accept | reject | breach | incomplete"),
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
			Name:        "nex_accord_open",
			Description: "Open a collective Nexum Accord + AccordGate over pinned or deferred upstream TaskHandoffs. Supports privacy=public (optionally allow_proposals=true with closure/min/deadline guards) or privacy=sealed_paillier (CDS94 anti-groupthink homomorphic tally; requires fixed genesis options), domain role requirements, overridable/role-gated vetoes, all 12 OptionGuard predicates (all_of/any_of), and TaskSpec/ProtocolSpec/Disposition OptionBindings.",
			InputSchema: obj(map[string]any{
				"swarm_id":                   str("Optional swarm ID"),
				"gate_id":                    str("Unique Accord gate slug"),
				"purpose":                    str("Decision question"),
				"privacy":                    str("public (default) or sealed_paillier (hides ballots until homomorphic tally)"),
				"ballot_mode":                str("single_choice (default) or approval"),
				"allow_proposals":            boolP("Allow dynamic nex_accord_propose options (public Accords only)"),
				"require_proposal_close":     boolP("When allow_proposals=true, require @coordinator to close proposals before voting opens"),
				"min_proposals":              intP("When allow_proposals=true, minimum newly proposed options before voting opens"),
				"proposal_deadline_seconds":  intP("When allow_proposals=true, seconds before proposal window allows early voting"),
				"allow_veto":                 boolP("Enable bounded evidence-cited blocking vetoes"),
				"veto_overridable":           boolP("Enable overridable vetoes (requires override_weight > min_approval_weight)"),
				"override_weight":            intP("Approval weight needed to override a veto when veto_overridable=true"),
				"veto_allowed_roles":         strArr("Domain roles permitted to cast vetoes (empty = all voters)"),
				"veto_require_evidence":      boolP("Require veto_evidence_ids citing attested evidence (defaults true when evidence_tasks non-empty)"),
				"max_vetoes_per_actor":       intP("Maximum vetoes per voter (default 1)"),
				"auto_resolve":               boolP("Automatically resolve once all voters cast ballots and all deferred evidence is attested (default true)"),
				"voters":                     strArr("Active member names authorized to vote (cannot include independent resolver @coordinator)"),
				"weights":                    map[string]any{"type": "object", "description": "Optional voter_name -> integer weight map"},
				"voter_roles":                map[string]any{"type": "object", "description": "Optional voter_name -> string[] domain roles map"},
				"mandatory_roles":            map[string]any{"type": "array", "description": "Global RoleRequirements that winning options must satisfy", "items": roleReqItem},
				"evidence_tasks":             strArr("Upstream task names to attest immediately if finalized, or declare as deferred EvidenceSlots (attested later via nex_accord_attest or task finalization)"),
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
			}, "gate_id", "purpose", "voters"),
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
				"close_proposals":            boolP("Coordinator only: close the dynamic proposal window on gate_id and wake voters"),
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
				"veto_option_id":    str("Optional option slug to issue a blocking evidence-cited veto against"),
				"veto_evidence_ids": strArr("Evidence task names cited by the veto"),
				"rationale":         str("Concise evidence-backed rationale"),
				"park":              boolP("Compound action: park cleanly via nex_wait after casting ballot"),
				"wake_mode":         str("Wake mode when park=true: mentions (default), events, or any"),
			}, "rationale"),
		},
		{
			Name:        "nex_accord_resolve",
			Description: "Resolve an open Accord deterministically (computing homomorphic GMR Paillier proof for sealed Accords), verify AccordBundle offline, and unlock downstream AccordGate tasks.",
			InputSchema: obj(map[string]any{
				"swarm_id": str("Optional swarm ID"),
				"gate_id":  str("Accord gate_id to resolve"),
				"reason":   str("Resolution note"),
			}, "gate_id"),
		},
		{
			Name:        "nex_accord_attest",
			Description: "Attest a finalized upstream TaskHandoff onto an open Accord whose EvidenceSlot was declared upfront for deferred attestation (coordinator only). Automatically resolves the Accord when auto_resolve=true and all ballots + deferred evidence are ready.",
			InputSchema: obj(map[string]any{
				"swarm_id":  str("Optional swarm ID"),
				"gate_id":   str("Open Accord gate_id"),
				"task_name": str("Finalized upstream task name matching a declared deferred evidence_tasks slot"),
			}, "gate_id", "task_name"),
		},
		{
			Name:        "nex_board_post",
			Description: "Post a Discussion Plane message with optional @mentions, silent=true (zero wakes for crisp 1-line check-ins), explicit notify[] targets, and optional task/accord links.",
			InputSchema: obj(map[string]any{
				"swarm_id":       str("Optional swarm ID"),
				"text":           str("Message content with optional @member or @all mentions"),
				"task_name":      str("Optional linked task name"),
				"accord_gate_id": str("Optional linked Accord gate_id"),
				"silent":         boolP("Post without waking any parked members (ideal for 1-line interface check-ins and status notes)"),
				"notify":         strArr("Explicit member names to wake (overrides implicit @mention fan-out unless silent=true)"),
			}, "text"),
		},
		{
			Name:        "nex_board_read",
			Description: "Read Discussion Plane messages and Nexum Commitment Cards (leases, SHA-256 reports, witness reviews, Accords) with unread-aware defaults, kind/action/mention filters, format=compact|full|digest, optional artifact previews, and explicit mode/truncation/cursor metadata. Advances your read cursor ONLY on unfiltered reads (tail mode advances to head_seq; forward mode advances only to the last returned entry seq so pagination never skips unread entries).",
			InputSchema: obj(map[string]any{
				"swarm_id":        str("Optional swarm ID"),
				"since_seq":       intP("Return entries strictly after this sequence number (0 from start; when >0, reads forward oldest-first and ignores tail=true)"),
				"unread_only":     boolP("Only return entries strictly after your LastReadSeq (defaults to true when your cursor > 0 and since_seq/tail are omitted)"),
				"author":          str("Optional filter by author name (filtered reads never advance your read cursor)"),
				"task_name":       str("Optional filter by task name (filtered reads never advance your read cursor)"),
				"accord_gate_id":  str("Optional filter by Accord gate_id (filtered reads never advance your read cursor)"),
				"kinds":           strArr("Optional filter by entry kinds: chat, commitment, system (filtered reads never advance your read cursor)"),
				"actions":         strArr("Optional filter by entry actions e.g. post, work_reported, witness_reviewed (filtered reads never advance your read cursor)"),
				"mention":         str("Optional filter by @mentioned member name or 'me' (filtered reads never advance your read cursor)"),
				"format":          str("Output format: compact (default, capped entry text & lean StructuredContent), full, or digest (counts + pending_actions + mentions_for_me)"),
				"include_preview": intP("Optional verified artifact preview length (chars) attached to work_reported entries"),
				"limit":           intP("Max entries to return (default 50, max 1000)"),
				"tail":            boolP("When since_seq=0, return the latest `limit` entries instead of oldest-first (defaults to true when since_seq=0 and not unread_only; set false for oldest-first forward paging; ignored/falls back to forward mode when since_seq>0)"),
			}),
		},
		{
			Name:        "nex_artifact_read",
			Description: "Read and SHA-256 verify one or a batch (task_names[]/digests[]) of task artifacts stored in the swarm's content-addressed ArtifactStore (supports exact 64-char SHA-256 digest, unique 12+ char hex prefix, deterministic slot lookup, and offset/max_bytes slicing; works even for read-only verifiers).",
			InputSchema: obj(map[string]any{
				"swarm_id":   str("Optional swarm ID"),
				"digest":     str("64-char hex SHA-256 artifact digest or unique 12+ char hex prefix"),
				"task_name":  str("Alternative to digest: read the deterministic primary (or slot) artifact of a reported/finalized task"),
				"slot":       str("Optional output slot name when reading by task_name/task_names (defaults to task's primary output slot)"),
				"task_names": strArr("Batch mode: list of task names to read and SHA-256 verify in one call"),
				"digests":    strArr("Batch mode: list of 64-char SHA-256 digests or unique 12+ char hex prefixes to read and verify in one call"),
				"max_bytes":  intP("Optional max bytes to return per artifact (0 = full artifact)"),
				"offset":     intP("Optional starting byte offset when slicing a large artifact"),
			}),
		},
		{
			Name:        "nex_wait",
			Description: "Park cleanly in zero-token idle state until woken by an @mention, Nexum task/review commitment, or Accord ballot request. Atomically checks for blocking pending work (refusing to park with parked=false, has_blocking=true when actionable work exists; parks cleanly with advisory note if holding active leases). End your turn right after parking.",
			InputSchema: obj(map[string]any{
				"swarm_id":  str("Optional swarm ID"),
				"wake_mode": str("mentions (default for workers), events (default for coordinator), or any"),
			}),
		},
	}
}
