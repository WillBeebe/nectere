package mcp

import (
	"encoding/json"
	"os"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// ToolDef matches the MCP 2025-03-26 tools/list Tool schema with optional
// SEP-1865 / Antigravity _meta extensions.
type ToolDef struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
	Meta        map[string]any `json:"_meta,omitempty"`
}

const (
	// EnvMCPProfile selects the role-scoped tools/list exposure profile.
	EnvMCPProfile         = "NECTERE_MCP_PROFILE"
	MCPProfileAll         = "all"
	MCPProfileWorker      = "worker"
	MCPProfileVerifier    = "verifier"
	MCPProfileCoordinator = "coordinator"
	MCPProfileDynamic     = "dynamic"
)

var (
	cachedToolDefinitions = sync.OnceValue(buildToolDefinitions)
	cachedToolsListJSON   = sync.OnceValue(func() json.RawMessage {
		return marshalToolListJSON(cachedToolDefinitions())
	})
	profileListJSONMu    sync.RWMutex
	profileListJSONCache = map[string]json.RawMessage{}
)

func marshalToolListJSON(tools []ToolDef) json.RawMessage {
	raw, err := json.Marshal(struct {
		Tools []ToolDef `json:"tools"`
	}{Tools: tools})
	if err != nil {
		return json.RawMessage(`{"tools":[]}`)
	}
	return json.RawMessage(raw)
}

// NormalizeMCPProfile canonicalizes a raw NECTERE_MCP_PROFILE value into one of
// "all" (default), "worker", "verifier", or "coordinator".
func NormalizeMCPProfile(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case MCPProfileWorker:
		return MCPProfileWorker
	case MCPProfileVerifier:
		return MCPProfileVerifier
	case MCPProfileCoordinator:
		return MCPProfileCoordinator
	case MCPProfileDynamic:
		return MCPProfileDynamic
	default:
		return MCPProfileAll
	}
}

// MCPProfileFromEnv reads and normalizes NECTERE_MCP_PROFILE (default "all").
func MCPProfileFromEnv() string {
	return NormalizeMCPProfile(os.Getenv(EnvMCPProfile))
}

var (
	workerProfileTools = map[string]bool{
		"nex_swarm_status":     true,
		"nex_task_claim":       true,
		"nex_work_report":      true,
		"nex_artifact_read":    true,
		"nex_board_post":       true,
		"nex_board_read":       true,
		"nex_blackboard_put":   true,
		"nex_blackboard_query": true,
		"nex_wait":             true,
		"nex_accord_propose":   true,
		"nex_accord_vote":      true,
		"nex_codex":            true,
		"nex_fari":             true,
		"nex_workspace":        true,
		"nex_scriptum":         true,
		"nex_verify_run":       true,
		"nex_tool_discover":    true,
	}
	verifierProfileTools = map[string]bool{
		"nex_swarm_status":     true,
		"nex_witness_review":   true,
		"nex_artifact_read":    true,
		"nex_board_post":       true,
		"nex_board_read":       true,
		"nex_blackboard_query": true,
		"nex_wait":             true,
		"nex_accord_vote":      true,
		"nex_proof_export":     true,
		"nex_verify_run":       true,
		"nex_fari":             true,
		"nex_codex":            true,
		"nex_scriptum":         true,
		"nex_workspace":        true,
		"nex_tool_discover":    true,
	}
	dynamicProfileTools = map[string]bool{
		"nex_tool_discover":  true,
		"nex_swarm_status":   true,
		"nex_work_report":    true,
		"nex_witness_review": true,
		"nex_wait":           true,
	}
	coordinatorExcludedTools = map[string]bool{
		"nex_work_report":    true,
		"nex_witness_review": true,
		"nex_accord_vote":    true,
	}
)

// ToolAllowedInProfile reports whether toolName is exposed by the given MCP profile.
func ToolAllowedInProfile(toolName, profile string) bool {
	if toolName == DashboardLinkTool {
		return true
	}
	switch NormalizeMCPProfile(profile) {
	case MCPProfileWorker:
		return workerProfileTools[toolName]
	case MCPProfileVerifier:
		return verifierProfileTools[toolName]
	case MCPProfileCoordinator:
		return !coordinatorExcludedTools[toolName]
	case MCPProfileDynamic:
		return dynamicProfileTools[toolName]
	default:
		return true
	}
}

// FilterToolsForProfile returns the subset of tools permitted by profile.
func FilterToolsForProfile(tools []ToolDef, profile string) []ToolDef {
	norm := NormalizeMCPProfile(profile)
	if norm == MCPProfileAll {
		return tools
	}
	out := make([]ToolDef, 0, len(tools))
	for _, t := range tools {
		if ToolAllowedInProfile(t.Name, norm) {
			out = append(out, t)
		}
	}
	return out
}

// ToolDefinitions returns all Nectere Nexum Swarm MCP tools (cached once via sync.OnceValue).
func ToolDefinitions() []ToolDef {
	return cachedToolDefinitions()
}

// ToolDefinitionsForProfile returns the role-scoped ToolDefinitions slice.
func ToolDefinitionsForProfile(profile string) []ToolDef {
	return FilterToolsForProfile(cachedToolDefinitions(), profile)
}

// ToolDefinitionsListJSON returns the pre-marshaled {"tools":[...]} JSON payload
// for MCP tools/list responses, cached once via sync.OnceValue.
func ToolDefinitionsListJSON() json.RawMessage {
	return cachedToolsListJSON()
}

func cachedProfileToolListJSON(key string, build func() []ToolDef) json.RawMessage {
	profileListJSONMu.RLock()
	if raw, ok := profileListJSONCache[key]; ok {
		profileListJSONMu.RUnlock()
		return raw
	}
	profileListJSONMu.RUnlock()

	raw := marshalToolListJSON(build())
	profileListJSONMu.Lock()
	profileListJSONCache[key] = raw
	profileListJSONMu.Unlock()
	return raw
}

// ToolDefinitionsListJSONForProfile returns the cached {"tools":[...]} JSON payload
// filtered for the given NECTERE_MCP_PROFILE.
func ToolDefinitionsListJSONForProfile(profile string) json.RawMessage {
	norm := NormalizeMCPProfile(profile)
	if norm == MCPProfileAll {
		return cachedToolsListJSON()
	}
	return cachedProfileToolListJSON(norm, func() []ToolDef {
		return ToolDefinitionsForProfile(norm)
	})
}

// ToolDefinitionsWithoutMeshUI returns a shallow copy of tools with inline MCP
// App UI metadata stripped from nex_federation_peers when mesh is unconfigured.
func ToolDefinitionsWithoutMeshUI(tools []ToolDef) []ToolDef {
	out := make([]ToolDef, len(tools))
	copy(out, tools)
	for i := range out {
		if out[i].Name != "nex_federation_peers" || len(out[i].Meta) == 0 {
			continue
		}
		meta := make(map[string]any, len(out[i].Meta))
		for k, v := range out[i].Meta {
			switch k {
			case "ui", "ui/resourceUri", "openai/outputTemplate", "openai/widgetAccessible", "openai/widgetPrefersBorder":
				continue
			}
			meta[k] = v
		}
		if len(meta) == 0 {
			out[i].Meta = nil
		} else {
			out[i].Meta = meta
		}
	}
	return out
}

// ToolDefinitionsListJSONWithOptions returns the cached {"tools":[...]} payload
// for profile, stripping nex_federation_peers MCP App UI metadata when
// includeMeshUI is false.
func ToolDefinitionsListJSONWithOptions(profile string, includeMeshUI bool) json.RawMessage {
	if includeMeshUI {
		return ToolDefinitionsListJSONForProfile(profile)
	}
	norm := NormalizeMCPProfile(profile)
	return cachedProfileToolListJSON(norm+"|nomeshui", func() []ToolDef {
		return ToolDefinitionsWithoutMeshUI(ToolDefinitionsForProfile(norm))
	})
}

// ResolveSchemaNode resolves a JSON Schema node against root["$defs"], flattening
// "$ref" and "allOf" compositions into a single schema object for inspection/validation.
func ResolveSchemaNode(root, node map[string]any) map[string]any {
	var defs map[string]any
	if root != nil {
		defs, _ = root["$defs"].(map[string]any)
	}
	return resolveSchemaNodeDepth(defs, node, 0)
}

func resolveSchemaNodeDepth(defs, node map[string]any, depth int) map[string]any {
	if node == nil || depth > 16 {
		return node
	}
	base := node
	if ref, ok := node["$ref"].(string); ok {
		if defName, found := strings.CutPrefix(ref, "#/$defs/"); found && defs != nil {
			if target, ok := defs[defName].(map[string]any); ok {
				resolved := resolveSchemaNodeDepth(defs, target, depth+1)
				merged := make(map[string]any, len(resolved)+len(node))
				for k, v := range resolved {
					merged[k] = v
				}
				for k, v := range node {
					if k != "$ref" {
						merged[k] = v
					}
				}
				base = merged
			}
		}
	}
	if allOf, ok := base["allOf"].([]any); ok && len(allOf) > 0 {
		merged := make(map[string]any, len(base)+4)
		mergedProps := map[string]any{}
		var mergedReq []string
		reqSeen := map[string]bool{}
		for k, v := range base {
			if k == "allOf" {
				continue
			}
			merged[k] = v
		}
		if existingProps, ok := merged["properties"].(map[string]any); ok {
			for k, v := range existingProps {
				mergedProps[k] = v
			}
		}
		for _, item := range allOf {
			sub, ok := item.(map[string]any)
			if !ok {
				continue
			}
			rsub := resolveSchemaNodeDepth(defs, sub, depth+1)
			if t, ok := rsub["type"]; ok && merged["type"] == nil {
				merged["type"] = t
			}
			if subProps, ok := rsub["properties"].(map[string]any); ok {
				for k, v := range subProps {
					mergedProps[k] = v
				}
			}
			switch req := rsub["required"].(type) {
			case []string:
				for _, r := range req {
					if !reqSeen[r] {
						reqSeen[r] = true
						mergedReq = append(mergedReq, r)
					}
				}
			case []any:
				for _, raw := range req {
					if r, ok := raw.(string); ok && !reqSeen[r] {
						reqSeen[r] = true
						mergedReq = append(mergedReq, r)
					}
				}
			}
		}
		if len(mergedProps) > 0 {
			merged["properties"] = mergedProps
		}
		if len(mergedReq) > 0 {
			merged["required"] = mergedReq
		}
		base = merged
	}
	out := make(map[string]any, len(base))
	for k, v := range base {
		if k == "$defs" {
			continue
		}
		switch k {
		case "properties":
			if props, ok := v.(map[string]any); ok {
				cp := make(map[string]any, len(props))
				for pk, pv := range props {
					if pm, ok := pv.(map[string]any); ok {
						cp[pk] = resolveSchemaNodeDepth(defs, pm, depth+1)
					} else {
						cp[pk] = pv
					}
				}
				out[k] = cp
				continue
			}
		case "items", "additionalProperties":
			if sm, ok := v.(map[string]any); ok {
				out[k] = resolveSchemaNodeDepth(defs, sm, depth+1)
				continue
			}
		case "oneOf", "anyOf":
			if list, ok := v.([]any); ok {
				cp := make([]any, len(list))
				for i, item := range list {
					if sm, ok := item.(map[string]any); ok {
						cp[i] = resolveSchemaNodeDepth(defs, sm, depth+1)
					} else {
						cp[i] = item
					}
				}
				out[k] = cp
				continue
			}
		}
		out[k] = v
	}
	return out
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
	objDefs := func(defs, props map[string]any, required ...string) map[string]any {
		s := obj(props, required...)
		if len(defs) > 0 {
			s["$defs"] = defs
		}
		return s
	}
	ref := func(name string) map[string]any { return map[string]any{"$ref": "#/$defs/" + name} }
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
	arrRef := func(defName, desc string) map[string]any {
		m := map[string]any{"type": "array", "items": ref(defName)}
		if desc != "" {
			m["description"] = desc
		}
		return m
	}

	stripDesc := func(props map[string]any) map[string]any {
		out := make(map[string]any, len(props))
		for k, v := range props {
			if m, ok := v.(map[string]any); ok {
				cp := make(map[string]any, len(m))
				for mk, mv := range m {
					if mk == "description" {
						continue
					}
					cp[mk] = mv
				}
				out[k] = cp
			} else {
				out[k] = v
			}
		}
		return out
	}

	roleReqDef := obj(map[string]any{
		"role":          str("Voter role"),
		"min_approvals": intP("Min approving voters (default 1)"),
		"min_weight":    intP("Min approval weight"),
	}, "role")

	evidencePredicateDef := obj(map[string]any{
		"evidence_id":    str("Evidence slot ID"),
		"op":             str("attested|not_attested|outcome_in|artifact_slot|no_witness_dissent|has_witness_dissent|witness_reviewed|witness_approved|participant_present|authority_match|disposition_in|min_generation"),
		"outcomes":       strArr("Allowed outcomes"),
		"slot":           str("Output slot"),
		"digest":         str("64-hex SHA-256"),
		"actor_id":       str("Member name or 64-hex ID"),
		"dispositions":   strArr("Allowed dispositions"),
		"min_generation": intP("Min lease gen"),
	}, "evidence_id", "op")

	optionGuardDef := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"all_of": arrRef("evidencePredicate", "All must hold"),
			"any_of": arrRef("evidencePredicate", "At least one must hold"),
		},
	}

	optionBindingDef := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"kind":             str("disposition|task_spec|protocol_spec_v3"),
			"disposition":      str("continue|remediate|retry|hold|refuse|renegotiate"),
			"task_spec":        map[string]any{"type": "object"},
			"protocol_spec_v3": map[string]any{"type": "object"},
			"action_hash":      str("Action hash"),
			"parameters_hash":  str("Params hash"),
		},
	}

	contextRefDef := obj(map[string]any{
		"task_name":     str("Advisory task"),
		"slot":          str("Slot (default 'output')"),
		"blackboard_id": str("Blackboard entry ID"),
		"note":          str("Hint"),
	})

	depItemDef := obj(map[string]any{
		"task_name": str("Upstream task"),
		"input":     str("Input label"),
		"outcome":   str("accepted|incomplete|rejected"),
		"slot":      str("Slot (default 'output')"),
		"on_skip":   str("'' or 'continue'"),
	}, "task_name")

	gateDepDef := obj(map[string]any{
		"gate_id":        str("Accord gate_id"),
		"required_phase": str("decided|deadlocked|expired"),
		"option_id":      str("Winning option_id"),
	}, "gate_id")

	const counterexampleDesc = "Pin approved Instantia claim SHA-256"
	taskSpecProps := func() map[string]any {
		return map[string]any{
			"name":                  str("Unique task slug"),
			"purpose":               str("Task objective"),
			"acceptance_criteria":   str("Witness criteria"),
			"reproduction_sha256":   str("Testis policy SHA-256"),
			"aggregation_sha256":    str("Concordia study SHA-256"),
			"counterexample_sha256": str(counterexampleDesc),
			"cost_tier":             str("trivial|standard|complex|critical"),
			"required_agent":        str("Required agent slug"),
			"reserve_for_agent":     str("Alias for required_agent"),
			"capability_tags":       strArr("Required capability tags"),
			"owned_paths":           strArr("Exclusive path leases"),
			"read_paths":            strArr("Shared read-only path leases"),
			"read_only":             boolP("Allow empty owned_paths"),
			"heavy_compute":         boolP("CPU/RAM-heavy remote offload"),
			"outputs":               strArr("Output slots (default ['output'])"),
			"witnesses":             strArr("Independent witness names"),
			"dissent_policy":        str("block_fast|block|record"),
			"depends_on":            arrRef("depItem", "Upstream deps"),
			"context_refs":          arrRef("contextRefItem", "Advisory refs"),
			"gate_dependencies":     arrRef("gateDepItem", "AccordGate deps"),
		}
	}
	taskItemDefCompact := obj(stripDesc(taskSpecProps()), "name", "purpose")
	taskItemDefFull := obj(taskSpecProps(), "name", "purpose")

	taskNameOrItemSchema := map[string]any{
		"type":        "array",
		"description": "Batch task names or {task_name, swarm_id?, slot?} items",
		"items": map[string]any{
			"oneOf": []any{
				map[string]any{"type": "string"},
				obj(map[string]any{
					"task_name": str("Task name"),
					"swarm_id":  str("Target swarm ID"),
					"slot":      str("Output slot name"),
				}, "task_name"),
			},
		},
	}
	digestOrItemSchema := map[string]any{
		"type":        "array",
		"description": "Batch 64-hex SHA-256 digests (or 12+ prefixes) or {digest, swarm_id?} items",
		"items": map[string]any{
			"oneOf": []any{
				map[string]any{"type": "string"},
				obj(map[string]any{
					"digest":   str("SHA-256 digest or 12+ prefix"),
					"swarm_id": str("Target swarm ID"),
				}, "digest"),
			},
		},
	}

	const (
		modelSelection     = "Model ID/alias ('auto', 'auto:<tier>', or concrete; concrete worker model is a soft starting hint unless strict_model_pin=true or allow_spillover=false; verifier models stay hard-pinned)"
		allowSpilloverDesc = "Allow quota/congestion spillover (default true for auto/soft worker models; false hard-pins; conflicts with strict_model_pin=true)"
		strictModelPinDesc = "Hard-pin concrete worker model (disables spillover/annealing/tapering; conflicts with allow_spillover=true)"
	)
	memberSpecPropsMap := func() map[string]any {
		return map[string]any{
			"name":                    str("Lowercase member name"),
			"role":                    str("worker (default)|verifier|planner|broker|healer|operator|accord_compiler|actuator"),
			"agent":                   str("Agent profile slug (defaults via role/AgentRegistry)"),
			"quota_class":             str("zero_token|trivial|standard|complex|critical|verifier|worker"),
			"permissions":             strArr("Coordinator grants: assign_witnesses|external_effects|steer_l3_l5"),
			"capability_tags":         strArr("Advertised specialist capability tags"),
			"model":                   str(modelSelection),
			"provider_family":         str("Provider hint: google|anthropic|openai|composer"),
			"annealing_mode":          str("off|balanced|aggressive"),
			"workspace":               str("inherit (default)|worktree|cow"),
			"transport":               str("local (default)|comlink|exec|auto (auto-selects peer with local fallback)"),
			"comlink_peer":            str("Comlink peer number, contact, or 'auto'"),
			"host_kind":               str("Hard remote host kind: cursor|claude|codex|opencode|antigravity"),
			"preferred_host_kind":     str("Soft remote host kind preference"),
			"required_host_kind":      str("Hard remote host kind requirement"),
			"placement_policy":        enumStr("auto_resource|prefer_mesh|local_only|mesh_only", MeshPlacementAutoResource, MeshPlacementPreferMesh, MeshPlacementLocalOnly, MeshPlacementMeshOnly),
			"fork_from":               str("Existing member name to fork history from"),
			"permission_policy":       str("yolo|bounded_research|strict"),
			"brief":                   str("Assignment brief and definition of done"),
			"task_prefix":             str("Auto-dispatch task prefix (e.g. 'integ_')"),
			"task_name":               str("Existing task to lease immediately"),
			"witness":                 str("Single witness override on task_name"),
			"witnesses":               strArr("Plural witness names on task_name"),
			"witness_strategy":        str("least_loaded|cross_family|round_robin|all_verifiers"),
			"witness_count":           intP("Auto-selected witness count"),
			"start_parked":            boolP("Enroll parked with zero cold-boot turn (default true for verifiers)"),
			"allow_spillover":         boolP(allowSpilloverDesc),
			"strict_model_pin":        boolP(strictModelPinDesc),
			"subscriptions":           strArr("Scoped board channel subscriptions"),
			"scoped_paths":            strArr("Relative paths for scoped dirty worktree snapshot"),
			"include_dirty_paths":     boolP("Snapshot matching dirty scoped_paths into worktree"),
			"allow_disjoint_dirty":    boolP("Allow worktree creation with disjoint dirty files"),
			"node_selector":           str("Hard peer label selector (k=v,...)"),
			"preferred_node_selector": str("Soft peer label preference (k=v,...)"),
			"tolerations":             str("Peer taint tolerations (k=v:effect,...)"),
		}
	}
	memberSpecDef := obj(stripDesc(memberSpecPropsMap()))

	spawnTopProps := memberSpecPropsMap()
	spawnTopProps["swarm_id"] = str("Swarm ID (inferred when omitted)")
	spawnTopProps["members"] = map[string]any{
		"type":        "array",
		"description": "Heterogeneous batch spawn (max 2048; verifiers enrolled first)",
		"items": map[string]any{
			"allOf": []any{
				ref("memberSpec"),
				map[string]any{"required": []string{"name", "brief"}},
			},
		},
	}
	spawnTopProps["pools"] = map[string]any{
		"type":        "array",
		"description": "Multi-pool batch spawn (max 2048 total; supports memberSpec + n/count, tasks, witness_pool, strict_model_pin)",
		"items": map[string]any{
			"allOf": []any{
				ref("memberSpec"),
				obj(map[string]any{
					"n":            intP("Homogeneous worker count"),
					"count":        intP("Alias for n"),
					"tasks":        strArr("Task names sharded across pool"),
					"witness_pool": strArr("Verifier pool distributed across tasks"),
				}),
			},
		},
	}
	spawnTopProps["n"] = intP("Homogeneous count (<name>-1..N, max 2048)")
	spawnTopProps["tasks"] = strArr("Task names sharded across <name>-1..K")
	spawnTopProps["witness_pool"] = strArr("Verifier pool distributed across batch tasks/members")

	taskCreateTopProps := taskSpecProps()
	taskCreateTopProps["swarm_id"] = str("Swarm ID (inferred when omitted)")
	taskCreateTopProps["tasks"] = arrRef("taskItem", "Batch task specs (<=256 per PlanRevision)")

	claimItemProps := func() map[string]any {
		return map[string]any{
			"swarm_id":                   str("Target swarm ID"),
			"task_name":                  str("Task name to lease"),
			"assignee":                   str("Worker member name (defaults to caller)"),
			"witness":                    str("Single witness override"),
			"witnesses":                  strArr("Plural witness names"),
			"witness_strategy":           str("least_loaded|cross_family|round_robin|all_verifiers"),
			"witness_count":              intP("Auto-selected witness count"),
			"allow_multi_lease":          boolP("Allow multiple concurrent active leases on one worker"),
			"next_ready":                 boolP("Atomically claim next ready unclaimed task"),
			"task_prefix":                str("Task name prefix filter when next_ready=true"),
			"include_upstream_artifacts": boolP("Inline SHA-256 verified upstream depends_on artifacts on claim"),
		}
	}
	claimTopProps := claimItemProps()
	claimTopProps["claims"] = arrRef("claimItem", "Batch task claims across one or more swarms")

	reviewItemProps := func() map[string]any {
		return map[string]any{
			"swarm_id":             str("Target swarm ID"),
			"task_name":            str("Reported task name"),
			"dissent":              boolP("true to dissent (blocks accept), false to approve"),
			"assessment":           str("Evidence-cited verification assessment"),
			"challenge_assessment": str("1-turn challenge calibration assessment"),
			"protocol_version":     intP("Nexum Protocol version (3)"),
			"review_severity":      str("advisory|minor|major|critical|blocking"),
			"review_score":         numP("Confidence/quality score in [0.0, 1.0]"),
			"challenge_digest":     str("SHA-256 ChallengeDigest"),
		}
	}
	reviewTopProps := reviewItemProps()
	reviewTopProps["expected_report_hash"] = str("Review only this signed report hash")
	reviewTopProps["reviews"] = arrRef("reviewItem", "Batch witness reviews with coalesced wakes")
	reviewTopProps["park"] = boolP("Park via MarkWaitMulti after submitting review(s)")
	reviewTopProps["wake_mode"] = str("mentions (default)|events|any")

	resolveItemProps := func() map[string]any {
		return map[string]any{
			"task_name":       str("Task name to finalize"),
			"outcome":         str("accept|reject|breach|incomplete|skip|cancel|supersede"),
			"superseded_by":   strArr("Replacement task names when outcome=supersede"),
			"cascade":         boolP("Auto-bypass dead downstream branches on skip|cancel|supersede"),
			"disposition":     str("ReturnManifest disposition: continue|retry|renegotiate|refuse"),
			"successor_specs": strArr("0..16 64-hex successor ProtocolSpecV3 digests"),
			"reason":          str("Resolution rationale"),
			"partial_content": str("Partial artifact text when outcome=incomplete"),
			"auto_reclaim":    boolP("On reject, atomically claim gen+1 lease and wake worker"),
			"reassign_to":     str("New worker name when auto_reclaim=true"),
			"wake_assignee":   boolP("On reject without auto_reclaim, notify previous assignee"),
		}
	}
	resolveTopProps := resolveItemProps()
	resolveTopProps["swarm_id"] = str("Swarm ID")
	resolveTopProps["accept_all_reviewed"] = boolP("Batch-accept all clean approved reviewed tasks")
	resolveTopProps["dry_run"] = boolP("Preview skip|supersede|cancel inside surgeryTx with zero mutations")
	resolveTopProps["tasks"] = arrRef("resolveItem", "Batch task resolutions")

	return []ToolDef{
		{
			Name:        "nex_swarm_init",
			Description: "Init Nexum swarm as @coordinator. Local roots default to Cogitamus read-only graph (planner=manual for custom/remote/child); default permission_policy=yolo; supports auto_settle and parent-driven mid-task tapering.",
			Meta: map[string]any{
				"antigravity/alwaysLoad":     true,
				"ui":                         map[string]any{"resourceUri": MCPAppSwarmCardURI},
				"ui/resourceUri":             MCPAppSwarmCardURI,
				"openai/outputTemplate":      MCPAppSwarmCardURI,
				"openai/widgetAccessible":    true,
				"openai/widgetPrefersBorder": true,
			},
			InputSchema: obj(map[string]any{
				"title":        str("Swarm title"),
				"goal_purpose": str("Goal spec objective"),
				"planner":      enumStr("cogitamus (local root default)|manual (custom/remote/child)", swarm.PlannerCogitamus, "manual"),
				"refine_plan":  boolP("Cogitamus background task review"),
				"refinement_passes": map[string]any{
					"type": "integer", "minimum": 1, "maximum": swarm.MaxRefinementPasses,
					"description": "Refine pass limit (3)",
				},
				"delivery_targets": map[string]any{
					"type": "array", "maxItems": 8,
					"description": "Local root delivery checklist",
					"items": obj(map[string]any{
						"namespace":             map[string]any{"type": "string", "enum": []string{"release", "git_push", "ci", "webhook"}},
						"target":                map[string]any{"type": "string"},
						"expected_input_sha256": map[string]any{"type": "string"},
						"required":              map[string]any{"type": "boolean"},
					}, "namespace", "target"),
				},
				"constraints":                     str("Constraints hash input"),
				"permission_policy":               str("yolo|bounded_research|strict"),
				"placement_policy":                enumStr("Placement policy", MeshPlacementAutoResource, MeshPlacementPreferMesh, MeshPlacementLocalOnly, MeshPlacementMeshOnly),
				"auto_settle":                     boolP("Auto settle/rework"),
				"auto_dispatch":                   boolP("Auto dispatch workers"),
				"auto_escalate":                   boolP("Auto escalate on stall"),
				"escalation_ladder":               strArr("Model ladder"),
				"max_auto_rework":                 intP("Max rework cycles (3)"),
				"infra_retry_budget":              intP("Infra retry budget (3)"),
				"annealing_mode":                  str("balanced|aggressive|off"),
				"auto_depth_decay":                boolP("Child depth decay"),
				"parent_mid_task_comlink_enabled": boolP("Comlink mid-task taper (true)"),
				"wtu_offload_ctx_tokens":          intP("WTU offload tokens (80000)"),
				"default_witness_strategy":        str("least_loaded|cross_family|round_robin|all_verifiers"),
				"default_witness_count":           intP("Witnesses per task"),
				"require_strict_cross_family":     boolP("Strict cross-family"),
				"guided_review":                   boolP("Guided review safeguards"),
				"allow_prefix_steal_after_sec":    intP("Prefix steal delay s (0=off)"),
				"auto_pause_policy": func() map[string]any {
					s := obj(map[string]any{
						"max_failed_tasks":            map[string]any{"type": "integer"},
						"max_issue_ratio":             map[string]any{"type": "number"},
						"pause_on_tampered_rationale": map[string]any{"type": "boolean"},
					})
					s["description"] = "Auto-dispatch circuit breakers"
					return s
				}(),
				"dynamic_model_policy": func() map[string]any {
					s := obj(map[string]any{
						"mode":                            map[string]any{"type": "string", "enum": []string{"off", "shadow", "ab", "active"}},
						"experiment_id":                   map[string]any{"type": "string"},
						"min_conf_thinking":               map[string]any{"type": "number"},
						"min_conf_model":                  map[string]any{"type": "number"},
						"min_conf_escalate":               map[string]any{"type": "number"},
						"min_model_calls_before_taper":    map[string]any{"type": "integer"},
						"min_steps_before_taper":          map[string]any{"type": "integer"},
						"check_interval_calls":            map[string]any{"type": "integer"},
						"check_interval_steps":            map[string]any{"type": "integer"},
						"switch_cooldown_sec":             map[string]any{"type": "integer"},
						"max_switches_per_gen":            map[string]any{"type": "integer"},
						"sync_decision_timeout_ms":        map[string]any{"type": "integer"},
						"treatment_pct":                   map[string]any{"type": "integer"},
						"safe_step_gate":                  map[string]any{"type": "boolean"},
						"start_routing_enabled":           map[string]any{"type": "boolean"},
						"graph_propagation_enabled":       map[string]any{"type": "boolean"},
						"allow_lite_tail":                 map[string]any{"type": "boolean"},
						"parent_mid_task_comlink_enabled": map[string]any{"type": "boolean"},
						"cache_break_even_gate":           map[string]any{"type": "boolean"},
						"single_jump_on_cache_bust":       map[string]any{"type": "boolean"},
						"cross_tier_escalation":           map[string]any{"type": "boolean"},
						"escalation_all_roles":            map[string]any{"type": "boolean"},
					})
					s["additionalProperties"] = false
					s["description"] = "Dynamic tapering with parent-driven mid-task tapering (default on); isolates thinking_effort vs model_tier."
					return s
				}(),
				"constitutional_l0": str("Layer-0 rule text"),
				"host_peer":         str("Remote Comlink host peer"),
				"path_lease_mode":   str("downgrade_to_read_on_report|hold_through_review|release_on_report"),
				"workspace_uris":    strArr("Workspace file:// URIs"),
				"parent_swarm_id":   str("Parent swarm ID"),
				"child_request_id":  str("Child idempotency ID"),
				"parent_task_name":  str("Parent leased task"),
				"read_only":         boolP("Read-only child"),
				"budget_share":      intP("Child budget bps (0..10000)"),
				"inherit_verifiers": boolP("Inherit verifiers (true)"),
				"idle_ttl_seconds":  intP("Child idle TTL s (900)"),
				"ttl_seconds":       intP("Child hard TTL s (0=off)"),
				"path_envelope":     strArr("Child path envelope"),
				"recursion_policy": obj(map[string]any{
					"max_depth":               map[string]any{"type": "integer"},
					"max_children_per_node":   map[string]any{"type": "integer"},
					"max_active_swarms":       map[string]any{"type": "integer"},
					"max_tree_members":        map[string]any{"type": "integer"},
					"max_concurrent_active":   map[string]any{"type": "integer"},
					"max_cost_tier_rank":      map[string]any{"type": "integer"},
					"default_child_share_bps": map[string]any{"type": "integer"},
					"idle_ttl_seconds":        map[string]any{"type": "integer"},
					"ttl_seconds":             map[string]any{"type": "integer"},
					"allow_parallel_branches": map[string]any{"type": "boolean"},
				}),
				"tree_budget": obj(map[string]any{
					"max_tokens":          map[string]any{"type": "integer"},
					"max_weighted_units":  map[string]any{"type": "integer"},
					"optional_cap_tokens": map[string]any{"type": "integer"},
					"optional_cap_units":  map[string]any{"type": "integer"},
				}),
				"goal_store_mode":   str("default|sharded"),
				"shard_count":       intP("Sharded partitions"),
				"protocol_version":  intP("Protocol version (3)"),
				"consensus_mode":    str("single|majority|bft"),
				"threshold_t":       intP("Paillier quorum t (>=2)"),
				"threshold_n":       intP("Paillier authorities n (>=t)"),
				"authority_members": strArr("AuthorityCluster members"),
			}, "goal_purpose"),
		},
		{
			Name:        "nex_swarm_status",
			Description: "Inspect live swarm roster, models, active TaskLeases, ready tasks, effective_stats, orphan_hints, open Accords, and attention log (only for enrolled swarms).",
			Meta: map[string]any{
				"antigravity/alwaysLoad":  true,
				"openai/widgetAccessible": true,
			},
			InputSchema: obj(map[string]any{
				"swarm_id":      str("Swarm ID (inferred when omitted)"),
				"after_seq":     intP("Previous board_seq; pair with wait_seconds to wait for activity"),
				"status_digest": str("Pass 'start' or echo prior digest with after_seq for compact unchanged reply"),
				"include_quota": boolP("Include harness quota pools, remaining %, resets, and observed tree tokens"),
				"wait_seconds":  intP("Wait up to 1..20s for board changes past after_seq (default 0)"),
			}),
		},
		{
			Name:        "nex_worker_spawn",
			Description: "Spawn a single member, homogeneous/sharded batch (n or tasks[]), heterogeneous roster (members[]), or multi-pool batch (pools[], max 2048) with Ed25519 identity, model routing, start_parked, worktree/transport isolation, and atomic claims.",
			InputSchema: objDefs(map[string]any{"memberSpec": memberSpecDef}, spawnTopProps),
		},
		{
			Name:        "nex_worker_manage",
			Description: "Manage workers and lifecycle: models, switch_model, kill, finish, prune, merge_child, dismiss_attention, swap_stalled_witness, or break_review_pin_livelock.",
			InputSchema: obj(map[string]any{
				"swarm_id":            str("Swarm ID (or child swarm ID for prune)"),
				"action":              str("models|switch_model|kill|finish|prune|merge_child|dismiss_attention|swap_stalled_witness|break_review_pin_livelock"),
				"name":                str("Target member for switch_model, kill, or merge_child"),
				"names":               strArr("Batch member names for kill or switch_model"),
				"kill_all":            boolP("Kill all active non-coordinator members"),
				"kill_role":           str("Kill all active members with this role"),
				"model":               str("New model label/alias for switch_model"),
				"force":               boolP("For kill: discard dirty worktree; for finish: allow non-terminal tasks/gates"),
				"status":              str("For finish: completed (default)|cancelled"),
				"kill_members":        boolP("For finish: kill active non-coordinators before marking terminal"),
				"cascade":             boolP("Cascade finish/kill to active child swarms (default true)"),
				"event_id":            str("Pending attention event ID for dismiss_attention"),
				"task_name":           str("Target task for swap_stalled_witness or break_review_pin_livelock"),
				"stalled_witness":     str("Required witness to replace in-place on its review slot (requires reason_code)"),
				"replacement_witness": str("Explicit disjoint replacement verifier"),
				"reason_code":         enumStr("For swap_stalled_witness: confirmed_terminal_loss|explicit_release|authorized_revocation (required; silence alone never authorizes swap)", "confirmed_terminal_loss", "explicit_release", "authorized_revocation"),
				"evidence_ref":        str("Objective loss/release/revocation evidence ref for swap_stalled_witness"),
				"swaps": map[string]any{
					"type":        "array",
					"description": "Batch in-place review-slot swaps [{task_name, stalled_witness, replacement_witness?, reason_code?, evidence_ref?}]",
					"items": obj(map[string]any{
						"task_name":           str("Target task name"),
						"stalled_witness":     str("Target required witness name"),
						"replacement_witness": str("Optional replacement verifier"),
						"reason_code":         enumStr("confirmed_terminal_loss|explicit_release|authorized_revocation", "confirmed_terminal_loss", "explicit_release", "authorized_revocation"),
						"evidence_ref":        str("Optional objective evidence ref"),
					}, "task_name", "stalled_witness"),
				},
				"reason":               str("Rationale for prune/dismiss/recovery"),
				"keep_partial":         boolP("For prune: keep partial artifacts via IncompleteReturn (default true)"),
				"child_swarm_id":       str("Target child swarm ID for merge_child or prune"),
				"allow_disjoint_dirty": boolP("For merge_child: preserve disjoint dirty parent files (default true)"),
			}, "action"),
		},
		{
			Name:        "nex_task_create",
			Description: "Declare one task (name+purpose) or batch tasks[] (<=256/PlanRevision) with acceptance criteria, path leases, context_refs, outputs, dependencies, AccordGate deps, and witnesses. Be greedy with compute: heavily decompose coarse work into independent parallel tasks targeting half of available compute slots, and keep depends_on to true data edges only.",
			InputSchema: objDefs(map[string]any{
				"depItem":        depItemDef,
				"contextRefItem": contextRefDef,
				"gateDepItem":    gateDepDef,
				"taskItem":       taskItemDefCompact,
			}, taskCreateTopProps),
		},
		{
			Name:        "nex_task_claim",
			Description: "Claim generation-fenced Nexum TaskLease(s): single task_name, work-stealing next_ready=true, or batch claims[]. Optionally inline verified upstream depends_on artifacts via include_upstream_artifacts=true.",
			InputSchema: objDefs(map[string]any{"claimItem": obj(stripDesc(claimItemProps()))}, claimTopProps),
		},
		{
			Name:        "nex_work_report",
			Description: "Submit leased worker deliverable into content-addressed SHA-256 ArtifactStore and sign ProtocolVersionV3 StageReport, waking required witnesses. Supports compound claim_next_ready=true or park=true.",
			Meta: map[string]any{
				"antigravity/alwaysLoad":  true,
				"openai/widgetAccessible": true,
			},
			InputSchema: obj(map[string]any{
				"swarm_id":                str("Swarm ID"),
				"task_name":               str("Leased task name"),
				"content":                 str("Deliverable text, sha256:<owner digest>, or Concordia JSON"),
				"slot":                    str("Output slot (default 'output')"),
				"additional_slots":        map[string]any{"type": "object", "description": "Secondary slot_name -> content map", "additionalProperties": map[string]any{"type": "string"}},
				"media_type":              str("MIME type (default 'text/markdown')"),
				"outcome":                 str("completed (default)|attempted|failed_safely|specification_defect_reported"),
				"summary":                 str("Short 1-2 sentence board summary"),
				"child_swarm_ids":         strArr("Child swarm IDs for ChildSwarmProofRollups"),
				"auto_finish_children":    boolP("Finish active delegated child swarms before rollups"),
				"claim_next_ready":        boolP("Claim next ready unclaimed task after reporting"),
				"task_prefix":             str("Prefix filter when claim_next_ready=true"),
				"park":                    boolP("Park via MarkWaitMulti after reporting"),
				"wake_mode":               str("mentions (default)|events|any"),
				"protocol_version":        intP("Nexum Protocol version (3)"),
				"streaming_seal_signed":   boolP("Seal into Nexum v3 StreamingWorkReport"),
				"streaming_final_summary": str("Final summary for StreamingWorkReport"),
				"streaming_checkpoints": map[string]any{
					"type":        "array",
					"description": "Ordered WorkCheckpoint chunks",
					"items": obj(map[string]any{
						"content":   str("Checkpoint payload"),
						"summary":   str("Step summary"),
						"timestamp": str("RFC3339Nano UTC timestamp"),
					}, "content"),
				},
				"streaming_report":       map[string]any{"oneOf": []any{map[string]any{"type": "object"}, map[string]any{"type": "string"}}, "description": "Pre-signed sealed StreamingWorkReport"},
				"causal_stage_id":        str("Nexum v3 CausalSoDGraph stage_id"),
				"speculative_group":      str("ProtocolSpecV3 hedge group ID"),
				"speculative_attempt_id": str("Speculative attempt ID"),
				"speculative_winner":     boolP("Mark selected speculative winner"),
			}, "task_name", "content"),
		},
		{
			Name:        "nex_witness_review",
			Description: "Sign one or a batch (reviews[]) of independent Nexum WitnessReviews. Blocking dissent prevents acceptance without remediation; supports challenge_assessment and compound park=true.",
			InputSchema: objDefs(map[string]any{"reviewItem": obj(stripDesc(reviewItemProps()), "task_name", "assessment")}, reviewTopProps),
		},
		{
			Name:        "nex_task_resolve",
			Description: "Finalize one or a batch (tasks[] or accept_all_reviewed=true) of tasks as accept, reject, breach, incomplete, skip, cancel, or supersede with optional auto_reclaim, cascade, disposition, and dry_run.",
			InputSchema: objDefs(map[string]any{"resolveItem": obj(stripDesc(resolveItemProps()), "task_name", "outcome")}, resolveTopProps),
		},
		{
			Name:        "nex_task_mutate",
			Description: "Mid-flight DAG surgery (coordinator/planner): split, rewire, update, hold, or resume (with optional dry_run preview).",
			InputSchema: objDefs(map[string]any{
				"depItem":        depItemDef,
				"contextRefItem": contextRefDef,
				"gateDepItem":    gateDepDef,
				"taskItem":       taskItemDefFull,
			}, map[string]any{
				"swarm_id":            str("Swarm ID"),
				"action":              enumStr("split|rewire|update|hold|resume", "split", "rewire", "update", "hold", "resume"),
				"task_name":           str("Target task name"),
				"reason":              str("Audit rationale"),
				"subtasks":            arrRef("taskItem", "Replacement subtasks for split"),
				"rewire_downstream":   boolP("Rewire downstream tasks on split (default true)"),
				"rewire_to":           strArr("Explicit leaf subtasks for downstream rewire"),
				"depends_on":          arrRef("depItem", "Replacement depends_on for rewire"),
				"replace_depends_on":  boolP("Clear/replace depends_on even when empty"),
				"gate_dependencies":   arrRef("gateDepItem", "Replacement gate_dependencies for rewire"),
				"gate_deps":           arrRef("gateDepItem", "Alias for gate_dependencies"),
				"replace_gate_deps":   boolP("Clear/replace gate_dependencies even when empty"),
				"owned_paths":         strArr("Updated owned_paths"),
				"read_paths":          strArr("Updated read_paths"),
				"read_only":           boolP("Updated read_only flag"),
				"purpose":             str("Updated task purpose"),
				"acceptance_criteria": str("Updated acceptance criteria"),
				"required_witnesses":  strArr("Updated required witnesses (alias: witnesses)"),
				"cost_tier":           str("Updated cost_tier (trivial|standard|complex|critical)"),
				"heavy_compute":       boolP("Updated heavy_compute flag"),
				"swarm_wide":          boolP("Pause/resume entire swarm on hold/resume"),
				"dry_run":             boolP("Preview surgeryTx with zero state mutations"),
			}, "action"),
		},
		{
			Name:        "nex_accord_open",
			Description: "Open a collective Nexum v3 Accord + AccordGate (public, two_phase_sealed, or threshold_paillier) with sub-committees, evidence tasks/protocols, guards, bindings, vetoes, and auto-actuation.",
			InputSchema: objDefs(map[string]any{
				"roleReq":           roleReqDef,
				"evidencePredicate": evidencePredicateDef,
				"optionGuard":       optionGuardDef,
				"optionBinding":     optionBindingDef,
			}, map[string]any{
				"swarm_id":                  str("Swarm ID"),
				"gate_id":                   str("Unique Accord gate slug"),
				"purpose":                   str("Decision question"),
				"domain":                    str("Sub-committee domain label"),
				"privacy":                   str("public (default)|two_phase_sealed|threshold_paillier"),
				"ballot_mode":               str("single_choice (default)|approval"),
				"allow_proposals":           boolP("Allow dynamic nex_accord_propose options"),
				"require_proposal_close":    boolP("Require coordinator proposal close before voting"),
				"min_proposals":             intP("Min newly proposed options before voting"),
				"proposal_deadline_seconds": intP("Proposal window deadline seconds"),
				"proposal_close_at":         intP("v3 two-phase proposal freeze timestamp"),
				"threshold_enabled":         boolP("Enable (t,n)-Threshold Paillier DKG"),
				"threshold":                 intP("Threshold t (>=2) partial decryptions"),
				"threshold_authorities":     strArr("Independent threshold authority names/IDs"),
				"threshold_bits":            intP("Paillier bit width for threshold DKG"),
				"paillier_bits":             intP("Paillier modulus bit width"),
				"threshold_public_bundle":   map[string]any{"oneOf": []any{map[string]any{"type": "object"}, map[string]any{"type": "string"}}, "description": "External pure-public ThresholdPublicBundle"},
				"allow_veto":                boolP("Enable evidence-cited blocking vetoes"),
				"veto_overridable":          boolP("Allow veto override via override_weight"),
				"override_weight":           intP("Approval weight to override veto"),
				"veto_allowed_roles":        strArr("Roles allowed to veto (empty=all)"),
				"veto_require_evidence":     boolP("Require veto_evidence_ids citing attested evidence"),
				"max_vetoes_per_actor":      intP("Max vetoes per voter (default 1)"),
				"auto_resolve":              boolP("Auto-resolve once all ballots & evidence ready (default true)"),
				"auto_actuate_binding":      boolP("Actuate verified WinningBinding on decision"),
				"allow_successors":          boolP("Authorize ReturnManifest.SuccessorSpecs on decision"),
				"successor_specs":           map[string]any{"type": "array", "description": "1..16 v3 ProtocolSpecV3 objects", "items": map[string]any{"type": "object"}},
				"voters":                    strArr("Authorized non-coordinator voter names (up to 255)"),
				"subcommittee_members":      strArr("Domain sub-committee voter names"),
				"derive_from_tasks":         strArr("Derive voters from task workers & witnesses"),
				"reveal_rationale_authors":  boolP("Sealed rationale attribution (default false = anonymous shuffle)"),
				"weights":                   map[string]any{"type": "object", "description": "voter_name -> int weight"},
				"voter_roles":               map[string]any{"type": "object", "description": "voter_name -> string[] domain roles"},
				"mandatory_roles":           arrRef("roleReq", "Global RoleRequirements"),
				"evidence_tasks":            strArr("Attested or deferred upstream evidence task names"),
				"evidence_protocols": map[string]any{
					"type":        "array",
					"description": "ProtocolV3EvidenceBundle slots (string or object)",
					"items": map[string]any{
						"oneOf": []any{
							map[string]any{"type": "string"},
							obj(map[string]any{
								"id":                 str("EvidenceSlot ID"),
								"protocol_id":        str("64-hex ProtocolID"),
								"task_name":          str("Task name backing ProtocolID"),
								"expected_head":      str("Pinned terminal head SHA-256"),
								"expected_authority": str("Expected initiator name or 64-hex ID"),
							}),
						},
					},
				},
				"quorum":                     intP("Min participating voter count"),
				"min_participation_weight":   intP("Min participating weight"),
				"min_approval_count":         intP("Min approving voter count"),
				"min_approval_weight":        intP("Min winning approval weight"),
				"min_approval_margin_weight": intP("Min margin weight over runner-up"),
				"tie_break":                  str("deadlock (default)|lowest_priority|fewest_dissents|lexicographic_id"),
				"options": map[string]any{
					"type":        "array",
					"description": "Competing candidate options",
					"items": obj(map[string]any{
						"id":                         str("Option slug"),
						"title":                      str("Option title"),
						"disposition":                str("continue|remediate|retry|hold|refuse|renegotiate"),
						"require_evidence_tasks":     strArr("Guarded evidence task names"),
						"require_accepted":           boolP("Require evidence tasks accepted"),
						"require_no_witness_dissent": boolP("Fail closed on witness dissent"),
						"extra_mandatory_roles":      strArr("Extra required role names"),
					}, "id"),
				},
				"option_guards":                map[string]any{"type": "object", "description": "option_id -> OptionGuard", "additionalProperties": ref("optionGuard")},
				"option_bindings":              map[string]any{"type": "object", "description": "option_id -> OptionBinding", "additionalProperties": ref("optionBinding")},
				"option_extra_mandatory_roles": map[string]any{"type": "object", "description": "option_id -> RoleRequirement[]", "additionalProperties": arrRef("roleReq", "")},
			}, "gate_id", "purpose"),
		},
		{
			Name:        "nex_accord_propose",
			Description: "Propose a candidate option on an open Accord with allow_proposals=true, or set close_proposals=true/freeze_proposals=true (coordinator) to freeze proposals.",
			InputSchema: objDefs(map[string]any{
				"roleReq":           roleReqDef,
				"evidencePredicate": evidencePredicateDef,
				"optionGuard":       optionGuardDef,
				"optionBinding":     optionBindingDef,
			}, map[string]any{
				"swarm_id":                   str("Swarm ID"),
				"gate_id":                    str("Open Accord gate_id"),
				"id":                         str("New option slug"),
				"title":                      str("Option title"),
				"disposition":                str("continue|remediate|retry|hold|refuse|renegotiate"),
				"require_evidence_tasks":     strArr("Guarded evidence task names"),
				"require_accepted":           boolP("Require evidence tasks accepted"),
				"require_no_witness_dissent": boolP("Fail closed on witness dissent"),
				"guard":                      ref("optionGuard"),
				"binding":                    ref("optionBinding"),
				"extra_mandatory_roles":      arrRef("roleReq", "Extra RoleRequirements or role names"),
				"close_proposals":            boolP("Coordinator: close proposal window"),
				"freeze_proposals":           boolP("Coordinator: freeze v3 proposals (alias)"),
				"reason":                     str("Close/freeze rationale"),
			}, "gate_id"),
		},
		{
			Name:        "nex_accord_vote",
			Description: "Cast a signed ballot (Paillier+CDS94 on sealed Accords) and/or evidence-cited veto on an open Accord. Auto-infers gate_id when 1 Accord is open; supports park=true.",
			InputSchema: obj(map[string]any{
				"swarm_id":          str("Swarm ID"),
				"gate_id":           str("Accord gate_id (inferred if 1 open)"),
				"option_id":         str("Chosen option slug"),
				"position":          str("approve (default)|dissent|abstain"),
				"choices":           map[string]any{"type": "object", "description": "option_id -> approve|dissent|abstain map"},
				"finalize_ballot":   boolP("Mark approval ballot complete for auto_resolve"),
				"veto_option_id":    str("Option slug to veto"),
				"veto_evidence_ids": strArr("Attested evidence task IDs cited by veto"),
				"veto_reason":       str("Plaintext veto reason (kept separate from sealed rationale)"),
				"rationale":         str("Concise evidence-backed rationale"),
				"park":              boolP("Park via MarkWaitMulti after voting"),
				"wake_mode":         str("mentions (default)|events|any"),
			}, "rationale"),
		},
		{
			Name:        "nex_accord_resolve",
			Description: "Resolve an open Accord deterministically (two_phase_sealed or (t,n)-Threshold partial decryptions), verify V3AccordExportBundle offline, and unlock downstream AccordGates.",
			InputSchema: obj(map[string]any{
				"swarm_id":                   str("Swarm ID"),
				"gate_id":                    str("Accord gate_id"),
				"reason":                     str("Resolution note"),
				"prepare_threshold_snapshot": boolP("Return frozen public TwoPhaseThresholdSnapshot without mutating state"),
				"contribute_partial":         boolP("Authority: submit caller's isolated Chaum-Pedersen partial decryption"),
				"threshold_partial":          map[string]any{"oneOf": []any{map[string]any{"type": "object"}, map[string]any{"type": "string"}}, "description": "External TwoPhaseThresholdPartialDecryption"},
			}, "gate_id"),
		},
		{
			Name:        "nex_accord_attest",
			Description: "Attest a finalized upstream TaskHandoffV3 or ProtocolV3EvidenceBundle onto a deferred Accord EvidenceSlot (coordinator only).",
			InputSchema: obj(map[string]any{
				"swarm_id":    str("Swarm ID"),
				"gate_id":     str("Open Accord gate_id"),
				"task_name":   str("Finalized task name matching deferred evidence slot"),
				"evidence_id": str("ProtocolV3EvidenceBundle slot ID"),
				"protocol_id": str("64-hex ProtocolID matching slot"),
			}, "gate_id"),
		},
		{
			Name:        "nex_codex",
			Description: "Keep one immutable signed UTF-8 record (1..8192 B) per writer in a local in-memory Codex session (coordinator opens/closes; writers put; participants/coordinator get).",
			Meta:        map[string]any{"antigravity/alwaysLoad": true},
			InputSchema: obj(map[string]any{
				"swarm_id": str("Active local swarm ID"),
				"action":   enumStr("Session action", "open", "status", "put", "get", "close"),
				"writers":  strArr("Exact invited writer member names (for open)"),
				"session":  str("Session ID (for put/get/close)"),
				"writer":   str("Target writer name (for get)"),
				"value":    map[string]any{"type": "string", "minLength": 1, "maxLength": swarm.MaxCodexValueBytes, "description": "UTF-8 text 1..8192 B (for put; immutable)"},
			}, "swarm_id", "action"),
		},
		{
			Name:        "nex_fari",
			Description: "Exchange signed private Fari frames (fari/stream/v1) with an active swarm member (up to 4096 tokens/bytes per frame, 65536 tokens/stream, 2048 threads, 65536 frames/swarm). Use inbox, read, or send; frames grant no authority.",
			Meta:        map[string]any{"antigravity/alwaysLoad": true},
			InputSchema: obj(map[string]any{
				"swarm_id": str("Active local, attached remote, or assigned task swarm ID"),
				"action":   enumStr("List threads, read, or send", "inbox", "read", "send"),
				"peer":     str("Peer member name (for read/send)"),
				"kind":     enumStr("Frame kind for send", "say", "part", "end", "cancel", "which", "clarify", "echo", "teach", "refer"),
				"text":     str("Plain UTF-8 text (up to 4096 bytes)"),
				"tokens": map[string]any{
					"type": "array", "maxItems": fari.MaxTokensV1,
					"items":       map[string]any{"type": "integer", "minimum": 0, "maximum": 65535},
					"description": "Fari tokens (up to 4096/frame, 65536/stream)",
				},
				"reply_to":     str("Cited frame ID (continuation or which frame)"),
				"task_name":    str("Shared Scriptum task name"),
				"decision":     str("Signed Scriptum proposal ID (requires task_name)"),
				"after_seq":    map[string]any{"type": "integer", "minimum": 0, "description": "Read frames strictly after seq (also acks up to seq)"},
				"limit":        map[string]any{"type": "integer", "minimum": 0, "maximum": swarm.MaxFariReadLimit, "description": "Max frames (default 256, max 1024)"},
				"unread_only":  boolP("Read only unacked frames starting at caller acked cursor and advance cursor"),
				"wait_seconds": map[string]any{"type": "integer", "minimum": 0, "maximum": swarm.MaxFariWaitSeconds, "description": "Long-poll wait up to 30s for new frames (wakes immediately)"},
			}, "swarm_id", "action"),
		},
		{
			Name:        "nex_board_post",
			Description: "Post a Discussion Plane message with optional @mentions, channel/thread_id/intent/ttl_hops routing, silent=true (zero wakes), and notify[] targets.",
			InputSchema: obj(map[string]any{
				"swarm_id":       str("Swarm ID"),
				"text":           str("Message text with optional @member/@all"),
				"task_name":      str("Linked task name"),
				"accord_gate_id": str("Linked Accord gate_id"),
				"channel":        str("Scoped channel (contracts, hazards, task:<name>, domain:<name>)"),
				"thread_id":      str("Thread slug for monotonic ttl_hops"),
				"intent":         str("fyi (default)|contract|request_reply|critique"),
				"ttl_hops":       intP("Hop budget 0..6 (default 2; silent at 0)"),
				"silent":         boolP("Deliver passively without waking peers"),
				"notify":         strArr("Explicit member names to wake"),
			}, "text"),
		},
		{
			Name:        "nex_board_read",
			Description: "Read Discussion Plane messages and Commitment Cards with unread-aware defaults, filters, format=compact|full|digest, and previews. Advances LastReadSeq ONLY on unfiltered reads.",
			Meta: map[string]any{
				"antigravity/alwaysLoad":  true,
				"openai/widgetAccessible": true,
			},
			InputSchema: obj(map[string]any{
				"swarm_id":        str("Swarm ID"),
				"since_seq":       intP("Return entries strictly after seq (0 from start; >0 forces forward mode)"),
				"unread_only":     boolP("Only entries after LastReadSeq"),
				"author":          str("Filter by author"),
				"task_name":       str("Filter by task_name"),
				"accord_gate_id":  str("Filter by Accord gate_id"),
				"channel":         str("Filter by channel"),
				"thread_id":       str("Filter by thread_id"),
				"intent":          str("Filter by intent: fyi|contract|request_reply|critique"),
				"kinds":           strArr("Filter by kinds: chat|commitment|system"),
				"actions":         strArr("Filter by actions (post, work_reported, witness_reviewed)"),
				"mention":         str("Filter by @mentioned member or 'me'"),
				"format":          str("compact (default)|full|digest"),
				"include_preview": intP("Artifact preview length (chars) on work_reported"),
				"limit":           intP("Max entries (default 50, max 1000)"),
				"tail":            boolP("When since_seq=0 return latest limit entries; ignored when since_seq>0 (forward mode)"),
			}),
		},
		{
			Name:        "nex_artifact_read",
			Description: "Read and SHA-256 verify one or a batch (task_names[]/digests[]) of task artifacts, or resolve a Nectere context/draft/entity URI (uri), with optional slot and offset/max_bytes slicing.",
			InputSchema: obj(map[string]any{
				"swarm_id":       str("Swarm ID"),
				"digest":         str("64-hex SHA-256 digest, 12+ prefix, or nectere:// URI"),
				"task_name":      str("Task name to read artifact for"),
				"slot":           str("Output slot (default primary)"),
				"uri":            str("Optional context/draft/entity URI (e.g. nectere://context/<swarm_id>/<tier>[@<seq>] or nectere://draft/<id>)"),
				"task_names":     taskNameOrItemSchema,
				"digests":        digestOrItemSchema,
				"max_bytes":      intP("Max bytes per artifact (default 65536; -1 unbounded)"),
				"offset":         intP("Starting byte offset"),
				"include_diff":   boolP("Attach bounded owned_paths git diff"),
				"diff_max_bytes": intP("Max diff bytes (default 16384; max 65536)"),
			}),
		},
		{
			Name:        "nex_wait",
			Description: "Park cleanly in zero-token idle state via MarkWaitMulti (swarm_id='all' when enrolled in >1 swarm). Refuses to park if actionable work or a non-delegated active lease exists. End turn on parked=true.",
			Meta: map[string]any{
				"antigravity/alwaysLoad":  true,
				"openai/widgetAccessible": true,
			},
			InputSchema: obj(map[string]any{
				"swarm_id":                     str("Swarm ID or 'all'"),
				"wake_mode":                    str("mentions (worker default)|events (coordinator default)|any"),
				"allow_park_with_active_lease": boolP("Allow parking while holding a non-delegated active lease"),
				"blocked_on_pkg":               str("Go pkg waiting on before resume"),
				"blocked_on_task":              str("Task name waiting on before resume"),
				"blocked_on_member":            str("Member name waiting on before resume"),
				"max_wait_sec":                 intP("Max wait seconds before auto-wake"),
			}),
		},
		{
			Name:        "nex_blackboard_put",
			Description: "Append a SHA-256 hash-chained typed entry (finding|contract|hazard|interface_reservation) to the Blackboard with optional parent promotion and passive channel notify.",
			InputSchema: obj(map[string]any{
				"swarm_id":          str("Swarm ID"),
				"kind":              str("finding|contract|hazard|interface_reservation"),
				"domain":            str("Domain/module label"),
				"title":             str("Short title"),
				"body":              str("Detailed entry body"),
				"id":                str("Caller-chosen entry ID"),
				"files":             strArr("Affected file paths/prefixes"),
				"status":            str("open (default)|confirmed|superseded|resolved"),
				"supersedes_id":     str("Superseded prior entry ID"),
				"evidence_ref":      str("Supporting artifact digest/task ref"),
				"promote_to_parent": boolP("Mirror into parent swarm blackboard (requires depth > 0)"),
				"notify_channel":    str("Board channel for silent notification"),
				"signed":            boolP("Sign entry with caller Ed25519 identity"),
			}, "kind", "domain", "title", "body"),
		},
		{
			Name:        "nex_blackboard_query",
			Description: "Query the typed Blackboard by kind, domain, status, file prefix, or sequence number (defaults include_ancestors=true at depth > 0).",
			InputSchema: obj(map[string]any{
				"swarm_id":                str("Swarm ID"),
				"kind":                    str("finding|contract|hazard|interface_reservation"),
				"domain":                  str("Domain filter"),
				"status":                  str("open|confirmed|superseded|resolved"),
				"file":                    str("File path/prefix filter"),
				"since_seq":               intP("Return entries strictly after seq"),
				"limit":                   intP("Max entries"),
				"include_ancestors":       boolP("Include ancestor blackboards (default true at depth > 0)"),
				"include_workspace_peers": boolP("Include sibling swarms' contracts/hazards and workspace notes"),
			}),
		},
		{
			Name:        "nex_accord_promote",
			Description: "Promote a terminal decided or unbroken_tie Stage-1 public Accord into a fixed-option Stage-2 Accord (default privacy=two_phase_sealed; coordinator only).",
			InputSchema: obj(map[string]any{
				"swarm_id":                 str("Swarm ID"),
				"source_gate_id":           str("Terminal Stage-1 gate_id"),
				"target_gate_id":           str("New Stage-2 gate_id"),
				"title":                    str("Stage-2 purpose override"),
				"top_k":                    intP("Top-K Stage-1 options to freeze (1..32)"),
				"option_ids":               strArr("Explicit Stage-1 option IDs to freeze"),
				"voters":                   strArr("Non-coordinator voters (1..255)"),
				"derive_from_tasks":        strArr("Derive voters from task workers & witnesses"),
				"carry_guards":             boolP("Carry Stage-1 guards/bindings/roles"),
				"evidence_tasks":           strArr("Attested/deferred evidence task names"),
				"privacy":                  str("two_phase_sealed (default)|threshold_paillier|public"),
				"quorum":                   intP("Min voter participation"),
				"threshold":                intP("Min approval threshold"),
				"allow_veto":               boolP("Enable vetoes on Stage-2"),
				"reveal_rationale_authors": boolP("Sealed rationale attribution (default false)"),
			}, "source_gate_id", "target_gate_id"),
		},
		{
			Name:        "nex_workspace",
			Description: "Coordinate peer workspace sessions, advisory soft path claims, notes, and messages across concurrent sessions sharing a repository.",
			InputSchema: obj(map[string]any{
				"action":                     enumStr("Workspace bus action", "status", "join", "claim", "release", "note", "message", "read", "leave", "expand_lease"),
				"workspace_uris":             strArr("Workspace paths or file:// URIs"),
				"ws_key":                     str("Canonical workspace key override"),
				"swarm_id":                   str("Enrolled swarm ID when acting for a swarm"),
				"task_name":                  str("Active task name (expand_lease)"),
				"include_matching_pkg_tests": boolP("Auto-include *_test.go in target pkg (expand_lease)"),
				"label":                      str("Human-readable session label (join/claim)"),
				"goal":                       str("Brief session goal (join/claim)"),
				"paths":                      strArr("Relative repo paths or globs"),
				"ttl_seconds":                intP("Soft-claim TTL s (default 900, 60..3600)"),
				"kind":                       str("Note kind (contract|hazard|interface_reservation|handoff) or read filter"),
				"title":                      str("Note title"),
				"body":                       str("Note body"),
				"status":                     str("Note status: open|confirmed|superseded|resolved"),
				"supersedes_id":              str("Superseded prior note ID"),
				"id":                         str("Caller-chosen note ID"),
				"to":                         str("Message target: swarm_id, conv:<id>, peer:<id>, or all"),
				"to_member":                  str("Target member in target swarm"),
				"text":                       str("Message text"),
				"intent":                     str("fyi|request_reply|lease_request|lease_yielded|handoff"),
				"thread_id":                  str("Thread slug for monotonic ttl_hops"),
				"ttl_hops":                   intP("Hop budget 0..6 (default 2)"),
				"silent":                     boolP("Deliver without waking target"),
				"wake":                       boolP("Explicitly wake target local solo session"),
				"from_label":                 str("Sender label override"),
				"artifact_ref": func() map[string]any {
					s := obj(map[string]any{
						"swarm_id":  str("Source swarm ID"),
						"task_name": str("Source task name"),
						"slot":      str("Output slot (default 'output')"),
						"sha256":    str("64-hex SHA-256 digest"),
					}, "swarm_id", "task_name", "sha256")
					s["description"] = "Read-only artifact reference for note/message"
					return s
				}(),
				"branch":        str("Attached git branch"),
				"commit_sha":    str("Attached git commit SHA"),
				"since_seq":     intP("Return workspace events after seq"),
				"unread_only":   boolP("Return only unread events"),
				"path":          str("Path/prefix filter for read"),
				"from":          str("Sender filter for read"),
				"limit":         intP("Max events (default 50, max 500)"),
				"include_dirty": boolP("Attribute dirty git files in status (default true)"),
			}, "action"),
		},
		{
			Name:        "nex_scriptum",
			Description: "Collaboratively edit one shared workspace file in memory under a task lease and publish a reviewed patch (coordinator opens/applies/discards; invited workers edit/sync; leased worker resolves/reports; read replays evidence).",
			InputSchema: obj(map[string]any{
				"swarm_id":     str("Active local swarm ID"),
				"task_name":    str("Integration task with witness, owned_paths, and outputs [patch, scriptum]"),
				"action":       enumStr("Scriptum lifecycle action", "open", "read", "edit", "sync", "resolve", "report", "apply", "discard"),
				"path":         str("Workspace-relative file path (for open)"),
				"contributors": strArr("Additional local worker names (for open)"),
				"backend":      enumStr("Backend for open (codex = one signed edit per writer on common base)", "codex"),
				"replicated":   boolP("Independent in-memory drafts for leased worker + 1..2 invited workers (for open)"),
				"revision":     str("Scriptum revision ID (required for edit/resolve/report/apply)"),
				"offset":       intP("Zero-based UTF-8 byte offset in revision (for edit/resolve)"),
				"before":       str("Exact text at offset, empty for insertion (for edit/resolve)"),
				"after":        str("Replacement text, empty for deletion (for edit/resolve)"),
				"reason":       str("Signed decision reason (for edit/resolve)"),
				"fari_id":      str("Verified nex_fari frame ID cited in decision"),
			}, "swarm_id", "task_name", "action"),
		},
		{
			Name:        "nex_proof_export",
			Description: "Read-only offline-verifiable V3 cryptographic proof export (TaskHandoffV3, V3AccordExportBundle, ProtocolV3EvidenceBundle, streaming/causal/epoch/threshold proofs).",
			Meta: map[string]any{
				"ui":                         map[string]any{"resourceUri": MCPAppProofCardURI},
				"ui/resourceUri":             MCPAppProofCardURI,
				"openai/outputTemplate":      MCPAppProofCardURI,
				"openai/widgetAccessible":    true,
				"openai/widgetPrefersBorder": true,
			},
			InputSchema: obj(map[string]any{
				"swarm_id":                  str("Swarm ID"),
				"task_names":                strArr("Subset of finalized task names"),
				"accord_gate_ids":           strArr("Subset of Accord gate IDs"),
				"include_children":          boolP("Include ChildSwarmProofRollups (default false)"),
				"include_v3_proofs":         boolP("Include all Nexum v3 offline proofs"),
				"verify_causal_sod":         boolP("Include verified CausalSoDProofBundle"),
				"verify_epoch_chain":        boolP("Include verified EpochCommits/CertifiedCheckpoints"),
				"include_streaming_reports": boolP("Include verified StreamingWorkReports"),
				"include_protocol_v3":       boolP("Include verified ProtocolV3Transcripts"),
				"include_threshold_accords": boolP("Include verified TwoPhase/Threshold V3AccordExportBundles"),
			}),
		},
		{
			Name:        "nex_external_effect",
			Description: "Execute, inspect, and crash-reconcile capability-fenced external effects via AEAD Outbox (coordinator, actuator, or external_effects-scoped worker only).",
			InputSchema: obj(map[string]any{
				"swarm_id":           str("Swarm ID"),
				"action":             enumStr("Effect action", "intend", "apply", "status", "list", "reconcile"),
				"effect_id":          str("Stable effect ID (1..128 chars)"),
				"namespace":          str("Registered destination namespace (fail-closed)"),
				"payload":            map[string]any{"description": "JSON object or string payload"},
				"accord_gate_id":     str("Authorizing Accord gate_id"),
				"accord_id":          str("Authorizing AccordID"),
				"accord_head":        str("Verified Accord head hash"),
				"winning_option_id":  str("Decided winning_option_id"),
				"winning_commitment": str("Decided winning_commitment SHA-256"),
				"idempotency_key":    str("Deduplication key"),
				"effect_type":        str("Effect subtype (ci_trigger, webhook, release_tag)"),
				"target":             str("External target identifier"),
				"parameters":         map[string]any{"type": "object", "description": "Structured parameters merged into payload"},
				"dry_run":            boolP("Validate and record intent without side effects"),
				"task_name":          str("Linked task name"),
				"evidence":           str("Supporting evidence digest/ref"),
				"phase":              str("Phase filter for list: intended|dispatching|confirmed|unknown|quarantined"),
			}),
		},
		{
			Name:        "nex_federation_peers",
			Description: "List and rank live Nectere Comlink federation peers (HostCapacity, signed Profile, DualLane status) for swarm routing. ONLY for Nectere swarm federation.",
			Meta: map[string]any{
				"ui":                         map[string]any{"resourceUri": MCPAppMeshCardURI},
				"ui/resourceUri":             MCPAppMeshCardURI,
				"openai/outputTemplate":      MCPAppMeshCardURI,
				"openai/widgetAccessible":    true,
				"openai/widgetPrefersBorder": true,
			},
			InputSchema: obj(map[string]any{
				"swarm_id":                 str("Optional swarm ID context"),
				"target_family":            str("Model family boost (google|anthropic)"),
				"target_bucket":            str("Quota bucket boost"),
				"preferred_role":           str("Host role hint: general|worker|verifier_farm|edge"),
				"preferred_host_kind":      str("Preferred host kind boost"),
				"required_host_kind":       str("Required host kind filter"),
				"require_git_ref":          boolP("Require git_ref support"),
				"require_online":           boolP("Only online verified circuits"),
				"require_verified_profile": boolP("Only Ed25519-verified Profile records"),
				"min_free_slots":           intP("Min free worker slots"),
				"max_staleness_sec":        intP("Max telemetry age s (default 90)"),
				"include_offline":          boolP("Include offline/directory peers"),
				"refresh_profiles":         boolP("Refresh signed Profiles via whois"),
				"forum":                    boolP("Filter/rank via NECTERE_FORUM_INPUT without contacting peers"),
				"limit":                    intP("Max ranked peers (default 50, max 256)"),
				"node_selector":            str("Hard peer label selector (k=v,...)"),
				"tolerations":              str("Peer taint tolerations (k=v:effect,...)"),
				"show_labels":              boolP("Include nectere.io/* system labels"),
			}),
		},
		{
			Name:        "nex_budget_transfer",
			Description: "Transfer or reclaim token budget within caller's authorized swarm subtree under chargeledger conservation (coordinator, broker, or operator only).",
			InputSchema: obj(map[string]any{
				"swarm_id":      str("Swarm ID"),
				"action":        str("transfer|reclaim|status"),
				"from_swarm_id": str("Source swarm ID in subtree"),
				"to_swarm_id":   str("Destination swarm ID in subtree"),
				"amount":        intP("Token amount (0 reclaims all available)"),
				"reason":        str("Audit reason"),
			}),
		},
		{
			Name:        "nex_steer",
			Description: "Manage signed L1-L5 dynamic steering directives (Layer 0 immutable via ErrConstitutionalLock; set/revoke restricted to coordinator or PermitSteer operator L3-L5).",
			InputSchema: obj(map[string]any{
				"swarm_id":                 str("Swarm ID"),
				"action":                   str("set|revoke|compose|list (default list)"),
				"directive_id":             str("Directive slug (auto on set, required on revoke)"),
				"layer":                    intP("Steering layer 1..5 (L0 rejected)"),
				"op":                       str("append (default)|replace|revoke"),
				"content":                  str("Directive UTF-8 text"),
				"priority":                 intP("Priority within layer"),
				"ttl_turns":                intP("TTL in turns (>=0)"),
				"expires_height":           intP("Expiry swarm height (0=none)"),
				"reason":                   str("Audit rationale"),
				"ratification_protocol_id": str("64-hex ratifying protocol hash"),
				"selector": obj(map[string]any{
					"roles":           strArr("Target roles"),
					"micro_roles":     strArr("Target agent names"),
					"subsystems":      strArr("Target subsystems"),
					"model_families":  strArr("Target model families"),
					"tags":            strArr("Target capability tags"),
					"agent_ids":       strArr("Target member IDs"),
					"shards":          intArr("Target shard indices"),
					"min_fail_streak": intP("Min fail/escalation streak"),
				}),
				"member": str("Member name for compose"),
				"profile": obj(map[string]any{
					"agent_id":     str("Agent ID"),
					"role":         str("Role"),
					"micro_role":   str("Micro-role"),
					"subsystem":    str("Subsystem"),
					"model_family": str("Model family"),
					"shard":        intP("Shard index"),
					"tags":         strArr("Capability tags"),
					"fail_streak":  intP("Fail streak"),
				}),
			}),
		},
		{
			Name:        "nex_verify_run",
			Description: "Run an allowlisted build/test command via BuildBroker with CPU semaphore gating, server-measured tree/closure digests, and signed ExecutionReceipt caching (run_class defaults to fail-closed unclassified/no-reuse).",
			InputSchema: obj(map[string]any{
				"swarm_id":             str("Swarm ID for workspace/scope inference"),
				"workspace_dir":        str("Target workspace path or file:// URI"),
				"argv":                 strArr("Allowlisted argv [go|make|antigravity|python3|npm|pytest|cargo, ...]"),
				"env":                  map[string]any{"type": "object", "description": "Allowlisted env overrides", "additionalProperties": map[string]any{"type": "string"}},
				"timeout_seconds":      intP("Timeout s (default 300, max 900)"),
				"bypass_cache":         boolP("Force fresh execution"),
				"workspace_key":        str("Canonical workspace key override"),
				"base_commit_sha":      str("Base git commit SHA hint"),
				"run_class":            enumStr("P2C run class (omitted=fail-closed no reuse): pure_pinned|fresh_independent|mutable_bounded|external_effect", "pure_pinned", "fresh_independent", "mutable_bounded", "external_effect"),
				"repetition_id":        str("Explicit repetition ID (forces isolated non-coalesced run)"),
				"scope":                str("Isolation/authorization scope (defaults to swarm_id)"),
				"principal":            str("Caller principal (must match verified identity)"),
				"policy_digest":        str("Optional policy digest for Authorizer"),
				"generated_inputs":     strArr("Workspace-relative generated input paths/globs"),
				"embedded_inputs":      strArr("Workspace-relative embedded input paths/globs"),
				"sibling_module_roots": strArr("Local sibling module root directories"),
				"allow_bounded_reuse":  boolP("Allow TTL-bounded reuse for mutable_bounded"),
				"bounded_validity":     str("Bounded reuse TTL duration (e.g. '30s', '5m')"),
				"trusted_runners":      strArr("Allowed runner IDs for receipt trust"),
				"mutable_inputs":       boolP("Declare inputs mutable (withholds reusable cache)"),
				"output_rel_path":      str("Workspace-relative output artifact path to hash"),
			}, "argv"),
		},
		{
			Name:        "nex_swarm_join",
			Description: "List, join, or leave swarms hosted on remote Comlink peers over the composable mesh control plane.",
			InputSchema: obj(map[string]any{
				"action":          enumStr("list (default)|join|leave", "list", "join", "leave"),
				"peer":            str("Remote Comlink peer number, short ID, or contact"),
				"swarm_id":        str("Target remote swarm ID (for join/leave)"),
				"role":            str("worker (default)|verifier|planner|operator"),
				"name":            str("Member name for join"),
				"model":           str("Advertised model for join"),
				"host_kind":       str("Caller host kind"),
				"provider_family": str("Provider family preference"),
				"brief":           str("Capability brief for join"),
				"capability_tags": strArr("Capability tags for join"),
				"status_filter":   str("Status filter for list"),
				"parent_swarm_id": str("Parent filter for list"),
				"active_only":     boolP("Only active swarms for list"),
				"limit":           intP("Max swarms for list"),
			}),
		},
		{
			Name:        "nex_decision_eval",
			Description: "Run a bounded Beyond Decisions evaluation locally or over a Comlink decisions_api peer.",
			InputSchema: obj(map[string]any{
				"hook":                str("Decision hook name"),
				"swarm_id":            str("Swarm ID context"),
				"task_name":           str("Task name context"),
				"prompt":              str("Primary decision prompt"),
				"context":             str("Additional context"),
				"peer":                str("Remote decisions_api peer"),
				"local_only":          boolP("Restrict to local runner"),
				"model":               str("Recipe model override"),
				"primary_question_id": str("Primary question ID"),
				"timeout_ms":          intP("Timeout ms"),
				"questions":           map[string]any{"type": "object", "description": "Typed question map"},
				"meta":                map[string]any{"type": "object", "description": "ShadowMeta correlation metadata"},
			}),
		},
		{
			Name:        "nex_compute",
			Description: "Interact with the local shared compute exchange over compute.sock (discover peers, quotes/profiles, balances, and run/fetch leased jobs).",
			InputSchema: obj(map[string]any{
				"action":       enumStr("Compute exchange action", "paired", "availability", "profiles", "offer", "reserve", "start", "status", "release", "report", "run", "balances", "fetch"),
				"peer":         str("Paired peer ID/alias or 'auto'"),
				"profile":      str("Execution profile name"),
				"request_id":   str("Request ID"),
				"fence":        intP("Reservation fence token (for start)"),
				"job":          map[string]any{"type": "object", "description": "Signed compute.Job payload (for reserve)"},
				"out_dir":      str("Detached artifact directory"),
				"max_wait_sec": intP("Max wait s for run (default 60, max 300)"),
			}, "action"),
		},
		{
			Name:        "nex_tool_discover",
			Description: "Dynamically discover the best matching MCP tools across all installed plugins (Gmail, Chat, Docs, Sheets, Drive, Calendar, Chrome DevTools, Doc Review, Nectere, etc.) in one call using Fari-gated relevance scoring and compact parameter summaries to save prompt context tokens.",
			InputSchema: obj(map[string]any{
				"query":          str("Natural-language task intent or keywords (e.g. 'search unread gmail threads and post to chat')"),
				"servers":        strArr("Optional MCP server name filters"),
				"role":           enumStr("Role filter (auto-detected from swarm when omitted)", "all", "worker", "verifier", "coordinator"),
				"limit":          intP("Max matching tools to return (default 6, max 15)"),
				"include_schema": boolP("Include full JSON inputSchema for matched tools (default false for minimal context tokens)"),
				"include_weak":   boolP("Include low-confidence fallback matches (default false)"),
			}, "query"),
		},
		{
			Name:        "nex_inbox",
			Description: "List, inspect, or answer cross-swarm human questions with optimistic revision guards.",
			InputSchema: obj(map[string]any{
				"action":           enumStr("Inbox action", "list", "get", "answer"),
				"view":             enumStr("questions (default), or invitations: a read-only summary the operator must first share with you", "questions", "invitations"),
				"swarm_id":         str("Filter or target swarm ID"),
				"question_id":      str("Question ID or dedup key"),
				"status":           enumStr("Status filter or answer target", "unresolved", "answered", "dismissed", "superseded", "all"),
				"include_answered": boolP("Include resolved questions"),
				"revision":         str("Expected revision guard (answer)"),
				"answer":           str("Answer text (answer)"),
				"answered_by":      str("Ignored; verified caller identity is used"),
				"request_id":       str("Optional idempotency key (answer)"),
			}, "action"),
		},
		{
			Name:        "nex_continuity",
			Description: "Read Memoria handoffs, manage wait_for_swarm_ids dependencies, and inspect read-only mesh capacity.",
			InputSchema: obj(map[string]any{
				"action":             enumStr("Continuity action", "handoffs", "handoff_get", "wait_for", "wait_status", "wait_list", "mesh_status"),
				"swarm_id":           str("Filter or target swarm ID"),
				"wait_for_swarm_ids": strArr("Upstream swarm IDs (wait_for)"),
				"max_turn1_fanout":   intP("Bounded Turn-1 fanout (1..64, default 16)"),
			}, "action"),
		},
	}
}
