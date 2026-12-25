package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestToolDefinitions_SchemaDeduplicationSizeBudget(t *testing.T) {
	t.Parallel()

	defs := ToolDefinitions()
	if len(defs) != 38 {
		t.Fatalf("ToolDefinitions() count = %d, want 38", len(defs))
	}

	const baselineBytes = 143353
	const maxAllowedBytes = 86011 // >= 40% reduction vs baseline 143,353 bytes
	raw := ToolDefinitionsListJSON()
	reductionPct := 100.0 * float64(baselineBytes-len(raw)) / float64(baselineBytes)
	t.Logf("ToolDefinitionsListJSON: %d bytes (%.2f%% reduction vs %d baseline)", len(raw), reductionPct, baselineBytes)
	if len(raw) > maxAllowedBytes {
		t.Fatalf("ToolDefinitionsListJSON() = %d bytes (%.2f%% reduction), want <= %d bytes (>=40%% reduction vs %d)",
			len(raw), reductionPct, maxAllowedBytes, baselineBytes)
	}

	byName := make(map[string]ToolDef, len(defs))
	for _, d := range defs {
		byName[d.Name] = d
	}

	// Verify $defs/$ref deduplication is active on the large schemas and resolves cleanly.
	for _, toolName := range []string{
		"nex_worker_spawn",
		"nex_task_create",
		"nex_task_mutate",
		"nex_accord_open",
		"nex_accord_propose",
		"nex_task_claim",
		"nex_witness_review",
		"nex_task_resolve",
	} {
		def, ok := byName[toolName]
		if !ok {
			t.Fatalf("missing tool %q", toolName)
		}
		defsMap, ok := def.InputSchema["$defs"].(map[string]any)
		if !ok || len(defsMap) == 0 {
			t.Fatalf("%s missing $defs map for schema deduplication", toolName)
		}
		wire, err := json.Marshal(def.InputSchema)
		if err != nil {
			t.Fatalf("marshal %s schema: %v", toolName, err)
		}
		if !strings.Contains(string(wire), `"$ref":"#/$defs/`) {
			t.Fatalf("%s schema wire JSON does not contain $ref pointers", toolName)
		}
		resolved := ResolveSchemaNode(def.InputSchema, def.InputSchema)
		if _, hasDefs := resolved["$defs"]; hasDefs {
			t.Fatalf("ResolveSchemaNode(%s) should strip $defs", toolName)
		}
		if _, hasProps := resolved["properties"].(map[string]any); !hasProps {
			t.Fatalf("ResolveSchemaNode(%s) missing properties", toolName)
		}
	}

	// Verify nex_worker_spawn memberSpec $defs resolves both members[] and pools[] with pool extensions.
	spawn := byName["nex_worker_spawn"]
	spawnDefs := spawn.InputSchema["$defs"].(map[string]any)
	if _, ok := spawnDefs["memberSpec"].(map[string]any); !ok {
		t.Fatalf("nex_worker_spawn missing $defs.memberSpec")
	}
	spawnProps := spawn.InputSchema["properties"].(map[string]any)
	poolItems := ResolveSchemaNode(spawn.InputSchema, spawnProps["pools"].(map[string]any)["items"].(map[string]any))
	poolProps := poolItems["properties"].(map[string]any)
	for _, wantKey := range []string{"name", "role", "model", "strict_model_pin", "allow_spillover", "n", "count", "tasks", "witness_pool"} {
		if _, ok := poolProps[wantKey]; !ok {
			t.Fatalf("resolved nex_worker_spawn.pools.items missing %q", wantKey)
		}
	}
}

func TestMCPProfileFiltering(t *testing.T) {
	allDefs := ToolDefinitions()
	allJSON := ToolDefinitionsListJSONForProfile(MCPProfileAll)
	if len(allJSON) != len(ToolDefinitionsListJSON()) {
		t.Fatalf("all profile JSON len=%d != base len=%d", len(allJSON), len(ToolDefinitionsListJSON()))
	}
	if NormalizeMCPProfile("") != MCPProfileAll || NormalizeMCPProfile("unknown") != MCPProfileAll {
		t.Fatalf("expected empty/unknown profile to default to all")
	}
	if NormalizeMCPProfile("  VERIFIER ") != MCPProfileVerifier {
		t.Fatalf("expected case-insensitive verifier normalization")
	}

	t.Setenv(EnvMCPProfile, "verifier")
	if got := MCPProfileFromEnv(); got != MCPProfileVerifier {
		t.Fatalf("MCPProfileFromEnv() = %q, want verifier", got)
	}

	workerTools := ToolDefinitionsForProfile(MCPProfileWorker)
	verifierTools := ToolDefinitionsForProfile(MCPProfileVerifier)
	coordTools := ToolDefinitionsForProfile(MCPProfileCoordinator)

	nameSet := func(list []ToolDef) map[string]bool {
		m := make(map[string]bool, len(list))
		for _, d := range list {
			m[d.Name] = true
		}
		return m
	}

	wSet := nameSet(workerTools)
	if !wSet["nex_task_claim"] || !wSet["nex_work_report"] || !wSet["nex_scriptum"] || !wSet["nex_wait"] {
		t.Fatalf("worker profile missing core worker tools: %v", wSet)
	}
	for _, forbid := range []string{"nex_witness_review", "nex_task_resolve", "nex_accord_open", "nex_budget_transfer", "nex_steer"} {
		if wSet[forbid] {
			t.Fatalf("worker profile must exclude %q", forbid)
		}
	}

	vSet := nameSet(verifierTools)
	if !vSet["nex_witness_review"] || !vSet["nex_artifact_read"] || !vSet["nex_accord_vote"] || !vSet["nex_proof_export"] || !vSet["nex_verify_run"] {
		t.Fatalf("verifier profile missing core verifier tools: %v", vSet)
	}
	for _, forbid := range []string{"nex_swarm_init", "nex_worker_spawn", "nex_task_create", "nex_task_claim", "nex_work_report", "nex_task_resolve", "nex_task_mutate", "nex_blackboard_put", "nex_external_effect"} {
		if vSet[forbid] {
			t.Fatalf("verifier profile must exclude mutating/coordinator tool %q", forbid)
		}
	}

	cSet := nameSet(coordTools)
	if !cSet["nex_swarm_init"] || !cSet["nex_worker_spawn"] || !cSet["nex_task_create"] || !cSet["nex_task_resolve"] || !cSet["nex_scriptum"] {
		t.Fatalf("coordinator profile missing core coordinator tools")
	}
	for _, forbid := range []string{"nex_work_report", "nex_witness_review", "nex_accord_vote"} {
		if cSet[forbid] {
			t.Fatalf("coordinator profile must exclude SoD-forbidden tool %q", forbid)
		}
	}

	if len(workerTools) >= len(allDefs) || len(verifierTools) >= len(allDefs) || len(coordTools) >= len(allDefs) {
		t.Fatalf("expected strict subsets: worker=%d verifier=%d coord=%d all=%d",
			len(workerTools), len(verifierTools), len(coordTools), len(allDefs))
	}
	if len(ToolDefinitionsListJSONForProfile(MCPProfileVerifier)) >= len(allJSON)/2 {
		t.Fatalf("expected verifier profile JSON (%d B) < 50%% of all (%d B)",
			len(ToolDefinitionsListJSONForProfile(MCPProfileVerifier)), len(allJSON))
	}
}

func TestNexScriptumAndCleanWorkspaceSchema(t *testing.T) {
	t.Parallel()

	wsDef := assertToolProps(t, "nex_workspace", "action", "workspace_uris", "paths", "text")
	wsProps := wsDef.InputSchema["properties"].(map[string]any)
	wsEnum := wsProps["action"].(map[string]any)["enum"].([]string)
	wantWSActions := []string{"status", "join", "claim", "release", "note", "message", "read", "leave", "expand_lease"}
	if !slices.Equal(wsEnum, wantWSActions) {
		t.Fatalf("nex_workspace.action enum = %v, want %v", wsEnum, wantWSActions)
	}
	for _, scriptumOnly := range []string{"contributors", "backend", "replicated", "revision", "offset", "before", "after", "reason", "fari_id"} {
		if _, leaked := wsProps[scriptumOnly]; leaked {
			t.Fatalf("nex_workspace schema still leaks scriptum property %q", scriptumOnly)
		}
	}

	scDef := assertToolProps(t, "nex_scriptum", "swarm_id", "task_name", "action", "path", "contributors", "backend", "replicated", "revision", "offset", "before", "after", "reason", "fari_id")
	scProps := scDef.InputSchema["properties"].(map[string]any)
	scEnum := scProps["action"].(map[string]any)["enum"].([]string)
	wantSCActions := []string{"open", "read", "edit", "sync", "resolve", "report", "apply", "discard"}
	if !slices.Equal(scEnum, wantSCActions) {
		t.Fatalf("nex_scriptum.action enum = %v, want %v", scEnum, wantSCActions)
	}
	req := scDef.InputSchema["required"].([]string)
	if !slices.Equal(req, []string{"swarm_id", "task_name", "action"}) {
		t.Fatalf("nex_scriptum.required = %v, want [swarm_id task_name action]", req)
	}
}

func TestDocCountsMatchRegistry(t *testing.T) {
	t.Parallel()

	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}

	toolCount := len(ToolDefinitions())
	reg, err := swarm.LoadAgentRegistry(filepath.Join(root, "agents"))
	if err != nil {
		t.Fatalf("LoadAgentRegistry: %v", err)
	}
	agentCount := reg.Len()

	// 1. skills/nectere/SKILL.md: <= 80 lines, <= 7 KiB, matches live tool & agent counts.
	skillBytes, err := os.ReadFile(filepath.Join(root, "skills", "nectere", "SKILL.md"))
	if err != nil {
		t.Fatalf("read SKILL.md: %v", err)
	}
	skillText := strings.ReplaceAll(string(skillBytes), "\r\n", "\n")
	skillLines := strings.Count(skillText, "\n")
	if skillLines > 80 {
		t.Fatalf("skills/nectere/SKILL.md has %d lines, want <= 80", skillLines)
	}
	if len(skillBytes) > 7168 {
		t.Fatalf("skills/nectere/SKILL.md is %d bytes, want <= 7168 (7 KiB)", len(skillBytes))
	}
	wantToolSnippet := fmt.Sprintf("`%d` `nex_*` MCP tools", toolCount)
	if !strings.Contains(skillText, wantToolSnippet) {
		t.Fatalf("skills/nectere/SKILL.md missing live tool count %q", wantToolSnippet)
	}
	wantAgentSnippet := fmt.Sprintf("Full %d-agent catalog", agentCount)
	if !strings.Contains(skillText, wantAgentSnippet) {
		t.Fatalf("skills/nectere/SKILL.md missing live agent count %q", wantAgentSnippet)
	}

	// 2. skills/nectere/references/workspace-bus-and-accords.md: no stale '31 Total', matches live tool count.
	wsRefBytes, err := os.ReadFile(filepath.Join(root, "skills", "nectere", "references", "workspace-bus-and-accords.md"))
	if err != nil {
		t.Fatalf("read workspace-bus-and-accords.md: %v", err)
	}
	wsRefText := string(wsRefBytes)
	if strings.Contains(wsRefText, "31 Total") || strings.Contains(wsRefText, "`31` Total") {
		t.Fatalf("workspace-bus-and-accords.md still contains stale '31 Total' tool count")
	}
	wantRefTools := fmt.Sprintf("`%d` Total", toolCount)
	if !strings.Contains(wsRefText, wantRefTools) {
		t.Fatalf("workspace-bus-and-accords.md missing live tool count %q", wantRefTools)
	}

	// 3. skills/nectere/references/specialist-agents-and-scale.md: matches live tool & agent counts.
	specRefBytes, err := os.ReadFile(filepath.Join(root, "skills", "nectere", "references", "specialist-agents-and-scale.md"))
	if err != nil {
		t.Fatalf("read specialist-agents-and-scale.md: %v", err)
	}
	specRefText := string(specRefBytes)
	if !strings.Contains(specRefText, fmt.Sprintf("`%d` MCP tools", toolCount)) {
		t.Fatalf("specialist-agents-and-scale.md missing live tool count `%d` MCP tools", toolCount)
	}
	if !strings.Contains(specRefText, fmt.Sprintf("**`%d` shipped agents**", agentCount)) {
		t.Fatalf("specialist-agents-and-scale.md missing live agent count `%d` shipped agents", agentCount)
	}

	// 4. rules/nectere-routing.md: explicitly honors user-invoked /nectere single-task guided_review runs.
	ruleBytes, err := os.ReadFile(filepath.Join(root, "rules", "nectere-routing.md"))
	if err != nil {
		t.Fatalf("read rules/nectere-routing.md: %v", err)
	}
	ruleText := string(ruleBytes)
	for _, want := range []string{"/nectere", "guided_review", "1 `worker`", "1 independently enrolled `verifier`"} {
		if !strings.Contains(ruleText, want) {
			t.Fatalf("rules/nectere-routing.md missing Open Decision 5 clause %q", want)
		}
	}

	// 5. pipelines/specialist_tier0_swarm.yaml: no stale Wave-0 bans.
	pipeBytes, err := os.ReadFile(filepath.Join(root, "pipelines", "specialist_tier0_swarm.yaml"))
	if err != nil {
		t.Fatalf("read pipelines/specialist_tier0_swarm.yaml: %v", err)
	}
	pipeText := string(pipeBytes)
	for _, stale := range []string{
		"never set `require_proposal_close: true`",
		"use `auto_resolve: false` on `ballot_mode: \"approval\"`",
		"never `strict` in Tier-0 Zero-HITL",
	} {
		if strings.Contains(pipeText, stale) {
			t.Fatalf("pipelines/specialist_tier0_swarm.yaml still contains stale Wave-0 ban %q", stale)
		}
	}
}

func TestTypedWait_MCPDispatch(t *testing.T) {
	t.Parallel()
	assertToolProps(t, "nex_wait", "blocked_on_pkg", "blocked_on_task", "blocked_on_member", "max_wait_sec")

	h := newMCPTestHarness(t)
	coord := "conv-tw-coord"
	sid := h.init(t, coord, "Typed Wait Swarm", "Test nex_wait typed barriers", nil).SwarmID
	w1 := h.spawn(t, sid, coord, swarm.SpawnMemberRequest{Name: "w1", Role: swarm.RoleWorker, Brief: "Upstream worker"})
	w2 := h.spawn(t, sid, coord, swarm.SpawnMemberRequest{Name: "w2", Role: swarm.RoleWorker, Brief: "Waiting worker"})
	h.mustCall(t, coord, "nex_task_create", map[string]any{
		"swarm_id": sid, "name": "t_up", "purpose": "Upstream task",
	})
	h.mustCall(t, coord, "nex_task_create", map[string]any{
		"swarm_id": sid, "name": "t_me", "purpose": "Waiting task",
	})
	h.mustCall(t, coord, "nex_task_claim", map[string]any{"swarm_id": sid, "task_name": "t_up", "assignee": w1.Name})
	h.mustCall(t, coord, "nex_task_claim", map[string]any{"swarm_id": sid, "task_name": "t_me", "assignee": w2.Name})
	h.mustCall(t, w2.ConversationID, "nex_board_read", map[string]any{"swarm_id": sid, "unread_only": true})

	res := h.mustCall(t, w2.ConversationID, "nex_wait", map[string]any{
		"swarm_id":                     sid,
		"allow_park_with_active_lease": true,
		"blocked_on_pkg":               "internal/mcp",
		"blocked_on_task":              "t_up",
		"blocked_on_member":            "@" + w1.Name,
		"max_wait_sec":                 45,
	})
	out := res.StructuredContent.(map[string]any)
	mem := out["member"].(*swarm.MemberRecord)
	if !out["parked"].(bool) || mem.BlockedOnPkg != "internal/mcp" || mem.BlockedOnTask != "t_up" || mem.BlockedOnMember != w1.Name {
		t.Fatalf("unexpected typed wait state: out=%+v mem=%+v", out, mem)
	}
	h.assertErr(t, w2.ConversationID, "nex_wait", map[string]any{"swarm_id": sid, "max_wait_sec": -1}, "non-negative")
	h.assertErr(t, w2.ConversationID, "nex_wait", map[string]any{"swarm_id": sid, "blocked_on_pkg": "../escape"}, "")
}

func TestExpandLease_MCPDispatch(t *testing.T) {
	t.Parallel()
	assertToolProps(t, "nex_workspace", "task_name", "include_matching_pkg_tests")

	wsURI := "file://" + initTestGitRepoMCP(t)
	h := newMCPTestHarness(t)
	coord := "conv-el-coord"
	sid := h.init(t, coord, "Expand Lease Swarm", "Test nex_workspace expand_lease", map[string]any{
		"workspace_uris": []string{wsURI},
		"auto_dispatch":  false,
	}).SwarmID
	w1 := h.spawn(t, sid, coord, swarm.SpawnMemberRequest{Name: "w1", Role: swarm.RoleWorker, Brief: "Expand worker"})
	w2 := h.spawn(t, sid, coord, swarm.SpawnMemberRequest{Name: "w2", Role: swarm.RoleWorker, Brief: "Peer worker"})
	h.mustCall(t, coord, "nex_task_create", map[string]any{
		"swarm_id": sid,
		"tasks": []map[string]any{
			{"name": "t_exp", "purpose": "Expand", "owned_paths": []string{"file_a.go"}},
			{"name": "t_peer", "purpose": "Peer", "owned_paths": []string{"file_c.go"}},
		},
	})
	h.mustCall(t, coord, "nex_task_claim", map[string]any{"swarm_id": sid, "task_name": "t_exp", "assignee": w1.Name})
	h.mustCall(t, coord, "nex_task_claim", map[string]any{"swarm_id": sid, "task_name": "t_peer", "assignee": w2.Name})

	// Expand with omitted swarm_id -> resolved cleanly from caller conversation.
	expRes := h.mustCall(t, w1.ConversationID, "nex_workspace", map[string]any{
		"action":    "expand_lease",
		"task_name": "t_exp",
		"paths":     []string{"file_b.go"},
	}).StructuredContent.(*swarm.ExpandTaskLeaseResult)
	if !slices.Equal(expRes.AddedPaths, []string{"file_b.go"}) || !slices.Contains(expRes.OwnedPaths, "file_b.go") {
		t.Fatalf("unexpected ExpandTaskLeaseResult: %+v", expRes)
	}
	h.assertErr(t, w1.ConversationID, "nex_workspace", map[string]any{
		"swarm_id":  sid,
		"action":    "expand_lease",
		"task_name": "t_exp",
		"paths":     []string{"file_c.go"},
	}, "overlap")
}

func TestArtifactDiff_MCPDispatch(t *testing.T) {
	t.Parallel()
	assertToolProps(t, "nex_artifact_read", "include_diff", "diff_max_bytes")

	repoDir := initTestGitRepoMCP(t)
	h := newMCPTestHarness(t)
	coord := "conv-ad-coord"
	sid := h.init(t, coord, "Artifact Diff Swarm", "Test nex_artifact_read include_diff", map[string]any{
		"workspace_uris": []string{"file://" + repoDir},
		"auto_dispatch":  false,
	}).SwarmID
	w1 := h.spawn(t, sid, coord, swarm.SpawnMemberRequest{Name: "w1", Role: swarm.RoleWorker, Brief: "Diff worker"})
	h.mustCall(t, coord, "nex_task_create", map[string]any{
		"swarm_id":    sid,
		"name":        "t_diff",
		"purpose":     "Scoped edit",
		"owned_paths": []string{"file_a.go"},
	})
	h.mustCall(t, coord, "nex_task_claim", map[string]any{"swarm_id": sid, "task_name": "t_diff", "assignee": w1.Name})
	mustWriteFile(t, filepath.Join(repoDir, "file_a.go"), []byte("package main\nfunc Owned() {}\n"), 0o644)
	mustWriteFile(t, filepath.Join(repoDir, "file_b.go"), []byte("package main\nfunc Unowned() {}\n"), 0o644)
	h.mustCall(t, w1.ConversationID, "nex_work_report", map[string]any{
		"swarm_id": sid, "task_name": "t_diff", "content": "Updated file_a.go", "summary": "done",
	})

	singleRes := h.mustCall(t, coord, "nex_artifact_read", map[string]any{
		"swarm_id":     sid,
		"task_name":    "t_diff",
		"include_diff": true,
	})
	singleOut := singleRes.StructuredContent.(map[string]any)
	att := singleOut["diff"].(*swarm.ArtifactDiffAttachment)
	if !strings.Contains(att.Diff, "Owned()") || strings.Contains(att.Diff, "Unowned()") {
		t.Fatalf("unexpected single scoped diff: %+v", att)
	}

	batchRes := h.mustCall(t, coord, "nex_artifact_read", map[string]any{
		"swarm_id":     sid,
		"task_names":   []string{"t_diff"},
		"include_diff": true,
	})
	batchOut := batchRes.StructuredContent.(map[string]any)
	items := batchOut["artifacts"].([]ArtifactReadItem)
	if len(items) != 1 || items[0].Diff == nil || !strings.Contains(items[0].Diff.Diff, "Owned()") || strings.Contains(items[0].Diff.Diff, "Unowned()") {
		t.Fatalf("unexpected batch scoped diff: %+v", items)
	}
}

func TestCoWWire_MCPWorkerSpawnWorkspaceOption(t *testing.T) {
	t.Parallel()
	spawnDef := assertToolProps(t, "nex_worker_spawn", "workspace")
	wsDesc := spawnDef.InputSchema["properties"].(map[string]any)["workspace"].(map[string]any)["description"].(string)
	if !strings.Contains(wsDesc, "cow") {
		t.Fatalf("nex_worker_spawn.workspace description %q missing 'cow'", wsDesc)
	}

	repoDir := initTestGitRepoMCP(t)
	h := newMCPTestHarness(t)
	t.Cleanup(func() { _ = h.Mgr.CloseCoW(context.Background()) })
	coord := "conv-cw-coord"
	sid := h.init(t, coord, "MCP CoW Spawn", "Verify workspace=cow via nex_worker_spawn", map[string]any{
		"workspace_uris": []string{"file://" + repoDir},
		"auto_dispatch":  false,
	}).SwarmID
	spawnRes := h.mustCall(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id":  sid,
		"name":      "cow1",
		"workspace": "cow",
		"brief":     "Run in CoW isolation",
	})
	mem := spawnRes.StructuredContent.(*swarm.MemberRecord)
	if mem.WorkspaceMode != swarm.WorkspaceCoW || mem.Worktree == nil || mem.Worktree.Path == "" {
		t.Fatalf("expected WorkspaceCoW member with isolated worktree projection, got %+v", mem)
	}
}

func TestToolDefinitionsWithoutMeshUI_AndResourcesForMesh(t *testing.T) {
	t.Parallel()

	orig := ToolDefinitions()
	stripped := ToolDefinitionsWithoutMeshUI(orig)
	if len(stripped) != len(orig) {
		t.Fatalf("ToolDefinitionsWithoutMeshUI len = %d, want %d", len(stripped), len(orig))
	}

	byName := func(defs []ToolDef) map[string]ToolDef {
		m := make(map[string]ToolDef, len(defs))
		for _, d := range defs {
			m[d.Name] = d
		}
		return m
	}

	origMap := byName(orig)
	strippedMap := byName(stripped)

	// Verify ToolDefinitions() was not mutated.
	origMesh := origMap["nex_federation_peers"]
	if len(origMesh.Meta) != 5 {
		t.Fatalf("ToolDefinitions() nex_federation_peers.Meta mutated: got %v", origMesh.Meta)
	}

	// Verify all five UI metadata keys were removed and Meta is nil/omitted in JSON.
	strippedMesh := strippedMap["nex_federation_peers"]
	if strippedMesh.Meta != nil {
		t.Fatalf("stripped nex_federation_peers.Meta = %v, want nil", strippedMesh.Meta)
	}
	wireMesh, err := json.Marshal(strippedMesh)
	if err != nil {
		t.Fatalf("marshal stripped nex_federation_peers: %v", err)
	}
	var wireObj map[string]any
	if err := json.Unmarshal(wireMesh, &wireObj); err != nil {
		t.Fatalf("unmarshal stripped nex_federation_peers: %v", err)
	}
	if _, hasMeta := wireObj["_meta"]; hasMeta {
		t.Fatalf("expected _meta omitted from stripped nex_federation_peers JSON, got %s", string(wireMesh))
	}

	// Nearest exception: non-UI metadata keys on nex_federation_peers are preserved without mutating input.
	customTools := []ToolDef{{
		Name: "nex_federation_peers",
		Meta: map[string]any{
			"ui":                         map[string]any{"resourceUri": MCPAppMeshCardURI},
			"ui/resourceUri":             MCPAppMeshCardURI,
			"openai/outputTemplate":      MCPAppMeshCardURI,
			"openai/widgetAccessible":    true,
			"openai/widgetPrefersBorder": true,
			"custom/keep":                "preserved",
		},
	}}
	customStripped := ToolDefinitionsWithoutMeshUI(customTools)
	if customStripped[0].Meta["custom/keep"] != "preserved" || len(customStripped[0].Meta) != 1 {
		t.Fatalf("expected only custom/keep preserved, got %v", customStripped[0].Meta)
	}
	if len(customTools[0].Meta) != 6 {
		t.Fatalf("input customTools[0].Meta mutated: %v", customTools[0].Meta)
	}

	// Verify non-mesh UI tools remain intact.
	for name, wantURI := range map[string]string{
		"nex_swarm_init":   MCPAppSwarmCardURI,
		"nex_proof_export": MCPAppProofCardURI,
	} {
		uiMap, _ := strippedMap[name].Meta["ui"].(map[string]any)
		if uiMap["resourceUri"] != wantURI {
			t.Fatalf("%s lost UI resourceUri: got %v, want %q", name, strippedMap[name].Meta, wantURI)
		}
	}

	// Verify ToolDefinitionsListJSONWithOptions for all, coordinator, and worker profiles.
	parseToolsList := func(raw json.RawMessage) map[string]map[string]any {
		t.Helper()
		var payload struct {
			Tools []map[string]any `json:"tools"`
		}
		if err := json.Unmarshal(raw, &payload); err != nil {
			t.Fatalf("unmarshal tools/list JSON: %v", err)
		}
		out := make(map[string]map[string]any, len(payload.Tools))
		for _, tool := range payload.Tools {
			name, _ := tool["name"].(string)
			out[name] = tool
		}
		return out
	}

	for _, profile := range []string{MCPProfileAll, MCPProfileCoordinator} {
		withMesh := ToolDefinitionsListJSONWithOptions(profile, true)
		if string(withMesh) != string(ToolDefinitionsListJSONForProfile(profile)) {
			t.Fatalf("profile=%s includeMeshUI=true mismatch with ToolDefinitionsListJSONForProfile", profile)
		}
		withMeshMap := parseToolsList(withMesh)
		if meta, ok := withMeshMap["nex_federation_peers"]["_meta"].(map[string]any); !ok || meta["ui/resourceUri"] != MCPAppMeshCardURI {
			t.Fatalf("profile=%s includeMeshUI=true missing mesh UI meta: %v", profile, withMeshMap["nex_federation_peers"]["_meta"])
		}

		noMesh := ToolDefinitionsListJSONWithOptions(profile, false)
		noMeshCached := ToolDefinitionsListJSONWithOptions(profile, false)
		if string(noMesh) != string(noMeshCached) {
			t.Fatalf("profile=%s includeMeshUI=false cache mismatch", profile)
		}
		noMeshMap := parseToolsList(noMesh)
		if _, exists := noMeshMap["nex_federation_peers"]; !exists {
			t.Fatalf("profile=%s includeMeshUI=false removed nex_federation_peers tool itself", profile)
		}
		if _, hasMeta := noMeshMap["nex_federation_peers"]["_meta"]; hasMeta {
			t.Fatalf("profile=%s includeMeshUI=false retained _meta on nex_federation_peers: %v", profile, noMeshMap["nex_federation_peers"]["_meta"])
		}
		if meta, ok := noMeshMap["nex_swarm_init"]["_meta"].(map[string]any); !ok || meta["ui/resourceUri"] != MCPAppSwarmCardURI {
			t.Fatalf("profile=%s includeMeshUI=false altered nex_swarm_init _meta: %v", profile, noMeshMap["nex_swarm_init"]["_meta"])
		}
	}

	workerWithMesh := parseToolsList(ToolDefinitionsListJSONWithOptions(MCPProfileWorker, true))
	workerNoMesh := parseToolsList(ToolDefinitionsListJSONWithOptions(MCPProfileWorker, false))
	if len(workerWithMesh) != len(workerNoMesh) {
		t.Fatalf("worker profile tool count changed when mesh UI disabled: %d vs %d", len(workerWithMesh), len(workerNoMesh))
	}
	if _, exists := workerNoMesh["nex_federation_peers"]; exists {
		t.Fatalf("worker profile should not expose nex_federation_peers")
	}

	// Verify MCPAppResourceDefinitionsForMesh and MCPAppResourceDefinitionsListJSONForMesh.
	allRes := MCPAppResourceDefinitionsForMesh(true)
	noMeshRes := MCPAppResourceDefinitionsForMesh(false)
	if len(allRes) != 3 || len(noMeshRes) != 2 {
		t.Fatalf("unexpected resource counts: all=%d noMesh=%d", len(allRes), len(noMeshRes))
	}
	if string(MCPAppResourceDefinitionsListJSONForMesh(true)) != string(MCPAppResourceDefinitionsListJSON()) {
		t.Fatalf("MCPAppResourceDefinitionsListJSONForMesh(true) != MCPAppResourceDefinitionsListJSON()")
	}

	var listNoMesh struct {
		Resources []ResourceDef `json:"resources"`
	}
	if err := json.Unmarshal(MCPAppResourceDefinitionsListJSONForMesh(false), &listNoMesh); err != nil {
		t.Fatalf("unmarshal noMesh resources JSON: %v", err)
	}
	if len(listNoMesh.Resources) != 2 {
		t.Fatalf("noMesh resources JSON count = %d, want 2", len(listNoMesh.Resources))
	}
	for _, r := range listNoMesh.Resources {
		if r.URI == MCPAppMeshCardURI {
			t.Fatalf("noMesh resources JSON unexpectedly includes %q", MCPAppMeshCardURI)
		}
	}
	// ReadMCPAppResource must continue serving mesh-card.html for historical conversations.
	if res, err := ReadMCPAppResource(MCPAppMeshCardURI); err != nil || res.URI != MCPAppMeshCardURI || res.Text == "" {
		t.Fatalf("ReadMCPAppResource(%q) failed: err=%v uri=%q len=%d", MCPAppMeshCardURI, err, res.URI, len(res.Text))
	}
}
