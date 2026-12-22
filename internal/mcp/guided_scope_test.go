package mcp

import (
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestGuidedScopeMCP_SchemaAndBuildInitSwarmRequest(t *testing.T) {
	// 1. Verify nex_swarm_init MCP schema exposes optional boolean guided_review.
	var initDef *ToolDef
	for _, d := range ToolDefinitions() {
		if d.Name == "nex_swarm_init" {
			cp := d
			initDef = &cp
			break
		}
	}
	if initDef == nil {
		t.Fatal("nex_swarm_init tool definition not found")
	}
	props, _ := initDef.InputSchema["properties"].(map[string]any)
	prop, ok := props["guided_review"].(map[string]any)
	if !ok {
		t.Fatal("nex_swarm_init InputSchema missing guided_review property")
	}
	if prop["type"] != "boolean" {
		t.Fatalf("guided_review schema type = %v, want boolean", prop["type"])
	}

	// 2. BuildInitSwarmRequest accepts guided_review:true, false, and omitted without mutating input.
	inTrue := map[string]any{
		"title":         "Guided",
		"goal_purpose":  "Check guided_review mapping",
		"guided_review": true,
	}
	reqTrue, err := BuildInitSwarmRequest(inTrue, "conv-coord-1", "")
	if err != nil {
		t.Fatalf("BuildInitSwarmRequest(guided_review=true) failed: %v", err)
	}
	if !reqTrue.GuidedReview {
		t.Fatal("expected req.GuidedReview=true")
	}
	if inTrue["guided_review"] != true {
		t.Fatalf("BuildInitSwarmRequest mutated caller map: %+v", inTrue)
	}

	reqOmitted, err := BuildInitSwarmRequest(map[string]any{
		"goal_purpose": "Omitted guided_review",
	}, "conv-coord-2", "")
	if err != nil {
		t.Fatalf("BuildInitSwarmRequest(omitted) failed: %v", err)
	}
	if reqOmitted.GuidedReview {
		t.Fatal("expected req.GuidedReview=false when omitted")
	}

	reqFalse, err := BuildInitSwarmRequest(map[string]any{
		"goal_purpose":  "Explicit false guided_review",
		"guided_review": false,
	}, "conv-coord-3", "")
	if err != nil {
		t.Fatalf("BuildInitSwarmRequest(false) failed: %v", err)
	}
	if reqFalse.GuidedReview {
		t.Fatal("expected req.GuidedReview=false")
	}

	// 3. Invalid non-boolean guided_review fails schema validation.
	if _, err := BuildInitSwarmRequest(map[string]any{
		"goal_purpose":  "Invalid guided_review",
		"guided_review": "maybe",
	}, "conv-coord-bad", ""); err == nil {
		t.Fatal("expected schema error for non-boolean guided_review")
	}

	// 4. Remote host_peer with guided_review:true is rejected fail-closed.
	if _, err := BuildInitSwarmRequest(map[string]any{
		"goal_purpose":  "Remote guided rejected",
		"host_peer":     "peer-alpha",
		"guided_review": true,
	}, "conv-coord-remote", ""); err == nil || !strings.Contains(err.Error(), "host_peer") || !strings.Contains(err.Error(), "guided_review") {
		t.Fatalf("expected error rejecting guided_review with host_peer, got %v", err)
	}
}

func TestGuidedScopeMCP_SimultaneousGuidedLegacyAndRemoteRejection(t *testing.T) {
	t.Setenv(swarm.EnvGuidedReview, "")
	h := newMCPTestHarness(t)
	rc := &routeTestRemoteBridge{}
	h.Mgr.SetRemoteControlBridge(rc)

	// 1. Remote host_peer + guided_review:true must fail closed with zero remote init calls.
	h.assertErr(t, "conv-remote-guided", "nex_swarm_init", map[string]any{
		"title":         "Remote Guided",
		"goal_purpose":  "Must not silently drop guided_review on remote host",
		"host_peer":     "peer-alpha",
		"guided_review": true,
	}, "host_peer")
	rc.mu.Lock()
	remoteInits := len(rc.initReqs)
	rc.mu.Unlock()
	if remoteInits != 0 {
		t.Fatalf("expected 0 remote InitRemoteSwarm calls when guided_review=true on host_peer, got %d", remoteInits)
	}

	// Normal host_peer init without guided_review still works.
	h.mustCall(t, "conv-remote-ok", "nex_swarm_init", map[string]any{
		"title":        "Remote Legacy",
		"goal_purpose": "Remote without guided_review still allowed",
		"host_peer":    "peer-alpha",
	})
	rc.mu.Lock()
	remoteInits = len(rc.initReqs)
	rc.mu.Unlock()
	if remoteInits != 1 {
		t.Fatalf("expected 1 remote InitRemoteSwarm call for legacy host_peer init, got %d", remoteInits)
	}

	// 2. Simultaneous guided and legacy local swarms via MCP with NECTERE_GUIDED_REVIEW unset.
	gCoord := "conv-mcp-guided"
	lCoord := "conv-mcp-legacy"
	gRes := h.mustCall(t, gCoord, "nex_swarm_init", map[string]any{
		"title":         "MCP Guided Swarm",
		"goal_purpose":  "Enforce guided review via MCP",
		"auto_dispatch": false,
		"guided_review": true,
	})
	gSnap := gRes.StructuredContent.(*swarm.SwarmSnapshot)
	if !gSnap.GuidedReview {
		t.Fatal("expected GuidedReview=true in MCP init snapshot")
	}
	if !strings.Contains(firstTextBlock(gRes.Content), "Guided Review") {
		t.Fatalf("expected Guided Review line in init text, got %q", firstTextBlock(gRes.Content))
	}

	lSnap := h.init(t, lCoord, "MCP Legacy Swarm", "Keep legacy behavior via MCP", map[string]any{
		"auto_dispatch": false,
	})
	if lSnap.GuidedReview {
		t.Fatal("expected GuidedReview=false in legacy MCP init snapshot")
	}

	gMembers := h.spawnMap(t, gCoord, gSnap.SwarmID, map[string]any{"swarm_id": gSnap.SwarmID, "name": "gw", "role": "worker", "brief": "work"}, nil)
	lMembers := h.spawnMap(t, lCoord, lSnap.SwarmID, map[string]any{"swarm_id": lSnap.SwarmID, "name": "lw", "role": "worker", "brief": "work"}, nil)
	h.mustCall(t, gCoord, "nex_task_create", map[string]any{"swarm_id": gSnap.SwarmID, "name": "t1", "purpose": "Guided task"})
	h.mustCall(t, lCoord, "nex_task_create", map[string]any{"swarm_id": lSnap.SwarmID, "name": "t1", "purpose": "Legacy task"})

	// Guided swarm refuses coordinator fallback and does not auto-spawn verifiers.
	h.assertErr(t, gMembers["gw"], "nex_task_claim", map[string]any{"swarm_id": gSnap.SwarmID, "task_name": "t1"}, "coordinator_fallback_blocked")
	afterGuided, _ := h.Mgr.GetSwarm(gSnap.SwarmID)
	if len(afterGuided.Members) != len(gMembers) {
		t.Fatalf("expected no automatic verifier spawns on guided claim block: before=%d after=%d", len(gMembers), len(afterGuided.Members))
	}

	// Legacy swarm succeeds with implicit @coordinator fallback.
	h.mustCall(t, lMembers["lw"], "nex_task_claim", map[string]any{"swarm_id": lSnap.SwarmID, "task_name": "t1"})
	afterLegacy, _ := h.Mgr.GetSwarm(lSnap.SwarmID)
	if got := afterLegacy.Tasks["t1"].RequiredWitnesses; len(got) != 1 || got[0] != swarm.RoleCoordinator {
		t.Fatalf("legacy swarm expected [@coordinator], got %v", got)
	}
}

func TestGuidedScopeMCP_EnvAlwaysWinsOverFalseFlag(t *testing.T) {
	t.Setenv(swarm.EnvGuidedReview, "1")
	h := newMCPTestHarness(t)

	coord := "conv-mcp-env-wins"
	snap := h.init(t, coord, "MCP Env Wins", "Verify NECTERE_GUIDED_REVIEW=1 cannot be weakened", map[string]any{
		"auto_dispatch": false,
		"guided_review": false,
	})
	if snap.GuidedReview {
		t.Fatal("expected persisted GuidedReview=false when explicitly false under env=1")
	}
	members := h.spawnMap(t, coord, snap.SwarmID, map[string]any{"swarm_id": snap.SwarmID, "name": "w1", "role": "worker", "brief": "work"}, nil)
	h.mustCall(t, coord, "nex_task_create", map[string]any{"swarm_id": snap.SwarmID, "name": "t1", "purpose": "Task blocked by env=1"})
	h.assertErr(t, members["w1"], "nex_task_claim", map[string]any{"swarm_id": snap.SwarmID, "task_name": "t1"}, swarm.EnvGuidedReview+"=1")
}
