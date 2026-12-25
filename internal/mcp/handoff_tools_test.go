package mcp

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/meshbalance"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func seedMCPHandoff(t *testing.T, mgr *swarm.Manager, swarmID, qID, summary string) string {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Second)
	rec, err := mgr.PublishSwarmHandoff(memoria.SwarmHandoffRecord{
		Schema:      memoria.HandoffRecordSchema,
		SwarmID:     swarmID,
		Title:       "Handoff " + swarmID,
		GoalPurpose: "Test MCP handoff tools",
		FinalStatus: "completed",
		Revision:    1,
		CreatedAt:   now,
		RecordedAt:  now,
		UnresolvedQuestions: []memoria.HandoffQuestion{
			{
				QuestionID: qID,
				DedupKey:   "dk-" + swarmID + "-" + qID,
				SwarmID:    swarmID,
				Summary:    summary,
				Status:     memoria.HandoffQuestionUnresolved,
				CreatedAt:  now,
				UpdatedAt:  now,
			},
		},
		FollowUps: []memoria.HandoffFollowUp{
			{
				FollowUpID:     "fu-imm-" + qID,
				Title:          "Immediate task",
				GoalPurpose:    "Run now",
				AutoChain:      true,
				Classification: memoria.HandoffFollowUpClassImmediateChain,
				Status:         memoria.HandoffFollowUpStatusReadyToChain,
			},
		},
	}, memoria.PublishHandoffOptions{
		ExpectedNew: true,
		RequestID:   "mcp-seed:" + swarmID + ":" + qID,
		Now:         now,
	})
	if err != nil {
		t.Fatalf("PublishSwarmHandoff: %v", err)
	}
	return rec.UnresolvedQuestions[0].Revision
}

func TestMCPInboxAndContinuity_Schemas(t *testing.T) {
	t.Parallel()
	inboxDef := assertToolProps(t, "nex_inbox", "action", "swarm_id", "question_id", "status", "include_answered", "revision", "answer", "answered_by")
	inProps := inboxDef.InputSchema["properties"].(map[string]any)
	inEnum := inProps["action"].(map[string]any)["enum"].([]string)
	wantIn := []string{"list", "get", "answer"}
	if strings.Join(inEnum, ",") != strings.Join(wantIn, ",") {
		t.Fatalf("nex_inbox action enum = %v, want %v", inEnum, wantIn)
	}
	contDef := assertToolProps(t, "nex_continuity", "action", "swarm_id", "wait_for_swarm_ids", "max_turn1_fanout")
	cProps := contDef.InputSchema["properties"].(map[string]any)
	cEnum := cProps["action"].(map[string]any)["enum"].([]string)
	wantCont := []string{"handoffs", "handoff_get", "wait_for", "wait_status", "wait_list", "mesh_status"}
	if strings.Join(cEnum, ",") != strings.Join(wantCont, ",") {
		t.Fatalf("nex_continuity action enum = %v, want %v", cEnum, wantCont)
	}
}

func TestMCPInboxAndContinuity_AuthAndWorkflows(t *testing.T) {
	const hmacKey = "mcp-inbox-hmac-key-32-bytes-min!"
	iss, err := execauth.NewIssuer(hmacKey)
	if err != nil {
		t.Fatalf("NewIssuer: %v", err)
	}
	h := newMCPTestHarnessWithLS(t, &tkMCPStubLS{}, false, func(e *Executor, m *swarm.Manager) {
		e.HMACKey = hmacKey
		e.ExecAuth = iss
		m.SetExecAuthIssuer(iss)
	})
	ctx := context.Background()
	sA, err := h.Mgr.InitSwarm(ctx, swarm.InitSwarmRequest{Title: "Swarm A", GoalPurpose: "GA", CoordinatorConvID: "coord-a"})
	if err != nil {
		t.Fatalf("InitSwarm A: %v", err)
	}
	sB, err := h.Mgr.InitSwarm(ctx, swarm.InitSwarmRequest{Title: "Swarm B", GoalPurpose: "GB", CoordinatorConvID: "coord-b"})
	if err != nil {
		t.Fatalf("InitSwarm B: %v", err)
	}
	if _, err := h.Mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: sA.SwarmID, CallerConvID: "coord-a", Name: "worker-a", Role: swarm.RoleWorker, Model: "auto", Transport: swarm.TransportLocal, Brief: "worker", StartParked: true,
	}); err != nil {
		t.Fatalf("SpawnMember worker: %v", err)
	}
	snapA, _ := h.Mgr.GetSwarm(sA.SwarmID)
	memW := snapA.Members["worker-a"]
	workerExecTok, _, err := iss.Mint(execauth.MintRequest{
		SwarmID:        sA.SwarmID,
		MemberName:     memW.Name,
		Role:           memW.Role,
		PublicID:       memW.PublicID,
		ConversationID: memW.ConversationID,
		TTL:            time.Minute,
	})
	if err != nil {
		t.Fatalf("Mint worker exec token: %v", err)
	}

	revA := seedMCPHandoff(t, h.Mgr, sA.SwarmID, "q-a", "Question A")
	revB := seedMCPHandoff(t, h.Mgr, sB.SwarmID, "q-b", "Question B")

	// Unverified read-only allowed.
	if res := h.Exec.Execute(ctx, "nex_inbox", map[string]any{"action": "list"}); res.IsError {
		t.Fatalf("unverified nex_inbox list failed: %+v", res)
	}
	if res := h.Exec.Execute(ctx, "nex_inbox", map[string]any{"action": "get", "swarm_id": sA.SwarmID, "question_id": "q-a"}); res.IsError {
		t.Fatalf("unverified nex_inbox get failed: %+v", res)
	}
	for _, act := range []string{"handoffs", "wait_list", "mesh_status"} {
		if res := h.Exec.Execute(ctx, "nex_continuity", map[string]any{"action": act}); res.IsError {
			t.Fatalf("unverified nex_continuity %s failed: %+v", act, res)
		}
	}

	// Unverified mutations blocked.
	if res := h.Exec.Execute(ctx, "nex_inbox", map[string]any{"action": "answer", "swarm_id": sA.SwarmID, "question_id": "q-a", "revision": revA, "answer": "yes"}); !res.IsError {
		t.Fatalf("expected unverified nex_inbox answer to fail")
	}
	if res := h.Exec.Execute(ctx, "nex_continuity", map[string]any{"action": "wait_for", "swarm_id": sA.SwarmID, "wait_for_swarm_ids": []string{sB.SwarmID}}); !res.IsError {
		t.Fatalf("expected unverified nex_continuity wait_for to fail")
	}

	// Even with AllowUnverified=true, empty callerConvID is rejected for mutations.
	allowExec := &Executor{Swarms: h.Mgr, AllowUnverified: true}
	if res := allowExec.Execute(ctx, "nex_inbox", map[string]any{"action": "answer", "swarm_id": sA.SwarmID, "question_id": "q-a", "revision": revA, "answer": "yes"}); !res.IsError {
		t.Fatalf("expected empty caller nex_inbox answer to fail under AllowUnverified")
	}
	if res := allowExec.Execute(ctx, "nex_continuity", map[string]any{"action": "wait_for", "swarm_id": sA.SwarmID, "wait_for_swarm_ids": []string{sB.SwarmID}}); !res.IsError {
		t.Fatalf("expected empty caller nex_continuity wait_for to fail under AllowUnverified")
	}

	// Exec-token scoping: list/handoffs/wait_list see only sA; explicit cross-swarm rejected.
	execList := h.Exec.Execute(ctx, "nex_inbox", map[string]any{
		activeconv.CallerExecTokenField: workerExecTok, "action": "list",
	})
	if execList.IsError {
		t.Fatalf("exec nex_inbox list failed: %+v", execList)
	}
	rawList, _ := json.Marshal(execList.StructuredContent)
	if strings.Contains(string(rawList), sB.SwarmID) || !strings.Contains(string(rawList), sA.SwarmID) {
		t.Fatalf("exec nex_inbox list leaked or missed swarm: %s", rawList)
	}
	if res := h.Exec.Execute(ctx, "nex_inbox", map[string]any{
		activeconv.CallerExecTokenField: workerExecTok, "action": "get", "swarm_id": sB.SwarmID, "question_id": "q-b",
	}); !res.IsError {
		t.Fatalf("expected exec cross-swarm get to fail")
	}
	if res := h.Exec.Execute(ctx, "nex_inbox", map[string]any{
		activeconv.CallerExecTokenField: workerExecTok, "action": "get", "question_id": "q-b",
	}); !res.IsError {
		t.Fatalf("expected exec cross-swarm unscoped get to fail")
	}
	execHandoffs := h.Exec.Execute(ctx, "nex_continuity", map[string]any{
		activeconv.CallerExecTokenField: workerExecTok, "action": "handoffs",
	})
	if execHandoffs.IsError {
		t.Fatalf("exec nex_continuity handoffs failed: %+v", execHandoffs)
	}
	rawH, _ := json.Marshal(execHandoffs.StructuredContent)
	if strings.Contains(string(rawH), sB.SwarmID) {
		t.Fatalf("exec nex_continuity handoffs leaked swarm B: %s", rawH)
	}

	// Worker & stranger rejected on answer and wait_for.
	for _, caller := range []string{memW.ConversationID, "coord-b", "stranger"} {
		if res := h.call(caller, "nex_inbox", map[string]any{
			"action": "answer", "swarm_id": sA.SwarmID, "question_id": "q-a", "revision": revA, "answer": "nope",
		}); !res.IsError {
			t.Fatalf("caller %q should not be allowed to answer sA question", caller)
		}
		if res := h.call(caller, "nex_continuity", map[string]any{
			"action": "wait_for", "swarm_id": sA.SwarmID, "wait_for_swarm_ids": []string{sB.SwarmID},
		}); !res.IsError {
			t.Fatalf("caller %q should not be allowed to register wait_for on sA", caller)
		}
	}

	// Missing revision & stale revision fail.
	if res := h.call("coord-a", "nex_inbox", map[string]any{
		"action": "answer", "swarm_id": sA.SwarmID, "question_id": "q-a", "answer": "yes",
	}); !res.IsError {
		t.Fatalf("expected missing revision to fail")
	}
	if res := h.call("coord-a", "nex_inbox", map[string]any{
		"action": "answer", "swarm_id": sA.SwarmID, "question_id": "q-a", "revision": "stale", "answer": "yes",
	}); !res.IsError || !strings.Contains(res.Content[0].Text, revA) {
		t.Fatalf("expected stale revision error referencing %s, got: %+v", revA, res)
	}

	// Coordinator answers; spoofed answered_by is ignored.
	ans := h.mustCall(t, "coord-a", "nex_inbox", map[string]any{
		"action": "answer", "swarm_id": sA.SwarmID, "question_id": "q-a", "revision": revA, "answer": "approved", "answered_by": "spoof", "request_id": "mcp-req-1",
	})
	rawAns, _ := json.Marshal(ans.StructuredContent)
	if !strings.Contains(string(rawAns), `"answered_by":"coord-a"`) {
		t.Fatalf("expected verified answered_by=coord-a, got: %s", rawAns)
	}

	// nex_continuity handoff_get, wait_for, wait_status, wait_list, mesh_status.
	h.mustCall(t, "coord-a", "nex_continuity", map[string]any{"action": "handoff_get", "swarm_id": sA.SwarmID})
	h.mustCall(t, "coord-a", "nex_continuity", map[string]any{"action": "wait_for", "swarm_id": sA.SwarmID, "wait_for_swarm_ids": []string{sB.SwarmID}})
	wsRes := h.mustCall(t, "coord-a", "nex_continuity", map[string]any{"action": "wait_status", "swarm_id": sA.SwarmID})
	if rawWS, _ := json.Marshal(wsRes.StructuredContent); !strings.Contains(string(rawWS), `"found":true`) {
		t.Fatalf("expected wait_status found=true, got: %s", rawWS)
	}
	wlRes := h.mustCall(t, "coord-a", "nex_continuity", map[string]any{"action": "wait_list"})
	if rawWL, _ := json.Marshal(wlRes.StructuredContent); !strings.Contains(string(rawWL), sA.SwarmID) {
		t.Fatalf("expected wait_list to contain sA, got: %s", rawWL)
	}
	h.Mgr.SetMeshDefaultRepo("nectere")
	resTok, _, rErr := h.Mgr.ReserveMeshEnvelope(ctx, sA.SwarmID, "mcp-pending-a", "", meshbalance.NormalizeEnvelope(meshbalance.DisjointPathEnvelope{
		SwarmID: sA.SwarmID, Repo: "nectere", OwnedPaths: []string{"pkg/shared/m.go"},
	}))
	if rErr != nil || resTok == 0 {
		t.Fatalf("ReserveMeshEnvelope: tok=%d err=%v", resTok, rErr)
	}
	t.Cleanup(func() { h.Mgr.ReleaseMeshEnvelope(sA.SwarmID, "mcp-pending-a", resTok) })
	if _, err := h.Mgr.CreateTasksBatch(sB.SwarmID, "coord-b", []swarm.CreateTaskRequest{
		{Name: "mcp-conflict", Purpose: "overlaps reservation", OwnedPaths: []string{"pkg/shared/m.go"}},
		{Name: "mcp-free-1", Purpose: "disjoint 1", OwnedPaths: []string{"pkg/m/1.go"}},
		{Name: "mcp-free-2", Purpose: "disjoint 2", OwnedPaths: []string{"pkg/m/2.go"}},
	}); err != nil {
		t.Fatalf("CreateTasksBatch B: %v", err)
	}
	beforeB, _ := h.Mgr.GetSwarm(sB.SwarmID)
	meshOne := h.mustCall(t, "coord-b", "nex_continuity", map[string]any{"action": "mesh_status", "swarm_id": sB.SwarmID, "max_turn1_fanout": 1})
	if raw1, _ := json.Marshal(meshOne.StructuredContent); !strings.Contains(string(raw1), `"assigned_count":1`) || !strings.Contains(string(raw1), `"mcp-conflict"`) {
		t.Fatalf("unexpected fanout=1 mesh_status response: %s", raw1)
	}
	meshRes := h.mustCall(t, "coord-b", "nex_continuity", map[string]any{"action": "mesh_status", "swarm_id": sB.SwarmID, "max_turn1_fanout": 200})
	if rawM, _ := json.Marshal(meshRes.StructuredContent); !strings.Contains(string(rawM), `"max_turn1_fanout":64`) || !strings.Contains(string(rawM), `"read_only":true`) || !strings.Contains(string(rawM), `"assigned_count":2`) {
		t.Fatalf("unexpected mesh_status response: %s", rawM)
	}
	afterB, _ := h.Mgr.GetSwarm(sB.SwarmID)
	if len(beforeB.Members) != len(afterB.Members) || len(beforeB.Tasks) != len(afterB.Tasks) || beforeB.BoardSeq != afterB.BoardSeq {
		t.Fatalf("mesh_status mutated swarm state")
	}
	if chk, _ := h.Mgr.CheckCrossSwarmPathConflict(ctx, sB.SwarmID, meshbalance.DisjointPathEnvelope{
		SwarmID: sB.SwarmID, Repo: "nectere", OwnedPaths: []string{"pkg/shared/m.go"},
	}, ""); !chk.Conflict {
		t.Fatalf("mesh_status preview dropped pending reservation")
	}
	if mcpSrc, err := os.ReadFile("handoff_tools.go"); err != nil || strings.Contains(string(mcpSrc), "PlanMultiSwarmTurn1") {
		t.Fatalf("handoff_tools.go must call PreviewMultiSwarmTurn1, not PlanMultiSwarmTurn1 (err=%v)", err)
	}
	if res := h.call("coord-b", "nex_continuity", map[string]any{"action": "mesh_status", "swarm_id": sB.SwarmID, "max_turn1_fanout": 0}); !res.IsError {
		t.Fatalf("expected max_turn1_fanout=0 to fail")
	}

	// Verified relay operator (X-Sidecar-Token + HMAC-signed relay: conv ID, not exec-token,
	// not enrolled as a non-coordinator member) can answer a question on a locally-created swarm.
	relayConv := activeconv.RelayConvIDPrefix + "operator:abcdef012345"
	// Without sidecar-token context, relay: caller is rejected on another swarm.
	if res := h.call(relayConv, "nex_inbox", map[string]any{
		"action": "answer", "swarm_id": sB.SwarmID, "question_id": "q-b", "revision": revB, "answer": "no-sidecar",
	}); !res.IsError {
		t.Fatalf("expected relay caller without sidecar auth to be rejected")
	}
	// With AllowUnverified=true, spoofed relay: caller_conv_id must stay rejected even with sidecar ctx.
	if res := allowExec.Execute(WithSidecarTokenAuth(ctx), "nex_inbox", map[string]any{
		"caller_conv_id": relayConv, "action": "answer", "swarm_id": sB.SwarmID, "question_id": "q-b", "revision": revB, "answer": "spoof",
	}); !res.IsError {
		t.Fatalf("expected AllowUnverified relay caller to be rejected")
	}
	// With verified HMAC stamp + sidecar auth context, relay operator succeeds and answered_by records relayConv.
	h.step++
	relayArgs := map[string]any{
		CallerConvField: relayConv,
		CallerStepField: h.step,
		CallerSigField:  SignCaller(hmacKey, relayConv, h.step, "nex_inbox"),
		"action":        "answer",
		"swarm_id":      sB.SwarmID,
		"question_id":   "q-b",
		"revision":      revB,
		"answer":        "approved-via-relay",
		"answered_by":   "ignored-spoof",
		"request_id":    "relay-req-1",
	}
	relayRes := h.Exec.Execute(WithSidecarTokenAuth(ctx), "nex_inbox", relayArgs)
	if relayRes.IsError {
		t.Fatalf("verified relay operator answer failed: %+v", relayRes)
	}
	if rawR, _ := json.Marshal(relayRes.StructuredContent); !strings.Contains(string(rawR), `"answered_by":"`+relayConv+`"`) {
		t.Fatalf("expected answered_by=%q, got %s", relayConv, rawR)
	}
}
