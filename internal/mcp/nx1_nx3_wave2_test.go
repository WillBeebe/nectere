package mcp_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/execauth"
	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestNX3_MCPProofExport_ReadOnlyAndExecAuth(t *testing.T) {
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })

	hmacKey := "test-hmac-key-nx3-proof-export-32bytes!"
	iss, err := execauth.NewIssuer(hmacKey)
	if err != nil {
		t.Fatalf("NewIssuer: %v", err)
	}
	mgr.SetExecAuthIssuer(iss)

	exec := &mcp.Executor{
		Swarms:   mgr,
		Token:    "host-master-token-nx3-32-bytes-min!!",
		HMACKey:  hmacKey,
		ExecAuth: iss,
	}

	coordConv := "conv-coord-mcp-proof-export"
	initRes := signedCall(t, exec, hmacKey, coordConv, "nex_swarm_init", map[string]any{
		"title":        "NX-3 MCP Proof Export Test",
		"goal_purpose": "Verify read-only nex_proof_export for verifiers and Style #3 crypto-proof-verifier",
	})
	if initRes.IsError {
		t.Fatalf("nex_swarm_init failed: %s", firstText(initRes))
	}
	snap := initRes.StructuredContent.(*swarm.SwarmSnapshot)
	sid := snap.SwarmID

	// Spawn a worker, a standard read-only verifier, and a Style #3 crypto-proof-verifier exec member.
	spawnRes := signedCall(t, exec, hmacKey, coordConv, "nex_worker_spawn", map[string]any{
		"swarm_id": sid,
		"members": []map[string]any{
			{"name": "w1", "role": "worker", "brief": "Worker"},
			{"name": "v1", "role": "verifier", "brief": "Verifier"},
			{"name": "crypto-proof-verifier", "role": "verifier", "transport": "exec", "agent": "crypto-proof-verifier", "brief": "Offline proof verifier"},
		},
	})
	if spawnRes.IsError {
		t.Fatalf("nex_worker_spawn failed: %s", firstText(spawnRes))
	}
	curSnap, _ := mgr.GetSwarm(sid)
	w1Conv := curSnap.Members["w1"].ConversationID
	v1Conv := curSnap.Members["v1"].ConversationID
	cpvMem := curSnap.Members["crypto-proof-verifier"]

	// Complete a task via MCP tools.
	if res := signedCall(t, exec, hmacKey, coordConv, "nex_task_create", map[string]any{
		"swarm_id":       sid,
		"name":           "t_proof",
		"purpose":        "Produce verified artifact for proof export",
		"witnesses":      []string{"v1"},
		"dissent_policy": "record",
	}); res.IsError {
		t.Fatalf("nex_task_create: %s", firstText(res))
	}
	if res := signedCall(t, exec, hmacKey, coordConv, "nex_task_claim", map[string]any{
		"swarm_id":  sid,
		"task_name": "t_proof",
		"assignee":  "w1",
		"witness":   "v1",
	}); res.IsError {
		t.Fatalf("nex_task_claim: %s", firstText(res))
	}
	if res := signedCall(t, exec, hmacKey, w1Conv, "nex_work_report", map[string]any{
		"swarm_id":  sid,
		"task_name": "t_proof",
		"content":   "Verified artifact payload",
		"summary":   "Done",
	}); res.IsError {
		t.Fatalf("nex_work_report: %s", firstText(res))
	}
	if res := signedCall(t, exec, hmacKey, v1Conv, "nex_witness_review", map[string]any{
		"swarm_id":   sid,
		"task_name":  "t_proof",
		"dissent":    false,
		"assessment": "Verified",
	}); res.IsError {
		t.Fatalf("nex_witness_review: %s", firstText(res))
	}
	if res := signedCall(t, exec, hmacKey, coordConv, "nex_task_resolve", map[string]any{
		"swarm_id":  sid,
		"task_name": "t_proof",
		"outcome":   "accept",
		"reason":    "Accepted",
	}); res.IsError {
		t.Fatalf("nex_task_resolve: %s", firstText(res))
	}

	// Open & resolve an Accord referencing t_proof as an EvidenceProtocolBundle!
	if res := signedCall(t, exec, hmacKey, coordConv, "nex_accord_open", map[string]any{
		"swarm_id":           sid,
		"gate_id":            "g_mcp_export",
		"purpose":            "Verify MCP proof export with EvidenceProtocolBundle",
		"voters":             []string{"v1"},
		"evidence_protocols": []any{"t_proof"},
		"options":            []map[string]any{{"id": "approve", "title": "Approve"}},
	}); res.IsError {
		t.Fatalf("nex_accord_open: %s", firstText(res))
	}
	if res := signedCall(t, exec, hmacKey, v1Conv, "nex_accord_vote", map[string]any{
		"swarm_id":  sid,
		"gate_id":   "g_mcp_export",
		"option_id": "approve",
		"rationale": "Verified",
	}); res.IsError {
		t.Fatalf("nex_accord_vote: %s", firstText(res))
	}

	// 1. Unverified read-only call with explicit swarm_id MUST succeed (read-only allowlist).
	unverifiedRes := exec.Execute(context.Background(), "nex_proof_export", map[string]any{
		"swarm_id": sid,
	})
	if unverifiedRes.IsError {
		t.Fatalf("expected unsigned read-only nex_proof_export to succeed with explicit swarm_id, got: %s", firstText(unverifiedRes))
	}
	bundle1, ok := unverifiedRes.StructuredContent.(*swarm.ProofExportBundle)
	if !ok || !bundle1.AllVerified || len(bundle1.TaskHandoffs) != 1 || len(bundle1.AccordBundles) != 1 || len(bundle1.EvidenceProtocolBundles) != 1 {
		t.Fatalf("unexpected ProofExportBundle: ok=%v bundle=%+v", ok, bundle1)
	}

	// 2. Style #3 crypto-proof-verifier exec bearer token call (with alias normalization: tasks->task_names, gate_ids->accord_gate_ids, recursive->include_children).
	tok, _, err := iss.Mint(execauth.MintRequest{
		SwarmID:        sid,
		MemberName:     "crypto-proof-verifier",
		Role:           swarm.RoleVerifier,
		ConversationID: cpvMem.ConversationID,
		PublicID:       cpvMem.PublicID,
		TTL:            10 * time.Minute,
	})
	if err != nil {
		t.Fatalf("Mint exec token: %v", err)
	}
	execRes := exec.Execute(context.Background(), "nex_proof_export", map[string]any{
		activeconv.CallerExecTokenField: tok,
		"tasks":                         []string{"t_proof"},
		"gate_ids":                      []string{"g_mcp_export"},
		"recursive":                     true,
	})
	if execRes.IsError {
		t.Fatalf("expected Style #3 crypto-proof-verifier nex_proof_export to succeed, got: %s", firstText(execRes))
	}
	bundle2, ok := execRes.StructuredContent.(*swarm.ProofExportBundle)
	if !ok || !bundle2.AllVerified || len(bundle2.TaskHandoffs) != 1 || len(bundle2.AccordBundles) != 1 {
		t.Fatalf("unexpected Style #3 ProofExportBundle: ok=%v bundle=%+v", ok, bundle2)
	}
	if !strings.Contains(firstText(execRes), "all_verified=true") {
		t.Fatalf("expected text summary to include all_verified=true, got: %s", firstText(execRes))
	}
}

func TestNX1_MCPAccordActuation_Guards_AndWorkSpecDefectRenegotiate(t *testing.T) {
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })

	hmacKey := "test-hmac-key-nx1-mcp-roundtrip-32b!!"
	exec := &mcp.Executor{
		Swarms:  mgr,
		Token:   "host-master-token-nx1-32-bytes-min!!",
		HMACKey: hmacKey,
	}

	coordConv := "conv-coord-mcp-nx1"
	initRes := signedCall(t, exec, hmacKey, coordConv, "nex_swarm_init", map[string]any{
		"title":        "NX-1 MCP E2E",
		"goal_purpose": "Verify MCP nex_task_resolve renegotiate, WorkSpecDefect routing, guards, and auto_actuate_binding",
		"auto_settle":  true,
	})
	if initRes.IsError {
		t.Fatalf("nex_swarm_init: %s", firstText(initRes))
	}
	sid := initRes.StructuredContent.(*swarm.SwarmSnapshot).SwarmID

	if res := signedCall(t, exec, hmacKey, coordConv, "nex_worker_spawn", map[string]any{
		"swarm_id": sid,
		"members": []map[string]any{
			{"name": "w1", "role": "worker", "brief": "Worker"},
			{"name": "v1", "role": "verifier", "brief": "Verifier"},
		},
	}); res.IsError {
		t.Fatalf("nex_worker_spawn: %s", firstText(res))
	}
	snap, _ := mgr.GetSwarm(sid)
	w1Conv := snap.Members["w1"].ConversationID
	v1Conv := snap.Members["v1"].ConversationID

	// 1. Report specification_defect_reported under auto_settle=true -> routed out of blind rework.
	if res := signedCall(t, exec, hmacKey, coordConv, "nex_task_create", map[string]any{
		"swarm_id": sid, "name": "t_bad_spec", "purpose": "Contradictory spec", "witnesses": []string{"v1"},
	}); res.IsError {
		t.Fatalf("nex_task_create: %s", firstText(res))
	}
	if res := signedCall(t, exec, hmacKey, coordConv, "nex_task_claim", map[string]any{
		"swarm_id": sid, "task_name": "t_bad_spec", "assignee": "w1", "witness": "v1",
	}); res.IsError {
		t.Fatalf("nex_task_claim: %s", firstText(res))
	}
	if res := signedCall(t, exec, hmacKey, w1Conv, "nex_work_report", map[string]any{
		"swarm_id": sid, "task_name": "t_bad_spec", "outcome": "specification_defect_reported",
		"content": "Impossible requirement", "summary": "Spec defect",
	}); res.IsError {
		t.Fatalf("nex_work_report: %s", firstText(res))
	}
	revRes := signedCall(t, exec, hmacKey, v1Conv, "nex_witness_review", map[string]any{
		"swarm_id": sid, "task_name": "t_bad_spec", "dissent": true, "assessment": "Confirmed spec defect",
	})
	if revRes.IsError {
		t.Fatalf("nex_witness_review: %s", firstText(revRes))
	}
	revRec := revRes.StructuredContent.(*swarm.TaskRecord)
	if revRec.Generation != 1 || revRec.Status != swarm.TaskStatusReviewed {
		t.Fatalf("expected WorkSpecDefect routed out of blind AutoSettle rework (gen=1 reviewed), got gen=%d status=%s", revRec.Generation, revRec.Status)
	}

	// 2. Resolve with disposition="renegotiate" and a valid successor_specs hash!
	succHash := nex.Hash("successor-spec-v2-placeholder")
	resTask := signedCall(t, exec, hmacKey, coordConv, "nex_task_resolve", map[string]any{
		"swarm_id":        sid,
		"task_name":       "t_bad_spec",
		"outcome":         "reject",
		"disposition":     "renegotiate",
		"successor_specs": []string{succHash},
		"reason":          "Renegotiate spec",
	})
	if resTask.IsError {
		t.Fatalf("nex_task_resolve(renegotiate): %s", firstText(resTask))
	}
	if !strings.Contains(firstText(resTask), "disposition=renegotiate") || !strings.Contains(firstText(resTask), "successor_specs=1") {
		t.Fatalf("expected disposition & successor_specs in text output, got: %s", firstText(resTask))
	}

	// 3. Open Accord with auto_actuate_binding=true, evidence_protocols, option_guards, and BindingTaskSpec!
	openRes := signedCall(t, exec, hmacKey, coordConv, "nex_accord_open", map[string]any{
		"swarm_id":             sid,
		"gate_id":              "g_mcp_actuate",
		"purpose":              "Actuate revised task from Accord",
		"voters":               []string{"v1"},
		"auto_resolve":         false,
		"auto_actuate_binding": true,
		"evidence_protocols":   []any{"t_bad_spec"},
		"options": []map[string]any{
			{"id": "create_revised", "title": "Create revised task"},
			{"id": "refuse", "title": "Refuse", "disposition": "refuse"},
		},
		"option_guards": map[string]any{
			"create_revised": map[string]any{
				"all_of": []map[string]any{
					{"evidence_id": "t_bad_spec", "op": "disposition_in", "dispositions": []string{"renegotiate"}},
				},
			},
		},
		"option_bindings": map[string]any{
			"create_revised": map[string]any{
				"kind": "task_spec",
				"task_spec": map[string]any{
					"nonce":   "task-revised-impl",
					"purpose": "Implement revised specification cleanly",
					"scope":   "swarm/revised-impl",
					"outputs": []string{"output"},
				},
			},
		},
	})
	if openRes.IsError {
		t.Fatalf("nex_accord_open: %s", firstText(openRes))
	}
	if !strings.Contains(firstText(openRes), "guards=2/2 passed") {
		t.Fatalf("expected guard summary in nex_accord_open text, got: %s", firstText(openRes))
	}

	// Vote & explicitly resolve -> actuates task "revised-impl"!
	if res := signedCall(t, exec, hmacKey, v1Conv, "nex_accord_vote", map[string]any{
		"swarm_id": sid, "gate_id": "g_mcp_actuate", "option_id": "create_revised", "rationale": "Adopt revised task",
	}); res.IsError {
		t.Fatalf("nex_accord_vote: %s", firstText(res))
	}
	resolveAcc := signedCall(t, exec, hmacKey, coordConv, "nex_accord_resolve", map[string]any{
		"swarm_id": sid, "gate_id": "g_mcp_actuate", "reason": "Resolve and actuate",
	})
	if resolveAcc.IsError {
		t.Fatalf("nex_accord_resolve: %s", firstText(resolveAcc))
	}
	if !strings.Contains(firstText(resolveAcc), "actuated=true") || !strings.Contains(firstText(resolveAcc), "task=revised-impl") {
		t.Fatalf("expected actuation summary in nex_accord_resolve text, got: %s", firstText(resolveAcc))
	}

	// Check nex_swarm_status surfaces guards, actuation, and the newly created task!
	statusRes := signedCall(t, exec, hmacKey, coordConv, "nex_swarm_status", map[string]any{"swarm_id": sid})
	if statusRes.IsError {
		t.Fatalf("nex_swarm_status: %s", firstText(statusRes))
	}
	statusTxt := firstText(statusRes)
	if !strings.Contains(statusTxt, "revised-impl") || !strings.Contains(statusTxt, "guards=2/2 passed") || !strings.Contains(statusTxt, "actuated=1") {
		t.Fatalf("expected actuated task & guard status in nex_swarm_status, got:\n%s", statusTxt)
	}
}
