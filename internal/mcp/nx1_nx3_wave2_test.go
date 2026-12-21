package mcp_test

import (
	"context"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestNX3_MCPProofExport_ReadOnlyAndExecAuth(t *testing.T) {
	h, coordConv := newMCPExtHarness(t, true, nil), "conv-coord-mcp-proof-export"
	sid := h.initSwarm(t, coordConv, "NX-3 MCP Proof Export Test", "Verify read-only nex_proof_export", nil)
	convs := h.spawnMap(t, coordConv, sid,
		map[string]any{"name": "w1", "role": "worker", "brief": "Worker"},
		map[string]any{"name": "v1", "role": "verifier", "brief": "Verifier"},
		map[string]any{"name": "crypto-proof-verifier", "role": "verifier", "transport": "exec", "agent": "crypto-proof-verifier", "brief": "Offline proof verifier"},
	)
	curSnap, _ := h.Mgr.GetSwarm(sid)
	w1Conv, v1Conv, cpvMem := convs["w1"], convs["v1"], curSnap.Members["crypto-proof-verifier"]

	h.callAll(t, sid,
		mcpStep{coordConv, "nex_task_create", map[string]any{"name": "t_proof", "purpose": "Produce verified artifact", "witnesses": []string{"v1"}, "dissent_policy": "record"}},
		mcpStep{coordConv, "nex_task_claim", map[string]any{"task_name": "t_proof", "assignee": "w1", "witness": "v1"}},
		mcpStep{w1Conv, "nex_work_report", map[string]any{"task_name": "t_proof", "content": "Verified artifact payload", "summary": "Done"}},
		mcpStep{v1Conv, "nex_witness_review", map[string]any{"task_name": "t_proof", "dissent": false, "assessment": "Verified"}},
		mcpStep{coordConv, "nex_task_resolve", map[string]any{"task_name": "t_proof", "outcome": "accept", "reason": "Accepted"}},
		mcpStep{coordConv, "nex_accord_open", map[string]any{"gate_id": "g_mcp_export", "purpose": "Verify MCP proof export with ProtocolV3EvidenceBundle", "voters": []string{"v1"}, "evidence_protocols": []any{"t_proof"}, "options": []map[string]any{{"id": "approve", "title": "Approve"}}}},
		mcpStep{v1Conv, "nex_accord_vote", map[string]any{"gate_id": "g_mcp_export", "option_id": "approve", "rationale": "Verified"}},
	)

	unverifiedRes := h.Exec.Execute(context.Background(), "nex_proof_export", map[string]any{"swarm_id": sid})
	bundle1, ok := unverifiedRes.StructuredContent.(*swarm.V3ProofExportBundle)
	if unverifiedRes.IsError || !ok || !bundle1.AllVerified || len(bundle1.TaskHandoffs) != 1 || len(bundle1.AccordBundles) != 1 || len(bundle1.EvidenceProtocolBundles) != 1 {
		t.Fatalf("unexpected unsigned nex_proof_export: err=%s ok=%v bundle=%+v", firstText(unverifiedRes), ok, bundle1)
	}

	tok, _, err := h.Iss.Mint(execauth.MintRequest{
		SwarmID: sid, MemberName: "crypto-proof-verifier", Role: swarm.RoleVerifier,
		ConversationID: cpvMem.ConversationID, PublicID: cpvMem.PublicID, TTL: 10 * time.Minute,
	})
	if err != nil {
		t.Fatalf("Mint exec token: %v", err)
	}
	execRes := h.execTok(tok, "nex_proof_export", map[string]any{"tasks": []string{"t_proof"}, "gate_ids": []string{"g_mcp_export"}, "recursive": true})
	bundle2, ok := execRes.StructuredContent.(*swarm.V3ProofExportBundle)
	if execRes.IsError || !ok || !bundle2.AllVerified || len(bundle2.TaskHandoffs) != 1 || len(bundle2.AccordBundles) != 1 {
		t.Fatalf("unexpected Style #3 V3ProofExportBundle: text=%s ok=%v bundle=%+v", firstText(execRes), ok, bundle2)
	}
	assertExtText(t, "exec nex_proof_export", firstText(execRes), "all_verified=true")
}

func TestNX1_MCPAccordActuation_Guards_AndWorkSpecDefectRenegotiate(t *testing.T) {
	h, coordConv := newMCPExtHarness(t, false, nil), "conv-coord-mcp-nx1"
	sid := h.initSwarm(t, coordConv, "NX-1 MCP E2E", "Verify MCP nex_task_resolve renegotiate and guards", map[string]any{"auto_settle": true})
	convs := h.spawnMap(t, coordConv, sid, map[string]any{"name": "w1", "role": "worker", "brief": "Worker"}, map[string]any{"name": "v1", "role": "verifier", "brief": "Verifier"})
	w1Conv, v1Conv := convs["w1"], convs["v1"]

	h.callAll(t, sid,
		mcpStep{coordConv, "nex_task_create", map[string]any{"name": "t_bad_spec", "purpose": "Contradictory spec", "witnesses": []string{"v1"}}},
		mcpStep{coordConv, "nex_task_claim", map[string]any{"task_name": "t_bad_spec", "assignee": "w1", "witness": "v1"}},
		mcpStep{w1Conv, "nex_work_report", map[string]any{"task_name": "t_bad_spec", "outcome": "specification_defect_reported", "content": "Impossible requirement", "summary": "Spec defect"}},
	)
	if revRec := h.mustCall(t, v1Conv, "nex_witness_review", map[string]any{"swarm_id": sid, "task_name": "t_bad_spec", "dissent": true, "assessment": "Confirmed spec defect"}).StructuredContent.(*swarm.TaskRecord); revRec.Generation != 1 || revRec.Status != swarm.TaskStatusReviewed {
		t.Fatalf("expected gen=1 reviewed, got gen=%d status=%s", revRec.Generation, revRec.Status)
	}

	h.mustText(t, coordConv, "nex_task_resolve", map[string]any{
		"swarm_id": sid, "task_name": "t_bad_spec", "outcome": "reject", "disposition": "renegotiate",
		"successor_specs": []string{nex.Hash("successor-spec-v3-placeholder")}, "reason": "Renegotiate spec",
	}, "disposition=renegotiate", "successor_specs=1")

	h.mustText(t, coordConv, "nex_accord_open", map[string]any{
		"swarm_id": sid, "gate_id": "g_mcp_actuate", "purpose": "Actuate revised task from Accord",
		"voters": []string{"v1"}, "auto_resolve": false, "auto_actuate_binding": true, "evidence_protocols": []any{"t_bad_spec"},
		"options":         []map[string]any{{"id": "create_revised", "title": "Create revised task"}, {"id": "refuse", "title": "Refuse", "disposition": "refuse"}},
		"option_guards":   map[string]any{"create_revised": map[string]any{"all_of": []map[string]any{{"evidence_id": "t_bad_spec", "op": "disposition_in", "dispositions": []string{"renegotiate"}}}}},
		"option_bindings": map[string]any{"create_revised": map[string]any{"kind": "task_spec", "task_spec": map[string]any{"nonce": "task-revised-impl", "purpose": "Implement revised specification cleanly", "scope": "swarm/revised-impl", "outputs": []string{"output"}}}},
	}, "guards=2/2 passed")

	h.mustCall(t, v1Conv, "nex_accord_vote", map[string]any{"swarm_id": sid, "gate_id": "g_mcp_actuate", "option_id": "create_revised", "rationale": "Adopt revised task"})
	h.mustText(t, coordConv, "nex_accord_resolve", map[string]any{"swarm_id": sid, "gate_id": "g_mcp_actuate", "reason": "Resolve and actuate"}, "actuated=true", "task=revised-impl")
	h.mustText(t, coordConv, "nex_swarm_status", map[string]any{"swarm_id": sid}, "revised-impl", "guards=2/2 passed", "actuated=1")
}
