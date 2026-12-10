package mcp_test

import (
	"context"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/execauth"
	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestV3MCP_SchemaBackcompatAndFullFlow(t *testing.T) {
	defs := mcp.ToolDefinitions()
	if len(defs) != 27 {
		t.Fatalf("expected 27 MCP tools, got %d", len(defs))
	}

	propsByTool := make(map[string]map[string]any, len(defs))
	for _, d := range defs {
		props, _ := d.InputSchema["properties"].(map[string]any)
		propsByTool[d.Name] = props
	}
	wantProps := map[string][]string{
		"nex_swarm_init":     {"goal_store_mode", "shard_count", "protocol_version", "consensus_mode", "threshold_t", "threshold_n", "authority_members"},
		"nex_work_report":    {"protocol_version", "streaming_seal_signed", "streaming_final_summary", "streaming_checkpoints", "streaming_report", "causal_stage_id", "speculative_group", "speculative_attempt_id", "speculative_winner"},
		"nex_witness_review": {"protocol_version", "review_severity", "review_score", "challenge_digest"},
		"nex_accord_open":    {"proposal_close_at", "threshold_enabled", "threshold", "threshold_authorities", "threshold_bits", "paillier_bits", "threshold_public_bundle"},
		"nex_accord_propose": {"freeze_proposals"},
		"nex_accord_resolve": {"prepare_threshold_snapshot", "contribute_partial", "threshold_partial"},
		"nex_proof_export":   {"include_v3_proofs", "verify_causal_sod", "verify_epoch_chain", "include_streaming_reports", "include_protocol_v3", "include_threshold_accords"},
	}
	for tool, keys := range wantProps {
		pm := propsByTool[tool]
		if pm == nil {
			t.Fatalf("tool %q missing properties", tool)
		}
		for _, k := range keys {
			if _, ok := pm[k]; !ok {
				t.Fatalf("tool %q missing v3 parameter %q", tool, k)
			}
		}
	}
	if _, present := propsByTool["nex_accord_resolve"]["anchor_epoch"]; present {
		t.Fatal("nex_accord_resolve must not expose unimplemented anchor_epoch parameter")
	}

	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })

	hmacKey := "test-hmac-key-v3-mcp-32-bytes-minimum!!"
	iss, err := execauth.NewIssuer(hmacKey)
	if err != nil {
		t.Fatalf("NewIssuer: %v", err)
	}
	mgr.SetExecAuthIssuer(iss)
	exec := &mcp.Executor{Swarms: mgr, Token: "tok-v3-mcp-32-bytes-minimum!!", HMACKey: hmacKey, ExecAuth: iss}

	coordConv := "conv-v3mcp-coord"
	initRes := signedCall(t, exec, hmacKey, coordConv, "nex_swarm_init", map[string]any{
		"title":             "MCP V3 Swarm",
		"goal_purpose":      "Verify v3 MCP tool parameters end-to-end",
		"goal_store_mode":   "sharded",
		"shard_count":       8,
		"protocol_version":  3,
		"consensus_mode":    "bft",
		"threshold_t":       2,
		"threshold_n":       3,
		"authority_members": []string{"coordinator", "a1", "a2", "a3"},
	})
	if initRes.IsError {
		t.Fatalf("nex_swarm_init: %s", firstText(initRes))
	}
	if !strings.Contains(firstText(initRes), "Nexum v3.0.0") || !strings.Contains(firstText(initRes), "goal_store=`sharded`") {
		t.Fatalf("expected v3 metadata in nex_swarm_init text, got:\n%s", firstText(initRes))
	}
	snap := initRes.StructuredContent.(*swarm.SwarmSnapshot)
	sid := snap.SwarmID

	if res := signedCall(t, exec, hmacKey, coordConv, "nex_worker_spawn", map[string]any{
		"swarm_id": sid,
		"members": []map[string]any{
			{"name": "w1", "role": "worker", "model": "flash-next", "brief": "Worker"},
			{"name": "v1", "role": "verifier", "model": "opus-high", "brief": "Verifier"},
			{"name": "a1", "role": "operator", "model": "flash-next", "brief": "Auth 1"},
			{"name": "a2", "role": "operator", "model": "flash-next", "brief": "Auth 2"},
			{"name": "a3", "role": "operator", "model": "flash-next", "brief": "Auth 3"},
		},
	}); res.IsError {
		t.Fatalf("nex_worker_spawn: %s", firstText(res))
	}
	liveSnap, _ := mgr.GetSwarm(sid)
	w1Conv := liveSnap.Members["w1"].ConversationID
	v1Conv := liveSnap.Members["v1"].ConversationID
	a1Conv := liveSnap.Members["a1"].ConversationID
	a2Conv := liveSnap.Members["a2"].ConversationID

	if res := signedCall(t, exec, hmacKey, coordConv, "nex_task_create", map[string]any{
		"swarm_id":       sid,
		"name":           "t_mcp_v3",
		"purpose":        "Streaming work + graded review",
		"witnesses":      []string{"v1"},
		"dissent_policy": "block",
	}); res.IsError {
		t.Fatalf("nex_task_create: %s", firstText(res))
	}
	if res := signedCall(t, exec, hmacKey, coordConv, "nex_task_claim", map[string]any{
		"swarm_id":  sid,
		"task_name": "t_mcp_v3",
		"assignee":  "w1",
		"witness":   "v1",
	}); res.IsError {
		t.Fatalf("nex_task_claim: %s", firstText(res))
	}

	repRes := signedCall(t, exec, hmacKey, w1Conv, "nex_work_report", map[string]any{
		"swarm_id":                sid,
		"task_name":               "t_mcp_v3",
		"content":                 "Streaming report payload",
		"summary":                 "V3 MCP report",
		"protocol_version":        3,
		"causal_stage_id":         "stage-mcp-v3",
		"streaming_seal_signed":   true,
		"streaming_final_summary": "Sealed via MCP",
		"streaming_checkpoints": []map[string]any{
			{"content": "part-1", "summary": "chunk 1"},
			{"content": "part-2", "summary": "chunk 2"},
		},
		"speculative_group":      "grp-mcp",
		"speculative_attempt_id": "att-1",
		"speculative_winner":     true,
	})
	if repRes.IsError {
		t.Fatalf("nex_work_report(v3): %s", firstText(repRes))
	}
	if !strings.Contains(firstText(repRes), "streaming chunks=2") || !strings.Contains(firstText(repRes), "protocol=v3") {
		t.Fatalf("expected streaming/protocol text in nex_work_report, got: %s", firstText(repRes))
	}

	revRes := signedCall(t, exec, hmacKey, v1Conv, "nex_witness_review", map[string]any{
		"swarm_id":         sid,
		"task_name":        "t_mcp_v3",
		"dissent":          false,
		"assessment":       "Graded review verified",
		"protocol_version": 3,
		"review_severity":  "advisory",
		"review_score":     0.96,
	})
	if revRes.IsError {
		t.Fatalf("nex_witness_review(v3): %s", firstText(revRes))
	}
	if !strings.Contains(firstText(revRes), "severity=advisory") {
		t.Fatalf("expected severity in nex_witness_review text, got: %s", firstText(revRes))
	}

	if res := signedCall(t, exec, hmacKey, coordConv, "nex_task_resolve", map[string]any{
		"swarm_id":  sid,
		"task_name": "t_mcp_v3",
		"outcome":   "accept",
		"reason":    "Accepted",
	}); res.IsError {
		t.Fatalf("nex_task_resolve: %s", firstText(res))
	}

	openRes := signedCall(t, exec, hmacKey, coordConv, "nex_accord_open", map[string]any{
		"swarm_id":               sid,
		"gate_id":                "g_mcp_thresh",
		"purpose":                "Test v3 MCP threshold + freeze_proposals + contribute_partial",
		"privacy":                "threshold_paillier",
		"allow_proposals":        true,
		"require_proposal_close": true,
		"threshold_enabled":      true,
		"threshold":              2,
		"threshold_authorities":  []string{"a1", "a2", "a3"},
		"threshold_bits":         3072,
		"voters":                 []string{"v1", "a1"},
		"evidence_tasks":         []string{"t_mcp_v3"},
		"options":                []map[string]any{{"id": "opt_base", "title": "Base"}},
	})
	if openRes.IsError {
		t.Fatalf("nex_accord_open(threshold): %s", firstText(openRes))
	}

	if res := signedCall(t, exec, hmacKey, v1Conv, "nex_accord_propose", map[string]any{
		"swarm_id": sid, "gate_id": "g_mcp_thresh", "id": "opt_v3", "title": "V3 Choice",
	}); res.IsError {
		t.Fatalf("nex_accord_propose(option): %s", firstText(res))
	}
	freezeRes := signedCall(t, exec, hmacKey, coordConv, "nex_accord_propose", map[string]any{
		"swarm_id": sid, "gate_id": "g_mcp_thresh", "freeze_proposals": true, "reason": "Freeze options",
	})
	if freezeRes.IsError || !strings.Contains(firstText(freezeRes), "freeze_commitment=") {
		t.Fatalf("nex_accord_propose(freeze_proposals): isErr=%t text=%s", freezeRes.IsError, firstText(freezeRes))
	}

	for _, c := range []string{v1Conv, a1Conv} {
		if res := signedCall(t, exec, hmacKey, c, "nex_accord_vote", map[string]any{
			"swarm_id": sid, "gate_id": "g_mcp_thresh", "option_id": "opt_v3", "rationale": "Select v3",
		}); res.IsError {
			t.Fatalf("nex_accord_vote: %s", firstText(res))
		}
	}

	snapRes := signedCall(t, exec, hmacKey, coordConv, "nex_accord_resolve", map[string]any{
		"swarm_id": sid, "gate_id": "g_mcp_thresh", "prepare_threshold_snapshot": true,
	})
	if snapRes.IsError {
		t.Fatalf("nex_accord_resolve(prepare_threshold_snapshot): %s", firstText(snapRes))
	}
	if _, ok := snapRes.StructuredContent.(nex.TwoPhaseThresholdSnapshot); !ok {
		t.Fatalf("expected TwoPhaseThresholdSnapshot, got %T", snapRes.StructuredContent)
	}

	if res := signedCall(t, exec, hmacKey, a1Conv, "nex_accord_resolve", map[string]any{
		"swarm_id": sid, "gate_id": "g_mcp_thresh", "contribute_partial": true,
	}); res.IsError {
		t.Fatalf("nex_accord_resolve(contribute_partial a1): %s", firstText(res))
	}
	p2Res := signedCall(t, exec, hmacKey, a2Conv, "nex_accord_resolve", map[string]any{
		"swarm_id": sid, "gate_id": "g_mcp_thresh", "contribute_partial": true,
	})
	if p2Res.IsError || !strings.Contains(firstText(p2Res), "Auto-resolved winner: `opt_v3`") {
		t.Fatalf("nex_accord_resolve(contribute_partial a2): isErr=%t text=%s", p2Res.IsError, firstText(p2Res))
	}

	// Verify nex_swarm_status and nex_proof_export (read-only + v3 bundles).
	statusRes := signedCall(t, exec, hmacKey, coordConv, "nex_swarm_status", map[string]any{"swarm_id": sid})
	if statusRes.IsError || !strings.Contains(firstText(statusRes), "goal_store=`sharded`") {
		t.Fatalf("nex_swarm_status(v3): isErr=%t text=%s", statusRes.IsError, firstText(statusRes))
	}

	proofRes := exec.Execute(context.Background(), "nex_proof_export", map[string]any{
		"swarm_id":          sid,
		"include_v3_proofs": true,
	})
	if proofRes.IsError {
		t.Fatalf("nex_proof_export(v3): %s", firstText(proofRes))
	}
	v3Bundle, ok := proofRes.StructuredContent.(*swarm.V3ProofExportBundle)
	if !ok || !v3Bundle.AllVerified || !v3Bundle.CausalSoDVerified || len(v3Bundle.StreamingWorkReports) != 1 || len(v3Bundle.TwoPhaseThresholdAccords) != 1 {
		t.Fatalf("unexpected V3ProofExportBundle: ok=%t bundle=%+v", ok, v3Bundle)
	}
}
