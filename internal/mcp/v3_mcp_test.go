package mcp_test

import (
	"context"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestV3MCP_SchemaBackcompatAndFullFlow(t *testing.T) {
	t.Parallel()
	if defs := mcp.ToolDefinitions(); len(defs) != 35 {
		t.Fatalf("expected 35 MCP tools, got %d", len(defs))
	}
	for tool, keys := range map[string][]string{
		"nex_swarm_init":     {"goal_store_mode", "shard_count", "protocol_version", "consensus_mode", "threshold_t", "threshold_n", "authority_members"},
		"nex_work_report":    {"protocol_version", "streaming_seal_signed", "streaming_final_summary", "streaming_checkpoints", "streaming_report", "causal_stage_id", "speculative_group", "speculative_attempt_id", "speculative_winner"},
		"nex_witness_review": {"protocol_version", "review_severity", "review_score", "challenge_digest"},
		"nex_accord_open":    {"proposal_close_at", "threshold_enabled", "threshold", "threshold_authorities", "threshold_bits", "paillier_bits", "threshold_public_bundle"},
		"nex_accord_propose": {"freeze_proposals"},
		"nex_accord_resolve": {"prepare_threshold_snapshot", "contribute_partial", "threshold_partial"},
		"nex_proof_export":   {"include_v3_proofs", "verify_causal_sod", "verify_epoch_chain", "include_streaming_reports", "include_protocol_v3", "include_threshold_accords"},
	} {
		assertExtToolProps(t, tool, keys...)
	}
	resolveProps, _ := assertExtToolProps(t, "nex_accord_resolve").InputSchema["properties"].(map[string]any)
	if _, present := resolveProps["anchor_epoch"]; present {
		t.Fatal("nex_accord_resolve must not expose unimplemented anchor_epoch parameter")
	}

	h, coordConv := newMCPExtHarness(t, true, nil), "conv-v3mcp-coord"
	sid := h.mustText(t, coordConv, "nex_swarm_init", map[string]any{
		"title": "MCP V3 Swarm", "goal_purpose": "Verify v3 MCP tool parameters end-to-end",
		"goal_store_mode": "sharded", "shard_count": 8, "protocol_version": 3, "consensus_mode": "bft",
		"threshold_t": 2, "threshold_n": 3, "authority_members": []string{"coordinator", "a1", "a2", "a3"},
	}, "Nexum v3.1.0", "goal_store=`sharded`").StructuredContent.(*swarm.SwarmSnapshot).SwarmID

	convs := h.spawnMap(t, coordConv, sid,
		map[string]any{"name": "w1", "role": "worker", "model": "flash-next", "brief": "Worker"},
		map[string]any{"name": "v1", "role": "verifier", "model": "opus-high", "brief": "Verifier"},
		map[string]any{"name": "a1", "role": "operator", "model": "flash-next", "brief": "Auth 1"},
		map[string]any{"name": "a2", "role": "operator", "model": "flash-next", "brief": "Auth 2"},
		map[string]any{"name": "a3", "role": "operator", "model": "flash-next", "brief": "Auth 3"},
	)
	w1Conv, v1Conv, a1Conv, a2Conv := convs["w1"], convs["v1"], convs["a1"], convs["a2"]

	h.callAll(t, sid,
		mcpStep{coordConv, "nex_task_create", map[string]any{"name": "t_mcp_v3", "purpose": "Streaming work + graded review", "witnesses": []string{"v1"}, "dissent_policy": "block"}},
		mcpStep{coordConv, "nex_task_claim", map[string]any{"task_name": "t_mcp_v3", "assignee": "w1", "witness": "v1"}},
	)
	h.mustText(t, w1Conv, "nex_work_report", map[string]any{
		"swarm_id": sid, "task_name": "t_mcp_v3", "content": "Streaming report payload", "summary": "V3 MCP report",
		"protocol_version": 3, "causal_stage_id": "stage-mcp-v3", "streaming_seal_signed": true,
		"streaming_final_summary": "Sealed via MCP",
		"streaming_checkpoints":   []map[string]any{{"content": "part-1", "summary": "chunk 1"}, {"content": "part-2", "summary": "chunk 2"}},
		"speculative_group":       "grp-mcp", "speculative_attempt_id": "att-1", "speculative_winner": true,
	}, "streaming chunks=2", "protocol=v3")
	h.mustText(t, v1Conv, "nex_witness_review", map[string]any{
		"swarm_id": sid, "task_name": "t_mcp_v3", "dissent": false, "assessment": "Graded review verified",
		"protocol_version": 3, "review_severity": "advisory", "review_score": 0.96,
	}, "severity=advisory")
	h.callAll(t, sid,
		mcpStep{coordConv, "nex_task_resolve", map[string]any{"task_name": "t_mcp_v3", "outcome": "accept", "reason": "Accepted"}},
		mcpStep{coordConv, "nex_accord_open", map[string]any{
			"gate_id": "g_mcp_thresh", "purpose": "Test v3 MCP threshold + freeze_proposals + contribute_partial",
			"privacy": "threshold_paillier", "allow_proposals": true, "require_proposal_close": true,
			"threshold_enabled": true, "threshold": 2, "threshold_authorities": []string{"a1", "a2", "a3"}, "threshold_bits": 3072,
			"voters": []string{"v1", "a1"}, "evidence_tasks": []string{"t_mcp_v3"}, "options": []map[string]any{{"id": "opt_base", "title": "Base"}},
		}},
		mcpStep{v1Conv, "nex_accord_propose", map[string]any{"gate_id": "g_mcp_thresh", "id": "opt_v3", "title": "V3 Choice"}},
	)
	h.mustText(t, coordConv, "nex_accord_propose", map[string]any{"swarm_id": sid, "gate_id": "g_mcp_thresh", "freeze_proposals": true, "reason": "Freeze options"}, "freeze_commitment=")
	h.callAll(t, sid,
		mcpStep{v1Conv, "nex_accord_vote", map[string]any{"gate_id": "g_mcp_thresh", "option_id": "opt_v3", "rationale": "Select v3"}},
		mcpStep{a1Conv, "nex_accord_vote", map[string]any{"gate_id": "g_mcp_thresh", "option_id": "opt_v3", "rationale": "Select v3"}},
	)
	snapRes := h.mustCall(t, coordConv, "nex_accord_resolve", map[string]any{"swarm_id": sid, "gate_id": "g_mcp_thresh", "prepare_threshold_snapshot": true})
	if _, ok := snapRes.StructuredContent.(nex.TwoPhaseThresholdSnapshot); !ok {
		t.Fatalf("expected TwoPhaseThresholdSnapshot, got %T", snapRes.StructuredContent)
	}
	h.mustCall(t, a1Conv, "nex_accord_resolve", map[string]any{"swarm_id": sid, "gate_id": "g_mcp_thresh", "contribute_partial": true})
	h.mustText(t, a2Conv, "nex_accord_resolve", map[string]any{"swarm_id": sid, "gate_id": "g_mcp_thresh", "contribute_partial": true}, "Auto-resolved winner: `opt_v3`")
	h.mustText(t, coordConv, "nex_swarm_status", map[string]any{"swarm_id": sid}, "goal_store=`sharded`")

	proofRes := h.Exec.Execute(context.Background(), "nex_proof_export", map[string]any{"swarm_id": sid, "include_v3_proofs": true})
	if v3Bundle, ok := proofRes.StructuredContent.(*swarm.V3ProofExportBundle); proofRes.IsError || !ok || !v3Bundle.AllVerified ||
		!v3Bundle.CausalSoDVerified || len(v3Bundle.StreamingWorkReports) != 1 || len(v3Bundle.TwoPhaseThresholdAccords) != 1 {
		t.Fatalf("unexpected V3ProofExportBundle: err=%s ok=%t bundle=%+v", firstText(proofRes), ok, v3Bundle)
	}
}
