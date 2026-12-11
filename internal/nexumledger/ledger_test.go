package nexumledger

import (
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nexum/v3/nex"
)

func nlReq(t *testing.T, ok bool, msg string, args ...any) {
	t.Helper()
	if !ok {
		t.Fatalf(msg, args...)
	}
}

func openTestLedger(t *testing.T, runID string, opts ...RunLedgerOptions) (*RunLedger, []byte, string) {
	t.Helper()
	dir := t.TempDir()
	key, err := LoadOrCreateVaultKey(filepath.Join(dir, "vault.key"))
	nlReq(t, err == nil, "LoadOrCreateVaultKey: %v", err)
	var ledger *RunLedger
	if len(opts) > 0 {
		ledger, err = OpenRunLedgerWithOptions(dir, runID, "Sharded v3 ledger", "Constraints", "Policy", key, opts[0])
	} else {
		ledger, err = OpenRunLedger(dir, runID, "Test multi-agent DAG", "No mutations", "Verify handoffs", key)
	}
	nlReq(t, err == nil, "OpenRunLedger(%s): %v", runID, err)
	return ledger, key, dir
}

func pinnedDep(input string, fin *FinalizedNode) []PinnedDep {
	return []PinnedDep{{
		Input: input, TaskID: fin.TaskID, ProtocolID: fin.ProtocolID,
		Head: fin.Head, Slot: fin.Slot, Digest: fin.Digest, Outcome: nex.TaskAccepted,
	}}
}

func TestRunLedger_HandoffsAndAccordGate(t *testing.T) {
	ledger, _, _ := openTestLedger(t, "run-test-1")
	a1, err := ledger.RegisterAndClaimTask("swarm_research", "Gather primary sources", "Cite sources", nil, nil, 0)
	nlReq(t, err == nil, "claim swarm_research: %v", err)
	briefText := "## Executive Summary\nVerified findings from primary sources."
	fin1, err := ledger.CompleteAttempt(a1, nex.TaskAccepted, briefText, "All acceptance criteria satisfied", nil)
	nlReq(t, err == nil, "complete swarm_research: %v", err)
	in1, err := VerifyUpstreamInput(*fin1, "swarm_research", briefText)
	nlReq(t, err == nil, "VerifyUpstreamInput: %v", err)

	dep1 := pinnedDep("swarm_research", fin1)
	for _, id := range []string{"hydrogen_review", "opus_review"} {
		rev, err := ledger.RegisterAndClaimTask(id, id, "Emit vote", dep1, nil, 0)
		nlReq(t, err == nil, "claim %s: %v", id, err)
		_, err = ledger.CompleteAttempt(rev, nex.TaskAccepted, "ACCORD_VOTE: approve\nVerified.", "Passed", []nex.NamedArtifact{in1})
		nlReq(t, err == nil, "complete %s: %v", id, err)
	}

	gateRes, err := ledger.ResolveAccordGate(schema.GateSpec{
		ID: "review_accord", Purpose: "Cross-family sign-off", Voters: []string{"hydrogen_review", "opus_review"},
		Options: []string{"approve", "revise"}, AllowVeto: true, Quorum: 2,
	}, []AccordVote{
		{VoterNodeID: "hydrogen_review", OptionID: "approve", Rationale: "Evidence verified"},
		{VoterNodeID: "opus_review", OptionID: "approve", Rationale: "No critical gaps"},
	})
	nlReq(t, err == nil && gateRes.Phase == nex.AccordPhaseDecided && gateRes.WinningOptionID == "approve", "gateRes=%+v err=%v", gateRes, err)

	a3, err := ledger.RegisterAndClaimTask("final_synthesis", "Synthesize", "Memo", dep1,
		[]nex.TaskGateDependency{{GateID: "review_accord", RequiredPhase: nex.AccordPhaseDecided, OptionID: "approve"}}, 0)
	nlReq(t, err == nil, "claim final_synthesis: %v", err)
	_, err = ledger.CompleteAttempt(a3, nex.TaskAccepted, "# Final Memo\nApproved.", "Delivered", []nex.NamedArtifact{in1})
	nlReq(t, err == nil, "complete final_synthesis: %v", err)

	for _, tc := range []struct {
		id       string
		outcome  nex.TaskOutcome
		wantSlot string
	}{
		{"partial_node", nex.TaskIncomplete, "output"},
		{"rejected_node", nex.TaskRejected, "partial"},
	} {
		tk, err := ledger.RegisterAndClaimTask(tc.id, tc.id, "Criteria", nil, nil, 0)
		nlReq(t, err == nil, "claim %s: %v", tc.id, err)
		fin, err := ledger.CompleteAttempt(tk, tc.outcome, "output", "reason", nil)
		nlReq(t, err == nil && fin.Outcome == tc.outcome && fin.Slot == tc.wantSlot, "%s fin=%+v err=%v", tc.id, fin, err)
	}
}

func TestRunLedger_TransactEfficiencyAndBlockingVeto(t *testing.T) {
	ledger, _, _ := openTestLedger(t, "run-tx-stats")
	beforeProto := ledger.attempts.Stats()
	a1, err := ledger.RegisterAndClaimTask("node_tx_1", "Node 1", "Pass", nil, nil, 0)
	nlReq(t, err == nil, "claim 1: %v", err)
	afterClaim := ledger.attempts.Stats()
	nlReq(t, afterClaim.CheckpointWrites-beforeProto.CheckpointWrites == 2, "claimWrites=%d, want 2", afterClaim.CheckpointWrites-beforeProto.CheckpointWrites)

	_, err = ledger.CompleteAttempt(a1, nex.TaskAccepted, "Node 1 output", "Verified", nil)
	nlReq(t, err == nil, "complete 1: %v", err)
	afterComplete := ledger.attempts.Stats()
	nlReq(t, afterComplete.CheckpointWrites-afterClaim.CheckpointWrites == 1, "completeWrites=%d, want 1", afterComplete.CheckpointWrites-afterClaim.CheckpointWrites)

	a2, err := ledger.RegisterAndClaimTask("node_tx_2", "Node 2", "Pass", nil, nil, 0)
	nlReq(t, err == nil, "claim 2: %v", err)
	_, err = ledger.CompleteAttempt(a2, nex.TaskAccepted, "Node 2 output", "Verified", nil)
	nlReq(t, err == nil, "complete 2: %v", err)

	beforeAcc := ledger.accords.Stats()
	gateRes, err := ledger.ResolveAccordGate(schema.GateSpec{
		ID: "veto_gate", Purpose: "Veto test", Voters: []string{"node_tx_1", "node_tx_2"},
		Options: []string{"ship", "revise"}, AllowVeto: true, Quorum: 2,
	}, []AccordVote{
		{VoterNodeID: "node_tx_1", OptionID: "revise", VetoOption: "ship", Rationale: "Evidence blocks ship"},
		{VoterNodeID: "node_tx_2", OptionID: "revise", Rationale: "Agree revise"},
	})
	nlReq(t, err == nil && gateRes.Phase == nex.AccordPhaseDecided && gateRes.WinningOptionID == "revise", "veto gate=%+v err=%v", gateRes, err)
	accWrites := ledger.accords.Stats().CheckpointWrites - beforeAcc.CheckpointWrites
	nlReq(t, accWrites == 3, "accWrites=%d, want 3", accWrites)
}
