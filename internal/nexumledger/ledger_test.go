package nexumledger

import (
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestRunLedger_HandoffsAndAccordGate(t *testing.T) {
	dir := t.TempDir()
	key, err := LoadOrCreateVaultKey(filepath.Join(dir, "vault.key"))
	if err != nil {
		t.Fatalf("LoadOrCreateVaultKey failed: %v", err)
	}
	ledger, err := OpenRunLedger(dir, "run-test-1", "Test multi-agent DAG", "No mutations", "Verify handoffs", key)
	if err != nil {
		t.Fatalf("OpenRunLedger failed: %v", err)
	}

	// Wave 1: swarm_research accepted
	a1, err := ledger.RegisterAndClaimTask("swarm_research", "Gather primary sources", "Cite sources", nil, nil, 0)
	if err != nil {
		t.Fatalf("RegisterAndClaimTask swarm_research failed: %v", err)
	}
	briefText := "## Executive Summary\nVerified findings from primary sources."
	fin1, err := ledger.CompleteAttempt(a1, nex.TaskAccepted, briefText, "All acceptance criteria satisfied", nil)
	if err != nil {
		t.Fatalf("CompleteAttempt swarm_research failed: %v", err)
	}

	// Verify offline TaskHandoff before passing downstream
	in1, err := VerifyUpstreamInput(*fin1, "swarm_research", briefText)
	if err != nil {
		t.Fatalf("VerifyUpstreamInput failed: %v", err)
	}

	// Wave 2: two parallel reviewers pinned cryptographically to Wave 1's SHA-256 digest
	dep1 := []PinnedDep{{
		Input:      "swarm_research",
		TaskID:     fin1.TaskID,
		ProtocolID: fin1.ProtocolID,
		Head:       fin1.Head,
		Slot:       fin1.Slot,
		Digest:     fin1.Digest,
		Outcome:    nex.TaskAccepted,
	}}
	rev1, err := ledger.RegisterAndClaimTask("hydrogen_review", "Hydrogen audit", "Emit vote", dep1, nil, 0)
	if err != nil {
		t.Fatalf("RegisterAndClaimTask hydrogen_review failed: %v", err)
	}
	if _, err := ledger.CompleteAttempt(rev1, nex.TaskAccepted, "ACCORD_VOTE: approve\nSolid evidence.", "Passed", []nex.NamedArtifact{in1}); err != nil {
		t.Fatalf("CompleteAttempt hydrogen_review failed: %v", err)
	}
	rev2, err := ledger.RegisterAndClaimTask("opus_review", "Opus audit", "Emit vote", dep1, nil, 0)
	if err != nil {
		t.Fatalf("RegisterAndClaimTask opus_review failed: %v", err)
	}
	if _, err := ledger.CompleteAttempt(rev2, nex.TaskAccepted, "ACCORD_VOTE: approve\nConfirmed.", "Passed", []nex.NamedArtifact{in1}); err != nil {
		t.Fatalf("CompleteAttempt opus_review failed: %v", err)
	}

	// Resolve Nexum AccordGate over both reviewers
	gateRes, err := ledger.ResolveAccordGate(schema.GateSpec{
		ID:        "review_accord",
		Purpose:   "Cross-family sign-off",
		Voters:    []string{"hydrogen_review", "opus_review"},
		Options:   []string{"approve", "revise"},
		AllowVeto: true,
		Quorum:    2,
	}, []AccordVote{
		{VoterNodeID: "hydrogen_review", OptionID: "approve", Rationale: "Evidence verified"},
		{VoterNodeID: "opus_review", OptionID: "approve", Rationale: "No critical gaps"},
	})
	if err != nil {
		t.Fatalf("ResolveAccordGate failed: %v", err)
	}
	if gateRes.Phase != nex.AccordPhaseDecided || gateRes.WinningOptionID != "approve" {
		t.Fatalf("expected decided/approve, got phase=%s winning=%s", gateRes.Phase, gateRes.WinningOptionID)
	}

	// Wave 3: task gated on AccordGate=approve should claim cleanly
	a3, err := ledger.RegisterAndClaimTask(
		"final_synthesis",
		"Synthesize final brief",
		"Answer-first memo",
		dep1,
		[]nex.TaskGateDependency{{GateID: "review_accord", RequiredPhase: nex.AccordPhaseDecided, OptionID: "approve"}},
		0,
	)
	if err != nil {
		t.Fatalf("RegisterAndClaimTask gated final_synthesis failed: %v", err)
	}
	if _, err := ledger.CompleteAttempt(a3, nex.TaskAccepted, "# Final Memo\nApproved.", "Delivered", []nex.NamedArtifact{in1}); err != nil {
		t.Fatalf("CompleteAttempt final_synthesis failed: %v", err)
	}

	// Incomplete closeout test (honest budget exhaustion preserving partial artifact)
	incTask, err := ledger.RegisterAndClaimTask("partial_node", "Partial work", "Full report", nil, nil, 0)
	if err != nil {
		t.Fatalf("RegisterAndClaimTask partial_node failed: %v", err)
	}
	incFin, err := ledger.CompleteAttempt(incTask, nex.TaskIncomplete, "Partial findings gathered.", "Hit max coordinator turns", nil)
	if err != nil {
		t.Fatalf("CompleteAttempt incomplete failed: %v", err)
	}
	if incFin.Outcome != nex.TaskIncomplete || incFin.Slot != "output" {
		t.Fatalf("expected incomplete/output, got %+v", incFin)
	}

	// Rejected closeout test (witness rejects attempt and seals partial failure artifact)
	rejTask, err := ledger.RegisterAndClaimTask("rejected_node", "Risky work", "Must pass verification", nil, nil, 0)
	if err != nil {
		t.Fatalf("RegisterAndClaimTask rejected_node failed: %v", err)
	}
	rejFin, err := ledger.CompleteAttempt(rejTask, nex.TaskRejected, "Failed verification output.", "Missing primary evidence", nil)
	if err != nil {
		t.Fatalf("CompleteAttempt rejected failed: %v", err)
	}
	if rejFin.Outcome != nex.TaskRejected || rejFin.Slot != "partial" {
		t.Fatalf("expected rejected/partial, got %+v", rejFin)
	}
}

func TestRunLedger_TransactEfficiencyAndBlockingVeto(t *testing.T) {
	dir := t.TempDir()
	key, err := LoadOrCreateVaultKey(filepath.Join(dir, "vault.key"))
	if err != nil {
		t.Fatalf("LoadOrCreateVaultKey: %v", err)
	}
	ledger, err := OpenRunLedger(dir, "run-tx-stats", "Verify Transact efficiency", "Atomic commits", "Verify stats", key)
	if err != nil {
		t.Fatalf("OpenRunLedger: %v", err)
	}

	// RegisterAndClaimTask should create protocol (1 write) + 1 atomic Transact for 3x admit + commit (= 2 writes total, NOT 5!).
	beforeProto := ledger.attempts.Stats()
	a1, err := ledger.RegisterAndClaimTask("node_tx_1", "Node 1", "Pass", nil, nil, 0)
	if err != nil {
		t.Fatalf("RegisterAndClaimTask: %v", err)
	}
	afterClaim := ledger.attempts.Stats()
	if claimWrites := afterClaim.CheckpointWrites - beforeProto.CheckpointWrites; claimWrites != 2 {
		t.Fatalf("expected RegisterAndClaimTask to perform 2 protocol writes (Create + 1 Transact), got %d", claimWrites)
	}

	// CompleteAttempt(TaskAccepted) should perform 1 atomic Transact write for report+review+resolve+return (NOT 4 writes!).
	if _, err := ledger.CompleteAttempt(a1, nex.TaskAccepted, "Node 1 output", "Verified", nil); err != nil {
		t.Fatalf("CompleteAttempt(accepted): %v", err)
	}
	afterComplete := ledger.attempts.Stats()
	if completeWrites := afterComplete.CheckpointWrites - afterClaim.CheckpointWrites; completeWrites != 1 {
		t.Fatalf("expected CompleteAttempt(accepted) to perform 1 atomic Transact write, got %d", completeWrites)
	}

	// Add second reviewer node so we can test ResolveAccordGate with Transact + blocking veto.
	a2, err := ledger.RegisterAndClaimTask("node_tx_2", "Node 2", "Pass", nil, nil, 0)
	if err != nil {
		t.Fatalf("RegisterAndClaimTask(2): %v", err)
	}
	if _, err := ledger.CompleteAttempt(a2, nex.TaskAccepted, "Node 2 output", "Verified", nil); err != nil {
		t.Fatalf("CompleteAttempt(2): %v", err)
	}

	beforeAcc := ledger.accords.Stats()
	gateRes, err := ledger.ResolveAccordGate(schema.GateSpec{
		ID:        "veto_gate",
		Purpose:   "Test Transact AccordGate with blocking veto",
		Voters:    []string{"node_tx_1", "node_tx_2"},
		Options:   []string{"ship", "revise"},
		AllowVeto: true,
		Quorum:    2,
	}, []AccordVote{
		{VoterNodeID: "node_tx_1", OptionID: "revise", VetoOption: "ship", Rationale: "Evidence blocks ship"},
		{VoterNodeID: "node_tx_2", OptionID: "revise", Rationale: "Agree revise"},
	})
	if err != nil {
		t.Fatalf("ResolveAccordGate: %v", err)
	}
	if gateRes.Phase != nex.AccordPhaseDecided || gateRes.WinningOptionID != "revise" {
		t.Fatalf("expected decided/revise, got phase=%s winner=%s", gateRes.Phase, gateRes.WinningOptionID)
	}
	afterAcc := ledger.accords.Stats()
	// Create (1) + batch attest+vote+veto Transact (1) + resolve Transact (1) = 3 writes total (NOT 7+!).
	if accWrites := afterAcc.CheckpointWrites - beforeAcc.CheckpointWrites; accWrites != 3 {
		t.Fatalf("expected ResolveAccordGate to perform 3 accord writes (Create + 2 Transact), got %d", accWrites)
	}
}
