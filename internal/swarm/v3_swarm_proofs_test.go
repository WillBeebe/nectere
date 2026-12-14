package swarm

import (
	"context"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

func TestV3SwarmProofs_SelectiveExportAndRestartPersistence(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	coordConv := "conv-v3proofs-coord"
	initSnap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "V3 Detached Proof Assembly Swarm",
		GoalPurpose:       "Verify detached proof assembly, selective export toggles, and authority persistence across restart",
		CoordinatorConvID: coordConv,
		GoalStoreMode:     GoalStoreSharded,
		ShardCount:        4,
		ProtocolVersion:   ProtocolVersionV3,
		ConsensusMode:     "majority",
		AuthorityMembers:  []string{RoleCoordinator, "auth1", "auth2"},
	})
	if err != nil {
		t.Fatalf("InitSwarm(v3): %v", err)
	}
	sid := initSnap.SwarmID
	if !mgr.HasV3Artifacts(sid) {
		t.Fatal("expected HasV3Artifacts=true for v3 sharded majority swarm")
	}

	if _, err := mgr.SpawnMembersMixed(ctx, SpawnMembersMixedRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Members: []SpawnMemberRequest{
			{Name: "w1", Role: RoleWorker, Model: "flash-next", Brief: "Worker 1", StartParked: true},
			{Name: "v1", Role: RoleVerifier, Model: "opus-high", Brief: "Verifier 1", StartParked: true},
			{Name: "auth1", Role: RoleOperator, Model: "flash-next", Brief: "Authority 1", StartParked: true},
			{Name: "auth2", Role: RoleOperator, Model: "flash-next", Brief: "Authority 2", StartParked: true},
		},
	}); err != nil {
		t.Fatalf("SpawnMembersMixed: %v", err)
	}

	curSnap, ok := mgr.GetSwarm(sid)
	if !ok {
		t.Fatalf("GetSwarm(%s) missing", sid)
	}
	w1Conv := curSnap.Members["w1"].ConversationID
	v1Conv := curSnap.Members["v1"].ConversationID

	if _, err := mgr.CreateTasksBatch(sid, coordConv, []CreateTaskRequest{
		{
			Name:               "t_proof_stream",
			Purpose:            "Produce sealed streaming deliverable",
			AcceptanceCriteria: "Streaming and epoch proofs verify offline",
			Witnesses:          []string{"v1"},
			DissentPolicy:      "block",
		},
	}); err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		TaskName:     "t_proof_stream",
		Assignee:     "w1",
		Witnesses:    []string{"v1"},
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID:               sid,
		CallerConvID:          w1Conv,
		TaskName:              "t_proof_stream",
		Content:               "# Proof Deliverable",
		Summary:               "Sealed streaming work",
		ProtocolVersion:       ProtocolVersionV3,
		CausalStageID:         "stage-proof-stream",
		StreamingSealSigned:   true,
		StreamingFinalSummary: "Final streaming seal",
		StreamingCheckpoints: []ReportStreamingChunkInput{
			{Content: "part-1", Summary: "Step 1"},
			{Content: "part-2", Summary: "Step 2"},
		},
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID:         sid,
		CallerConvID:    v1Conv,
		TaskName:        "t_proof_stream",
		Dissent:         false,
		Assessment:      "Verified streaming checkpoints",
		ProtocolVersion: ProtocolVersionV3,
		ReviewSeverity:  nex.SeverityAdvisory,
		ReviewScore:     0.95,
	}); err != nil {
		t.Fatalf("WitnessReview: %v", err)
	}
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		TaskName:     "t_proof_stream",
		Outcome:      "accept",
		Reason:       "Verified",
	}); err != nil {
		t.Fatalf("ResolveTask: %v", err)
	}

	authMembers := []string{RoleCoordinator, "auth1", "auth2"}
	authSt, err := mgr.SwarmAuthorityClusterStatus(sid, false)
	if err != nil {
		t.Fatalf("SwarmAuthorityClusterStatus: %v", err)
	}
	signers := v3E2ESignersForSwarm(t, mgr, sid, authSt, authMembers)
	if _, err := mgr.AnchorSwarmStreamingWorkReport(sid, "", "t_proof_stream", signers); err != nil {
		t.Fatalf("AnchorSwarmStreamingWorkReport: %v", err)
	}

	// Selective export: request ONLY streaming reports, leaving CausalSoD and EpochChain omitted.
	streamOnly, err := mgr.ExportSwarmProofsWithV3(V3ExportProofsRequest{
		ExportProofsRequest:     ExportProofsRequest{SwarmID: sid},
		IncludeStreamingReports: true,
	})
	if err != nil {
		t.Fatalf("ExportSwarmProofsWithV3(streaming only): %v", err)
	}
	if !streamOnly.AllVerified || len(streamOnly.StreamingWorkReports) != 1 || streamOnly.CausalSoDBundle != nil || len(streamOnly.EpochCommits) != 0 {
		t.Fatalf("unexpected selective streaming-only export: all=%t stream=%d sod=%v commits=%d",
			streamOnly.AllVerified, len(streamOnly.StreamingWorkReports), streamOnly.CausalSoDBundle != nil, len(streamOnly.EpochCommits))
	}

	// Full export includes streaming, CausalSoD, ProtocolV3 transcript, and anchored EpochChain.
	fullExp, err := mgr.ExportSwarmProofsWithV3(V3ExportProofsRequest{
		ExportProofsRequest: ExportProofsRequest{SwarmID: sid},
		IncludeV3Proofs:     true,
	})
	if err != nil {
		t.Fatalf("ExportSwarmProofsWithV3(full): %v", err)
	}
	if !fullExp.AllVerified || !fullExp.CausalSoDVerified || !fullExp.EpochChainVerified ||
		len(fullExp.StreamingWorkReports) != 1 || len(fullExp.ProtocolV3Transcripts) != 1 || len(fullExp.EpochCommits) != 1 {
		t.Fatalf("unexpected full v3 export: %+v", fullExp)
	}

	// Restart recovery: verify authority persistence and detached proof report survive reopen.
	mgr.Close()
	mgr2, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager(reopen): %v", err)
	}
	defer mgr2.Close()

	rep, err := mgr2.VerifySwarmWithV3(sid, true, false)
	if err != nil {
		t.Fatalf("VerifySwarmWithV3 after restart: %v", err)
	}
	if !rep.AllVerified || !rep.CausalSoDVerified || !rep.EpochChainVerified || rep.EpochHeight != 1 {
		t.Fatalf("unexpected VerifySwarmWithV3 after restart: %+v", rep)
	}
}
