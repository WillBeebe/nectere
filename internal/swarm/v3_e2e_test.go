package swarm

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

func v3E2ESignersForSwarm(t *testing.T, mgr *Manager, sid string, st *V3AuthorityClusterStatus, members []string) map[string]ed25519.PrivateKey {
	t.Helper()
	ls, err := mgr.getLiveShallow(sid)
	if err != nil {
		t.Fatalf("getLiveShallow(%s): %v", sid, err)
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()

	pubs := make([]nex.Public, 0, len(members))
	all := make(map[string]ed25519.PrivateKey, len(members))
	for _, mn := range members {
		id, pub, ok, err := ls.memberVaultLocked(mn).Identity(mn)
		if err != nil || !ok {
			t.Fatalf("missing vaulted identity for @%s: ok=%v err=%v", mn, ok, err)
		}
		pubs = append(pubs, pub)
		all[pub.ID()] = id.Signing
	}
	return pickV3SignersWithLeader(st, pubs, all, st.QuorumSize)
}

func TestV3E2E_FullStack_ShardedStreamingCausalThresholdBFTAndOfflineVerify(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	coordConv := "conv-v3e2e-coord"
	ctx := context.Background()

	// 1. Initialize swarm with ShardedGoalStore, ProtocolVersionV3, HotStuff BFT consensus, and (2,3) Threshold params.
	initSnap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "V3 Full Stack Swarm",
		GoalPurpose:       "Exercise ShardedGoalStore, StreamingWorkReport, CausalSoDGraph, TwoPhaseSealed (2,3) Threshold Paillier, HotStuff BFT EpochCommit, and offline verification",
		CoordinatorConvID: coordConv,
		GoalStoreMode:     GoalStoreSharded,
		ShardCount:        16,
		ProtocolVersion:   ProtocolVersionV3,
		ConsensusMode:     "bft",
		ThresholdT:        2,
		ThresholdN:        3,
		AuthorityMembers:  []string{RoleCoordinator, "auth1", "auth2", "auth3"},
	})
	if err != nil {
		t.Fatalf("InitSwarm(v3): %v", err)
	}
	sid := initSnap.SwarmID
	if initSnap.GoalStoreMode != GoalStoreSharded || initSnap.ProtocolVersion != ProtocolVersionV3 ||
		initSnap.ConsensusMode != ConsensusModeBFT || initSnap.ThresholdT != 2 || initSnap.ThresholdN != 3 {
		t.Fatalf("unexpected v3 snapshot metadata: %+v", initSnap)
	}

	// Verify ListSwarmSummaries surfaces v3 fields cleanly.
	summaries := mgr.ListSwarmSummaries()
	if len(summaries) != 1 || summaries[0].GoalStoreMode != GoalStoreSharded || summaries[0].ConsensusMode != ConsensusModeBFT || summaries[0].ProtocolVersion != ProtocolVersionV3 {
		t.Fatalf("unexpected ListSwarmSummaries v3 metadata: %+v", summaries)
	}

	// 2. Spawn worker, two cross-family verifiers, and three independent threshold/BFT authorities.
	if _, err := mgr.SpawnMembersMixed(ctx, SpawnMembersMixedRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Members: []SpawnMemberRequest{
			{Name: "w1", Role: RoleWorker, Model: "flash-next", Brief: "Worker 1", StartParked: true},
			{Name: "v1", Role: RoleVerifier, Model: "opus-high", Brief: "Verifier 1", StartParked: true},
			{Name: "v2", Role: RoleVerifier, Model: "flash-next", Brief: "Verifier 2", StartParked: true},
			{Name: "auth1", Role: RoleOperator, Model: "flash-next", Brief: "Authority 1", StartParked: true},
			{Name: "auth2", Role: RoleOperator, Model: "flash-next", Brief: "Authority 2", StartParked: true},
			{Name: "auth3", Role: RoleOperator, Model: "flash-next", Brief: "Authority 3", StartParked: true},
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
	v2Conv := curSnap.Members["v2"].ConversationID
	auth1Conv := curSnap.Members["auth1"].ConversationID
	auth2Conv := curSnap.Members["auth2"].ConversationID

	// Verify HotStuff BFT AuthorityCluster auto-initialized once all listed AuthorityMembers finished spawning.
	authSt, err := mgr.SwarmAuthorityClusterStatus(sid, false)
	if err != nil {
		t.Fatalf("SwarmAuthorityClusterStatus: %v", err)
	}
	if authSt.Mode != nex.QuorumBFT || authSt.AuthorityCount != 4 || authSt.QuorumSize != 3 || !authSt.Persistent {
		t.Fatalf("unexpected BFT authority cluster status: %+v", authSt)
	}

	// 3. Create initial streaming build task (anchored in both GoalStore and ShardedGoalStore).
	if _, err := mgr.CreateTasksBatch(sid, coordConv, []CreateTaskRequest{
		{
			Name:               "t_stream_build",
			Purpose:            "Execute streaming deliverable under v3",
			AcceptanceCriteria: "Sealed streaming report verified offline",
			Witnesses:          []string{"v1"},
			DissentPolicy:      "block",
		},
	}); err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}

	stats, err := mgr.SwarmStoreStats(sid)
	if err != nil {
		t.Fatalf("SwarmStoreStats: %v", err)
	}
	if stats.GoalStoreMode != GoalStoreSharded || stats.ShardCount != 16 || stats.ShardedTasks != 1 || stats.Sharded == nil || !stats.Sharded.Enabled {
		t.Fatalf("expected sharded stats (16 shards, 1 task), got %+v", stats)
	}

	// 4. Claim & ReportWork with hash-chained StreamingCheckpoints + ProtocolV3 CausalStageID + SpeculativeGroup.
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		TaskName:     "t_stream_build",
		Assignee:     "w1",
		Witnesses:    []string{"v1"},
	}); err != nil {
		t.Fatalf("ClaimTask(t_stream_build): %v", err)
	}

	repTask, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID:               sid,
		CallerConvID:          w1Conv,
		TaskName:              "t_stream_build",
		Content:               "# Streaming Deliverable\n\nAll sharded and BFT invariants verified.",
		Summary:               "Completed v3 streaming build",
		ProtocolVersion:       ProtocolVersionV3,
		CausalStageID:         "stage-stream-build",
		SpeculativeGroup:      "hedge-build",
		SpeculativeAttemptID:  "attempt-1",
		SpeculativeWinner:     true,
		StreamingSealSigned:   true,
		StreamingFinalSummary: "Final sealed v3 checkpoint",
		StreamingCheckpoints: []ReportStreamingChunkInput{
			{Content: "chunk-1: compile + race instrumentation", Summary: "Compile step"},
			{Content: "chunk-2: sharded store smoke checks", Summary: "Sharded checks"},
			{Content: "chunk-3: finalized deliverable payload", Summary: "Final payload"},
		},
	})
	if err != nil {
		t.Fatalf("ReportWork(streaming): %v", err)
	}
	if repTask.ProtocolVersion != ProtocolVersionV3 || repTask.StreamingChunks != 3 ||
		repTask.StreamingRootDigest == "" || repTask.CausalStageID != "stage-stream-build" ||
		!repTask.SpeculativeWinner {
		t.Fatalf("unexpected streaming TaskRecord metadata: %+v", repTask)
	}
	if _, hasStreamArt := repTask.Artifacts["streaming_report"]; !hasStreamArt {
		t.Fatalf("expected streaming_report artifact ref on TaskRecord, got %+v", repTask.Artifacts)
	}

	// 5. Graded Review validation + fail-closed checks + signed ProtocolV3 WitnessReview.
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID:         sid,
		CallerConvID:    w1Conv,
		TaskName:        "t_stream_build",
		Dissent:         false,
		Assessment:      "Self review attempt",
		ProtocolVersion: ProtocolVersionV3,
	}); err == nil {
		t.Fatal("expected CausalSoD / independence error for worker self-review")
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID:         sid,
		CallerConvID:    v1Conv,
		TaskName:        "t_stream_build",
		Dissent:         false,
		Assessment:      "Contradictory blocking approve",
		ProtocolVersion: ProtocolVersionV3,
		ReviewSeverity:  nex.SeverityBlocking,
	}); err == nil {
		t.Fatal("expected blocking severity with dissent=false to fail closed")
	}

	revTask, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID:         sid,
		CallerConvID:    v1Conv,
		TaskName:        "t_stream_build",
		Dissent:         false,
		Assessment:      "Independently verified all 3 hash-chained streaming chunks.",
		ProtocolVersion: ProtocolVersionV3,
		ReviewSeverity:  nex.SeverityAdvisory,
		ReviewScore:     0.97,
	})
	if err != nil {
		t.Fatalf("WitnessReview(v3): %v", err)
	}
	if len(revTask.Reviews) != 1 || revTask.Reviews[0].ReviewSeverity != nex.SeverityAdvisory ||
		revTask.Reviews[0].ReviewScore != 0.97 || len(revTask.Reviews[0].ChallengeDigest) != 64 {
		t.Fatalf("unexpected v3 ReviewRecord metadata: %+v", revTask.Reviews)
	}

	// Finalize task -> mirrors completion into ShardedGoalStore.
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		TaskName:     "t_stream_build",
		Outcome:      "accept",
		Reason:       "Streaming work verified",
	}); err != nil {
		t.Fatalf("ResolveTask(t_stream_build): %v", err)
	}
	statsAfterAccept, err := mgr.SwarmStoreStats(sid)
	if err != nil {
		t.Fatalf("SwarmStoreStats(after accept): %v", err)
	}
	if statsAfterAccept.Sharded == nil || statsAfterAccept.Sharded.CompletedTasks < 1 {
		t.Fatalf("expected ShardedGoalStore CompletedTasks >= 1, got %+v", statsAfterAccept.Sharded)
	}

	// 6. Anchor StreamingWorkReport and ProtocolV3Transcript into HotStuff BFT AuthorityCluster.
	bftMembers := []string{RoleCoordinator, "auth1", "auth2", "auth3"}
	authSt, err = mgr.SwarmAuthorityClusterStatus(sid, false)
	if err != nil {
		t.Fatalf("SwarmAuthorityClusterStatus: %v", err)
	}
	signers := v3E2ESignersForSwarm(t, mgr, sid, authSt, bftMembers)
	if cp1, err := mgr.AnchorSwarmStreamingWorkReport(sid, "", "t_stream_build", signers); err != nil {
		t.Fatalf("AnchorSwarmStreamingWorkReport: %v", err)
	} else if cp1.Commit.Height != 1 {
		t.Fatalf("expected epoch height 1 after first BFT anchor, got %d", cp1.Commit.Height)
	}

	authSt, _ = mgr.SwarmAuthorityClusterStatus(sid, false)
	signers = v3E2ESignersForSwarm(t, mgr, sid, authSt, bftMembers)
	if cp2, err := mgr.AnchorSwarmProtocolV3Transcript(sid, "", "t_stream_build", signers); err != nil {
		t.Fatalf("AnchorSwarmProtocolV3Transcript: %v", err)
	} else if cp2.Commit.Height != 2 {
		t.Fatalf("expected epoch height 2 after ProtocolV3 anchor, got %d", cp2.Commit.Height)
	}

	if testing.Short() {
		t.Log("Live crypto suite covers threshold voting and proof export")
		return
	}

	// 7. Open TwoPhaseSealedAccord with (2,3)-Threshold Paillier DKG + dynamic proposals + proposal freeze.
	openedAccord := openTestThresholdAccordShared(t, mgr, OpenAccordRequest{
		SwarmID:              sid,
		CallerConvID:         coordConv,
		GateID:               "g_threshold_ship",
		Purpose:              "Authorize Nexum v3.0.0 shipping decision under (2,3) Threshold Paillier",
		Privacy:              BallotPrivacyThresholdPaillier,
		AllowProposals:       true,
		RequireProposalClose: true,
		ThresholdEnabled:     true,
		Threshold:            2,
		ThresholdAuthorities: []string{"auth1", "auth2", "auth3"},
		ThresholdBits:        3072,
		Voters:               []string{"v1", "v2", "auth1"},
		EvidenceTasks:        []string{"t_stream_build"},
		Options: []AccordOptionSpec{
			{ID: "hold", Title: "Hold release", Disposition: "hold"},
		},
	}, []string{"auth1", "auth2", "auth3"})
	if openedAccord.ThresholdT != 2 || openedAccord.ThresholdN != 3 {
		t.Fatalf("expected ThresholdT=2 ThresholdN=3, got %+v", openedAccord)
	}

	// Create gated downstream task bound to g_threshold_ship -> stays in waiting_gate until Accord decides.
	gatedTask, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "t_gated_ship",
		Purpose:      "Gated finalization behind (2,3) threshold Accord",
		Witnesses:    []string{"v2"},
		GateDependencies: []TaskGateDepSpec{
			{GateID: "g_threshold_ship", RequiredPhase: nex.AccordPhaseDecided, OptionID: "ship_v3"},
		},
	})
	if err != nil {
		t.Fatalf("CreateTask(t_gated_ship): %v", err)
	}
	if gatedTask.Status != TaskStatusWaitingGate {
		t.Fatalf("expected t_gated_ship in waiting_gate before Accord decision, got %s", gatedTask.Status)
	}

	// Propose second option, then freeze proposals via FreezeSwarmAccordProposals.
	if _, err := mgr.ProposeAccordOption(ProposeOptionRequest{
		SwarmID:      sid,
		CallerConvID: v1Conv,
		GateID:       "g_threshold_ship",
		Option:       AccordOptionSpec{ID: "ship_v3", Title: "Ship Nexum v3.0.0", Disposition: "continue"},
	}); err != nil {
		t.Fatalf("ProposeAccordOption: %v", err)
	}
	frozenAccord, err := mgr.FreezeSwarmAccordProposals(CloseProposalsRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "g_threshold_ship",
		Reason:       "Freeze v3 shipping candidates",
	})
	if err != nil {
		t.Fatalf("FreezeSwarmAccordProposals: %v", err)
	}
	if frozenAccord.FreezeCommitmentDigest == "" {
		t.Fatal("expected non-empty FreezeCommitmentDigest after closing v3 proposals")
	}

	// Cast Paillier ballots from all 3 voters.
	for _, vote := range []struct{ name, conv string }{
		{"v1", v1Conv},
		{"v2", v2Conv},
		{"auth1", auth1Conv},
	} {
		if _, err := mgr.CastAccordBallot(CastBallotRequest{
			SwarmID:      sid,
			CallerConvID: vote.conv,
			GateID:       "g_threshold_ship",
			OptionID:     "ship_v3",
			Rationale:    "Verified by " + vote.name,
		}); err != nil {
			t.Fatalf("CastAccordBallot(%s): %v", vote.name, err)
		}
	}

	// Coordinator cannot unilaterally resolve prior to threshold=2 authority partials.
	if _, err := mgr.ResolveAccord(ResolveAccordRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "g_threshold_ship",
		Reason:       "Premature resolve",
	}); !errors.Is(err, nex.ErrThresholdQuorum) {
		t.Fatalf("expected ErrThresholdQuorum before partials, got %v", err)
	}

	// First partial (@auth1): stays open (1/2).
	accAfterP1, _, err := mgr.ContributeAccordThresholdPartial(ContributeThresholdPartialRequest{
		SwarmID:      sid,
		CallerConvID: auth1Conv,
		GateID:       "g_threshold_ship",
	})
	if err != nil {
		t.Fatalf("ContributeAccordThresholdPartial(auth1): %v", err)
	}
	if accAfterP1.Phase != nex.AccordPhaseOpen {
		t.Fatalf("expected accord to stay open after 1/2 partial, got %s", accAfterP1.Phase)
	}

	// Second partial (@auth2): reaches quorum (2/3) and auto-resolves!
	accAfterP2, _, err := mgr.ContributeAccordThresholdPartial(ContributeThresholdPartialRequest{
		SwarmID:      sid,
		CallerConvID: auth2Conv,
		GateID:       "g_threshold_ship",
	})
	if err != nil {
		t.Fatalf("ContributeAccordThresholdPartial(auth2): %v", err)
	}
	if accAfterP2.Phase != nex.AccordPhaseDecided || accAfterP2.Outcome == nil ||
		accAfterP2.Outcome.WinningOptionID != "ship_v3" || !accAfterP2.SealedProofOK {
		t.Fatalf("expected decided Accord with winner=ship_v3 and SealedProofOK, got %+v", accAfterP2)
	}

	// Anchor resolved (2,3) Threshold Accord under HotStuff BFT EpochCommit #3.
	authSt, _ = mgr.SwarmAuthorityClusterStatus(sid, false)
	signers = v3E2ESignersForSwarm(t, mgr, sid, authSt, bftMembers)
	if cp3, err := mgr.AnchorSwarmTwoPhaseThresholdAccord(sid, "", "g_threshold_ship", signers); err != nil {
		t.Fatalf("AnchorSwarmTwoPhaseThresholdAccord: %v", err)
	} else if cp3.Commit.Height != 3 {
		t.Fatalf("expected epoch height 3 after threshold accord anchor, got %d", cp3.Commit.Height)
	}

	// Gate dependency should have unlocked "t_gated_ship" to unclaimed/ready!
	snapAfterAccord, _ := mgr.GetSwarm(sid)
	if snapAfterAccord == nil || snapAfterAccord.Tasks["t_gated_ship"] == nil || snapAfterAccord.Tasks["t_gated_ship"].Status != TaskStatusUnclaimed {
		t.Fatalf("expected t_gated_ship unlocked to unclaimed after threshold Accord decision, got %+v", snapAfterAccord.Tasks["t_gated_ship"])
	}
	ready, err := mgr.ReadyTasks(sid)
	if err != nil {
		t.Fatalf("ReadyTasks: %v", err)
	}
	if len(ready) != 1 || ready[0] != "t_gated_ship" {
		t.Fatalf("expected t_gated_ship unlocked after threshold Accord decision, got ready=%v", ready)
	}

	// 8. Complete offline cryptographic verification via VerifySwarmWithV3 and ExportSwarmProofsWithV3!
	report, err := mgr.VerifySwarmWithV3(sid, true, false)
	if err != nil {
		t.Fatalf("VerifySwarmWithV3: %v", err)
	}
	if !report.AllVerified || !report.GoalPlanVerified || !report.CausalSoDVerified || !report.EpochChainVerified ||
		report.ProtocolVersion != ProtocolVersionV3 || report.GoalStoreMode != GoalStoreSharded ||
		report.ConsensusMode != ConsensusModeBFT || report.EpochHeight != 3 || report.ShardCount != 16 || report.StateRoot == "" {
		t.Fatalf("unexpected VerifySwarmWithV3 report: %+v", report)
	}
	seenKinds := make(map[string]bool)
	for _, it := range report.Items {
		if !it.Verified {
			t.Fatalf("expected verified proof item %+v", it)
		}
		seenKinds[it.Kind] = true
	}
	for _, wantKind := range []string{"task_handoff", "streaming_work_report", "two_phase_threshold_accord", "goal_plan", "causal_sod", "protocol_v3_transcript", "epoch_chain"} {
		if !seenKinds[wantKind] {
			t.Fatalf("expected proof item kind %q in VerifySwarmWithV3 output (got %v)", wantKind, seenKinds)
		}
	}

	exported, err := mgr.ExportSwarmProofsWithV3(V3ExportProofsRequest{
		ExportProofsRequest: ExportProofsRequest{SwarmID: sid, IncludeChildren: true},
		IncludeV3Proofs:     true,
	})
	if err != nil {
		t.Fatalf("ExportSwarmProofsWithV3: %v", err)
	}
	if !exported.AllVerified || !exported.CausalSoDVerified || !exported.EpochChainVerified ||
		len(exported.StreamingWorkReports) != 1 || len(exported.TwoPhaseThresholdAccords) != 1 ||
		len(exported.ProtocolV3Transcripts) != 1 || len(exported.EpochCommits) != 3 || len(exported.CertifiedCheckpoints) != 3 ||
		exported.CausalSoDBundle == nil {
		t.Fatalf("unexpected V3ProofExportBundle counts: all=%t sod=%t epoch=%t stream=%d thresh=%d proto3=%d commits=%d ckpts=%d",
			exported.AllVerified, exported.CausalSoDVerified, exported.EpochChainVerified,
			len(exported.StreamingWorkReports), len(exported.TwoPhaseThresholdAccords), len(exported.ProtocolV3Transcripts),
			len(exported.EpochCommits), len(exported.CertifiedCheckpoints))
	}

	// Independently verify every exported v3 bundle with pure zero-store Nexum functions!
	rawBundleBytes, err := json.Marshal(exported)
	if err != nil || len(rawBundleBytes) == 0 {
		t.Fatalf("json.Marshal(V3ProofExportBundle): %v", err)
	}
	if err := nex.VerifyCausalSoDProof(*exported.CausalSoDBundle); err != nil {
		t.Fatalf("offline nex.VerifyCausalSoDProof: %v", err)
	}
	if err := nex.VerifyTwoPhaseThresholdAccord(exported.TwoPhaseThresholdAccords[0]); err != nil {
		t.Fatalf("offline nex.VerifyTwoPhaseThresholdAccord: %v", err)
	}
	lsNow, _ := mgr.getLiveShallow(sid)
	lsNow.mu.RLock()
	w1Pub, _, _ := lsNow.vault.PublicKey("w1")
	lsNow.mu.RUnlock()
	if err := nex.VerifyStreamingWorkReportStrict(w1Pub, &exported.StreamingWorkReports[0]); err != nil {
		t.Fatalf("offline nex.VerifyStreamingWorkReportStrict: %v", err)
	}
	authSet, err := mgr.V3AuthorityLogs().AuthoritySet(authSt.ClusterID)
	if err != nil {
		t.Fatalf("AuthoritySet: %v", err)
	}
	if err := VerifyEpochChain(authSet, exported.EpochCommits); err != nil {
		t.Fatalf("offline VerifyEpochChain: %v", err)
	}
	if err := nex.VerifyReplicatedCheckpoints(authSet, exported.CertifiedCheckpoints); err != nil {
		t.Fatalf("offline nex.VerifyReplicatedCheckpoints: %v", err)
	}

	// 9. Restart recovery: close Manager, reopen fresh Manager from same directory, and re-verify sharded + epoch persistence.
	mgr.Close()
	mgr2, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager (reopen): %v", err)
	}
	defer mgr2.Close()

	reopenedSnap, ok := mgr2.GetSwarm(sid)
	if !ok {
		t.Fatalf("swarm %s missing after restart", sid)
	}
	if reopenedSnap.GoalStoreMode != GoalStoreSharded || reopenedSnap.ConsensusMode != ConsensusModeBFT || reopenedSnap.EpochHeight != 3 {
		t.Fatalf("expected persisted v3 swarm metadata across restart, got %+v", reopenedSnap)
	}
	reopenedStats, err := mgr2.SwarmStoreStats(sid)
	if err != nil || reopenedStats.GoalStoreMode != GoalStoreSharded || reopenedStats.EpochHeight != 3 || reopenedStats.ShardedTasks != 2 {
		t.Fatalf("expected persisted sharded & epoch stats after restart, stats=%+v err=%v", reopenedStats, err)
	}
	reopenedAuth, err := mgr2.SwarmAuthorityClusterStatus(sid, true)
	if err != nil || reopenedAuth.Height != 3 || len(reopenedAuth.Commits) != 3 {
		t.Fatalf("expected persistent BFT authority cluster recovery across restart, st=%+v err=%v", reopenedAuth, err)
	}
	if err := mgr2.V3AuthorityLogs().VerifyCluster(reopenedAuth.ClusterID); err != nil {
		t.Fatalf("VerifyCluster after restart failed: %v", err)
	}
}

func TestV3E2E_CausalSoDBlockingDissentAndGenerationRework(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	coordConv := "conv-v3sod-coord"
	ctx := context.Background()
	initSnap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "V3 CausalSoD Rework Test",
		GoalPurpose:       "Verify blocking graded review dissent, fork-taint blocking, and gen+1 CausalSoD rework",
		CoordinatorConvID: coordConv,
		ProtocolVersion:   ProtocolVersionV3,
		GoalStoreMode:     GoalStoreSharded,
		ShardCount:        8,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := initSnap.SwarmID
	if _, err := mgr.SpawnMembersMixed(ctx, SpawnMembersMixedRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Members: []SpawnMemberRequest{
			{Name: "w1", Role: RoleWorker, Model: "flash-next", Brief: "Worker", StartParked: true},
			{Name: "v1", Role: RoleVerifier, Model: "opus-high", Brief: "Verifier", StartParked: true},
		},
	}); err != nil {
		t.Fatalf("SpawnMembersMixed: %v", err)
	}
	snap, _ := mgr.GetSwarm(sid)
	w1Conv := snap.Members["w1"].ConversationID
	v1Conv := snap.Members["v1"].ConversationID

	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:       sid,
		CallerConvID:  coordConv,
		Name:          "t_rework",
		Purpose:       "Test graded dissent then clean approval",
		Witnesses:     []string{"v1"},
		DissentPolicy: "block",
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_rework", Assignee: "w1", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatalf("ClaimTask(gen1): %v", err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1Conv, TaskName: "t_rework",
		Content: "Initial buggy draft", Summary: "Draft v1", ProtocolVersion: ProtocolVersionV3,
		StreamingSealSigned: true,
	}); err != nil {
		t.Fatalf("ReportWork(gen1): %v", err)
	}

	// Critical severity triggers blocking dissent under ProtocolV3 GradedReviewPolicy.
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: sid, CallerConvID: v1Conv, TaskName: "t_rework",
		Dissent: true, ReviewSeverity: nex.SeverityCritical, ReviewScore: 0.2,
		Assessment: "Critical defect found", ProtocolVersion: ProtocolVersionV3,
	}); err != nil {
		t.Fatalf("WitnessReview(critical dissent): %v", err)
	}
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_rework", Outcome: "accept", Reason: "Should block on dissent",
	}); err == nil {
		t.Fatal("expected blocking graded review dissent to block accept")
	}

	// Reject + auto_reclaim to gen=2.
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_rework", Outcome: "reject", Reason: "Fix critical issue", AutoReclaim: true,
	}); err != nil {
		t.Fatalf("ResolveTask(reject auto_reclaim): %v", err)
	}

	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1Conv, TaskName: "t_rework",
		Content: "Fixed clean draft", Summary: "Draft v2", ProtocolVersion: ProtocolVersionV3,
		CausalStageID: "t_rework-g2", StreamingSealSigned: true,
	}); err != nil {
		t.Fatalf("ReportWork(gen2): %v", err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: sid, CallerConvID: v1Conv, TaskName: "t_rework",
		Dissent: false, ReviewSeverity: nex.SeverityAdvisory, ReviewScore: 0.99,
		Assessment: "Verified remediation fix", ProtocolVersion: ProtocolVersionV3,
	}); err != nil {
		t.Fatalf("WitnessReview(gen2 approve): %v", err)
	}
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_rework", Outcome: "accept", Reason: "Clean remediation accepted",
	}); err != nil {
		t.Fatalf("ResolveTask(gen2 accept): %v", err)
	}

	rep, err := mgr.VerifySwarmWithV3(sid, true, false)
	if err != nil {
		t.Fatalf("VerifySwarmWithV3: %v", err)
	}
	if !rep.AllVerified || !rep.CausalSoDVerified {
		t.Fatalf("expected AllVerified && CausalSoDVerified after gen+1 remediation, got %+v", rep)
	}
	if !strings.Contains(rep.StateRoot+rep.GoalStoreMode, GoalStoreSharded) {
		t.Fatalf("expected sharded goal store in verification report: %+v", rep)
	}
}
