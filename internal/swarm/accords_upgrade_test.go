package swarm

import (
	"context"
	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/v3"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

func setupAccordTestSwarm(t *testing.T, voterNames ...string) (*Manager, *fakeSwarmLS, string, string, map[string]string) {
	t.Helper()
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })
	mgr.SetTimingForTests(10*time.Millisecond, 5*time.Millisecond)

	coordConv := "conv-coord-" + sanitizeName(t.Name())
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Accord Upgrade Test " + t.Name(),
		GoalPurpose:       "Verify Phase 1-4 Accord upgrades",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	convs := make(map[string]string, len(voterNames))
	for _, vn := range voterNames {
		role := RoleVerifier
		if strings.HasPrefix(vn, "w") || strings.HasPrefix(vn, "worker") {
			role = RoleWorker
		}
		mem, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coordConv,
			Name:         vn,
			Role:         role,
			Brief:        "Participate in Accord " + vn,
		})
		if err != nil {
			t.Fatalf("SpawnMember(%s): %v", vn, err)
		}
		convs[vn] = mem.ConversationID
	}
	return mgr, ls, snap.SwarmID, coordConv, convs
}

func completeTestTask(t *testing.T, mgr *Manager, swarmID, coordConv, workerConv, witnessConv, taskName, workerName, witnessName, content string, dissent bool) *TaskRecord {
	t.Helper()
	return completeTestTaskWithOutcome(t, mgr, swarmID, coordConv, workerConv, witnessConv, taskName, workerName, witnessName, content, dissent, "accept", "")
}

func completeTestTaskWithOutcome(t *testing.T, mgr *Manager, swarmID, coordConv, workerConv, witnessConv, taskName, workerName, witnessName, content string, dissent bool, outcome, disposition string) *TaskRecord {
	t.Helper()
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:       swarmID,
		CallerConvID:  coordConv,
		Name:          taskName,
		Purpose:       "Task " + taskName,
		Witnesses:     []string{witnessName},
		DissentPolicy: "record",
	}); err != nil {
		t.Fatalf("CreateTask(%s): %v", taskName, err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      swarmID,
		CallerConvID: coordConv,
		TaskName:     taskName,
		Assignee:     workerName,
		Witness:      witnessName,
	}); err != nil {
		t.Fatalf("ClaimTask(%s): %v", taskName, err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID:      swarmID,
		CallerConvID: workerConv,
		TaskName:     taskName,
		Content:      content,
		Summary:      "Completed " + taskName,
	}); err != nil {
		t.Fatalf("ReportWork(%s): %v", taskName, err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID:      swarmID,
		CallerConvID: witnessConv,
		TaskName:     taskName,
		Dissent:      dissent,
		Assessment:   "Review for " + taskName,
	}); err != nil {
		t.Fatalf("WitnessReview(%s): %v", taskName, err)
	}
	fin, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID:      swarmID,
		CallerConvID: coordConv,
		TaskName:     taskName,
		Outcome:      outcome,
		Disposition:  disposition,
		Reason:       "Finalized " + taskName,
	})
	if err != nil {
		t.Fatalf("ResolveTask(%s): %v", taskName, err)
	}
	return fin
}

func TestAccord_SpecCacheAndZeroRedundantDecryptsOnSealedVote(t *testing.T) {
	t.Parallel()
	voters := []string{"v1", "v2", "v3", "v4", "v5", "v6"}
	if testing.Short() {
		voters = voters[:3]
	}
	mgr, _, sid, coordConv, convs := setupAccordTestSwarm(t, voters...)

	autoFalse := false
	ac, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "public_cache_test",
		Purpose:      "Verify PublicAccordV3Spec cache eliminates redundant store reads under ls.mu",
		Privacy:      nex.BallotPrivacyPublic,
		AutoResolve:  &autoFalse,
		Voters:       voters,
		Options: []AccordOptionSpec{
			{ID: "opt_fast", Title: "Fast path"},
			{ID: "opt_slow", Title: "Slow path"},
		},
	})
	if err != nil {
		t.Fatalf("OpenAccord: %v", err)
	}

	// Confirm PublicAccordV3Spec was cached immediately on OpenAccord.
	if _, cached := v3.DefaultAccordSupport().Spec(accordCacheKey(sid, ac.AccordID)); !cached {
		t.Fatalf("expected OpenAccord to populate accordSpecCache for %s", ac.AccordID)
	}

	ls, err := mgr.getLive(sid)
	if err != nil {
		t.Fatalf("getLive: %v", err)
	}
	stores, _, releaseStores, err := ls.residency.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	defer releaseStores()
	beforeStats := stores.Accords.Stats()

	if testing.Short() {
		v3.DefaultAccordSupport().ForgetSpec(accordCacheKey(sid, ac.AccordID))
		_, err = loadAccordSpecOffLock(sid, stores, ac.AccordID)
		noErr(t, err, "cold spec")
		warm := stores.Accords.Stats()
		for range voters {
			_, err = loadAccordSpecOffLock(sid, stores, ac.AccordID)
			noErr(t, err, "warm spec")
		}
		if after := stores.Accords.Stats(); after.CheckpointReads != warm.CheckpointReads || after.AuthDecryptOps != warm.AuthDecryptOps {
			t.Fatalf("warm lookup changed store stats: %+v -> %+v", warm, after)
		}
		return
	}

	// Cast concurrent public ballots (live PublicAccordV3 instance cached in memory).
	var wg sync.WaitGroup
	errCh := make(chan error, len(voters))
	for _, vn := range voters {
		wg.Add(1)
		go func(voter string) {
			defer wg.Done()
			if _, err := mgr.CastAccordBallot(CastBallotRequest{
				SwarmID:      sid,
				CallerConvID: convs[voter],
				GateID:       "public_cache_test",
				OptionID:     "opt_fast",
				Position:     nex.BallotApprove,
				Rationale:    "Cached spec public vote " + voter,
			}); err != nil {
				errCh <- err
			}
		}(vn)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent CastAccordBallot error: %v", err)
	}

	afterStats := stores.Accords.Stats()
	readDelta := afterStats.CheckpointReads - beforeStats.CheckpointReads
	decryptDelta := afterStats.AuthDecryptOps - beforeStats.AuthDecryptOps
	writeDelta := afterStats.CheckpointWrites - beforeStats.CheckpointWrites

	wantN := int64(len(voters))
	if readDelta > wantN || decryptDelta > wantN || writeDelta > wantN*2 {
		t.Fatalf("unexpected store read/write overhead for %d ballots: reads=%d decrypts=%d writes=%d",
			len(voters), readDelta, decryptDelta, writeDelta)
	}

	// Simulate cache eviction (cold reload fallback) and resolve cleanly.
	v3.DefaultAccordSupport().ForgetSpec(accordCacheKey(sid, ac.AccordID))
	resolvedPub, err := mgr.ResolveAccord(ResolveAccordRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "public_cache_test",
		Reason:       "Verify resolve after cache clear",
	})
	if err != nil {
		t.Fatalf("ResolveAccord(public): %v", err)
	}
	if resolvedPub.Phase != nex.AccordPhaseDecided || resolvedPub.Outcome == nil || resolvedPub.Outcome.WinningOptionID != "opt_fast" {
		t.Fatalf("unexpected public resolution: %+v", resolvedPub)
	}

	// Also exercise TwoPhaseSealed concurrent voting + resolution in live mode.
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "sealed_cache_test",
		Purpose:      "Verify TwoPhaseSealed concurrent ballots and tally",
		Privacy:      BallotPrivacyTwoPhaseSealed,
		AutoResolve:  &autoFalse,
		Voters:       voters,
		Options: []AccordOptionSpec{
			{ID: "opt_fast", Title: "Fast path"},
			{ID: "opt_slow", Title: "Slow path"},
		},
	}); err != nil {
		t.Fatalf("OpenAccord(sealed_cache_test): %v", err)
	}
	var swg sync.WaitGroup
	sErrCh := make(chan error, len(voters))
	for _, vn := range voters {
		swg.Add(1)
		go func(voter string) {
			defer swg.Done()
			if _, err := mgr.CastAccordBallot(CastBallotRequest{
				SwarmID:      sid,
				CallerConvID: convs[voter],
				GateID:       "sealed_cache_test",
				OptionID:     "opt_fast",
				Position:     nex.BallotApprove,
				Rationale:    "TwoPhaseSealed vote " + voter,
			}); err != nil {
				sErrCh <- err
			}
		}(vn)
	}
	swg.Wait()
	close(sErrCh)
	for err := range sErrCh {
		t.Fatalf("concurrent TwoPhaseSealed CastAccordBallot error: %v", err)
	}
	resolved, err := mgr.ResolveAccord(ResolveAccordRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "sealed_cache_test",
		Reason:       "Verify sealed resolve",
	})
	if err != nil {
		t.Fatalf("ResolveAccord: %v", err)
	}
	if resolved.Phase != nex.AccordPhaseDecided || resolved.Outcome == nil || resolved.Outcome.WinningOptionID != "opt_fast" || !resolved.SealedProofOK {
		t.Fatalf("unexpected sealed resolution: %+v", resolved)
	}
}

func TestAccord_CoordinatorWakeSuppressionAndExactSyntax(t *testing.T) {
	t.Parallel()
	mgr, ls, sid, coordConv, convs := setupAccordTestSwarm(t, "v1", "v2", "v3")

	countCoordWakes := func() []string {
		ls.mu.Lock()
		defer ls.mu.Unlock()
		var prompts []string
		for _, m := range ls.sent {
			if m.CascadeID == coordConv {
				prompts = append(prompts, m.Prompt)
			}
		}
		return prompts
	}

	// 1. AutoResolve=false, Quorum=2: wake coordinator ONLY on quorumJustReached (ballot #2) and allVoted (ballot #3), NOT ballot #1!
	autoFalse := false
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "wake_manual_quorum",
		Purpose:      "Verify coordinator wake suppression",
		AutoResolve:  &autoFalse,
		Quorum:       2,
		Voters:       []string{"v1", "v2", "v3"},
		Options: []AccordOptionSpec{
			{ID: "opt_a", Title: "Option A"},
			{ID: "opt_b", Title: "Option B"},
		},
	}); err != nil {
		t.Fatalf("OpenAccord: %v", err)
	}

	// Wait for voter open wakes and verify exact nex_accord_vote syntax + options!
	waitUntil(t, 2*time.Second, "OpenAccord voter wake with options=[opt_a, opt_b]", func() bool {
		ls.mu.Lock()
		defer ls.mu.Unlock()
		for _, m := range ls.sent {
			if m.CascadeID == convs["v1"] &&
				strings.Contains(m.Prompt, "options=[opt_a, opt_b]") &&
				strings.Contains(m.Prompt, `nex_accord_vote(gate_id="wake_manual_quorum", option_id="<choice>", rationale="...")`) {
				return true
			}
		}
		return false
	})
	waitWakerIdle(t, mgr, sid, RoleCoordinator, 2*time.Second)

	coordBefore := len(countCoordWakes())

	// Ballot #1 (1/3, below quorum 2): MUST NOT wake @coordinator!
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID:      sid,
		CallerConvID: convs["v1"],
		GateID:       "wake_manual_quorum",
		OptionID:     "opt_a",
		Rationale:    "First ballot",
	}); err != nil {
		t.Fatalf("ballot 1: %v", err)
	}
	waitWakerIdle(t, mgr, sid, RoleCoordinator, 2*time.Second)
	if got := len(countCoordWakes()); got != coordBefore {
		t.Fatalf("intermediate ballot #1 should NOT wake @coordinator; wakes grew from %d to %d: %v", coordBefore, got, countCoordWakes())
	}

	// Ballot #2 (2/3, !AutoResolve && quorumJustReached): MUST wake @coordinator!
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID:      sid,
		CallerConvID: convs["v2"],
		GateID:       "wake_manual_quorum",
		OptionID:     "opt_a",
		Rationale:    "Second ballot hits quorum",
	}); err != nil {
		t.Fatalf("ballot 2: %v", err)
	}
	waitUntil(t, 2*time.Second, "quorumJustReached coordinator wake", func() bool {
		wakes := countCoordWakes()
		return len(wakes) >= coordBefore+1 && strings.Contains(wakes[len(wakes)-1], "Quorum reached")
	})
	waitWakerIdle(t, mgr, sid, RoleCoordinator, 2*time.Second)
	afterB2 := countCoordWakes()
	if len(afterB2) != coordBefore+1 || !strings.Contains(afterB2[len(afterB2)-1], "Quorum reached") {
		t.Fatalf("expected quorumJustReached to wake @coordinator once, got wakes=%v", afterB2)
	}

	// 2. AutoResolve=true, Quorum=2: ballot #1 AND ballot #2 MUST NOT wake @coordinator; ballot #3 (auto-resolve) MUST wake!
	autoTrue := true
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "wake_auto",
		Purpose:      "Verify AutoResolve suppresses quorum-only intermediate wake",
		AutoResolve:  &autoTrue,
		Quorum:       2,
		Voters:       []string{"v1", "v2", "v3"},
		Options:      []AccordOptionSpec{{ID: "opt_x", Title: "X"}, {ID: "opt_y", Title: "Y"}},
	}); err != nil {
		t.Fatalf("OpenAccord(wake_auto): %v", err)
	}
	waitWakerIdle(t, mgr, sid, RoleCoordinator, 2*time.Second)
	coordBeforeAuto := len(countCoordWakes())

	for _, vn := range []string{"v1", "v2"} {
		if _, err := mgr.CastAccordBallot(CastBallotRequest{
			SwarmID:      sid,
			CallerConvID: convs[vn],
			GateID:       "wake_auto",
			OptionID:     "opt_x",
			Rationale:    "Intermediate auto-resolve ballot " + vn,
		}); err != nil {
			t.Fatalf("ballot %s: %v", vn, err)
		}
	}
	waitWakerIdle(t, mgr, sid, RoleCoordinator, 2*time.Second)
	if got := len(countCoordWakes()); got != coordBeforeAuto {
		t.Fatalf("expected ZERO @coordinator wakes on ballots 1..2 when AutoResolve=true, got %d new wakes", got-coordBeforeAuto)
	}
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID:      sid,
		CallerConvID: convs["v3"],
		GateID:       "wake_auto",
		OptionID:     "opt_x",
		Rationale:    "Final ballot triggers auto-resolve",
	}); err != nil {
		t.Fatalf("ballot v3: %v", err)
	}
	waitUntil(t, 2*time.Second, "auto-resolve coordinator wake", func() bool {
		wakes := countCoordWakes()
		return len(wakes) >= coordBeforeAuto+1 && strings.Contains(wakes[len(wakes)-1], `Accord "wake_auto" resolved`)
	})
	waitWakerIdle(t, mgr, sid, RoleCoordinator, 2*time.Second)
	afterAuto := countCoordWakes()
	if len(afterAuto) != coordBeforeAuto+1 || !strings.Contains(afterAuto[len(afterAuto)-1], `Accord "wake_auto" resolved`) {
		t.Fatalf("expected final auto-resolve ballot to wake @coordinator, got %v", afterAuto)
	}

	// 3. Blocking veto on ballot #1 (1/3, below quorum) MUST wake @coordinator immediately!
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "wake_veto",
		Purpose:      "Verify blocking veto wakes coordinator immediately",
		AllowVeto:    true,
		AutoResolve:  &autoTrue,
		Quorum:       3,
		Voters:       []string{"v1", "v2", "v3"},
		Options:      []AccordOptionSpec{{ID: "opt_go", Title: "Go"}, {ID: "opt_stop", Title: "Stop"}},
	}); err != nil {
		t.Fatalf("OpenAccord(wake_veto): %v", err)
	}
	waitWakerIdle(t, mgr, sid, RoleCoordinator, 2*time.Second)
	coordBeforeVeto := len(countCoordWakes())
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID:      sid,
		CallerConvID: convs["v1"],
		GateID:       "wake_veto",
		OptionID:     "opt_stop",
		VetoOptionID: "opt_go",
		Rationale:    "Critical safety veto",
	}); err != nil {
		t.Fatalf("veto ballot: %v", err)
	}
	waitUntil(t, 2*time.Second, "blocking veto coordinator wake", func() bool {
		wakes := countCoordWakes()
		return len(wakes) >= coordBeforeVeto+1 && strings.Contains(wakes[len(wakes)-1], "blocking VETO")
	})
	waitWakerIdle(t, mgr, sid, RoleCoordinator, 2*time.Second)
	afterVeto := countCoordWakes()
	if len(afterVeto) != coordBeforeVeto+1 || !strings.Contains(afterVeto[len(afterVeto)-1], "blocking VETO") {
		t.Fatalf("expected blocking veto to wake @coordinator immediately, got %v", afterVeto)
	}
}

func TestAccord_WaitingGateUnlockBlockedAndRichResolutionCard(t *testing.T) {
	t.Parallel()
	mgr, _, sid, coordConv, convs := setupAccordTestSwarm(t, "w1", "v1", "v2", "v3")

	// Complete a clean accepted audit task (for ship / positive control) and a separate dissented
	// task (verifying lone dissent cannot settle as accepted and fails only GuardNoWitnessDissent).
	completeTestTask(t, mgr, sid, coordConv, convs["w1"], convs["v1"], "t_audit", "w1", "v1", "Audit report", false)

	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:       sid,
		CallerConvID:  coordConv,
		Name:          "t_audit_dissent",
		Purpose:       "Dissenting audit task",
		Witnesses:     []string{"v1"},
		DissentPolicy: "record",
	}); err != nil {
		t.Fatalf("CreateTask(t_audit_dissent): %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		TaskName:     "t_audit_dissent",
		Assignee:     "w1",
		Witness:      "v1",
	}); err != nil {
		t.Fatalf("ClaimTask(t_audit_dissent): %v", err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID:      sid,
		CallerConvID: convs["w1"],
		TaskName:     "t_audit_dissent",
		Content:      "Audit caveat noted",
		Summary:      "Completed t_audit_dissent",
	}); err != nil {
		t.Fatalf("ReportWork(t_audit_dissent): %v", err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID:      sid,
		CallerConvID: convs["v1"],
		TaskName:     "t_audit_dissent",
		Dissent:      true,
		Assessment:   "Review dissent for t_audit_dissent",
	}); err != nil {
		t.Fatalf("WitnessReview(t_audit_dissent): %v", err)
	}
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		TaskName:     "t_audit_dissent",
		Outcome:      "accept",
		Reason:       "Attempt accept on lone witness dissent",
	}); err == nil || !strings.Contains(err.Error(), "rejected") {
		t.Fatalf("expected lone witness dissent to reject Outcome=accept, got: %v", err)
	}
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		TaskName:     "t_audit_dissent",
		Outcome:      "reject",
		Disposition:  "refuse",
		Reason:       "Finalized t_audit_dissent with recorded witness dissent",
	}); err != nil {
		t.Fatalf("ResolveTask(t_audit_dissent reject/refuse): %v", err)
	}

	// Open Accord with 3 options: ship (clean accepted + no_witness_dissent passes), hold (passes),
	// risky (RequireAccepted scoped to t_audit, isolated GuardNoWitnessDissent fails specifically on t_audit_dissent).
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:       sid,
		CallerConvID:  coordConv,
		GateID:        "release_gate",
		Purpose:       "Decide release disposition",
		Voters:        []string{"v1", "v2", "v3"},
		EvidenceTasks: []string{"t_audit", "t_audit_dissent"},
		Quorum:        3,
		MinApprovalW:  2,
		Options: []AccordOptionSpec{
			{ID: "ship", Title: "Ship release", RequireEvidenceTasks: []string{"t_audit"}, RequireAccepted: true, RequireNoWitnessDissent: true},
			{ID: "hold", Title: "Hold release"},
			{ID: "risky", Title: "Risky fast-track", RequireEvidenceTasks: []string{"t_audit"}, RequireAccepted: true},
		},
		OptionGuards: map[string]nex.OptionGuard{
			"risky": {
				AllOf: []nex.EvidencePredicate{
					{EvidenceID: "t_audit_dissent", Op: nex.GuardNoWitnessDissent},
				},
			},
		},
	}); err != nil {
		t.Fatalf("OpenAccord: %v", err)
	}

	// Create two downstream gated tasks BEFORE the Accord resolves and put them in waiting_gate.
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:          sid,
		CallerConvID:     coordConv,
		Name:             "deploy_ship",
		Purpose:          "Execute release deployment",
		GateDependencies: []TaskGateDepSpec{{GateID: "release_gate", RequiredPhase: nex.AccordPhaseDecided, OptionID: "ship"}},
	}); err != nil {
		t.Fatalf("CreateTask(deploy_ship): %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:          sid,
		CallerConvID:     coordConv,
		Name:             "deploy_hold",
		Purpose:          "Execute rollback/hold plan",
		GateDependencies: []TaskGateDepSpec{{GateID: "release_gate", RequiredPhase: nex.AccordPhaseDecided, OptionID: "hold"}},
	}); err != nil {
		t.Fatalf("CreateTask(deploy_hold): %v", err)
	}
	// Explicitly simulate waiting_gate status (as set by Phase 1 engine.go) on both tasks.
	live, _ := mgr.getLive(sid)
	live.mu.Lock()
	mutateTaskForTest(live, "deploy_ship", func(task *TaskRecord) { task.Status = accordTaskStatusWaitingGate })
	mutateTaskForTest(live, "deploy_hold", func(task *TaskRecord) { task.Status = accordTaskStatusWaitingGate })
	live.mu.Unlock()

	// v1 and v2 approve ship; v3 dissents on ship (minority dissent!).
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: convs["v1"], GateID: "release_gate",
		OptionID: "ship", Position: nex.BallotApprove, Rationale: "Ready to ship",
	}); err != nil {
		t.Fatalf("v1 vote: %v", err)
	}
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: convs["v2"], GateID: "release_gate",
		OptionID: "ship", Position: nex.BallotApprove, Rationale: "Approved",
	}); err != nil {
		t.Fatalf("v2 vote: %v", err)
	}
	resolved, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: convs["v3"], GateID: "release_gate",
		OptionID: "ship", Position: nex.BallotDissent, Rationale: "Minority concern on rollback soak",
	})
	if err != nil {
		t.Fatalf("v3 dissent vote: %v", err)
	}
	if resolved.Phase != nex.AccordPhaseDecided || resolved.Outcome == nil || resolved.Outcome.WinningOptionID != "ship" {
		t.Fatalf("expected decided/ship, got %+v", resolved)
	}
	if len(resolved.Outcome.WinningOptionDissents) != 1 {
		t.Fatalf("expected 1 minority dissent recorded on AccordRecord.Outcome, got %+v", resolved.Outcome.WinningOptionDissents)
	}
	// Verify ship positive control passes both RequireAccepted and RequireNoWitnessDissent,
	// and risky fails specifically on GuardNoWitnessDissent (witness_dissent_present).
	var foundShipPass, foundRiskyFail bool
	for _, tl := range resolved.Outcome.Tallies {
		switch tl.OptionID {
		case "ship":
			if !tl.GuardPassed || len(tl.FailedPredicates) != 0 {
				t.Fatalf("expected positive control ship guard to pass with zero failed predicates, got %+v", tl)
			}
			foundShipPass = true
		case "risky":
			if tl.GuardPassed || len(tl.FailedPredicates) != 1 ||
				tl.FailedPredicates[0].EvidenceID != "t_audit_dissent" ||
				tl.FailedPredicates[0].Op != nex.GuardNoWitnessDissent ||
				tl.FailedPredicates[0].Reason != "witness_dissent_present" {
				t.Fatalf("expected risky option to fail specifically on no_witness_dissent/witness_dissent_present, got %+v", tl)
			}
			foundRiskyFail = true
		}
	}
	if !foundShipPass || !foundRiskyFail {
		t.Fatalf("expected both ship pass (%v) and risky fail (%v) in tallies: %+v", foundShipPass, foundRiskyFail, resolved.Outcome.Tallies)
	}

	// Verify deploy_ship transitioned to unclaimed and deploy_hold auto-bypassed cleanly on losing option!
	snap, _ := mgr.GetSwarm(sid)
	if snap.Tasks["deploy_ship"].Status != TaskStatusUnclaimed {
		t.Fatalf("expected deploy_ship unlocked to %q, got %q", TaskStatusUnclaimed, snap.Tasks["deploy_ship"].Status)
	}
	if snap.Tasks["deploy_hold"].Status != TaskStatusBypassed {
		t.Fatalf("expected deploy_hold transitioned to %q on terminal gate mismatch, got %q", TaskStatusBypassed, snap.Tasks["deploy_hold"].Status)
	}
	if snap.Tasks["deploy_hold"].BypassedByGate != "release_gate" || snap.Tasks["deploy_hold"].LifecycleReceipt == nil {
		t.Fatalf("expected deploy_hold BypassedByGate=release_gate and signed LifecycleReceipt, got %+v", snap.Tasks["deploy_hold"])
	}

	// Verify accord_resolved Commitment Card renders unlocked_tasks, blocked_tasks, tallies, FailedPredicates, and WinningOptionDissents!
	entries, _, err := mgr.ReadBoard(sid, "", 0, "", "", "release_gate", 50)
	if err != nil {
		t.Fatalf("ReadBoard: %v", err)
	}
	var resolvedCard *BoardEntry
	for i := range entries {
		if entries[i].Action == "accord_resolved" {
			resolvedCard = &entries[i]
		}
	}
	if resolvedCard == nil {
		t.Fatalf("missing accord_resolved board entry")
	}
	for _, want := range []string{
		"unlocked_tasks=[deploy_ship]",
		"blocked_tasks=[deploy_hold]",
		"tallies=[",
		"guard=FAIL(",
		"no_witness_dissent",
		"winning_dissents=[@v3",
	} {
		if !strings.Contains(resolvedCard.Text, want) {
			t.Fatalf("expected accord_resolved card text to contain %q, got:\n%s", want, resolvedCard.Text)
		}
	}
	if resolvedCard.Meta["unlocked_tasks"] != "deploy_ship" || resolvedCard.Meta["blocked_tasks"] != "deploy_hold" {
		t.Fatalf("unexpected accord_resolved Meta: %+v", resolvedCard.Meta)
	}
}

func TestAccord_ProposalWindowGuardAndExplicitClose(t *testing.T) {
	t.Parallel()
	mgr, ls, sid, coordConv, convs := setupAccordTestSwarm(t, "v1", "v2")

	// 1. RequireProposalClose=true prevents premature closure on early ballot!
	ac, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:              sid,
		CallerConvID:         coordConv,
		GateID:               "prop_guarded",
		Purpose:              "Collect proposals before opening voting",
		AllowProposals:       true,
		RequireProposalClose: true,
		Voters:               []string{"v1", "v2"},
		Options:              []AccordOptionSpec{{ID: "opt_base", Title: "Base"}},
	})
	if err != nil {
		t.Fatalf("OpenAccord: %v", err)
	}
	if _, err := mgr.ProposeAccordOption(ProposeOptionRequest{
		SwarmID: sid, CallerConvID: convs["v1"], GateID: "prop_guarded",
		Option: AccordOptionSpec{ID: "opt_p1", Title: "Proposal 1"},
	}); err != nil {
		t.Fatalf("ProposeAccordOption(opt_p1): %v", err)
	}

	// Early ballot MUST be rejected and MUST NOT bump rec.Height to ProposalByHeight!
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: convs["v2"], GateID: "prop_guarded",
		OptionID: "opt_p1", Rationale: "Trying to vote early",
	}); err == nil || !strings.Contains(err.Error(), "proposal window") {
		t.Fatalf("expected early ballot to fail while proposal window is open, got: %v", err)
	}

	// Because the proposal window was NOT slammed shut, v2 can STILL propose opt_p2!
	if _, err := mgr.ProposeAccordOption(ProposeOptionRequest{
		SwarmID: sid, CallerConvID: convs["v2"], GateID: "prop_guarded",
		Option: AccordOptionSpec{ID: "opt_p2", Title: "Proposal 2"},
	}); err != nil {
		t.Fatalf("ProposeAccordOption(opt_p2) should still succeed after blocked early vote: %v", err)
	}

	// Coordinator explicitly closes proposals -> wakes voters with all 3 options.
	closedRec, err := mgr.CloseAccordProposals(CloseProposalsRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "prop_guarded", Reason: "All proposals collected",
	})
	if err != nil {
		t.Fatalf("CloseAccordProposals: %v", err)
	}
	if closedRec.Height < ac.ProposalByHeight {
		t.Fatalf("expected Height >= ProposalByHeight (%d) after CloseAccordProposals, got %d", ac.ProposalByHeight, closedRec.Height)
	}

	// Late proposal after explicit close MUST fail.
	if _, err := mgr.ProposeAccordOption(ProposeOptionRequest{
		SwarmID: sid, CallerConvID: convs["v1"], GateID: "prop_guarded",
		Option: AccordOptionSpec{ID: "opt_late", Title: "Too late"},
	}); err == nil {
		t.Fatalf("expected proposal after CloseAccordProposals to fail")
	}

	waitUntil(t, 2*time.Second, "CloseAccordProposals voter wake with finalized options=[opt_base, opt_p1, opt_p2]", func() bool {
		ls.mu.Lock()
		defer ls.mu.Unlock()
		for _, m := range ls.sent {
			if m.CascadeID == convs["v1"] && strings.Contains(m.Prompt, "options=[opt_base, opt_p1, opt_p2]") {
				return true
			}
		}
		return false
	})

	// Now both voters cast ballots on opt_p2 -> auto-resolves cleanly!
	for _, vn := range []string{"v1", "v2"} {
		if _, err := mgr.CastAccordBallot(CastBallotRequest{
			SwarmID: sid, CallerConvID: convs[vn], GateID: "prop_guarded",
			OptionID: "opt_p2", Rationale: "Support p2",
		}); err != nil {
			t.Fatalf("vote %s: %v", vn, err)
		}
	}
	snap, _ := mgr.GetSwarm(sid)
	if got := snap.Accords["prop_guarded"]; got.Phase != nex.AccordPhaseDecided || got.Outcome.WinningOptionID != "opt_p2" {
		t.Fatalf("expected prop_guarded decided on opt_p2, got %+v", got)
	}

	// 2. MinProposals=2 variant: blocks voting until 2 dynamic proposals are added, then allows voting.
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:        sid,
		CallerConvID:   coordConv,
		GateID:         "prop_min2",
		Purpose:        "Require 2 dynamic proposals before voting",
		AllowProposals: true,
		MinProposals:   2,
		Voters:         []string{"v1", "v2"},
		Options:        []AccordOptionSpec{{ID: "base", Title: "Base"}},
	}); err != nil {
		t.Fatalf("OpenAccord(prop_min2): %v", err)
	}
	if _, err := mgr.ProposeAccordOption(ProposeOptionRequest{
		SwarmID: sid, CallerConvID: convs["v1"], GateID: "prop_min2",
		Option: AccordOptionSpec{ID: "dyn1", Title: "Dyn 1"},
	}); err != nil {
		t.Fatalf("Propose dyn1: %v", err)
	}
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: convs["v1"], GateID: "prop_min2",
		OptionID: "dyn1", Rationale: "Too early",
	}); err == nil {
		t.Fatalf("expected vote with only 1/2 dynamic proposals to fail")
	}
	if _, err := mgr.ProposeAccordOption(ProposeOptionRequest{
		SwarmID: sid, CallerConvID: convs["v2"], GateID: "prop_min2",
		Option: AccordOptionSpec{ID: "dyn2", Title: "Dyn 2"},
	}); err != nil {
		t.Fatalf("Propose dyn2: %v", err)
	}
	for _, vn := range []string{"v1", "v2"} {
		if _, err := mgr.CastAccordBallot(CastBallotRequest{
			SwarmID: sid, CallerConvID: convs[vn], GateID: "prop_min2",
			OptionID: "dyn2", Rationale: "Vote after 2 proposals",
		}); err != nil {
			t.Fatalf("vote prop_min2 %s: %v", vn, err)
		}
	}

	proofs, err := mgr.VerifySwarmProofs(sid, false)
	if err != nil || !proofs.AllVerified || !proofs.GoalPlanVerified || proofs.TotalChecked != 3 {
		t.Fatalf("VerifySwarmProofs failed: %+v err=%v", proofs, err)
	}
}

func TestAccord_DeferredUpfrontEvidenceAndAutoAttest(t *testing.T) {
	t.Parallel()
	mgr, _, sid, coordConv, convs := setupAccordTestSwarm(t, "w1", "v1", "v2")

	// 1. Declare evidence_task UPFRONT (NOT finalized yet!).
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "evidence_task",
		Purpose:      "Run pre-flight benchmark",
		Witnesses:    []string{"v1"},
	}); err != nil {
		t.Fatalf("CreateTask(evidence_task): %v", err)
	}

	// 2. Open TWO Accords UPFRONT referencing unfinalized evidence_task (RequiredAttester deferred slots!).
	//    - upfront_manual: attested via Manager.AttestAccordEvidence
	//    - upfront_helper: attested via ls.attestDeferredAccordsForTaskLocked
	for _, gid := range []string{"upfront_manual", "upfront_helper"} {
		if _, err := mgr.OpenAccord(OpenAccordRequest{
			SwarmID:       sid,
			CallerConvID:  coordConv,
			GateID:        gid,
			Purpose:       "Upfront AccordGate waiting on deferred evidence_task",
			Voters:        []string{"v1", "v2"},
			EvidenceTasks: []string{"evidence_task"},
			Options: []AccordOptionSpec{
				{ID: "proceed", Title: "Proceed", RequireEvidenceTasks: []string{"evidence_task"}, RequireAccepted: true, RequireNoWitnessDissent: true},
				{ID: "abort", Title: "Abort"},
			},
		}); err != nil {
			t.Fatalf("OpenAccord(%s) with deferred unfinalized evidence_task failed: %v", gid, err)
		}
	}

	// 3. Declare downstream_task gated on upfront_manual=proceed UPFRONT!
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:          sid,
		CallerConvID:     coordConv,
		Name:             "downstream_task",
		Purpose:          "Execute after upfront_manual=proceed",
		GateDependencies: []TaskGateDepSpec{{GateID: "upfront_manual", RequiredPhase: nex.AccordPhaseDecided, OptionID: "proceed"}},
	}); err != nil {
		t.Fatalf("CreateTask(downstream_task): %v", err)
	}
	live, _ := mgr.getLive(sid)
	live.mu.Lock()
	mutateTaskForTest(live, "downstream_task", func(task *TaskRecord) { task.Status = accordTaskStatusWaitingGate })
	live.mu.Unlock()

	// 4. Voters cast all ballots on upfront_manual BEFORE evidence_task finishes!
	//    AutoResolve MUST wait until deferred evidence is attested (must NOT deadlock prematurely!).
	for _, vn := range []string{"v1", "v2"} {
		rec, err := mgr.CastAccordBallot(CastBallotRequest{
			SwarmID: sid, CallerConvID: convs[vn], GateID: "upfront_manual",
			OptionID: "proceed", Rationale: "Approve pending verified benchmark",
		})
		if err != nil {
			t.Fatalf("ballot %s on upfront_manual: %v", vn, err)
		}
		if rec.Phase != nex.AccordPhaseOpen {
			t.Fatalf("expected upfront_manual to remain open until deferred evidence is attested, got phase=%s", rec.Phase)
		}
	}

	// 5. Complete and finalize evidence_task.
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "evidence_task", Assignee: "w1", Witness: "v1",
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: convs["w1"], TaskName: "evidence_task", Content: "p99=12ms OK",
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: sid, CallerConvID: convs["v1"], TaskName: "evidence_task", Dissent: false, Assessment: "Verified p99",
	}); err != nil {
		t.Fatalf("WitnessReview: %v", err)
	}
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "evidence_task", Outcome: "accept", Reason: "Benchmark passed",
	}); err != nil {
		t.Fatalf("ResolveTask: %v", err)
	}

	// 6. ResolveTask automatically calls attestDeferredAccordsForTaskLocked:
	//    - upfront_manual already had all ballots -> auto-attested, auto-resolved to decided/proceed, unlocked downstream_task!
	//    - upfront_helper has no ballots yet -> auto-attested and still open awaiting ballots!
	snap, _ := mgr.GetSwarm(sid)
	if snap.Accords["upfront_manual"].Phase != nex.AccordPhaseDecided || snap.Accords["upfront_manual"].Outcome == nil || snap.Accords["upfront_manual"].Outcome.WinningOptionID != "proceed" {
		t.Fatalf("expected upfront_manual auto-attested and resolved to decided/proceed on ResolveTask, got %+v", snap.Accords["upfront_manual"])
	}
	if snap.Tasks["downstream_task"].Status != TaskStatusUnclaimed {
		t.Fatalf("expected downstream_task unlocked to unclaimed, got %s", snap.Tasks["downstream_task"].Status)
	}

	// Idempotent AttestAccordEvidence call on already auto-attested/resolved upfront_manual succeeds cleanly.
	attRec, err := mgr.AttestAccordEvidence(sid, coordConv, "upfront_manual", "evidence_task")
	if err != nil {
		t.Fatalf("idempotent AttestAccordEvidence: %v", err)
	}
	if attRec.Phase != nex.AccordPhaseDecided || attRec.Outcome == nil || attRec.Outcome.WinningOptionID != "proceed" {
		t.Fatalf("expected idempotent AttestAccordEvidence to return decided/proceed, got %+v", attRec)
	}

	// 7. Re-invoking deferred attestation off-lock is idempotent (already attested on both Accords).
	mgr.attestTaskEvidenceIfDeferred(live, "evidence_task")
	releaseOp, opErr := mgr.lockAccordOperation(live, "upfront_helper")
	if opErr != nil {
		t.Fatalf("lockAccordOperation(upfront_helper): %v", opErr)
	}
	applied, _, _, _, err := mgr.attestV3AccordEvidenceOffLock(live, "upfront_helper", "evidence_task")
	releaseOp()
	if err != nil {
		t.Fatalf("attestV3AccordEvidenceOffLock: %v", err)
	}
	if applied {
		t.Fatalf("expected 0 newly attested gates (already auto-attested during ResolveTask), got applied=true")
	}
	// Now cast ballots on upfront_helper -> auto-resolves immediately!
	for _, vn := range []string{"v1", "v2"} {
		if _, err := mgr.CastAccordBallot(CastBallotRequest{
			SwarmID: sid, CallerConvID: convs[vn], GateID: "upfront_helper",
			OptionID: "proceed", Rationale: "Proceed after auto-attest",
		}); err != nil {
			t.Fatalf("ballot upfront_helper %s: %v", vn, err)
		}
	}

	// Offline cryptographic verification across evidence_task + both deferred Accords + GoalPlan!
	proofs, err := mgr.VerifySwarmProofs(sid, false)
	if err != nil || !proofs.AllVerified || !proofs.GoalPlanVerified || proofs.TotalChecked != 4 {
		t.Fatalf("VerifySwarmProofs failed: %+v err=%v", proofs, err)
	}
}

func TestAccord_Phase4RolesVetoOverrideMarginAll12GuardsAndBindings(t *testing.T) {
	t.Parallel()
	mgr, _, sid, coordConv, convs := setupAccordTestSwarm(t, "w1", "sec", "sre", "lead", "peer")

	// Finalize ev_pass (accepted, no dissent, gen 1, disposition="continue", slot="output")
	evPass := completeTestTask(t, mgr, sid, coordConv, convs["w1"], convs["sec"], "ev_pass", "w1", "sec", "Security audit passed", false)
	// Finalize ev_dissent (rejected/refused with blocking witness dissent)
	completeTestTaskWithOutcome(t, mgr, sid, coordConv, convs["w1"], convs["sre"], "ev_dissent", "w1", "sre", "SRE noted caveat", true, "reject", "refuse")
	// Declare ev_unattested (deferred, never attested so GuardNotAttested passes!)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "ev_unattested", Purpose: "Optional unattested check",
	}); err != nil {
		t.Fatalf("CreateTask(ev_unattested): %v", err)
	}

	// Build a valid ProtocolSpecV3 for BindingProtocolSpecV3 test.
	live, _ := mgr.getLive(sid)
	live.mu.Lock()
	_, coordPub, _, _ := live.vault.Identity(RoleCoordinator)
	_, w1Pub, _, _ := live.vault.Identity("w1")
	_, secPub, _, _ := live.vault.Identity("sec")
	goalID := live.aggregate.NexumGoalID()
	live.mu.Unlock()

	boundProtoSpec := &nex.ProtocolSpecV3{
		Version:      nex.ProtocolVersionV3,
		ProtocolID:   nex.Hash("bound-proto-v3-1"),
		Nonce:        "bound-proto-1",
		Purpose:      "Execute follow-up protocol",
		Participants: []nex.Public{coordPub, w1Pub, secPub},
		Stages: []nex.StageSpec{
			{
				ID:               "work",
				Name:             "Execute follow-up protocol",
				Kind:             nex.StageKindWork,
				Entry:            true,
				Terminal:         true,
				Quorum:           &nex.WitnessQuorum{RequiredM: 1, TotalN: 1},
				AllowedWorkers:   []string{w1Pub.ID()},
				AllowedWitnesses: []string{secPub.ID()},
				AllowedDeciders:  []string{coordPub.ID()},
			},
		},
	}

	// Open Accord testing:
	// - VoterRoles, MandatoryRoles, OptionExtraRoles
	// - VetoOverridable=true, OverrideWeight=4, VetoAllowedRoles=["security"]
	// - MinApprovalMarginWeight=2
	// - ALL 12 GuardOps + AnyOf (including member-name ActorID resolution!)
	// - BindingTaskSpec + BindingProtocolSpecV3 + BindingDisposition
	_, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:                 sid,
		CallerConvID:            coordConv,
		GateID:                  "phase4_full",
		Purpose:                 "Test full Nexum v3 Accord rules, 12 GuardOps, veto override, and OptionBindings",
		Voters:                  []string{"sec", "sre", "lead", "peer"},
		Weights:                 map[string]uint64{"sec": 1, "sre": 2, "lead": 2, "peer": 1}, // total weight = 6
		VoterRoles:              map[string][]string{"sec": {"security"}, "sre": {"sre"}, "lead": {"lead", "sre"}, "peer": {"reviewer"}},
		MandatoryRoles:          []nex.RoleRequirement{{Role: "sre", MinApprovals: 1, MinWeight: 2}},
		VetoOverridable:         true,
		OverrideWeight:          4, // > MinApprovalW (3), <= totalWeight (6)
		VetoAllowedRoles:        []string{"security"},
		MinApprovalW:            3,
		MinApprovalMarginWeight: 2,
		EvidenceTasks:           []string{"ev_pass", "ev_dissent", "ev_unattested"},
		Options: []AccordOptionSpec{
			{ID: "opt_task_bound", Title: "TaskSpec-bound option"},
			{ID: "opt_proto_bound", Title: "ProtocolSpecV3-bound option"},
			{ID: "opt_disp_bound", Title: "Disposition-bound option", Disposition: "hold"},
		},
		OptionExtraRoles: map[string][]nex.RoleRequirement{
			"opt_task_bound": {{Role: "lead", MinApprovals: 1, MinWeight: 2}},
		},
		OptionGuards: map[string]nex.OptionGuard{
			// Exercises ALL 12 nex.GuardOp predicates + AnyOf + member-name ActorID resolution!
			"opt_task_bound": {
				AllOf: []nex.EvidencePredicate{
					{EvidenceID: "ev_pass", Op: nex.GuardAttested},
					{EvidenceID: "ev_unattested", Op: nex.GuardNotAttested},
					{EvidenceID: "ev_pass", Op: nex.GuardOutcomeIn, Outcomes: []nex.TaskOutcome{nex.TaskAccepted}},
					{EvidenceID: "ev_pass", Op: nex.GuardArtifactSlot, Outcomes: []nex.TaskOutcome{nex.TaskAccepted}, Slot: "output", Digest: evPass.Result.Artifacts[0].Digest},
					{EvidenceID: "ev_pass", Op: nex.GuardNoWitnessDissent},
					{EvidenceID: "ev_dissent", Op: nex.GuardHasWitnessDissent},
					{EvidenceID: "ev_pass", Op: nex.GuardWitnessReviewed, ActorID: "@sec"},
					{EvidenceID: "ev_pass", Op: nex.GuardWitnessApproved, ActorID: "sec"},
					{EvidenceID: "ev_pass", Op: nex.GuardParticipantPresent, ActorID: "w1"},
					{EvidenceID: "ev_pass", Op: nex.GuardAuthorityMatch, ActorID: RoleCoordinator},
					{EvidenceID: "ev_pass", Op: nex.GuardDispositionIn, Dispositions: []string{"continue"}},
					{EvidenceID: "ev_pass", Op: nex.GuardMinGeneration, MinGeneration: 1},
				},
				AnyOf: []nex.EvidencePredicate{
					{EvidenceID: "ev_dissent", Op: nex.GuardNoWitnessDissent},                                      // false
					{EvidenceID: "ev_pass", Op: nex.GuardOutcomeIn, Outcomes: []nex.TaskOutcome{nex.TaskAccepted}}, // true -> AnyOf passes!
				},
			},
		},
		OptionBindings: map[string]nex.OptionBinding{
			"opt_task_bound": {
				Kind: nex.BindingTaskSpec,
				TaskSpec: &nex.TaskSpec{
					GoalID:  goalID,
					Nonce:   "bound-task-1",
					Purpose: "Execute bound downstream task",
					Scope:   "swarm/bound/task1",
				},
			},
			"opt_proto_bound": {
				Kind:           nex.BindingProtocolSpecV3,
				ProtocolSpecV3: boundProtoSpec,
			},
		},
	})
	if err != nil {
		t.Fatalf("OpenAccord(phase4_full): %v", err)
	}

	// Non-security voter (@peer) trying to veto MUST be rejected (VetoAllowedRoles=["security"])!
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: convs["peer"], GateID: "phase4_full",
		OptionID: "opt_disp_bound", VetoOptionID: "opt_task_bound", VetoEvidenceIDs: []string{"ev_dissent"},
		Rationale: "Unauthorized veto attempt",
	}); err == nil {
		t.Fatalf("expected non-security voter veto to be rejected by VetoAllowedRoles")
	}

	// @sec (weight=1, role=security) dissents & issues OVERRIDABLE veto on opt_task_bound.
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: convs["sec"], GateID: "phase4_full",
		OptionID: "opt_task_bound", Position: nex.BallotDissent,
		VetoOptionID: "opt_task_bound", VetoEvidenceIDs: []string{"ev_dissent"},
		Rationale: "Security caveat (overridable by supermajority >= 4)",
	}); err != nil {
		t.Fatalf("sec veto ballot: %v", err)
	}

	// @sre (w=2), @lead (w=2), @peer (w=1) all approve opt_task_bound -> approveWeight=5 >= OverrideWeight(4),
	// margin = 5 - 1 = 4 >= MinApprovalMarginWeight(2), mandatory roles sre+lead satisfied!
	for _, vn := range []string{"sre", "lead", "peer"} {
		if _, err := mgr.CastAccordBallot(CastBallotRequest{
			SwarmID: sid, CallerConvID: convs[vn], GateID: "phase4_full",
			OptionID: "opt_task_bound", Position: nex.BallotApprove, Rationale: "Supermajority override " + vn,
		}); err != nil {
			t.Fatalf("approve ballot %s: %v", vn, err)
		}
	}

	snap, _ := mgr.GetSwarm(sid)
	rec := snap.Accords["phase4_full"]
	if rec.Phase != nex.AccordPhaseDecided || rec.Outcome == nil || rec.Outcome.WinningOptionID != "opt_task_bound" {
		t.Fatalf("expected phase4_full decided/opt_task_bound via veto override, got %+v", rec)
	}
	if rec.Outcome.WinningBinding == nil || rec.Outcome.WinningBinding.Kind != nex.BindingTaskSpec || rec.Outcome.WinningCommitment == "" {
		t.Fatalf("expected BindingTaskSpec winning binding with commitment, got %+v", rec.Outcome.WinningBinding)
	}
	if len(rec.Outcome.WinningOptionVetoes) != 1 || len(rec.Outcome.WinningOptionDissents) != 1 {
		t.Fatalf("expected 1 overridden veto and 1 minority dissent, got vetoes=%d dissents=%d",
			len(rec.Outcome.WinningOptionVetoes), len(rec.Outcome.WinningOptionDissents))
	}
	var sawOverridden bool
	for _, tl := range rec.Outcome.Tallies {
		if tl.OptionID == "opt_task_bound" && tl.GuardPassed && tl.Vetoed && tl.VetoOverridden && !tl.VetoEffective {
			sawOverridden = true
		}
	}
	if !sawOverridden {
		t.Fatalf("expected opt_task_bound tally to show GuardPassed=true, VetoOverridden=true: %+v", rec.Outcome.Tallies)
	}

	// Verify AccordBundle + TaskHandoffs completely offline!
	proofs, err := mgr.VerifySwarmProofs(sid, false)
	if err != nil || !proofs.AllVerified {
		t.Fatalf("VerifySwarmProofs failed: %+v err=%v", proofs, err)
	}
}
