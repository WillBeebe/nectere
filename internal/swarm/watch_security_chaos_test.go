package swarm

import (
	"encoding/hex"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

// TestWatchSecurityChaos_R00FariGoldenV2_TagMismatchDispatchUnmatchable replays
// r00_fari_golden_v2 where tasks require capability tags that no enrolled worker
// possesses, proving auto-dispatch surfaces a deterministic mismatch diagnostic
// without silent swaps or unrequested claim mutations.
func TestWatchSecurityChaos_R00FariGoldenV2_TagMismatchDispatchUnmatchable(t *testing.T) {
	t0 := time.Date(2026, 12, 23, 14, 0, 0, 0, time.UTC)
	h := newFastHarness(t, withClock(t0), withTiming(10*time.Millisecond, 5*time.Millisecond), withStoppedPromptSupervisor())
	f := h.initSwarm("coord-r00", "r00_fari_golden_v2", "Verify tag mismatch is visible for dispatch_unmatchable escalation", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = true
		r.GuidedReview = true
	})

	wGo := f.spawn("w-go", RoleWorker, "pro", parked, func(r *SpawnMemberRequest) {
		r.CapabilityTags = []string{"go", "unit_test"}
	})
	v1 := f.spawn("ver-r00", RoleVerifier, "opus-high", parked)

	f.task("r00_fari_golden_v2", "Execute golden v2 Fari verification task", func(r *CreateTaskRequest) {
		r.CapabilityTags = []string{"fari_v5", "golden_v2"}
		r.Witnesses = []string{v1.Name}
	})

	// Explicit claim by mismatched worker MUST fail with capability_tags mismatch.
	_, err := f.mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "r00_fari_golden_v2",
		Assignee:     wGo.Name,
	})
	if err == nil || !strings.Contains(err.Error(), "capability_tags") {
		t.Fatalf("ClaimTask(mismatched tags) err = %v, want capability_tags rejection", err)
	}

	// Work-stealing ClaimNextReady MUST NOT hand out the tag-mismatched task.
	next, err := f.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: wGo.ConversationID})
	noErr(t, err, "ClaimNextReady")
	if next.Claimed || !next.QueueEmpty {
		t.Fatalf("mismatched task leaked via ClaimNextReady: %+v", next)
	}

	// Park coordinator cleanly via MarkWait, then run auto-dispatch and stranded detection directly on live swarm.
	if _, wErr := f.mgr.MarkWait(f.id, f.coordConv, "mentions"); wErr != nil {
		t.Fatalf("MarkWait(coord): %v", wErr)
	}
	ls := f.live()
	ls.mu.Lock()
	f.mgr.autoDispatchUnlockedLocked(ls, true)
	diag := ls.readyDispatchErr["r00_fari_golden_v2"]
	cand, strandedOK := f.mgr.inspectStrandedSwarmLocked(ls, false, false)
	ls.mu.Unlock()

	if !strings.Contains(diag, "capability_tags") {
		t.Fatalf("readyDispatchErr[r00_fari_golden_v2] = %q, want required_agent/capability_tags diagnostic", diag)
	}
	if !strandedOK || !strings.Contains(cand.summary, "capability_tags") {
		t.Fatalf("inspectStrandedSwarmLocked ok=%v summary=%q, want visible capability_tags unmatchable diagnostic", strandedOK, cand.summary)
	}

	st := f.state()
	task := st.Tasks["r00_fari_golden_v2"]
	if task == nil || task.Status != TaskStatusUnclaimed || task.Lease != nil {
		t.Fatalf("task must remain unclaimed without swap/lease: %+v", task)
	}
	if gotSent := len(h.ls.sentFor(wGo.ConversationID)); gotSent != 0 {
		t.Fatalf("unexpected LS wakes on unmatchable task: %d", gotSent)
	}
}

// TestWatchSecurityChaos_R02AndN06_PinnedReviewChaosAndCAS validates:
// 1) r02_ctrl_viewpoint and n06_fari_ctrl dropped pinned review re-delivery via remote inspector & fresh progress.
// 2) Stale generation/epoch CAS mismatches fail closed with zero dispatches.
// 3) Concurrent storm deduplicates to 1 DispatchRemoteReview without swaps/SoD/GuidedPin bypass.
func TestWatchSecurityChaos_R02AndN06_PinnedReviewChaosAndCAS(t *testing.T) {
	fx := setupPinnedRemoteReviewSwarm(t, true)
	st := fx.f.state()

	r02Task := st.Tasks["r02_ctrl_viewpoint"]
	n06Task := st.Tasks["n06_fari_ctrl"]
	if r02Task == nil || r02Task.ReviewSlotState == nil || len(r02Task.ReviewSlotState.Slots) != 1 {
		t.Fatalf("missing r02_ctrl_viewpoint ReviewSlotState")
	}
	if n06Task == nil || n06Task.ReviewSlotState == nil || len(n06Task.ReviewSlotState.Slots) != 1 {
		t.Fatalf("missing n06_fari_ctrl ReviewSlotState")
	}
	r02Slot := r02Task.ReviewSlotState.Slots[0]
	n06Slot := n06Task.ReviewSlotState.Slots[0]
	if !r02Slot.GuidedPin || r02Slot.PinnedPrincipalID != fx.verR02.PublicID {
		t.Fatalf("r02 GuidedPin invariant broken: %+v", r02Slot)
	}
	if !n06Slot.GuidedPin || n06Slot.PinnedPrincipalID != fx.verN06.PublicID {
		t.Fatalf("n06 GuidedPin invariant broken: %+v", n06Slot)
	}

	// Stale generation and stale epoch CAS mismatches MUST fail closed as noop_not_pending.
	casCases := []struct {
		name string
		gen  uint64
		ep   uint64
	}{
		{"stale_generation_low", r02Task.Generation - 1, r02Slot.CurrentEpoch},
		{"stale_generation_high", r02Task.Generation + 1, r02Slot.CurrentEpoch},
		{"stale_epoch_zero", r02Task.Generation, 0},
		{"stale_epoch_high", r02Task.Generation, r02Slot.CurrentEpoch + 1},
	}
	inspFed := fx.fed.withInspector()
	inspFed.setTurnStatus(fx.f.id, "r02_ctrl_viewpoint", fx.verR02.Name, RemoteReviewTurnStatus{
		Known:         true,
		Idle:          true,
		State:         "idle",
		ConfirmedDrop: true,
	})
	fx.h.mgr.SetFederationDispatcher(inspFed)

	for _, tc := range casCases {
		res, err := fx.h.mgr.ProbeSilentReviewSlot(
			fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name,
			tc.gen, tc.ep, "cas-neg-"+tc.name,
		)
		noErr(t, err, tc.name)
		wantEq(t, res.Action, "noop_not_pending", tc.name+" stale CAS must fail closed")
	}
	wantEq(t, len(fx.fed.reviewCalls()), 0, "stale CAS probes must never dispatch")

	// Sibling/worker swap attempts MUST fail closed even with valid generation/epoch.
	for _, impostor := range []string{fx.verSib.Name, fx.verN06.Name, fx.w1.Name, "", "@" + fx.verR02.Name} {
		res, err := fx.h.mgr.ProbeSilentReviewSlot(
			fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, impostor,
			r02Task.Generation, r02Slot.CurrentEpoch, "swap-attempt-"+impostor,
		)
		noErr(t, err, "swap attempt "+impostor)
		wantEq(t, res.Action, "noop_not_pending", "swap attempt must not bypass GuidedPin/SoD")
	}
	wantEq(t, len(fx.fed.reviewCalls()), 0, "swap attempts must never dispatch")

	// Concurrent probe storm on dropped r02_ctrl_viewpoint MUST emit exactly 1 DispatchRemoteReview.
	entered := make(chan struct{})
	release := make(chan struct{})
	fx.fed.enteredReviewCh = entered
	fx.fed.releaseReviewCh = release
	fx.fed.blockReviewOnce.Store(true)
	const stormN = 10
	var wg sync.WaitGroup
	actions := make([]string, stormN)
	errs := make([]error, stormN)
	for i := range stormN {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			res, err := fx.h.mgr.ProbeSilentReviewSlot(
				fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name,
				r02Task.Generation, r02Slot.CurrentEpoch, "r02-storm-effect",
			)
			actions[idx] = res.Action
			errs[idx] = err
		}(i)
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for single concurrent r02 probe to enter DispatchRemoteReview")
	}
	close(release)
	wg.Wait()

	var redispatched, runningOK int
	for i := range stormN {
		noErr(t, errs[i], "storm probe err")
		switch actions[i] {
		case "redispatched_remote":
			redispatched++
		case "running_ok":
			runningOK++
		default:
			t.Fatalf("unexpected storm action[%d] = %q", i, actions[i])
		}
	}
	wantEq(t, redispatched, 1, "exactly 1 winner redispatched under storm")
	wantEq(t, runningOK, stormN-1, "remaining callers deduplicated cleanly")
	waitFor(t, 2*time.Second, "r02 review call recorded", func() bool {
		return len(fx.fed.reviewCalls()) == 1
	})

	// n06_fari_ctrl recovery after restart via fresh RemoteTaskProgressSnapshot (CASCADE_RUN_STATUS_IDLE).
	mgr2 := fx.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker())
	mgr2.SetLineageClockForTests(fx.h.now)
	mgr2.SetFederationDispatcher(fx.fed)
	fx.h.advance(5 * time.Second)
	mgr2.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
		SwarmID:    fx.f.id,
		MemberName: fx.verN06.Name,
		TaskName:   "n06_fari_ctrl",
		ConvID:     fx.verN06.ConversationID,
		Peer:       fx.verN06.ComlinkPeer,
		Status:     "CASCADE_RUN_STATUS_IDLE",
		Generation: n06Task.Generation,
		ObservedAt: fx.h.now(),
	})
	resN06, err := mgr2.ProbeSilentReviewSlot(
		fx.h.ctx, fx.f.id, "n06_fari_ctrl", fx.slotN06ID, fx.verN06.Name,
		n06Task.Generation, n06Slot.CurrentEpoch, "n06-recover-1",
	)
	noErr(t, err, "ProbeSilentReviewSlot(n06_fari_ctrl)")
	wantEq(t, resN06.Action, "redispatched_remote", "n06_fari_ctrl dropped review should re-deliver")

	waitFor(t, 2*time.Second, "n06 DispatchRemoteReview recorded", func() bool {
		return len(fx.fed.reviewCalls()) == 2
	})
	calls := fx.fed.reviewCalls()
	gotN06 := calls[1]
	wantEq(t, gotN06.Task.Name, "n06_fari_ctrl", "second dispatch task")
	wantEq(t, gotN06.Member.PublicID, fx.verN06.PublicID, "pinned n06 PublicID preserved")
	wantEq(t, string(gotN06.RawBytes), fx.n06Content, "n06 deliverable preserved")
}

// TestWatchSecurityChaos_GatePreregFreeze_RemoteDRPVoterRejection verifies
// gate-prereg-freeze: remote Comlink DRP members without a negotiated nex_accord_vote
// manifest MUST be rejected at Accord open across all voter sources with zero
// state, goal-plan, custody, board, or wake side effects.
func TestWatchSecurityChaos_GatePreregFreeze_RemoteDRPVoterRejection(t *testing.T) {
	t0 := time.Date(2026, 12, 23, 14, 0, 0, 0, time.UTC)
	h := newFastHarness(t, withClock(t0), withTiming(10*time.Millisecond, 5*time.Millisecond), withFed(), withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("coord-gate-prereg", "gate-prereg-freeze", "Reject remote DRP Accord voters fail-closed", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.GuidedReview = true
	})

	vLocal := f.spawn("v_local", RoleVerifier, "opus-high", parked)
	remDRP := f.spawn("rem_drp_verifier", RoleVerifier, "opus-high", func(r *SpawnMemberRequest) {
		r.Transport = TransportComlink
		r.ComlinkPeer = "peer-drp-freeze-1"
		r.CapabilityTags = []string{"nex_accord_vote", "accord_vote", "gate_witness"}
		r.Permissions = []string{PermitAssignWitnesses, PermitExternalEffects}
	})
	wLocal := f.spawn("w_local", RoleWorker, "pro", parked)
	f.task("t_freeze_witness", "Task with remote DRP witness", func(r *CreateTaskRequest) {
		r.Witnesses = []string{remDRP.Name}
	})
	f.claim("t_freeze_witness", wLocal.Name)

	opts := []AccordOptionSpec{
		{ID: "freeze_yes", Title: "Approve"},
		{ID: "freeze_no", Title: "Reject"},
	}

	rejectReqs := []OpenAccordRequest{
		{
			GateID: "gate-prereg-freeze", Purpose: "Explicit remote DRP voter", Privacy: nex.BallotPrivacyTwoPhaseSealed,
			Voters: []string{vLocal.Name, remDRP.Name}, Options: opts,
		},
		{
			GateID: "gate-prereg-freeze-sub", Purpose: "Subcommittee remote DRP", Privacy: nex.BallotPrivacyPublic,
			Voters: []string{vLocal.Name}, SubcommitteeMembers: []string{remDRP.Name}, Options: opts,
		},
		{
			GateID: "gate-prereg-freeze-derived", Purpose: "Derived remote DRP witness", Privacy: nex.BallotPrivacyTwoPhaseSealed,
			DeriveFromTasks: []string{"t_freeze_witness"}, Options: opts,
		},
	}

	for _, r := range rejectReqs {
		beforeSnap := f.mgr.GetSwarmOrNil(f.id)
		discBefore, err := f.mgr.DiscoverSwarmGoal(f.id)
		noErr(t, err, "DiscoverSwarmGoal before")
		_, seqBefore, err := f.mgr.ReadBoard(f.id, f.coordConv, 0, "", "", "", 100)
		noErr(t, err, "ReadBoard before")
		sentBefore := len(h.ls.sentAll())

		req := r
		req.SwarmID = f.id
		req.CallerConvID = f.coordConv
		ac, openErr := f.mgr.OpenAccord(req)
		if openErr == nil || ac != nil {
			t.Fatalf("gate-prereg-freeze: expected remote DRP rejection for %s, got ac=%+v err=%v", r.GateID, ac, openErr)
		}
		if !strings.Contains(openErr.Error(), "nex_accord_vote") {
			t.Fatalf("expected nex_accord_vote reason, got %v", openErr)
		}
		assertNoOpenAccordSideEffects(t, f, r.GateID, len(beforeSnap.Accords), beforeSnap.NexumPlanHead, discBefore.Height, seqBefore, sentBefore)
	}

	// Local verifier opens gate cleanly once remote DRP is excluded.
	ac, err := f.mgr.OpenAccord(OpenAccordRequest{
		SwarmID: f.id, CallerConvID: f.coordConv,
		GateID: "gate-prereg-freeze-local", Purpose: "Local verified gate",
		Privacy: nex.BallotPrivacyPublic, Voters: []string{vLocal.Name}, Options: opts,
	})
	noErr(t, err, "local OpenAccord")
	if ac == nil || !slices.Equal(ac.Voters, []string{vLocal.Name}) {
		t.Fatalf("unexpected local accord voters: %+v", ac)
	}
}

// TestWatchSecurityChaos_ForgedSignedLineageRejected verifies forged parent swarm
// references, forged DelegationGrant signatures, and unauthorized caller nesting fail closed.
func TestWatchSecurityChaos_ForgedSignedLineageRejected(t *testing.T) {
	t0 := time.Date(2026, 12, 23, 14, 0, 0, 0, time.UTC)
	h := newFastHarness(t, withClock(t0), withTiming(10*time.Millisecond, 5*time.Millisecond), withStoppedPromptSupervisor())

	parent := h.initSwarm("coord-parent", "Parent Root", "Signed lineage verification root", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	v1 := parent.spawn("v1", RoleVerifier, "opus-high", parked)
	w1 := parent.spawn("w1", RoleWorker, "pro", parked)
	parent.task("t_parent", "Parent leased task", func(r *CreateTaskRequest) {
		r.Witnesses = []string{v1.Name}
	})
	claimed := parent.claim("t_parent", w1.Name)

	lsParent := parent.live()
	_, w1Pub, ok, err := lsParent.vault.Identity("w1")
	wantTrue(t, err == nil && ok, "w1 vault identity")

	signedGrant, _, err := signDelegationGrant(lsParent.vault, RoleCoordinator, DelegationGrant{
		Version:           1,
		RootSwarmID:       parent.id,
		ParentSwarmID:     parent.id,
		ParentGoalID:      parent.state().NexumGoalID,
		ParentTaskID:      claimed.TaskID,
		ParentGeneration:  claimed.Generation,
		DelegatePubID:     w1Pub.ID(),
		ChildSwarmID:      "swm-child-signed-test",
		Depth:             1,
		PathEnvelope:      []string{"internal/**"},
		Policy:            defaultRecursionPolicy(),
		RemoteMemberQuota: 4,
	})
	noErr(t, err, "signDelegationGrant")
	noErr(t, VerifyDelegationGrant(&signedGrant, &signedGrant.ParentAuthorityPub, t0), "valid signed DelegationGrant")

	// Tampered ParentSwarmID breaks signature verification.
	forgedParent := signedGrant
	forgedParent.ParentSwarmID = "swm-forged-parent-0000"
	if err := VerifyDelegationGrant(&forgedParent, &signedGrant.ParentAuthorityPub, t0); err == nil {
		t.Fatal("VerifyDelegationGrant accepted forged ParentSwarmID")
	}

	// Tampered SignatureHex fails verification.
	forgedSig := signedGrant
	sigBytes, _ := hex.DecodeString(forgedSig.SignatureHex)
	sigBytes[0] ^= 0xff
	forgedSig.SignatureHex = hex.EncodeToString(sigBytes)
	if err := VerifyDelegationGrant(&forgedSig, &signedGrant.ParentAuthorityPub, t0); err == nil {
		t.Fatal("VerifyDelegationGrant accepted corrupted signature")
	}

	// InitSwarm nesting with non-existent / forged ParentSwarmID from an un-leased caller must fail closed.
	stranger := parent.spawn("w_unleased", RoleWorker, "pro", parked)
	_, err = h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
		Title:             "Forged Child",
		GoalPurpose:       "Attempt unauthorized parent attachment",
		CoordinatorConvID: stranger.ConversationID,
		ParentSwarmID:     parent.id,
		ParentTaskName:    "t_parent",
		ReadOnly:          true,
	})
	if err == nil {
		t.Fatal("InitSwarm unexpectedly allowed un-leased member to attach child to ParentSwarmID")
	}
	_, err = h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
		Title:             "Phantom Parent Child",
		GoalPurpose:       "Attempt nonexistent parent attachment",
		CoordinatorConvID: w1.ConversationID,
		ParentSwarmID:     "swm-nonexistent-forged-parent",
		ParentTaskName:    "t_parent",
		ReadOnly:          true,
	})
	if err == nil {
		t.Fatal("InitSwarm unexpectedly allowed nonexistent forged ParentSwarmID")
	}
}
