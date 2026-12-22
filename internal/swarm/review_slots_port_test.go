package swarm

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestReviewSlots_SerializedVerdictVsRepairRace(t *testing.T) {
	h := newTestHarness(t, withNoLS())
	f := h.initSwarm("conv-coord-slot-race", "Serialized Slot Race Test",
		"Verify concurrent WitnessReview vs RepairPendingSlot on the same slot serializes cleanly with no duplicate verdict or split brain",
		func(r *InitSwarmRequest) { r.AutoSettle = true })

	w1 := f.spawn("w1", RoleWorker, "pro")
	vA := f.spawn("ver-a", RoleVerifier, "opus-high", func(r *SpawnMemberRequest) { r.StartParked = true })
	vB := f.spawn("ver-b", RoleVerifier, "pro", func(r *SpawnMemberRequest) { r.StartParked = true })
	vC := f.spawn("ver-c", RoleVerifier, "pro", func(r *SpawnMemberRequest) { r.StartParked = true })

	f.task("t_race", "Concurrent verdict vs repair race", func(r *CreateTaskRequest) {
		r.Witnesses = []string{vA.Name, vB.Name}
	})
	f.claim("t_race", w1.Name)
	f.report("w1", "t_race", "race deliverable")
	f.review(vA.Name, "t_race", false, "slot-1 ok")

	noErr(t, h.mgr.MarkReviewerConfirmedLoss(f.id, "t_race", vB.Name, "simulated_race_loss", nex.TransitionReasonConfirmedTerminalLoss), "MarkReviewerConfirmedLoss")
	snap, err := h.mgr.ReviewPort().SnapshotReviews(h.ctx, evnectere.ReviewScope{SwarmID: f.id, TaskName: "t_race"})
	noErr(t, err, "SnapshotReviews")
	var slotB evnectere.ReviewSlotProjection
	for _, sl := range snap.Slots {
		if sl.Slot.SlotID == "slot-2" {
			slotB = sl
		}
	}
	req, err := evnectere.NewRepairPendingSlotRequest("eff-race-1", slotB.Subject, slotB.Slot, slotB.Epoch, slotB.CurrentAssignment.AssignmentID, "race_loss")
	noErr(t, err, "NewRepairPendingSlotRequest")

	// Race ver-b's verdict against RepairPendingSlot on slot-2 concurrently under -race.
	var wg sync.WaitGroup
	var revErr error
	var repRes evnectere.RepairPendingSlotResult
	var repErr error
	start := make(chan struct{})
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		_, revErr = h.mgr.WitnessReview(WitnessReviewRequest{
			SwarmID: f.id, CallerConvID: vB.ConversationID, TaskName: "t_race",
			Dissent: false, Assessment: "racing approval from ver-b",
		})
	}()
	go func() {
		defer wg.Done()
		<-start
		repRes, repErr = h.mgr.ReviewPort().RepairPendingSlot(h.ctx, req)
	}()
	close(start)
	wg.Wait()

	// Exactly one winner: either ver-b's verdict won (repair -> already_filled or transient busy),
	// OR repair won (ver-b arrived late and was fenced in LateAuditVerdicts while slot-2 moved to ver-c).
	st := f.state().Tasks["t_race"]
	if st.Status == TaskStatusAccepted {
		// Verdict won first: repair must NOT have applied a replacement!
		if repErr == nil && repRes.Outcome == evnectere.RepairApplied {
			t.Fatalf("both verdict and repair applied simultaneously: rep=%+v", repRes)
		}
	} else {
		// Repair won (or busy retry): verify no duplicate counted verdicts on slot-2 and consistent epoch.
		wantEq(t, st.Generation, uint64(1), "generation stayed 1")
		if repErr == nil && repRes.Outcome == evnectere.RepairApplied {
			wantEq(t, repRes.ReviewerID, vC.Name, "slot-2 repaired to ver-c")
			// Complete with ver-c and verify cold settlement!
			f.review(vC.Name, "t_race", false, "replacement approval after race")
			wantEq(t, f.state().Tasks["t_race"].Status, TaskStatusAccepted, "task accepted after replacement review")
		} else if revErr == nil {
			wantEq(t, f.state().Tasks["t_race"].Status, TaskStatusAccepted, "task accepted after racing verdict")
		}
	}
	sett, _, err := h.mgr.ExportReviewSlotSettlement(f.id, "t_race")
	noErr(t, err, "ExportReviewSlotSettlement")
	slotSt, err := h.mgr.ReviewSlotTaskSnapshot(f.id, "t_race")
	noErr(t, err, "ReviewSlotTaskSnapshot")
	finalTask := f.state().Tasks["t_race"]
	_, vErr := nex.VerifyReviewSlotSettlement(sett, nex.ReviewSlotSettlementPins{
		ExpectedAuthority:      slotSt.AuthorityPub.ID(),
		ExpectedTaskID:         finalTask.TaskID,
		ExpectedWorkGeneration: 1,
	})
	noErr(t, vErr, "VerifyReviewSlotSettlement")
}

func TestReviewSlots_HealerInPlacePreservesSiblingVerdictAndRestartRehydrates(t *testing.T) {
	dataDir := t.TempDir()
	mgr1, err := NewManager(nil, dataDir, dataDir, nil)
	noErr(t, err, "NewManager(1)")
	ctx := context.Background()

	sw, err := mgr1.InitSwarm(ctx, InitSwarmRequest{
		Title: "Healer InPlace + Restart Rehydrate", GoalPurpose: "Verify healer in-place swap & restart recovery",
		CoordinatorConvID: "conv-coord-restart", AutoSettle: true,
	})
	noErr(t, err, "InitSwarm")
	spawn := func(name, role, model string) *MemberRecord {
		m, sErr := mgr1.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: sw.SwarmID, CallerConvID: "conv-coord-restart", Name: name, Role: role, Model: model,
			Brief:       "member " + name,
			StartParked: role == RoleVerifier,
		})
		noErr(t, sErr, "spawn "+name)
		return m
	}
	healer := spawn("h1", RoleHealer, "")
	w1 := spawn("w1", RoleWorker, "pro")
	vA := spawn("ver-a", RoleVerifier, "opus-high")
	vB := spawn("ver-b", RoleVerifier, "pro")
	vC := spawn("ver-c", RoleVerifier, "pro")

	_, err = mgr1.CreateTask(CreateTaskRequest{
		SwarmID: sw.SwarmID, CallerConvID: "conv-coord-restart", Name: "t_inplace",
		Purpose: "Sibling verdict preserved across healer in-place swap and restart", Witnesses: []string{vA.Name, vB.Name},
	})
	noErr(t, err, "CreateTask")
	_, err = mgr1.ClaimTask(ClaimTaskRequest{SwarmID: sw.SwarmID, CallerConvID: "conv-coord-restart", TaskName: "t_inplace", Assignee: w1.Name})
	noErr(t, err, "ClaimTask")
	_, err = mgr1.ReportWork(ReportWorkRequest{SwarmID: sw.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t_inplace", Content: "in-place artifact"})
	noErr(t, err, "ReportWork")
	_, err = mgr1.WitnessReview(WitnessReviewRequest{SwarmID: sw.SwarmID, CallerConvID: vA.ConversationID, TaskName: "t_inplace", Dissent: false, Assessment: "slot-1 verified"})
	noErr(t, err, "WitnessReview(A)")

	origA, err := mgr1.ReviewSlotVerdictCanonicalBytes(sw.SwarmID, "t_inplace", "slot-1")
	noErr(t, err, "ReviewSlotVerdictCanonicalBytes(A)")

	// Confirm ver-b dead, then healer swaps ver-b -> ver-c in place (preserving slot-1 verdict).
	_, err = mgr1.KillMember(ctx, sw.SwarmID, "conv-coord-restart", vB.Name, false)
	noErr(t, err, "KillMember(ver-b)")
	swapRes, err := mgr1.SwapStalledWitness(ctx, SwapStalledWitnessRequest{
		SwarmID: sw.SwarmID, CallerConvID: healer.ConversationID, TaskName: "t_inplace",
		StalledWitness: vB.Name, ReplacementWitness: vC.Name, Reason: "ver-b confirmed dead",
	})
	noErr(t, err, "SwapStalledWitness(in-place)")
	wantEq(t, swapRes.PriorGeneration, uint64(1), "prior gen")
	wantEq(t, swapRes.NewGeneration, uint64(1), "in-place swap keeps gen == 1")
	wantEq(t, swapRes.ReplacementWitness, vC.Name, "replacement")

	// Restart Manager from disk to verify durable ReviewSlotState rehydration!
	mgr1.Close()
	mgr2, err := NewManager(nil, dataDir, dataDir, nil)
	noErr(t, err, "NewManager(2)")
	defer mgr2.Close()

	afterRestartA, err := mgr2.ReviewSlotVerdictCanonicalBytes(sw.SwarmID, "t_inplace", "slot-1")
	noErr(t, err, "ReviewSlotVerdictCanonicalBytes after restart")
	if !bytes.Equal(origA, afterRestartA) {
		t.Fatalf("slot-1 verdict bytes changed across in-place swap + manager restart")
	}

	// Complete review with replacement C after restart -> auto-settles and verifies offline!
	_, err = mgr2.WitnessReview(WitnessReviewRequest{
		SwarmID: sw.SwarmID, CallerConvID: vC.ConversationID, TaskName: "t_inplace",
		Dissent: false, Assessment: "slot-2 replacement verified after restart",
	})
	noErr(t, err, "WitnessReview(C) after restart")
	snap, ok := mgr2.GetSwarm(sw.SwarmID)
	wantTrue(t, ok && snap.Tasks["t_inplace"].Status == TaskStatusAccepted, "expected accepted after restart")
	wantEq(t, snap.Tasks["t_inplace"].Generation, uint64(1), "generation == 1 after restart settlement")

	sett, _, err := mgr2.ExportReviewSlotSettlement(sw.SwarmID, "t_inplace")
	noErr(t, err, "ExportReviewSlotSettlement after restart")
	slotSt, err := mgr2.ReviewSlotTaskSnapshot(sw.SwarmID, "t_inplace")
	noErr(t, err, "ReviewSlotTaskSnapshot after restart")
	_, vErr := nex.VerifyReviewSlotSettlement(sett, nex.ReviewSlotSettlementPins{
		ExpectedAuthority:      slotSt.AuthorityPub.ID(),
		ExpectedTaskID:         snap.Tasks["t_inplace"].TaskID,
		ExpectedWorkGeneration: 1,
	})
	noErr(t, vErr, "VerifyReviewSlotSettlement after restart")
}

func TestReviewPort_CrashBeforeWakePersistedAndReconciledOnRestart(t *testing.T) {
	dataDir := t.TempDir()
	mgr1, err := NewManager(nil, dataDir, dataDir, nil)
	noErr(t, err, "NewManager(1)")
	ctx := context.Background()

	sw, err := mgr1.InitSwarm(ctx, InitSwarmRequest{
		Title: "Crash Before Wake Restart", GoalPurpose: "Verify WakePending persisted in repairs.json and reconciled on restart",
		CoordinatorConvID: "conv-coord-wake-restart", AutoSettle: true,
	})
	noErr(t, err, "InitSwarm")
	w1, err := mgr1.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sw.SwarmID, CallerConvID: "conv-coord-wake-restart", Name: "w1", Role: RoleWorker, Model: "pro", Brief: "worker w1"})
	noErr(t, err, "spawn w1")
	vA, err := mgr1.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sw.SwarmID, CallerConvID: "conv-coord-wake-restart", Name: "ver-a", Role: RoleVerifier, Model: "opus-high", Brief: "verifier A", StartParked: true})
	noErr(t, err, "spawn ver-a")
	vB, err := mgr1.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sw.SwarmID, CallerConvID: "conv-coord-wake-restart", Name: "ver-b", Role: RoleVerifier, Model: "pro", Brief: "verifier B", StartParked: true})
	noErr(t, err, "spawn ver-b")
	vC, err := mgr1.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sw.SwarmID, CallerConvID: "conv-coord-wake-restart", Name: "ver-c", Role: RoleVerifier, Model: "pro", Brief: "verifier C", StartParked: true})
	noErr(t, err, "spawn ver-c")

	_, err = mgr1.CreateTask(CreateTaskRequest{SwarmID: sw.SwarmID, CallerConvID: "conv-coord-wake-restart", Name: "t_wake", Purpose: "Wake recovery", Witnesses: []string{vA.Name, vB.Name}})
	noErr(t, err, "CreateTask")
	_, err = mgr1.ClaimTask(ClaimTaskRequest{SwarmID: sw.SwarmID, CallerConvID: "conv-coord-wake-restart", TaskName: "t_wake", Assignee: w1.Name})
	noErr(t, err, "ClaimTask")
	_, err = mgr1.ReportWork(ReportWorkRequest{SwarmID: sw.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t_wake", Content: "deliverable"})
	noErr(t, err, "ReportWork")
	_, err = mgr1.KillMember(ctx, sw.SwarmID, "conv-coord-wake-restart", vB.Name, false)
	noErr(t, err, "KillMember(ver-b)")

	snap, err := mgr1.ReviewPort().SnapshotReviews(ctx, evnectere.ReviewScope{SwarmID: sw.SwarmID, TaskName: "t_wake"})
	noErr(t, err, "SnapshotReviews")
	var slotB evnectere.ReviewSlotProjection
	for _, sl := range snap.Slots {
		if sl.Slot.SlotID == "slot-2" {
			slotB = sl
		}
	}
	req, err := evnectere.NewRepairPendingSlotRequest("eff-restart-wake-1", slotB.Subject, slotB.Slot, slotB.Epoch, slotB.CurrentAssignment.AssignmentID, "member_killed")
	noErr(t, err, "NewRepairPendingSlotRequest")
	canonDig, err := req.CanonicalDigest()
	noErr(t, err, "CanonicalDigest")

	mgr1.SetReviewPortCrashBeforeWakeHookForTest(func(string) error {
		return errors.New("boom before wake")
	})
	_, repErr := mgr1.ReviewPort().RepairPendingSlot(ctx, req)
	wantTrue(t, repErr != nil && contract.ErrorKindOf(repErr) == contract.ErrKindUnknown, "expected ErrKindUnknown on crash before wake, got %v", repErr)

	// Simulate daemon restart: mgr2 loads repairs.json and calls ReconcilePendingReviewSlotWakes() during startup.
	mgr1.Close()
	mgr2, err := NewManager(nil, dataDir, dataDir, nil)
	noErr(t, err, "NewManager(2)")
	defer mgr2.Close()

	// LookupRepair finds the durable receipt from disk after restart and rejects mismatched digest.
	lk, err := mgr2.ReviewPort().LookupRepair(ctx, evnectere.ReviewScope{SwarmID: sw.SwarmID}, "eff-restart-wake-1", canonDig)
	noErr(t, err, "LookupRepair after restart")
	wantTrue(t, lk.Found && lk.Result != nil && lk.Result.Outcome == evnectere.RepairApplied && lk.Result.ReviewerID == vC.Name, "unexpected lookup after restart: %+v", lk)
	_, conflictErr := mgr2.ReviewPort().LookupRepair(ctx, evnectere.ReviewScope{SwarmID: sw.SwarmID}, "eff-restart-wake-1", "deadbeef")
	wantTrue(t, contract.ErrorKindOf(conflictErr) == contract.ErrKindConflict, "expected ErrKindConflict on digest mismatch, got %v", conflictErr)
	_ = time.Second
}

func TestReviewSlots_SettlementBuildFailureAbortsBeforeCommitResolve(t *testing.T) {
	h := newTestHarness(t, withNoLS())
	f := h.initSwarm("conv-coord-split-brain", "Pre-CommitResolve Settlement Ordering",
		"Verify ReviewSlotSettlement build/verify/artifact failures abort BEFORE finalizing TaskAccepted in Nexum stores",
		func(r *InitSwarmRequest) { r.AutoSettle = false })

	w1 := f.spawn("w1", RoleWorker, "pro")
	vA := f.spawn("ver-a", RoleVerifier, "opus-high", parked)
	vB := f.spawn("ver-b", RoleVerifier, "pro", parked)

	f.task("t_order", "Settlement ordering test", func(r *CreateTaskRequest) {
		r.Witnesses = []string{vA.Name, vB.Name}
	})
	f.claim("t_order", w1.Name)
	f.report(w1.Name, "t_order", "deliverable before settlement failure")
	f.review(vA.Name, "t_order", false, "slot-1 ok")
	f.review(vB.Name, "t_order", false, "slot-2 ok")

	ls := f.live()
	ls.mu.Lock()
	origSlotState := model.CloneReviewSlotTaskState(ls.aggregate.Task("t_order").ReviewSlotState)
	goalID := ls.aggregate.NexumGoalID()
	taskID := ls.aggregate.Task("t_order").TaskID
	protoID := ls.aggregate.Task("t_order").ProtocolID
	// Inject a corrupt SubjectCanonicalJSON + drop cached session so buildAndPersistReviewSlotSettlement fails.
	mutateTaskForTest(ls, "t_order", func(rec *TaskRecord) {
		rec.ReviewSlotState.SubjectCanonicalJSON = []byte("corrupt-subject-json")
	})
	ls.setSlotSession("t_order", nil)
	ls.mu.Unlock()

	_, err := h.mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_order", Outcome: "accept", Reason: "must abort before CommitResolve",
	})
	wantErr(t, err)

	// Nexum protocol & coordination stores MUST remain un-finalized (zero split-brain!).
	wantEq(t, f.state().Tasks["t_order"].Status, TaskStatusReviewed, "task status remains reviewed after pre-commit settlement error")
	stores, _, rel, sErr := ls.residency.Acquire()
	noErr(t, sErr, "Acquire stores")
	view, vErr := stores.Protocols.View(protoID)
	noErr(t, vErr, "Protocols.View")
	wantTrue(t, view.TerminalHead == "" && view.Outcome == "", "protocol must NOT be finalized when ReviewSlotSettlement build fails: %+v", view)
	_, coordErr := stores.Coordination.Result(goalID, taskID, protoID)
	wantTrue(t, errors.Is(coordErr, nex.ErrNotFound), "coordination result must NOT be finalized: err=%v", coordErr)
	rel()

	// Restore valid ReviewSlotState and verify artifact-store write failure ALSO aborts before CommitResolve.
	ls.mu.Lock()
	mutateTaskForTest(ls, "t_order", func(rec *TaskRecord) {
		rec.ReviewSlotState = model.CloneReviewSlotTaskState(origSlotState)
	})
	ls.setSlotSession("t_order", nil)
	artDir := filepath.Join(ls.dir, "artifacts")
	ls.mu.Unlock()

	if os.Geteuid() != 0 {
		noErr(t, os.Chmod(artDir, 0o500), "chmod artifacts read-only")
		t.Cleanup(func() { _ = os.Chmod(artDir, 0o700) })

		_, artErr := h.mgr.ResolveTask(ResolveTaskRequest{
			SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_order", Outcome: "accept", Reason: "must abort on artifact write error",
		})
		wantErr(t, artErr)

		stores, _, rel, sErr = ls.residency.Acquire()
		noErr(t, sErr, "Acquire stores after art write fail")
		view, vErr = stores.Protocols.View(protoID)
		noErr(t, vErr, "Protocols.View after art write fail")
		wantTrue(t, view.TerminalHead == "" && view.Outcome == "", "protocol must NOT be finalized when settlement artifact write fails: %+v", view)
		_, coordErr = stores.Coordination.Result(goalID, taskID, protoID)
		wantTrue(t, errors.Is(coordErr, nex.ErrNotFound), "coordination result must NOT be finalized after artifact write fail: %v", coordErr)
		rel()
		noErr(t, os.Chmod(artDir, 0o700), "restore artifacts writable")
	}

	// Now valid ResolveTask("accept") succeeds cleanly and verifies offline.
	_, err = h.mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_order", Outcome: "accept", Reason: "clean settlement after transient fault cleared",
	})
	noErr(t, err, "ResolveTask(accept)")
	wantEq(t, f.state().Tasks["t_order"].Status, TaskStatusAccepted, "task accepted")
	sett, _, err := h.mgr.ExportReviewSlotSettlement(f.id, "t_order")
	noErr(t, err, "ExportReviewSlotSettlement")
	slotSt, err := h.mgr.ReviewSlotTaskSnapshot(f.id, "t_order")
	noErr(t, err, "ReviewSlotTaskSnapshot")
	_, vErr = nex.VerifyReviewSlotSettlement(sett, nex.ReviewSlotSettlementPins{
		ExpectedAuthority:      slotSt.AuthorityPub.ID(),
		ExpectedTaskID:         taskID,
		ExpectedWorkGeneration: 1,
	})
	noErr(t, vErr, "VerifyReviewSlotSettlement")
}

func TestReviewPort_StrictCrossFamilyDiversityAndFallbackExclusion(t *testing.T) {
	h := newTestHarness(t, withNoLS())
	f := h.initSwarm("conv-coord-strict-cf", "Strict Cross-Family Slot Diversity",
		"Verify slot RequiredModelFamily, Quorum.RequiredFamilies, FallbackFrom3P exclusion, and cross-family candidate filtering",
		func(r *InitSwarmRequest) {
			r.RequireStrictCrossFamily = true
			r.AutoSettle = true
		})

	w1 := f.spawn("w1", RoleWorker, "pro")
	vAnth1 := f.spawn("ver-anth-1", RoleVerifier, "opus-high", parked)
	vGoog1 := f.spawn("ver-goog-1", RoleVerifier, "pro", parked)
	_ = f.spawn("ver-goog-2", RoleVerifier, "pro", parked)
	vFallback := f.spawn("ver-fallback", RoleVerifier, "opus-high", parked)
	vAnth2 := f.spawn("ver-anth-2", RoleVerifier, "opus-high", parked)

	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, vFallback.Name, func(m *MemberRecord) { m.FallbackFrom3P = true })
	ls.mu.Unlock()

	f.task("t_cf", "Strict cross-family task", func(r *CreateTaskRequest) {
		r.Witnesses = []string{vAnth1.Name, vGoog1.Name}
	})
	f.claim("t_cf", w1.Name)
	f.report(w1.Name, "t_cf", "strict cross-family artifact")

	// Inspect signed ReviewSubject invariants.
	slotSt, err := h.mgr.ReviewSlotTaskSnapshot(f.id, "t_cf")
	noErr(t, err, "ReviewSlotTaskSnapshot")
	subj, err := nex.DecodeReviewSubjectStrict(slotSt.SubjectCanonicalJSON)
	noErr(t, err, "DecodeReviewSubjectStrict")
	wantEq(t, subj.Quorum.RequiredFamilies, 2, "Quorum.RequiredFamilies")
	wantEq(t, len(subj.Slots), 2, "slot count")
	wantEq(t, subj.Slots[0].RequiredModelFamily, "anthropic", "slot-1 RequiredModelFamily")
	wantEq(t, subj.Slots[1].RequiredModelFamily, "google", "slot-2 RequiredModelFamily")
	for _, ep := range subj.EligiblePrincipals {
		wantTrue(t, ep.ModelFamily != "", "every EligiblePrincipal must have non-empty ModelFamily: %+v", ep)
		wantTrue(t, ep.Principal.ID() != vFallback.PublicID, "FallbackFrom3P verifier must be excluded from EligiblePrincipals")
	}

	// SnapshotReviews must populate SubjectDigest.
	snap, err := h.mgr.ReviewPort().SnapshotReviews(h.ctx, evnectere.ReviewScope{SwarmID: f.id, TaskName: "t_cf"})
	noErr(t, err, "SnapshotReviews")
	var slot1 evnectere.ReviewSlotProjection
	for _, sl := range snap.Slots {
		if sl.Slot.SlotID == "slot-1" {
			slot1 = sl
		}
	}
	wantEq(t, slot1.Subject.SubjectDigest, slotSt.SubjectDigest, "SnapshotReviews populates SubjectDigest")
	wantTrue(t, slot1.Subject.SubjectDigest != "", "SubjectDigest non-empty")

	// Kill ver-anth-1: Nectere must select ver-anth-2 (skipping ver-goog-2 and ver-fallback!).
	_, err = h.mgr.KillMember(h.ctx, f.id, f.coordConv, vAnth1.Name, false)
	noErr(t, err, "KillMember(ver-anth-1)")
	req1, err := evnectere.NewRepairPendingSlotRequest("eff-cf-1", slot1.Subject, slot1.Slot, slot1.Epoch, slot1.CurrentAssignment.AssignmentID, "anth1_killed")
	noErr(t, err, "NewRepairPendingSlotRequest(1)")
	res1, err := h.mgr.ReviewPort().RepairPendingSlot(h.ctx, req1)
	noErr(t, err, "RepairPendingSlot(1)")
	wantEq(t, res1.Outcome, evnectere.RepairApplied, "repair 1 applied")
	wantEq(t, res1.ReviewerID, vAnth2.Name, "Nectere selected cross-family reserve ver-anth-2")

	// Kill ver-anth-2 as well: ver-goog-2 is still alive, but Nectere MUST refuse to put a Google verifier in the Anthropic slot!
	_, err = h.mgr.KillMember(h.ctx, f.id, f.coordConv, vAnth2.Name, false)
	noErr(t, err, "KillMember(ver-anth-2)")
	snap2, err := h.mgr.ReviewPort().SnapshotReviews(h.ctx, evnectere.ReviewScope{SwarmID: f.id, TaskName: "t_cf"})
	noErr(t, err, "SnapshotReviews(2)")
	for _, sl := range snap2.Slots {
		if sl.Slot.SlotID == "slot-1" {
			slot1 = sl
		}
	}
	req2, err := evnectere.NewRepairPendingSlotRequest("eff-cf-2", slot1.Subject, slot1.Slot, slot1.Epoch, slot1.CurrentAssignment.AssignmentID, "anth2_killed")
	noErr(t, err, "NewRepairPendingSlotRequest(2)")
	res2, err := h.mgr.ReviewPort().RepairPendingSlot(h.ctx, req2)
	noErr(t, err, "RepairPendingSlot(2)")
	wantEq(t, res2.Outcome, evnectere.RepairBlocked, "must block rather than break cross-family diversity with ver-goog-2")
}

func TestReviewPort_DisqualifiedPrincipalSkippedAcrossRepeatedRepairs(t *testing.T) {
	h := newTestHarness(t, withNoLS())
	f := h.initSwarm("conv-coord-disq", "Disqualified Principal Skip",
		"Verify live non-killed prior principals recorded in TransitionHistoryJSON are skipped on subsequent repairs",
		func(r *InitSwarmRequest) { r.AutoSettle = true })

	w1 := f.spawn("w1", RoleWorker, "pro")
	vA := f.spawn("ver-a", RoleVerifier, "opus-high", parked)
	vB := f.spawn("ver-b", RoleVerifier, "pro", parked)
	vC := f.spawn("ver-c", RoleVerifier, "pro", parked)
	vD := f.spawn("ver-d", RoleVerifier, "pro", parked)

	f.task("t_disq", "Repeated non-killed slot release", func(r *CreateTaskRequest) {
		r.Witnesses = []string{vA.Name, vB.Name}
	})
	f.claim("t_disq", w1.Name)
	f.report(w1.Name, "t_disq", "repeated repair artifact")
	f.review(vA.Name, "t_disq", false, "slot-1 ok")

	// Release ver-b WITHOUT killing it (ver-b remains active in roster!).
	noErr(t, h.mgr.MarkReviewerConfirmedLoss(f.id, "t_disq", vB.Name, "release_b", nex.TransitionReasonExplicitRelease), "MarkLoss(B)")
	snap1, err := h.mgr.ReviewPort().SnapshotReviews(h.ctx, evnectere.ReviewScope{SwarmID: f.id, TaskName: "t_disq"})
	noErr(t, err, "SnapshotReviews(1)")
	var slot2 evnectere.ReviewSlotProjection
	for _, sl := range snap1.Slots {
		if sl.Slot.SlotID == "slot-2" {
			slot2 = sl
		}
	}
	req1, err := evnectere.NewRepairPendingSlotRequest("eff-disq-1", slot2.Subject, slot2.Slot, slot2.Epoch, slot2.CurrentAssignment.AssignmentID, "release_b")
	noErr(t, err, "NewRepairPendingSlotRequest(1)")
	req1.ReasonCode = evnectere.RepairReasonExplicitRelease
	res1, err := h.mgr.ReviewPort().RepairPendingSlot(h.ctx, req1)
	noErr(t, err, "RepairPendingSlot(1)")
	wantEq(t, res1.Outcome, evnectere.RepairApplied, "first repair applied")
	wantEq(t, res1.ReviewerID, vC.Name, "first repair selected ver-c")

	// Release ver-c WITHOUT killing either ver-b or ver-c!
	// Both ver-b (alphabetically earlier than ver-d!) and ver-c are STILL ALIVE, so Nectere MUST exclude
	// all prior principals from TransitionHistoryJSON and cleanly select ver-d.
	noErr(t, h.mgr.MarkReviewerConfirmedLoss(f.id, "t_disq", vC.Name, "release_c", nex.TransitionReasonExplicitRelease), "MarkLoss(C)")
	snap2, err := h.mgr.ReviewPort().SnapshotReviews(h.ctx, evnectere.ReviewScope{SwarmID: f.id, TaskName: "t_disq"})
	noErr(t, err, "SnapshotReviews(2)")
	for _, sl := range snap2.Slots {
		if sl.Slot.SlotID == "slot-2" {
			slot2 = sl
		}
	}
	req2, err := evnectere.NewRepairPendingSlotRequest("eff-disq-2", slot2.Subject, slot2.Slot, slot2.Epoch, slot2.CurrentAssignment.AssignmentID, "release_c")
	noErr(t, err, "NewRepairPendingSlotRequest(2)")
	req2.ReasonCode = evnectere.RepairReasonExplicitRelease
	res2, err := h.mgr.ReviewPort().RepairPendingSlot(h.ctx, req2)
	noErr(t, err, "RepairPendingSlot(2)")
	wantEq(t, res2.Outcome, evnectere.RepairApplied, "second repair applied")
	wantEq(t, res2.ReviewerID, vD.Name, "second repair skipped live disqualified ver-b and selected ver-d")
	wantEq(t, res2.Epoch, uint64(3), "epoch advanced to 3")

	f.review(vD.Name, "t_disq", false, "slot-2 verified by ver-d")
	wantEq(t, f.state().Tasks["t_disq"].Status, TaskStatusAccepted, "task accepted")
	sett, _, err := h.mgr.ExportReviewSlotSettlement(f.id, "t_disq")
	noErr(t, err, "ExportReviewSlotSettlement")
	slotSt, err := h.mgr.ReviewSlotTaskSnapshot(f.id, "t_disq")
	noErr(t, err, "ReviewSlotTaskSnapshot")
	_, vErr := nex.VerifyReviewSlotSettlement(sett, nex.ReviewSlotSettlementPins{
		ExpectedAuthority:      slotSt.AuthorityPub.ID(),
		ExpectedTaskID:         f.state().Tasks["t_disq"].TaskID,
		ExpectedWorkGeneration: 1,
	})
	noErr(t, vErr, "VerifyReviewSlotSettlement")
}

func TestReviewPort_UnconditionalCASAndSubjectDigestEnforcement(t *testing.T) {
	h := newTestHarness(t, withNoLS())
	f := h.initSwarm("conv-coord-cas", "Unconditional CAS Enforcement",
		"Verify ExpectedEpoch, ExpectedAssignment, and SubjectDigest preconditions are enforced unconditionally")

	w1 := f.spawn("w1", RoleWorker, "pro")
	vA := f.spawn("ver-a", RoleVerifier, "opus-high", parked)
	vB := f.spawn("ver-b", RoleVerifier, "pro", parked)
	vC := f.spawn("ver-c", RoleVerifier, "pro", parked)
	_ = vC

	f.task("t_cas", "CAS test", func(r *CreateTaskRequest) { r.Witnesses = []string{vA.Name, vB.Name} })
	f.claim("t_cas", w1.Name)
	f.report(w1.Name, "t_cas", "cas artifact")
	_, err := h.mgr.KillMember(h.ctx, f.id, f.coordConv, vB.Name, false)
	noErr(t, err, "KillMember(ver-b)")

	snap, err := h.mgr.ReviewPort().SnapshotReviews(h.ctx, evnectere.ReviewScope{SwarmID: f.id, TaskName: "t_cas"})
	noErr(t, err, "SnapshotReviews")
	var slot2 evnectere.ReviewSlotProjection
	for _, sl := range snap.Slots {
		if sl.Slot.SlotID == "slot-2" {
			slot2 = sl
		}
	}

	// 1. ExpectedEpoch == 0 MUST be rejected as invalid.
	badEpoch := evnectere.RepairPendingSlotRequest{
		EffectKey:          "eff-cas-zero-epoch",
		Scope:              evnectere.ReviewScope{SwarmID: f.id, TaskName: "t_cas"},
		Subject:            slot2.Subject,
		SubjectDigest:      slot2.Subject.SubjectDigest,
		Slot:               slot2.Slot,
		ExpectedEpoch:      0,
		ExpectedAssignment: slot2.CurrentAssignment.AssignmentID,
		ReasonRef:          "zero_epoch",
	}
	_, err = h.mgr.ReviewPort().RepairPendingSlot(h.ctx, badEpoch)
	wantTrue(t, err != nil && contract.ErrorKindOf(err) == contract.ErrKindInvalid, "expected ErrKindInvalid for ExpectedEpoch==0, got %v", err)

	// 2. Empty ExpectedAssignment MUST be rejected as invalid.
	badAssign := badEpoch
	badAssign.EffectKey = "eff-cas-empty-assign"
	badAssign.ExpectedEpoch = slot2.Epoch
	badAssign.ExpectedAssignment = ""
	_, err = h.mgr.ReviewPort().RepairPendingSlot(h.ctx, badAssign)
	wantTrue(t, err != nil && contract.ErrorKindOf(err) == contract.ErrKindInvalid, "expected ErrKindInvalid for empty ExpectedAssignment, got %v", err)

	// 3. Mismatched SubjectDigest vs Subject.SubjectDigest MUST be rejected as invalid,
	// and a consistent but stale SubjectDigest MUST return RepairSuperseded with zero mutation.
	inconsistentSubj, err := evnectere.NewRepairPendingSlotRequest("eff-cas-inconsistent-subj", slot2.Subject, slot2.Slot, slot2.Epoch, slot2.CurrentAssignment.AssignmentID, "inconsistent_subj")
	noErr(t, err, "NewRepairPendingSlotRequest(inconsistentSubj)")
	inconsistentSubj.SubjectDigest = "sha256:0000000000000000000000000000000000000000000000000000000000000000"
	_, err = h.mgr.ReviewPort().RepairPendingSlot(h.ctx, inconsistentSubj)
	wantTrue(t, err != nil && contract.ErrorKindOf(err) == contract.ErrKindInvalid, "expected ErrKindInvalid on mismatched subject_digest, got %v", err)

	wrongSubj := slot2.Subject
	wrongSubj.SubjectDigest = "sha256:0000000000000000000000000000000000000000000000000000000000000000"
	badSubj, err := evnectere.NewRepairPendingSlotRequest("eff-cas-bad-subj", wrongSubj, slot2.Slot, slot2.Epoch, slot2.CurrentAssignment.AssignmentID, "bad_subj")
	noErr(t, err, "NewRepairPendingSlotRequest(badSubj)")
	resBadSubj, err := h.mgr.ReviewPort().RepairPendingSlot(h.ctx, badSubj)
	noErr(t, err, "RepairPendingSlot(badSubj)")
	wantEq(t, resBadSubj.Outcome, evnectere.RepairSuperseded, "mismatched SubjectDigest must be superseded")

	// 4. Stale ExpectedAssignment MUST return RepairSuperseded with zero mutation.
	staleAssign, err := evnectere.NewRepairPendingSlotRequest("eff-cas-stale-assign", slot2.Subject, slot2.Slot, slot2.Epoch, "wrong-assignment-digest", "stale_assign")
	noErr(t, err, "NewRepairPendingSlotRequest(staleAssign)")
	resStale, err := h.mgr.ReviewPort().RepairPendingSlot(h.ctx, staleAssign)
	noErr(t, err, "RepairPendingSlot(staleAssign)")
	wantEq(t, resStale.Outcome, evnectere.RepairSuperseded, "stale ExpectedAssignment must be superseded")

	// Slot-2 must still be at epoch 1 on ver-b.
	slotSt, err := h.mgr.ReviewSlotTaskSnapshot(f.id, "t_cas")
	noErr(t, err, "ReviewSlotTaskSnapshot")
	wantEq(t, slotSt.Slots[1].CurrentEpoch, uint64(1), "slot-2 epoch unchanged after rejected CAS attempts")
	wantEq(t, slotSt.Slots[1].CurrentMember, vB.Name, "slot-2 member unchanged after rejected CAS attempts")
}

func TestReviewPort_ConfirmedLossPersistsAcrossManagerRestart(t *testing.T) {
	dataDir := t.TempDir()
	mgr1, err := NewManager(nil, dataDir, dataDir, nil)
	noErr(t, err, "NewManager(1)")
	ctx := context.Background()

	sw, err := mgr1.InitSwarm(ctx, InitSwarmRequest{
		Title: "Durable Confirmed Loss", GoalPurpose: "Verify confirmed_loss.json persists across daemon restart",
		CoordinatorConvID: "conv-coord-loss-dur", AutoSettle: true,
	})
	noErr(t, err, "InitSwarm")
	w1, err := mgr1.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sw.SwarmID, CallerConvID: "conv-coord-loss-dur", Name: "w1", Role: RoleWorker, Model: "pro", Brief: "w1"})
	noErr(t, err, "spawn w1")
	vA, err := mgr1.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sw.SwarmID, CallerConvID: "conv-coord-loss-dur", Name: "ver-a", Role: RoleVerifier, Model: "opus-high", Brief: "vA", StartParked: true})
	noErr(t, err, "spawn vA")
	vB, err := mgr1.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sw.SwarmID, CallerConvID: "conv-coord-loss-dur", Name: "ver-b", Role: RoleVerifier, Model: "pro", Brief: "vB", StartParked: true})
	noErr(t, err, "spawn vB")
	vC, err := mgr1.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sw.SwarmID, CallerConvID: "conv-coord-loss-dur", Name: "ver-c", Role: RoleVerifier, Model: "pro", Brief: "vC", StartParked: true})
	noErr(t, err, "spawn vC")

	_, err = mgr1.CreateTask(CreateTaskRequest{SwarmID: sw.SwarmID, CallerConvID: "conv-coord-loss-dur", Name: "t_loss_dur", Purpose: "Durable loss", Witnesses: []string{vA.Name, vB.Name}})
	noErr(t, err, "CreateTask")
	_, err = mgr1.ClaimTask(ClaimTaskRequest{SwarmID: sw.SwarmID, CallerConvID: "conv-coord-loss-dur", TaskName: "t_loss_dur", Assignee: w1.Name})
	noErr(t, err, "ClaimTask")
	_, err = mgr1.ReportWork(ReportWorkRequest{SwarmID: sw.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t_loss_dur", Content: "durable loss deliverable"})
	noErr(t, err, "ReportWork")

	// Record explicit_release WITHOUT killing ver-b, then restart Manager!
	noErr(t, mgr1.MarkReviewerConfirmedLoss(sw.SwarmID, "t_loss_dur", vB.Name, "operator_explicit_release", nex.TransitionReasonExplicitRelease), "MarkReviewerConfirmedLoss")
	mgr1.Close()

	mgr2, err := NewManager(nil, dataDir, dataDir, nil)
	noErr(t, err, "NewManager(2)")
	defer mgr2.Close()

	snap, err := mgr2.ReviewPort().SnapshotReviews(ctx, evnectere.ReviewScope{SwarmID: sw.SwarmID, TaskName: "t_loss_dur"})
	noErr(t, err, "SnapshotReviews after restart")
	var slot2 evnectere.ReviewSlotProjection
	for _, sl := range snap.Slots {
		if sl.Slot.SlotID == "slot-2" {
			slot2 = sl
		}
	}
	wantTrue(t, slot2.CurrentAssignment != nil && slot2.CurrentAssignment.ReleaseConfirmed && slot2.CurrentAssignment.State == evnectere.AssignmentReleased,
		"confirmed explicit_release must survive restart, got %+v", slot2.CurrentAssignment)

	// Repair succeeds on mgr2 WITHOUT re-calling MarkReviewerConfirmedLoss!
	req, err := evnectere.NewRepairPendingSlotRequest("eff-loss-dur-1", slot2.Subject, slot2.Slot, slot2.Epoch, slot2.CurrentAssignment.AssignmentID, "operator_explicit_release")
	noErr(t, err, "NewRepairPendingSlotRequest")
	req.ReasonCode = evnectere.RepairReasonExplicitRelease
	res, err := mgr2.ReviewPort().RepairPendingSlot(ctx, req)
	noErr(t, err, "RepairPendingSlot after restart")
	wantEq(t, res.Outcome, evnectere.RepairApplied, "repair applied using durable confirmed_loss")
	wantEq(t, res.ReviewerID, vC.Name, "selected ver-c")
}

func TestReviewPort_TransientRepairBlockedNotPermanentlyCached(t *testing.T) {
	h := newTestHarness(t, withNoLS())
	f := h.initSwarm("conv-coord-blocked-nocache", "Transient RepairBlocked Not Cached",
		"Verify transient RepairBlocked (paused swarm or no reserve) is never permanently cached under EffectKey")

	w1 := f.spawn("w1", RoleWorker, "pro")
	vA := f.spawn("ver-a", RoleVerifier, "opus-high", parked)
	vB := f.spawn("ver-b", RoleVerifier, "pro", parked)
	vC := f.spawn("ver-c", RoleVerifier, "pro", parked)

	f.task("t_pause", "Paused transient block", func(r *CreateTaskRequest) { r.Witnesses = []string{vA.Name, vB.Name} })
	f.claim("t_pause", w1.Name)
	f.report(w1.Name, "t_pause", "deliverable")
	_, err := h.mgr.KillMember(h.ctx, f.id, f.coordConv, vB.Name, false)
	noErr(t, err, "KillMember(ver-b)")

	snap, err := h.mgr.ReviewPort().SnapshotReviews(h.ctx, evnectere.ReviewScope{SwarmID: f.id, TaskName: "t_pause"})
	noErr(t, err, "SnapshotReviews")
	var slot2 evnectere.ReviewSlotProjection
	for _, sl := range snap.Slots {
		if sl.Slot.SlotID == "slot-2" {
			slot2 = sl
		}
	}
	req, err := evnectere.NewRepairPendingSlotRequest("eff-transient-pause-1", slot2.Subject, slot2.Slot, slot2.Epoch, slot2.CurrentAssignment.AssignmentID, "member_killed")
	noErr(t, err, "NewRepairPendingSlotRequest")
	canonDig, err := req.CanonicalDigest()
	noErr(t, err, "CanonicalDigest")

	// 1. Pause swarm -> RepairPendingSlot returns transient RepairBlocked.
	ls := f.live()
	ls.mu.Lock()
	mutateMetadataForTest(ls, func(st *SwarmSnapshot) { st.Paused = true })
	ls.mu.Unlock()

	resPaused, err := h.mgr.ReviewPort().RepairPendingSlot(h.ctx, req)
	noErr(t, err, "RepairPendingSlot while paused")
	wantEq(t, resPaused.Outcome, evnectere.RepairBlocked, "paused swarm returns RepairBlocked")

	// LookupRepair MUST NOT find a cached RepairBlocked receipt!
	lk, err := h.mgr.ReviewPort().LookupRepair(h.ctx, evnectere.ReviewScope{SwarmID: f.id}, req.EffectKey, canonDig)
	noErr(t, err, "LookupRepair after transient block")
	wantTrue(t, !lk.Found, "transient RepairBlocked must NOT be persisted in repairs.json, got %+v", lk)

	// 2. Unpause swarm -> retry SAME EffectKey -> MUST succeed with RepairApplied!
	ls.mu.Lock()
	mutateMetadataForTest(ls, func(st *SwarmSnapshot) { st.Paused = false })
	ls.mu.Unlock()

	resRetry, err := h.mgr.ReviewPort().RepairPendingSlot(h.ctx, req)
	noErr(t, err, "RepairPendingSlot retry after unpause")
	wantEq(t, resRetry.Outcome, evnectere.RepairApplied, "retrying same EffectKey after unpause succeeds")
	wantEq(t, resRetry.ReviewerID, vC.Name, "selected ver-c")

	// 3. No eligible reserve remaining -> transient RepairBlocked also NOT cached.
	_, err = h.mgr.KillMember(h.ctx, f.id, f.coordConv, vC.Name, false)
	noErr(t, err, "KillMember(ver-c)")
	snap2, err := h.mgr.ReviewPort().SnapshotReviews(h.ctx, evnectere.ReviewScope{SwarmID: f.id, TaskName: "t_pause"})
	noErr(t, err, "SnapshotReviews(2)")
	for _, sl := range snap2.Slots {
		if sl.Slot.SlotID == "slot-2" {
			slot2 = sl
		}
	}
	reqNoRes, err := evnectere.NewRepairPendingSlotRequest("eff-transient-noreserve-2", slot2.Subject, slot2.Slot, slot2.Epoch, slot2.CurrentAssignment.AssignmentID, "member_killed")
	noErr(t, err, "NewRepairPendingSlotRequest(no reserve)")
	noResDig, err := reqNoRes.CanonicalDigest()
	noErr(t, err, "CanonicalDigest(no reserve)")
	resNoRes, err := h.mgr.ReviewPort().RepairPendingSlot(h.ctx, reqNoRes)
	noErr(t, err, "RepairPendingSlot(no reserve)")
	wantEq(t, resNoRes.Outcome, evnectere.RepairBlocked, "no eligible reserve returns RepairBlocked")
	lk2, err := h.mgr.ReviewPort().LookupRepair(h.ctx, evnectere.ReviewScope{SwarmID: f.id}, reqNoRes.EffectKey, noResDig)
	noErr(t, err, "LookupRepair(no reserve)")
	wantTrue(t, !lk2.Found, "no-reserve RepairBlocked must NOT be permanently cached, got %+v", lk2)
}

func TestReviewSlots_LateFencedDissentNormalizesAdvisorySeverityToBlocking(t *testing.T) {
	h := newTestHarness(t, withNoLS())
	f := h.initSwarm("conv-coord-late-sev", "Late Fenced Dissent Severity Normalization",
		"Verify late fenced witness dissent normalizes SeverityAdvisory to SeverityBlocking and triggers SafetyHold")

	w1 := f.spawn("w1", RoleWorker, "pro")
	vA := f.spawn("ver-a", RoleVerifier, "opus-high", parked)
	vB := f.spawn("ver-b", RoleVerifier, "pro", parked)
	vC := f.spawn("ver-c", RoleVerifier, "pro", parked)

	f.task("t_late_sev", "Late dissent severity test", func(r *CreateTaskRequest) {
		r.Witnesses = []string{vA.Name, vB.Name}
	})
	f.claim("t_late_sev", w1.Name)
	f.report(w1.Name, "t_late_sev", "deliverable with hidden flaw")
	f.review(vA.Name, "t_late_sev", false, "slot-1 ok")

	noErr(t, h.mgr.MarkReviewerConfirmedLoss(f.id, "t_late_sev", vB.Name, "lease_lost", nex.TransitionReasonConfirmedTerminalLoss), "MarkLoss(B)")
	snap, err := h.mgr.ReviewPort().SnapshotReviews(h.ctx, evnectere.ReviewScope{SwarmID: f.id, TaskName: "t_late_sev"})
	noErr(t, err, "SnapshotReviews")
	var slot2 evnectere.ReviewSlotProjection
	for _, sl := range snap.Slots {
		if sl.Slot.SlotID == "slot-2" {
			slot2 = sl
		}
	}
	req, err := evnectere.NewRepairPendingSlotRequest("eff-late-sev-1", slot2.Subject, slot2.Slot, slot2.Epoch, slot2.CurrentAssignment.AssignmentID, "lease_lost")
	noErr(t, err, "NewRepairPendingSlotRequest")
	res, err := h.mgr.ReviewPort().RepairPendingSlot(h.ctx, req)
	noErr(t, err, "RepairPendingSlot")
	wantEq(t, res.Outcome, evnectere.RepairApplied, "repair applied")
	wantEq(t, res.ReviewerID, vC.Name, "replaced with ver-c")

	// Fenced ver-b submits late dissent with SeverityAdvisory -> MUST normalize to SeverityBlocking and enter SafetyHold!
	held, err := h.mgr.WitnessReview(WitnessReviewRequest{
		SwarmID:        f.id,
		CallerConvID:   vB.ConversationID,
		TaskName:       "t_late_sev",
		Dissent:        true,
		ReviewSeverity: nex.SeverityAdvisory,
		Assessment:     "late dissent tagged advisory must normalize to blocking",
	})
	noErr(t, err, "late fenced dissent")
	wantEq(t, held.Status, TaskStatusWaitingHold, "task enters WaitingHold")
	wantTrue(t, held.ReviewSlotState != nil && held.ReviewSlotState.SafetyHold && len(held.ReviewSlotState.LateAuditVerdicts) == 1,
		"expected SafetyHold=true and 1 late audit verdict, got %+v", held.ReviewSlotState)
	lateV, err := nex.DecodeReviewSlotVerdictStrict(held.ReviewSlotState.LateAuditVerdicts[0].CanonicalJSON)
	noErr(t, err, "DecodeReviewSlotVerdictStrict(late)")
	wantEq(t, lateV.Severity, nex.SeverityBlocking, "late dissent SeverityAdvisory normalized to SeverityBlocking")
	wantTrue(t, !lateV.Approve, "late dissent verdict Approve==false")
}
