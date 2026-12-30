package swarm

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
)

func TestB6_V3CausalSoDRefreshesAfterVerifierFamilyCascade(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("conv-coord-b6", "B6 V3 Family Drift", "Rebuild v3 SoD graph after verifier model_family cascade", func(r *InitSwarmRequest) {
		r.ProtocolVersion = ProtocolVersionV3
		r.DefaultWitnessCount = 1
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = true
	})
	w1 := f.spawn("w1", RoleWorker, "flash-next", func(r *SpawnMemberRequest) {
		r.ProviderFamily = "google"
	})
	v1 := f.spawn("v1", RoleVerifier, "opus-low", func(r *SpawnMemberRequest) {
		r.ProviderFamily = "anthropic"
		r.StartParked = true
	})

	// Task 1: populate cached ls.v3CausalSoD while v1 is registered under "anthropic".
	f.task("t1", "first task", func(r *CreateTaskRequest) {
		r.Witnesses = []string{v1.Name}
	})
	f.claim("t1", w1.Name)
	f.report(w1.Name, "t1", "deliverable 1", func(r *ReportWorkRequest) {
		r.ProtocolVersion = ProtocolVersionV3
	})
	r1 := f.review(v1.Name, "t1", false, "approved under anthropic")
	wantEq(t, r1.Status, TaskStatusAccepted, "t1 accepted before cascade")

	// Simulate quota cascade moving v1 from anthropic -> google (with RequireStrictCrossFamily=false).
	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, v1.Name, func(m *MemberRecord) {
		m.ModelEnum = w1.ModelEnum
		m.ModelLabel = w1.ModelLabel
		m.ModelFamily = "google"
		m.ProviderFamily = "google"
		m.ModelRequested = "flash-next"
		m.FallbackFrom3P = true
		m.OriginalModel = "opus-low"
	})
	ls.mu.Unlock()

	// Task 2: v1 must be able to submit its v3 review under "google" without
	// failing with "action model_family \"google\" conflicts with registered \"anthropic\"".
	f.task("t2", "second task after cascade", func(r *CreateTaskRequest) {
		r.Witnesses = []string{v1.Name}
	})
	f.claim("t2", w1.Name)
	f.report(w1.Name, "t2", "deliverable 2", func(r *ReportWorkRequest) {
		r.ProtocolVersion = ProtocolVersionV3
	})
	r2 := f.review(v1.Name, "t2", false, "approved under google fallback")
	wantEq(t, r2.Status, TaskStatusAccepted, "t2 accepted after cascade")
	if rep := f.verifyProofs(false); !rep.AllVerified {
		t.Fatalf("expected offline proof verification to pass after cascade, got %+v", rep)
	}
}

func TestB7_DissentAssessmentPreservedInFullBoardAndReworkWake(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withTiming(0, 10*time.Millisecond))
	f := h.initSwarm("conv-coord-b7", "B7 Dissent Preservation", "Do not truncate multi-defect blocking dissent", func(r *InitSwarmRequest) {
		r.DefaultWitnessCount = 1
		r.AutoDispatch = boolPtr(true)
		r.AutoSettle = true
		r.MaxAutoRework = 2
	})
	w1 := f.spawn("w1", RoleWorker, "")
	v1 := f.spawn("v1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
	waitWakerIdle(t, h.mgr, f.id, w1.Name, 2*time.Second)

	f.task("t_dissent", "verify long dissent", func(r *CreateTaskRequest) {
		r.Witnesses = []string{v1.Name}
	})
	f.claim("t_dissent", w1.Name)
	f.report(w1.Name, "t_dissent", "v1 body")
	waitWakerIdle(t, h.mgr, f.id, w1.Name, 2*time.Second)

	// >2,500 chars with a distinct tail marker representing Defect #3.
	tailMarker := "DEFECT_3_UNIQUE_TAIL_MARKER_CANVAS_LEAK"
	longDissent := "DISSENT (blocking). " + strings.Repeat("Detailed finding line for defect one and two. ", 55) + tailMarker
	wantTrue(t, len(longDissent) > 2500 && len(longDissent) < maxDissentReviewBoardTextLen, "len=%d", len(longDissent))

	f.review(v1.Name, "t_dissent", true, longDissent)

	fullRes, err := h.mgr.ReadBoardWithOptions(ReadBoardOptions{
		SwarmID:  f.id,
		TaskName: "t_dissent",
		Actions:  []string{"witness_reviewed"},
		Format:   "full",
		Limit:    10,
	})
	noErr(t, err, "ReadBoard full")
	wantEq(t, len(fullRes.Entries), 1, "one witness_reviewed entry")
	wantTrue(t, strings.Contains(fullRes.Entries[0].Text, tailMarker),
		"format=full board entry must preserve tail marker; len=%d", len(fullRes.Entries[0].Text))

	compactRes, err := h.mgr.ReadBoardWithOptions(ReadBoardOptions{
		SwarmID:  f.id,
		TaskName: "t_dissent",
		Actions:  []string{"witness_reviewed"},
		Format:   "compact",
		Limit:    10,
	})
	noErr(t, err, "ReadBoard compact")
	wantTrue(t, len(compactRes.Entries[0].Text) <= defaultCompactBoardCap+4,
		"format=compact must stay compact; len=%d", len(compactRes.Entries[0].Text))

	// Wait for auto-rework wake to deliver to w1 and assert Defect #3 tail is intact.
	waitFor(t, 2*time.Second, "rework wake containing full dissent tail", func() bool {
		for _, msg := range h.ls.sentFor(w1.ConversationID) {
			if strings.Contains(msg.Prompt, tailMarker) {
				return true
			}
		}
		return false
	})
}

func TestB9_ClaimNextReadyEligibleVsSwarmReady(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("conv-coord-b9", "B9 RemainingReady", "Verify filtered-out ready tasks remain visible via ReadyTasks", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	w1 := f.spawn("w1", RoleWorker, "")
	f.task("other_task", "ready task outside prefix")

	res, err := h.mgr.ClaimNextReady(ClaimTaskRequest{
		SwarmID:      f.id,
		CallerConvID: w1.ConversationID,
		TaskPrefix:   "lane_",
	})
	noErr(t, err, "ClaimNextReady")
	wantTrue(t, !res.Claimed && res.QueueEmpty && res.RemainingReady == 0, "expected no eligible lane_ tasks, got %+v", res)
	ready, err := h.mgr.ReadyTasks(f.id)
	noErr(t, err, "ReadyTasks")
	wantEq(t, len(ready), 1, "unfiltered ReadyTasks must still contain other_task")
}

func TestB10_KilledMemberCannotResurrectAndCancelsPendingWakes(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withTiming(0, 5*time.Second))
	f := h.initSwarm("conv-coord-b10", "B10 Killed Terminal", "MemberStateKilled is strictly terminal")
	v1 := f.spawn("v1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })

	// Queue a pending debounced wake for v1 before killing it.
	h.mgr.waker.ScheduleEvent(wakeRequest{
		swarmID:    f.id,
		memberName: v1.Name,
		convID:     v1.ConversationID,
		seq:        42,
		reason:     "delayed wake before kill",
		commitment: true,
	})
	wantTrue(t, h.mgr.waker.Pending(f.id, v1.Name), "expected wake queued before kill")

	_, err := h.mgr.KillMember(context.Background(), f.id, f.conv(RoleCoordinator), v1.Name, false)
	noErr(t, err, "KillMember")
	wantTrue(t, !h.mgr.waker.Pending(f.id, v1.Name), "KillMember must cancel pending queued wakes")

	// MarkWait after kill must fail and leave state=killed.
	_, err = h.mgr.MarkWait(f.id, v1.ConversationID, WakeModeMentions)
	wantErr(t, err)

	// Lifecycle transitions directly against a killed member must reject or stay killed.
	ls := f.live()
	ls.mu.Lock()
	mem := ls.aggregate.Member(v1.Name)
	obs := lifecycle.ObserveEnrollment(mem)
	now := time.Now().UTC()
	_, errWait := ls.aggregate.ApplyMemberWait(lifecycle.MemberWaitCommand{Expected: obs, Decision: lifecycle.WaitPark, WakeMode: WakeModeMentions, Now: now})
	_, errMulti := ls.aggregate.ApplyMultiSwarmWait(lifecycle.MultiSwarmWait{Expected: obs, Decision: lifecycle.WaitPark, WakeMode: WakeModeMentions, Now: now})
	_, errPost := ls.aggregate.RecordBoardPost(obs, now)
	_, errResume := ls.aggregate.ResumeMemberForWork(obs, true, now)
	_, errDetach := ls.aggregate.MarkMemberMCPDetached(obs, now)
	_, errSwitch := ls.aggregate.SwitchMemberModel(lifecycle.MemberModelSwitch{Expected: obs, Requested: "flash-next", Now: now})
	_, errTouch := ls.aggregate.TouchMember(obs, now)
	errPark := ls.aggregate.ParkEnrollmentCursors(obs, 99)
	rcChanged, _ := ls.aggregate.AdvanceReadCursor(obs, 99)
	pcChanged := ls.aggregate.AdvancePromptCursor(obs, 99)
	finalState := ls.aggregate.Member(v1.Name).State
	ls.mu.Unlock()

	for name, e := range map[string]error{
		"ApplyMemberWait":       errWait,
		"ApplyMultiSwarmWait":   errMulti,
		"RecordBoardPost":       errPost,
		"ResumeMemberForWork":   errResume,
		"MarkMemberMCPDetached": errDetach,
		"SwitchMemberModel":     errSwitch,
		"TouchMember":           errTouch,
		"ParkEnrollmentCursors": errPark,
	} {
		if e == nil {
			t.Errorf("%s unexpectedly succeeded on killed member", name)
		}
	}
	wantTrue(t, !rcChanged && !pcChanged, "cursor advances must be ignored for killed member")
	wantEq(t, finalState, MemberStateKilled, "killed member must remain MemberStateKilled")

	// SetMemberState helper must also treat MemberStateKilled as terminal.
	snap := f.state()
	lifecycle.SetMemberState(snap, snap.Members[v1.Name], MemberStateWorking, now)
	wantEq(t, snap.Members[v1.Name].State, MemberStateKilled, "SetMemberState must not resurrect killed member")
}

func TestB12_RetireIdleVerifierSkipsBusyAndInFlightClaims(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("conv-coord-b12", "B12 Retire TOCTOU", "Do not retire verifier assigned concurrently", func(r *InitSwarmRequest) {
		r.DefaultWitnessCount = 1
		r.AutoDispatch = boolPtr(false)
	})
	w1 := f.spawn("w1", RoleWorker, "")
	v1 := f.spawn("v1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })

	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, v1.Name, func(m *MemberRecord) {
		m.NeedsRotation = true
	})
	ls.inFlightWitnessClaims = map[string]int{v1.Name: 1}
	ls.mu.Unlock()

	// Must refuse while an unlocked ClaimTask holds v1 in inFlightWitnessClaims.
	_, err := h.mgr.retireIdleVerifier(context.Background(), f.id, f.conv(RoleCoordinator), v1.Name)
	wantTrue(t, errors.Is(err, errVerifierBusyForRetirement), "expected errVerifierBusyForRetirement for in-flight claim, got %v", err)
	wantTrue(t, f.state().Members[v1.Name].State != MemberStateKilled, "v1 must remain alive during in-flight claim")

	ls.mu.Lock()
	delete(ls.inFlightWitnessClaims, v1.Name)
	// Teardown reservation must exclude v1 from LiveVerifierRefs so new claims skip it.
	res, rErr := ls.reserveMemberTeardownLocked(v1.Name)
	noErr(t, rErr, "reserveMemberTeardownLocked")
	refs := ls.aggregate.LiveVerifierRefs(w1.Name)
	ls.mu.Unlock()
	wantTrue(t, !slices.ContainsFunc(refs, func(ref lifecycle.VerifierRef) bool { return ref.Name == v1.Name }),
		"LiveVerifierRefs must exclude verifier with active teardown reservation")
	res.release()

	// Assign v1 to an active task; retireIdleVerifier must refuse.
	f.task("t_active", "active task with v1", func(r *CreateTaskRequest) {
		r.Witnesses = []string{v1.Name}
	})
	f.claim("t_active", w1.Name)
	_, err = h.mgr.retireIdleVerifier(context.Background(), f.id, f.conv(RoleCoordinator), v1.Name)
	wantTrue(t, errors.Is(err, errVerifierBusyForRetirement), "expected errVerifierBusyForRetirement for active review, got %v", err)

	// Once review is submitted, retireIdleVerifier succeeds cleanly.
	f.report(w1.Name, "t_active", "done")
	f.review(v1.Name, "t_active", false, "ok")
	_, err = h.mgr.retireIdleVerifier(context.Background(), f.id, f.conv(RoleCoordinator), v1.Name)
	noErr(t, err, "retireIdleVerifier once idle")
	wantEq(t, f.state().Members[v1.Name].State, MemberStateKilled, "v1 should be retired once idle")
}
