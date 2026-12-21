package swarm

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestGuidedRotationPreservesPinnedWitnessUntilTerminal(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	h := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor(), withIdleWait(true))
	f := h.initSwarm("coord-rot-term", "Guided Rotation Terminal", "Keep pinned witness alive until task is terminal", func(r *InitSwarmRequest) {
		r.GuidedReview = true
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.MaxAutoRework = 0
		r.DefaultWitnessCount = 2
	})
	f.spawn("w1", RoleWorker, "flash-next", parked)
	f.spawnMixed(nil,
		SpawnMemberRequest{Name: "vo-1", Role: RoleVerifier, Model: "opus-low", Brief: "v", StartParked: true},
		SpawnMemberRequest{Name: "vo-2", Role: RoleVerifier, Model: "opus-low", Brief: "v", StartParked: true},
		SpawnMemberRequest{Name: "vg-1", Role: RoleVerifier, Model: "flash-next", Brief: "v", StartParked: true},
	)
	f.task("t_mid", "Dual-witness task", func(r *CreateTaskRequest) {
		r.Witnesses = []string{"vo-1", "vg-1"}
		r.DissentPolicy = "block_fast"
	})
	f.claim("t_mid", "w1")
	f.report("w1", "t_mid", "draft 1")
	// vo-1 approves first (1/2 reviewed); vg-1 has not reviewed yet.
	f.review("vo-1", "t_mid", false, "looks good")

	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, "vo-1", func(mem *MemberRecord) {
		mem.ReviewsCompleted = VerifierRotationThreshold
		mem.NeedsRotation = true
	})
	ls.verifierPoolFloor = map[string]int{"anthropic": 1}
	ls.mu.Unlock()

	h.mgr.triggerDeferredDispatches(context.Background())
	wantEq(t, f.state().Members["vo-1"].State, MemberStateWaiting, "guided swarm must not retire pinned witness while sibling review is still pending")

	// Sibling dissents -> coordinator rejects without auto_reclaim; vo-1 must still stay alive while rejected.
	ls.mu.Lock()
	mutateMetadataForTest(ls, func(st *SwarmSnapshot) { st.AutoSettle = false })
	ls.mu.Unlock()
	f.review("vg-1", "t_mid", true, "needs precision fix")
	f.resolve("t_mid", "reject", "awaiting explicit revision", func(r *ResolveTaskRequest) {
		r.AutoReclaim = false
	})
	ls.mu.Lock()
	mutateMetadataForTest(ls, func(st *SwarmSnapshot) { st.AutoSettle = true })
	ls.mu.Unlock()
	wantEq(t, f.state().Tasks["t_mid"].Status, TaskStatusRejected, "t_mid rejected")

	h.mgr.triggerDeferredDispatches(context.Background())
	wantEq(t, f.state().Members["vo-1"].State, MemberStateWaiting, "guided swarm must not retire pinned witness while rejected task awaits reclaim")

	// Once t_mid reaches a terminal status (superseded), vo-1 can rotate cleanly.
	f.task("t_mid_rev2", "Replacement task", func(r *CreateTaskRequest) {
		r.Witnesses = []string{"vo-2", "vg-1"}
	})
	f.resolve("t_mid", "supersede", "replaced by rev 2", func(r *ResolveTaskRequest) {
		r.SupersededBy = []string{"t_mid_rev2"}
	})
	wantEq(t, f.state().Tasks["t_mid"].Status, TaskStatusSuperseded, "t_mid superseded")

	h.mgr.triggerDeferredDispatches(context.Background())
	wantEq(t, f.state().Members["vo-1"].State, MemberStateKilled, "bloated pinned witness should retire once task is terminal")
}

func TestUpdateTaskOnRejectedRevisesWitnessesForGuidedReclaim(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	f := h.initSwarm("coord-upd-rej", "Update Rejected Witnesses", "Explicitly revise dead pinned witness on rejected task", func(r *InitSwarmRequest) {
		r.GuidedReview = true
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.MaxAutoRework = 0
		r.DefaultWitnessCount = 2
	})
	f.spawn("w1", RoleWorker, "flash-next", parked)
	f.spawnMixed(nil,
		SpawnMemberRequest{Name: "vc-1", Role: RoleVerifier, Model: "opus-low", Brief: "v", StartParked: true},
		SpawnMemberRequest{Name: "vc-2", Role: RoleVerifier, Model: "opus-low", Brief: "v", StartParked: true},
		SpawnMemberRequest{Name: "vg-1", Role: RoleVerifier, Model: "flash-next", Brief: "v", StartParked: true},
	)
	created := f.task("t6", "Synthesize plan", func(r *CreateTaskRequest) {
		r.AcceptanceCriteria = "Include all sections"
		r.Witnesses = []string{"vc-1", "vg-1"}
		r.DissentPolicy = "block_fast"
	})
	f.claim("t6", "w1")
	f.report("w1", "t6", "draft 1")
	f.review("vc-1", "t6", false, "ok with advisories")
	_, err := h.mgr.KillMember(t.Context(), f.id, f.coordConv, "vc-1", false)
	noErr(t, err, "kill vc-1")
	f.review("vg-1", "t6", true, "blocking discrepancy")
	f.resolve("t6", "reject", "revise witnesses and reclaim", func(r *ResolveTaskRequest) {
		r.AutoReclaim = false
	})
	wantTrue(t, f.state().Tasks["t6"].Lease != nil, "rejected task retains finalized gen-1 lease")

	// Direct claim overrides still fail closed under guided_review.
	_, err = h.mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t6",
		Assignee:     "w1",
		Witnesses:    []string{"vc-2", "vg-1"},
	})
	requireGuidedBlockedErr(t, err, "policy_weakening_blocked", "@vc-1")
	_, err = h.mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t6",
		Assignee:     "w1",
	})
	requireGuidedBlockedErr(t, err, "killed_pin", "@vc-1")

	// Changing anchored spec fields on a rejected task is refused.
	newPurpose := "Different scope"
	_, err = h.mgr.UpdateTask(UpdateTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t6",
		Purpose:      &newPurpose,
	})
	wantTrue(t, err != nil && strings.Contains(err.Error(), "purpose or acceptance_criteria"), "reject purpose change on rejected task, got %v", err)

	// Explicitly revising required_witnesses succeeds and keeps TaskID intact.
	updated, err := h.mgr.UpdateTask(UpdateTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t6",
		Witnesses:    []string{"vc-2", "vg-1"},
		Reason:       "replace killed vc-1 with vc-2",
	})
	noErr(t, err, "UpdateTask required_witnesses on rejected task")
	wantEq(t, updated.TaskID, created.TaskID, "TaskID preserved on non-spec rejected update")
	wantTrue(t, slices.Equal(updated.RequiredWitnesses, []string{"vc-2", "vg-1"}), "updated witnesses=%v", updated.RequiredWitnesses)

	// Reclaim gen 2, report, approve 2/2 -> auto-accepted + SWARM COMPLETE wake.
	gen2 := f.claim("t6", "w1")
	wantEq(t, gen2.Generation, uint64(2), "reclaimed gen 2")
	wantTrue(t, slices.Equal(gen2.RequiredWitnesses, []string{"vc-2", "vg-1"}), "gen-2 witnesses=%v", gen2.RequiredWitnesses)
	f.report("w1", "t6", "draft 2")
	_, err = h.mgr.MarkWait(f.id, f.coordConv, WakeModeEvents)
	noErr(t, err, "park coordinator")
	f.review("vc-2", "t6", false, "approved")
	f.review("vg-1", "t6", false, "approved")
	wantEq(t, f.state().Tasks["t6"].Status, TaskStatusAccepted, "t6 auto-accepted")
	h.ls.waitSentContains(t, f.coordConv, "SWARM COMPLETE", 2*time.Second)
}

func TestSupersedeAndCancelRejectedTask(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	h := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor(), withIdleWait(true))
	f := h.initSwarm("coord-sup-rej", "Supersede Rejected", "Supersede or cancel rejected task cleanly", func(r *InitSwarmRequest) {
		r.AutoSettle = false
		r.AutoDispatch = boolPtr(false)
	})
	f.spawn("w1", RoleWorker, "flash-next", parked)
	f.spawn("v1", RoleVerifier, "flash-next", parked)
	f.tasks(
		CreateTaskRequest{Name: "t_rej_sup", Purpose: "Will be superseded", Witnesses: []string{"v1"}},
		CreateTaskRequest{Name: "t_rej_cancel", Purpose: "Will be cancelled", Witnesses: []string{"v1"}},
	)
	for _, tn := range []string{"t_rej_sup", "t_rej_cancel"} {
		f.claim(tn, "w1")
		f.report("w1", tn, "attempt 1")
		f.review("v1", tn, true, "rejected")
		f.resolve(tn, "reject", "stop attempt 1", func(r *ResolveTaskRequest) { r.AutoReclaim = false })
	}

	// Plain skip (and whitespace-only superseded_by) must still be refused on rejected tasks.
	_, err := h.mgr.SkipTask(SkipTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_rej_sup"})
	wantTrue(t, err != nil && strings.Contains(err.Error(), "cannot skip task"), "skip rejected refused, got %v", err)
	_, err = h.mgr.SkipTask(SkipTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_rej_sup", SupersededBy: []string{"   "}})
	wantTrue(t, err != nil && strings.Contains(err.Error(), "cannot skip task"), "whitespace superseded_by refused, got %v", err)

	// Supersede with empty SupersededBy still requires a target.
	_, err = h.mgr.SupersedeTask(SkipTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_rej_sup"})
	wantTrue(t, err != nil && strings.Contains(err.Error(), "superseded_by"), "empty supersede target refused, got %v", err)

	// Supersede with a replacement task (even already accepted) works and clears stale lease.
	f.task("t_rev2", "Replacement", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("t_rev2", "w1")
	f.report("w1", "t_rev2", "accepted rev 2")
	f.review("v1", "t_rev2", false, "approved")
	f.resolve("t_rev2", "accept", "accepted")
	sup := f.resolve("t_rej_sup", "supersede", "replaced by t_rev2", func(r *ResolveTaskRequest) {
		r.SupersededBy = []string{"t_rev2"}
	})
	wantEq(t, sup.Status, TaskStatusSuperseded, "superseded status")
	wantTrue(t, sup.Lease == nil, "superseded task clears finalized lease")
	wantTrue(t, sup.LifecycleReceipt != nil && sup.LifecycleReceipt.FromStatus == TaskStatusRejected && sup.LifecycleReceipt.ToStatus == TaskStatusSuperseded,
		"signed receipt from rejected->superseded: %+v", sup.LifecycleReceipt)

	// Cancel on a rejected task also succeeds.
	can := f.resolve("t_rej_cancel", "cancel", "no longer needed")
	wantEq(t, can.Status, TaskStatusCancelled, "cancelled status")

	ready, err := h.mgr.ReadyTasks(f.id)
	noErr(t, err, "ReadyTasks")
	wantTrue(t, len(ready) == 0, "no superseded/cancelled rejected tasks left in ReadyTasks: %v", ready)

	proofs := f.verifyProofs(false)
	wantTrue(t, proofs.AllVerified, "offline proof verification passes after superseding/cancelling rejected tasks: %+v", proofs)
}

func TestAutoSettleAndMarkWaitWakeCoordinatorWhenOnlyRejectedRemain(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	f := h.initSwarm("coord-wake-rej", "Wake On Rejected Stall", "Wake coordinator when only rejected tasks remain", func(r *InitSwarmRequest) {
		r.AutoSettle = false
		r.AutoDispatch = boolPtr(false)
	})
	f.spawn("w1", RoleWorker, "flash-next", parked)
	f.spawn("v1", RoleVerifier, "flash-next", parked)
	f.task("t6", "Original attempt", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("t6", "w1")
	f.report("w1", "t6", "gen 1")
	f.review("v1", "t6", true, "blocking issue")
	f.resolve("t6", "reject", "left rejected while creating rev 2", func(r *ResolveTaskRequest) { r.AutoReclaim = false })
	ls := f.live()
	ls.mu.Lock()
	mutateMetadataForTest(ls, func(st *SwarmSnapshot) { st.AutoSettle = true })
	ls.mu.Unlock()

	// Create and claim replacement t6_rev2; coordinator CAN park while t6_rev2 is active.
	f.task("t6_rev2", "Replacement attempt", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("t6_rev2", "w1")
	wRes, err := h.mgr.MarkWait(f.id, f.coordConv, WakeModeEvents)
	noErr(t, err, "MarkWait while replacement active")
	wantTrue(t, wRes.Parked, "coordinator should park while t6_rev2 is active, got %+v", wRes)

	// When t6_rev2 auto-settles, coordinator MUST wake because only rejected t6 remains.
	f.report("w1", "t6_rev2", "gen 1 rev 2")
	f.review("v1", "t6_rev2", false, "approved")
	wantEq(t, f.state().Tasks["t6_rev2"].Status, TaskStatusAccepted, "t6_rev2 accepted")
	h.ls.waitSentContains(t, f.coordConv, "SWARM NEEDS ATTENTION", 2*time.Second)

	// MarkWait and MarkWaitMulti must both refuse to park while only rejected t6 remains.
	wStall, err := h.mgr.MarkWait(f.id, f.coordConv, WakeModeEvents)
	noErr(t, err, "MarkWait with only rejected remaining")
	wantTrue(t, !wStall.Parked && strings.Contains(wStall.Reason, "SWARM NEEDS ATTENTION") && strings.Contains(wStall.Reason, "t6"),
		"expected SWARM NEEDS ATTENTION refusal, got %+v", wStall)

	wmStall, err := h.mgr.MarkWaitMulti(f.coordConv, "all", WakeModeEvents)
	noErr(t, err, "MarkWaitMulti with only rejected remaining")
	wantTrue(t, !wmStall.Parked && strings.Contains(wmStall.Reason, "SWARM NEEDS ATTENTION") && strings.Contains(wmStall.Reason, "t6"),
		"expected MarkWaitMulti SWARM NEEDS ATTENTION refusal, got %+v", wmStall)

	// Superseding t6 clears the stall and flips MarkWait to SWARM COMPLETE.
	f.resolve("t6", "supersede", "superseded by t6_rev2", func(r *ResolveTaskRequest) {
		r.SupersededBy = []string{"t6_rev2"}
	})
	wDone, err := h.mgr.MarkWait(f.id, f.coordConv, WakeModeEvents)
	noErr(t, err, "MarkWait after supersede")
	wantTrue(t, !wDone.Parked && strings.Contains(wDone.Reason, "SWARM COMPLETE"), "expected SWARM COMPLETE, got %+v", wDone)

	// Also verify cancel-of-last-active-task wakes coordinator when a rejected task + waiting_deps remain.
	f2 := h.initSwarm("coord-wake-rej-cancel", "Wake On Cancel Stall", "Wake on terminal surgery leaving rejected + waiting_deps", func(r *InitSwarmRequest) {
		r.AutoSettle = false
		r.AutoDispatch = boolPtr(false)
	})
	f2.spawn("w1", RoleWorker, "flash-next", parked)
	f2.spawn("v1", RoleVerifier, "flash-next", parked)
	f2.tasks(
		CreateTaskRequest{Name: "t_bad", Purpose: "Fails", Witnesses: []string{"v1"}},
		CreateTaskRequest{Name: "t_down", Purpose: "Depends on t_bad", DependsOn: []PendingTaskDep{{TaskName: "t_bad"}}, Witnesses: []string{"v1"}},
		CreateTaskRequest{Name: "t_other", Purpose: "Cancelled", Witnesses: []string{"v1"}},
	)
	f2.claim("t_bad", "w1")
	f2.report("w1", "t_bad", "bad")
	f2.review("v1", "t_bad", true, "no")
	f2.resolve("t_bad", "reject", "keep rejected", func(r *ResolveTaskRequest) { r.AutoReclaim = false })
	ls2 := f2.live()
	ls2.mu.Lock()
	mutateMetadataForTest(ls2, func(st *SwarmSnapshot) { st.AutoSettle = true })
	ls2.mu.Unlock()
	f2.claim("t_other", "w1")
	p2, err := h.mgr.MarkWait(f2.id, f2.coordConv, WakeModeEvents)
	noErr(t, err, "MarkWait f2 while t_other active")
	wantTrue(t, p2.Parked, "f2 coordinator parked while t_other active")
	f2.resolve("t_other", "cancel", "drop t_other")
	h.ls.waitSentContains(t, f2.coordConv, "SWARM NEEDS ATTENTION", 2*time.Second)
}
