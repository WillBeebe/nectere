package swarm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

func parkMemberForStrandedTest(f *swarmFixture, name string) {
	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, name, func(m *MemberRecord) {
		m.State = MemberStateWaiting
		m.WaitingExplicit = true
		m.PendingWakeSeq = 0
	})
	ls.mu.Unlock()
}

func TestStrandedSwarm_EnvParsing(t *testing.T) {
	t.Setenv(EnvStallRewakeSec, "")
	t.Setenv(EnvStallFailSec, "")
	tr := newStrandedSwarmTracker()
	wantEq(t, tr.rewakeInterval, 300*time.Second, "default rewake")
	wantEq(t, tr.failTimeout, 900*time.Second, "default fail")
	wantTrue(t, tr.rewakeEnabled && tr.failEnabled, "both enabled by default")

	t.Setenv(EnvStallRewakeSec, "off")
	t.Setenv(EnvStallFailSec, "OFF")
	tr = newStrandedSwarmTracker()
	wantTrue(t, !tr.rewakeEnabled && !tr.failEnabled, "off disables both")

	t.Setenv(EnvStallRewakeSec, "120")
	t.Setenv(EnvStallFailSec, "not-a-number")
	tr = newStrandedSwarmTracker()
	wantTrue(t, tr.rewakeEnabled && tr.rewakeInterval == 120*time.Second, "custom rewake")
	wantTrue(t, tr.failEnabled && tr.failTimeout == 900*time.Second, "invalid falls back to default")

	t.Setenv(EnvStallRewakeSec, "0")
	t.Setenv(EnvStallFailSec, "-5")
	tr = newStrandedSwarmTracker()
	wantEq(t, tr.rewakeInterval, 300*time.Second, "zero falls back")
	wantEq(t, tr.failTimeout, 900*time.Second, "negative falls back")
}

func TestStrandedSwarm_RejectedRemindsThenCancels(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true), withTiming(time.Hour, 5*time.Millisecond))
	h.mgr.SetStrandedSwarmTimingForTests(5*time.Minute, 15*time.Minute, true, true)
	f := h.initSwarm("coord-strand-rej", "Stranded Rejected", "Remind then cancel rejected-only swarm", func(r *InitSwarmRequest) {
		r.AutoSettle = false
		r.AutoDispatch = boolPtr(false)
	})
	f.spawn("w1", RoleWorker, "flash-next", parked)
	f.spawn("v1", RoleVerifier, "flash-next", parked)
	f.task("t1", "Draft", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("t1", "w1")
	f.report("w1", "t1", "v1")
	f.review("v1", "t1", true, "needs fix")
	f.resolve("t1", "reject", "leave rejected", func(r *ResolveTaskRequest) { r.AutoReclaim = false })
	parkMemberForStrandedTest(f, RoleCoordinator)
	parkMemberForStrandedTest(f, "w1")
	parkMemberForStrandedTest(f, "v1")

	ctx := context.Background()
	t0 := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)

	// Initial observation records firstSeen; no wake yet.
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0)
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0.Add(4*time.Minute))
	wantEq(t, f.state().Status, SwarmStatusActive, "still active before 5m")

	// At 5m: reminder #1 with close deadline and non-pending attention.
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0.Add(5*time.Minute))
	h.ls.waitSentContains(t, f.coordConv, "REMINDER #1", 2*time.Second)
	h.ls.waitSentContains(t, f.coordConv, "2026-12-17T10:15:00Z", 2*time.Second)
	st := f.state()
	wantEq(t, st.Status, SwarmStatusActive, "still active after reminder #1")
	hasNonPending := slices.ContainsFunc(st.Attention, func(ev AttentionEvent) bool {
		return ev.Kind == "swarm_stalled" && !ev.Pending
	})
	wantTrue(t, hasNonPending, "reminder attention must be non-pending")

	// Before 10m: no duplicate reminder. Avoid calling expectSysEntry (which reads the
	// board as coordinator and intentionally counts as coordinator MCP activity).
	sentAfterR1 := len(h.ls.sentFor(f.coordConv))
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0.Add(8*time.Minute))
	wantEq(t, len(h.ls.sentFor(f.coordConv)), sentAfterR1, "no duplicate reminder before 10m")
	wantTrue(t, slices.ContainsFunc(f.state().Attention, func(ev AttentionEvent) bool {
		return ev.Kind == "swarm_stalled" && strings.Contains(ev.Summary, "reminder #1")
	}), "expected reminder #1 attention")
	wantTrue(t, !slices.ContainsFunc(f.state().Attention, func(ev AttentionEvent) bool {
		return ev.Kind == "swarm_stalled" && strings.Contains(ev.Summary, "reminder #2")
	}), "unexpected reminder #2 before 10m")

	// At 10m: reminder #2.
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0.Add(10*time.Minute))
	h.ls.waitSentContains(t, f.coordConv, "REMINDER #2", 2*time.Second)

	// At 15m: auto-cancelled with stalled disposition and reason, members killed.
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0.Add(15*time.Minute))
	fin := f.state()
	wantEq(t, fin.Status, SwarmStatusCancelled, "cancelled at deadline")
	wantEq(t, fin.PruneDisposition, pruneDispositionStalled, "stalled disposition")
	wantTrue(t, strings.HasPrefix(fin.PruneReason, pruneReasonStalledPrefix), "reason=%q", fin.PruneReason)
	wantTrue(t, !f.live().active.Load(), "live active flag cleared")
	wantEq(t, fin.Members["w1"].State, MemberStateKilled, "worker killed")
	wantEq(t, fin.Members["v1"].State, MemberStateKilled, "verifier killed")
	expectSysEntry(t, f, "swarm_stalled", func(e BoardEntry) bool {
		return e.Author == strandedWatchdogActor && e.Meta["attempt"] == "1"
	}, "expected reminder #1 attributed to stall-watchdog")
	expectSysEntry(t, f, "swarm_stalled", func(e BoardEntry) bool {
		return e.Author == strandedWatchdogActor && e.Meta["attempt"] == "2"
	}, "expected reminder #2 attributed to stall-watchdog")
	expectSysEntry(t, f, "swarm_cancelled", func(e BoardEntry) bool {
		return e.Author == strandedWatchdogActor && e.Meta["disposition"] == pruneDispositionStalled
	}, "expected swarm_cancelled attributed to stall-watchdog")
	wantEq(t, h.mgr.SwarmCounts().Active, 0, "0 active swarms after cancel")
	wantEq(t, h.mgr.SwarmCounts().Cancelled, 1, "1 cancelled swarm")
}

func TestStrandedSwarm_MechanicalRecoveryPreventsCancel(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	h.mgr.SetStrandedSwarmTimingForTests(5*time.Minute, 15*time.Minute, true, true)
	f := h.initSwarm("coord-strand-mech", "Mechanical Recovery", "Auto-dispatch rescues unclaimed task", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
	})
	f.spawn("w1", RoleWorker, "flash-next", parked)
	f.spawn("v1", RoleVerifier, "flash-next", parked)
	f.task("t1", "Unclaimed work", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	parkMemberForStrandedTest(f, RoleCoordinator)

	// Re-enable AutoDispatch without invoking dispatch, simulating a missed trigger.
	ls := f.live()
	ls.mu.Lock()
	mutateMetadataForTest(ls, func(st *SwarmSnapshot) { st.AutoDispatch = true })
	ls.mu.Unlock()

	ctx := context.Background()
	t0 := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0)
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0.Add(5*time.Minute))

	st := f.state()
	wantEq(t, st.Status, SwarmStatusActive, "recovered swarm stays active")
	wantEq(t, st.Tasks["t1"].Status, TaskStatusActive, "t1 dispatched by mechanical recovery")
}

func TestStrandedSwarm_ProgressResetsLadder(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true), withTiming(time.Hour, 5*time.Millisecond))
	h.mgr.SetStrandedSwarmTimingForTests(5*time.Minute, 15*time.Minute, true, true)
	f := h.initSwarm("coord-strand-reset", "Progress Resets", "Task mutation resets stall clock", func(r *InitSwarmRequest) {
		r.AutoSettle = false
		r.AutoDispatch = boolPtr(false)
	})
	f.spawn("w1", RoleWorker, "flash-next", parked)
	f.spawn("v1", RoleVerifier, "flash-next", parked)
	f.task("t1", "Draft", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("t1", "w1")
	f.report("w1", "t1", "v1")
	f.review("v1", "t1", true, "bad")
	f.resolve("t1", "reject", "stop", func(r *ResolveTaskRequest) { r.AutoReclaim = false })
	parkMemberForStrandedTest(f, RoleCoordinator)
	parkMemberForStrandedTest(f, "w1")

	ctx := context.Background()
	t0 := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0)
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0.Add(10*time.Minute))

	// Coordinator responds at 12m by adding a replacement task.
	f.task("t2", "Replacement", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	parkMemberForStrandedTest(f, RoleCoordinator)

	// At 15m from t0, only 3m have elapsed since the new signature -> must NOT cancel.
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0.Add(15*time.Minute))
	wantEq(t, f.state().Status, SwarmStatusActive, "reset prevented cancel at old 15m mark")
}

func TestStrandedSwarm_KilledCoordinatorFastCancels(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	h := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor(), withIdleWait(true))
	h.mgr.SetStrandedSwarmTimingForTests(5*time.Minute, 15*time.Minute, true, true)
	f := h.initSwarm("coord-strand-dead", "Dead Coordinator", "Fast-cancel when coordinator is killed", func(r *InitSwarmRequest) {
		r.AutoSettle = false
		r.AutoDispatch = boolPtr(false)
	})
	f.spawn("w1", RoleWorker, "flash-next", parked)
	f.spawn("v1", RoleVerifier, "flash-next", parked)
	f.task("t1", "Draft", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("t1", "w1")
	f.report("w1", "t1", "v1")
	f.review("v1", "t1", true, "bad")
	f.resolve("t1", "reject", "stop", func(r *ResolveTaskRequest) { r.AutoReclaim = false })
	parkMemberForStrandedTest(f, "w1")
	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, RoleCoordinator, func(m *MemberRecord) {
		m.State = MemberStateKilled
		m.PendingWakeSeq = 0
	})
	ls.mu.Unlock()

	ctx := context.Background()
	t0 := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0)
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0.Add(5*time.Minute))
	wantEq(t, f.state().Status, SwarmStatusCancelled, "fast-cancelled at first due check without waiting 15m")
}

func TestStrandedSwarm_AllTerminalAndReviewedReady(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	h := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor(), withIdleWait(true))
	h.mgr.SetStrandedSwarmTimingForTests(5*time.Minute, 15*time.Minute, true, true)
	ctx := context.Background()
	t0 := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)

	// Case 1: all tasks terminal, coordinator parked and unresponsive.
	f1 := h.initSwarm("coord-strand-term", "All Terminal", "Cancel unclosed terminal swarm at deadline", func(r *InitSwarmRequest) {
		r.AutoSettle = false
		r.AutoDispatch = boolPtr(false)
	})
	f1.spawn("w1", RoleWorker, "flash-next", parked)
	f1.spawn("v1", RoleVerifier, "flash-next", parked)
	f1.task("t1", "Done", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f1.claim("t1", "w1")
	f1.report("w1", "t1", "ok")
	f1.review("v1", "t1", false, "ok")
	f1.resolve("t1", "accept", "ok")
	parkMemberForStrandedTest(f1, RoleCoordinator)
	parkMemberForStrandedTest(f1, "w1")

	// Case 2: fully reviewed task awaiting resolution (coordinator parked).
	f2 := h.initSwarm("coord-strand-rev", "Reviewed Ready", "Cancel un-resolved reviewed swarm at deadline", func(r *InitSwarmRequest) {
		r.AutoSettle = false
		r.AutoDispatch = boolPtr(false)
	})
	f2.spawn("w1", RoleWorker, "flash-next", parked)
	f2.spawn("v1", RoleVerifier, "flash-next", parked)
	f2.task("t1", "Reviewed", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f2.claim("t1", "w1")
	f2.report("w1", "t1", "ok")
	f2.review("v1", "t1", true, "dissent")
	parkMemberForStrandedTest(f2, RoleCoordinator)
	parkMemberForStrandedTest(f2, "w1")

	h.mgr.CheckStrandedSwarmsForTests(ctx, t0)
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0.Add(15*time.Minute))
	wantEq(t, f1.state().Status, SwarmStatusCancelled, "all-terminal cancelled")
	wantEq(t, f2.state().Status, SwarmStatusCancelled, "reviewed-ready cancelled")
}

func TestStrandedSwarm_GuardsSkipActiveAndPendingWork(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	h.mgr.SetStrandedSwarmTimingForTests(5*time.Minute, 15*time.Minute, true, true)
	ctx := context.Background()
	t0 := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)

	makeParked := func(id string) *swarmFixture {
		f := h.initSwarm("coord-"+id, id, id, func(r *InitSwarmRequest) {
			r.AutoSettle = false
			r.AutoDispatch = boolPtr(false)
		})
		f.spawn("w1", RoleWorker, "flash-next", parked)
		f.spawn("v1", RoleVerifier, "flash-next", parked)
		f.task("t1", "Task", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
		parkMemberForStrandedTest(f, RoleCoordinator)
		return f
	}

	// 1. Paused
	fPaused := makeParked("guard-paused")
	ls := fPaused.live()
	ls.mu.Lock()
	ls.aggregate.SetPaused(true)
	ls.mu.Unlock()

	// 2. PendingReclaim on rejected task
	fReclaim := makeParked("guard-reclaim")
	ls = fReclaim.live()
	ls.mu.Lock()
	mutateTaskForTest(ls, "t1", func(task *TaskRecord) {
		task.Status = TaskStatusRejected
		task.PendingReclaim = &PendingReclaimSpec{Caller: RoleCoordinator, Assignee: "w1", Witnesses: []string{"v1"}}
	})
	ls.mu.Unlock()

	// 3. waiting_hold only
	fHold := makeParked("guard-hold")
	ls = fHold.live()
	ls.mu.Lock()
	mutateTaskForTest(ls, "t1", func(task *TaskRecord) {
		task.Status = TaskStatusWaitingHold
	})
	ls.mu.Unlock()

	// 4. Pending human-escalatable attention
	fAttn := makeParked("guard-attn")
	ls = fAttn.live()
	ls.mu.Lock()
	ls.aggregate.AppendAttention(AttentionEvent{ID: "perm-1", Kind: "permission", Summary: "Approve", Pending: true, Timestamp: t0})
	ls.mu.Unlock()

	// 5. Coordinator MemberStateWorking
	fWorking := makeParked("guard-working")
	ls = fWorking.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, RoleCoordinator, func(m *MemberRecord) { m.State = MemberStateWorking })
	ls.mu.Unlock()

	// 6. Coordinator confirmed RUNNING in LS
	fLSRun := makeParked("guard-lsrun")
	h.ls.setStatus(fLSRun.coordConv, "CASCADE_RUN_STATUS_RUNNING")

	// 7. Partially reviewed (still waiting on second witness)
	fPartRev := makeParked("guard-partrev")
	fPartRev.spawn("v2", RoleVerifier, "flash-next", parked)
	fPartRev.task("t2", "Dual", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1", "v2"} })
	fPartRev.claim("t2", "w1")
	fPartRev.report("w1", "t2", "ok")
	fPartRev.review("v1", "t2", false, "ok")
	parkMemberForStrandedTest(fPartRev, RoleCoordinator)
	parkMemberForStrandedTest(fPartRev, "w1")

	// 7a. Open Accord awaiting quorum
	fAccord := makeParked("guard-accord")
	fAccord.openAccord("g1", "Approve direction", []string{"v1"}, []AccordOptionSpec{
		{ID: "a", Title: "Option A"},
		{ID: "b", Title: "Option B"},
	})
	parkMemberForStrandedTest(fAccord, RoleCoordinator)
	parkMemberForStrandedTest(fAccord, "v1")

	h.mgr.CheckStrandedSwarmsForTests(ctx, t0)
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0.Add(20*time.Minute))

	for _, f := range []*swarmFixture{fPaused, fReclaim, fHold, fAttn, fWorking, fLSRun, fPartRev, fAccord} {
		wantEq(t, f.state().Status, SwarmStatusActive, fmt.Sprintf("guarded swarm %s must stay active", f.id))
	}

	// 7b. Coordinator woken, then called an MCP tool after wake (e.g. awaiting user reply) -> stays active.
	fAcked := makeParked("guard-acked")
	ls = fAcked.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, RoleCoordinator, func(m *MemberRecord) {
		m.State = MemberStateWorking
		m.LastWokenSeq = ls.aggregate.BoardSeq()
		m.LastReadSeq = 0
		m.LastActiveAt = t0.Add(-time.Minute)
	})
	ls.mu.Unlock()
	mAct := t0.Add(-10 * time.Second)
	h.mgr.touchMemberActivityAtomic(fAcked.id, RoleCoordinator, fAcked.coordConv, mAct)
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0)
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0.Add(20*time.Minute))
	wantEq(t, fAcked.state().Status, SwarmStatusActive, "coordinator with MCP activity after wake must stay active")

	// 7c. Waiting coordinator with a deferred pending wake (e.g. unreachable/battle-blocked) IS cancelled at deadline.
	fDeferred := makeParked("guard-deferred-coord")
	ls = fDeferred.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, RoleCoordinator, func(m *MemberRecord) {
		m.State = MemberStateWaiting
		m.PendingWakeSeq = ls.aggregate.BoardSeq() + 5
		m.LastReadSeq = 0
	})
	ls.mu.Unlock()
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0)
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0.Add(20*time.Minute))
	wantEq(t, fDeferred.state().Status, SwarmStatusCancelled, "waiting coordinator with stalled deferred wake must cancel at deadline")

	// 8. Transient LS error skips cancel.
	fLSErr := makeParked("guard-lserr")
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0)
	h.ls.setTrajErr(errors.New("transient ls outage"))
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0.Add(20*time.Minute))
	wantEq(t, fLSErr.state().Status, SwarmStatusActive, "transient LS error must not cancel swarm")
	h.ls.setTrajErr(nil)
}

func TestStrandedSwarm_DisableFailStepAndAutoReworkCause(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true), withTiming(time.Hour, 5*time.Millisecond))
	h.mgr.SetStrandedSwarmTimingForTests(5*time.Minute, 0, true, false)

	f := h.initSwarm("coord-strand-nofail", "No Auto Cancel", "Remind only when fail step disabled", func(r *InitSwarmRequest) {
		r.GuidedReview = true
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.MaxAutoRework = 3
		r.DefaultWitnessCount = 2
	})
	f.spawn("w1", RoleWorker, "flash-next", parked)
	f.spawnMixed(nil,
		SpawnMemberRequest{Name: "vo-1", Role: RoleVerifier, Model: "opus-low", Brief: "v", StartParked: true},
		SpawnMemberRequest{Name: "vg-1", Role: RoleVerifier, Model: "flash-next", Brief: "v", StartParked: true},
	)
	f.task("t1", "Dual", func(r *CreateTaskRequest) { r.Witnesses = []string{"vo-1", "vg-1"} })
	f.claim("t1", "w1")
	f.report("w1", "t1", "gen 1")
	f.review("vo-1", "t1", false, "ok")
	_, err := h.mgr.KillMember(context.Background(), f.id, f.coordConv, "vo-1", false)
	noErr(t, err, "kill vo-1")
	f.review("vg-1", "t1", true, "missing detail")

	// Escalation wake must report auto-rework could not start with cause, not exceeded max_auto_rework.
	h.ls.waitSentContains(t, f.coordConv, "auto-rework could not start", 2*time.Second)
	for _, msg := range h.ls.sentFor(f.coordConv) {
		if strings.Contains(msg.Prompt, "auto-rework could not start") {
			wantTrue(t, !strings.Contains(msg.Prompt, "exceeded max_auto_rework"), "misleading prefix: %s", msg.Prompt)
			wantTrue(t, strings.Contains(msg.Prompt, "vo-1"), "expected missing witness name in cause: %s", msg.Prompt)
		}
	}

	// With fail step disabled, swarm reminds but does not cancel even after 30m.
	parkMemberForStrandedTest(f, RoleCoordinator)
	parkMemberForStrandedTest(f, "w1")
	parkMemberForStrandedTest(f, "vg-1")
	ctx := context.Background()
	t0 := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0)
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0.Add(30*time.Minute))
	wantEq(t, f.state().Status, SwarmStatusActive, "fail=off keeps swarm active")
	h.ls.waitSentContains(t, f.coordConv, "automatic cancellation is disabled", 2*time.Second)

	// Rewake disabled (fail-only): skips reminders at 5m/10m and cancels cleanly at 15m.
	h2 := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true), withTiming(time.Hour, 5*time.Millisecond))
	h2.mgr.SetStrandedSwarmTimingForTests(0, 15*time.Minute, false, true)
	f2 := h2.initSwarm("coord-strand-norewake", "Fail Only", "Cancel without reminders when rewake disabled", func(r *InitSwarmRequest) {
		r.AutoSettle = false
		r.AutoDispatch = boolPtr(false)
	})
	f2.spawn("w1", RoleWorker, "flash-next", parked)
	f2.task("t1", "Unclaimed")
	parkMemberForStrandedTest(f2, RoleCoordinator)
	h2.mgr.CheckStrandedSwarmsForTests(ctx, t0)
	h2.mgr.CheckStrandedSwarmsForTests(ctx, t0.Add(10*time.Minute))
	wantEq(t, f2.state().Status, SwarmStatusActive, "still active before fail deadline")
	wantTrue(t, !slices.ContainsFunc(f2.state().Attention, func(ev AttentionEvent) bool {
		return ev.Kind == "swarm_stalled"
	}), "no stall reminder emitted when rewake=off")
	h2.mgr.CheckStrandedSwarmsForTests(ctx, t0.Add(15*time.Minute))
	fin2 := f2.state()
	wantEq(t, fin2.Status, SwarmStatusCancelled, "fail-only cancels at deadline")
	wantTrue(t, strings.Contains(fin2.PruneReason, "after 0 reminder(s)"), "reason=%q", fin2.PruneReason)
}

func TestStrandedSwarm_ChildIdleTTLRespected(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	h := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor(), withIdleWait(true))
	h.mgr.SetStrandedSwarmTimingForTests(5*time.Minute, 15*time.Minute, true, true)
	parent := h.initSwarm("coord-parent", "Parent", "Parent", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	parent.spawn("pw", RoleWorker, "flash-next", parked)
	parent.spawn("pv", RoleVerifier, "flash-next", parked)
	parent.task("pt", "Delegate", func(r *CreateTaskRequest) { r.Witnesses = []string{"pv"} })
	parent.claim("pt", "pw")

	childSnap, err := h.mgr.InitSwarm(context.Background(), InitSwarmRequest{
		CoordinatorConvID: parent.state().Members["pw"].ConversationID,
		ParentSwarmID:     parent.id,
		ParentTaskName:    "pt",
		Title:             "Child",
		GoalPurpose:       "Child work",
		AutoDispatch:      boolPtr(false),
	})
	noErr(t, err, "init child")
	childLS, err := h.mgr.getLive(childSnap.SwarmID)
	noErr(t, err, "get child")
	_, err = h.mgr.CreateTask(CreateTaskRequest{
		SwarmID:      childSnap.SwarmID,
		CallerConvID: parent.state().Members["pw"].ConversationID,
		Name:         "ct",
		Purpose:      "Child task",
	})
	noErr(t, err, "create child task")
	childLS.mu.Lock()
	mutateMemberForTest(childLS, RoleCoordinator, func(m *MemberRecord) {
		m.State = MemberStateWaiting
		m.PendingWakeSeq = 0
	})
	mutateMetadataForTest(childLS, func(st *SwarmSnapshot) {
		if st.Budget == nil {
			st.Budget = &TreeBudget{}
		}
		st.Budget.IdleTTLSeconds = 900
	})
	childLS.mu.Unlock()

	ctx := context.Background()
	t0 := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0)
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0.Add(20*time.Minute))
	got, _ := h.mgr.GetSwarm(childSnap.SwarmID)
	wantEq(t, got.Status, SwarmStatusActive, "child with IdleTTLSeconds>0 left to CheckChildSwarmTTLs")

	// Disable IdleTTL on child -> stranded ladder prunes it cleanly.
	childLS.mu.Lock()
	mutateMetadataForTest(childLS, func(st *SwarmSnapshot) {
		st.Budget.IdleTTLSeconds = 0
		if st.Recursion != nil {
			st.Recursion.IdleTTLSeconds = 0
		}
	})
	childLS.mu.Unlock()
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0.Add(21*time.Minute))
	h.mgr.CheckStrandedSwarmsForTests(ctx, t0.Add(40*time.Minute))
	got, _ = h.mgr.GetSwarm(childSnap.SwarmID)
	wantEq(t, got.Status, SwarmStatusPruned, "child without IdleTTL pruned when stranded")
}
