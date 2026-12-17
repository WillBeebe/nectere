package swarm

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

func clearMemberAtomicActivityForTest(mgr *Manager, swarmID, memberName, convID string) {
	keys := []string{"conv:" + convID, "mem:" + swarmID + "|" + memberName}
	for _, k := range keys {
		mgr.memberActivityNano.Delete(k)
		if mgr.wsBus != nil {
			mgr.wsBus.ClearMemberActivity(k)
		}
	}
}

func TestPhase0C_Watchdog_WaitingExplicitActiveEscalatedAndAtomicLastActive(t *testing.T) {
	t.Run("WaitingExplicit_Respected_NoCoerciveWaitPrompt", func(t *testing.T) {
		h := newFastHarness(t, withStoppedWatchdog())
		wd := newSwarmWatchdog(h.mgr, h.ls, 25*time.Millisecond)
		t.Cleanup(wd.Stop)
		wd.SetWitnessStallTimeout(25 * time.Millisecond)
		wd.SetWitnessEscalateTimeout(25 * time.Millisecond)
		wd.SetActiveStallTimeout(20 * time.Millisecond)

		f := h.initSwarm("conv-p0c-wd-wait", "WaitingExplicit Respect", "Never escalate parked workers or coerce nex_wait")
		wParked := f.spawn("wparked", RoleWorker, "")
		wIdle := f.spawn("widle", RoleWorker, "")
		f.spawn("v1", RoleVerifier, "", parked)

		f.task("t_parked", "Parked active lease", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
		f.task("t_idle", "Unparked active lease", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
		f.claim("t_parked", "wparked")
		f.claim("t_idle", "widle")

		// Finish the asynchronous claim wakes before measuring watchdog traffic.
		// Otherwise a late lease notice can look like a recovery prompt or
		// update the simulated idle worker's activity after it has been aged.
		for _, member := range []string{"wparked", "widle"} {
			waitWakerIdle(t, h.mgr, f.id, member, 2*time.Second)
		}

		// Acknowledge the coordinator's task_claimed assignment, then explicitly park wParked while holding t_parked.
		_, err := h.mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: f.id, CallerConvID: wParked.ConversationID})
		noErr(t, err, "ReadBoard wParked")
		wr, err := h.mgr.MarkWaitWithOptions(f.id, wParked.ConversationID, WakeModeMentions, WaitOptions{AllowParkWithActiveLease: true})
		noErr(t, err, "MarkWaitWithOptions wParked")
		wantTrue(t, wr.Parked && wr.WaitingExplicit, "wparked should be WaitingExplicit: %+v", wr)

		// Age both workers past activeStallTimeout so watchdog evaluates both.
		past := time.Now().UTC().Add(-10 * time.Second)
		ls := f.live()
		ls.mu.Lock()
		for _, mn := range []string{"wparked", "widle"} {
			if m := ls.aggregate.Member(mn); m != nil {
				mutateMemberForTest(ls, mn, func(m *MemberRecord) { m.LastActiveAt = past })
			}
		}
		mutateTaskForTest(ls, "t_parked", func(task *TaskRecord) { task.UpdatedAt = past })
		mutateTaskForTest(ls, "t_idle", func(task *TaskRecord) { task.UpdatedAt = past })
		ls.mu.Unlock()
		clearMemberAtomicActivityForTest(h.mgr, f.id, "wparked", wParked.ConversationID)
		clearMemberAtomicActivityForTest(h.mgr, f.id, "widle", wIdle.ConversationID)

		h.ls.setStatus(wParked.ConversationID, "CASCADE_RUN_STATUS_IDLE")
		h.ls.setStatus(wIdle.ConversationID, "CASCADE_RUN_STATUS_IDLE")

		beforeParked := len(h.ls.sentFor(wParked.ConversationID))
		beforeIdle := len(h.ls.sentFor(wIdle.ConversationID))

		time.Sleep(35 * time.Millisecond)
		wd.tick()
		wd.Join()

		waitUntil(t, 2*time.Second, "idle worker recovery", func() bool {
			sent := h.ls.sentFor(wIdle.ConversationID)
			return len(sent) > beforeIdle && strings.Contains(sent[len(sent)-1].Prompt, "[ACTIVE LEASE RECOVERY")
		})
		waitWakerIdle(t, h.mgr, f.id, "wparked", 2*time.Second)

		// 1) Parked worker MUST receive 0 recovery nudges.
		afterParked := h.ls.sentFor(wParked.ConversationID)
		wantEq(t, len(afterParked), beforeParked, "parked WaitingExplicit worker must not receive active recovery")

		// 2) Unparked idle worker MUST receive recovery prompt, and it MUST NOT forbid nex_wait.
		afterIdle := h.ls.sentFor(wIdle.ConversationID)
		wantTrue(t, len(afterIdle) > beforeIdle, "idle worker should receive active lease recovery")
		latestPrompt := afterIdle[len(afterIdle)-1].Prompt
		wantContains(t, latestPrompt, "[ACTIVE LEASE RECOVERY", "active lease recovery prompt")
		wantTrue(t, !strings.Contains(latestPrompt, "Do NOT call nex_wait"), "prompt must not forbid nex_wait: %q", latestPrompt)
	})

	t.Run("ActiveEscalated_NotSelfWiped_AndPrunedOnTransition", func(t *testing.T) {
		h := newFastHarness(t, withStoppedWatchdog())
		wd := newSwarmWatchdog(h.mgr, h.ls, 25*time.Millisecond)
		t.Cleanup(wd.Stop)
		wd.SetActiveStallTimeout(25 * time.Millisecond)

		f := h.initSwarm("conv-p0c-wd-esc", "ActiveEscalated Lifecycle", "Fix self-wiping activeEscalated map")
		w1 := f.spawn("w1", RoleWorker, "")
		f.spawn("v1", RoleVerifier, "", parked)
		f.task("t_esc", "Monitor escalation map", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
		f.claim("t_esc", "w1")

		past := time.Now().UTC().Add(-10 * time.Second)
		ls := f.live()
		ls.mu.Lock()
		mutateMemberForTest(ls, "w1", func(member *MemberRecord) { member.LastActiveAt = past })
		mutateTaskForTest(ls, "t_esc", func(task *TaskRecord) { task.UpdatedAt = past })
		ls.mu.Unlock()
		clearMemberAtomicActivityForTest(h.mgr, f.id, "w1", w1.ConversationID)
		h.ls.setStatus(w1.ConversationID, "CASCADE_RUN_STATUS_IDLE")

		// Tick 1: triggers initial active recovery (recorded in wd.activeRecovered).
		wd.tick()
		wd.Join()

		keyGen1 := watchdogActiveTaskKey(f.id, "t_esc", 1, "w1")
		_, hasRec1 := wd.Status().ActiveRecovered[keyGen1]
		_, hasEsc1 := wd.Status().ActiveEscalated[keyGen1]
		wantTrue(t, hasRec1 && !hasEsc1, "tick 1 should recover without escalating yet")

		// Allow tick 1's async wake (10ms) + activeStallTimeout (25ms) to elapse while still IDLE -> Tick 2 escalates.
		time.Sleep(60 * time.Millisecond)
		coordBeforeEsc := len(h.ls.sentFor(f.coordConv))
		wd.tick()
		wd.Join()

		hasEsc2 := wd.Status().ActiveEscalated[keyGen1]
		wantTrue(t, hasEsc2, "tick 2 should populate activeEscalated[%s]", keyGen1)

		// Wait for tick 2's escalation wake to finish delivering to coordinator before recording baseline.
		escDeadline := time.Now().Add(time.Second)
		for time.Now().Before(escDeadline) && len(h.ls.sentFor(f.coordConv)) == coordBeforeEsc {
			time.Sleep(10 * time.Millisecond)
		}
		coordMsgsBefore := len(h.ls.sentFor(f.coordConv))
		wantTrue(t, coordMsgsBefore > coordBeforeEsc, "tick 2 should deliver coordinator escalation wake")

		// Bump atomic activity temporarily (simulating a brief wake or PreInvocation) while lease remains (gen=1, active):
		// activeEscalated MUST NOT self-wipe just because stalledActive becomes empty on this tick!
		h.mgr.touchMemberActivityAtomic(f.id, "w1", w1.ConversationID, time.Now().UTC())
		wd.tick()
		wd.Join()

		stillHasRec := !wd.Status().ActiveRecovered[keyGen1].IsZero()
		stillHasEsc := wd.Status().ActiveEscalated[keyGen1]
		wantTrue(t, stillHasRec && stillHasEsc, "activeEscalated[%s] must NOT self-wipe on active task activity bump", keyGen1)

		// Even if worker falls idle again past timeout, coordinator must NOT be spammed a 2nd time for gen=1.
		time.Sleep(60 * time.Millisecond)
		ls.mu.Lock()
		mutateMemberForTest(ls, "w1", func(member *MemberRecord) { member.LastActiveAt = time.Now().UTC().Add(-10 * time.Second) })
		mutateTaskForTest(ls, "t_esc", func(task *TaskRecord) { task.UpdatedAt = time.Now().UTC().Add(-10 * time.Second) })
		ls.mu.Unlock()
		clearMemberAtomicActivityForTest(h.mgr, f.id, "w1", w1.ConversationID)
		wd.tick()
		wd.Join()
		wantEq(t, len(h.ls.sentFor(f.coordConv)), coordMsgsBefore, "coordinator must not receive duplicate escalation for same gen=1 key")

		// Transition task to terminal Accepted -> Tick must now prune keyGen1 cleanly.
		f.complete("t_esc", "w1", "v1", "done")
		wd.tick()
		wd.Join()

		_, recAfterDone := wd.Status().ActiveRecovered[keyGen1]
		_, escAfterDone := wd.Status().ActiveEscalated[keyGen1]
		wantTrue(t, !recAfterDone && !escAfterDone, "terminal task must prune activeRecovered & activeEscalated for %s", keyGen1)
	})

	t.Run("AtomicLastActiveAt_AllSourcesAndWatchdogSuppression", func(t *testing.T) {
		repoDir := initTestGitRepo(t)
		h := newTestHarness(t, withStoppedWatchdog())
		wd := newSwarmWatchdog(h.mgr, h.ls, 25*time.Millisecond)
		t.Cleanup(wd.Stop)
		wd.SetActiveStallTimeout(25 * time.Millisecond)

		f := initWSSwarm(h, "conv-p0c-atomic", "Atomic Activity Swarm", "Verify atomic LastActiveAt updates", "file://"+repoDir)
		w1 := f.spawn("w1", RoleWorker, "")
		f.spawn("v1", RoleVerifier, "", parked)
		f.task("t_atom", "Exercise atomic activity sources", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"pkg/a.go"}
			r.Witnesses = []string{"v1"}
		})
		f.claim("t_atom", "w1")

		past := time.Now().UTC().Add(-5 * time.Minute)
		backdate := func() {
			ls := f.live()
			ls.mu.Lock()
			mutateMemberForTest(ls, "w1", func(member *MemberRecord) { member.LastActiveAt = past })
			mutateTaskForTest(ls, "t_atom", func(task *TaskRecord) { task.UpdatedAt = past })
			ls.mu.Unlock()
			clearMemberAtomicActivityForTest(h.mgr, f.id, "w1", w1.ConversationID)
		}

		// Source 1: LS StepCount delta during wd.tick()
		backdate()
		h.ls.locked(func() {
			h.ls.statuses[w1.ConversationID] = "CASCADE_RUN_STATUS_IDLE"
			h.ls.stepCounts[w1.ConversationID] = 1
		})
		wd.tick() // seed baseline stepCount=1 while past -> note StepCount=1 doesn't bump until > prev, so re-backdate & clear recovery
		wd.Join()
		wd.ResetRecoveryForTests()
		backdate()
		h.ls.locked(func() { h.ls.stepCounts[w1.ConversationID] = 3 }) // delta > 0!
		beforeMsgs := len(h.ls.sentFor(w1.ConversationID))
		wd.tick()
		wd.Join()
		wantEq(t, len(h.ls.sentFor(w1.ConversationID)), beforeMsgs, "StepCount delta must suppress active recovery")
		snap1 := f.state()
		wantTrue(t, snap1.Members["w1"].LastActiveAt.After(past.Add(time.Minute)), "GetSwarm projects atomic StepCount LastActiveAt")

		// Staleness is measured against the five-minute-old fixture. A
		// workspace Git query can take longer than the 25 ms polling interval.
		const activeTimeout = time.Minute
		// Source 2: PreInvocation
		backdate()
		_ = h.mgr.BuildPreInvocationDelta(w1.ConversationID)
		_, _, _, stalledPre, _ := h.mgr.collectWatchdogSnapshot(25*time.Millisecond, activeTimeout)
		wantEq(t, len(stalledPre), 0, "PreInvocation atomic bump must suppress stalled active candidate")

		// Source 3: RecordFileEdit
		backdate()
		_, _, _, beforeEdit, _ := h.mgr.collectWatchdogSnapshot(25*time.Millisecond, activeTimeout)
		wantEq(t, len(beforeEdit), 1, "backdated worker must be stalled before RecordFileEdit")
		_, err := h.mgr.RecordFileEdit(FileEditHookRequest{
			ConversationID: w1.ConversationID,
			WorkspacePaths: []string{repoDir},
			EditedPath:     filepath.Join(repoDir, "pkg/a.go"),
		})
		noErr(t, err, "RecordFileEdit")
		_, _, _, stalledEdit, _ := h.mgr.collectWatchdogSnapshot(25*time.Millisecond, activeTimeout)
		wantEq(t, len(stalledEdit), 0, "RecordFileEdit atomic bump must suppress stalled active candidate")

		// Source 4: MCP calls + concurrent -race hammering
		backdate()
		var wg sync.WaitGroup
		for i := range 6 {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				switch idx % 3 {
				case 0:
					_, _ = h.mgr.PostBoard(PostBoardRequest{SwarmID: f.id, CallerConvID: w1.ConversationID, Text: fmt.Sprintf("mcp %d", idx), Silent: true})
				case 1:
					_ = h.mgr.BuildPreInvocationDelta(w1.ConversationID)
				default:
					_, _ = h.mgr.RecordFileEdit(FileEditHookRequest{ConversationID: w1.ConversationID, WorkspacePaths: []string{repoDir}, EditedPath: filepath.Join(repoDir, "pkg/a.go")})
				}
			}(i)
		}
		wg.Wait()
		snap2 := f.state()
		wantTrue(t, snap2.Members["w1"].LastActiveAt.After(past.Add(time.Minute)), "GetSwarm projects latest atomic activity cleanly")
	})
}

func TestPhase0C_DualLeaseReworkGuard_RoutesToIdleOrDefersCleanly(t *testing.T) {
	t.Run("ReroutesToIdlePoolWorker_NoDualActiveLease", func(t *testing.T) {
		h := newTestHarness(t, withStoppedWatchdog(), withIdleWait(true))
		f := h.initSwarm("conv-p0c-dl-route", "Dual-Lease Reroute Swarm", "Prevent stacking two active leases on one worker", func(r *InitSwarmRequest) {
			r.AutoSettle = true
			r.AutoDispatch = boolPtr(true)
			r.MaxAutoRework = 2
		})
		w1 := f.spawn("w1", RoleWorker, "")
		w2 := f.spawn("w2", RoleWorker, "", parked)
		_ = f.spawn("v1", RoleVerifier, "", parked)

		f.tasks(
			CreateTaskRequest{Name: "task_a", Purpose: "Task A", Witnesses: []string{"v1"}},
			CreateTaskRequest{Name: "task_b", Purpose: "Task B", Witnesses: []string{"v1"}},
		)
		// w1 completes gen=1 report on task_a, then claims task_b so w1 now holds active lease on task_b.
		f.claim("task_a", "w1")
		f.report("w1", "task_a", "task a gen 1 attempt")
		f.claim("task_b", "w1")

		// v1 submits blocking dissent -> AutoSettle rejects task_a and tries auto_reclaim.
		revRec := f.review("v1", "task_a", true, "blocking dissent on gen 1")
		wantEq(t, revRec.Status, TaskStatusActive, "task_a should auto-reclaim to idle pool worker")
		wantEq(t, revRec.Generation, uint64(2), "task_a should advance to gen 2")
		wantEq(t, revRec.Assignee, "w2", "task_a gen 2 must route to idle w2 instead of busy w1")

		// Verify w1 still holds ONLY task_b (1 active lease) and w2 holds ONLY task_a (1 active lease).
		w1Active := h.mgr.ActiveTasksForMember(f.id, w1.ConversationID)
		w2Active := h.mgr.ActiveTasksForMember(f.id, w2.ConversationID)
		wantTrue(t, slices.Equal(w1Active, []string{"task_b"}), "w1 active tasks=%v, want [task_b]", w1Active)
		wantTrue(t, slices.Equal(w2Active, []string{"task_a"}), "w2 active tasks=%v, want [task_a]", w2Active)
	})

	t.Run("DefersToReadyQueue_WhenAllWorkersBusy_ZeroStackedLeases", func(t *testing.T) {
		h := newTestHarness(t, withStoppedWatchdog(), withIdleWait(true))
		f := h.initSwarm("conv-p0c-dl-defer", "Dual-Lease Defer Swarm", "Defer rework to ready queue when every worker is busy", func(r *InitSwarmRequest) {
			r.AutoSettle = true
			r.AutoDispatch = boolPtr(true)
			r.MaxAutoRework = 2
		})
		w1 := f.spawn("w1", RoleWorker, "")
		w2 := f.spawn("w2", RoleWorker, "")
		_ = f.spawn("v1", RoleVerifier, "", parked)

		f.tasks(
			CreateTaskRequest{Name: "task_a", Purpose: "Task A", Witnesses: []string{"v1"}},
			CreateTaskRequest{Name: "task_b", Purpose: "Task B", Witnesses: []string{"v1"}},
			CreateTaskRequest{Name: "task_c", Purpose: "Task C", Witnesses: []string{"v1"}},
		)
		f.claim("task_a", "w1")
		f.report("w1", "task_a", "task a gen 1 attempt")
		// Both w1 and w2 now hold active task leases.
		f.claim("task_b", "w1")
		f.claim("task_c", "w2")

		// v1 submits blocking dissent -> AutoSettle must NOT stack a 2nd lease onto w1 or w2.
		revRec := f.review("v1", "task_a", true, "fix missing check in A")
		wantEq(t, revRec.Status, TaskStatusUnclaimed, "task_a should defer to ready Unclaimed when all workers busy")
		wantEq(t, revRec.Assignee, "", "deferred task_a must have empty assignee")
		wantTrue(t, revRec.Lease == nil, "deferred task_a must release lease")
		wantContains(t, revRec.ResolutionReason, "fix missing check in A", "dissent notes preserved for next claim")

		wantEq(t, len(h.mgr.ActiveTasksForMember(f.id, w1.ConversationID)), 1, "w1 must hold 1 active lease")
		wantEq(t, len(h.mgr.ActiveTasksForMember(f.id, w2.ConversationID)), 1, "w2 must hold 1 active lease")

		// Check board recorded task_rework_deferred.
		board, err := h.mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: f.id, Actions: []string{"task_rework_deferred"}})
		noErr(t, err, "ReadBoardWithOptions task_rework_deferred")
		wantEq(t, len(board.Entries), 1, "task_rework_deferred board entry count")

		// Once w2 reports task_c and calls MarkWait, AutoDispatch steals deferred task_a cleanly as gen=2!
		f.report("w2", "task_c", "c complete")
		wr, err := h.mgr.MarkWait(f.id, w2.ConversationID, WakeModeMentions)
		noErr(t, err, "MarkWait w2 steals deferred rework")
		wantTrue(t, !wr.Parked && wr.PendingWork != nil && slices.Equal(wr.PendingWork.ActiveTasks, []string{"task_a"}), "MarkWait steal=%+v", wr)

		snap := f.state()
		wantEq(t, snap.Tasks["task_a"].Status, TaskStatusActive, "task_a reclaimed as Active")
		wantEq(t, snap.Tasks["task_a"].Generation, uint64(2), "task_a gen=2 after deferred steal")
		wantEq(t, snap.Tasks["task_a"].Assignee, "w2", "task_a assigned to w2")
	})
}

func TestPhase0C_StopGuardCircuitBreaker_3StrikesAndReset(t *testing.T) {
	h := newTestHarness(t, withStoppedWatchdog(), withIdleWait(true))
	f := h.initSwarm("conv-p0c-sg", "StopGuard Circuit Breaker", "Verify 3-strike circuit breaker + CLI hint + mcp_detached")
	w1 := f.spawn("w1", RoleWorker, "")
	f.spawn("v1", RoleVerifier, "", parked)
	f.task("t_sg", "Held task for stop guard", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("t_sg", "w1")

	// Strike 1: normal reminder without CLI fallback.
	cont1, msg1 := h.mgr.CheckStopGuard(w1.ConversationID)
	wantTrue(t, cont1, "strike 1 should block stop")
	wantContains(t, msg1, "t_sg", "strike 1 normal reminder")
	wantTrue(t, !strings.Contains(msg1, "NECTERE_EXEC_TOKEN"), "strike 1 must not inject CLI fallback")

	// Strike 2 (0 intervening MCP calls): injects dag-ctl CLI fallback + NECTERE_EXEC_TOKEN hint.
	cont2, msg2 := h.mgr.CheckStopGuard(w1.ConversationID)
	wantTrue(t, cont2, "strike 2 should block stop with CLI fallback")
	wantContains(t, msg2, "dag-ctl swarm work-report", "strike 2 CLI work-report hint")
	wantContains(t, msg2, "dag-ctl swarm wait", "strike 2 CLI wait hint")
	wantContains(t, msg2, "NECTERE_EXEC_TOKEN", "strike 2 env token hint")
	wantContains(t, msg2, f.id, "strike 2 includes swarm id")

	// Intervening successful MCP call resets strikes back to Strike 1.
	_, err := h.mgr.PostBoard(PostBoardRequest{SwarmID: f.id, CallerConvID: w1.ConversationID, Text: "still here via MCP", Silent: true})
	noErr(t, err, "PostBoard resets stop guard")

	contReset1, msgReset1 := h.mgr.CheckStopGuard(w1.ConversationID)
	wantTrue(t, contReset1 && !strings.Contains(msgReset1, "NECTERE_EXEC_TOKEN"), "post-MCP CheckStopGuard must reset to Strike 1, got %q", msgReset1)

	// Hit Strike 2 again, then Strike 3 -> fail-open allow, mcp_detached, AttentionEvent, urgent coordinator wake.
	contReset2, msgReset2 := h.mgr.CheckStopGuard(w1.ConversationID)
	wantTrue(t, contReset2 && strings.Contains(msgReset2, "dag-ctl swarm work-report"), "strike 2 after reset: %q", msgReset2)

	beforeCoordWakes := len(h.ls.sentFor(f.coordConv))
	cont3, msg3 := h.mgr.CheckStopGuard(w1.ConversationID)
	wantTrue(t, !cont3 && msg3 == "", "strike 3+ must fail-open allow, got cont=%v msg=%q", cont3, msg3)

	snap := f.state()
	wantEq(t, snap.Members["w1"].State, MemberStateMCPDetached, "w1 state should become mcp_detached")
	wantTrue(t, slices.ContainsFunc(snap.Attention, func(a AttentionEvent) bool {
		return a.Kind == "mcp_detached" && a.Pending && a.MemberName == "w1" && a.TaskName == "t_sg"
	}), "expected pending mcp_detached AttentionEvent: %+v", snap.Attention)

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && len(h.ls.sentFor(f.coordConv)) == beforeCoordWakes {
		time.Sleep(10 * time.Millisecond)
	}
	wantTrue(t, len(h.ls.sentFor(f.coordConv)) > beforeCoordWakes, "strike 3 should urgently wake coordinator")
	wantContains(t, h.ls.sentFor(f.coordConv)[len(h.ls.sentFor(f.coordConv))-1].Prompt, "MCP DETACHED", "coordinator urgent wake prompt")

	// Strike 4 with 0 intervening MCP calls stays fail-open cleanly.
	cont4, msg4 := h.mgr.CheckStopGuard(w1.ConversationID)
	wantTrue(t, !cont4 && msg4 == "", "strike 4 should keep fail-open")

	// Future intervening MCP call recovers member state and re-enables StopGuard.
	h.mgr.RecordMCPActivity(w1.ConversationID)
	cont5, msg5 := h.mgr.CheckStopGuard(w1.ConversationID)
	wantTrue(t, cont5 && !strings.Contains(msg5, "NECTERE_EXEC_TOKEN"), "MCP recovery should restore Strike 1 StopGuard, got %q", msg5)
	wantEq(t, f.state().Members["w1"].State, MemberStateWorking, "recovered member returns to working state")
}

func TestPhase0C_ZeroZombieCancelledLeases_AndWorktreeHygiene(t *testing.T) {
	t.Run("FenceAndReleaseSwarm_KillsConcurrentClaimsAndArchivesNotes", func(t *testing.T) {
		repoDir := initTestGitRepo(t)
		h := newTestHarness(t, withStoppedWatchdog(), withIdleWait(true))
		f := initWSSwarm(h, "conv-p0c-zombie", "Zero Zombie Lease Swarm", "Fence pathIndex and resolve notes on cancel", "file://"+repoDir)
		w1 := f.spawn("w1", RoleWorker, "")
		f.spawn("v1", RoleVerifier, "", parked)
		f.task("t_active", "Hold write lease", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"pkg/a.go"}
			r.Witnesses = []string{"v1"}
		})
		f.task("t_wait", "Waiting path task", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"pkg/b.go"}
			r.Witnesses = []string{"v1"}
		})
		f.claim("t_active", "w1")

		// Seed waiting task + open contract workspace note owned by swarm f.id.
		h.mgr.pathIndex.RegisterWaitingTask([]string{"file://" + repoDir}, pathLeaseRequest{
			RootSwarmID: f.id, SwarmID: f.id, TaskName: "t_wait", Assignee: "",
			OwnedPaths: []string{"pkg/b.go"},
		})
		_, err := h.mgr.WorkspaceNote(WorkspaceNoteRequest{
			WorkspaceURIs: []string{"file://" + repoDir},
			CallerConvID:  w1.ConversationID,
			Kind:          "contract",
			Title:         "Swarm Contract",
			Body:          "open contract before cancel",
			Paths:         []string{"pkg/a.go"},
		})
		noErr(t, err, "WorkspaceNote contract")

		// Hammer concurrent ClaimTask / TryAcquire / SpawnMember while FinishSwarmWithForce(Cancelled) runs.
		ctx, cancel := context.WithCancel(context.Background())
		var wg sync.WaitGroup
		for i := range 6 {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				for ctx.Err() == nil {
					switch idx % 3 {
					case 0:
						_, _ = h.mgr.ClaimTask(ClaimTaskRequest{
							SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_wait", Assignee: "w1",
						})
					case 1:
						_, _ = h.mgr.pathIndex.TryAcquire([]string{"file://" + repoDir}, pathLeaseRequest{
							RootSwarmID: f.id, SwarmID: f.id, TaskName: "t_zombie", Assignee: "w1", OwnedPaths: []string{"pkg/c.go"},
						})
					default:
						_, _ = h.mgr.SpawnMember(context.Background(), SpawnMemberRequest{
							SwarmID: f.id, CallerConvID: f.coordConv, Name: fmt.Sprintf("z-%d", idx), Role: RoleWorker, Brief: "race",
						})
					}
				}
			}(i)
		}
		time.Sleep(15 * time.Millisecond)
		finSnap, finErr := h.mgr.FinishSwarmWithForce(context.Background(), f.id, f.coordConv, SwarmStatusCancelled, true, false, true)
		cancel()
		wg.Wait()
		noErr(t, finErr, "FinishSwarmWithForce cancelled")
		wantEq(t, finSnap.Status, SwarmStatusCancelled, "cancelled status")
		wantTrue(t, h.mgr.pathIndex.IsSwarmFenced(f.id), "pathIndex must fence cancelled swarm")

		// Verify ZERO leases or waitingTasks belong to f.id after finish.
		for _, l := range h.mgr.pathIndex.Snapshot([]string{"file://" + repoDir}) {
			if l.SwarmID == f.id {
				t.Fatalf("zombie pathIndex entry survived cancel: %+v", l)
			}
		}
		// Post-cancel TryAcquire / RegisterWaitingTask / ClaimTask must be rejected by fence.
		_, pErr := h.mgr.pathIndex.TryAcquire([]string{"file://" + repoDir}, pathLeaseRequest{
			RootSwarmID: f.id, SwarmID: f.id, TaskName: "t_post", Assignee: "w1", OwnedPaths: []string{"pkg/d.go"},
		})
		wantErr(t, pErr, "fenced")

		// Verify open workspace contract note was auto-resolved by ResolveSwarmWorkspaceNotes.
		wsKey := normalizeBusWSKeys([]string{"file://" + repoDir})[0]
		eff, _ := latestEffectiveWorkspaceNotes(h.mgr.wsBus.RoomSnapshot(wsKey).Events)
		wantTrue(t, len(eff) > 0 && eff[0].Status == BlackboardStatusResolved, "workspace note should be resolved on cancel: %+v", eff)
	})

	t.Run("KillMembersBatchError_NotSwallowed_AndWorktreeDirCleanedOnForce", func(t *testing.T) {
		repoDir := initTestGitRepo(t)
		h := newTestHarness(t, withStoppedWatchdog(), withIdleWait(true))
		f := initWSSwarm(h, "conv-p0c-wt-kill", "Worktree Kill Safety", "Surface KillMembersBatch error unless force=true", "file://"+repoDir)
		w1 := f.spawn("wt1", RoleWorker, "", func(r *SpawnMemberRequest) { r.Workspace = WorkspaceWorktree })
		wantTrue(t, w1.Worktree != nil && w1.Worktree.Path != "", "wt1 worktree missing: %+v", w1)

		swarmWTDir := filepath.Dir(w1.Worktree.Path)
		writeTestFile(t, filepath.Join(w1.Worktree.Path, "uncommitted.txt"), "uncommitted change\n")

		// Unforced finish on cancelled swarm must return KillMembersBatch dirty-worktree error (never swallow),
		// while still marking swarm Cancelled and preserving worktree until forced.
		_, unforcedErr := h.mgr.FinishSwarmWithOptions(context.Background(), f.id, f.coordConv, SwarmStatusCancelled, true)
		wantErr(t, unforcedErr)
		wantEq(t, f.state().Status, SwarmStatusCancelled, "status flipped to cancelled before KillMembersBatch")
		if _, statErr := os.Stat(w1.Worktree.Path); os.IsNotExist(statErr) {
			t.Fatalf("dirty worktree should be preserved when force=false")
		}

		// Forced cleanup removes worktree + empty swarm worktree parent dir cleanly.
		finSnap, forceErr := h.mgr.FinishSwarmWithForce(context.Background(), f.id, f.coordConv, SwarmStatusCancelled, true, true, true)
		noErr(t, forceErr, "FinishSwarmWithForce force=true")
		wantEq(t, finSnap.Members["wt1"].State, MemberStateKilled, "wt1 killed on force")
		if _, statErr := os.Stat(swarmWTDir); !os.IsNotExist(statErr) {
			t.Fatalf("CleanupSwarmDir should remove empty swarm worktree dir %s (statErr=%v)", swarmWTDir, statErr)
		}
	})
}

func TestPhase0C_DagSurgeryWave2Hooks(t *testing.T) {
	h := newTestHarness(t, withStoppedWatchdog(), withIdleWait(true))
	// With AutoSettle=false on this swarm we verify manual ResolveTask(reject, auto_reclaim=false) + surgery hooks cleanly.
	f := h.initSwarm("conv-p0c-surg", "Wave 2 Surgery Hooks", "Verify engine & lineage surgery integration", func(r *InitSwarmRequest) {
		r.AutoSettle = false
	})
	w1 := f.spawn("w1", RoleWorker, "")
	v1 := f.spawn("v1", RoleVerifier, "", parked)

	// 1. CreateTasksBatch normalizes OnSkip ("CONTINUE" -> "continue").
	recs := f.tasks(
		CreateTaskRequest{Name: "up_soft", Purpose: "Optional step", Witnesses: []string{"v1"}},
		CreateTaskRequest{Name: "up_hard", Purpose: "Mandatory step", Witnesses: []string{"v1"}},
		CreateTaskRequest{Name: "up_ret", Purpose: "Retryable rejected step", Witnesses: []string{"v1"}},
		CreateTaskRequest{
			Name:    "down_cont",
			Purpose: "Soft-skip consumer",
			DependsOn: []PendingTaskDep{
				{TaskName: "up_soft", Outcome: nex.TaskAccepted, OnSkip: "CONTINUE"},
			},
			Witnesses: []string{"v1"},
		},
		CreateTaskRequest{
			Name:    "down_dead",
			Purpose: "Hard-dep bypassed when up_hard cancelled",
			DependsOn: []PendingTaskDep{
				{TaskName: "up_hard", Outcome: nex.TaskAccepted},
			},
			Witnesses: []string{"v1"},
		},
		CreateTaskRequest{
			Name:    "down_retry",
			Purpose: "Must stay waiting_deps on reworkable reject",
			DependsOn: []PendingTaskDep{
				{TaskName: "up_ret", Outcome: nex.TaskAccepted},
			},
			Witnesses: []string{"v1"},
		},
	)
	wantEq(t, len(recs), 6, "6 tasks created")
	wantEq(t, recs[3].PendingDeps[0].OnSkip, "continue", "CreateTasksBatch normalizes OnSkip")

	// 2. ResolveTask(outcome="skip") before rec.Lease==nil guard skips up_soft and unlocks down_cont.
	skipped, err := h.mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "up_soft", Outcome: "skip", Reason: "not needed",
	})
	noErr(t, err, "ResolveTask(skip)")
	wantEq(t, skipped.Status, TaskStatusSkipped, "up_soft skipped")
	wantTrue(t, skipped.LifecycleReceipt != nil, "LifecycleReceipt attached on ResolveTask(skip)")
	wantEq(t, f.state().Tasks["down_cont"].Status, TaskStatusUnclaimed, "down_cont unlocked via on_skip=continue")

	// 3. PauseSwarm & HoldTask gate ReadyTasks and ClaimTask/ClaimNextReady.
	sumPaused, err := h.mgr.SetSwarmPaused(f.id, f.coordConv, true, "pausing wave")
	noErr(t, err, "SetSwarmPaused(true)")
	wantTrue(t, sumPaused.Paused, "summary Paused=true")

	readyPaused, err := h.mgr.ReadyTasks(f.id)
	noErr(t, err, "ReadyTasks while paused")
	wantTrue(t, len(readyPaused) == 0, "ReadyTasks empty while paused: %v", readyPaused)

	_, claimPausedErr := h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "down_cont", Assignee: "w1"})
	wantErr(t, claimPausedErr, "paused")

	nextPaused, nextErr := h.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: w1.ConversationID})
	noErr(t, nextErr, "ClaimNextReady while paused returns queue empty")
	wantTrue(t, !nextPaused.Claimed && nextPaused.QueueEmpty, "ClaimNextReady must not claim when paused: %+v", nextPaused)

	_, err = h.mgr.SetSwarmPaused(f.id, f.coordConv, false, "resuming")
	noErr(t, err, "SetSwarmPaused(false)")

	held, err := h.mgr.HoldTask(HoldTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "down_cont", Reason: "hold temporarily"})
	noErr(t, err, "HoldTask")
	wantEq(t, held.Status, TaskStatusWaitingHold, "held status")

	readyAfterHold, err := h.mgr.ReadyTasks(f.id)
	noErr(t, err, "ReadyTasks excludes WaitingHold")
	wantTrue(t, !slices.Contains(readyAfterHold, "down_cont"), "ReadyTasks must exclude held task: %v", readyAfterHold)

	_, claimHeldErr := h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "down_cont", Assignee: "w1"})
	wantErr(t, claimHeldErr, "hold")

	resumed, err := h.mgr.ResumeTask(HoldTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "down_cont"})
	noErr(t, err, "ResumeTask")
	wantEq(t, resumed.Status, TaskStatusUnclaimed, "resumed status")

	// 4. Rejecting up_ret without AutoReclaim (reworkable disposition=retry) MUST NOT falsely bypass down_retry.
	f.claim("up_ret", "w1")
	f.report("w1", "up_ret", "first try")
	f.review("v1", "up_ret", false, "coordinator manual reject check")
	rej := f.resolve("up_ret", "reject", "needs retry")
	wantEq(t, rej.Status, TaskStatusRejected, "up_ret rejected")
	wantEq(t, f.state().Tasks["down_retry"].Status, TaskStatusWaitingDeps, "reworkable reject must not falsely bypass down_retry")

	// Now reclaim & complete up_ret -> down_retry unlocks! Also verify ResolveTask(cancel) cascades bypass onto down_dead.
	f.claim("up_ret", "w1")
	f.complete("up_ret", "w1", "v1", "retried ok")
	wantEq(t, f.state().Tasks["down_retry"].Status, TaskStatusUnclaimed, "down_retry unlocked after rework")

	f.claim("up_hard", "w1")
	cancelled, err := h.mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "up_hard", Outcome: "cancel", Cascade: true, Reason: "drop branch",
	})
	noErr(t, err, "ResolveTask(cancel, cascade)")
	wantEq(t, cancelled.Status, TaskStatusCancelled, "up_hard cancelled")
	wantEq(t, f.state().Tasks["down_dead"].Status, TaskStatusBypassed, "down_dead bypassed by cascade")

	// Complete remaining live tasks (down_cont, down_retry) and verify allTasksTerminalLocked + unfinishedForCompletionLocked + stats.
	f.claim("down_cont", "w1")
	f.complete("down_cont", "w1", "v1", "soft consumer output")

	f.claim("down_retry", "w1")
	f.complete("down_retry", "w1", "v1", "retry consumer output")

	// Effective stats & FinishSwarm(completed).
	snap := f.state()
	wantTrue(t, f.live().allTasksTerminalLocked(), "allTasksTerminalLocked true across accepted+skipped+cancelled+bypassed")
	eff := ComputeEffectiveTaskStats(snap)
	wantEq(t, eff.Accepted, 3, "3 accepted tasks (up_ret, down_cont, down_retry)")
	wantEq(t, eff.Skipped, 3, "3 skipped/cancelled/bypassed tasks")
	wantEq(t, eff.EffectiveTotal, 3, "3 effective tasks")

	sum := buildSwarmSummaryFromState(snap, 0)
	wantEq(t, sum.EffectiveTaskCount, 3, "summary EffectiveTaskCount")
	wantEq(t, sum.SkippedTasks, 3, "summary SkippedTasks")

	finSnap := f.finish(SwarmStatusCompleted, true)
	wantEq(t, finSnap.Status, SwarmStatusCompleted, "FinishSwarm(completed) accepts terminal surgery states")

	// Also verify AutoSettle SWARM COMPLETE wake uses effective stats when tasks are skipped.
	fAuto := h.initSwarm("conv-p0c-surg-auto", "Wave 2 AutoSettle Effective Stats", "Verify SWARM COMPLETE wake with skipped tasks", func(r *InitSwarmRequest) {
		r.AutoSettle = true
	})
	wa := fAuto.spawn("w1", RoleWorker, "")
	fAuto.spawn("v1", RoleVerifier, "", parked)
	fAuto.tasks(
		CreateTaskRequest{Name: "a_skip", Purpose: "Skipped task", Witnesses: []string{"v1"}},
		CreateTaskRequest{Name: "a_work", Purpose: "Real work", Witnesses: []string{"v1"}},
	)
	_, err = h.mgr.ResolveTask(ResolveTaskRequest{SwarmID: fAuto.id, CallerConvID: fAuto.coordConv, TaskName: "a_skip", Outcome: "skip", Reason: "unneeded"})
	noErr(t, err, "ResolveTask skip in AutoSettle swarm")
	fAuto.claim("a_work", wa.Name)
	fAuto.report(wa.Name, "a_work", "done")
	beforeCoordComplete := len(h.ls.sentFor(fAuto.coordConv))
	_ = fAuto.review("v1", "a_work", false, "ok")

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && len(h.ls.sentFor(fAuto.coordConv)) == beforeCoordComplete {
		time.Sleep(10 * time.Millisecond)
	}
	wantTrue(t, len(h.ls.sentFor(fAuto.coordConv)) > beforeCoordComplete, "coordinator receives SWARM COMPLETE wake")
	lastPrompt := h.ls.sentFor(fAuto.coordConv)[len(h.ls.sentFor(fAuto.coordConv))-1].Prompt
	wantContains(t, lastPrompt, "SWARM COMPLETE: all 1 effective tasks are now terminal (1 skipped/cancelled", "effective stats SWARM COMPLETE wake")
	_ = v1
}
