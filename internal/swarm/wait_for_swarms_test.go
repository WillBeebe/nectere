package swarm

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

func TestWaitForSwarms_RejectsSelfAndCyclesAndDedups(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)

	u1 := h.initSwarm("coord-u1", "u1", "Upstream 1")
	u2 := h.initSwarm("coord-u2", "u2", "Upstream 2")
	d1 := h.initSwarm("coord-d1", "d1", "Downstream 1")
	d2 := h.initSwarm("coord-d2", "d2", "Downstream 2")

	// Self-wait rejected, swarm stays unpaused.
	if _, err := h.mgr.RegisterWaitForSwarms(d1.id, d1.coordConv, []string{d1.id}); !errors.Is(err, ErrWaitSelfDependency) {
		t.Fatalf("expected ErrWaitSelfDependency, got %v", err)
	}
	if d1.state().Paused {
		t.Fatal("downstream swarm should not be paused after rejected self-dependency")
	}

	// Deduplication preserves order and pauses downstream while upstreams are active.
	st, err := h.mgr.RegisterWaitForSwarms(d1.id, d1.coordConv, []string{u1.id, u2.id, u1.id})
	if err != nil {
		t.Fatalf("RegisterWaitForSwarms(d1): %v", err)
	}
	if len(st.WaitForSwarmIDs) != 2 || st.WaitForSwarmIDs[0] != u1.id || st.WaitForSwarmIDs[1] != u2.id {
		t.Fatalf("expected deduped [%s %s], got %v", u1.id, u2.id, st.WaitForSwarmIDs)
	}
	if st.Status != WaitQueueStatusWaiting || !d1.state().Paused {
		t.Fatalf("expected waiting + paused downstream, got status=%s paused=%v", st.Status, d1.state().Paused)
	}

	// Direct and transitive cycle detection: d2 waits on d1, then u1 waits on d2 -> cycle!
	if _, err := h.mgr.RegisterWaitForSwarms(d2.id, d2.coordConv, []string{d1.id}); err != nil {
		t.Fatalf("RegisterWaitForSwarms(d2): %v", err)
	}
	if _, err := h.mgr.RegisterWaitForSwarms(u1.id, u1.coordConv, []string{d2.id}); !errors.Is(err, ErrWaitCycleDetected) {
		t.Fatalf("expected ErrWaitCycleDetected for transitive cycle u1->d2->d1->u1, got %v", err)
	}
	if u1.state().Paused {
		t.Fatal("upstream swarm should not be paused when cycle registration fails")
	}

	// Clearing wait dependencies resets status to cleared.
	cleared, err := h.mgr.RegisterWaitForSwarms(d2.id, d2.coordConv, nil)
	if err != nil {
		t.Fatalf("clear wait_for_swarm_ids: %v", err)
	}
	if cleared.Status != WaitQueueStatusCleared {
		t.Fatalf("expected cleared status, got %s", cleared.Status)
	}
}

func TestWaitForSwarms_ParksUntilAllUpstreamsComplete(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)

	u1 := h.initSwarm("coord-pa", "u1", "Upstream A")
	u1.spawn("w1", RoleWorker, "pro-next")
	u1.spawn("r1", RoleVerifier, "flash-next")
	u2 := h.initSwarm("coord-pb", "u2", "Upstream B")
	u2.spawn("w2", RoleWorker, "pro-next")
	u2.spawn("r2", RoleVerifier, "flash-next")
	down := h.initSwarm("coord-down", "down", "Downstream")

	u1.task("t1", "upstream A work")
	u2.task("t2", "upstream B work")
	u1.claim("t1", "w1")
	u2.claim("t2", "w2")
	u1.complete("t1", "w1", "r1", "done")
	u2.complete("t2", "w2", "r2", "done")

	st, err := h.mgr.RegisterWaitForSwarms(down.id, down.coordConv, []string{u1.id, u2.id})
	if err != nil {
		t.Fatalf("RegisterWaitForSwarms: %v", err)
	}
	if st.Status != WaitQueueStatusWaiting || !down.state().Paused {
		t.Fatalf("expected waiting & paused, got status=%s paused=%v", st.Status, down.state().Paused)
	}

	// First upstream completes: downstream MUST remain parked until second also completes.
	u1.finish(SwarmStatusCompleted, false)
	mid, ok := h.mgr.WaitForSwarmStatus(down.id)
	if !ok {
		t.Fatal("expected wait status present")
	}
	if mid.Status != WaitQueueStatusWaiting || !down.state().Paused {
		t.Fatalf("expected still waiting after 1/2 upstreams, got status=%s paused=%v", mid.Status, down.state().Paused)
	}
	if len(mid.CompletedUpstreamIDs) != 1 || mid.CompletedUpstreamIDs[0] != u1.id {
		t.Fatalf("expected u1 completed, got %v", mid.CompletedUpstreamIDs)
	}

	// Second upstream completes: downstream MUST auto-unpause immediately!
	u2.finish(SwarmStatusCompleted, false)
	finalSt, ok := h.mgr.WaitForSwarmStatus(down.id)
	if !ok {
		t.Fatal("expected wait status after completion")
	}
	if finalSt.Status != WaitQueueStatusResumed || finalSt.ResumedAt == nil {
		t.Fatalf("expected resumed status after 2/2 upstreams, got %+v", finalSt)
	}
	if down.state().Paused {
		t.Fatal("downstream swarm should automatically unpause once all upstreams complete")
	}

	// Verify already-completed upstreams resume immediately upon late registration.
	late := h.initSwarm("coord-late", "late", "Late Downstream")
	lateSt, err := h.mgr.RegisterWaitForSwarms(late.id, late.coordConv, []string{u1.id, u2.id})
	if err != nil {
		t.Fatalf("late RegisterWaitForSwarms: %v", err)
	}
	if lateSt.Status != WaitQueueStatusResumed || late.state().Paused {
		t.Fatalf("expected immediate resume for already-completed upstreams, got status=%s paused=%v", lateSt.Status, late.state().Paused)
	}
}

func TestWaitForSwarms_UpstreamCancelledOrPrunedKeepsDownstreamParked(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)

	uDone := h.initSwarm("coord-ud", "u-done", "Upstream Done")
	uCancel := h.initSwarm("coord-uc", "u-cancel", "Upstream Cancel")
	down := h.initSwarm("coord-db", "down-blocked", "Downstream Blocked")

	if _, err := h.mgr.RegisterWaitForSwarms(down.id, down.coordConv, []string{uDone.id, uCancel.id}); err != nil {
		t.Fatalf("RegisterWaitForSwarms: %v", err)
	}

	uDone.finish(SwarmStatusCompleted, true)
	uCancel.finish(SwarmStatusCancelled, true)

	st, ok := h.mgr.WaitForSwarmStatus(down.id)
	if !ok {
		t.Fatal("expected blocked wait state")
	}
	if st.Status != WaitQueueStatusBlocked {
		t.Fatalf("expected blocked status when upstream cancels, got %s", st.Status)
	}
	if len(st.FailedUpstreamIDs) != 1 || st.FailedUpstreamIDs[0] != uCancel.id || st.FailedStatuses[uCancel.id] != SwarmStatusCancelled {
		t.Fatalf("unexpected failed upstream metadata: ids=%v statuses=%v", st.FailedUpstreamIDs, st.FailedStatuses)
	}
	if !down.state().Paused {
		t.Fatal("downstream swarm MUST stay paused when upstream swarm is cancelled")
	}

	board, _, err := h.mgr.ReadBoard(down.id, down.coordConv, 0, "", "", "", 100)
	if err != nil {
		t.Fatalf("ReadBoard: %v", err)
	}
	sawBlocked := false
	for _, entry := range board {
		if entry.Action == "wait_blocked" {
			sawBlocked = true
			break
		}
	}
	if !sawBlocked {
		t.Fatal("expected wait_blocked system board entry on downstream swarm")
	}

	// Verify pruned child upstream also blocks downstream cleanly without unpausing.
	parent := h.initSwarm("coord-par", "parent", "Parent Swarm")
	parent.spawn("worker", RoleWorker, "pro-next")
	parent.task("subtask", "spawn child", func(r *CreateTaskRequest) {
		r.ReadOnly = true
		r.OwnedPaths = nil
	})
	parent.claim("subtask", "worker")
	childSnap, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
		Title:             "Child",
		GoalPurpose:       "Prune test",
		ParentSwarmID:     parent.id,
		ParentTaskName:    "subtask",
		CoordinatorConvID: parent.conv("worker"),
		ReadOnly:          true,
	})
	if err != nil {
		t.Fatalf("InitSwarm child: %v", err)
	}
	waitChild := h.initSwarm("coord-wc", "wait-child", "Waits On Child")
	if _, err := h.mgr.RegisterWaitForSwarms(waitChild.id, waitChild.coordConv, []string{childSnap.SwarmID}); err != nil {
		t.Fatalf("RegisterWaitForSwarms child: %v", err)
	}
	if _, err := h.mgr.PruneChildSwarm(h.ctx, parent.coordConv, childSnap.SwarmID, "branch lost", false); err != nil {
		t.Fatalf("PruneChildSwarm: %v", err)
	}
	waitChildSt, ok := h.mgr.WaitForSwarmStatus(waitChild.id)
	if !ok || waitChildSt.Status != WaitQueueStatusBlocked || !waitChild.state().Paused {
		t.Fatalf("expected pruned upstream to block and keep downstream paused, got %+v paused=%v", waitChildSt, waitChild.state().Paused)
	}
}

func TestWaitForSwarms_ConcurrentCompletionAndPersistedReload(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)

	const numUp = 4
	ups := make([]*swarmFixture, numUp)
	upIDs := make([]string, numUp)
	for i := 0; i < numUp; i++ {
		ups[i] = h.initSwarm(fmt.Sprintf("coord-cu-%d", i), "cu", "Concurrent Upstream")
		upIDs[i] = ups[i].id
	}
	down := h.initSwarm("coord-cdown", "cdown", "Concurrent Downstream")
	if _, err := h.mgr.RegisterWaitForSwarms(down.id, down.coordConv, upIDs); err != nil {
		t.Fatalf("RegisterWaitForSwarms: %v", err)
	}

	var wg sync.WaitGroup
	for _, up := range ups {
		u := up
		wg.Add(1)
		go func() {
			defer wg.Done()
			u.finish(SwarmStatusCompleted, true)
		}()
	}
	wg.Wait()

	st, ok := h.mgr.WaitForSwarmStatus(down.id)
	if !ok || st.Status != WaitQueueStatusResumed {
		t.Fatalf("expected resumed after concurrent finishes, got %+v", st)
	}
	if down.state().Paused {
		t.Fatal("downstream swarm should be unpaused after all concurrent upstreams completed")
	}

	list := h.mgr.ListWaitingSwarms()
	if len(list) != 1 || list[0].SwarmID != down.id {
		t.Fatalf("unexpected ListWaitingSwarms output: %+v", list)
	}

	// Reload from persisted wait_for_swarms.json.
	reloaded := newSwarmWaitQueue(h.mgr.dataDir)
	if _, ok := reloaded.entries[down.id]; !ok {
		t.Fatal("expected wait_for_swarms.json to persist and reload state")
	}
}

func TestWaitForSwarms_SetSwarmPausedFailureRetainsRetryAndThenResumes(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)

	up := h.initSwarm("coord-retry-up", "retry-up", "Retry Upstream")
	down := h.initSwarm("coord-retry-down", "retry-down", "Retry Downstream")
	if _, err := h.mgr.RegisterWaitForSwarms(down.id, down.coordConv, []string{up.id}); err != nil {
		t.Fatalf("RegisterWaitForSwarms: %v", err)
	}
	if !down.state().Paused {
		t.Fatal("expected downstream paused while waiting")
	}

	// Inject failure on SetSwarmPaused(false) when upstream completes.
	wantErr := errors.New("transient unpause persistence failure")
	var failUnpause atomic.Bool
	failUnpause.Store(true)
	h.mgr.waitQueue.mu.Lock()
	h.mgr.waitQueue.setPausedFn = func(swarmID, callerConvID string, paused bool, reason string) (*SwarmSummary, error) {
		if !paused && swarmID == down.id && failUnpause.Load() {
			return nil, wantErr
		}
		return h.mgr.SetSwarmPaused(swarmID, callerConvID, paused, reason)
	}
	h.mgr.waitQueue.mu.Unlock()

	up.finish(SwarmStatusCompleted, true)

	// Downstream MUST NOT report Resumed or drop upstream edges while paused==true.
	failedSt, ok := h.mgr.WaitForSwarmStatus(down.id)
	if !ok {
		t.Fatal("expected wait state present after failed unpause")
	}
	if failedSt.Status != WaitQueueStatusResuming || failedSt.ResumedAt != nil {
		t.Fatalf("expected retryable status=%s (nil ResumedAt) on unpause error, got %+v", WaitQueueStatusResuming, failedSt)
	}
	if failedSt.LastResumeError == "" {
		t.Fatal("expected LastResumeError populated after injected unpause failure")
	}
	if !down.state().Paused {
		t.Fatal("downstream must remain paused when SetSwarmPaused(false) fails")
	}

	h.mgr.waitQueue.mu.Lock()
	_, edgeStillPresent := h.mgr.waitQueue.byUpstream[up.id][down.id]
	h.mgr.waitQueue.mu.Unlock()
	if !edgeStillPresent {
		t.Fatal("upstream edge must remain retained until SetSwarmPaused(false) succeeds")
	}

	// Clear injected error and verify RetryWaitForSwarmTransition succeeds & drops edges.
	failUnpause.Store(false)
	retriedSt, err := h.mgr.RetryWaitForSwarmTransition(down.id)
	if err != nil {
		t.Fatalf("RetryWaitForSwarmTransition failed: %v", err)
	}
	if retriedSt.Status != WaitQueueStatusResumed || retriedSt.ResumedAt == nil || retriedSt.LastResumeError != "" {
		t.Fatalf("expected Resumed state after successful retry, got %+v", retriedSt)
	}
	if down.state().Paused {
		t.Fatal("downstream should be unpaused after successful retry")
	}

	h.mgr.waitQueue.mu.Lock()
	_, edgeAfterResume := h.mgr.waitQueue.byUpstream[up.id][down.id]
	h.mgr.waitQueue.mu.Unlock()
	if edgeAfterResume {
		t.Fatal("upstream edge must be removed once SetSwarmPaused(false) succeeds")
	}

	// Also verify reload after persisted Resuming state retains edges for recovery.
	reloaded := newSwarmWaitQueue(h.mgr.dataDir)
	if st, exists := reloaded.entries[down.id]; !exists || st.Status != WaitQueueStatusResumed {
		t.Fatalf("expected persisted Resumed status after reload, got exists=%v st=%+v", exists, st)
	}
}

func TestWaitForSwarms_ConcurrentUpstreamCompletionDuringRegisterWindowUnpauses(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)

	up := h.initSwarm("coord-barrier-up", "barrier-up", "Barrier Upstream")
	down := h.initSwarm("coord-barrier-down", "barrier-down", "Barrier Downstream")

	windowEntered := make(chan struct{})
	notifyEntered := make(chan struct{})
	upFinishDone := make(chan struct{})
	var notifyOnce sync.Once
	var windowOnce sync.Once

	// Coordinate deterministic barrier right between RegisterWaitForSwarms inserting
	// WaitQueueStatusWaiting + releasing q.mu and calling setWaitSwarmPaused(true).
	h.mgr.waitQueue.mu.Lock()
	h.mgr.waitQueue.onBeforeRegisterPause = func(downstreamID string) {
		if downstreamID != down.id {
			return
		}
		windowOnce.Do(func() { close(windowEntered) })
		// Wait until concurrent upstream closeout has released ls.mu, recorded terminal status,
		// released q.mu, and is entering evaluateAndTransitionWaitSwarm (contending on emu).
		<-notifyEntered
	}
	h.mgr.waitQueue.onNotifyBeforeEval = func(downstreamID string) {
		if downstreamID != down.id {
			return
		}
		notifyOnce.Do(func() { close(notifyEntered) })
	}
	h.mgr.waitQueue.mu.Unlock()

	regDone := make(chan error, 1)
	var regState *WaitForSwarmState
	go func() {
		st, err := h.mgr.RegisterWaitForSwarms(down.id, down.coordConv, []string{up.id})
		regState = st
		regDone <- err
	}()

	// Wait until RegisterWaitForSwarms is inside the post-q.mu / pre-pause window, then finish up.
	<-windowEntered
	go func() {
		up.finish(SwarmStatusCompleted, true)
		close(upFinishDone)
	}()

	if err := <-regDone; err != nil {
		t.Fatalf("RegisterWaitForSwarms: %v", err)
	}
	<-upFinishDone

	h.mgr.waitQueue.mu.Lock()
	h.mgr.waitQueue.onBeforeRegisterPause = nil
	h.mgr.waitQueue.onNotifyBeforeEval = nil
	_, edgeStillPresent := h.mgr.waitQueue.byUpstream[up.id][down.id]
	h.mgr.waitQueue.mu.Unlock()

	if regState == nil || regState.Status != WaitQueueStatusResumed || regState.ResumedAt == nil {
		t.Fatalf("expected Status=%s after registration+evaluation under emu, got %+v", WaitQueueStatusResumed, regState)
	}
	if edgeStillPresent {
		t.Fatal("expected upstream edge removed after transition to Resumed")
	}
	finalSt, ok := h.mgr.WaitForSwarmStatus(down.id)
	if !ok || finalSt.Status != WaitQueueStatusResumed {
		t.Fatalf("expected WaitForSwarmStatus Resumed, got ok=%v st=%+v", ok, finalSt)
	}
	if down.state().Paused {
		t.Fatal("downstream swarm must NOT remain paused when upstream finishes during registration window")
	}
}

func TestWaitForSwarms_PauseFailureRollsBackNewAndReplacementEntries(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)

	u1 := h.initSwarm("coord-rb-u1", "rb-u1", "Rollback Upstream 1")
	u2 := h.initSwarm("coord-rb-u2", "rb-u2", "Rollback Upstream 2")
	downNew := h.initSwarm("coord-rb-new", "rb-new", "Rollback New")
	downRepl := h.initSwarm("coord-rb-repl", "rb-repl", "Rollback Replacement")

	// Register downRepl cleanly waiting on u1 BEFORE injecting pause failure.
	initReplSt, err := h.mgr.RegisterWaitForSwarms(downRepl.id, downRepl.coordConv, []string{u1.id})
	if err != nil || initReplSt.Status != WaitQueueStatusWaiting || !downRepl.state().Paused {
		t.Fatalf("initial RegisterWaitForSwarms(downRepl): err=%v st=%+v paused=%v", err, initReplSt, downRepl.state().Paused)
	}

	pauseErr := errors.New("injected pause persistence error")
	var failPause atomic.Bool
	failPause.Store(true)
	h.mgr.waitQueue.mu.Lock()
	h.mgr.waitQueue.setPausedFn = func(swarmID, callerConvID string, paused bool, reason string) (*SwarmSummary, error) {
		if paused && failPause.Load() && (swarmID == downNew.id || swarmID == downRepl.id) {
			return nil, pauseErr
		}
		return h.mgr.SetSwarmPaused(swarmID, callerConvID, paused, reason)
	}
	h.mgr.waitQueue.mu.Unlock()

	// Case A: New registration fails SetSwarmPaused(true) -> entry deleted, edge removed, no cycle leak!
	if _, err := h.mgr.RegisterWaitForSwarms(downNew.id, downNew.coordConv, []string{u1.id}); !errors.Is(err, pauseErr) {
		t.Fatalf("expected pauseErr on downNew, got %v", err)
	}
	if _, exists := h.mgr.WaitForSwarmStatus(downNew.id); exists {
		t.Fatal("expected failed new wait entry deleted on rollback")
	}
	h.mgr.waitQueue.mu.Lock()
	_, newEdgePresent := h.mgr.waitQueue.byUpstream[u1.id][downNew.id]
	leakedCycle := h.mgr.waitQueue.hasCycleLocked(u1.id, []string{downNew.id})
	h.mgr.waitQueue.mu.Unlock()
	if newEdgePresent {
		t.Fatal("expected failed registration edge removed on rollback")
	}
	if leakedCycle {
		t.Fatal("expected failed registration not to leak into cycle graph")
	}

	// Case B: Replacement registration downRepl=[u2] fails SetSwarmPaused(true) ->
	// rolls back to [u1] and restores u1->downRepl edge!
	if _, err := h.mgr.RegisterWaitForSwarms(downRepl.id, downRepl.coordConv, []string{u2.id}); !errors.Is(err, pauseErr) {
		t.Fatalf("expected pauseErr on downRepl replacement, got %v", err)
	}
	rbSt, ok := h.mgr.WaitForSwarmStatus(downRepl.id)
	if !ok || len(rbSt.WaitForSwarmIDs) != 1 || rbSt.WaitForSwarmIDs[0] != u1.id || rbSt.Status != WaitQueueStatusWaiting {
		t.Fatalf("expected downRepl rolled back to waiting on [u1], got ok=%v st=%+v", ok, rbSt)
	}
	h.mgr.waitQueue.mu.Lock()
	_, u2Edge := h.mgr.waitQueue.byUpstream[u2.id][downRepl.id]
	_, u1EdgeRestored := h.mgr.waitQueue.byUpstream[u1.id][downRepl.id]
	h.mgr.waitQueue.mu.Unlock()
	if u2Edge || !u1EdgeRestored {
		t.Fatalf("expected u2Edge=false and u1EdgeRestored=true after rollback, got u2=%v u1=%v", u2Edge, u1EdgeRestored)
	}

	// Finish u1: downNew stays untouched/unregistered while downRepl auto-resumes via restored edge!
	failPause.Store(false)
	u1.finish(SwarmStatusCompleted, true)
	if _, exists := h.mgr.WaitForSwarmStatus(downNew.id); exists {
		t.Fatal("rolled-back downNew must stay absent after upstream completion")
	}
	finalRepl, ok := h.mgr.WaitForSwarmStatus(downRepl.id)
	if !ok || finalRepl.Status != WaitQueueStatusResumed || downRepl.state().Paused {
		t.Fatalf("expected restored downRepl auto-resumed on u1 finish, got ok=%v st=%+v paused=%v", ok, finalRepl, downRepl.state().Paused)
	}
}

func TestWaitForSwarms_ReplacementPauseRollbackPreventsConcurrentCycle(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)

	// Start A waiting on B, with C available as replacement target.
	swarmA := h.initSwarm("coord-cyc-a", "cyc-a", "Swarm A")
	swarmB := h.initSwarm("coord-cyc-b", "cyc-b", "Swarm B")
	swarmC := h.initSwarm("coord-cyc-c", "cyc-c", "Swarm C")

	if stA, err := h.mgr.RegisterWaitForSwarms(swarmA.id, swarmA.coordConv, []string{swarmB.id}); err != nil || stA.Status != WaitQueueStatusWaiting {
		t.Fatalf("initial RegisterWaitForSwarms(A->B): err=%v st=%+v", err, stA)
	}

	windowEntered := make(chan struct{})
	bAttempted := make(chan struct{})
	pauseAErr := errors.New("injected pause failure on A only")
	var windowOnce sync.Once
	var blockBOnWindow atomic.Bool
	blockBOnWindow.Store(true)

	h.mgr.waitQueue.mu.Lock()
	h.mgr.waitQueue.setPausedFn = func(swarmID, callerConvID string, paused bool, reason string) (*SwarmSummary, error) {
		if paused && swarmID == swarmA.id && blockBOnWindow.Load() {
			return nil, pauseAErr
		}
		return h.mgr.SetSwarmPaused(swarmID, callerConvID, paused, reason)
	}
	h.mgr.waitQueue.onBeforeRegisterPause = func(downstreamID string) {
		if downstreamID != swarmA.id || !blockBOnWindow.Load() {
			return
		}
		windowOnce.Do(func() { close(windowEntered) })
		<-bAttempted
	}
	h.mgr.waitQueue.mu.Unlock()

	replaceADone := make(chan error, 1)
	go func() {
		_, err := h.mgr.RegisterWaitForSwarms(swarmA.id, swarmA.coordConv, []string{swarmC.id})
		replaceADone <- err
	}()

	// While A->C is paused right before setWaitSwarmPaused(A, true), attempt B->A!
	// Because A's prior active dependency A->B is reserved during the pause window,
	// B->A MUST be rejected with ErrWaitCycleDetected.
	<-windowEntered
	_, bErr := h.mgr.RegisterWaitForSwarms(swarmB.id, swarmB.coordConv, []string{swarmA.id})
	close(bAttempted)
	if !errors.Is(bErr, ErrWaitCycleDetected) {
		t.Fatalf("expected ErrWaitCycleDetected for concurrent B->A during A->C pause window, got %v", bErr)
	}
	if aErr := <-replaceADone; !errors.Is(aErr, pauseAErr) {
		t.Fatalf("expected injected pauseAErr for A->C replacement, got %v", aErr)
	}

	// Verify rollback restored A->B cleanly and B was never registered or paused.
	stA, ok := h.mgr.WaitForSwarmStatus(swarmA.id)
	if !ok || len(stA.WaitForSwarmIDs) != 1 || stA.WaitForSwarmIDs[0] != swarmB.id || stA.Status != WaitQueueStatusWaiting {
		t.Fatalf("expected A rolled back to [B], got ok=%v st=%+v", ok, stA)
	}
	if _, bExists := h.mgr.WaitForSwarmStatus(swarmB.id); bExists || swarmB.state().Paused {
		t.Fatalf("expected B rejected without wait entry or pause, exists=%v paused=%v", bExists, swarmB.state().Paused)
	}

	// Once A->C replacement actually succeeds (clearing old reservedDeps[A]), B->A is now acyclic and permitted.
	blockBOnWindow.Store(false)
	h.mgr.waitQueue.mu.Lock()
	h.mgr.waitQueue.onBeforeRegisterPause = nil
	h.mgr.waitQueue.mu.Unlock()

	if stAC, err := h.mgr.RegisterWaitForSwarms(swarmA.id, swarmA.coordConv, []string{swarmC.id}); err != nil || len(stAC.WaitForSwarmIDs) != 1 || stAC.WaitForSwarmIDs[0] != swarmC.id {
		t.Fatalf("expected A->C replacement to commit once unblocked, got err=%v st=%+v", err, stAC)
	}
	if stBA, err := h.mgr.RegisterWaitForSwarms(swarmB.id, swarmB.coordConv, []string{swarmA.id}); err != nil || stBA.Status != WaitQueueStatusWaiting {
		t.Fatalf("expected B->A allowed after A->C committed and released reservedDeps, got err=%v st=%+v", err, stBA)
	}
}
