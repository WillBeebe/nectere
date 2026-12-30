package swarm

import (
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
)

func TestMarkWait_FlushesDeferredWakeAfterPrevReadSeqAndPreservesCursor(t *testing.T) {
	t.Run("stopped_waker_preserves_cursor_and_pending_wake", func(t *testing.T) {
		h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
		f := h.initSwarm("conv-coord-mw-flush1", "MarkWait Flush Stopped", "Preserve cursor and PendingWakeSeq on park")
		w1 := f.spawn("w1", RoleWorker, "")

		// Advance w1's read cursor past initial spawn, then append a non-blocking board entry.
		_, err := h.mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: f.id, CallerConvID: w1.ConversationID})
		noErr(t, err, "ReadBoard initial")
		prevRead := f.state().Members["w1"].LastReadSeq

		nonBlocking := f.post(RoleCoordinator, "General status update without mention")
		ls := f.live()
		ls.mu.Lock()
		mutateMemberForTest(ls, "w1", func(m *MemberRecord) {
			m.PendingWakeSeq = nonBlocking.Seq
		})
		ls.mu.Unlock()

		res, err := h.mgr.MarkWait(f.id, w1.ConversationID, WakeModeMentions)
		noErr(t, err, "MarkWait with deferred wake")
		wantTrue(t, res.Parked && res.WaitingExplicit, "expected park with deferred wake flush: %+v", res)

		mem := f.state().Members["w1"]
		wantEq(t, mem.LastReadSeq, prevRead, "LastReadSeq must stay at prevReadSeq so unread entries remain visible")
		wantEq(t, mem.PendingWakeSeq, nonBlocking.Seq, "PendingWakeSeq must remain set until wake is delivered")

		// Verify nex_board_read(unread_only=true) still sees the entry.
		unread := true
		page, err := h.mgr.ReadBoardWithOptions(ReadBoardOptions{
			SwarmID:      f.id,
			CallerConvID: w1.ConversationID,
			UnreadOnly:   &unread,
		})
		noErr(t, err, "ReadBoard unread_only")
		wantTrue(t, slices.ContainsFunc(page.Entries, func(e BoardEntry) bool { return e.Seq == nonBlocking.Seq }),
			"expected entry #%d in unread board read, got %+v", nonBlocking.Seq, page.Entries)

		// Once read (PendingWakeSeq <= LastReadSeq), a subsequent MarkWait advances cursor and clears PendingWakeSeq.
		res2, err := h.mgr.MarkWait(f.id, w1.ConversationID, WakeModeMentions)
		noErr(t, err, "MarkWait after read")
		wantTrue(t, res2.Parked, "expected clean park after read: %+v", res2)
		mem2 := f.state().Members["w1"]
		wantEq(t, mem2.LastReadSeq, f.state().BoardSeq, "LastReadSeq should advance to BoardSeq when no deferred wake")
		wantEq(t, mem2.PendingWakeSeq, uint64(0), "PendingWakeSeq should clear when no deferred wake")
	})

	t.Run("live_waker_flushes_deferred_wake_instead_of_canceling", func(t *testing.T) {
		h := newTestHarness(t, withStoppedPromptSupervisor(), withTiming(0, 10*time.Millisecond))
		h.mgr.SetWakeRetryBackoffsForTests([]time.Duration{5 * time.Second})
		f := h.initSwarm("conv-coord-mw-flush2", "MarkWait Flush Live", "Flush deferred wake timer on park")
		w1 := f.spawn("w1", RoleWorker, "")
		waitWakerIdle(t, h.mgr, f.id, "w1", 2*time.Second)

		_, err := h.mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: f.id, CallerConvID: w1.ConversationID})
		noErr(t, err, "ReadBoard initial")
		h.ls.setStatus(w1.ConversationID, "CASCADE_RUN_STATUS_RUNNING")
		beforeSent := len(h.ls.sentFor(w1.ConversationID))

		entry := f.post(RoleCoordinator, "Non-mention update with deferred commitment wake")
		h.mgr.waker.ScheduleEvent(wakeRequest{
			swarmID:     f.id,
			memberName:  "w1",
			convID:      w1.ConversationID,
			modelEnum:   w1.ModelEnum,
			seq:         entry.Seq,
			reason:      "deferred commitment while running",
			commitment:  true,
			urgent:      true,
			freshStatus: true,
		})
		waitFor(t, 2*time.Second, "PendingWakeSeq recorded while RUNNING", func() bool {
			return f.state().Members["w1"].PendingWakeSeq == entry.Seq
		})
		wantEq(t, len(h.ls.sentFor(w1.ConversationID)), beforeSent, "no send while RUNNING")

		// Transition to IDLE and park: MarkWait must flush the 5s retry timer urgently rather than canceling it.
		h.ls.setStatus(w1.ConversationID, "CASCADE_RUN_STATUS_IDLE")
		res, err := h.mgr.MarkWait(f.id, w1.ConversationID, WakeModeMentions)
		noErr(t, err, "MarkWait flush")
		wantTrue(t, res.Parked, "MarkWait should park while flushing deferred wake: %+v", res)

		waitFor(t, 1500*time.Millisecond, "deferred wake flushed on park", func() bool {
			return len(h.ls.sentFor(w1.ConversationID)) > beforeSent
		})
	})
}

func TestMarkWaitMulti_FlushesDeferredWakeAfterPrevReadSeqAndPreservesCursor(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withTiming(0, 10*time.Millisecond))
	h.mgr.SetWakeRetryBackoffsForTests([]time.Duration{5 * time.Second})
	s0, w1, _, _ := setupLineageRoot(h, "conv-mwm-flush", "MWM Flush", "Multi-swarm deferred wake flush", "mwm/**")
	_ = s0.sprout("w1", "t1", "MWM Child")
	waitWakerIdle(t, h.mgr, s0.id, "w1", 2*time.Second)

	_, err := h.mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: s0.id, CallerConvID: w1.ConversationID})
	noErr(t, err, "ReadBoard root initial")
	prevRead := s0.state().Members["w1"].LastReadSeq

	h.ls.setStatus(w1.ConversationID, "CASCADE_RUN_STATUS_RUNNING")
	beforeSent := len(h.ls.sentFor(w1.ConversationID))
	entry := s0.post(RoleCoordinator, "Parent non-mention update with deferred wake")
	h.mgr.waker.ScheduleEvent(wakeRequest{
		swarmID:     s0.id,
		memberName:  "w1",
		convID:      w1.ConversationID,
		modelEnum:   s0.state().Members["w1"].ModelEnum,
		seq:         entry.Seq,
		reason:      "parent deferred commitment",
		commitment:  true,
		urgent:      true,
		freshStatus: true,
	})
	waitFor(t, 2*time.Second, "PendingWakeSeq recorded on root w1", func() bool {
		return s0.state().Members["w1"].PendingWakeSeq == entry.Seq
	})

	h.ls.setStatus(w1.ConversationID, "CASCADE_RUN_STATUS_IDLE")
	res, err := h.mgr.MarkWaitMulti(w1.ConversationID, "all", "")
	noErr(t, err, "MarkWaitMulti flush")
	wantTrue(t, res.Parked, "MarkWaitMulti should park and flush: %+v", res)
	wantEq(t, s0.state().Members["w1"].LastReadSeq, prevRead, "root LastReadSeq must stay at prevReadSeq")

	waitFor(t, 1500*time.Millisecond, "multi-swarm deferred wake flushed", func() bool {
		return len(h.ls.sentFor(w1.ConversationID)) > beforeSent
	})

	unread := true
	page, err := h.mgr.ReadBoardWithOptions(ReadBoardOptions{
		SwarmID:      s0.id,
		CallerConvID: w1.ConversationID,
		UnreadOnly:   &unread,
	})
	noErr(t, err, "ReadBoard root unread")
	wantTrue(t, slices.ContainsFunc(page.Entries, func(e BoardEntry) bool { return e.Seq == entry.Seq }),
		"expected entry #%d readable after MarkWaitMulti flush", entry.Seq)
}

func TestMarkWait_BlocksOnUnreadTaskClaimedAndRejectedFinalizedAndPostWaitStopGuard(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("conv-coord-claim-block", "Claim Block", "Block on unread task_claimed and rejected task_finalized")
	w1 := f.spawn("w1", RoleWorker, "")
	f.spawn("v1", RoleVerifier, "", parked)
	f.task("t1", "First task", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.task("t2", "Second task", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })

	// Coordinator claims t1 for w1 -> unread task_claimed blocks even when AllowParkWithActiveLease is true.
	f.claim("t1", "w1")
	wr, err := h.mgr.MarkWaitWithOptions(f.id, w1.ConversationID, WakeModeMentions, WaitOptions{AllowParkWithActiveLease: true})
	noErr(t, err, "MarkWait unread task_claimed")
	wantTrue(t, !wr.Parked && wr.PendingWork != nil &&
		slices.ContainsFunc(wr.PendingWork.UnreadMentions, func(m PendingMentionItem) bool {
			return m.Action == "task_claimed" && m.TaskName == "t1"
		}), "expected unread task_claimed refusal, got %+v", wr)

	// After task_claimed is surfaced, AllowParkWithActiveLease=true succeeds.
	wrPark, err := h.mgr.MarkWaitWithOptions(f.id, w1.ConversationID, WakeModeMentions, WaitOptions{AllowParkWithActiveLease: true})
	noErr(t, err, "MarkWait after surfacing task_claimed")
	wantTrue(t, wrPark.Parked, "expected park after acknowledging task_claimed: %+v", wrPark)

	// Coordinator claims t2 for w1 while w1 reports t1 -> report t1, reject t1 (no auto-reclaim).
	f.report("w1", "t1", "initial attempt")
	// Without reading the board, w1 parks cleanly because t1 is already reported (stale task_claimed ignored).
	wrAfterRep, err := h.mgr.MarkWait(f.id, w1.ConversationID, WakeModeMentions)
	noErr(t, err, "MarkWait after report")
	wantTrue(t, wrAfterRep.Parked, "stale task_claimed on reported task must not block park: %+v", wrAfterRep)

	// Reject t1 -> unread task_finalized (rejected) blocks w1's MarkWait.
	f.review("v1", "t1", true, "needs fix")
	f.resolve("t1", "reject", "fix defect")
	wrRej, err := h.mgr.MarkWait(f.id, w1.ConversationID, WakeModeMentions)
	noErr(t, err, "MarkWait unread rejected task_finalized")
	wantTrue(t, !wrRej.Parked && wrRej.PendingWork != nil &&
		slices.ContainsFunc(wrRej.PendingWork.UnreadMentions, func(m PendingMentionItem) bool {
			return m.Action == "task_finalized" && m.TaskName == "t1"
		}), "expected unread rejected task_finalized refusal, got %+v", wrRej)

	// Re-park cleanly, then coordinator assigns t2 -> StopGuard post-wait check catches task_claimed!
	wrPark2, err := h.mgr.MarkWait(f.id, w1.ConversationID, WakeModeMentions)
	noErr(t, err, "MarkWait park2")
	wantTrue(t, wrPark2.Parked, "expected park2: %+v", wrPark2)

	f.claim("t2", "w1")
	cont, reason := h.mgr.CheckStopGuard(w1.ConversationID)
	wantTrue(t, cont && strings.Contains(reason, "t2"), "StopGuard must catch post-wait task_claimed: cont=%v reason=%q", cont, reason)
	wantTrue(t, !f.state().Members["w1"].WaitingExplicit, "WaitingExplicit cleared after post-wait task_claimed")

	// Accepted task_finalized must NOT block w1 from parking without reading the board.
	f.report("w1", "t2", "solid delivery")
	f.review("v1", "t2", false, "looks good")
	f.resolve("t2", "accept", "accepted")
	wrAcc, err := h.mgr.MarkWait(f.id, w1.ConversationID, WakeModeMentions)
	noErr(t, err, "MarkWait after accepted task")
	wantTrue(t, wrAcc.Parked, "accepted task_finalized must not block park: %+v", wrAcc)
}

func TestMarkWait_EvaluateTaskStartUnlockRace_ReChecksPendingWork(t *testing.T) {
	tr := &taperTestTransport{}
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	var gateArmed atomic.Bool
	var gateOnce atomic.Bool
	tr.handler = func(hook string, req decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
		if hook == decisions.HookTaskStartRouter && gateArmed.Load() && strings.Contains(promptInputText(req), "t_wait_cand") && gateOnce.CompareAndSwap(false, true) {
			entered <- struct{}{}
			<-release
		}
		return makeStartRouterResp("fast_standard", 0.94, 1, 1.0)
	}
	h, _, _ := newTaperTestHarness(t, tr)
	// Register after newTaperTestHarness so LIFO cleanup unblocks EvaluateTaskStart before mgr.Close.
	t.Cleanup(releaseOnce)
	// Stop the watchdog so periodic preEvaluateReadyTasks cannot race ahead of MarkWait.
	h.mgr.promptSupervisor.Stop()
	h.mgr.waker.Stop()

	f := h.initSwarm("conv-coord-eval-race", "Eval Unlock Race", "Re-check pending work after EvaluateTaskStart unlock", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(true)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.StartRoutingEnabled = true
		})
	})
	spawnParked(f, "v-eval", RoleVerifier, "opus-high")
	wWait := spawnTaperable(f, "w-wait", "pro-next")
	f.task("t_wait_cand", "Candidate task triggering EvaluateTaskStart", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"eval/a.go"} })

	gateArmed.Store(true)
	resCh := make(chan *WaitResult, 1)
	go func() {
		wr, err := h.mgr.MarkWait(f.id, f.conv(wWait.Name), WakeModeMentions)
		if err != nil {
			t.Errorf("MarkWait error: %v", err)
		}
		resCh <- wr
	}()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for MarkWait to enter EvaluateTaskStart")
	}
	// Coordinator creates and assigns t_raced_lease directly to w-wait while MarkWait has unlocked ls.mu.
	f.task("t_raced_lease", "Task assigned concurrently while unlocked", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"eval/b.go"} })
	f.claim("t_raced_lease", wWait.Name)
	releaseOnce()

	var wr *WaitResult
	select {
	case wr = <-resCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for MarkWait to return after EvaluateTaskStart")
	}
	wantTrue(t, wr != nil && !wr.Parked && wr.PendingWork != nil && wr.PendingWork.HasBlocking(),
		"MarkWait must refuse to park when lease arrived during EvaluateTaskStart: %+v", wr)
	wantTrue(t, slices.Contains(wr.PendingWork.BlockingActiveTasks, "t_raced_lease"),
		"expected t_raced_lease in BlockingActiveTasks: %+v", wr.PendingWork)
	wantTrue(t, !f.state().Members[wWait.Name].WaitingExplicit, "w-wait must not be left WaitingExplicit")
	wantEq(t, f.state().Tasks["t_wait_cand"].Status, TaskStatusUnclaimed, "w-wait must not double-claim t_wait_cand")
}

func TestMarkWait_NonDelegatedActiveLeaseRefusedVsDelegatedAllowed_AndWorkReportPark(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("conv-coord-w4-seq", "Active Lease Park Guard", "Reproduce stacked t6+t4a report-park sequence", func(r *InitSwarmRequest) {
		r.Recursion = &RecursionPolicy{MaxDepth: 2, MaxChildrenPerNode: 1}
	})
	w4 := f.spawn("w-4", RoleWorker, "")
	f.spawn("v1", RoleVerifier, "", parked)
	f.task("t6", "Task t6", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.task("t4a", "Task t4a", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.task("t_del", "Delegated parent task", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"}; r.ReadOnly = true })

	// Explicitly stack t6 and t4a with AllowMultiLease to test report(t6, park=true) behavior.
	f.selfClaim("t6", "w-4")
	f.selfClaim("t4a", "w-4", func(r *ClaimTaskRequest) { r.AllowMultiLease = true })

	// Finish t6 and attempt compound park via MarkWaitMulti (same call used by nex_work_report(park=true)).
	f.report("w-4", "t6", "t6 done")
	wrRef, err := h.mgr.MarkWaitMulti(w4.ConversationID, f.id, WakeModeMentions)
	noErr(t, err, "MarkWaitMulti while t4a active")
	wantTrue(t, !wrRef.Parked && wrRef.PendingWork != nil && wrRef.PendingWork.HasBlocking() &&
		slices.Equal(wrRef.PendingWork.BlockingActiveTasks, []string{"t4a"}), "expected refusal on t4a: %+v", wrRef)

	// Explicit AllowParkWithActiveLease parks cleanly with advisory ActiveTasks and HasBlocking=false.
	wrAllow, err := h.mgr.MarkWaitMultiWithOptions(w4.ConversationID, f.id, WakeModeMentions, WaitOptions{AllowParkWithActiveLease: true})
	noErr(t, err, "MarkWaitMultiWithOptions allow")
	wantTrue(t, wrAllow.Parked && wrAllow.PendingWork != nil && !wrAllow.PendingWork.HasBlocking() &&
		slices.Equal(wrAllow.PendingWork.ActiveTasks, []string{"t4a"}), "expected advisory park: %+v", wrAllow)

	// Paused swarm allows parking even without AllowParkWithActiveLease.
	_, err = h.mgr.SetSwarmPaused(f.id, f.coordConv, true, "hold")
	noErr(t, err, "pause swarm")
	wrPaused, err := h.mgr.MarkWait(f.id, w4.ConversationID, WakeModeMentions)
	noErr(t, err, "MarkWait while paused")
	wantTrue(t, wrPaused.Parked, "paused swarm must allow parking with active lease: %+v", wrPaused)
	_, err = h.mgr.SetSwarmPaused(f.id, f.coordConv, false, "resume")
	noErr(t, err, "resume swarm")

	// Report t4a -> now w-4 has 0 active leases and parks cleanly.
	f.report("w-4", "t4a", "t4a done")
	wrClean, err := h.mgr.MarkWaitMulti(w4.ConversationID, f.id, WakeModeMentions)
	noErr(t, err, "MarkWaitMulti after both reported")
	wantTrue(t, wrClean.Parked, "expected clean park after reporting both tasks: %+v", wrClean)

	// Delegated active task with active child swarm parks cleanly without AllowParkWithActiveLease.
	f.selfClaim("t_del", "w-4")
	_ = f.sprout("w-4", "t_del", "Child for t_del")
	wrDel, err := h.mgr.MarkWaitMulti(w4.ConversationID, "all", "")
	noErr(t, err, "MarkWaitMulti delegated")
	wantTrue(t, wrDel.Parked && !wrDel.PendingWork.HasBlocking(), "delegated active task must park cleanly: %+v", wrDel)
}

func TestClaimTask_EnforcesSingleActiveLeaseUnlessAllowMultiLease(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("conv-coord-single-lease", "Single Active Lease", "Prevent stacking t4a on top of t6")
	w4 := f.spawn("w-4", RoleWorker, "")
	f.spawn("w-5", RoleWorker, "")
	f.spawn("v1", RoleVerifier, "", parked)
	for _, tn := range []string{"t6", "t4a", "t_extra", "t_batch1", "t_batch2", "t_race1", "t_race2"} {
		f.task(tn, "Task "+tn, func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"}; r.ReadOnly = true })
	}

	f.selfClaim("t6", "w-4")

	// Self-claim and coordinator-assigned claim of t4a are rejected without AllowMultiLease.
	_, err := h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: f.id, CallerConvID: w4.ConversationID, TaskName: "t4a"})
	wantErr(t, err)
	wantContains(t, err.Error(), "t6", "self-claim error should cite existing lease")
	wantContains(t, err.Error(), "allow_multi_lease=true", "self-claim error should mention opt-in")

	_, err = h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t4a", Assignee: "w-4"})
	wantErr(t, err)
	wantContains(t, err.Error(), "t6", "coordinator claim error should cite existing lease")

	// ClaimNextReady is also rejected without AllowMultiLease.
	_, err = h.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: w4.ConversationID})
	wantErr(t, err)
	wantContains(t, err.Error(), "t6", "ClaimNextReady error should cite existing lease")

	// AllowMultiLease=true explicitly permits stacking.
	f.claim("t4a", "w-4", func(r *ClaimTaskRequest) { r.AllowMultiLease = true })
	wantEq(t, len(h.mgr.ActiveTasksForMember(f.id, w4.ConversationID)), 2, "w-4 should hold 2 leases with AllowMultiLease")

	// Report both -> claiming t_extra works without AllowMultiLease.
	f.report("w-4", "t6", "done")
	f.report("w-4", "t4a", "done")
	f.selfClaim("t_extra", "w-4")
	wantEq(t, len(h.mgr.ActiveTasksForMember(f.id, w4.ConversationID)), 1, "w-4 should hold 1 lease")

	// ClaimTasksBatch without AllowMultiLease claims first and rejects second for the same worker.
	batch, err := h.mgr.ClaimTasksBatch(f.id, f.coordConv, []ClaimTaskRequest{
		{TaskName: "t_batch1", Assignee: "w-5"},
		{TaskName: "t_batch2", Assignee: "w-5"},
	})
	noErr(t, err, "ClaimTasksBatch")
	wantEq(t, len(batch.Claimed), 1, "only 1 batch task should succeed without AllowMultiLease")
	wantEq(t, len(batch.Errors), 1, "second batch task should return error")
	wantContains(t, batch.Errors[0], "t_batch1", "batch error should cite existing lease")

	// Concurrent ClaimTask on the same idle worker: strictly 1 succeeds.
	f.report("w-5", "t_batch1", "done")
	var wg sync.WaitGroup
	var okCount atomic.Int32
	start := make(chan struct{})
	for _, tn := range []string{"t_race1", "t_race2"} {
		wg.Add(1)
		go func(name string) {
			defer wg.Done()
			<-start
			if _, cErr := h.mgr.ClaimTask(ClaimTaskRequest{
				SwarmID:      f.id,
				CallerConvID: f.coordConv,
				TaskName:     name,
				Assignee:     "w-5",
			}); cErr == nil {
				okCount.Add(1)
			}
		}(tn)
	}
	close(start)
	wg.Wait()
	wantEq(t, okCount.Load(), int32(1), "strictly 1 concurrent claim may succeed for w-5")
}
