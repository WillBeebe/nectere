package swarm

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type hookRemoteFed struct {
	cl1BaseFed
	onDispatchTask func(ctx context.Context, swarmID string, mem *MemberRecord, task *TaskRecord, witnesses []string) error
}

func (f *hookRemoteFed) DispatchRemoteTask(ctx context.Context, swarmID string, mem *MemberRecord, task *TaskRecord, witnesses []string) error {
	if f.onDispatchTask != nil {
		return f.onDispatchTask(ctx, swarmID, mem, task, witnesses)
	}
	return nil
}

type permanentDispatchErr struct{ error }

func (permanentDispatchErr) Permanent() bool { return true }

type unknownOutcomeDispatchErr struct{ error }

func (unknownOutcomeDispatchErr) RemoteOutcomeUnknown() bool { return true }

func boardEntriesWithAction(t *testing.T, f *swarmFixture, action string) []BoardEntry {
	t.Helper()
	ls := f.live()
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	entries, err := ls.readBoardLocked()
	noErr(t, err, "readBoardLocked")
	var out []BoardEntry
	for _, e := range entries {
		if e.Action == action {
			out = append(out, e)
		}
	}
	return out
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestRemoteDispatchFailureRecordsSystemHazardAndBlocksWait(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("coord-rd-fail", "remote dispatch fail", "verify non-self hazard blocks wait", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})

	var attempts atomic.Int32
	fed := &hookRemoteFed{
		cl1BaseFed: cl1BaseFed{pickerPeer: "peer-1", pickerSlots: 4, pickerOK: true},
		onDispatchTask: func(context.Context, string, *MemberRecord, *TaskRecord, []string) error {
			attempts.Add(1)
			return permanentDispatchErr{errors.New("PrepareCodeSync failed: no common git base commit")}
		},
	}
	f.mgr.SetFederationDispatcher(fed)

	f.spawn("rw", RoleWorker, "pro", func(r *SpawnMemberRequest) {
		r.Transport = TransportComlink
		r.ComlinkPeer = "peer-1"
	})
	f.task("t1", "remote task", roTask)
	postsBefore := f.state().Members[RoleCoordinator].PostCount

	f.claim("t1", "rw", func(r *ClaimTaskRequest) {
		r.Witnesses = []string{RoleCoordinator}
	})

	var entry BoardEntry
	waitForCondition(t, 2*time.Second, "remote_dispatch_failed board entry", func() bool {
		got := boardEntriesWithAction(t, f, boardActionRemoteDispatchFailed)
		if len(got) == 1 {
			entry = got[0]
			return true
		}
		return false
	})

	wantEq(t, attempts.Load(), int32(1), "non-retryable dispatch attempts")
	wantEq(t, entry.Kind, BoardKindSystem, "hazard kind")
	wantEq(t, entry.Author, boardAuthorSystem, "hazard author must not be coordinator")
	wantEq(t, entry.Channel, DefaultChannelHazards, "hazard channel")
	wantTrue(t, slices.Contains(entry.Mentions, RoleCoordinator), "hazard mentions coordinator: %v", entry.Mentions)
	wantEq(t, entry.Meta["outcome"], "failed", "hazard outcome")

	coord := f.state().Members[RoleCoordinator]
	wantEq(t, coord.PostCount, postsBefore, "coordinator PostCount unchanged")
	wantEq(t, coord.PendingWakeSeq, entry.Seq, "coordinator PendingWakeSeq recorded")

	// MarkWait must refuse to park while the system hazard is unread.
	waitStatus, _, err := f.mgr.CoordinatorWaitStatus(f.id, f.coordConv, "")
	noErr(t, err, "CoordinatorWaitStatus")
	wantTrue(t, !waitStatus.Parked && len(waitStatus.PendingWork.UnreadMentions) == 1, "CoordinatorWaitStatus blocked: %+v", waitStatus)

	res, err := f.mgr.MarkWait(f.id, f.coordConv, "")
	noErr(t, err, "MarkWait first call")
	wantTrue(t, !res.Parked, "MarkWait must refuse to park on unread remote dispatch hazard")
	wantEq(t, len(res.PendingWork.UnreadMentions), 1, "unread mention count")
	wantEq(t, res.PendingWork.UnreadMentions[0].Seq, entry.Seq, "unread mention seq")

	// Once the hazard has been surfaced/read, MarkWait parks cleanly.
	res2, err := f.mgr.MarkWait(f.id, f.coordConv, "")
	noErr(t, err, "MarkWait second call")
	wantTrue(t, res2.Parked, "MarkWait should park after reading hazard")
}

func TestRemoteDispatchFailureWakesParkedCoordinator(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withTiming(0, 5*time.Millisecond))
	f := h.initSwarm("coord-rd-wake", "remote dispatch wake", "verify parked coordinator wakes", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})

	release := make(chan struct{})
	fed := &hookRemoteFed{
		cl1BaseFed: cl1BaseFed{pickerPeer: "peer-1", pickerSlots: 4, pickerOK: true},
		onDispatchTask: func(context.Context, string, *MemberRecord, *TaskRecord, []string) error {
			<-release
			return unknownOutcomeDispatchErr{errors.New("transport stream dropped after write")}
		},
	}
	f.mgr.SetFederationDispatcher(fed)

	f.spawn("rw", RoleWorker, "pro", func(r *SpawnMemberRequest) {
		r.Transport = TransportComlink
		r.ComlinkPeer = "peer-1"
	})
	f.task("t1", "remote task", roTask)
	f.claim("t1", "rw", func(r *ClaimTaskRequest) {
		r.Witnesses = []string{RoleCoordinator}
	})

	parkRes, err := f.mgr.MarkWait(f.id, f.coordConv, "")
	noErr(t, err, "MarkWait before dispatch failure")
	wantTrue(t, parkRes.Parked, "coordinator parked before failure")

	close(release)

	waitForCondition(t, 2*time.Second, "parked coordinator woken on dispatch failure", func() bool {
		return len(h.ls.sentFor(f.coordConv)) > 0 && f.state().Members[RoleCoordinator].LastWokenSeq > 0
	})
	got := boardEntriesWithAction(t, f, boardActionRemoteDispatchFailed)
	wantEq(t, len(got), 1, "hazard entry count")
	wantEq(t, got[0].Meta["outcome"], "outcome_unknown", "hazard outcome")
}

func TestRemoteDispatchInterruptedOnShutdownPersistsWithoutDuplicateRecovery(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("coord-rd-int", "remote dispatch interrupted", "verify shutdown persists marker", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})

	entered := make(chan struct{}, 1)
	fed := &hookRemoteFed{
		cl1BaseFed: cl1BaseFed{pickerPeer: "peer-1", pickerSlots: 4, pickerOK: true},
		onDispatchTask: func(ctx context.Context, _ string, _ *MemberRecord, _ *TaskRecord, _ []string) error {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return ctx.Err()
		},
	}
	f.mgr.SetFederationDispatcher(fed)

	f.spawn("rw", RoleWorker, "pro", func(r *SpawnMemberRequest) {
		r.Transport = TransportComlink
		r.ComlinkPeer = "peer-1"
	})
	f.task("t1", "remote task", roTask)
	f.claim("t1", "rw", func(r *ClaimTaskRequest) {
		r.Witnesses = []string{RoleCoordinator}
	})

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for DispatchRemoteTask entry")
	}

	parkRes, err := f.mgr.MarkWait(f.id, f.coordConv, "")
	noErr(t, err, "MarkWait")
	wantTrue(t, parkRes.Parked, "coordinator parked")

	mgr2 := h.reopen(withStoppedPromptSupervisor(), withStoppedWaker())
	f2 := f.bind(mgr2)

	got := boardEntriesWithAction(t, f2, boardActionRemoteDispatchInterrupted)
	wantEq(t, len(got), 1, "interrupted hazard persisted across restart")
	wantEq(t, got[0].Author, boardAuthorSystem, "interrupted hazard author")
	wantEq(t, got[0].Meta["outcome"], "interrupted", "interrupted outcome")
	wantEq(t, got[0].Meta["attempts"], "1", "interrupted attempts")
	wantTrue(t, strings.Contains(got[0].Text, "Delivery outcome is unknown"), "unexpected text: %s", got[0].Text)

	st := f2.state()
	wantEq(t, st.Tasks["t1"].Status, TaskStatusActive, "lease retained on interrupted remote dispatch")
	wantEq(t, st.Tasks["t1"].Assignee, "rw", "assignee retained")
	wantEq(t, st.Members[RoleCoordinator].PendingWakeSeq, got[0].Seq, "coordinator PendingWakeSeq persisted")

	// Because the coordinator already has a pending wake for the interrupted hazard,
	// restart reconciliation should not emit a duplicate restart_recovery entry.
	rec := mgr2.ReconcileRestartedSwarms()
	wantEq(t, rec, RestartRecoverySummary{}, "no duplicate restart recovery when wake already pending")
	wantEq(t, len(boardEntriesWithAction(t, f2, boardActionRestartRecovery)), 0, "no restart_recovery entry")
}

func TestReconcileRestartedSwarmsQueuesActiveWorkAndLeavesHeldQuiet(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	dispatched := make(chan struct{}, 1)
	fed := &hookRemoteFed{
		cl1BaseFed: cl1BaseFed{pickerPeer: "peer-1", pickerSlots: 4, pickerOK: true},
		onDispatchTask: func(context.Context, string, *MemberRecord, *TaskRecord, []string) error {
			select {
			case dispatched <- struct{}{}:
			default:
			}
			return nil
		},
	}
	h.mgr.SetFederationDispatcher(fed)

	// 1. Idle/unclaimed swarm (0 active/reported/reviewed tasks) must remain untouched.
	held := h.initSwarm("coord-held", "held swarm", "stays quiet", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	held.task("t_idle", "waiting task", roTask)
	res, err := h.mgr.MarkWait(held.id, held.coordConv, "")
	noErr(t, err, "park held coord")
	wantTrue(t, res.Parked, "held coord parked")

	// 2. Paused swarm with active task must remain untouched.
	paused := h.initSwarm("coord-paused", "paused swarm", "stays quiet", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	paused.spawn("pw", RoleWorker, "flash-lite", parked)
	paused.task("t_paused", "paused task", roTask)
	paused.claim("t_paused", "pw", func(r *ClaimTaskRequest) { r.Witnesses = []string{RoleCoordinator} })
	pls := paused.live()
	pls.mu.Lock()
	pls.aggregate.SetPaused(true)
	pls.dirtySet.MarkMeta()
	h.mgr.markDirtyLocked(pls)
	pls.mu.Unlock()

	// 3. Active local workers with parked coordinator: wake working and never-kicked-off
	//    start_parked assignees, leave explicitly-parked assignees and coordinator quiet.
	localSwarm := h.initSwarm("coord-local", "local swarm", "wake local workers only", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	localSwarm.spawn("lw", RoleWorker, "flash-lite")
	localSwarm.task("t_local", "local task", roTask)
	localSwarm.claim("t_local", "lw", func(r *ClaimTaskRequest) { r.Witnesses = []string{RoleCoordinator} })
	localSwarm.spawn("lw_kick", RoleWorker, "flash-lite", parked)
	localSwarm.task("t_local_kick", "undelivered kickoff task", roTask)
	localSwarm.claim("t_local_kick", "lw_kick", func(r *ClaimTaskRequest) { r.Witnesses = []string{RoleCoordinator} })
	lwWait := localSwarm.spawn("lw_wait", RoleWorker, "flash-lite")
	localSwarm.task("t_local_wait", "explicitly waiting task", roTask)
	localSwarm.claim("t_local_wait", "lw_wait", func(r *ClaimTaskRequest) { r.Witnesses = []string{RoleCoordinator} })
	_, err = h.mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: localSwarm.id, CallerConvID: lwWait.ConversationID})
	noErr(t, err, "read board lw_wait")
	res, err = h.mgr.MarkWaitWithOptions(localSwarm.id, lwWait.ConversationID, "", WaitOptions{AllowParkWithActiveLease: true})
	noErr(t, err, "park lw_wait")
	wantTrue(t, res.Parked, "lw_wait parked explicitly")
	res, err = h.mgr.MarkWait(localSwarm.id, localSwarm.coordConv, "")
	noErr(t, err, "park local coord")
	wantTrue(t, res.Parked, "local coord parked")

	// 4. Active remote task with parked coordinator: wake coordinator without reassigning.
	remoteSwarm := h.initSwarm("coord-remote", "remote swarm", "wake coord for remote lease", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	remoteSwarm.spawn("rw", RoleWorker, "pro", func(r *SpawnMemberRequest) {
		r.Transport = TransportComlink
		r.ComlinkPeer = "peer-1"
	})
	remoteSwarm.task("t_remote", "remote task", roTask)
	remoteSwarm.claim("t_remote", "rw", func(r *ClaimTaskRequest) { r.Witnesses = []string{RoleCoordinator} })
	// Wait for the remote dispatch to succeed before stopping deliveries so shutdown does not cancel it mid-flight.
	select {
	case <-dispatched:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for remote dispatch")
	}
	h.mgr.deliveries.Stop()
	res, err = h.mgr.MarkWait(remoteSwarm.id, remoteSwarm.coordConv, "")
	noErr(t, err, "park remote coord")
	wantTrue(t, res.Parked, "remote coord parked")

	h.mgr.FlushDirty()

	mgr2 := h.reopen(withStoppedPromptSupervisor(), withStoppedWaker())
	rec := mgr2.ReconcileRestartedSwarms()
	wantEq(t, rec, RestartRecoverySummary{Swarms: 2, LocalMembers: 2, Coordinators: 1}, "restart recovery counts")

	held2 := held.bind(mgr2)
	wantEq(t, len(boardEntriesWithAction(t, held2, boardActionRestartRecovery)), 0, "held swarm untouched")
	wantEq(t, held2.state().Members[RoleCoordinator].PendingWakeSeq, uint64(0), "held coord untouched")

	paused2 := paused.bind(mgr2)
	wantEq(t, len(boardEntriesWithAction(t, paused2, boardActionRestartRecovery)), 0, "paused swarm untouched")
	wantEq(t, paused2.state().Members["pw"].PendingWakeSeq, uint64(0), "paused worker untouched")

	local2 := localSwarm.bind(mgr2)
	localEntries := boardEntriesWithAction(t, local2, boardActionRestartRecovery)
	wantEq(t, len(localEntries), 1, "local restart_recovery entry")
	wantEq(t, local2.state().Members["lw"].PendingWakeSeq, localEntries[0].Seq, "working local worker queued for wake")
	wantEq(t, local2.state().Members["lw_kick"].PendingWakeSeq, localEntries[0].Seq, "undelivered start_parked worker queued for wake")
	wantEq(t, local2.state().Members["lw_wait"].PendingWakeSeq, uint64(0), "explicitly parked worker stays quiet")
	wantEq(t, local2.state().Members[RoleCoordinator].PendingWakeSeq, uint64(0), "local-only coordinator stays quiet")

	remote2 := remoteSwarm.bind(mgr2)
	remoteEntries := boardEntriesWithAction(t, remote2, boardActionRestartRecovery)
	wantEq(t, len(remoteEntries), 1, "remote restart_recovery entry")
	wantEq(t, remote2.state().Members[RoleCoordinator].PendingWakeSeq, remoteEntries[0].Seq, "remote coordinator queued for wake")
	wantEq(t, remote2.state().Tasks["t_remote"].Status, TaskStatusActive, "remote task lease retained")
	wantTrue(t, strings.Contains(remoteEntries[0].Text, "t_remote"), "entry names remote task: %s", remoteEntries[0].Text)

	// Re-running before targets read is idempotent.
	wantEq(t, mgr2.ReconcileRestartedSwarms(), RestartRecoverySummary{}, "second reconciliation is a no-op")
}
