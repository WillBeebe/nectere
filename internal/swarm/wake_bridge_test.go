package swarm

import (
	swarmruntime "github.com/WillBeebe/nectere/internal/swarm/runtime"
	"reflect"
	"testing"
	"time"
)

func TestWakeObservationRejectsReplacedConversation(t *testing.T) {
	h := newFastHarness(t)
	f := h.initSwarm("coord", "wake identity", "preserve replacement")
	old := f.spawn("worker", RoleWorker, "flash-lite", func(r *SpawnMemberRequest) { r.StartParked = true })
	h.mgr.watchdog.Stop()
	h.mgr.waker.Stop()
	live := f.live()
	live.mu.Lock()
	replacement := cloneMember(live.aggregate.Member(old.Name))
	replacement.ConversationID = "replacement-conversation"
	replacement.State = MemberStateWaiting
	replacement.WaitingExplicit = true
	replacement.PendingWakeSeq = 44
	replacement.LastWokenSeq = 3
	replacement.LastActiveAt = time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	replacement.KickoffDelivered = false
	mutateMemberForTest(live, old.Name, func(member *MemberRecord) { *member = *replacement })
	before := cloneMember(replacement)
	beforeAttention := len(live.aggregate.Attention())
	live.mu.Unlock()
	for _, kind := range []swarmruntime.WakeObservationKind{swarmruntime.WakeDelivered, swarmruntime.WakeDeferred, swarmruntime.WakeRateLimited} {
		h.mgr.onWakeObservation(swarmruntime.WakeObservation{Kind: kind, SwarmID: f.id, MemberName: old.Name, ConversationID: old.ConversationID, ModelEnum: old.ModelEnum, Seq: 100, Reason: "late old session"})
	}
	bridge := watchdogBridge{mgr: h.mgr}
	for _, kind := range []swarmruntime.WatchCommandKind{swarmruntime.RecordAttention, swarmruntime.RecordResolution, swarmruntime.MarkAnneal} {
		bridge.Apply(h.ctx, swarmruntime.WatchCommand{Kind: kind, SwarmID: f.id, Member: old.Name, Conversation: old.ConversationID, StepCount: 999, PermissionResolved: true, QuestionResolved: true, Attention: AttentionEvent{MemberName: old.Name, ConversationID: "old-subagent", Kind: "pending_permission", Pending: true}})
	}
	live.mu.RLock()
	after := cloneMember(live.aggregate.Member(old.Name))
	attention := len(live.aggregate.Attention())
	live.mu.RUnlock()
	if !reflect.DeepEqual(before, after) || attention != beforeAttention {
		t.Fatalf("late observation mutated replacement: before=%+v after=%+v attention=%d/%d", before, after, beforeAttention, attention)
	}
	h.mgr.onWakeObservation(swarmruntime.WakeObservation{Kind: swarmruntime.WakeDelivered, SwarmID: f.id, MemberName: old.Name, ConversationID: replacement.ConversationID, Seq: 44, Reason: "current session"})
	live.mu.RLock()
	after = cloneMember(live.aggregate.Member(old.Name))
	live.mu.RUnlock()
	if after.WaitingExplicit || after.PendingWakeSeq != 0 || after.LastWokenSeq != 44 || !after.KickoffDelivered || after.State != MemberStateWorking {
		t.Fatalf("matching wake not applied: %+v", after)
	}
}

func TestWatchdogResolutionUsesParentConversationFence(t *testing.T) {
	h := newFastHarness(t, withStoppedWatchdog(), withStoppedWaker())
	f := h.initSwarm("coord", "subagent fence", "preserve nested completion")
	worker := f.spawn("worker", RoleWorker, "flash-lite", parked)
	bridge := watchdogBridge{mgr: h.mgr}
	bridge.Apply(h.ctx, swarmruntime.WatchCommand{Kind: swarmruntime.RecordResolution, SwarmID: f.id, Member: worker.Name, Conversation: worker.ConversationID, PermissionResolved: true, Attention: AttentionEvent{MemberName: worker.Name, ConversationID: "nested-subagent", Kind: "permission_resolved"}})
	if got := f.state().Members[worker.Name].PermissionsSolved; got != 1 {
		t.Fatalf("nested completion rejected despite matching parent: %d", got)
	}
}

func TestPendingWakeReconciliationRejectsStaleObservation(t *testing.T) {
	for _, mode := range []string{"conversation", "sequence", "read", "woken", "matching"} {
		t.Run(mode, func(t *testing.T) {
			h := newFastHarness(t, withStoppedWatchdog(), withStoppedWaker())
			f := h.initSwarm("coord", "wake admission", "current observation only")
			worker := f.spawn("worker", RoleWorker, "flash-lite", parked)
			waker := newWakeRouter(h.ls, time.Hour, nil)
			waker.SetAdaptiveDebounces(time.Hour, time.Hour, time.Hour)
			h.mgr.waker = waker
			defer waker.Stop()
			live := f.live()
			live.mu.Lock()
			mem := live.aggregate.Member(worker.Name)
			mem.PendingWakeSeq, mem.LastReadSeq, mem.LastWokenSeq = 44, 3, 3
			pw := pendingWakeMember{swarmID: f.id, memberName: worker.Name, convID: worker.ConversationID, pendingWakeSeq: 44}
			switch mode {
			case "conversation":
				mem.ConversationID = "replacement-conversation"
			case "sequence":
				mem.PendingWakeSeq = 12
			case "read":
				mem.LastReadSeq = 44
			case "woken":
				mem.LastWokenSeq = 44
			}
			mutateMemberForTest(live, worker.Name, func(m *MemberRecord) { *m = *mem })
			live.mu.Unlock()
			h.mgr.reconcilePendingWake(pw)
			if got := waker.Pending(f.id, worker.Name); got != (mode == "matching") {
				t.Fatalf("wake admission=%v for %s snapshot", got, mode)
			}
		})
	}
}

func TestWakeObservationAfterFinishDoesNotReopenStores(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	t.Setenv(EnvSQLiteLayout, SQLiteLayoutPerTree)
	for _, status := range []string{SwarmStatusCompleted, SwarmStatusCancelled} {
		t.Run(status, func(t *testing.T) {
			h := newFastHarness(t, withStoppedWatchdog(), withStoppedWaker())
			f := h.initSwarm("coord", "terminal wake", "preserve finished projection")
			live := f.live()
			f.finish(status, true)
			live.mu.RLock()
			before := live.snapshotLocked()
			coordinator := live.aggregate.Member(RoleCoordinator)
			live.mu.RUnlock()
			if coordinator == nil || coordinator.State == MemberStateKilled {
				t.Fatal("test requires retained coordinator enrollment")
			}
			if got := h.sqlBackend().OpenHandleCount(); got != 0 {
				t.Fatalf("handles before late wake=%d, want 0", got)
			}
			for _, enrollmentBound := range []bool{false, true} {
				for _, kind := range []swarmruntime.WakeObservationKind{swarmruntime.WakeDelivered, swarmruntime.WakeDeferred} {
					observation := swarmruntime.WakeObservation{Kind: kind, SwarmID: f.id, MemberName: RoleCoordinator, ConversationID: coordinator.ConversationID, Seq: before.BoardSeq + 100, Reason: "late completion wake"}
					if enrollmentBound {
						observation.Enrollment = coordinator.CreatedAt
					}
					h.mgr.onWakeObservation(observation)
					live.mu.RLock()
					after, dirty := live.snapshotLocked(), live.dirty.Load()
					live.mu.RUnlock()
					if dirty || !reflect.DeepEqual(before, after) {
						t.Fatalf("late wake kind=%v enrollmentBound=%v mutated finished swarm (dirty=%v)", kind, enrollmentBound, dirty)
					}
					h.mgr.FlushDirty()
					if got := h.sqlBackend().OpenHandleCount(); got != 0 {
						t.Fatalf("late wake kind=%v enrollmentBound=%v left %d handles", kind, enrollmentBound, got)
					}
				}
			}
		})
	}
}
