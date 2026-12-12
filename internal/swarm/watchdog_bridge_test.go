package swarm

import (
	"context"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
)

type recoveryHookLS struct {
	*testFakeLS
	hookMu sync.Mutex
	hook   func()
}

func (h *recoveryHookLS) GetModels(ctx context.Context) ([]lsclient.ModelInfo, error) {
	models, err := h.testFakeLS.GetModels(ctx)
	h.hookMu.Lock()
	fn := h.hook
	h.hook = nil
	h.hookMu.Unlock()
	if fn != nil {
		fn()
	}
	return models, err
}
func TestWatchdogRecoveryRejectsStaleSnapshotAfterHostIO(t *testing.T) {
	for _, mode := range []string{"generation", "assignee", "terminal", "conversation", "matching"} {
		t.Run(mode, func(t *testing.T) {
			base := newTestFakeLS()
			base.models = fullCascadeTestCatalog(80, false)
			api := &recoveryHookLS{testFakeLS: base}
			h := &testHarness{t: t, ctx: context.Background(), dir: t.TempDir(), ls: base}
			h.mgr = h.initManager(api, harnessConfig{poll: time.Hour, wake: time.Hour})
			h.mgr.watchdog.Stop()
			h.mgr.waker.Stop()
			f := h.initSwarm("coordinator", "recovery fence", "recover only observed lease", func(r *InitSwarmRequest) { r.AutoEscalate = boolPtr(true); r.AutoDispatch = boolPtr(false) })
			worker := f.spawn("worker", RoleWorker, "flash-lite", parked)
			f.task("task", "work", roTask)
			f.claim("task", "worker")
			live := f.live()
			live.mu.Lock()
			live.state.Members[worker.Name].State = MemberStateWorking
			live.state.Members[worker.Name].WaitingExplicit = false
			live.mu.Unlock()
			snap := f.state()
			task := snap.Tasks["task"]
			observed := stalledActiveTask{swarmID: f.id, taskName: task.Name, generation: task.Generation, assignee: worker.Name, assigneeConvID: worker.ConversationID, assigneeModel: worker.ModelEnum, assigneeLabel: worker.ModelLabel}
			var before *MemberRecord
			var boardSeq uint64
			called := false
			api.hookMu.Lock()
			api.hook = func() {
				live.mu.Lock()
				defer live.mu.Unlock()
				called = true
				switch mode {
				case "generation":
					live.state.Tasks["task"].Generation++
				case "assignee":
					live.state.Tasks["task"].Assignee = "replacement"
				case "terminal":
					live.state.Tasks["task"].Status = TaskStatusAccepted
				case "conversation":
					live.state.Members[worker.Name].ConversationID = "replacement-conversation"
				}
				before = cloneMember(live.state.Members[worker.Name])
				boardSeq = live.state.BoardSeq
			}
			api.hookMu.Unlock()
			h.mgr.recoverStalledActiveTask(observed)
			if !called {
				t.Fatal("test did not cross host I/O seam")
			}
			live.mu.RLock()
			after := cloneMember(live.state.Members[worker.Name])
			afterSeq := live.state.BoardSeq
			live.mu.RUnlock()
			if mode == "matching" {
				if after.EscalationRung <= before.EscalationRung {
					t.Fatalf("matching recovery did not escalate: before=%+v after=%+v", before, after)
				}
				return
			}
			if !reflect.DeepEqual(before, after) || afterSeq != boardSeq {
				t.Fatalf("stale %s observation mutated member/board: before=%+v after=%+v seq=%d/%d", mode, before, after, boardSeq, afterSeq)
			}
		})
	}
}
