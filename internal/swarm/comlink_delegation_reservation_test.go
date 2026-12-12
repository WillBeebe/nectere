package swarm

import (
	"reflect"
	"strings"
	"testing"
)

func TestRemoteDelegatedChildMutationRespectsTaskReservation(t *testing.T) {
	h := newTestHarness(t, withStoppedWatchdog(), withStoppedWaker())
	f := h.initSwarm("coord-child-fence", "child binding", "preserve report inputs", func(r *InitSwarmRequest) {
		r.AutoDispatch = dagBoolPtr(false)
		r.ProtocolVersion = ProtocolVersionV2
	})
	f.spawn("worker", RoleWorker, "flash-lite", parked)
	f.task("task", "parent", func(r *CreateTaskRequest) { r.ReadOnly = true })
	f.claim("task", "worker")
	noErr(t, h.mgr.RegisterRemoteDelegatedChild(f.id, "task", "existing-child"), "register initial child")
	live := f.live()
	live.mu.Lock()
	token, owned, err := live.acquireTaskOpLocked("task", 0)
	before := cloneTask(live.state.Tasks["task"])
	boardSeq := live.state.BoardSeq
	live.mu.Unlock()
	noErr(t, err, "reserve parent task")
	release := func() {
		live.mu.Lock()
		live.releaseTaskOpLocked("task", token, owned)
		live.mu.Unlock()
	}
	t.Cleanup(release)

	called := false
	err = h.mgr.mutateComlinkDelegatedTask(f.id, "task", func(*TaskRecord) (bool, error) {
		called = true
		return true, nil
	})
	if err == nil || !strings.Contains(err.Error(), "another operation already in progress") || called {
		t.Fatalf("reserved mutation reached callback: called=%v err=%v", called, err)
	}
	if err := h.mgr.RegisterRemoteDelegatedChild(f.id, "task", "new-child"); err == nil || !strings.Contains(err.Error(), "another operation already in progress") {
		t.Fatalf("reserved registration succeeded: %v", err)
	}
	// Definitive transport-failure cleanup is best effort. It must also preserve
	// child membership already observed by an in-flight report or resolution.
	h.mgr.unregisterRemoteDelegatedChild(f.id, "task", "existing-child")
	live.mu.RLock()
	unchanged := reflect.DeepEqual(before, live.state.Tasks["task"]) && boardSeq == live.state.BoardSeq
	live.mu.RUnlock()
	if !unchanged {
		t.Fatal("rejected child registration/removal changed task or board")
	}
	release()
	noErr(t, h.mgr.RegisterRemoteDelegatedChild(f.id, "task", "new-child"), "retry registration after reservation")
	h.mgr.unregisterRemoteDelegatedChild(f.id, "task", "existing-child")
	got := f.state().Tasks["task"]
	if got.DelegatedChildSwarmID != "new-child" || len(got.ChildSwarmIDs) != 1 || got.ChildSwarmIDs[0] != "new-child" {
		t.Fatalf("unreserved child mutation did not complete: %+v", got)
	}
}
