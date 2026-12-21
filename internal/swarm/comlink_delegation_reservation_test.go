package swarm

import (
	"context"
	"reflect"
	"strings"
	"testing"
)

func TestRemoteDelegatedChildPreservesGuidedReview(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("coord-guided", "guided", "review locally", func(r *InitSwarmRequest) {
		r.GuidedReview = true
		r.AutoDispatch = dagBoolPtr(false)
	})
	f.task("task", "parent", func(r *CreateTaskRequest) { r.ReadOnly = true })
	for _, task := range []string{"task", ""} {
		err := h.mgr.DispatchRemoteChildSwarm(context.Background(), "peer", f.id, task, "child", DelegationGrant{}, nil)
		if err == nil || !strings.Contains(err.Error(), "guided_review") {
			t.Fatalf("task %q dispatch reached the transport: %v", task, err)
		}
	}
	if err := h.mgr.RegisterRemoteDelegatedChild(f.id, "task", "child"); err == nil || !strings.Contains(err.Error(), "guided_review") {
		t.Fatalf("remote child registration: %v", err)
	}
	if task := f.state().Tasks["task"]; task.DelegatedChildSwarmID != "" || len(task.ChildSwarmIDs) != 0 {
		t.Fatalf("blocked remote child was attached: %+v", task)
	}
}

func TestRemoteDelegatedChildMutationRespectsTaskReservation(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("coord-child-fence", "child binding", "preserve report inputs", func(r *InitSwarmRequest) {
		r.AutoDispatch = dagBoolPtr(false)
		r.ProtocolVersion = ProtocolVersionV3
	})
	f.spawn("worker", RoleWorker, "flash-lite", parked)
	f.task("task", "parent", func(r *CreateTaskRequest) { r.ReadOnly = true })
	f.claim("task", "worker")
	noErr(t, h.mgr.RegisterRemoteDelegatedChild(f.id, "task", "existing-child"), "register initial child")
	live := f.live()
	live.mu.Lock()
	token, owned, err := live.acquireTaskOpLocked("task", 0)
	before := cloneTask(live.aggregate.Task("task"))
	boardSeq := live.aggregate.BoardSeq()
	live.mu.Unlock()
	noErr(t, err, "reserve parent task")
	release := func() {
		live.mu.Lock()
		live.releaseTaskOpLocked("task", token, owned)
		live.mu.Unlock()
	}
	t.Cleanup(release)

	if err := h.mgr.RegisterRemoteDelegatedChild(f.id, "task", "new-child"); err == nil || !strings.Contains(err.Error(), "another operation already in progress") {
		t.Fatalf("reserved registration succeeded: %v", err)
	}
	// Definitive transport-failure cleanup is best effort. It must also preserve
	// child membership already observed by an in-flight report or resolution.
	h.mgr.unregisterRemoteDelegatedChild(f.id, "task", "existing-child")
	live.mu.RLock()
	unchanged := reflect.DeepEqual(before, live.aggregate.Task("task")) && boardSeq == live.aggregate.BoardSeq()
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
