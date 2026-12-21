package swarm

import (
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func holdGrantFixture(t *testing.T) (*swarmFixture, HoldTaskRequest) {
	t.Helper()
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("coord", "Hold", "Bound a single hold to one live task")
	f.task("subject", "Wait for confirmation")
	return f, HoldTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "subject", Reason: "requested by operator"}
}

func TestHoldGrantAuthority(t *testing.T) {
	f, req := holdGrantFixture(t)
	worker := f.spawn("worker", RoleWorker, "flash-lite", parked)
	planner := f.spawn("planner", RolePlanner, "pro", parked)
	expires := time.Now().Add(time.Minute)
	for name, change := range map[string]func(*HoldTaskRequest){
		"worker":         func(r *HoldTaskRequest) { r.CallerConvID = worker.ConversationID },
		"no caller":      func(r *HoldTaskRequest) { r.CallerConvID = "" },
		"implicit swarm": func(r *HoldTaskRequest) { r.SwarmID = "" },
		"alias":          func(r *HoldTaskRequest) { r.TaskName = " subject " },
		"missing task":   func(r *HoldTaskRequest) { r.TaskName = "unknown" },
		"dry run":        func(r *HoldTaskRequest) { r.DryRun = true },
	} {
		bad := req
		change(&bad)
		if _, err := f.mgr.PrepareHold(bad, expires); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
	if _, err := f.mgr.PrepareHold(req, time.Now()); !errors.Is(err, ErrHoldGrant) {
		t.Fatalf("expired preparation: %v", err)
	}
	req.CallerConvID = planner.ConversationID
	grant, err := f.mgr.PrepareHold(req, expires)
	noErr(t, err, "prepare planner hold")
	noErr(t, f.mgr.CheckHold(grant), "check planner hold")
	noErr(t, f.mgr.CheckHold(grant), "recheck planner hold")
	if _, err := json.Marshal(grant); !errors.Is(err, ErrHoldGrant) {
		t.Fatalf("marshal grant: %v", err)
	}
	if err := json.Unmarshal([]byte("{}"), new(HoldGrant)); !errors.Is(err, ErrHoldGrant) {
		t.Fatalf("unmarshal grant: %v", err)
	}
	for _, invalid := range []*HoldGrant{nil, {}} {
		if !errors.Is(f.mgr.CheckHold(invalid), ErrHoldGrant) {
			t.Fatal("check accepted an empty grant")
		}
		if _, err := f.mgr.CommitHold(invalid); !errors.Is(err, ErrHoldGrant) {
			t.Fatalf("empty grant: %v", err)
		}
	}
	if f.state().Tasks[req.TaskName].Status != TaskStatusUnclaimed || len(boardEntriesWithAction(t, f, "task_held")) != 0 {
		t.Fatal("preparation changed the graph")
	}
	req.Reason = "changed after preparation"
	task, err := f.mgr.CommitHold(grant)
	noErr(t, err, "commit planner hold")
	if task.HoldReason != "requested by operator" || task.Status != TaskStatusWaitingHold {
		t.Fatalf("unexpected committed hold: %q %q", task.HoldReason, task.Status)
	}
	if !errors.Is(f.mgr.CheckHold(grant), ErrHoldGrant) {
		t.Fatal("check accepted a spent grant")
	}
}

func TestHoldGrantSingleUse(t *testing.T) {
	f, req := holdGrantFixture(t)
	expires := time.Now().Add(time.Minute)
	grant, err := f.mgr.PrepareHold(req, expires)
	noErr(t, err, "prepare hold")
	stale, err := f.mgr.PrepareHold(req, expires)
	noErr(t, err, "prepare competing hold")
	var success atomic.Int32
	var wg sync.WaitGroup
	for range 16 {
		copy := *grant
		wg.Go(func() {
			if _, err := f.mgr.CommitHold(&copy); err == nil {
				success.Add(1)
			} else if !errors.Is(err, ErrHoldGrant) {
				t.Errorf("unexpected commit error: %v", err)
			}
		})
	}
	wg.Wait()
	if success.Load() != 1 || len(boardEntriesWithAction(t, f, "task_held")) != 1 {
		t.Fatalf("expected one hold, got %d successes", success.Load())
	}
	if _, err := f.mgr.PrepareHold(req, expires); !errors.Is(err, ErrHoldGrant) {
		t.Fatalf("already held: %v", err)
	}
	_, err = f.mgr.ResumeTask(req)
	noErr(t, err, "resume")
	for _, invalid := range []*HoldGrant{grant, stale} {
		if !errors.Is(f.mgr.CheckHold(invalid), ErrHoldGrant) {
			t.Fatal("check accepted a grant after hold/resume")
		}
		if _, err := f.mgr.CommitHold(invalid); !errors.Is(err, ErrHoldGrant) {
			t.Fatalf("grant survived hold/resume: %v", err)
		}
	}
	if f.state().Tasks[req.TaskName].Status != TaskStatusUnclaimed || len(boardEntriesWithAction(t, f, "task_held")) != 1 {
		t.Fatal("stale grant reapplied the hold")
	}
}

func TestHoldGrantExpiryAndReload(t *testing.T) {
	f, req := holdGrantFixture(t)
	expires := time.Now().Add(time.Minute)
	expired, err := f.mgr.PrepareHold(req, expires)
	noErr(t, err, "prepare hold")
	expired.grant.expires = time.Now().Add(-time.Second)
	if !errors.Is(f.mgr.CheckHold(expired), ErrHoldGrant) {
		t.Fatal("check accepted an expired grant")
	}
	if _, err := f.mgr.CommitHold(expired); !errors.Is(err, ErrHoldGrant) {
		t.Fatalf("expired grant: %v", err)
	}
	grant, err := f.mgr.PrepareHold(req, expires)
	noErr(t, err, "prepare before reload")
	reloaded := f.bind(f.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
	for _, m := range []*Manager{f.mgr, reloaded.mgr} {
		if !errors.Is(m.CheckHold(grant), ErrHoldGrant) {
			t.Fatal("check accepted a grant after reload")
		}
		if _, err := m.CommitHold(grant); !errors.Is(err, ErrHoldGrant) {
			t.Fatalf("grant survived manager reload: %v", err)
		}
	}
	if reloaded.state().Tasks[req.TaskName].Status != TaskStatusUnclaimed || len(boardEntriesWithAction(t, reloaded, "task_held")) != 0 {
		t.Fatal("expired or reloaded grant changed the graph")
	}
}

func TestHoldGrantTaskChanges(t *testing.T) {
	f, req := holdGrantFixture(t)
	f.spawn("worker", RoleWorker, "flash-lite", parked)
	expires := time.Now().Add(time.Minute)
	beforeEdit, err := f.mgr.PrepareHold(req, expires)
	noErr(t, err, "prepare before edit")
	purpose := "Check revised instructions"
	_, err = f.mgr.UpdateTask(UpdateTaskRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, TaskName: req.TaskName, Purpose: &purpose,
	})
	noErr(t, err, "edit task")
	if !errors.Is(f.mgr.CheckHold(beforeEdit), ErrHoldGrant) || beforeEdit.grant.spent.Load() {
		t.Fatal("check accepted or spent a stale grant")
	}
	if _, err := f.mgr.CommitHold(beforeEdit); !errors.Is(err, ErrHoldGrant) {
		t.Fatalf("grant survived task edit: %v", err)
	}
	beforeClaim, err := f.mgr.PrepareHold(req, expires)
	noErr(t, err, "prepare before claim")
	f.claim(req.TaskName, "worker", func(r *ClaimTaskRequest) { r.Witness = RoleCoordinator })
	if _, err := f.mgr.CommitHold(beforeClaim); err == nil {
		t.Fatal("grant survived claim")
	}
	if _, err := f.mgr.PrepareHold(req, expires); err == nil {
		t.Fatal("accepted an active task")
	}
	if _, err := f.mgr.CommitHold(beforeClaim); !errors.Is(err, ErrHoldGrant) {
		t.Fatalf("failed commit was reusable: %v", err)
	}
	if len(boardEntriesWithAction(t, f, "task_held")) != 0 {
		t.Fatal("hold applied after task edit or claim")
	}
}
