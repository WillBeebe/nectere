package swarm

import (
	"context"
	"errors"
	"testing"
)

func TestRetireChildCreation(t *testing.T) {
	dir := t.TempDir()
	m, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	m.RetireChildCreation()
	ctx := context.Background()
	req := InitSwarmRequest{GoalPurpose: "plan", CoordinatorConvID: "coordinator"}
	parent, err := m.InitSwarm(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	req.ParentSwarmID = parent.SwarmID
	if _, err = m.InitSwarm(ctx, req); !errors.Is(err, ErrChildCreationRetired) {
		t.Fatal(err)
	}
	if _, err = m.InitRemoteChildSwarm(ctx, InitRemoteChildSwarmRequest{}); !errors.Is(err, ErrChildCreationRetired) {
		t.Fatal(err)
	}
	if err = m.RegisterRemoteDelegatedChild(parent.SwarmID, "task", "child"); !errors.Is(err, ErrChildCreationRetired) {
		t.Fatal(err)
	}
	if err = m.ValidateRemoteChildReview(parent.SwarmID); !errors.Is(err, ErrChildCreationRetired) {
		t.Fatal(err)
	}
}

func TestRetireChildCreationWorkerCannotEscapeAsRoot(t *testing.T) {
	h := newFastHarness(t)
	h.mgr.RetireChildCreation()
	parent := h.initSwarm("root", "Parent plan", "Delegate within current authority")
	worker := parent.spawn("worker", RoleWorker, "")
	parent.task("work", "Finish work under this plan")
	parent.claim("work", "worker")
	req := InitSwarmRequest{GoalPurpose: "Subtask", CoordinatorConvID: worker.ConversationID}
	if _, err := h.mgr.InitSwarm(context.Background(), req); !errors.Is(err, ErrChildCreationRetired) {
		t.Fatal(err)
	}
	if mems := h.mgr.MembershipsForConversation(worker.ConversationID); len(mems) != 1 || mems[0].SwarmID != parent.id {
		t.Fatal("worker membership changed")
	}
}
