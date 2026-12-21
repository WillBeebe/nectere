package swarm

import (
	"errors"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
)

func TestJournaledChildAdoptsOriginalGrantAfterRestart(t *testing.T) {
	enableClaimJournal(t, StoreBackendSQLite)
	f := newClaimJournalFixture(t)
	f.claim("task", "worker")
	req := InitSwarmRequest{Title: "One child", GoalPurpose: "Verify child creation", ParentSwarmID: f.id, ParentTaskName: "task", CoordinatorConvID: f.state().Members["worker"].ConversationID, ChildRequestID: "job-17", ReadOnly: true}
	child, err := f.mgr.InitSwarm(f.h.ctx, req)
	noErr(t, err, "create child")
	f = f.bind(f.h.reopen())
	adopted, err := f.mgr.InitSwarm(f.h.ctx, req)
	noErr(t, err, "adopt completed child")
	if adopted.SwarmID != child.SwarmID || adopted.Lineage.DelegationGrantHash != child.Lineage.DelegationGrantHash || len(f.state().Tasks["task"].ChildSwarmIDs) != 1 {
		t.Fatal("child replay created a second grant or attachment")
	}
	req.GoalPurpose = "Changed input"
	_, err = f.mgr.InitSwarm(f.h.ctx, req)
	if !errors.Is(err, state.ErrOperationConflict) {
		t.Fatalf("changed request reused original child: %v", err)
	}
}

func TestJournaledChildRepairsParentAfterPublicationFailure(t *testing.T) {
	for _, mode := range []string{StoreBackendLocal, StoreBackendSQLite} {
		t.Run(mode, func(t *testing.T) {
			enableClaimJournal(t, mode)
			f := newClaimJournalFixture(t)
			f.claim("task", "worker")
			f.mgr.FlushDirty()
			parent := f.live()
			parent.mu.Lock()
			parent.stateStore = claimProjectionFault{SwarmStateStore: parent.ensureStateStoreLocked(), snapshot: true}
			parent.mu.Unlock()
			req := InitSwarmRequest{Title: "Interrupted child", GoalPurpose: "Recover the original grant",
				ParentSwarmID: f.id, ParentTaskName: "task", CoordinatorConvID: f.state().Members["worker"].ConversationID, ChildRequestID: "interrupted", ReadOnly: true}
			if _, err := f.mgr.InitSwarm(f.h.ctx, req); err == nil {
				t.Fatal("child acknowledged parent persistence failure")
			}
			parent.mu.RLock()
			held := parent.aggregate.HeldTaskOperation("task")
			parent.mu.RUnlock()
			if held == "" {
				t.Fatal("uncertain child released its parent task")
			}
			records, err := f.mgr.operationJournal.List(f.id)
			noErr(t, err, "operation list")
			var interrupted state.OperationRecord
			for _, r := range records {
				if r.OperationID == held {
					interrupted = r
				}
			}
			if interrupted.Phase != state.OperationUnknown || len(interrupted.StagingRefs) != 1 {
				t.Fatal("interrupted child lost its grant checkpoint")
			}
			f = f.bind(f.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
			child, err := f.mgr.InitSwarm(f.h.ctx, req)
			noErr(t, err, "adopt repaired child")
			if child.SwarmID != interrupted.ChildSwarmID || len(f.state().Tasks["task"].ChildSwarmIDs) != 1 {
				t.Fatalf("replayed child instead of adopting %s", interrupted.ChildSwarmID)
			}
			parent = f.live()
			parent.mu.Lock()
			board, err := parent.ensureStateStoreLocked().QueryBoard(BoardPageQuery{TaskName: "task", Action: "child_swarm_sprouted"})
			parent.mu.Unlock()
			noErr(t, err, "read repaired parent board")
			if len(board) != 1 || board[0].Meta["operation_id"] != held {
				t.Fatalf("recovered board: %+v", board)
			}
		})
	}
}
