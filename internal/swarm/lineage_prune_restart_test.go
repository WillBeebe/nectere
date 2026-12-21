package swarm

import (
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
)

func TestReservePruneParentAndMatchesLocked(t *testing.T) {
	h := newFastHarness(t, withStoppedPromptSupervisor())
	root, _, _, _ := setupLineageRoot(h, "conv-reserve-prune-owner", "Reserve prune owner", "Verify real prune reservation checks", "pkg/**")
	child := root.sprout("w1", "t1", "Child")
	parent := root.live()
	childLS := child.live()

	parent.mu.RLock()
	origTask := parent.aggregate.Task("t1")
	parent.mu.RUnlock()
	wantTrue(t, origTask != nil, "expected parent task t1")

	// Matching generation acquires reservation and passes matchesLocked.
	res, err := h.mgr.reservePruneParent(childLS)
	noErr(t, err, "reserve matching parent")
	wantTrue(t, res != nil, "expected non-nil reservation for matching generation")
	wantEq(t, res.taskName, "t1", "reservation taskName")
	wantEq(t, res.taskID, origTask.TaskID, "reservation taskID")
	wantEq(t, res.version, lifecycle.VersionOf(origTask), "reservation version")

	parent.mu.Lock()
	wantTrue(t, res.matchesLocked(), "matching reservation must pass matchesLocked")
	// Mutating generation while held must invalidate matchesLocked.
	mutateTaskForTest(parent, "t1", func(task *TaskRecord) { task.Generation++ })
	wantTrue(t, !res.matchesLocked(), "generation drift must fail matchesLocked")
	// Restore generation and verify TaskID drift also invalidates matchesLocked.
	mutateTaskForTest(parent, "t1", func(task *TaskRecord) {
		task.Generation = origTask.Generation
		task.TaskID = "replaced-task-id"
	})
	wantTrue(t, !res.matchesLocked(), "taskID drift must fail matchesLocked")
	// Restore original identity before releasing.
	mutateTaskForTest(parent, "t1", func(task *TaskRecord) { task.TaskID = origTask.TaskID })
	wantTrue(t, res.matchesLocked(), "restored task must pass matchesLocked again")
	parent.mu.Unlock()

	res.release()
	parent.mu.Lock()
	wantEq(t, parent.aggregate.TaskOperationToken("t1"), uint64(0), "released token")
	wantTrue(t, !res.matchesLocked(), "released reservation must fail matchesLocked")
	parent.mu.Unlock()

	// Stale child generation must not match or acquire reservation.
	parent.mu.Lock()
	mutateTaskForTest(parent, "t1", func(task *TaskRecord) { task.Generation++ })
	parent.mu.Unlock()
	staleRes, err := h.mgr.reservePruneParent(childLS)
	noErr(t, err, "stale generation reserve returns nil without error")
	wantTrue(t, staleRes == nil, "stale generation must not acquire parent reservation")

	// Mismatched TaskID must not match or acquire reservation.
	parent.mu.Lock()
	mutateTaskForTest(parent, "t1", func(task *TaskRecord) {
		task.Generation = origTask.Generation
		task.TaskID = "other-task-id"
	})
	parent.mu.Unlock()
	wrongIDRes, err := h.mgr.reservePruneParent(childLS)
	noErr(t, err, "mismatched taskID reserve returns nil without error")
	wantTrue(t, wrongIDRes == nil, "mismatched taskID must not acquire parent reservation")

	// Inactive parent swarm must not match or acquire reservation.
	parent.mu.Lock()
	mutateTaskForTest(parent, "t1", func(task *TaskRecord) { task.TaskID = origTask.TaskID })
	mutateMetadataForTest(parent, func(st *SwarmSnapshot) { st.Status = SwarmStatusCompleted })
	parent.mu.Unlock()
	inactiveRes, err := h.mgr.reservePruneParent(childLS)
	noErr(t, err, "inactive parent reserve returns nil without error")
	wantTrue(t, inactiveRes == nil, "inactive parent must not acquire parent reservation")
}

func TestRecordPrunedChildPreservesReplacementAndFencesVersion(t *testing.T) {
	a := &lifecycle.Aggregate{}
	a.RestoreTasks(map[string]*model.TaskRecord{
		"t1": {
			Name:                  "t1",
			TaskID:                "tid-1",
			Status:                model.TaskStatusActive,
			Generation:            2,
			ProtocolHead:          "head-2",
			DelegatedChildSwarmID: "child-replacement",
			ChildSwarmIDs:         []string{"child-old", "child-replacement"},
		},
	}, []string{"t1"})

	ver := lifecycle.VersionOf(a.Task("t1"))
	token, owned, err := a.AcquireTaskOperation("t1", 0)
	noErr(t, err, "acquire task op")
	defer a.ReleaseTaskOperation("t1", token, owned)

	now := time.Unix(6000, 0).UTC()

	// Stale TaskVersion fails fence without touching task.
	staleVer := lifecycle.TaskVersion{Generation: 1, ProtocolHead: "head-1", Status: model.TaskStatusActive}
	if _, err := a.RecordPrunedChild("t1", token, lifecycle.PrunedChildTask{
		Expected: staleVer, TaskID: "tid-1", ChildSwarmID: "child-replacement", Now: now,
	}); err == nil {
		t.Fatal("stale TaskVersion must fail RecordPrunedChild")
	}
	wantEq(t, a.Task("t1").DelegatedChildSwarmID, "child-replacement", "delegated child unchanged after stale version")

	// Wrong TaskID fails fence without touching task.
	if _, err := a.RecordPrunedChild("t1", token, lifecycle.PrunedChildTask{
		Expected: ver, TaskID: "wrong-tid", ChildSwarmID: "child-replacement", Now: now,
	}); err == nil {
		t.Fatal("wrong TaskID must fail RecordPrunedChild")
	}
	wantEq(t, a.Task("t1").DelegatedChildSwarmID, "child-replacement", "delegated child unchanged after wrong taskID")

	// Pruning old child on the same generation preserves replacement DelegatedChildSwarmID.
	afterOld, err := a.RecordPrunedChild("t1", token, lifecycle.PrunedChildTask{
		Expected: ver, TaskID: "tid-1", ChildSwarmID: "child-old", Now: now,
	})
	noErr(t, err, "record pruned old child")
	wantEq(t, afterOld.DelegatedChildSwarmID, "child-replacement", "old child prune preserves replacement")
	wantTrue(t, slices.Equal(afterOld.ChildSwarmIDs, []string{"child-old", "child-replacement"}), "audit history preserved: %v", afterOld.ChildSwarmIDs)

	// Pruning active replacement clears DelegatedChildSwarmID while retaining audit history.
	afterRepl, err := a.RecordPrunedChild("t1", token, lifecycle.PrunedChildTask{
		Expected: ver, TaskID: "tid-1", ChildSwarmID: "child-replacement", Now: now.Add(time.Second),
	})
	noErr(t, err, "record pruned replacement child")
	wantEq(t, afterRepl.DelegatedChildSwarmID, "", "replacement child prune clears DelegatedChildSwarmID")
	wantTrue(t, slices.Equal(afterRepl.ChildSwarmIDs, []string{"child-old", "child-replacement"}), "audit history preserved after clear: %v", afterRepl.ChildSwarmIDs)
}

func TestReconcileChildrenOnStartupRejectsTamperedGrantHashViaHelper(t *testing.T) {
	enableClaimJournal(t, StoreBackendSQLite)
	f := newClaimJournalFixture(t)
	f.claim("task", "worker")
	f.mgr.FlushDirty()

	parent := f.live()
	parent.mu.Lock()
	parent.stateStore = claimProjectionFault{SwarmStateStore: parent.ensureStateStoreLocked(), snapshot: true}
	parent.mu.Unlock()

	req := InitSwarmRequest{
		Title:             "Interrupted child with tampered hash",
		GoalPurpose:       "Verify restart grant helper rejects tampered grant hash",
		ParentSwarmID:     f.id,
		ParentTaskName:    "task",
		CoordinatorConvID: f.state().Members["worker"].ConversationID,
		ChildRequestID:    "interrupted-tampered-hash",
		ReadOnly:          true,
	}
	if _, err := f.mgr.InitSwarm(f.h.ctx, req); err == nil {
		t.Fatal("child acknowledged parent persistence failure")
	}

	parent.mu.RLock()
	held := parent.aggregate.HeldTaskOperation("task")
	parent.mu.RUnlock()
	wantTrue(t, held != "", "expected held parent task operation")

	records, err := f.mgr.operationJournal.List(f.id)
	noErr(t, err, "list parent operations")
	var interrupted state.OperationRecord
	for _, r := range records {
		if r.OperationID == held {
			interrupted = r
		}
	}
	wantEq(t, interrupted.Phase, state.OperationUnknown, "interrupted operation phase")
	wantEq(t, len(interrupted.StagingRefs), 1, "staged grant checkpoint count")

	// Tamper only with DelegationGrantHash while leaving DelegationGrant intact so
	// verifyStagedGrant passes and lineage.VerifyRestartChildGrant is the check that rejects it.
	// The parent write failed before publishing the child to the manager.
	// Open the durable child projection that startup will actually inspect.
	dir := filepath.Join(f.mgr.dataDir, "swarms", interrupted.ChildSwarmID)
	store, err := NewSwarmStateStore(dir, interrupted.ChildSwarmID, parent.depth+1, f.mgr.backend)
	noErr(t, err, "open child projection")
	child, err := store.LoadSnapshot()
	noErr(t, err, "load persisted child")
	child.Lineage.DelegationGrantHash = "tampered-grant-hash"
	creation := childCreation{rec: interrupted}
	noErr(t, creation.verifyStagedGrant(child), "grant payload still matches checkpoint")
	noErr(t, store.(state.DurableSnapshotWriter).SaveSnapshotDurably(child), "persist tampered child")

	f = f.bind(f.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))

	stored, err := f.mgr.operationJournal.Get(f.id, held)
	noErr(t, err, "reload operation record after restart")
	wantEq(t, stored.Phase, state.OperationQuarantined, "tampered child grant hash must quarantine on restart")
	wantEq(t, len(f.state().Tasks["task"].ChildSwarmIDs), 0, "tampered child must not attach to parent")

	parent = f.live()
	parent.mu.RLock()
	heldAfter := parent.aggregate.HeldTaskOperation("task")
	parent.mu.RUnlock()
	wantEq(t, heldAfter, held, "parent task operation must remain held after quarantine")
}
