package swarm

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
)

func TestPruneStaleChildPreservesReplacementOnSameGeneration(t *testing.T) {
	h := newFastHarness(t, withStoppedPromptSupervisor())
	root, _, _, _ := setupLineageRoot(h, "conv-prune-replace-same-gen", "Prune same-gen replacement", "Keep replacement child active when old sibling prunes", "pkg/**", func(r *InitSwarmRequest) {
		r.Recursion = &RecursionPolicy{MaxDepth: 4, MaxChildrenPerNode: 4, AllowParallelBranch: true}
	})
	child1 := root.sprout("w1", "t1", "Old Child 1")
	child2 := root.sprout("w1", "t1", "Replacement Child 2")

	beforeTask := root.state().Tasks["t1"]
	wantEq(t, beforeTask.DelegatedChildSwarmID, child2.id, "replacement delegated child before prune")

	prunedSnap, err := h.mgr.PruneChildSwarm(h.ctx, root.coordConv, child1.id, "superseded_branch", false)
	noErr(t, err, "prune child1")
	wantEq(t, prunedSnap.Status, SwarmStatusPruned, "child1 status")

	afterTask := root.state().Tasks["t1"]
	wantEq(t, afterTask.DelegatedChildSwarmID, child2.id, "replacement delegated child preserved")
	wantTrue(t, slices.Contains(afterTask.ChildSwarmIDs, child1.id) && slices.Contains(afterTask.ChildSwarmIDs, child2.id),
		"audit history must preserve both children: %v", afterTask.ChildSwarmIDs)
	wantEq(t, child2.state().Status, SwarmStatusActive, "replacement child2 remains active")
}

func TestAttachRemoteChildRollupRejectsStaleGenerationAndPreservesReplacement(t *testing.T) {
	h := newFastHarness(t, withStoppedPromptSupervisor())
	root, _, _, _ := setupLineageRoot(h, "conv-rollup-stale-gen", "Stale rollup fence", "Reject stale generation rollup without touching replacement", "pkg/**")

	child := root.sprout("w1", "t1", "Gen1 Child")
	child.finish(SwarmStatusCompleted, true)
	_, rollupRaw, err := h.mgr.buildChildSwarmProofRollup(root.id, "t1", root.state().Tasks["t1"].TaskID, root.state().Tasks["t1"].Generation, child.id)
	noErr(t, err, "build gen1 rollup")

	parentLS := root.live()
	parentLS.mu.Lock()
	mutateTaskForTest(parentLS, "t1", func(task *TaskRecord) {
		task.Generation++
		task.DelegatedChildSwarmID = "swm-replacement-gen2"
		task.ChildSwarmIDs = []string{"swm-replacement-gen2"}
		delete(task.Artifacts, "child_rollup:"+child.id)
		task.ChildRollupDigests = nil
	})
	parentLS.mu.Unlock()

	_, _, err = h.mgr.AttachRemoteChildRollup(root.id, "t1", child.id, rollupRaw, nil)
	wantErr(t, err, "changed while attaching child")

	// The fixture edits the aggregate directly. Read that same owner because
	// a rejected rollup does not publish a new public snapshot.
	parentLS.mu.RLock()
	taskAfter := parentLS.aggregate.Task("t1")
	parentLS.mu.RUnlock()
	wantEq(t, taskAfter.DelegatedChildSwarmID, "swm-replacement-gen2", "replacement child preserved")
	wantTrue(t, !slices.Contains(taskAfter.ChildSwarmIDs, child.id), "stale child must not be re-attached: %v", taskAfter.ChildSwarmIDs)
	_, hasStaleArtifact := taskAfter.Artifacts["child_rollup:"+child.id]
	wantTrue(t, !hasStaleArtifact, "stale rollup artifact must not be installed on task")
	wantEq(t, len(taskAfter.ChildRollupDigests), 0, "stale rollup digest must not be installed on task")
}

func TestCheckChildSwarmTTLsExpiresStaleChildWithoutAffectingReplacement(t *testing.T) {
	h := newFastHarness(t, withStoppedPromptSupervisor())
	base := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	h.mgr.SetLineageClockForTests(func() time.Time { return base })

	root, _, _, _ := setupLineageRoot(h, "conv-ttl-replace", "TTL replacement", "Expire old branch without affecting replacement", "pkg/**", func(r *InitSwarmRequest) {
		r.Recursion = &RecursionPolicy{MaxDepth: 4, MaxChildrenPerNode: 4, AllowParallelBranch: true, TTLSeconds: 600}
	})
	expiring := root.sprout("w1", "t1", "Short TTL Child", func(r *InitSwarmRequest) {
		r.TTLSeconds = 10
	})
	replacement := root.sprout("w1", "t1", "Long TTL Replacement", func(r *InitSwarmRequest) {
		r.TTLSeconds = 300
	})

	now := base.Add(30 * time.Second)
	h.mgr.SetLineageClockForTests(func() time.Time { return now })
	pruned := h.mgr.CheckChildSwarmTTLs(h.ctx, now)
	wantTrue(t, slices.Contains(pruned, expiring.id), "expected expiring child in pruned list: %v", pruned)
	wantTrue(t, !slices.Contains(pruned, replacement.id), "replacement child must not be pruned: %v", pruned)

	wantEq(t, expiring.state().Status, SwarmStatusPruned, "expiring child status")
	wantEq(t, replacement.state().Status, SwarmStatusActive, "replacement child status")
	wantEq(t, root.state().Tasks["t1"].DelegatedChildSwarmID, replacement.id, "parent task keeps replacement child")
}

func TestJournaledChildRestartAdoptsOriginalGrantBudgetAndEnvelope(t *testing.T) {
	enableClaimJournal(t, StoreBackendSQLite)
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("conv-restart-grant-coord", "Restart grant root", "Adopt exact delegation grant across restart", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.Budget = &TreeBudget{MaxTokens: 100_000, MaxWeightedUnits: 40}
		r.Recursion = &RecursionPolicy{MaxDepth: 4, DefaultChildShareBps: 2500, TTLSeconds: 300}
	})
	f.spawn("worker", RoleWorker, "flash-lite", parked)
	f.task("task", "delegate scoped work", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/**"}
	})
	f.claim("task", "worker")
	h.mgr.FlushDirty()

	req := InitSwarmRequest{
		Title:             "Durable scoped child",
		GoalPurpose:       "Adopt original grant, budget and envelope after restart",
		ParentSwarmID:     f.id,
		ParentTaskName:    "task",
		CoordinatorConvID: f.state().Members["worker"].ConversationID,
		ChildRequestID:    "durable-child-42",
		PathEnvelope:      []string{"pkg/sub"},
		ReadOnly:          true,
	}
	child, err := f.mgr.InitSwarm(f.h.ctx, req)
	noErr(t, err, "create durable child")
	origGrant := child.Lineage.DelegationGrant
	wantTrue(t, origGrant != nil && origGrant.Budget.OptionalCapTokens == 25_000, "unexpected original grant budget: %+v", origGrant)

	// Reopen manager to simulate daemon restart.
	f = f.bind(h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
	adopted, err := f.mgr.InitSwarm(f.h.ctx, req)
	noErr(t, err, "adopt original child after restart")

	wantEq(t, adopted.SwarmID, child.SwarmID, "adopted child SwarmID")
	wantEq(t, adopted.Lineage.DelegationGrantHash, child.Lineage.DelegationGrantHash, "adopted grant hash")
	wantEq(t, adopted.Lineage.DelegationGrant.Nonce, origGrant.Nonce, "adopted grant nonce")
	wantEq(t, adopted.Lineage.DelegationGrant.SignatureHex, origGrant.SignatureHex, "adopted grant signature")
	wantEq(t, adopted.Lineage.DelegationGrant.Budget.OptionalCapTokens, origGrant.Budget.OptionalCapTokens, "adopted budget cap")
	wantTrue(t, slices.Equal(adopted.Lineage.PathEnvelope, []string{"pkg/sub"}), "adopted envelope=%v", adopted.Lineage.PathEnvelope)
	wantEq(t, len(f.state().Tasks["task"].ChildSwarmIDs), 1, "no duplicate child attachment")

	noErr(t, VerifyDelegationGrant(adopted.Lineage.DelegationGrant, &origGrant.ParentAuthorityPub, time.Time{}), "offline VerifyDelegationGrant after restart")
	noErr(t, VerifyGrantChain(adopted.Lineage.GrantChain, adopted.Lineage.DelegationGrant, &origGrant.ParentAuthorityPub, time.Time{}), "offline VerifyGrantChain after restart")

	tree, err := f.mgr.BuildSwarmTreeSummary(f.id)
	noErr(t, err, "BuildSwarmTreeSummary after restart")
	wantEq(t, len(tree.Children), 1, "tree child count after restart")
	wantEq(t, tree.Children[0].Summary.SwarmID, child.SwarmID, "tree child SwarmID")

	// Conflicting request under the same ChildRequestID must fail with ErrOperationConflict.
	conflictReq := req
	conflictReq.PathEnvelope = []string{"pkg/other"}
	_, err = f.mgr.InitSwarm(f.h.ctx, conflictReq)
	wantTrue(t, errors.Is(err, state.ErrOperationConflict), "expected ErrOperationConflict, got %v", err)
}

func TestJournaledChildRestartQuarantinesMissingChildAndHoldsParent(t *testing.T) {
	enableClaimJournal(t, StoreBackendSQLite)
	f := newClaimJournalFixture(t)
	claimed := f.claim("task", "worker")
	f.mgr.FlushDirty()

	worker := f.state().Members["worker"]
	now := time.Now().UTC()
	missingChildID := "swm-missing-child-restart-0001"
	opID := childCreateKind + "/interrupted-missing-child-0001"
	payload := []byte(`{"child_request_id":"interrupted-missing-child-0001"}`)
	rec := state.OperationRecord{
		FormatVersion:        state.OperationFormatVersion,
		Revision:             1,
		Kind:                 childCreateKind,
		OperationID:          opID,
		Phase:                state.OperationIntended,
		RootSwarmID:          f.id,
		SwarmID:              f.id,
		ChildSwarmID:         missingChildID,
		TaskName:             "task",
		Actor:                worker.Name,
		FenceOwner:           worker.PublicID,
		ExpectedGeneration:   claimed.Generation,
		ExpectedProtocolHead: claimed.ProtocolHead,
		ExpectedStatus:       claimed.Status,
		PayloadHash:          state.OperationDigest(payload),
		CreatedAt:            now,
		UpdatedAt:            now,
	}
	// Crash just after dispatch begins, before a grant or child is installed.
	op := childCreation{store: f.mgr.operationJournal, rec: rec, payload: payload}
	noErr(t, op.begin(), "seed interrupted child operation")
	wantEq(t, op.rec.Phase, state.OperationDispatching, "interrupted phase")

	f = f.bind(f.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))

	stored, err := f.mgr.operationJournal.Get(f.id, opID)
	noErr(t, err, "load quarantined operation")
	wantEq(t, stored.Phase, state.OperationQuarantined, "missing child must quarantine on restart")

	parentLS := f.live()
	parentLS.mu.RLock()
	held := parentLS.aggregate.HeldTaskOperation("task")
	tracker := parentLS.treeTracker
	parentLS.mu.RUnlock()
	wantEq(t, held, opID, "parent task operation must remain held")
	wantTrue(t, tracker != nil && tracker.IsSwarmActive(missingChildID), "reserved active child slot must survive restart quarantine")

	// A competing child creation on the held parent task must fail closed.
	_, err = f.mgr.InitSwarm(f.h.ctx, InitSwarmRequest{
		Title:             "Competing replacement",
		GoalPurpose:       "Must not bypass quarantined parent task hold",
		ParentSwarmID:     f.id,
		ParentTaskName:    "task",
		CoordinatorConvID: worker.ConversationID,
		ChildRequestID:    "competing-req",
		ReadOnly:          true,
	})
	wantErr(t, err)
}
