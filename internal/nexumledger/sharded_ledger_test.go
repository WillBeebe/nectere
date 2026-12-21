package nexumledger

import (
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nexum/v3/nex"
)

func mkBatchSpec(goalID, nonce string, auth nex.Public, deps ...nex.TaskDependency) nex.TaskSpec {
	return nex.TaskSpec{
		GoalID: goalID, Nonce: nonce, Purpose: nonce, Scope: "dag/" + nonce, Authority: auth,
		SpecificationHash: nex.Hash("s-" + nonce), AcceptanceHash: nex.Hash("a-" + nonce),
		FailurePolicyHash: nex.Hash("f-" + nonce), Outputs: []string{"output"}, Dependencies: deps,
	}
}

func TestRunLedger_ShardedGoalStore_DefaultBackwardCompatibility(t *testing.T) {
	ledger, key, dir := openTestLedger(t, "run-default-v2")
	defer func() { _ = ledger.Close() }()

	nlReq(t, ledger.GoalStoreMode() == GoalStoreDefault && ledger.ShardedGoalStore() == nil, "expected default v2 mode")
	st, ok := ledger.ShardedStats()
	nlReq(t, !ok && !st.Enabled && st.HeapAllocBytes != 0, "unexpected default stats: ok=%v st=%+v", ok, st)

	t.Setenv(EnvGoalStore, "invalid-mode")
	_, err := OpenRunLedger(dir, "run-bad-mode", "Bad", "C", "P", key)
	nlReq(t, err != nil, "expected error for invalid NECTERE_GOAL_STORE")
}

func TestRunLedger_ShardedGoalStore_EnvAndOptionsLifecycle(t *testing.T) {
	t.Setenv(EnvGoalStore, GoalStoreSharded)
	ledger, key, dir := openTestLedger(t, "run-sharded-1", RunLedgerOptions{ShardConfig: nex.ShardedGoalStoreConfig{ShardCount: 8}})

	sg := ledger.ShardedGoalStore()
	nlReq(t, ledger.GoalStoreMode() == GoalStoreSharded && sg != nil && sg.ShardCount() == 8, "unexpected sharded setup")

	a1, err := ledger.RegisterAndClaimTask("research", "Gather facts", "Cite sources", nil, nil, 0)
	nlReq(t, err == nil, "claim research: %v", err)
	fin1, err := ledger.CompleteAttempt(a1, nex.TaskAccepted, "Verified findings", "Accepted", nil)
	nlReq(t, err == nil, "complete research: %v", err)
	in1, err := VerifyUpstreamInput(*fin1, "research", "Verified findings")
	nlReq(t, err == nil, "VerifyUpstreamInput: %v", err)

	a2, err := ledger.RegisterAndClaimTask("review", "Review facts", "Confirm", pinnedDep("research", fin1), nil, 0)
	nlReq(t, err == nil, "claim review: %v", err)
	_, err = ledger.CompleteAttempt(a2, nex.TaskAccepted, "ACCORD_VOTE: approve", "Approved", []nex.NamedArtifact{in1})
	nlReq(t, err == nil, "complete review: %v", err)

	gateRes, err := ledger.ResolveAccordGate(schema.GateSpec{
		ID: "gate_1", Purpose: "Gate", Voters: []string{"research", "review"}, Options: []string{"ship", "hold"}, Quorum: 2,
	}, []AccordVote{
		{VoterNodeID: "research", OptionID: "ship", Rationale: "Facts solid"},
		{VoterNodeID: "review", OptionID: "ship", Rationale: "Ready"},
	})
	nlReq(t, err == nil && gateRes.WinningOptionID == "ship", "gate=%+v err=%v", gateRes, err)

	authID, _ := newActor()
	rootSpec := mkBatchSpec(ledger.GoalID(), "batch-root", authID.public)
	childSpec := mkBatchSpec(ledger.GoalID(), "batch-child", authID.public, nex.TaskDependency{Input: "root", TaskID: rootSpec.ID(), Slot: "output", Outcome: nex.TaskAccepted})
	nlReq(t, ledger.RegisterShardedTasksBatch([]nex.TaskSpec{childSpec, rootSpec}) == nil, "RegisterShardedTasksBatch")

	drained := make(map[string]nex.ShardedTask)
	for {
		item, ok, dErr := ledger.ReadyDequeue()
		nlReq(t, dErr == nil, "ReadyDequeue: %v", dErr)
		if !ok {
			break
		}
		drained[item.ID] = item
	}
	_, hasRoot := drained[rootSpec.ID()]
	_, hasChild := drained[childSpec.ID()]
	nlReq(t, hasRoot && !hasChild, "drained unexpected: root=%v child=%v", hasRoot, hasChild)

	unlocked, err := ledger.CompleteShardedTasksBatch([]nex.ShardedTaskCompletion{{TaskID: rootSpec.ID(), Outcome: nex.TaskAccepted, ResultDigest: nex.Hash("root-out")}})
	nlReq(t, err == nil && len(unlocked) == 1 && unlocked[0] == childSpec.ID(), "unlocked=%v err=%v", unlocked, err)
	readyBatch, err := ledger.ReadyBatch(10)
	nlReq(t, err == nil && len(readyBatch) == 1 && readyBatch[0].ID == childSpec.ID(), "readyBatch=%+v err=%v", readyBatch, err)
	_, err = ledger.CompleteShardedTasksBatch([]nex.ShardedTaskCompletion{{TaskID: childSpec.ID(), Outcome: nex.TaskAccepted, ResultDigest: nex.Hash("child-out")}})
	nlReq(t, err == nil, "complete child batch: %v", err)

	st, ok := ledger.ShardedStats()
	nlReq(t, ok && st.Enabled && st.ShardCount == 8 && st.TotalTasks == 4 && st.CompletedTasks == 4 && st.HeapAllocBytes > 0 && st.CacheBytes > 0, "stats=%+v ok=%v", st, ok)
	nlReq(t, ledger.Close() == nil, "Close")

	reopened, err := nex.OpenLocalShardedGoalStore(filepath.Join(dir, "run-sharded-1", "sharded_goals"), key, nex.ShardedGoalStoreConfig{ShardCount: 8})
	nlReq(t, err == nil, "reopen sharded_goals: %v", err)
	defer func() { _ = reopened.Close() }()
	nlReq(t, reopened.TaskCount() == 4 && reopened.Stats().CompletedTasks == 4, "reopened stats=%+v", reopened.Stats())
}

func TestV3_RunLedger_ShardedMemoryConcurrentRace(t *testing.T) {
	ledger, _, _ := openTestLedger(t, "run-mem-race", RunLedgerOptions{UseMemorySharded: true, ShardConfig: nex.ShardedGoalStoreConfig{ShardCount: 16}})
	defer func() { _ = ledger.Close() }()

	const total = 200
	tasks := make([]nex.ShardedTask, total)
	for i := range total {
		tasks[i] = nex.ShardedTask{ID: fmt.Sprintf("race-task-%03d", i), GoalID: ledger.GoalID(), Purpose: "Concurrent sharded dequeue test"}
	}
	nlReq(t, ledger.PutShardedTasksBatch(tasks) == nil, "PutShardedTasksBatch")

	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for range 4 {
		wg.Go(func() {
			for {
				task, ok, dErr := ledger.ReadyDequeue()
				if dErr != nil {
					errCh <- dErr
					return
				}
				if !ok {
					return
				}
				if _, cErr := ledger.CompleteShardedTasksBatch([]nex.ShardedTaskCompletion{{TaskID: task.ID, Outcome: nex.TaskAccepted, ResultDigest: nex.Hash(task.ID)}}); cErr != nil {
					errCh <- cErr
					return
				}
				_, _ = ledger.ShardedStats()
			}
		})
	}
	wg.Wait()
	close(errCh)
	for rErr := range errCh {
		nlReq(t, rErr == nil, "worker error: %v", rErr)
	}

	st, ok := ledger.ShardedStats()
	nlReq(t, ok && st.TotalTasks == total && st.CompletedTasks == total && st.ReadyTasks == 0, "final stats=%+v ok=%v", st, ok)
	_, _, dErr := ledger.ReadyDequeue()
	nlReq(t, dErr == nil, "ReadyDequeue on empty store errored: %v", dErr)
}
