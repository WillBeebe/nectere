package nexumledger

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestRunLedger_ShardedGoalStore_DefaultBackwardCompatibility(t *testing.T) {
	dir := t.TempDir()
	key, err := LoadOrCreateVaultKey(filepath.Join(dir, "vault.key"))
	if err != nil {
		t.Fatalf("LoadOrCreateVaultKey: %v", err)
	}

	// Default (unset env) preserves v2 GoalStore behavior with ShardedGoalStore == nil.
	ledger, err := OpenRunLedger(dir, "run-default-v2", "Default v2 ledger", "Constraints", "Policy", key)
	if err != nil {
		t.Fatalf("OpenRunLedger(default): %v", err)
	}
	defer func() { _ = ledger.Close() }()

	if ledger.GoalStoreMode() != GoalStoreDefault {
		t.Fatalf("GoalStoreMode = %q, want %q", ledger.GoalStoreMode(), GoalStoreDefault)
	}
	if ledger.ShardedGoalStore() != nil {
		t.Fatal("expected nil ShardedGoalStore in default v2 mode")
	}
	if st, ok := ledger.ShardedStats(); ok || st.Enabled || st.HeapAllocBytes == 0 {
		t.Fatalf("unexpected ShardedStats in default mode: ok=%v st=%+v", ok, st)
	}

	// Explicit invalid NECTERE_GOAL_STORE fails closed.
	t.Setenv(EnvGoalStore, "invalid-mode")
	if _, err := OpenRunLedger(dir, "run-bad-mode", "Bad", "C", "P", key); err == nil {
		t.Fatal("expected error for invalid NECTERE_GOAL_STORE")
	}
}

func TestRunLedger_ShardedGoalStore_EnvAndOptionsLifecycle(t *testing.T) {
	dir := t.TempDir()
	key, err := LoadOrCreateVaultKey(filepath.Join(dir, "vault.key"))
	if err != nil {
		t.Fatalf("LoadOrCreateVaultKey: %v", err)
	}

	t.Setenv(EnvGoalStore, GoalStoreSharded)
	ledger, err := OpenRunLedgerWithOptions(dir, "run-sharded-1", "Sharded v3 ledger", "Constraints", "Policy", key, RunLedgerOptions{
		ShardConfig: nex.ShardedGoalStoreConfig{ShardCount: 8},
	})
	if err != nil {
		t.Fatalf("OpenRunLedgerWithOptions(sharded): %v", err)
	}

	if ledger.GoalStoreMode() != GoalStoreSharded {
		t.Fatalf("GoalStoreMode = %q, want %q", ledger.GoalStoreMode(), GoalStoreSharded)
	}
	sg := ledger.ShardedGoalStore()
	if sg == nil {
		t.Fatal("expected non-nil ShardedGoalStore when NECTERE_GOAL_STORE=sharded")
	}
	if sg.ShardCount() != 8 {
		t.Fatalf("ShardCount = %d, want 8", sg.ShardCount())
	}

	// RegisterAndClaimTask + CompleteAttempt automatically mirror into ShardedGoalStore via ShardedTaskFromSpec.
	a1, err := ledger.RegisterAndClaimTask("research", "Gather facts", "Cite sources", nil, nil, 0)
	if err != nil {
		t.Fatalf("RegisterAndClaimTask(research): %v", err)
	}
	fin1, err := ledger.CompleteAttempt(a1, nex.TaskAccepted, "Verified findings", "Accepted", nil)
	if err != nil {
		t.Fatalf("CompleteAttempt(research): %v", err)
	}

	in1, err := VerifyUpstreamInput(*fin1, "research", "Verified findings")
	if err != nil {
		t.Fatalf("VerifyUpstreamInput: %v", err)
	}
	a2, err := ledger.RegisterAndClaimTask("review", "Review facts", "Confirm", []PinnedDep{{
		Input:      "research",
		TaskID:     fin1.TaskID,
		ProtocolID: fin1.ProtocolID,
		Head:       fin1.Head,
		Slot:       fin1.Slot,
		Digest:     fin1.Digest,
		Outcome:    nex.TaskAccepted,
	}}, nil, 0)
	if err != nil {
		t.Fatalf("RegisterAndClaimTask(review): %v", err)
	}
	if _, err := ledger.CompleteAttempt(a2, nex.TaskAccepted, "ACCORD_VOTE: approve", "Approved", []nex.NamedArtifact{in1}); err != nil {
		t.Fatalf("CompleteAttempt(review): %v", err)
	}

	// AccordGate still works cleanly in sharded mode.
	gateRes, err := ledger.ResolveAccordGate(schema.GateSpec{
		ID:      "gate_1",
		Purpose: "Gate",
		Voters:  []string{"research", "review"},
		Options: []string{"ship", "hold"},
		Quorum:  2,
	}, []AccordVote{
		{VoterNodeID: "research", OptionID: "ship", Rationale: "Facts solid"},
		{VoterNodeID: "review", OptionID: "ship", Rationale: "Ready"},
	})
	if err != nil || gateRes.WinningOptionID != "ship" {
		t.Fatalf("ResolveAccordGate failed: res=%+v err=%v", gateRes, err)
	}

	// Atomic batch append of TaskSpecs via RegisterShardedTasksBatch + ready dequeue + complete.
	authID, _ := newActor()
	rootSpec := nex.TaskSpec{
		GoalID:            ledger.GoalID(),
		Nonce:             "batch-root",
		Purpose:           "Root sharded batch spec",
		Scope:             "dag/batch-root",
		Authority:         authID.public,
		SpecificationHash: nex.Hash("s1"),
		AcceptanceHash:    nex.Hash("a1"),
		FailurePolicyHash: nex.Hash("f1"),
		Outputs:           []string{"output"},
	}
	childSpec := nex.TaskSpec{
		GoalID:            ledger.GoalID(),
		Nonce:             "batch-child",
		Purpose:           "Child sharded batch spec",
		Scope:             "dag/batch-child",
		Authority:         authID.public,
		SpecificationHash: nex.Hash("s2"),
		AcceptanceHash:    nex.Hash("a2"),
		FailurePolicyHash: nex.Hash("f2"),
		Outputs:           []string{"output"},
		Dependencies: []nex.TaskDependency{{
			Input:   "root",
			TaskID:  rootSpec.ID(),
			Slot:    "output",
			Outcome: nex.TaskAccepted,
		}},
	}
	if err := ledger.RegisterShardedTasksBatch([]nex.TaskSpec{childSpec, rootSpec}); err != nil {
		t.Fatalf("RegisterShardedTasksBatch: %v", err)
	}

	// Dequeue until we pull rootSpec (note research/review may still be in ready ring from PutTask).
	drained := make(map[string]nex.ShardedTask)
	for {
		item, ok, dErr := ledger.ReadyDequeue()
		if dErr != nil {
			t.Fatalf("ReadyDequeue: %v", dErr)
		}
		if !ok {
			break
		}
		drained[item.ID] = item
	}
	if _, ok := drained[rootSpec.ID()]; !ok {
		t.Fatalf("expected rootSpec %q to be dequeued cleanly, got %v", rootSpec.ID(), drained)
	}
	if _, ok := drained[childSpec.ID()]; ok {
		t.Fatalf("childSpec %q must stay pending until rootSpec completes", childSpec.ID())
	}

	unlocked, err := ledger.CompleteShardedTasksBatch([]nex.ShardedTaskCompletion{{
		TaskID:       rootSpec.ID(),
		Outcome:      nex.TaskAccepted,
		ResultDigest: nex.Hash("root-out"),
	}})
	if err != nil {
		t.Fatalf("CompleteShardedTasksBatch: %v", err)
	}
	if len(unlocked) != 1 || unlocked[0] != childSpec.ID() {
		t.Fatalf("unlocked = %v, want [%s]", unlocked, childSpec.ID())
	}

	readyBatch, err := ledger.ReadyBatch(10)
	if err != nil || len(readyBatch) != 1 || readyBatch[0].ID != childSpec.ID() {
		t.Fatalf("ReadyBatch = %+v err=%v, want [%s]", readyBatch, err, childSpec.ID())
	}
	if _, err := ledger.CompleteShardedTasksBatch([]nex.ShardedTaskCompletion{{
		TaskID:       childSpec.ID(),
		Outcome:      nex.TaskAccepted,
		ResultDigest: nex.Hash("child-out"),
	}}); err != nil {
		t.Fatalf("CompleteShardedTasksBatch(child): %v", err)
	}

	st, ok := ledger.ShardedStats()
	if !ok || !st.Enabled || st.ShardCount != 8 || st.TotalTasks != 4 || st.CompletedTasks != 4 {
		t.Fatalf("unexpected ShardedStats: ok=%v st=%+v", ok, st)
	}
	if st.HeapAllocBytes == 0 || st.CacheBytes <= 0 {
		t.Fatalf("expected positive heap and cache stats: %+v", st)
	}

	if err := ledger.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Verify durable cold reload of the encrypted on-disk sharded_goals directory.
	reopened, err := nex.OpenLocalShardedGoalStore(filepath.Join(dir, "run-sharded-1", "sharded_goals"), key, nex.ShardedGoalStoreConfig{ShardCount: 8})
	if err != nil {
		t.Fatalf("cold OpenLocalShardedGoalStore: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	if reopened.TaskCount() != 4 || reopened.Stats().CompletedTasks != 4 {
		t.Fatalf("cold reopened sharded stats mismatch: %+v", reopened.Stats())
	}
}

func TestV3_RunLedger_ShardedMemoryConcurrentRace(t *testing.T) {
	dir := t.TempDir()
	key, err := LoadOrCreateVaultKey(filepath.Join(dir, "vault.key"))
	if err != nil {
		t.Fatalf("LoadOrCreateVaultKey: %v", err)
	}

	ledger, err := OpenRunLedgerWithOptions(dir, "run-mem-race", "Memory sharded race", "C", "P", key, RunLedgerOptions{
		UseMemorySharded: true,
		ShardConfig:      nex.ShardedGoalStoreConfig{ShardCount: 16},
	})
	if err != nil {
		t.Fatalf("OpenRunLedgerWithOptions(memory): %v", err)
	}
	defer func() { _ = ledger.Close() }()

	const total = 200
	tasks := make([]nex.ShardedTask, total)
	for i := 0; i < total; i++ {
		tasks[i] = nex.ShardedTask{
			ID:      fmt.Sprintf("race-task-%03d", i),
			GoalID:  ledger.GoalID(),
			Purpose: "Concurrent sharded dequeue test",
		}
	}
	if err := ledger.PutShardedTasksBatch(tasks); err != nil {
		t.Fatalf("PutShardedTasksBatch: %v", err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				task, ok, dErr := ledger.ReadyDequeue()
				if dErr != nil {
					errCh <- dErr
					return
				}
				if !ok {
					return
				}
				if _, cErr := ledger.CompleteShardedTasksBatch([]nex.ShardedTaskCompletion{{
					TaskID:       task.ID,
					Outcome:      nex.TaskAccepted,
					ResultDigest: nex.Hash(task.ID),
				}}); cErr != nil {
					errCh <- cErr
					return
				}
				_, _ = ledger.ShardedStats()
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for rErr := range errCh {
		if rErr != nil {
			t.Fatalf("concurrent worker error: %v", rErr)
		}
	}

	st, ok := ledger.ShardedStats()
	if !ok || st.TotalTasks != total || st.CompletedTasks != total || st.ReadyTasks != 0 {
		t.Fatalf("unexpected final concurrent stats: ok=%v st=%+v", ok, st)
	}
	if _, _, dErr := ledger.ReadyDequeue(); dErr != nil && !errors.Is(dErr, nil) {
		t.Fatalf("ReadyDequeue on empty store errored: %v", dErr)
	}
}
