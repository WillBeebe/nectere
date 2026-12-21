package swarm

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
)

type batchFlushCounterStore struct {
	SwarmStateStore
	ls             *liveSwarm
	saveDirtyCalls atomic.Int32
	heldLockCalls  atomic.Int32
}

func (s *batchFlushCounterStore) SupportsSelectiveDirtySnapshot() bool { return true }
func (s *batchFlushCounterStore) SaveDirty(snap *SwarmSnapshot, dirty SwarmDirtySet) error {
	s.saveDirtyCalls.Add(1)
	if !s.ls.mu.TryLock() {
		s.heldLockCalls.Add(1)
	} else {
		s.ls.mu.Unlock()
	}
	return s.SwarmStateStore.SaveDirty(snap, dirty)
}

func TestSpawnMemberBatch_CoalescesFlushesOffLock(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	t.Setenv(EnvSQLDriver, "sqlite")
	t.Setenv(EnvSyncFlush, "")

	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("conv-batch-coalesce", "Batch Flush Coalesce", "Verify SpawnMemberBatch and SpawnMembersMixed coalesce flushes off-lock")
	ls, err := h.mgr.getLiveShallow(f.id)
	noErr(t, err, "getLiveShallow")

	// Isolate the batch's own flush. An unrelated background reader can
	// otherwise make TryLock fail even after the writer released ls.mu.
	stopSurgeryFixtureBackground(t, h.mgr)
	ls.mu.Lock()
	counter := &batchFlushCounterStore{SwarmStateStore: ls.stateStore, ls: ls}
	ls.stateStore = counter
	ls.mu.Unlock()

	const batchN = 10
	spawned, err := h.mgr.SpawnMemberBatch(h.ctx, SpawnMemberBatchRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		Name:         "bw",
		N:            batchN,
		Role:         RoleWorker,
		Brief:        "coalesced worker",
		StartParked:  true,
	})
	noErr(t, err, "SpawnMemberBatch")
	if len(spawned) != batchN {
		t.Fatalf("spawned %d workers, want %d", len(spawned), batchN)
	}
	if calls := counter.saveDirtyCalls.Load(); calls != 1 {
		t.Fatalf("SpawnMemberBatch(%d) SaveDirty calls = %d, want 1 coalesced flush", batchN, calls)
	}
	if held := counter.heldLockCalls.Load(); held != 0 {
		t.Fatalf("SaveDirty ran while ls.mu was held %d times, want 0", held)
	}

	// Verify SpawnMembersMixed also coalesces verifiers + workers into a single off-lock flush.
	counter.saveDirtyCalls.Store(0)
	mixedReq := SpawnMembersMixedRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		Members: []SpawnMemberRequest{
			{Name: "mv-1", Role: RoleVerifier, Brief: "verifier 1", StartParked: true},
			{Name: "mv-2", Role: RoleVerifier, Brief: "verifier 2", StartParked: true},
		},
	}
	for i := 1; i <= 6; i++ {
		mixedReq.Members = append(mixedReq.Members, SpawnMemberRequest{
			Name: fmt.Sprintf("mw-%d", i), Role: RoleWorker, Brief: "mixed worker", StartParked: true,
		})
	}
	mixed, err := h.mgr.SpawnMembersMixed(h.ctx, mixedReq)
	noErr(t, err, "SpawnMembersMixed")
	if len(mixed) != 8 {
		t.Fatalf("mixed spawned %d members, want 8", len(mixed))
	}
	if calls := counter.saveDirtyCalls.Load(); calls != 1 {
		t.Fatalf("SpawnMembersMixed(8) SaveDirty calls = %d, want 1 coalesced flush", calls)
	}
	if held := counter.heldLockCalls.Load(); held != 0 {
		t.Fatalf("SpawnMembersMixed SaveDirty ran while ls.mu was held %d times, want 0", held)
	}

	// Confirm all 19 members (coord + 10 batch + 8 mixed) persisted to SQLite.
	persisted, err := counter.SwarmStateStore.LoadSnapshot()
	noErr(t, err, "LoadSnapshot")
	if len(persisted.Members) != 1+batchN+8 {
		t.Fatalf("persisted members = %d, want %d", len(persisted.Members), 1+batchN+8)
	}
}

func TestSpawnBatchAndMixed_EnforcesMaxBatchSpawnMembers(t *testing.T) {
	if MaxBatchSpawnMembers < 1001 {
		t.Fatalf("MaxBatchSpawnMembers = %d, want >= 1001", MaxBatchSpawnMembers)
	}
	m := &Manager{}
	_, err := m.SpawnMemberBatch(context.Background(), SpawnMemberBatchRequest{
		SwarmID:      "swm-missing",
		CallerConvID: "conv-coord",
		Name:         "w",
		N:            MaxBatchSpawnMembers + 1,
		Brief:        "test",
	})
	if err == nil || !strings.Contains(err.Error(), "exceeds max") {
		t.Fatalf("SpawnMembersBatch(%d) err = %v, want exceeds max error", MaxBatchSpawnMembers+1, err)
	}
	// 1001 must pass the batch cap gate (and fail later on missing swarm, not cap).
	_, err = m.SpawnMemberBatch(context.Background(), SpawnMemberBatchRequest{
		SwarmID:      "swm-missing",
		CallerConvID: "conv-coord",
		Name:         "w",
		N:            1001,
		Brief:        "test",
	})
	if err == nil || strings.Contains(err.Error(), "exceeds max") {
		t.Fatalf("SpawnMembersBatch(1001) err = %v, should pass cap gate", err)
	}
	over := make([]SpawnMemberRequest, MaxBatchSpawnMembers+1)
	_, err = m.SpawnMembersMixed(context.Background(), SpawnMembersMixedRequest{
		SwarmID:      "swm-missing",
		CallerConvID: "conv-coord",
		Members:      over,
	})
	if err == nil || !strings.Contains(err.Error(), "exceeds max") {
		t.Fatalf("SpawnMembersMixed(%d) err = %v, want exceeds max error", MaxBatchSpawnMembers+1, err)
	}
}
