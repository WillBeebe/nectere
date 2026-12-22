package swarm

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/state/flatfile"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

type selectedProjectionCapture struct {
	SwarmStateStore
	snapshot *SwarmSnapshot
}

func (s *selectedProjectionCapture) SupportsSelectiveDirtySnapshot() bool { return true }
func (s *selectedProjectionCapture) SaveDirty(snapshot *SwarmSnapshot, _ SwarmDirtySet) error {
	s.snapshot = snapshot
	return nil
}

func TestDirtyProjectionFlushUsesStoreCapability(t *testing.T) {
	fixture := func(store SwarmStateStore) *liveSwarm {
		ls := &liveSwarm{stateStore: store}
		ls.aggregate.Restore(&SwarmSnapshot{SwarmID: "projection", Status: SwarmStatusActive,
			Members: map[string]*MemberRecord{"keep": {Name: "keep", Brief: "untouched"}, "change": {Name: "change", Brief: "changed"}},
			Tasks:   map[string]*TaskRecord{"keep": {Name: "keep", Purpose: "untouched task"}}, TaskOrder: []string{"keep"},
		})
		ls.dirtySet.MarkMember("change")
		return ls
	}

	selected := new(selectedProjectionCapture)
	ls := fixture(selected)
	if err := ls.flushDirtyLocked(); err != nil {
		t.Fatal(err)
	}
	if len(selected.snapshot.Members) != 1 || selected.snapshot.Members["change"] == nil || selected.snapshot.Tasks != nil {
		t.Fatalf("selected adapter received unrelated records: %+v", selected.snapshot)
	}
	// An empty dirty set requests full replacement, even from a selected-row store.
	if err := ls.flushDirtyLocked(); err != nil {
		t.Fatal(err)
	}
	if len(selected.snapshot.Members) != 2 || len(selected.snapshot.Tasks) != 1 {
		t.Fatal("full replacement lost records")
	}

	wholeFile := flatfile.New(t.TempDir())
	ls = fixture(wholeFile)
	if err := ls.flushDirtyLocked(); err != nil {
		t.Fatal(err)
	}
	restored, err := wholeFile.LoadSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if restored.Members["keep"] == nil || restored.Members["keep"].Brief != "untouched" || restored.Tasks["keep"] == nil || restored.Tasks["keep"].Purpose != "untouched task" {
		t.Fatal("selected dirty flush truncated whole-file snapshot")
	}
}

type hookableStateStore struct {
	SwarmStateStore
	onSaveDirty func(snap *SwarmSnapshot, dirty SwarmDirtySet) error
}

func (h *hookableStateStore) SupportsSelectiveDirtySnapshot() bool { return true }
func (h *hookableStateStore) SaveDirty(snap *SwarmSnapshot, dirty SwarmDirtySet) error {
	if h.onSaveDirty != nil {
		return h.onSaveDirty(snap, dirty)
	}
	return nil
}

func TestStateDirty_OffLockFlushMonotonicSeqErrorRestoreAndSyncEscapeHatch(t *testing.T) {
	t.Setenv(EnvSyncFlush, "")
	beforeTel := telemetry.Default().Nexum.Snapshot()

	ls := &liveSwarm{swarmID: "swm-offlock"}
	ls.aggregate.Restore(&SwarmSnapshot{
		SwarmID:   "swm-offlock",
		Status:    SwarmStatusActive,
		BoardSeq:  1,
		Members:   map[string]*MemberRecord{"coord": {Name: "coord", Role: RoleCoordinator}},
		Tasks:     map[string]*TaskRecord{"t0": {Name: "t0", Purpose: "v1"}, "t1": {Name: "t1", Purpose: "will-delete"}},
		TaskOrder: []string{"t0", "t1"},
	})

	// 1. Prove SaveDirty runs strictly OUTSIDE ls.mu and preserves monotonic flushSeq under concurrency.
	enteredFirst := make(chan struct{})
	releaseFirst := make(chan struct{})
	var callNum atomic.Int32
	var seenMu sync.Mutex
	var seenBoardSeqs []uint64
	var muUnlockedVerified atomic.Bool

	store := &hookableStateStore{
		onSaveDirty: func(snap *SwarmSnapshot, dirty SwarmDirtySet) error {
			n := callNum.Add(1)
			if n == 1 {
				// Acquiring ls.mu.Lock() inside SaveDirty would deadlock if ls.mu were held.
				ls.mu.Lock()
				muUnlockedVerified.Store(true)
				ls.mu.Unlock()
				close(enteredFirst)
				<-releaseFirst
			}
			seenMu.Lock()
			seenBoardSeqs = append(seenBoardSeqs, snap.BoardSeq)
			seenMu.Unlock()
			return nil
		},
	}
	ls.stateStore = store

	ls.mu.Lock()
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask("t0")
	ls.dirty.Store(true)
	ls.mu.Unlock()

	errCh := make(chan error, 3)
	go func() { errCh <- ls.flushDirtyIfNeeded(true) }()

	<-enteredFirst
	if !muUnlockedVerified.Load() {
		t.Fatal("expected SaveDirty to run with ls.mu unlocked")
	}

	// While flush #1 is blocked in SaveDirty, enqueue mutations + flushes #2 and #3.
	ls.mu.Lock()
	ls.aggregate.RestoreMetadata(&SwarmSnapshot{SwarmID: "swm-offlock", Status: SwarmStatusActive, BoardSeq: 2})
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask("t0")
	ls.dirty.Store(true)
	ls.mu.Unlock()
	go func() { errCh <- ls.flushDirtyIfNeeded(true) }()

	ls.mu.Lock()
	ls.aggregate.RestoreMetadata(&SwarmSnapshot{SwarmID: "swm-offlock", Status: SwarmStatusActive, BoardSeq: 3})
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask("t1")
	ls.dirty.Store(true)
	ls.mu.Unlock()
	go func() { errCh <- ls.flushDirtyIfNeeded(true) }()

	close(releaseFirst)
	for i := 0; i < 3; i++ {
		if err := <-errCh; err != nil {
			t.Fatalf("concurrent off-lock flush #%d failed: %v", i+1, err)
		}
	}
	seenMu.Lock()
	for i := 1; i < len(seenBoardSeqs); i++ {
		if seenBoardSeqs[i] < seenBoardSeqs[i-1] {
			t.Fatalf("non-monotonic BoardSeq across off-lock SaveDirty writes: %v", seenBoardSeqs)
		}
	}
	seenMu.Unlock()
	if got := ls.lastFlushedSeq.Load(); got < 2 {
		t.Fatalf("lastFlushedSeq = %d, want >= 2", got)
	}

	// 2. Prove dirty-set restoration on SaveDirty error preserves failed keys WITHOUT
	// clobbering concurrent deletions that arrived while SaveDirty ran off-lock.
	failStarted := make(chan struct{})
	failRelease := make(chan struct{})
	injectedErr := errors.New("injected disk failure")
	var failOnce atomic.Bool
	var retriedDirty SwarmDirtySet

	ls.mu.Lock()
	ls.stateStore = &hookableStateStore{
		onSaveDirty: func(snap *SwarmSnapshot, dirty SwarmDirtySet) error {
			if failOnce.CompareAndSwap(false, true) {
				close(failStarted)
				<-failRelease
				return injectedErr
			}
			retriedDirty = dirty
			return nil
		},
	}
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask("t0")
	ls.dirtySet.MarkTask("t1")
	ls.dirty.Store(true)
	ls.mu.Unlock()

	failDone := make(chan error, 1)
	go func() { failDone <- ls.flushDirtyIfNeeded(true) }()
	<-failStarted

	// Concurrent mutation while failing SaveDirty is in flight: delete t1 and add t2.
	ls.mu.Lock()
	ls.dirtySet.MarkDeletedTask("t1")
	ls.dirtySet.MarkTask("t2")
	ls.dirty.Store(true)
	ls.mu.Unlock()

	close(failRelease)
	if err := <-failDone; !errors.Is(err, injectedErr) {
		t.Fatalf("expected injected error, got %v", err)
	}
	if !ls.dirty.Load() {
		t.Fatal("expected ls.dirty=true after SaveDirty error")
	}

	// Retry must persist restored t0, concurrent t2, Meta, AND keep t1 deleted (NOT re-upserted).
	if err := ls.flushDirtyIfNeeded(true); err != nil {
		t.Fatalf("retry flushDirtyIfNeeded failed: %v", err)
	}
	if !retriedDirty.Meta {
		t.Fatalf("expected restored Meta flag in retried dirty set: %+v", retriedDirty)
	}
	if _, ok := retriedDirty.Tasks["t0"]; !ok {
		t.Fatalf("expected restored t0 in retried dirty set: %+v", retriedDirty)
	}
	if _, ok := retriedDirty.Tasks["t2"]; !ok {
		t.Fatalf("expected concurrent t2 in retried dirty set: %+v", retriedDirty)
	}
	if _, ok := retriedDirty.DeletedTasks["t1"]; !ok {
		t.Fatalf("expected concurrent deletion of t1 preserved in retried dirty set: %+v", retriedDirty)
	}
	if _, clobbered := retriedDirty.Tasks["t1"]; clobbered {
		t.Fatalf("failed t1 upsert must NOT override newer t1 deletion: %+v", retriedDirty)
	}

	// 3. Verify NECTERE_SYNC_FLUSH=1 escape hatch runs synchronously under ls.mu.
	t.Setenv(EnvSyncFlush, "1")
	var syncRan atomic.Bool
	ls.mu.Lock()
	ls.stateStore = &hookableStateStore{
		onSaveDirty: func(snap *SwarmSnapshot, dirty SwarmDirtySet) error {
			if ls.mu.TryLock() {
				ls.mu.Unlock()
				return fmt.Errorf("expected ls.mu held under %s=1", EnvSyncFlush)
			}
			syncRan.Store(true)
			return nil
		},
	}
	ls.dirtySet.MarkTask("t0")
	ls.dirty.Store(true)
	ls.mu.Unlock()
	if err := ls.flushDirtyIfNeeded(true); err != nil {
		t.Fatalf("NECTERE_SYNC_FLUSH=1 flush failed: %v", err)
	}
	if !syncRan.Load() {
		t.Fatal("expected SaveDirty to execute under NECTERE_SYNC_FLUSH=1")
	}

	afterTel := telemetry.Default().Nexum.Snapshot()
	if afterTel.FlushDirty.Count <= beforeTel.FlushDirty.Count {
		t.Fatalf("expected FlushDirty telemetry count to increase: before=%d after=%d", beforeTel.FlushDirty.Count, afterTel.FlushDirty.Count)
	}
	if afterTel.FlushDirtyErrors <= beforeTel.FlushDirtyErrors {
		t.Fatalf("expected FlushDirtyErrors telemetry to record injected error: before=%d after=%d", beforeTel.FlushDirtyErrors, afterTel.FlushDirtyErrors)
	}
}
