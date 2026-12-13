package backend

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	_ "modernc.org/sqlite"
)

func TestRegistryLeaseLifetimeSharedPoolAndConcurrentReopen(t *testing.T) {
	t.Setenv(EnvSQLiteLayout, SQLiteLayoutPerTree)
	b, err := NewSQLiteFileBackend(t.TempDir(), "sqlite", "", make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if err := b.BindSwarmDBOwner("child", "root"); err != nil {
		t.Fatal(err)
	}
	registry := NewRegistry(b, RegistryOptions{})
	defer registry.Close()
	root, err := registry.Register(ResidencyDescriptor{SwarmID: "root"}, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	child, err := registry.Register(ResidencyDescriptor{SwarmID: "child", Depth: 1}, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, rootLease, releaseRoot, err := root.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	stores, childLease, releaseChild, err := child.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	if rootLease.PoolID() != childLease.PoolID() {
		t.Fatal("tree did not share pool")
	}
	_, sqlBytes, total := registry.DaemonCacheStats()
	if sqlBytes <= 0 || total < sqlBytes {
		t.Fatalf("missing pool cache: %d %d", sqlBytes, total)
	}
	if err := child.MarkClosing(); err != nil {
		t.Fatal(err)
	}
	if state := child.Snapshot(); !state.Resident || !state.Closing || state.Borrowers != 1 {
		t.Fatalf("borrower lost: %+v", state)
	}
	if _, err := stores.Goals.Stats(), childLease.ReadDB().Ping(); err != nil {
		t.Fatal(err)
	}
	releaseChild()
	releaseChild()
	if state := child.Snapshot(); state.Resident || state.Borrowers != 0 {
		t.Fatalf("release leaked residency: %+v", state)
	}
	if err := rootLease.ReadDB().PingContext(context.Background()); err != nil {
		t.Fatalf("child close killed root lease: %v", err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 12 {
				_, lease, release, err := child.Acquire()
				if err != nil {
					errs <- err
					return
				}
				if err := lease.ReadDB().Ping(); err != nil {
					errs <- err
					release()
					return
				}
				_ = child.MarkClosing()
				release()
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if state := child.Snapshot(); state.Resident || state.Borrowers != 0 {
		t.Fatalf("concurrent close leaked: %+v", state)
	}
	if err := registry.Close(); err != nil {
		t.Fatal(err)
	}
	if err := rootLease.ReadDB().Ping(); err != nil {
		t.Fatalf("close killed existing borrower: %v", err)
	}
	if _, _, _, err := root.Acquire(); !errors.Is(err, ErrRegistryClosed) {
		t.Fatalf("closed registry admitted borrower: %v", err)
	}
	releaseRoot()
}

func TestRegistryDescriptorAndShardedReopen(t *testing.T) {
	b := NewLocalEncryptedBackend(t.TempDir(), make([]byte, 32))
	r := NewRegistry(b, RegistryOptions{})
	defer r.Close()
	enabled := true
	desc := ResidencyDescriptor{SwarmID: "sharded", Depth: 2, Options: ShardedGoalStoreOptions{Mode: GoalStoreSharded, Enabled: &enabled}}
	var activity atomic.Int64
	entry, err := r.Register(desc, true, &activity)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Register(ResidencyDescriptor{SwarmID: "sharded", Depth: 3}, true, &activity); err == nil {
		t.Fatal("changed descriptor admitted")
	}
	enabled = false // registration owns options, not caller memory
	for range 2 {
		stores, _, release, err := entry.Acquire()
		if err != nil {
			t.Fatal(err)
		}
		if stores.ShardedGoals == nil {
			t.Fatalf("sharded mode lost on reopen: %T", stores.Goals)
		}
		release()
		if entry.Snapshot().Resident {
			t.Fatal("historical store remained resident")
		}
	}
}

func TestRegistryStandaloneConcurrentReopenAndSharedPoolRetention(t *testing.T) {
	t.Setenv(EnvSQLiteLayout, SQLiteLayoutPerTree)
	b, err := NewSQLiteFileBackend(t.TempDir(), "sqlite", "", make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if err := b.BindSwarmDBOwner("child", "root"); err != nil {
		t.Fatal(err)
	}
	registry := NewRegistry(b, RegistryOptions{})
	defer registry.Close()

	// 1. Shared-pool child retains root pool identity across MarkClosing + release + reopen.
	root, err := registry.Register(ResidencyDescriptor{SwarmID: "root"}, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	child, err := registry.Register(ResidencyDescriptor{SwarmID: "child", Depth: 1}, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, rootLease, releaseRoot, err := root.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	defer releaseRoot()
	_, childLease, releaseChild, err := child.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	if childLease.PoolID() != rootLease.PoolID() {
		t.Fatal("initial child acquire did not share root pool")
	}
	if err := child.MarkClosing(); err != nil {
		t.Fatal(err)
	}
	releaseChild()
	// Second MarkClosing while detached must not retire root's live pool.
	if err := child.MarkClosing(); err != nil {
		t.Fatal(err)
	}
	if !b.HasOpenSwarmDB("root") {
		t.Fatal("detached child MarkClosing retired live root pool")
	}
	_, reopenedChildLease, releaseReopenedChild, err := child.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	if reopenedChildLease.PoolID() != rootLease.PoolID() {
		t.Fatal("reopened child lost shared root pool identity")
	}
	releaseReopenedChild()

	// 2. Standalone (unshared) residency concurrently closing and reopening its own SQLite file
	// must serialize physical pool teardown and reopen without SQLITE_BUSY.
	standalone, err := registry.Register(ResidencyDescriptor{SwarmID: "standalone"}, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 12 {
				_, lease, release, err := standalone.Acquire()
				if err != nil {
					errs <- err
					return
				}
				if err := lease.ReadDB().Ping(); err != nil {
					errs <- err
					release()
					return
				}
				_ = standalone.MarkClosing()
				release()
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if state := standalone.Snapshot(); state.Resident || state.Borrowers != 0 {
		t.Fatalf("standalone concurrent close leaked: %+v", state)
	}
	if b.HasOpenSwarmDB("standalone") {
		t.Fatal("standalone pool remained open after all borrowers released")
	}
}
