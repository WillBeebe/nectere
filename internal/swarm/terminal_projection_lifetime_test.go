package swarm

import (
	"math"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
)

func terminalProjectionFixture(t *testing.T, b *SQLStoreBackend, registry *backend.Registry, id string) *liveSwarm {
	t.Helper()
	residency, err := registry.Register(backend.ResidencyDescriptor{SwarmID: id}, true, nil)
	noErr(t, err, "register terminal projection")
	store := newSQLStateStore(b, id, 0)
	noErr(t, store.BindResidency(residency), "bind projection residency")
	ls := &liveSwarm{swarmID: id, residency: residency, stateStore: store, sqlState: store}
	ls.aggregate.Restore(&SwarmSnapshot{SwarmID: id, Title: "terminal projection", Status: SwarmStatusCompleted})
	ls.dirtySet.MarkAll()
	ls.dirty.Store(true)
	return ls
}

func TestTerminalProjectionFlushReleasesReopenedPool(t *testing.T) {
	for _, fail := range []bool{false, true} {
		name := "success"
		if fail {
			name = "transaction_error"
		}
		t.Run(name, func(t *testing.T) {
			b, err := NewSQLiteFileBackend(t.TempDir(), "sqlite", "", make([]byte, 32))
			noErr(t, err, "open backend")
			defer b.Close()
			registry := backend.NewRegistry(b, backend.RegistryOptions{})
			defer registry.Close()
			ls := terminalProjectionFixture(t, b, registry, "root")
			if fail {
				// JSON encoding fails after the transaction has upserted metadata.
				// The write must roll back, retain its dirty marker, and release pools.
				ls.aggregate.RestoreTasks(map[string]*TaskRecord{"bad": {Name: "bad", Reviews: []ReviewRecord{{ReviewScore: math.NaN()}}}}, []string{"bad"})
			}
			ls.mu.Lock()
			err = ls.flushDirtyLocked()
			ls.mu.Unlock()
			if (err != nil) != fail {
				t.Fatalf("flush error = %v, want failure %v", err, fail)
			}
			wantEq(t, ls.dirty.Load(), fail, "dirty state after flush")
			wantEq(t, b.OpenHandleCount(), 0, "terminal projection pool after flush")
			if fail {
				ls.aggregate.RestoreTasks(nil, nil)
				ls.mu.Lock()
				err = ls.flushDirtyLocked()
				ls.mu.Unlock()
				noErr(t, err, "retry terminal projection")
				wantEq(t, b.OpenHandleCount(), 0, "terminal projection pool after retry")
			}
			stored, err := ls.stateStore.LoadSnapshot()
			noErr(t, err, "load terminal projection")
			noErr(t, ls.residency.ReleaseIdleDB(), "release read pool")
			wantEq(t, stored.Title, "terminal projection", "persisted title")
			wantEq(t, stored.Status, SwarmStatusCompleted, "persisted status")
			wantEq(t, b.OpenHandleCount(), 0, "terminal projection pool after read")
		})
	}
}

func TestTerminalProjectionFlushPreservesLiveTreeOwner(t *testing.T) {
	t.Setenv(EnvSQLiteLayout, SQLiteLayoutPerTree)
	b, err := NewSQLiteFileBackend(t.TempDir(), "sqlite", "", make([]byte, 32))
	noErr(t, err, "open backend")
	defer b.Close()
	noErr(t, b.BindSwarmDBOwner("child", "root"), "bind tree owner")
	registry := backend.NewRegistry(b, backend.RegistryOptions{})
	defer registry.Close()
	root, err := registry.Register(backend.ResidencyDescriptor{SwarmID: "root"}, false, nil)
	noErr(t, err, "register root")
	_, rootLease, releaseRoot, err := root.Acquire()
	noErr(t, err, "borrow live root")
	defer releaseRoot()
	child := terminalProjectionFixture(t, b, registry, "child")
	child.mu.Lock()
	err = child.flushDirtyLocked()
	child.mu.Unlock()
	noErr(t, err, "flush terminal child")
	wantEq(t, b.OpenHandleCount(), 1, "live root remains registered")
	noErr(t, rootLease.ReadDB().Ping(), "live root remains usable")
	// Idle child cleanup must neither retire the parent's lease nor permit a
	// second physical pool for the same tree while that lease is still live.
	noErr(t, child.residency.ReleaseIdleDB(), "release idle child")
	projectionLease, err := b.AcquireSwarmDB("child", 1)
	noErr(t, err, "borrow child projection")
	wantEq(t, projectionLease.PoolID(), rootLease.PoolID(), "tree pool identity")
	noErr(t, projectionLease.Release(), "release child projection")
	noErr(t, root.MarkClosing(), "finish root with known final borrower")
	noErr(t, rootLease.ReadDB().Ping(), "final borrower remains usable")
	releaseRoot()
	if _, ok := b.AcquireExistingSwarmDB("root"); ok {
		t.Fatal("final borrower release left the root pool available")
	}
	if err := rootLease.ReadDB().Ping(); err == nil {
		t.Fatal("final borrower release did not close the physical pool")
	}
}

func TestTerminalProjectionBoardAndDurableWritesReleasePool(t *testing.T) {
	b, err := NewSQLiteFileBackend(t.TempDir(), "sqlite", "", make([]byte, 32))
	noErr(t, err, "open backend")
	defer b.Close()
	registry := backend.NewRegistry(b, backend.RegistryOptions{})
	defer registry.Close()
	ls := terminalProjectionFixture(t, b, registry, "root")
	m := &Manager{swarms: map[string]*liveSwarm{"root": ls}}
	ls.mu.Lock()
	_, err = m.appendBoardLocked(ls, BoardEntry{Kind: "note", Author: "coordinator", Text: "terminal audit"})
	ls.mu.Unlock()
	noErr(t, err, "append terminal board entry")
	wantEq(t, b.OpenHandleCount(), 0, "terminal append pool")
	ls.mu.Lock()
	err = ls.persistDurableProjectionLocked()
	ls.mu.Unlock()
	noErr(t, err, "durable terminal projection")
	wantEq(t, b.OpenHandleCount(), 0, "terminal durable projection pool")
	for _, format := range []string{"compact", "digest"} {
		// Filtering bypasses the board cache and exercises both SQL query paths.
		page, err := m.ReadBoardWithOptions(ReadBoardOptions{SwarmID: "root", Author: "coordinator", Format: format})
		noErr(t, err, "read terminal board")
		wantEq(t, page.TotalMatching, 1, "terminal board entry count")
		wantEq(t, b.OpenHandleCount(), 0, "terminal board query pool")
	}
}

func TestProjectionLeaseRetirementPreservesBorrowersAndCaching(t *testing.T) {
	for _, mode := range []string{"standalone", "active", "terminal"} {
		t.Run(mode, func(t *testing.T) {
			b, err := NewSQLiteFileBackend(t.TempDir(), "sqlite", "", make([]byte, 32))
			noErr(t, err, "open backend")
			defer b.Close()
			store := newSQLStateStore(b, "root", 0)
			if mode != "standalone" {
				registry := backend.NewRegistry(b, backend.RegistryOptions{})
				defer registry.Close()
				residency, err := registry.Register(backend.ResidencyDescriptor{SwarmID: "root"}, mode == "terminal", nil)
				noErr(t, err, "register projection policy")
				noErr(t, store.BindResidency(residency), "bind projection policy")
			}
			first, err := store.AcquireLease()
			noErr(t, err, "acquire first projection borrower")
			last, err := store.AcquireLease()
			noErr(t, err, "acquire final projection borrower")
			wantEq(t, first.PoolID(), last.PoolID(), "shared projection pool")
			noErr(t, first.Release(), "release first borrower")
			noErr(t, first.Release(), "idempotent first release")
			wantEq(t, b.OpenHandleCount(), 1, "borrowed projection pool remains registered")
			noErr(t, last.ReadDB().Ping(), "final borrower remains usable")
			noErr(t, last.Release(), "release final projection borrower")
			if mode == "terminal" {
				wantEq(t, b.OpenHandleCount(), 0, "terminal final release retires pool")
				if err := last.ReadDB().Ping(); err == nil {
					t.Fatal("terminal final release did not close the physical pool")
				}
			} else {
				wantEq(t, b.OpenHandleCount(), 1, "active and standalone projection caching")
				noErr(t, last.ReadDB().Ping(), "cached pool remains open")
			}
		})
	}
}
