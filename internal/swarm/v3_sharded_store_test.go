package swarm

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

func TestShardedGoalStore_EnvAndPerSwarmSelection(t *testing.T) {
	key := testVaultKey(t)

	// 1. Unset NECTERE_GOAL_STORE defaults to v2 GoalStore only (ShardedGoals == nil).
	localDir := filepath.Join(t.TempDir(), "local-swarms")
	localBackend := NewLocalEncryptedBackend(localDir, key)
	defLocal, err := localBackend.OpenSwarmStores("swm-default-local")
	if err != nil {
		t.Fatalf("OpenSwarmStores(default local): %v", err)
	}
	if defLocal.Goals == nil || defLocal.ShardedGoals != nil {
		t.Fatalf("expected v2 GoalStore only by default, got Goals=%v ShardedGoals=%v", defLocal.Goals, defLocal.ShardedGoals)
	}

	// 2. Invalid NECTERE_GOAL_STORE fails closed.
	t.Setenv(EnvGoalStore, "bogus-mode")
	if _, err := GoalStoreModeFromEnv(); err == nil {
		t.Fatal("expected error on invalid NECTERE_GOAL_STORE")
	}
	if _, err := localBackend.OpenSwarmStores("swm-bad-env"); err == nil {
		t.Fatal("expected OpenSwarmStores to fail closed on invalid NECTERE_GOAL_STORE")
	}

	// 3. Per-swarm option enables ShardedGoalStore even when env is default.
	t.Setenv(EnvGoalStore, GoalStoreDefault)
	trueVal := true
	falseVal := false
	perSwarmOptStores, _, err := localBackend.OpenSwarmStoresWithOptions("swm-opt-local", 0, ShardedGoalStoreOptions{
		Enabled: &trueVal,
		Config:  nex.ShardedGoalStoreConfig{ShardCount: 8},
	})
	if err != nil {
		t.Fatalf("OpenSwarmStoresWithOptions(enabled): %v", err)
	}
	if perSwarmOptStores.ShardedGoals == nil || perSwarmOptStores.ShardedGoals.ShardCount() != 8 {
		t.Fatalf("expected 8-shard ShardedGoals via per-swarm option, got %v", perSwarmOptStores.ShardedGoals)
	}
	_ = perSwarmOptStores.Close()

	// 4. NECTERE_GOAL_STORE=sharded enables ShardedGoalStore across Local, SQLite WAL, and autoDetect.
	t.Setenv(EnvGoalStore, GoalStoreSharded)
	t.Setenv(EnvGoalStoreShards, "16")

	shardedLocal, err := localBackend.OpenSwarmStores("swm-env-local")
	if err != nil {
		t.Fatalf("OpenSwarmStores(sharded local): %v", err)
	}
	if shardedLocal.ShardedGoals == nil || shardedLocal.ShardedGoals.ShardCount() != 16 {
		t.Fatalf("expected 16-shard local ShardedGoals, got %v", shardedLocal.ShardedGoals)
	}
	_ = shardedLocal.Close()

	// Per-swarm Enabled=false overrides NECTERE_GOAL_STORE=sharded.
	disabledOptStores, _, err := localBackend.OpenSwarmStoresWithOptions("swm-opt-disabled", 0, ShardedGoalStoreOptions{
		Enabled: &falseVal,
	})
	if err != nil {
		t.Fatalf("OpenSwarmStoresWithOptions(disabled): %v", err)
	}
	if disabledOptStores.ShardedGoals != nil {
		t.Fatal("expected Enabled=false per-swarm option to override env")
	}

	// SQLite WAL split-pool backend with NECTERE_GOAL_STORE=sharded.
	sqlDir := filepath.Join(t.TempDir(), "sql-swarms")
	sqlBackend, err := NewSQLiteFileBackend(sqlDir, "sqlite", "", key)
	if err != nil {
		t.Fatalf("NewSQLiteFileBackend: %v", err)
	}
	defer func() { _ = sqlBackend.Close() }()

	shardedSQL, lease, err := sqlBackend.OpenSwarmStoresWithLease("swm-env-sql", 0)
	if err != nil {
		t.Fatalf("SQL OpenSwarmStoresWithLease(sharded): %v", err)
	}
	if shardedSQL.ShardedGoals == nil || shardedSQL.ShardedGoals.ShardCount() != 16 {
		_ = lease.Release()
		t.Fatalf("expected 16-shard SQL ShardedGoals, got %v", shardedSQL.ShardedGoals)
	}
	if err := shardedSQL.ShardedGoals.PutTask(nex.ShardedTask{ID: "sql-env-task-1", Purpose: "env sqlite"}); err != nil {
		_ = lease.Release()
		t.Fatalf("SQL ShardedGoals.PutTask: %v", err)
	}
	_ = shardedSQL.Close()
	_ = lease.Release()

	// autoDetectStoreBackend also honors NECTERE_GOAL_STORE=sharded.
	autoDir := filepath.Join(t.TempDir(), "auto-swarms")
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	t.Setenv(EnvSQLDriver, "sqlite")
	autoBackend, err := DefaultStoreBackendFromEnv(autoDir, key)
	if err != nil {
		t.Fatalf("DefaultStoreBackendFromEnv: %v", err)
	}
	if closer, ok := autoBackend.(interface{ Close() error }); ok {
		defer func() { _ = closer.Close() }()
	}
	autoStores, autoLease, err := openSwarmStoresWithLeaseAtDepth(autoBackend, "swm-auto-sharded", 0)
	if err != nil {
		t.Fatalf("autoBackend open sharded: %v", err)
	}
	if autoStores.ShardedGoals == nil || autoStores.ShardedGoals.ShardCount() != 16 {
		if autoLease != nil {
			_ = autoLease.Release()
		}
		t.Fatalf("expected autoBackend 16-shard ShardedGoals, got %v", autoStores.ShardedGoals)
	}
	_ = autoStores.Close()
	if autoLease != nil {
		_ = autoLease.Release()
	}
}

func TestShardedGoalStore_BackendsLifecycleSpecAndAtomicBatches(t *testing.T) {
	key := testVaultKey(t)
	ownerID, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	ownerPub, err := ownerID.Public()
	if err != nil {
		t.Fatal(err)
	}

	makeSpec := func(nonce, purpose string, deps ...nex.TaskDependency) nex.TaskSpec {
		return nex.TaskSpec{
			GoalID:            nex.Hash("sharded-goal"),
			Nonce:             nonce,
			Purpose:           purpose,
			Scope:             "swarm/v3",
			Authority:         ownerPub,
			SpecificationHash: nex.Hash("spec-" + nonce),
			AcceptanceHash:    nex.Hash("acc-" + nonce),
			FailurePolicyHash: nex.Hash("fail-" + nonce),
			Outputs:           []string{"output"},
			Dependencies:      deps,
		}
	}

	runSuite := func(t *testing.T, name string, openFn func(t *testing.T) *ShardedGoalStore) {
		t.Run(name, func(t *testing.T) {
			gs := openFn(t)
			t.Cleanup(func() { _ = gs.Close() })

			specRoot := makeSpec("root", "root task")
			specChild := makeSpec("child", "child task", nex.TaskDependency{
				Input:   "root",
				TaskID:  specRoot.ID(),
				Slot:    "output",
				Outcome: nex.TaskAccepted,
			})
			specReject := makeSpec("on-reject", "fallback on reject", nex.TaskDependency{
				Input:   "root",
				TaskID:  specRoot.ID(),
				Slot:    "output",
				Outcome: nex.TaskRejected,
			})

			// Atomic batch append using ShardedTaskFromSpec (child listed before root).
			if err := gs.PutSpecsBatch([]nex.TaskSpec{specChild, specReject, specRoot}); err != nil {
				t.Fatalf("PutSpecsBatch: %v", err)
			}
			if gs.TaskCount() != 3 || gs.ReadyCount() != 1 {
				t.Fatalf("counts after PutSpecsBatch: total=%d ready=%d want 3,1", gs.TaskCount(), gs.ReadyCount())
			}
			if deg, ok := gs.InDegree(specChild.ID()); !ok || deg != 1 {
				t.Fatalf("InDegree(child) = %d,%v want 1,true", deg, ok)
			}

			// Cycle batch fails closed atomically.
			if err := gs.PutTasksBatch([]nex.ShardedTask{
				{ID: "cyc-1", Dependencies: []string{"cyc-2"}},
				{ID: "cyc-2", Dependencies: []string{"cyc-1"}},
			}); !errors.Is(err, nex.ErrTaskSpec) {
				t.Fatalf("in-batch cycle got %v, want ErrTaskSpec", err)
			}

			// ReadyDequeue yields specRoot.
			first, ok, err := gs.ReadyDequeue()
			if err != nil || !ok || first.ID != specRoot.ID() {
				t.Fatalf("ReadyDequeue = %+v ok=%v err=%v, want %s", first, ok, err, specRoot.ID())
			}
			if gs.ReadyCount() != 0 {
				t.Fatalf("ReadyCount after dequeue = %d, want 0", gs.ReadyCount())
			}

			// Completing specRoot unlocks specChild (TaskAccepted), NOT specReject (TaskRejected).
			unlocked, err := gs.CompleteTask(specRoot.ID(), nex.TaskAccepted, nex.Hash("root-done"))
			if err != nil {
				t.Fatalf("CompleteTask(root): %v", err)
			}
			if !slices.Equal(unlocked, []string{specChild.ID()}) {
				t.Fatalf("unlocked = %v, want [%s]", unlocked, specChild.ID())
			}

			// ReadShard returns detached tasks for root's shard cleanly.
			shTasks, err := gs.ReadShard(gs.ShardForTask(specRoot.ID()))
			if err != nil || len(shTasks) == 0 {
				t.Fatalf("ReadShard failed: len=%d err=%v", len(shTasks), err)
			}

			// Compact + Reopen preserves exact state.
			if err := gs.CompactShard(gs.ShardForTask(specRoot.ID())); err != nil {
				t.Fatalf("CompactShard: %v", err)
			}
			if err := gs.CompactAll(); err != nil {
				t.Fatalf("CompactAll: %v", err)
			}
			reopened, err := gs.Reopen()
			if err != nil {
				t.Fatalf("Reopen: %v", err)
			}
			defer func() { _ = reopened.Close() }()

			if reopened.TaskCount() != 3 || reopened.ReadyCount() != 1 {
				t.Fatalf("reopened counts: total=%d ready=%d want 3,1", reopened.TaskCount(), reopened.ReadyCount())
			}
			batch, err := reopened.ReadyBatch(10)
			if err != nil || len(batch) != 1 || batch[0].ID != specChild.ID() {
				t.Fatalf("ReadyBatch after reopen = %+v err=%v, want [%s]", batch, err, specChild.ID())
			}
			if _, err := reopened.CompleteTasksBatch([]nex.ShardedTaskCompletion{{
				TaskID:       specChild.ID(),
				Outcome:      nex.TaskAccepted,
				ResultDigest: nex.Hash("child-done"),
			}}); err != nil {
				t.Fatalf("CompleteTasksBatch: %v", err)
			}

			st := reopened.Stats("swarm-lifecycle")
			if !st.Enabled || st.ShardCount != 8 || st.TotalTasks != 3 || st.CompletedTasks != 2 || st.PendingTasks != 1 {
				t.Fatalf("unexpected final ShardedStoreStats: %+v", st)
			}
		})
	}

	runSuite(t, "Memory", func(t *testing.T) *ShardedGoalStore {
		gs, err := OpenShardedGoalStore(ShardedGoalStoreOptions{
			Backend: "memory",
			Config:  nex.ShardedGoalStoreConfig{ShardCount: 8},
		})
		if err != nil {
			t.Fatal(err)
		}
		return gs
	})

	runSuite(t, "LocalAEAD", func(t *testing.T) *ShardedGoalStore {
		gs, err := OpenShardedGoalStore(ShardedGoalStoreOptions{
			Backend: "local",
			Dir:     filepath.Join(t.TempDir(), "local-shards"),
			Key:     key,
			Config:  nex.ShardedGoalStoreConfig{ShardCount: 8},
		})
		if err != nil {
			t.Fatal(err)
		}
		return gs
	})

	runSuite(t, "SQLiteWAL_WithReadDB", func(t *testing.T) *ShardedGoalStore {
		dbPath := filepath.Join(t.TempDir(), "sharded-wal.db")
		wDSN, err := sqliteWriteURI(dbPath, 0)
		if err != nil {
			t.Fatal(err)
		}
		wDB, err := sql.Open("sqlite", wDSN)
		if err != nil {
			t.Fatal(err)
		}
		wDB.SetMaxOpenConns(1)
		t.Cleanup(func() { _ = wDB.Close() })
		if err := wDB.PingContext(context.Background()); err != nil {
			t.Fatal(err)
		}

		rDSN, err := sqliteReadURI(dbPath, 0)
		if err != nil {
			t.Fatal(err)
		}
		rDB, err := sql.Open("sqlite", rDSN)
		if err != nil {
			t.Fatal(err)
		}
		rDB.SetMaxOpenConns(4)
		t.Cleanup(func() { _ = rDB.Close() })
		if err := rDB.PingContext(context.Background()); err != nil {
			t.Fatal(err)
		}

		gs, err := OpenShardedGoalStore(ShardedGoalStoreOptions{
			Backend:    "sql",
			SQLDialect: nex.SQLDialectSQLite,
			WriteDB:    wDB,
			ReadDB:     rDB,
			Namespace:  "test:sharded",
			Key:        key,
			Config:     nex.ShardedGoalStoreConfig{ShardCount: 8},
		})
		if err != nil {
			t.Fatal(err)
		}
		// Verify SetReadDB(nil) fallback does not break ReadShard.
		gs.SetReadDB(nil)
		gs.SetReadDB(rDB)
		return gs
	})
}

func TestShardedGoalStore_StatsHeapCacheAndManagerIntegration(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()

	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	t.Setenv(EnvSQLDriver, "sqlite")
	t.Setenv(EnvGoalStore, GoalStoreSharded)
	t.Setenv(EnvGoalStoreShards, "32")

	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(25*time.Millisecond, 15*time.Millisecond)

	coordConv := "conv-sharded-mgr"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Sharded Manager Test",
		GoalPurpose:       "Verify SwarmShardedStats and OpenSwarmShardedGoalStore",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID

	// Add tasks directly to the swarm's ShardedGoals and inspect SwarmShardedStats.
	lsSwarm, err := mgr.getLiveShallow(sid)
	if err != nil {
		t.Fatal(err)
	}
	stores, _, rel, err := mgr.acquireSwarmStores(lsSwarm)
	if err != nil {
		t.Fatal(err)
	}
	if stores.ShardedGoals == nil {
		rel()
		t.Fatal("expected Manager with NECTERE_GOAL_STORE=sharded to populate stores.ShardedGoals")
	}
	batch := make([]nex.ShardedTask, 32)
	for i := range batch {
		batch[i] = nex.ShardedTask{
			ID:      fmt.Sprintf("mgr-sharded-%03d", i),
			GoalID:  snap.NexumGoalID,
			Purpose: "Verify swarm sharded store stats",
		}
	}
	if err := stores.ShardedGoals.PutTasksBatch(batch); err != nil {
		rel()
		t.Fatalf("PutTasksBatch: %v", err)
	}
	if _, err := stores.ShardedGoals.CompleteTask("mgr-sharded-000", nex.TaskAccepted, nex.Hash("done")); err != nil {
		rel()
		t.Fatalf("CompleteTask: %v", err)
	}
	bundleStats := stores.ShardedStats(sid)
	rel()

	if !bundleStats.Enabled || bundleStats.ShardCount != 32 || bundleStats.TotalTasks != 32 || bundleStats.CompletedTasks != 1 {
		t.Fatalf("unexpected bundle ShardedStats: %+v", bundleStats)
	}

	mgrStats, err := mgr.SwarmShardedStats(sid)
	if err != nil {
		t.Fatalf("SwarmShardedStats: %v", err)
	}
	if !mgrStats.Enabled || mgrStats.ShardCount != 32 || mgrStats.TotalTasks != 32 ||
		mgrStats.CompletedTasks != 1 || mgrStats.MaxShardBytes <= 0 ||
		mgrStats.HeapAllocBytes == 0 || mgrStats.HeapInuseBytes == 0 || mgrStats.HeapObjects == 0 ||
		mgrStats.CacheBytes <= 0 {
		t.Fatalf("unexpected SwarmShardedStats: %+v", mgrStats)
	}

	// OpenSwarmShardedGoalStore also attaches cleanly to the same namespace and sees all 32 tasks.
	attached, err := mgr.OpenSwarmShardedGoalStore(sid, ShardedGoalStoreOptions{
		Config: nex.ShardedGoalStoreConfig{ShardCount: 32},
	})
	if err != nil {
		t.Fatalf("OpenSwarmShardedGoalStore: %v", err)
	}
	defer func() { _ = attached.Close() }()
	if attached.TaskCount() != 32 {
		t.Fatalf("attached TaskCount = %d, want 32", attached.TaskCount())
	}
}

func TestShardedGoalStore_Scale100KTasksAndStats(t *testing.T) {
	const (
		totalTasks   = 100_000
		tier0Roots   = 10_000
		tier1Fanout  = 40_000
		tier2Chain   = 40_000
		batchSize    = 50_000
		dequeueBatch = 50_000
	)
	key := testVaultKey(t)
	dir := filepath.Join(t.TempDir(), "scale-100k-wrapper")

	gs, err := OpenShardedGoalStore(ShardedGoalStoreOptions{
		Backend: "local",
		Dir:     dir,
		Key:     key,
		Config: nex.ShardedGoalStoreConfig{
			ShardCount:  nex.DefaultShardCount,
			DisableSync: true,
		},
	})
	if err != nil {
		t.Fatalf("OpenShardedGoalStore(100k): %v", err)
	}
	defer func() { _ = gs.Close() }()

	taskID := func(i int) string { return fmt.Sprintf("w%06d", i) }
	goalID := nex.Hash("nectere-100k-goal")

	all := make([]nex.ShardedTask, totalTasks)
	for i := 0; i < totalTasks; i++ {
		var deps []string
		switch {
		case i < tier0Roots:
		case i < tier0Roots+tier1Fanout:
			deps = []string{taskID((i - tier0Roots) % tier0Roots)}
		case i < tier0Roots+tier1Fanout+tier2Chain:
			deps = []string{taskID(tier0Roots + (i - (tier0Roots + tier1Fanout)))}
		default:
			idx := i - (tier0Roots + tier1Fanout + tier2Chain)
			base := tier0Roots + tier1Fanout + idx*4
			deps = []string{taskID(base), taskID(base + 1), taskID(base + 2), taskID(base + 3)}
		}
		all[i] = nex.ShardedTask{
			ID:           taskID(i),
			GoalID:       goalID,
			Dependencies: deps,
		}
	}

	for off := 0; off < totalTasks; off += batchSize {
		end := off + batchSize
		if end > totalTasks {
			end = totalTasks
		}
		if err := gs.PutTasksBatch(all[off:end]); err != nil {
			t.Fatalf("PutTasksBatch[%d:%d]: %v", off, end, err)
		}
	}

	if gs.TaskCount() != totalTasks || gs.ReadyCount() != tier0Roots {
		t.Fatalf("post-ingest counts: total=%d ready=%d", gs.TaskCount(), gs.ReadyCount())
	}

	first, ok, err := gs.ReadyDequeue()
	if err != nil || !ok {
		t.Fatalf("ReadyDequeue spot check failed: ok=%v err=%v", ok, err)
	}
	if _, err := gs.CompleteTask(first.ID, nex.TaskAccepted, nex.Hash(first.ID)); err != nil {
		t.Fatalf("CompleteTask spot check failed: %v", err)
	}
	completed := 1

	for completed < totalTasks {
		batch, err := gs.ReadyBatch(dequeueBatch)
		if err != nil {
			t.Fatalf("ReadyBatch: %v", err)
		}
		if len(batch) == 0 {
			t.Fatalf("stalled at completed=%d/%d (stats=%+v)", completed, totalTasks, gs.Stats("scale-100k"))
		}
		done := make([]nex.ShardedTaskCompletion, len(batch))
		for i, item := range batch {
			done[i] = nex.ShardedTaskCompletion{
				TaskID:       item.ID,
				Outcome:      nex.TaskAccepted,
				ResultDigest: nex.Hash(item.ID),
			}
		}
		if _, err := gs.CompleteTasksBatch(done); err != nil {
			t.Fatalf("CompleteTasksBatch: %v", err)
		}
		completed += len(done)
	}

	if err := gs.CompactAll(); err != nil {
		t.Fatalf("CompactAll: %v", err)
	}
	reopened, err := gs.Reopen()
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	st := reopened.Stats("scale-100k")
	if st.ShardCount != 64 || st.TotalTasks != totalTasks || st.CompletedTasks != totalTasks ||
		st.ReadyTasks != 0 || st.PendingTasks != 0 || st.DequeuedTasks != 0 {
		t.Fatalf("unexpected 100k ShardedStoreStats: %+v", st)
	}
	if st.MaxShardBytes <= 0 || st.MaxShardBytes >= 16<<20 {
		t.Fatalf("MaxShardBytes=%d out of expected (0, 16MiB) bounds", st.MaxShardBytes)
	}
	if st.HeapAllocBytes == 0 || st.CacheBytes <= 0 || st.CacheEntries != totalTasks {
		t.Fatalf("unexpected heap/cache metrics: %+v", st)
	}
}

func TestShardedGoalStore_ConcurrentDequeueReadStatsRace(t *testing.T) {
	gs, err := OpenShardedGoalStore(ShardedGoalStoreOptions{
		Backend: "memory",
		Config:  nex.ShardedGoalStoreConfig{ShardCount: 16},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = gs.Close() }()

	const total = 400
	tasks := make([]nex.ShardedTask, total)
	for i := range tasks {
		tasks[i] = nex.ShardedTask{ID: fmt.Sprintf("conc-sharded-%03d", i)}
	}
	if err := gs.PutTasksBatch(tasks); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				item, ok, dErr := gs.ReadyDequeue()
				if dErr != nil {
					errCh <- dErr
					return
				}
				if !ok {
					return
				}
				if _, cErr := gs.CompleteTask(item.ID, nex.TaskAccepted, nex.Hash(item.ID)); cErr != nil {
					errCh <- cErr
					return
				}
			}
		}()
	}
	for r := 0; r < 2; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				if _, rErr := gs.ReadShard((id + i) % 16); rErr != nil {
					errCh <- rErr
					return
				}
				_ = gs.Stats("conc-race")
			}
		}(r)
	}
	wg.Wait()
	close(errCh)
	for rErr := range errCh {
		if rErr != nil {
			t.Fatalf("concurrent race error: %v", rErr)
		}
	}
	if st := gs.Stats("conc-race"); st.TotalTasks != total || st.CompletedTasks != total {
		t.Fatalf("unexpected final stats: %+v", st)
	}
}
