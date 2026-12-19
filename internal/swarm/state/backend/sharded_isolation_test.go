package backend

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
	_ "modernc.org/sqlite"
)

func testIsolationKey(t *testing.T) []byte {
	t.Helper()
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("rand key: %v", err)
	}
	return key
}

func TestShardedGoalStore_DedicatedSQLiteFileAndWritePool(t *testing.T) {
	key := testIsolationKey(t)
	baseDir := t.TempDir()

	b, err := NewSQLiteFileBackend(baseDir, "sqlite", "", key)
	if err != nil {
		t.Fatalf("NewSQLiteFileBackend: %v", err)
	}
	defer func() { _ = b.Close() }()

	// 1. Default mode (opt-in unset) does NOT open ShardedGoals or create sharded_goals.db.
	t.Setenv(EnvGoalStore, "")
	defStores, defLease, err := b.OpenSwarmStoresWithOptions("swm-default", 0, ShardedGoalStoreOptions{})
	if err != nil {
		t.Fatalf("OpenSwarmStoresWithOptions(default): %v", err)
	}
	if defStores.ShardedGoals != nil || defStores.ShardedLease() != nil {
		t.Fatalf("default mode should not open ShardedGoals: stores=%+v", defStores)
	}
	if b.OpenShardedHandleCount() != 0 {
		t.Fatalf("OpenShardedHandleCount = %d, want 0 in default mode", b.OpenShardedHandleCount())
	}
	if _, err := os.Stat(filepath.Join(baseDir, "swm-default", "sharded_goals.db")); !os.IsNotExist(err) {
		t.Fatalf("default mode must not create sharded_goals.db, stat err=%v", err)
	}
	_ = defStores.Close()
	_ = defLease.Release()

	// 2. Opt-in sharded mode isolates ShardedGoalStore onto its own sharded_goals.db file & pool.
	sid := "swm-isolated-sharded"
	stores, lease, err := b.OpenSwarmStoresWithOptions(sid, 0, ShardedGoalStoreOptions{
		Mode:   GoalStoreSharded,
		Config: nex.ShardedGoalStoreConfig{ShardCount: 16},
	})
	if err != nil {
		t.Fatalf("OpenSwarmStoresWithOptions(sharded): %v", err)
	}
	shLease := stores.ShardedLease()
	if stores.ShardedGoals == nil || shLease == nil {
		t.Fatalf("expected isolated ShardedGoals and shardedLease, got stores=%+v", stores)
	}
	if shLease.WriteDB() == nil || lease.WriteDB() == nil {
		t.Fatal("expected non-nil WriteDB on both leases")
	}
	if shLease.WriteDB() == lease.WriteDB() {
		t.Fatal("ShardedGoalStore must NOT share WriteDB with v2 GoalStore")
	}
	if shLease.ReadDB() == lease.ReadDB() {
		t.Fatal("ShardedGoalStore must NOT share ReadDB with v2 GoalStore")
	}
	if shLease.PoolID() == lease.PoolID() {
		t.Fatal("ShardedGoalStore must have a distinct PoolID from v2 GoalStore")
	}
	if got := filepath.Base(shLease.DBPath()); got != "sharded_goals.db" {
		t.Fatalf("shardedLease DBPath base = %q, want sharded_goals.db", got)
	}
	if got := shLease.WriteDB().Stats().MaxOpenConnections; got != 1 {
		t.Fatalf("sharded WriteDB MaxOpenConnections = %d, want 1", got)
	}
	if got := lease.WriteDB().Stats().MaxOpenConnections; got != 1 {
		t.Fatalf("v2 WriteDB MaxOpenConnections = %d, want 1", got)
	}
	if _, err := os.Stat(filepath.Join(baseDir, sid, "nexum.db")); err != nil {
		t.Fatalf("expected nexum.db: %v", err)
	}
	if _, err := os.Stat(filepath.Join(baseDir, sid, "sharded_goals.db")); err != nil {
		t.Fatalf("expected dedicated sharded_goals.db: %v", err)
	}
	if b.OpenShardedHandleCount() != 1 {
		t.Fatalf("OpenShardedHandleCount = %d, want 1", b.OpenShardedHandleCount())
	}

	// 3. Hammer v2 GoalStore (nexum.db) and ShardedGoalStore (sharded_goals.db) concurrently:
	// zero SQLITE_BUSY errors.
	ownerID, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	ownerPub, err := ownerID.Public()
	if err != nil {
		t.Fatal(err)
	}
	goalID, err := stores.Goals.Create(nex.GoalSpec{
		Nonce:                "isolated-goal",
		Purpose:              "concurrent v2 and sharded writes",
		ConstraintsHash:      nex.Hash("constraints"),
		CompletionPolicyHash: nex.Hash("complete"),
		Planners:             []nex.Public{ownerPub},
	})
	if err != nil {
		t.Fatalf("v2 Goals.Create: %v", err)
	}
	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	wg.Add(2)
	go func() {
		defer wg.Done()
		head := goalID
		for i := 0; i < 40; i++ {
			spec := nex.TaskSpec{
				GoalID:            goalID,
				Nonce:             fmt.Sprintf("v2-%03d", i),
				Purpose:           "v2 goal write",
				Scope:             "backend/v2",
				Authority:         ownerPub,
				SpecificationHash: nex.Hash(fmt.Sprintf("spec-%d", i)),
				AcceptanceHash:    nex.Hash("acc"),
				FailurePolicyHash: nex.Hash("fail"),
				Outputs:           []string{"output"},
			}
			rev := nex.PlanRevision{
				GoalID:    goalID,
				Head:      head,
				Planner:   ownerPub.ID(),
				RequestID: fmt.Sprintf("v2-req-%03d", i),
				Tasks:     []nex.TaskSpec{spec},
			}
			newHead, applyErr := stores.Goals.Apply(rev, nex.Sign(ownerID, nex.PlanSignatureDomain, rev))
			if applyErr != nil {
				errCh <- fmt.Errorf("v2 Goals.Apply(%d): %w", i, applyErr)
				return
			}
			head = newHead
		}
	}()
	go func() {
		defer wg.Done()
		for batchIdx := 0; batchIdx < 20; batchIdx++ {
			batch := make([]nex.ShardedTask, 10)
			for j := range batch {
				batch[j] = nex.ShardedTask{
					ID:      fmt.Sprintf("sharded-%02d-%02d", batchIdx, j),
					GoalID:  goalID,
					Purpose: "sharded goal write",
				}
			}
			if err := stores.ShardedGoals.PutTasksBatch(batch); err != nil {
				errCh <- fmt.Errorf("sharded PutTasksBatch(%d): %w", batchIdx, err)
				return
			}
		}
	}()
	wg.Wait()
	close(errCh)
	for wErr := range errCh {
		t.Fatalf("concurrent v2 + sharded SQLite error: %v", wErr)
	}

	// 4. Standalone OpenShardedGoalStore attaches to the exact same isolated sharded_goals.db.
	attached, attachedLease, err := b.OpenShardedGoalStore(sid, ShardedGoalStoreOptions{
		Config: nex.ShardedGoalStoreConfig{ShardCount: 16},
	})
	if err != nil {
		t.Fatalf("OpenShardedGoalStore: %v", err)
	}
	if attachedLease.PoolID() != shLease.PoolID() {
		t.Fatal("standalone OpenShardedGoalStore did not attach to the isolated sharded pool")
	}
	if attached.TaskCount() != 200 {
		t.Fatalf("attached TaskCount = %d, want 200", attached.TaskCount())
	}
	_ = attached.Close()
	_ = attachedLease.Release()

	// Closing stores retires the isolated sharded pool cleanly when no borrowers remain.
	if err := stores.Close(); err != nil {
		t.Fatalf("stores.Close: %v", err)
	}
	if err := lease.Release(); err != nil {
		t.Fatalf("lease.Release: %v", err)
	}
	if b.OpenShardedHandleCount() != 0 {
		t.Fatalf("OpenShardedHandleCount after close = %d, want 0", b.OpenShardedHandleCount())
	}
	_ = context.Background()
}

func TestShardedGoalStore_SharedDSNIsolatesSiblingSQLiteFile(t *testing.T) {
	key := testIsolationKey(t)
	dir := t.TempDir()
	sharedDSN := filepath.Join(dir, "shared.db")

	b, err := NewSQLiteFileBackend(dir, "sqlite", sharedDSN, key)
	if err != nil {
		t.Fatalf("NewSQLiteFileBackend(sharedDSN): %v", err)
	}
	defer func() { _ = b.Close() }()

	stores, lease, err := b.OpenSwarmStoresWithOptions("swm-shared-sharded", 0, ShardedGoalStoreOptions{
		Mode:   GoalStoreSharded,
		Config: nex.ShardedGoalStoreConfig{ShardCount: 8},
	})
	if err != nil {
		t.Fatalf("OpenSwarmStoresWithOptions(sharedDSN, sharded): %v", err)
	}
	shLease := stores.ShardedLease()
	if shLease == nil || shLease.WriteDB() == lease.WriteDB() {
		t.Fatalf("shared-DSN SQLite must isolate ShardedGoalStore onto sibling write pool")
	}
	if !strings.HasSuffix(shLease.DBPath(), "shared_sharded_goals.db") {
		t.Fatalf("shared sharded DBPath = %q, want *_sharded_goals.db", shLease.DBPath())
	}
	if err := stores.ShardedGoals.PutTask(nex.ShardedTask{ID: "shared-t1", Purpose: "sibling db"}); err != nil {
		t.Fatalf("PutTask: %v", err)
	}
	if _, err := os.Stat(shLease.DBPath()); err != nil {
		t.Fatalf("expected sibling sharded sqlite file %q: %v", shLease.DBPath(), err)
	}
	_ = stores.Close()
	_ = lease.Release()
}
