package swarm

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	statebackend "github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

func testVaultKey(t *testing.T) []byte {
	t.Helper()
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("rand vault key: %v", err)
	}
	return key
}

func queryPragmaString(t *testing.T, db *sql.DB, pragma string) string {
	t.Helper()
	var val string
	if err := db.QueryRow("PRAGMA " + pragma).Scan(&val); err != nil {
		t.Fatalf("PRAGMA %s: %v", pragma, err)
	}
	return val
}

func queryPragmaInt(t *testing.T, db *sql.DB, pragma string) int {
	t.Helper()
	var val int
	if err := db.QueryRow("PRAGMA " + pragma).Scan(&val); err != nil {
		t.Fatalf("PRAGMA %s: %v", pragma, err)
	}
	return val
}

func TestSQLiteWAL_SplitPoolsDepthTuningAndReadOnly(t *testing.T) {
	// Include URI-special characters (space, #, ?, %) in baseDir to verify file: URI escaping.
	baseDir := filepath.Join(t.TempDir(), "swarms #1?% space")
	key := testVaultKey(t)

	backend, err := NewSQLiteFileBackend(baseDir, "sqlite", "", key)
	if err != nil {
		t.Fatalf("NewSQLiteFileBackend: %v", err)
	}
	defer func() { _ = backend.Close() }()

	// 1. Root swarm (depth == 0): writeDB MaxOpenConns(1), readDB MaxOpenConns(SQLiteRootReadMaxOpenConns), cache_size(SQLiteRootCachePages).
	rootID := "swm-root-wal"
	rootStores, err := openSwarmStoresAtDepth(backend, rootID, 0)
	if err != nil {
		t.Fatalf("openSwarmStoresAtDepth(root, 0): %v", err)
	}
	if rootStores.Goals == nil || rootStores.Protocols == nil || rootStores.Coordination == nil || rootStores.Accords == nil {
		t.Fatalf("expected all 4 Nexum stores non-nil: %+v", rootStores)
	}

	rootLease, err := backend.AcquireSwarmDB(rootID, 0)
	if err != nil {
		t.Fatalf("AcquireSwarmDB(root): %v", err)
	}
	defer func() { _ = rootLease.Release() }()

	if rootLease.WriteDB() == nil || rootLease.ReadDB() == nil {
		t.Fatal("expected non-nil writeDB and readDB")
	}
	if rootLease.WriteDB() == rootLease.ReadDB() {
		t.Fatal("expected distinct writeDB and readDB pools for driver=sqlite")
	}
	if got := rootLease.WriteDB().Stats().MaxOpenConnections; got != 1 {
		t.Fatalf("root writeDB MaxOpenConnections=%d, want 1", got)
	}
	if got := rootLease.ReadDB().Stats().MaxOpenConnections; got != statebackend.SQLiteRootReadMaxOpenConns {
		t.Fatalf("root readDB MaxOpenConnections=%d, want %d", got, statebackend.SQLiteRootReadMaxOpenConns)
	}

	// Verify writeDB PRAGMAs.
	if got := queryPragmaString(t, rootLease.WriteDB(), "journal_mode"); got != "wal" {
		t.Fatalf("root writeDB journal_mode=%q, want wal", got)
	}
	if got := queryPragmaInt(t, rootLease.WriteDB(), "synchronous"); got != 1 {
		t.Fatalf("root writeDB synchronous=%d, want 1 (NORMAL)", got)
	}
	if got := queryPragmaInt(t, rootLease.WriteDB(), "busy_timeout"); got != 5000 {
		t.Fatalf("root writeDB busy_timeout=%d, want 5000", got)
	}
	if got := queryPragmaInt(t, rootLease.WriteDB(), "temp_store"); got != 2 {
		t.Fatalf("root writeDB temp_store=%d, want 2 (MEMORY)", got)
	}
	if got := queryPragmaInt(t, rootLease.WriteDB(), "cache_size"); got != statebackend.SQLiteRootCachePages {
		t.Fatalf("root writeDB cache_size=%d, want %d", got, statebackend.SQLiteRootCachePages)
	}

	// Verify readDB PRAGMAs (mode=ro + query_only=ON + cache_size=SQLiteRootCachePages).
	if got := queryPragmaInt(t, rootLease.ReadDB(), "busy_timeout"); got != 5000 {
		t.Fatalf("root readDB busy_timeout=%d, want 5000", got)
	}
	if got := queryPragmaInt(t, rootLease.ReadDB(), "temp_store"); got != 2 {
		t.Fatalf("root readDB temp_store=%d, want 2 (MEMORY)", got)
	}
	if got := queryPragmaInt(t, rootLease.ReadDB(), "cache_size"); got != statebackend.SQLiteRootCachePages {
		t.Fatalf("root readDB cache_size=%d, want %d", got, statebackend.SQLiteRootCachePages)
	}
	if got := queryPragmaInt(t, rootLease.ReadDB(), "query_only"); got != 1 {
		t.Fatalf("root readDB query_only=%d, want 1 (ON)", got)
	}
	// Verify readDB rejects writes (mode=ro & query_only=ON).
	if _, err := rootLease.ReadDB().Exec(`CREATE TABLE should_fail (id INTEGER)`); err == nil {
		t.Fatal("expected write statement on mode=ro readDB to fail")
	}

	// Verify DB file exists at the escaped path and is non-empty (Nexum initSQLSchema ran on writeDB).
	dbPath := filepath.Join(baseDir, rootID, "nexum.db")
	info, err := os.Stat(dbPath)
	if err != nil || info.Size() == 0 {
		t.Fatalf("expected non-empty nexum.db at %q, err=%v info=%v", dbPath, err, info)
	}

	// 2. Child swarm (depth > 0): writeDB MaxOpenConns(1), readDB MaxOpenConns(SQLiteChildReadMaxOpenConns), cache_size(SQLiteChildCachePages).
	childID := "swm-child-d2"
	if _, err := openSwarmStoresAtDepth(backend, childID, 2); err != nil {
		t.Fatalf("openSwarmStoresAtDepth(child, 2): %v", err)
	}
	childLease, err := backend.AcquireSwarmDB(childID, 2)
	if err != nil {
		t.Fatalf("AcquireSwarmDB(child): %v", err)
	}
	defer func() { _ = childLease.Release() }()

	if got := childLease.WriteDB().Stats().MaxOpenConnections; got != 1 {
		t.Fatalf("child writeDB MaxOpenConnections=%d, want 1", got)
	}
	if got := childLease.ReadDB().Stats().MaxOpenConnections; got != statebackend.SQLiteChildReadMaxOpenConns {
		t.Fatalf("child readDB MaxOpenConnections=%d, want %d", got, statebackend.SQLiteChildReadMaxOpenConns)
	}
	if got := queryPragmaInt(t, childLease.WriteDB(), "cache_size"); got != statebackend.SQLiteChildCachePages {
		t.Fatalf("child writeDB cache_size=%d, want %d", got, statebackend.SQLiteChildCachePages)
	}
	if got := queryPragmaInt(t, childLease.ReadDB(), "cache_size"); got != statebackend.SQLiteChildCachePages {
		t.Fatalf("child readDB cache_size=%d, want %d", got, statebackend.SQLiteChildCachePages)
	}
	if got := queryPragmaInt(t, childLease.ReadDB(), "query_only"); got != 1 {
		t.Fatalf("child readDB query_only=%d, want 1", got)
	}
	if _, err := childLease.ReadDB().Exec(`CREATE TABLE child_ro_fail (id INTEGER)`); err == nil {
		t.Fatal("expected write statement on child readDB to fail")
	}

	// Verify URI builders never include journal_mode or synchronous on readDB.
	rURI, err := sqliteReadURI(dbPath, 1)
	if err != nil {
		t.Fatalf("sqliteReadURI: %v", err)
	}
	for _, forbidden := range []string{"journal_mode", "synchronous"} {
		if containsSubstr(rURI, forbidden) {
			t.Fatalf("readDB URI %q must NOT contain %q", rURI, forbidden)
		}
	}
}

func containsSubstr(s, sub string) bool {
	return len(sub) == 0 || (len(s) >= len(sub) && indexOf(s, sub) >= 0)
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

func TestSQLiteWAL_DDLSchemaNoFederationCircuits(t *testing.T) {
	baseDir := t.TempDir()
	key := testVaultKey(t)
	backend, err := NewSQLiteFileBackend(baseDir, "sqlite", "", key)
	if err != nil {
		t.Fatalf("NewSQLiteFileBackend: %v", err)
	}
	defer func() { _ = backend.Close() }()

	lease, err := backend.AcquireSwarmDB("swm-ddl", 0)
	if err != nil {
		t.Fatalf("AcquireSwarmDB: %v", err)
	}
	defer func() { _ = lease.Release() }()

	if err := lease.EnsureStateSchema(context.Background()); err != nil {
		t.Fatalf("EnsureStateSchema: %v", err)
	}

	// Inspect tables.
	rows, err := lease.ReadDB().Query(`SELECT name FROM sqlite_master WHERE type='table' ORDER BY name`)
	if err != nil {
		t.Fatalf("query sqlite_master tables: %v", err)
	}
	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		tables = append(tables, name)
	}
	_ = rows.Close()

	wantTables := []string{
		"blackboard_entries",
		"board_entries",
		"swarm_accords",
		"swarm_members",
		"swarm_meta",
		"swarm_tasks",
	}
	for _, wt := range wantTables {
		if !slices.Contains(tables, wt) {
			t.Fatalf("missing required table %q; got %v", wt, tables)
		}
	}
	if slices.Contains(tables, "federation_circuits") {
		t.Fatalf("per-swarm nexum.db must NOT contain federation_circuits table; got %v", tables)
	}

	// Inspect required indexes.
	idxRows, err := lease.ReadDB().Query(`SELECT name FROM sqlite_master WHERE type='index' AND name NOT LIKE 'sqlite_%' ORDER BY name`)
	if err != nil {
		t.Fatalf("query sqlite_master indexes: %v", err)
	}
	var indexes []string
	for idxRows.Next() {
		var name string
		if err := idxRows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		indexes = append(indexes, name)
	}
	_ = idxRows.Close()

	wantIndexes := []string{
		"idx_bb_domain_kind",
		"idx_board_channel",
		"idx_board_kind",
		"idx_board_task",
	}
	for _, wi := range wantIndexes {
		if !slices.Contains(indexes, wi) {
			t.Fatalf("missing required index %q; got %v", wi, indexes)
		}
	}
}

func TestSQLiteWAL_RefCountedCloseReopenAndSharedDBGuard(t *testing.T) {
	baseDir := t.TempDir()
	key := testVaultKey(t)
	backend, err := NewSQLiteFileBackend(baseDir, "sqlite", "", key)
	if err != nil {
		t.Fatalf("NewSQLiteFileBackend: %v", err)
	}
	defer func() { _ = backend.Close() }()

	sid := "swm-refcount"
	stateStore := newSQLStateStore(backend, sid, 1)
	now := time.Now().UTC().Truncate(time.Millisecond)
	snap := &SwarmSnapshot{
		SwarmID:     sid,
		Title:       "RefCount Test",
		GoalPurpose: "Verify ref-counted close and lazy reopen",
		Status:      SwarmStatusActive,
		BoardSeq:    1,
		Members: map[string]*MemberRecord{
			"coord": {Name: "coord", Role: RoleCoordinator, ConversationID: "c-coord", State: MemberStateWorking},
		},
		Tasks:     map[string]*TaskRecord{},
		Accords:   map[string]*AccordRecord{},
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := stateStore.SaveSnapshot(snap); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	// Acquire 2 overlapping leases.
	l1, err := backend.AcquireSwarmDB(sid, 1)
	if err != nil {
		t.Fatalf("AcquireSwarmDB l1: %v", err)
	}
	l2, ok := backend.AcquireExistingSwarmDB(sid)
	if !ok || l2 == nil {
		t.Fatal("AcquireExistingSwarmDB expected active handle")
	}

	// Mark closing while inFlight == 2: must detach from map without closing active DBs!
	if err := backend.CloseSwarmDB(sid); err != nil {
		t.Fatalf("CloseSwarmDB(inFlight=2): %v", err)
	}
	if backend.HasOpenSwarmDB(sid) {
		t.Fatal("expected HasOpenSwarmDB=false once CloseSwarmDB detached handle")
	}
	if err := l1.WriteDB().Ping(); err != nil {
		t.Fatalf("writeDB closed prematurely while inFlight=2: %v", err)
	}
	if err := l1.ReadDB().Ping(); err != nil {
		t.Fatalf("readDB closed prematurely while inFlight=2: %v", err)
	}

	// Release l1 -> inFlight == 1: handles must STILL remain open!
	if err := l1.Release(); err != nil {
		t.Fatalf("l1.Release: %v", err)
	}
	if err := l2.WriteDB().Ping(); err != nil {
		t.Fatalf("writeDB closed prematurely while inFlight=1: %v", err)
	}
	if err := l2.ReadDB().Ping(); err != nil {
		t.Fatalf("readDB closed prematurely while inFlight=1: %v", err)
	}

	// Capture raw handles before releasing final lease to verify actual closure at inFlight==0.
	rawW, rawR := l2.WriteDB(), l2.ReadDB()
	if err := l2.Release(); err != nil {
		t.Fatalf("l2.Release: %v", err)
	}
	// Second release must be an idempotent no-op.
	if err := l2.Release(); err != nil {
		t.Fatalf("second l2.Release: %v", err)
	}
	if err := rawW.Ping(); err == nil {
		t.Fatal("expected writeDB to be closed once inFlight reached 0")
	}
	if err := rawR.Ping(); err == nil {
		t.Fatal("expected readDB to be closed once inFlight reached 0")
	}

	// Lazy reopen via sqlStateStore (which caches NO raw *sql.DB) must succeed and read persisted state!
	reloaded, err := stateStore.LoadSnapshot()
	if err != nil {
		t.Fatalf("LoadSnapshot after close+reopen: %v", err)
	}
	if reloaded.Title != snap.Title || reloaded.Members["coord"] == nil {
		t.Fatalf("unexpected reloaded snapshot: %+v", reloaded)
	}

	// Concurrent stress test: readers/writers vs CloseSwarmDB under -race.
	var wg sync.WaitGroup
	errCh := make(chan error, 64)
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 15; i++ {
				if _, err := stateStore.LoadSnapshot(); err != nil {
					errCh <- fmt.Errorf("reader %d iter %d: %w", id, i, err)
					return
				}
			}
		}(g)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 10; i++ {
			if err := backend.CloseSwarmDB(sid); err != nil {
				errCh <- fmt.Errorf("closer iter %d: %w", i, err)
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent ref-counted close/reopen failed: %v", err)
	}

	// SharedDB guard: CloseSwarmDB must be a strict no-op when b.sharedDB != nil.
	sharedPath := filepath.Join(t.TempDir(), "shared.db")
	sharedBackend, err := NewSQLiteFileBackend(t.TempDir(), "sqlite", sharedPath, key)
	if err != nil {
		t.Fatalf("NewSQLiteFileBackend(sharedDSN): %v", err)
	}
	defer func() { _ = sharedBackend.Close() }()

	if err := sharedBackend.CloseSwarmDB("any-swarm-id"); err != nil {
		t.Fatalf("CloseSwarmDB on sharedDB: %v", err)
	}
	sLease, err := sharedBackend.AcquireSwarmDB("any-swarm-id", 0)
	if err != nil {
		t.Fatalf("AcquireSwarmDB after shared CloseSwarmDB: %v", err)
	}
	if err := sLease.WriteDB().Ping(); err != nil {
		t.Fatalf("sharedDB should remain open after CloseSwarmDB: %v", err)
	}
	_ = sLease.Release()
}

func TestSQLiteWAL_StateStoreDirtySetCursorBoardAndBlackboard(t *testing.T) {
	baseDir := t.TempDir()
	key := testVaultKey(t)
	backend, err := NewSQLiteFileBackend(baseDir, "sqlite", "", key)
	if err != nil {
		t.Fatalf("NewSQLiteFileBackend: %v", err)
	}
	defer func() { _ = backend.Close() }()

	sid := "swm-state-full"
	st := newSQLStateStore(backend, sid, 0)

	// Uninitialized DB returns os.ErrNotExist on LoadSnapshot and empty slices on ReadBoard/LoadBlackboard.
	if _, err := st.LoadSnapshot(); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected os.ErrNotExist on empty DB, got %v", err)
	}
	if entries, err := st.ReadBoard(0, 10); err != nil || len(entries) != 0 {
		t.Fatalf("expected empty ReadBoard on fresh DB, got len=%d err=%v", len(entries), err)
	}

	now := time.Now().UTC().Truncate(time.Millisecond)
	snap := &SwarmSnapshot{
		SwarmID:          sid,
		Title:            "SQL State Test",
		GoalPurpose:      "Row-level SQLite state, board pagination, blackboard",
		Status:           SwarmStatusActive,
		PermissionPolicy: "yolo",
		AutoSettle:       true,
		BoardSeq:         5,
		TaskOrder:        []string{"t1", "t2"},
		AccordOrder:      []string{"g1"},
		Members: map[string]*MemberRecord{
			"m1": {Name: "m1", Role: RoleWorker, ConversationID: "c1", State: MemberStateWorking, LastReadSeq: 1, LastSeenPromptSeq: 1},
			"m2": {Name: "m2", Role: RoleVerifier, ConversationID: "c2", State: MemberStateWaiting, LastReadSeq: 2, LastSeenPromptSeq: 2},
		},
		Tasks: map[string]*TaskRecord{
			"t1": {Name: "t1", Purpose: "Task 1", Status: TaskStatusActive, Assignee: "m1", Generation: 1},
			"t2": {Name: "t2", Purpose: "Task 2", Status: TaskStatusUnclaimed, Generation: 0},
		},
		Accords: map[string]*AccordRecord{
			"g1": {GateID: "g1", AccordID: "acc-1", Purpose: "Decide", Phase: nex.AccordPhaseOpen},
		},
		CreatedAt: now,
		UpdatedAt: now,
	}

	if err := st.SaveSnapshot(snap); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	// Verify dirty-set selectivity: mutate m1 and m2 in memory, but mark ONLY m2 and t2 dirty!
	snap.Members["m1"].State = MemberStateKilled // NOT marked dirty -> must NOT be persisted
	snap.Members["m2"].State = MemberStateWorking
	snap.Tasks["t2"].Status = TaskStatusAccepted
	snap.Tasks["t2"].Assignee = "m1"
	snap.Tasks["t2"].Generation = 2
	snap.BoardSeq = 10
	if err := st.SaveDirty(snap, SwarmDirtySet{
		Meta:    true,
		Members: map[string]struct{}{"m2": {}},
		Tasks:   map[string]struct{}{"t2": {}},
	}); err != nil {
		t.Fatalf("SaveDirty: %v", err)
	}

	loaded, err := st.LoadSnapshot()
	if err != nil {
		t.Fatalf("LoadSnapshot: %v", err)
	}
	if loaded.BoardSeq != 10 {
		t.Fatalf("BoardSeq=%d, want 10", loaded.BoardSeq)
	}
	if loaded.Members["m1"].State != MemberStateWorking {
		t.Fatalf("expected non-dirty m1 to keep original state=%q, got %q", MemberStateWorking, loaded.Members["m1"].State)
	}
	if loaded.Members["m2"].State != MemberStateWorking {
		t.Fatalf("expected dirty m2 updated to working, got %q", loaded.Members["m2"].State)
	}
	if loaded.Tasks["t2"].Status != TaskStatusAccepted || loaded.Tasks["t2"].Generation != 2 {
		t.Fatalf("expected dirty t2 updated, got %+v", loaded.Tasks["t2"])
	}

	// Verify cursor-only UPDATE does NOT rewrite member_json and overlays authoritative SQL columns on load.
	if err := st.UpdateMemberCursor(snap, "m1", 42, 40); err != nil {
		t.Fatalf("UpdateMemberCursor: %v", err)
	}
	lease, err := backend.AcquireSwarmDB(sid, 0)
	if err != nil {
		t.Fatal(err)
	}
	var sqlRead, sqlSeen int64
	var memRaw []byte
	if err := lease.ReadDB().QueryRow(
		`SELECT last_read_seq, last_seen_seq, member_json FROM swarm_members WHERE swarm_id = ? AND name = ?`,
		sid, "m1",
	).Scan(&sqlRead, &sqlSeen, &memRaw); err != nil {
		_ = lease.Release()
		t.Fatalf("query swarm_members cursor columns: %v", err)
	}
	_ = lease.Release()
	if sqlRead != 42 || sqlSeen != 40 {
		t.Fatalf("expected SQL cursor columns (42, 40), got (%d, %d)", sqlRead, sqlSeen)
	}
	if containsSubstr(string(memRaw), `"last_read_seq":42`) {
		t.Fatalf("cursor-only UPDATE should not rewrite member_json: %s", string(memRaw))
	}

	// CursorMembers inside SaveDirty must also execute cursor-only UPDATE.
	snap.Members["m2"].LastReadSeq = 55
	snap.Members["m2"].LastSeenPromptSeq = 54
	if err := st.SaveDirty(snap, SwarmDirtySet{CursorMembers: map[string]struct{}{"m2": {}}}); err != nil {
		t.Fatalf("SaveDirty(CursorMembers): %v", err)
	}

	loaded2, err := st.LoadSnapshot()
	if err != nil {
		t.Fatalf("LoadSnapshot after cursor bumps: %v", err)
	}
	if loaded2.Members["m1"].LastReadSeq != 42 || loaded2.Members["m1"].LastSeenPromptSeq != 40 {
		t.Fatalf("m1 cursors not overlaid from SQL: %+v", loaded2.Members["m1"])
	}
	if loaded2.Members["m2"].LastReadSeq != 55 || loaded2.Members["m2"].LastSeenPromptSeq != 54 {
		t.Fatalf("m2 cursors not overlaid from SQL: %+v", loaded2.Members["m2"])
	}

	// Verify DeletedTasks / DeletedAccords in SaveDirty.
	delete(snap.Accords, "g1")
	if err := st.SaveDirty(snap, SwarmDirtySet{DeletedAccords: map[string]struct{}{"g1": {}}}); err != nil {
		t.Fatalf("SaveDirty(DeletedAccords): %v", err)
	}
	loaded3, err := st.LoadSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if _, exists := loaded3.Accords["g1"]; exists {
		t.Fatal("expected g1 accord to be deleted")
	}

	// --- Board entries: Track-4 Meta columns + WHERE seq > ? LIMIT ? pagination ---
	for i := uint64(1); i <= 10; i++ {
		e := BoardEntry{
			Seq:       i,
			Kind:      BoardKindChat,
			Action:    "post",
			Author:    "m1",
			TaskName:  fmt.Sprintf("t%d", (i%2)+1),
			Text:      fmt.Sprintf("entry %d", i),
			Timestamp: now.Add(time.Duration(i) * time.Second),
		}
		if i%3 == 0 {
			e.Meta = map[string]string{
				"channel":   "contracts",
				"thread_id": "th-alpha",
				"intent":    "contract",
				"ttl_hops":  "2",
			}
		}
		if err := st.AppendBoard(e); err != nil {
			t.Fatalf("AppendBoard(%d): %v", i, err)
		}
	}

	// Inspect Track-4 indexed columns on seq=3.
	lease, err = backend.AcquireSwarmDB(sid, 0)
	if err != nil {
		t.Fatal(err)
	}
	var ch, th, intent string
	var ttl int
	if err := lease.ReadDB().QueryRow(
		`SELECT channel, thread_id, intent, ttl_hops FROM board_entries WHERE swarm_id = ? AND seq = 3`, sid,
	).Scan(&ch, &th, &intent, &ttl); err != nil {
		_ = lease.Release()
		t.Fatalf("query board_entries Track-4 cols: %v", err)
	}
	_ = lease.Release()
	if ch != "contracts" || th != "th-alpha" || intent != "contract" || ttl != 2 {
		t.Fatalf("unexpected board_entries Track-4 cols: ch=%q th=%q intent=%q ttl=%d", ch, th, intent, ttl)
	}

	page1, err := st.ReadBoard(0, 3)
	if err != nil || len(page1) != 3 || page1[0].Seq != 1 || page1[2].Seq != 3 {
		t.Fatalf("ReadBoard(0, 3) = %+v err=%v", page1, err)
	}
	page2, err := st.ReadBoard(3, 3)
	if err != nil || len(page2) != 3 || page2[0].Seq != 4 || page2[2].Seq != 6 {
		t.Fatalf("ReadBoard(3, 3) = %+v err=%v", page2, err)
	}
	page3, err := st.ReadBoard(6, 10)
	if err != nil || len(page3) != 4 || page3[0].Seq != 7 || page3[3].Seq != 10 {
		t.Fatalf("ReadBoard(6, 10) = %+v err=%v", page3, err)
	}
	chanEntries, err := st.QueryBoard(BoardPageQuery{Channel: "contracts", ThreadID: "th-alpha"})
	if err != nil || len(chanEntries) != 3 || chanEntries[0].Seq != 3 || chanEntries[2].Seq != 9 {
		t.Fatalf("QueryBoard(channel=contracts) = %+v err=%v", chanEntries, err)
	}
	tailEntries, err := st.QueryBoard(BoardPageQuery{Tail: true, Limit: 2})
	if err != nil || len(tailEntries) != 2 || tailEntries[0].Seq != 9 || tailEntries[1].Seq != 10 {
		t.Fatalf("QueryBoard(tail, 2) = %+v err=%v", tailEntries, err)
	}

	// --- Blackboard persistence + UNIQUE (swarm_id, id) + hash-chain reload ---
	bbStore, err := NewBlackboardStore(sid, st)
	if err != nil {
		t.Fatalf("NewBlackboardStore(sqlState): %v", err)
	}
	e1, err := bbStore.Put(BlackboardEntry{
		ID:     "bb-contract-1",
		Kind:   BlackboardKindContract,
		Domain: "storage",
		Files:  []string{"internal/swarm/store.go"},
		Title:  "Split WAL pools",
		Body:   "writeDB MaxOpenConns(1), readDB mode=ro",
		Author: "w-t2",
	})
	if err != nil {
		t.Fatalf("bbStore.Put e1: %v", err)
	}
	if _, err := bbStore.Put(BlackboardEntry{
		ID:           "bb-contract-2",
		Kind:         BlackboardKindContract,
		Domain:       "storage",
		Files:        []string{"internal/swarm/sql_state.go"},
		Title:        "Row-level state store",
		Body:         "Dirty-set upserts + cursor UPDATE",
		SupersedesID: e1.ID,
		Author:       "w-t2",
	}); err != nil {
		t.Fatalf("bbStore.Put e2: %v", err)
	}
	if _, err := bbStore.Put(BlackboardEntry{
		ID:     "bb-hazard-1",
		Kind:   BlackboardKindHazard,
		Domain: "concurrency",
		Files:  []string{"internal/swarm/engine.go"},
		Title:  "No nested tx on writeDB",
		Body:   "Never nest sqlStateStore tx around nex tx",
		Author: "w-t2",
	}); err != nil {
		t.Fatalf("bbStore.Put e3: %v", err)
	}
	if err := bbStore.VerifyChain(); err != nil {
		t.Fatalf("bbStore.VerifyChain: %v", err)
	}

	// Direct SQLite UNIQUE (swarm_id, id) enforcement even at a brand-new seq!
	dupEntry := e1
	dupEntry.Seq = 99
	dupErr := st.AppendBlackboard(sid, dupEntry)
	if !errors.Is(dupErr, ErrDuplicateBlackboardID) {
		t.Fatalf("expected ErrDuplicateBlackboardID on duplicate (swarm_id, id) at seq=99, got %v", dupErr)
	}

	// Indexed QueryBlackboard filtering (domain + kind + file prefix + limit).
	qRes, err := st.QueryBlackboard(sid, BlackboardQuery{
		Domain:     "storage",
		Kind:       BlackboardKindContract,
		FilePrefix: "internal/swarm/sql_state.go",
		Limit:      1,
	})
	if err != nil || len(qRes) != 1 || qRes[0].ID != "bb-contract-2" {
		t.Fatalf("QueryBlackboard filtered=%+v err=%v", qRes, err)
	}

	// Close DB, reopen BlackboardStore from SQLite, verify hash chain survives restart!
	if err := backend.CloseSwarmDB(sid); err != nil {
		t.Fatalf("CloseSwarmDB: %v", err)
	}
	bbReloaded, err := NewBlackboardStore(sid, st)
	if err != nil {
		t.Fatalf("NewBlackboardStore after close: %v", err)
	}
	if bbReloaded.Len() != 3 {
		t.Fatalf("expected 3 reloaded blackboard entries, got %d", bbReloaded.Len())
	}
	if err := bbReloaded.VerifyChain(); err != nil {
		t.Fatalf("reloaded VerifyChain: %v", err)
	}
}

func TestSQLiteWAL_FlatFileStateStoreAndPostgresGuard(t *testing.T) {
	dir := t.TempDir()
	ff := newFlatFileStateStore(dir)
	if ff.BackendMode() != StoreBackendLocal {
		t.Fatalf("flatFileStateStore.BackendMode=%q, want local", ff.BackendMode())
	}

	now := time.Now().UTC().Truncate(time.Millisecond)
	snap := &SwarmSnapshot{
		SwarmID:   "swm-flat",
		Title:     "Flat File",
		Status:    SwarmStatusActive,
		BoardSeq:  2,
		Members:   map[string]*MemberRecord{"m1": {Name: "m1", Role: RoleWorker, State: MemberStateWorking}},
		Tasks:     map[string]*TaskRecord{},
		Accords:   map[string]*AccordRecord{},
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := ff.SaveSnapshot(snap); err != nil {
		t.Fatalf("flatFile SaveSnapshot: %v", err)
	}
	if err := ff.UpdateMemberCursor(snap, "m1", 7, 6); err != nil {
		t.Fatalf("flatFile UpdateMemberCursor: %v", err)
	}
	loaded, err := ff.LoadSnapshot()
	if err != nil || loaded.Members["m1"].LastReadSeq != 7 || loaded.Members["m1"].LastSeenPromptSeq != 6 {
		t.Fatalf("flatFile LoadSnapshot=%+v err=%v", loaded, err)
	}

	for i := uint64(1); i <= 4; i++ {
		if err := ff.AppendBoard(BoardEntry{
			Seq:    i,
			Kind:   BoardKindChat,
			Action: "post",
			Author: "m1",
			Text:   fmt.Sprintf("flat %d", i),
			Meta:   map[string]string{"channel": "general"},
		}); err != nil {
			t.Fatalf("flatFile AppendBoard(%d): %v", i, err)
		}
	}
	pg, err := ff.ReadBoard(1, 2)
	if err != nil || len(pg) != 2 || pg[0].Seq != 2 || pg[1].Seq != 3 {
		t.Fatalf("flatFile ReadBoard(1,2)=%+v err=%v", pg, err)
	}

	// PostgreSQL backend must keep flatFileStateStore (Criterion 3).
	rawDB, err := sql.Open(testSQLiteDriverName, "pg-guard-test-dsn")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rawDB.Close() }()
	pgBackend, err := NewSQLStoreBackend(rawDB, nex.SQLDialectPostgres, testVaultKey(t))
	if err != nil {
		t.Fatalf("NewSQLStoreBackend(postgres): %v", err)
	}
	pgState, err := NewSwarmStateStore(t.TempDir(), "swm-pg", 0, pgBackend)
	if err != nil {
		t.Fatalf("NewSwarmStateStore(postgres): %v", err)
	}
	if _, ok := pgState.(*flatFileStateStore); !ok {
		t.Fatalf("expected *flatFileStateStore for postgres backend, got %T", pgState)
	}
}

func TestResolveSwarmBackendModeSplitBrain(t *testing.T) {
	// 1. Brand-new / nonexistent dir uses validated defaultMode.
	missingDir := filepath.Join(t.TempDir(), "does-not-exist")
	if got, err := resolveSwarmBackendMode(missingDir, StoreBackendLocal); err != nil || got != StoreBackendLocal {
		t.Fatalf("missing dir default=local: got=%q err=%v", got, err)
	}
	if got, err := resolveSwarmBackendMode(missingDir, StoreBackendSQLite); err != nil || got != StoreBackendSQLite {
		t.Fatalf("missing dir default=sqlite: got=%q err=%v", got, err)
	}
	if _, err := resolveSwarmBackendMode(missingDir, "bogus"); err == nil {
		t.Fatal("expected error for invalid defaultMode")
	}

	// 2. Existing nexum/ resolves to local even when defaultMode is sqlite.
	localDir := filepath.Join(t.TempDir(), "legacy-local")
	if err := os.MkdirAll(filepath.Join(localDir, "nexum"), 0o700); err != nil {
		t.Fatal(err)
	}
	if got, err := resolveSwarmBackendMode(localDir, StoreBackendSQLite); err != nil || got != StoreBackendLocal {
		t.Fatalf("legacy nexum/ dir: got=%q err=%v", got, err)
	}
	// A 0-byte stub nexum.db alongside nexum/ is NOT a valid initialized DB and still resolves to local.
	if err := os.WriteFile(filepath.Join(localDir, "nexum.db"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := resolveSwarmBackendMode(localDir, StoreBackendSQLite); err != nil || got != StoreBackendLocal {
		t.Fatalf("legacy nexum/ + 0-byte nexum.db: got=%q err=%v", got, err)
	}

	// 3. Existing non-empty nexum.db resolves to sqlite even when defaultMode is local.
	sqliteDir := filepath.Join(t.TempDir(), "existing-sqlite")
	if err := os.MkdirAll(sqliteDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sqliteDir, "nexum.db"), []byte("SQLite format 3\x00"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := resolveSwarmBackendMode(sqliteDir, StoreBackendLocal); err != nil || got != StoreBackendSQLite {
		t.Fatalf("existing nexum.db dir: got=%q err=%v", got, err)
	}

	// 4. Split-brain: BOTH nexum/ and non-empty nexum.db MUST fail closed!
	splitDir := filepath.Join(t.TempDir(), "split-brain")
	if err := os.MkdirAll(filepath.Join(splitDir, "nexum"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(splitDir, "nexum.db"), []byte("SQLite format 3\x00"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := resolveSwarmBackendMode(splitDir, StoreBackendSQLite); !errors.Is(err, ErrSwarmBackendSplitBrain) {
		t.Fatalf("expected ErrSwarmBackendSplitBrain, got %v", err)
	}

	// 5. Non-ErrNotExist os.Stat error (parent path is a regular file -> ENOTDIR) MUST fail closed!
	notADir := filepath.Join(t.TempDir(), "plain-file")
	if err := os.WriteFile(notADir, []byte("not a directory"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := resolveSwarmBackendMode(notADir, StoreBackendLocal); err == nil {
		t.Fatal("expected fail-closed error when os.Stat returns non-ErrNotExist (ENOTDIR)")
	}

	// 6. Direct SQLStoreBackend refuses to create nexum.db when nexum/ exists.
	swarmsRoot := t.TempDir()
	key := testVaultKey(t)
	legacyID := "swm-legacy"
	if err := os.MkdirAll(filepath.Join(swarmsRoot, legacyID, "nexum"), 0o700); err != nil {
		t.Fatal(err)
	}
	directSQL, err := NewSQLiteFileBackend(swarmsRoot, "sqlite", "", key)
	if err != nil {
		t.Fatalf("NewSQLiteFileBackend: %v", err)
	}
	defer func() { _ = directSQL.Close() }()
	if _, err := directSQL.OpenSwarmStores(legacyID); err == nil {
		t.Fatal("expected direct SQLStoreBackend to refuse creating nexum.db when nexum/ exists")
	}
	if _, err := os.Stat(filepath.Join(swarmsRoot, legacyID, "nexum.db")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("nexum.db must NOT be created when nexum/ exists, stat err=%v", err)
	}
	if _, err := NewSwarmStateStore(filepath.Join(swarmsRoot, legacyID), legacyID, 0, directSQL); err == nil {
		t.Fatal("expected NewSwarmStateStore(directSQL) to refuse dir containing nexum/")
	}

	// 7. autoDetectStoreBackend under NECTERE_STORE_BACKEND=sqlite preserves legacy local,
	// creates SQLite for brand-new swarms, and fails closed on split-brain!
	autoRoot := t.TempDir()
	legacyAutoID := "swm-auto-legacy"
	if err := os.MkdirAll(filepath.Join(autoRoot, legacyAutoID, "nexum"), 0o700); err != nil {
		t.Fatal(err)
	}
	splitAutoID := "swm-auto-split"
	if err := os.MkdirAll(filepath.Join(autoRoot, splitAutoID, "nexum"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(autoRoot, splitAutoID, "nexum.db"), []byte("SQLite format 3\x00"), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	t.Setenv(EnvSQLDriver, "sqlite")
	t.Setenv(EnvSQLDSN, "")
	autoBackend, err := DefaultStoreBackendFromEnv(autoRoot, key)
	if err != nil {
		t.Fatalf("DefaultStoreBackendFromEnv(sqlite, empty dsn): %v", err)
	}
	defer func() {
		if c, ok := autoBackend.(interface{ Close() error }); ok {
			_ = c.Close()
		}
	}()
	if _, ok := autoBackend.(*autoDetectStoreBackend); !ok {
		t.Fatalf("expected *autoDetectStoreBackend when NECTERE_SQL_DSN is empty, got %T", autoBackend)
	}

	// Legacy local swarm opens via LocalEncryptedBackend + flatFileStateStore without creating nexum.db.
	if _, err := autoBackend.OpenSwarmStores(legacyAutoID); err != nil {
		t.Fatalf("autoBackend.OpenSwarmStores(legacy): %v", err)
	}
	if _, err := os.Stat(filepath.Join(autoRoot, legacyAutoID, "nexum.db")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("autoBackend must not create nexum.db inside legacy nexum/ dir, stat err=%v", err)
	}
	legacySS, err := NewSwarmStateStore(filepath.Join(autoRoot, legacyAutoID), legacyAutoID, 0, autoBackend)
	if err != nil {
		t.Fatalf("NewSwarmStateStore(legacy): %v", err)
	}
	if _, ok := legacySS.(*flatFileStateStore); !ok {
		t.Fatalf("expected *flatFileStateStore for legacy dir, got %T", legacySS)
	}

	// Brand-new swarm opens via SQLStoreBackend + sqlStateStore (creates nexum.db, NOT nexum/).
	freshID := "swm-auto-fresh"
	if _, err := openSwarmStoresAtDepth(autoBackend, freshID, 0); err != nil {
		t.Fatalf("autoBackend.OpenSwarmStoresWithDepth(fresh): %v", err)
	}
	if _, err := os.Stat(filepath.Join(autoRoot, freshID, "nexum.db")); err != nil {
		t.Fatalf("expected nexum.db for brand-new sqlite swarm, err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(autoRoot, freshID, "nexum")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected no nexum/ dir for brand-new sqlite swarm, stat err=%v", err)
	}
	freshSS, err := NewSwarmStateStore(filepath.Join(autoRoot, freshID), freshID, 0, autoBackend)
	if err != nil {
		t.Fatalf("NewSwarmStateStore(fresh): %v", err)
	}
	if _, ok := freshSS.(*sqlStateStore); !ok {
		t.Fatalf("expected *sqlStateStore for fresh sqlite dir, got %T", freshSS)
	}

	// Split-brain fails closed in BOTH StoreBackend and SwarmStateStore.
	if _, err := autoBackend.OpenSwarmStores(splitAutoID); !errors.Is(err, ErrSwarmBackendSplitBrain) {
		t.Fatalf("expected ErrSwarmBackendSplitBrain from OpenSwarmStores, got %v", err)
	}
	if _, err := NewSwarmStateStore(filepath.Join(autoRoot, splitAutoID), splitAutoID, 0, autoBackend); !errors.Is(err, ErrSwarmBackendSplitBrain) {
		t.Fatalf("expected ErrSwarmBackendSplitBrain from NewSwarmStateStore, got %v", err)
	}

	// 8. Default SQLite flip + stray NECTERE_SQL_DSN guard:
	// Unset NECTERE_STORE_BACKEND MUST ignore NECTERE_SQL_DSN and default to per-swarm StoreBackendSQLite (nexum.db).
	unsetRoot := t.TempDir()
	strayDSN := filepath.Join(t.TempDir(), "stray-hijack.db")
	t.Setenv(EnvStoreBackend, "")
	t.Setenv(EnvSQLDriver, "sqlite")
	t.Setenv(EnvSQLDSN, strayDSN)
	unsetBackend, err := DefaultStoreBackendFromEnv(unsetRoot, key)
	if err != nil {
		t.Fatalf("DefaultStoreBackendFromEnv(unset): %v", err)
	}
	defer func() {
		if c, ok := unsetBackend.(interface{ Close() error }); ok {
			_ = c.Close()
		}
	}()
	if ad, ok := unsetBackend.(*autoDetectStoreBackend); !ok || ad.DefaultMode() != StoreBackendSQLite {
		t.Fatalf("expected unset NECTERE_STORE_BACKEND to default to StoreBackendSQLite, got %T", unsetBackend)
	}
	if _, err := unsetBackend.OpenSwarmStores("swm-unset-sqlite"); err != nil {
		t.Fatalf("OpenSwarmStores(unset): %v", err)
	}
	if _, err := os.Stat(filepath.Join(unsetRoot, "swm-unset-sqlite", "nexum.db")); err != nil {
		t.Fatalf("expected nexum.db created under unset default=sqlite, err=%v", err)
	}
	if _, err := os.Stat(strayDSN); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stray NECTERE_SQL_DSN must NOT be touched when NECTERE_STORE_BACKEND is unset, err=%v", err)
	}

	// Explicit NECTERE_STORE_BACKEND=sqlite + explicit NECTERE_SQL_DSN returns *SQLStoreBackend directly.
	explicitDSN := filepath.Join(t.TempDir(), "explicit-shared.db")
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	t.Setenv(EnvSQLDriver, "sqlite")
	t.Setenv(EnvSQLDSN, explicitDSN)
	explicitBackend, err := DefaultStoreBackendFromEnv(t.TempDir(), key)
	if err != nil {
		t.Fatalf("DefaultStoreBackendFromEnv(sqlite+dsn): %v", err)
	}
	defer func() {
		if c, ok := explicitBackend.(interface{ Close() error }); ok {
			_ = c.Close()
		}
	}()
	if _, ok := explicitBackend.(*SQLStoreBackend); !ok {
		t.Fatalf("expected *SQLStoreBackend directly when NECTERE_SQL_DSN is explicit, got %T", explicitBackend)
	}
}

type soakMonotonicStore struct {
	SwarmStateStore
	ls            *liveSwarm
	mu            sync.Mutex
	saveCalls     int
	prevFlushSeq  uint64
	prevBoardSeq  uint64
	nonMonotonic  int
	busyErrors    int
	firstWriteErr error
}

func (s *soakMonotonicStore) SupportsSelectiveDirtySnapshot() bool { return true }
func (s *soakMonotonicStore) SaveDirty(snap *SwarmSnapshot, dirty SwarmDirtySet) error {
	err := s.SwarmStateStore.SaveDirty(snap, dirty)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.saveCalls++
	if err != nil {
		if isSQLiteBusyErr(err) {
			s.busyErrors++
		}
		if s.firstWriteErr == nil {
			s.firstWriteErr = err
		}
		return err
	}
	if curSeq := s.ls.lastFlushedSeq.Load(); curSeq < s.prevFlushSeq {
		s.nonMonotonic++
	} else {
		s.prevFlushSeq = curSeq
	}
	if (dirty.All || dirty.Meta) && snap != nil {
		if snap.BoardSeq < s.prevBoardSeq {
			s.nonMonotonic++
		} else {
			s.prevBoardSeq = snap.BoardSeq
		}
	}
	return nil
}

func isSQLiteBusyErr(err error) bool {
	if err == nil {
		return false
	}
	low := strings.ToLower(err.Error())
	return strings.Contains(low, "sqlite_busy") || strings.Contains(low, "database is locked") || strings.Contains(low, "database table is locked")
}

func copyDirForCrashSim(srcRoot, dstRoot string) error {
	return filepath.WalkDir(srcRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(srcRoot, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dstRoot, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o700)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		return os.WriteFile(target, raw, 0o600)
	})
}

func checkSQLiteIntegrity(t *testing.T, dbPath string) {
	t.Helper()
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open(%q): %v", dbPath, err)
	}
	defer func() { _ = db.Close() }()
	var res string
	if err := db.QueryRow("PRAGMA integrity_check;").Scan(&res); err != nil {
		t.Fatalf("PRAGMA integrity_check(%q): %v", dbPath, err)
	}
	if res != "ok" {
		t.Fatalf("PRAGMA integrity_check(%q) = %q, want ok", dbPath, res)
	}
}

func verifySnapshotConsistent(snap *SwarmSnapshot, wantSwarmID string) error {
	if snap == nil {
		return errors.New("nil snapshot")
	}
	if snap.SwarmID != wantSwarmID {
		return fmt.Errorf("SwarmID = %q, want %q", snap.SwarmID, wantSwarmID)
	}
	if snap.Status == "" {
		return errors.New("empty Status")
	}
	if len(snap.Members) == 0 {
		return errors.New("zero members in snapshot")
	}
	if len(snap.TaskOrder) != len(snap.Tasks) {
		return fmt.Errorf("torn task projection: len(TaskOrder)=%d != len(Tasks)=%d", len(snap.TaskOrder), len(snap.Tasks))
	}
	for _, tn := range snap.TaskOrder {
		tr := snap.Tasks[tn]
		if tr == nil || tr.Name != tn || tr.Purpose == "" || tr.Status == "" {
			return fmt.Errorf("torn task record %q: %+v", tn, tr)
		}
	}
	return nil
}

func TestStoreWAL_1KTaskDualReadCrashReloadSoak(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	t.Setenv(EnvSQLDriver, "sqlite")
	t.Setenv(EnvGoalStore, GoalStoreSharded)
	t.Setenv(EnvGoalStoreShards, "32")
	t.Setenv(EnvSyncFlush, "")

	const (
		totalTasks   = 1000
		waveSize     = 50
		waves        = totalTasks / waveSize
		crashAtWave  = 10
		batchWorkers = 8
	)

	ctx := context.Background()
	dataDir := t.TempDir()
	fakeLS := newFakeSwarmLS()
	beforeTel := telemetry.Default().Nexum.Snapshot()

	mgr, err := NewManager(fakeLS, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgrClosed := false
	defer func() {
		if !mgrClosed {
			mgr.Close()
		}
	}()
	mgr.SetTimingForTests(50*time.Millisecond, 15*time.Millisecond)

	coordConv := "conv-soak-1k-coord"
	initSnap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "1K Task Async Flush & Sharded SQLite Soak",
		GoalPurpose:       "Verify zero torn snapshots, monotonic flushSeq, isolated sharded pool, and crash recovery",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := initSnap.SwarmID

	ls, err := mgr.getLiveShallow(sid)
	if err != nil {
		t.Fatalf("getLiveShallow: %v", err)
	}

	// Verify ShardedGoalStore uses its own dedicated SQLite file & write pool.
	stores, mainLease, relStores, err := ls.residency.Acquire()
	if err != nil {
		t.Fatalf("residency.Acquire: %v", err)
	}
	shLease := stores.ShardedLease()
	if stores.ShardedGoals == nil || shLease == nil || mainLease == nil {
		relStores()
		t.Fatalf("expected isolated ShardedGoals + leases, got stores=%+v mainLease=%v", stores, mainLease)
	}
	if shLease.WriteDB() == mainLease.WriteDB() || shLease.PoolID() == mainLease.PoolID() {
		relStores()
		t.Fatal("ShardedGoalStore must not share SQLite write pool with v2 GoalStore")
	}
	mainDBPath := mainLease.DBPath()
	shardedDBPath := shLease.DBPath()
	relStores()

	// Coalesced batch worker spawn.
	spawned, err := mgr.SpawnMemberBatch(ctx, SpawnMemberBatchRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "soakw",
		N:            batchWorkers,
		Role:         RoleWorker,
		Brief:        "soak worker",
		StartParked:  true,
	})
	if err != nil || len(spawned) != batchWorkers {
		t.Fatalf("SpawnMemberBatch = (%d, %v), want %d", len(spawned), err, batchWorkers)
	}

	// Instrument SaveDirty with monotonic flushSeq & SQLITE_BUSY observer.
	ls.mu.Lock()
	observer := &soakMonotonicStore{SwarmStateStore: ls.stateStore, ls: ls}
	ls.stateStore = observer
	ls.mu.Unlock()

	// Start concurrent dual-read goroutines (in-memory GetSwarm + on-disk SQLite read pool + ShardedGoals)
	// and a concurrent background off-lock flusher.
	var stopReaders atomic.Bool
	var dualReadCount atomic.Int64
	var readerWG sync.WaitGroup
	readerErrCh := make(chan error, 32)
	reportErr := func(e error) {
		select {
		case readerErrCh <- e:
		default:
		}
	}

	for r := 0; r < 4; r++ {
		readerWG.Add(1)
		go func(id int) {
			defer readerWG.Done()
			var prevDiskBoardSeq uint64
			for !stopReaders.Load() {
				// 1. Live in-memory read.
				memSnap, ok := mgr.GetSwarm(sid)
				if !ok {
					reportErr(fmt.Errorf("reader %d GetSwarm(%s) returned not found", id, sid))
					return
				}
				if vErr := verifySnapshotConsistent(memSnap, sid); vErr != nil {
					reportErr(fmt.Errorf("reader %d in-memory %w", id, vErr))
					return
				}
				// 2. Direct on-disk SQLite projection read via readDB pool.
				diskSnap, dErr := ls.sqlState.LoadSnapshot()
				if dErr != nil {
					if isSQLiteBusyErr(dErr) {
						reportErr(fmt.Errorf("reader %d SQLITE_BUSY on LoadSnapshot: %w", id, dErr))
						return
					}
					reportErr(fmt.Errorf("reader %d LoadSnapshot: %w", id, dErr))
					return
				}
				if vErr := verifySnapshotConsistent(diskSnap, sid); vErr != nil {
					reportErr(fmt.Errorf("reader %d on-disk %w", id, vErr))
					return
				}
				if diskSnap.BoardSeq < prevDiskBoardSeq {
					reportErr(fmt.Errorf("reader %d non-monotonic disk BoardSeq %d < %d", id, diskSnap.BoardSeq, prevDiskBoardSeq))
					return
				}
				prevDiskBoardSeq = diskSnap.BoardSeq
				// 3. Isolated ShardedGoalStore shard read.
				st, _, rel, aErr := ls.residency.Acquire()
				if aErr == nil && st.ShardedGoals != nil {
					if _, sErr := st.ShardedGoals.ReadShard((id + int(dualReadCount.Load())) % 32); sErr != nil {
						rel()
						reportErr(fmt.Errorf("reader %d ShardedGoals.ReadShard: %w", id, sErr))
						return
					}
					rel()
				}
				dualReadCount.Add(1)
			}
		}(r)
	}

	// Concurrent background flusher hammering off-lock FlushDirty alongside task creation.
	readerWG.Add(1)
	go func() {
		defer readerWG.Done()
		for !stopReaders.Load() {
			mgr.FlushDirty()
			time.Sleep(2 * time.Millisecond)
		}
	}()

	crashDir := t.TempDir()
	crashCaptured := false

	for w := 0; w < waves; w++ {
		batchReqs := make([]CreateTaskRequest, waveSize)
		for j := 0; j < waveSize; j++ {
			idx := w*waveSize + j
			batchReqs[j] = CreateTaskRequest{
				Name:    fmt.Sprintf("soak-t%04d", idx),
				Purpose: fmt.Sprintf("Soak task %04d wave %02d", idx, w),
			}
		}
		if _, err := mgr.CreateTasksBatch(sid, coordConv, batchReqs); err != nil {
			stopReaders.Store(true)
			readerWG.Wait()
			t.Fatalf("CreateTasksBatch wave %d: %v", w, err)
		}
		// Interleave lightweight member cursor updates (triggers coalesced off-lock FlushDirty).
		ls.mu.Lock()
		mgr.markDirtyCursorLocked(ls, spawned[w%batchWorkers].Name)
		ls.mu.Unlock()

		// Simulate an abrupt process crash (SIGKILL without Close/checkpoint) at wave 10
		// with live uncheckpointed WAL frames AND an un-flushed in-memory dirty marker.
		if w+1 == crashAtWave {
			// Hold flushMu briefly ONLY while snapshotting raw bytes on disk so userspace
			// file copy isn't racing mid-write, without performing any checkpoint or Close().
			ls.flushMu.Lock()
			copyErr := copyDirForCrashSim(dataDir, crashDir)
			ls.flushMu.Unlock()
			if copyErr != nil {
				stopReaders.Store(true)
				readerWG.Wait()
				t.Fatalf("copyDirForCrashSim: %v", copyErr)
			}
			crashCaptured = true
		}
	}

	stopReaders.Store(true)
	readerWG.Wait()
	close(readerErrCh)
	for rErr := range readerErrCh {
		t.Fatalf("concurrent dual-read soak failure: %v", rErr)
	}
	if dualReadCount.Load() == 0 {
		t.Fatal("expected >0 concurrent dual reads during 1k-task soak")
	}

	// Verify zero non-monotonic writes and zero SQLITE_BUSY errors during live soak.
	observer.mu.Lock()
	nonMono, busyErrs, firstWErr, saveCalls := observer.nonMonotonic, observer.busyErrors, observer.firstWriteErr, observer.saveCalls
	observer.mu.Unlock()
	if nonMono != 0 || busyErrs != 0 || firstWErr != nil || saveCalls == 0 {
		t.Fatalf("observer stats: nonMonotonic=%d busyErrors=%d firstWriteErr=%v saveCalls=%d", nonMono, busyErrs, firstWErr, saveCalls)
	}

	// Verify simulated crash recovery (pre-final-flush WAL replay) yields one consistent state.
	if !crashCaptured {
		t.Fatal("crash snapshot was not captured")
	}
	crashMgr, err := NewManager(newFakeSwarmLS(), crashDir, crashDir, nil)
	if err != nil {
		t.Fatalf("NewManager(crashDir recovery): %v", err)
	}
	crashSnap, ok := crashMgr.GetSwarm(sid)
	if !ok {
		crashMgr.Close()
		t.Fatalf("crashMgr.GetSwarm(%s) returned not found", sid)
	}
	if err := verifySnapshotConsistent(crashSnap, sid); err != nil {
		crashMgr.Close()
		t.Fatalf("crash-recovered snapshot inconsistent: %v", err)
	}
	if len(crashSnap.Tasks) < crashAtWave*waveSize {
		crashMgr.Close()
		t.Fatalf("crash-recovered tasks = %d, want >= %d", len(crashSnap.Tasks), crashAtWave*waveSize)
	}
	crashShStats, err := crashMgr.SwarmShardedStats(sid)
	if err != nil || crashShStats.TotalTasks < crashAtWave*waveSize {
		crashMgr.Close()
		t.Fatalf("crash-recovered sharded stats = (%+v, %v), want >= %d tasks", crashShStats, err, crashAtWave*waveSize)
	}
	crashMgr.Close()
	checkSQLiteIntegrity(t, filepath.Join(crashDir, "swarms", sid, "nexum.db"))
	checkSQLiteIntegrity(t, filepath.Join(crashDir, "swarms", sid, "sharded_goals.db"))

	// Graceful final flush & reload of all 1,000 tasks.
	mgr.FlushDirty()
	mgr.Close()
	mgrClosed = true

	checkSQLiteIntegrity(t, mainDBPath)
	checkSQLiteIntegrity(t, shardedDBPath)

	reloadedMgr, err := NewManager(newFakeSwarmLS(), dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("NewManager(reload 1k): %v", err)
	}
	defer reloadedMgr.Close()

	reloadedSnap, ok := reloadedMgr.GetSwarm(sid)
	if !ok {
		t.Fatalf("reloadedMgr.GetSwarm(%s) returned not found", sid)
	}
	if err := verifySnapshotConsistent(reloadedSnap, sid); err != nil {
		t.Fatalf("reloaded 1k snapshot inconsistent: %v", err)
	}
	if len(reloadedSnap.Tasks) != totalTasks || len(reloadedSnap.TaskOrder) != totalTasks {
		t.Fatalf("reloaded tasks=%d order=%d, want %d", len(reloadedSnap.Tasks), len(reloadedSnap.TaskOrder), totalTasks)
	}
	if len(reloadedSnap.Members) != 1+batchWorkers {
		t.Fatalf("reloaded members=%d, want %d", len(reloadedSnap.Members), 1+batchWorkers)
	}
	for i := 0; i < totalTasks; i++ {
		tn := fmt.Sprintf("soak-t%04d", i)
		if reloadedSnap.Tasks[tn] == nil {
			t.Fatalf("missing reloaded task %q", tn)
		}
	}
	reloadedShStats, err := reloadedMgr.SwarmShardedStats(sid)
	if err != nil || !reloadedShStats.Enabled || reloadedShStats.TotalTasks != totalTasks {
		t.Fatalf("reloaded SwarmShardedStats = (%+v, %v), want Enabled=true TotalTasks=%d", reloadedShStats, err, totalTasks)
	}

	afterTel := telemetry.Default().Nexum.Snapshot()
	if afterTel.FlushDirty.Count <= beforeTel.FlushDirty.Count {
		t.Fatalf("expected FlushDirty telemetry count > %d, got %d", beforeTel.FlushDirty.Count, afterTel.FlushDirty.Count)
	}
	if afterTel.FlushDirtyErrors != beforeTel.FlushDirtyErrors {
		t.Fatalf("unexpected FlushDirtyErrors during 1k soak: before=%d after=%d", beforeTel.FlushDirtyErrors, afterTel.FlushDirtyErrors)
	}
}
