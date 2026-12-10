package swarm

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

// --- Minimal in-process SQLite database/sql/driver for hermetic SQLStoreBackend tests ---

const testSQLiteDriverName = "nectere_test_sqlite"

var (
	testSQLiteRegMu sync.Mutex
	testSQLiteReg   = make(map[string]*memSQLiteDB)
)

func init() {
	sql.Register(testSQLiteDriverName, &memSQLiteDriver{})
}

type memSQLiteKey struct {
	ns string
	id string
}

type memSQLiteRow struct {
	version int64
	payload []byte
}

type memSQLiteDB struct {
	mu      sync.Mutex
	pragmas []string
	rows    map[memSQLiteKey]memSQLiteRow
	locks   map[string]int64
}

func getOrCreateMemSQLite(dsn string) *memSQLiteDB {
	testSQLiteRegMu.Lock()
	defer testSQLiteRegMu.Unlock()
	db, ok := testSQLiteReg[dsn]
	if !ok {
		db = &memSQLiteDB{
			rows:  make(map[memSQLiteKey]memSQLiteRow),
			locks: make(map[string]int64),
		}
		testSQLiteReg[dsn] = db
	}
	return db
}

type memSQLiteDriver struct{}

func (d *memSQLiteDriver) Open(dsn string) (driver.Conn, error) {
	return &memSQLiteConn{db: getOrCreateMemSQLite(dsn)}, nil
}

type memSQLiteConn struct {
	db *memSQLiteDB
	tx *memSQLiteTx
}

func (c *memSQLiteConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unsupported") }
func (c *memSQLiteConn) Close() error                        { return nil }
func (c *memSQLiteConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *memSQLiteConn) BeginTx(_ context.Context, _ driver.TxOptions) (driver.Tx, error) {
	c.db.mu.Lock()
	// Snapshot rows & locks for atomic transaction staging + rollback.
	rowsCp := make(map[memSQLiteKey]memSQLiteRow, len(c.db.rows))
	for k, v := range c.db.rows {
		rowsCp[k] = memSQLiteRow{version: v.version, payload: bytes.Clone(v.payload)}
	}
	locksCp := make(map[string]int64, len(c.db.locks))
	for k, v := range c.db.locks {
		locksCp[k] = v
	}
	tx := &memSQLiteTx{conn: c, stagedRows: rowsCp, stagedLocks: locksCp}
	c.tx = tx
	return tx, nil
}

func (c *memSQLiteConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	q := strings.TrimSpace(query)
	up := strings.ToUpper(q)

	if strings.HasPrefix(up, "PRAGMA ") {
		if c.tx == nil {
			c.db.mu.Lock()
			c.db.pragmas = append(c.db.pragmas, q)
			c.db.mu.Unlock()
		} else {
			c.db.pragmas = append(c.db.pragmas, q)
		}
		return driver.RowsAffected(0), nil
	}

	rowsMap, locksMap := c.activeMaps()
	if c.tx == nil {
		c.db.mu.Lock()
		defer c.db.mu.Unlock()
	}

	switch {
	case strings.HasPrefix(up, "CREATE TABLE "):
		return driver.RowsAffected(0), nil

	case strings.HasPrefix(up, "INSERT INTO NEX_CHECKPOINT_LOCKS"):
		ns := fmt.Sprint(args[0].Value)
		if _, exists := locksMap[ns]; !exists {
			locksMap[ns] = 0
		}
		return driver.RowsAffected(1), nil

	case strings.HasPrefix(up, "UPDATE NEX_CHECKPOINT_LOCKS"):
		ns := fmt.Sprint(args[0].Value)
		if v, exists := locksMap[ns]; exists {
			locksMap[ns] = v + 1
			return driver.RowsAffected(1), nil
		}
		return driver.RowsAffected(0), nil

	case strings.HasPrefix(up, "INSERT INTO NEX_CHECKPOINTS"):
		ns := fmt.Sprint(args[0].Value)
		id := fmt.Sprint(args[1].Value)
		payload, _ := args[2].Value.([]byte)
		key := memSQLiteKey{ns: ns, id: id}
		if cur, exists := rowsMap[key]; exists {
			rowsMap[key] = memSQLiteRow{version: cur.version + 1, payload: bytes.Clone(payload)}
		} else {
			rowsMap[key] = memSQLiteRow{version: 1, payload: bytes.Clone(payload)}
		}
		return driver.RowsAffected(1), nil
	}
	return nil, fmt.Errorf("test sqlite driver unsupported exec: %s", q)
}

func (c *memSQLiteConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	q := strings.TrimSpace(query)
	up := strings.ToUpper(q)
	rowsMap, _ := c.activeMaps()
	if c.tx == nil {
		c.db.mu.Lock()
		defer c.db.mu.Unlock()
	}

	ns := fmt.Sprint(args[0].Value)
	id := fmt.Sprint(args[1].Value)
	row, ok := rowsMap[memSQLiteKey{ns: ns, id: id}]

	switch {
	case strings.HasPrefix(up, "SELECT 1 FROM NEX_CHECKPOINTS"):
		if !ok {
			return &memSQLiteRows{cols: []string{"1"}}, nil
		}
		return &memSQLiteRows{cols: []string{"1"}, data: [][]driver.Value{{int64(1)}}}, nil
	case strings.HasPrefix(up, "SELECT VERSION FROM NEX_CHECKPOINTS"):
		if !ok {
			return &memSQLiteRows{cols: []string{"version"}}, nil
		}
		return &memSQLiteRows{cols: []string{"version"}, data: [][]driver.Value{{row.version}}}, nil
	case strings.HasPrefix(up, "SELECT VERSION, PAYLOAD FROM NEX_CHECKPOINTS"):
		if !ok {
			return &memSQLiteRows{cols: []string{"version", "payload"}}, nil
		}
		return &memSQLiteRows{cols: []string{"version", "payload"}, data: [][]driver.Value{{row.version, bytes.Clone(row.payload)}}}, nil
	}
	return nil, fmt.Errorf("test sqlite driver unsupported query: %s", q)
}

func (c *memSQLiteConn) activeMaps() (map[memSQLiteKey]memSQLiteRow, map[string]int64) {
	if c.tx != nil {
		return c.tx.stagedRows, c.tx.stagedLocks
	}
	return c.db.rows, c.db.locks
}

type memSQLiteTx struct {
	conn        *memSQLiteConn
	stagedRows  map[memSQLiteKey]memSQLiteRow
	stagedLocks map[string]int64
	done        bool
}

func (t *memSQLiteTx) Commit() error {
	if t.done {
		return nil
	}
	t.done = true
	t.conn.db.rows = t.stagedRows
	t.conn.db.locks = t.stagedLocks
	t.conn.tx = nil
	t.conn.db.mu.Unlock()
	return nil
}

func (t *memSQLiteTx) Rollback() error {
	if t.done {
		return nil
	}
	t.done = true
	t.conn.tx = nil
	t.conn.db.mu.Unlock()
	return nil
}

type memSQLiteRows struct {
	cols []string
	data [][]driver.Value
	idx  int
}

func (r *memSQLiteRows) Columns() []string { return r.cols }
func (r *memSQLiteRows) Close() error      { return nil }
func (r *memSQLiteRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.data) {
		return io.EOF
	}
	copy(dest, r.data[r.idx])
	r.idx++
	return nil
}

func TestSQLStoreBackend_WALPragmasEnvToggleDiscoverAndStats(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	dsn := "mem-sqlite-wal-" + t.Name()
	t.Cleanup(func() {
		testSQLiteRegMu.Lock()
		delete(testSQLiteReg, dsn)
		testSQLiteRegMu.Unlock()
	})

	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	t.Setenv(EnvSQLDriver, testSQLiteDriverName)
	t.Setenv(EnvSQLDSN, dsn)

	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager(sqlite env): %v", err)
	}
	if _, ok := mgr.backend.(*SQLStoreBackend); !ok {
		t.Fatalf("expected *SQLStoreBackend from %s=sqlite, got %T", EnvStoreBackend, mgr.backend)
	}
	mgr.SetTimingForTests(25*time.Millisecond, 15*time.Millisecond)

	// Verify all three SQLite WAL pragmas were applied on connection open.
	backing := getOrCreateMemSQLite(dsn)
	backing.mu.Lock()
	gotPragmas := slices.Clone(backing.pragmas)
	backing.mu.Unlock()
	for _, want := range SQLiteWALPragmas {
		if !slices.Contains(gotPragmas, want) {
			t.Fatalf("expected SQLite WAL pragma %q to be executed, got %v", want, gotPragmas)
		}
	}

	coordConv := "conv-coord-sql"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "SQLite WAL Nexum Swarm",
		GoalPurpose:       "Verify SQLStoreBackend + DiscoverGoal + Store.Stats",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm(sql): %v", err)
	}
	sid := snap.SwarmID

	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv,
		Name: "ver1", Role: RoleVerifier, Brief: "Verify SQLite swarm",
	})
	if err != nil {
		t.Fatal(err)
	}
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv,
		Name: "work1", Role: RoleWorker, Brief: "Build SQLite deliverable",
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv,
		Name: "t_sql", Purpose: "Verify SQL persistence", Witnesses: []string{"ver1"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: sid, CallerConvID: coordConv,
		TaskName: "t_sql", Assignee: "work1",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID,
		TaskName: "t_sql", Content: "SQLite WAL encrypted checkpoint verified.", Summary: "SQL ok",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: sid, CallerConvID: v1.ConversationID,
		TaskName: "t_sql", Dissent: false, Assessment: "Verified SQLite handoff.",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: sid, CallerConvID: coordConv,
		TaskName: "t_sql", Outcome: "accept", Reason: "Clean SQLite acceptance",
	}); err != nil {
		t.Fatal(err)
	}

	// Open & resolve a public Accord so we can test DiscoverSwarmGoal GatesMismatch too.
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID: sid, CallerConvID: coordConv,
		GateID: "sql_gate", Purpose: "Pick A or B",
		Voters: []string{"ver1", "work1"},
		Options: []AccordOptionSpec{
			{ID: "opt_a", Title: "Option A"},
			{ID: "opt_b", Title: "Option B"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: v1.ConversationID, GateID: "sql_gate", OptionID: "opt_a", Rationale: "Pick A",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, GateID: "sql_gate", OptionID: "opt_a", Rationale: "Agree A",
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := mgr.CreateTasksBatch(sid, coordConv, []CreateTaskRequest{
		{Name: "t_gate_ok", Purpose: "Matches opt_a", GateDependencies: []TaskGateDepSpec{{GateID: "sql_gate", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt_a"}}},
		{Name: "t_gate_bad", Purpose: "Mismatches opt_b", GateDependencies: []TaskGateDepSpec{{GateID: "sql_gate", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt_b"}}},
	}); err != nil {
		t.Fatal(err)
	}

	// Phase 4 DiscoverSwarmGoal telemetry.
	disc, err := mgr.DiscoverSwarmGoal(sid)
	if err != nil {
		t.Fatalf("DiscoverSwarmGoal: %v", err)
	}
	if disc.SwarmID != sid || len(disc.Tasks) != 3 {
		t.Fatalf("unexpected DiscoverSwarmGoal result: %+v", disc)
	}
	if !slices.Contains(disc.GatesMismatch, "t_gate_bad") || slices.Contains(disc.GatesMismatch, "t_gate_ok") {
		t.Fatalf("expected t_gate_bad (and not t_gate_ok) in GatesMismatch, got %v", disc.GatesMismatch)
	}

	// Phase 4 SwarmStoreStats & AggregateStoreStats across all 4 stores.
	stats, err := mgr.SwarmStoreStats(sid)
	if err != nil {
		t.Fatalf("SwarmStoreStats: %v", err)
	}
	if stats.Goals.CheckpointWrites == 0 || stats.Protocols.CheckpointWrites == 0 ||
		stats.Coordination.CheckpointWrites == 0 || stats.Accords.CheckpointWrites == 0 {
		t.Fatalf("expected non-zero CheckpointWrites across all 4 SQL stores: %+v", stats)
	}
	if stats.Total.LockAcquisitions != stats.Goals.LockAcquisitions+stats.Protocols.LockAcquisitions+stats.Coordination.LockAcquisitions+stats.Accords.LockAcquisitions {
		t.Fatalf("Total.LockAcquisitions mismatch: %+v", stats)
	}
	agg := mgr.AggregateStoreStats()
	if agg.Total.CheckpointWrites < stats.Total.CheckpointWrites {
		t.Fatalf("AggregateStoreStats undercounted: agg=%+v swarm=%+v", agg, stats)
	}

	// Simulate sidecar restart and verify offline cryptographic proofs from SQLite store!
	mgr.Close()
	mgr2, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager(sql restart): %v", err)
	}
	defer mgr2.Close()

	rep, err := mgr2.VerifySwarmProofs(sid, false)
	if err != nil || !rep.AllVerified || !rep.GoalPlanVerified || rep.TotalChecked != 3 {
		t.Fatalf("VerifySwarmProofs after SQL restart failed: %+v err=%v", rep, err)
	}

	// N3: Direct NewSQLStoreBackend on caller-supplied SQLite *sql.DB pins SetMaxOpenConns(1) and applies WAL PRAGMAs.
	rawDB, err := sql.Open(testSQLiteDriverName, filepath.Join(t.TempDir(), "direct.db"))
	if err != nil {
		t.Fatal(err)
	}
	rawDB.SetMaxOpenConns(16)
	directBackend, err := NewSQLStoreBackend(rawDB, nex.SQLDialectSQLite, make([]byte, 32))
	if err != nil {
		t.Fatalf("NewSQLStoreBackend(sqlite): %v", err)
	}
	if got := rawDB.Stats().MaxOpenConnections; got != 1 {
		t.Fatalf("N3: expected NewSQLStoreBackend(sqlite) to pin MaxOpenConnections=1, got %d", got)
	}
	_ = directBackend.Close()
}

func TestDefaultStoreBackendFromEnv_Errors(t *testing.T) {
	key := make([]byte, 32)
	t.Setenv(EnvStoreBackend, "bogus-backend")
	if _, err := DefaultStoreBackendFromEnv(t.TempDir(), key); err == nil {
		t.Fatal("expected error for unsupported NECTERE_STORE_BACKEND")
	}
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	t.Setenv(EnvSQLDriver, "nonexistent_sqlite_driver_xyz")
	if _, err := DefaultStoreBackendFromEnv(t.TempDir(), key); err == nil {
		t.Fatal("expected error for unregistered SQLite driver")
	}
}
