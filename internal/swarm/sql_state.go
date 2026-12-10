package swarm

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

const sqlStateOpTimeout = 15 * time.Second

// sqlStateDDL defines the exact per-swarm SQLite state, board, and blackboard
// schema from docs/PLAN_NESTED_SWARMS_AND_SCALE.md §3.1 (lines 546-614).
// Daemon-wide federation_circuits is intentionally NOT stored in per-swarm nexum.db.
var sqlStateDDL = []string{
	`CREATE TABLE IF NOT EXISTS swarm_meta (
		swarm_id TEXT PRIMARY KEY,
		status TEXT NOT NULL,
		board_seq INTEGER NOT NULL,
		updated_at TEXT NOT NULL,
		meta_json BLOB NOT NULL
	);`,
	`CREATE TABLE IF NOT EXISTS swarm_members (
		swarm_id TEXT NOT NULL,
		name TEXT NOT NULL,
		conv_id TEXT NOT NULL,
		role TEXT NOT NULL,
		state TEXT NOT NULL,
		last_read_seq INTEGER NOT NULL,
		last_seen_seq INTEGER NOT NULL,
		fork_source_conv_id TEXT NOT NULL DEFAULT '',
		fork_root_conv_id TEXT NOT NULL DEFAULT '',
		member_json BLOB NOT NULL,
		PRIMARY KEY (swarm_id, name)
	);`,
	`CREATE TABLE IF NOT EXISTS swarm_tasks (
		swarm_id TEXT NOT NULL,
		name TEXT NOT NULL,
		status TEXT NOT NULL,
		assignee TEXT NOT NULL,
		generation INTEGER NOT NULL,
		task_json BLOB NOT NULL,
		PRIMARY KEY (swarm_id, name)
	);`,
	`CREATE TABLE IF NOT EXISTS swarm_accords (
		swarm_id TEXT NOT NULL,
		gate_id TEXT NOT NULL,
		phase TEXT NOT NULL,
		accord_json BLOB NOT NULL,
		PRIMARY KEY (swarm_id, gate_id)
	);`,
	`CREATE TABLE IF NOT EXISTS board_entries (
		swarm_id TEXT NOT NULL,
		seq INTEGER NOT NULL,
		kind TEXT NOT NULL,
		action TEXT NOT NULL,
		author TEXT NOT NULL,
		task_name TEXT NOT NULL,
		accord_gate_id TEXT NOT NULL,
		channel TEXT NOT NULL DEFAULT '',
		thread_id TEXT NOT NULL DEFAULT '',
		intent TEXT NOT NULL DEFAULT '',
		ttl_hops INTEGER NOT NULL DEFAULT 0,
		entry_json BLOB NOT NULL,
		PRIMARY KEY (swarm_id, seq)
	);`,
	`CREATE INDEX IF NOT EXISTS idx_board_task ON board_entries (swarm_id, task_name, seq);`,
	`CREATE INDEX IF NOT EXISTS idx_board_kind ON board_entries (swarm_id, kind, action, seq);`,
	`CREATE INDEX IF NOT EXISTS idx_board_channel ON board_entries (swarm_id, channel, seq);`,
	`CREATE TABLE IF NOT EXISTS blackboard_entries (
		swarm_id TEXT NOT NULL,
		seq INTEGER NOT NULL,
		id TEXT NOT NULL,
		kind TEXT NOT NULL,
		domain TEXT NOT NULL,
		status TEXT NOT NULL,
		author TEXT NOT NULL,
		entry_sha256 TEXT NOT NULL,
		prev_sha256 TEXT NOT NULL,
		entry_json BLOB NOT NULL,
		PRIMARY KEY (swarm_id, seq),
		UNIQUE (swarm_id, id)
	);`,
	`CREATE INDEX IF NOT EXISTS idx_bb_domain_kind ON blackboard_entries (swarm_id, domain, kind, status, seq);`,
	`CREATE TABLE IF NOT EXISTS blackboard_files (
		swarm_id TEXT NOT NULL,
		seq INTEGER NOT NULL,
		file TEXT NOT NULL,
		PRIMARY KEY (swarm_id, file, seq)
	);`,
}

// sqlStatePostgresDDL defines the PostgreSQL-native (BYTEA / BIGINT) equivalent of sqlStateDDL
// for NX-6 NECTERE_STORE_BACKEND=postgres deployments.
var sqlStatePostgresDDL = []string{
	`CREATE TABLE IF NOT EXISTS swarm_meta (
		swarm_id TEXT PRIMARY KEY,
		status TEXT NOT NULL,
		board_seq BIGINT NOT NULL,
		updated_at TEXT NOT NULL,
		meta_json BYTEA NOT NULL
	);`,
	`CREATE TABLE IF NOT EXISTS swarm_members (
		swarm_id TEXT NOT NULL,
		name TEXT NOT NULL,
		conv_id TEXT NOT NULL,
		role TEXT NOT NULL,
		state TEXT NOT NULL,
		last_read_seq BIGINT NOT NULL,
		last_seen_seq BIGINT NOT NULL,
		fork_source_conv_id TEXT NOT NULL DEFAULT '',
		fork_root_conv_id TEXT NOT NULL DEFAULT '',
		member_json BYTEA NOT NULL,
		PRIMARY KEY (swarm_id, name)
	);`,
	`CREATE TABLE IF NOT EXISTS swarm_tasks (
		swarm_id TEXT NOT NULL,
		name TEXT NOT NULL,
		status TEXT NOT NULL,
		assignee TEXT NOT NULL,
		generation BIGINT NOT NULL,
		task_json BYTEA NOT NULL,
		PRIMARY KEY (swarm_id, name)
	);`,
	`CREATE TABLE IF NOT EXISTS swarm_accords (
		swarm_id TEXT NOT NULL,
		gate_id TEXT NOT NULL,
		phase TEXT NOT NULL,
		accord_json BYTEA NOT NULL,
		PRIMARY KEY (swarm_id, gate_id)
	);`,
	`CREATE TABLE IF NOT EXISTS board_entries (
		swarm_id TEXT NOT NULL,
		seq BIGINT NOT NULL,
		kind TEXT NOT NULL,
		action TEXT NOT NULL,
		author TEXT NOT NULL,
		task_name TEXT NOT NULL,
		accord_gate_id TEXT NOT NULL,
		channel TEXT NOT NULL DEFAULT '',
		thread_id TEXT NOT NULL DEFAULT '',
		intent TEXT NOT NULL DEFAULT '',
		ttl_hops INTEGER NOT NULL DEFAULT 0,
		entry_json BYTEA NOT NULL,
		PRIMARY KEY (swarm_id, seq)
	);`,
	`CREATE INDEX IF NOT EXISTS idx_board_task ON board_entries (swarm_id, task_name, seq);`,
	`CREATE INDEX IF NOT EXISTS idx_board_kind ON board_entries (swarm_id, kind, action, seq);`,
	`CREATE INDEX IF NOT EXISTS idx_board_channel ON board_entries (swarm_id, channel, seq);`,
	`CREATE TABLE IF NOT EXISTS blackboard_entries (
		swarm_id TEXT NOT NULL,
		seq BIGINT NOT NULL,
		id TEXT NOT NULL,
		kind TEXT NOT NULL,
		domain TEXT NOT NULL,
		status TEXT NOT NULL,
		author TEXT NOT NULL,
		entry_sha256 TEXT NOT NULL,
		prev_sha256 TEXT NOT NULL,
		entry_json BYTEA NOT NULL,
		PRIMARY KEY (swarm_id, seq),
		UNIQUE (swarm_id, id)
	);`,
	`CREATE INDEX IF NOT EXISTS idx_bb_domain_kind ON blackboard_entries (swarm_id, domain, kind, status, seq);`,
	`CREATE TABLE IF NOT EXISTS blackboard_files (
		swarm_id TEXT NOT NULL,
		seq BIGINT NOT NULL,
		file TEXT NOT NULL,
		PRIMARY KEY (swarm_id, file, seq)
	);`,
}

func initSQLStateSchema(ctx context.Context, writeDB *sql.DB) error {
	return initSQLStateSchemaForDialect(ctx, writeDB, nex.SQLDialectSQLite)
}

func initSQLStateSchemaForDialect(ctx context.Context, writeDB *sql.DB, dialect nex.SQLDialect) error {
	if writeDB == nil {
		return errors.New("initSQLStateSchema: nil writeDB")
	}
	if dialect == "" {
		dialect = nex.SQLDialectSQLite
	}
	var ddl []string
	switch dialect {
	case nex.SQLDialectSQLite:
		ddl = sqlStateDDL
	case nex.SQLDialectPostgres:
		ddl = sqlStatePostgresDDL
	default:
		return fmt.Errorf("initSQLStateSchema: unsupported SQL dialect %q", dialect)
	}
	tx, err := writeDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin sql state schema tx: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()
	for _, stmt := range ddl {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("exec sql state ddl (%s): %w", dialect, err)
		}
	}
	if dialect == nex.SQLDialectPostgres {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE swarm_members ADD COLUMN IF NOT EXISTS fork_source_conv_id TEXT NOT NULL DEFAULT ''`); err != nil {
			return fmt.Errorf("migrate postgres swarm_members add fork_source_conv_id: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `ALTER TABLE swarm_members ADD COLUMN IF NOT EXISTS fork_root_conv_id TEXT NOT NULL DEFAULT ''`); err != nil {
			return fmt.Errorf("migrate postgres swarm_members add fork_root_conv_id: %w", err)
		}
	} else {
		if err := ensureSwarmMembersForkColumnsTx(ctx, tx); err != nil {
			return err
		}
		if err := ensureBlackboardFilesBackfillTx(ctx, tx); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit sql state schema tx: %w", err)
	}
	committed = true
	return nil
}

func ensureBlackboardFilesBackfillTx(ctx context.Context, tx *sql.Tx) error {
	var hasEntries int
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM blackboard_entries)`).Scan(&hasEntries); err != nil {
		return fmt.Errorf("check blackboard_entries for backfill: %w", err)
	}
	if hasEntries == 0 {
		return nil
	}
	var hasFiles int
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM blackboard_files)`).Scan(&hasFiles); err != nil {
		return fmt.Errorf("check blackboard_files for backfill: %w", err)
	}
	if hasFiles != 0 {
		return nil
	}
	type bbRow struct {
		swarmID string
		seq     uint64
		files   []string
	}
	rows, err := tx.QueryContext(ctx, `SELECT swarm_id, seq, entry_json FROM blackboard_entries`)
	if err != nil {
		return fmt.Errorf("scan blackboard_entries for files backfill: %w", err)
	}
	var pending []bbRow
	for rows.Next() {
		var sid string
		var seq int64
		var raw []byte
		if err := rows.Scan(&sid, &seq, &raw); err != nil {
			_ = rows.Close()
			return fmt.Errorf("scan blackboard_entries backfill row: %w", err)
		}
		var e BlackboardEntry
		if json.Unmarshal(raw, &e) == nil && len(e.Files) > 0 && seq > 0 {
			pending = append(pending, bbRow{swarmID: sid, seq: uint64(seq), files: e.Files})
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("iterate blackboard_entries backfill: %w", err)
	}
	_ = rows.Close()
	for _, item := range pending {
		if err := insertBlackboardFilesTx(ctx, tx, item.swarmID, item.seq, item.files); err != nil {
			return err
		}
	}
	return nil
}

func insertBlackboardFilesTx(ctx context.Context, tx *sql.Tx, swarmID string, seq uint64, files []string) error {
	if len(files) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(files))
	for _, f := range files {
		norm := normalizeBlackboardFilePath(f)
		if norm == "" {
			continue
		}
		if _, dup := seen[norm]; dup {
			continue
		}
		seen[norm] = struct{}{}
		if _, err := tx.ExecContext(ctx,
			`INSERT OR IGNORE INTO blackboard_files (swarm_id, seq, file) VALUES (?, ?, ?)`,
			swarmID, int64(seq), norm,
		); err != nil {
			return fmt.Errorf("insert blackboard_files seq=%d file=%q: %w", seq, norm, err)
		}
	}
	return nil
}

// prefixByteRange computes an exclusive [lo, hi) byte-order range for UTF-8 prefix matching
// under SQLite BINARY collation.
func prefixByteRange(prefix string) (lo, hi string, hasHi bool) {
	lo = prefix
	b := []byte(prefix)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] < 0xff {
			b[i]++
			return lo, string(b[:i+1]), true
		}
	}
	return lo, "", false
}

func ensureSwarmMembersForkColumnsTx(ctx context.Context, tx *sql.Tx) error {
	cols, err := sqliteTableColumnsTx(ctx, tx, "swarm_members")
	if err != nil {
		return err
	}
	if !cols["fork_source_conv_id"] {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE swarm_members ADD COLUMN fork_source_conv_id TEXT NOT NULL DEFAULT ''`); err != nil {
			return fmt.Errorf("migrate swarm_members add fork_source_conv_id: %w", err)
		}
	}
	if !cols["fork_root_conv_id"] {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE swarm_members ADD COLUMN fork_root_conv_id TEXT NOT NULL DEFAULT ''`); err != nil {
			return fmt.Errorf("migrate swarm_members add fork_root_conv_id: %w", err)
		}
	}
	return nil
}

func sqliteTableColumnsTx(ctx context.Context, tx *sql.Tx, table string) (map[string]bool, error) {
	rows, err := tx.QueryContext(ctx, fmt.Sprintf(`PRAGMA table_info(%s)`, table))
	if err != nil {
		return nil, fmt.Errorf("pragma table_info(%s): %w", table, err)
	}
	defer func() { _ = rows.Close() }()
	cols := make(map[string]bool)
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			return nil, fmt.Errorf("scan table_info(%s): %w", table, err)
		}
		cols[strings.ToLower(strings.TrimSpace(name))] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate table_info(%s): %w", table, err)
	}
	return cols, nil
}

// SwarmDirtySet tracks row-level dirty entities for a liveSwarm so SQLite WAL
// flushes upsert only modified rows (and cursor bumps execute a single UPDATE
// on swarm_members) instead of marshaling full 3-5 MB state.json snapshots.
type SwarmDirtySet struct {
	All            bool
	Meta           bool
	Members        map[string]struct{}
	CursorMembers  map[string]struct{} // cursor-only UPDATE (last_read_seq, last_seen_seq)
	DeletedMembers map[string]struct{}
	Tasks          map[string]struct{}
	DeletedTasks   map[string]struct{}
	Accords        map[string]struct{}
	DeletedAccords map[string]struct{}
}

// Empty reports whether no entity is marked dirty.
func (d SwarmDirtySet) Empty() bool {
	return !d.All &&
		!d.Meta &&
		len(d.Members) == 0 &&
		len(d.CursorMembers) == 0 &&
		len(d.DeletedMembers) == 0 &&
		len(d.Tasks) == 0 &&
		len(d.DeletedTasks) == 0 &&
		len(d.Accords) == 0 &&
		len(d.DeletedAccords) == 0
}

func (d *SwarmDirtySet) MarkAll() {
	d.All = true
}

func (d *SwarmDirtySet) MarkMeta() {
	d.Meta = true
}

func (d *SwarmDirtySet) MarkMember(name string) {
	if name == "" {
		return
	}
	if d.Members == nil {
		d.Members = make(map[string]struct{})
	}
	d.Members[name] = struct{}{}
	delete(d.DeletedMembers, name)
}

func (d *SwarmDirtySet) MarkMemberCursor(name string) {
	if name == "" {
		return
	}
	if d.CursorMembers == nil {
		d.CursorMembers = make(map[string]struct{})
	}
	d.CursorMembers[name] = struct{}{}
}

func (d *SwarmDirtySet) MarkDeletedMember(name string) {
	if name == "" {
		return
	}
	if d.DeletedMembers == nil {
		d.DeletedMembers = make(map[string]struct{})
	}
	d.DeletedMembers[name] = struct{}{}
	delete(d.Members, name)
	delete(d.CursorMembers, name)
}

func (d *SwarmDirtySet) MarkTask(name string) {
	if name == "" {
		return
	}
	if d.Tasks == nil {
		d.Tasks = make(map[string]struct{})
	}
	d.Tasks[name] = struct{}{}
	delete(d.DeletedTasks, name)
}

func (d *SwarmDirtySet) MarkDeletedTask(name string) {
	if name == "" {
		return
	}
	if d.DeletedTasks == nil {
		d.DeletedTasks = make(map[string]struct{})
	}
	d.DeletedTasks[name] = struct{}{}
	delete(d.Tasks, name)
}

func (d *SwarmDirtySet) MarkAccord(gateID string) {
	if gateID == "" {
		return
	}
	if d.Accords == nil {
		d.Accords = make(map[string]struct{})
	}
	d.Accords[gateID] = struct{}{}
	delete(d.DeletedAccords, gateID)
}

func (d *SwarmDirtySet) MarkDeletedAccord(gateID string) {
	if gateID == "" {
		return
	}
	if d.DeletedAccords == nil {
		d.DeletedAccords = make(map[string]struct{})
	}
	d.DeletedAccords[gateID] = struct{}{}
	delete(d.Accords, gateID)
}

func (d *SwarmDirtySet) Reset() {
	*d = SwarmDirtySet{}
}

// BoardPageQuery specifies indexed SQL/JSONL pagination and filtering options
// for board_entries reads.
type BoardPageQuery struct {
	SinceSeq     uint64
	Limit        int // <= 0 returns all matching rows
	TaskName     string
	Kind         string
	Kinds        []string
	Action       string
	Actions      []string
	Channel      string
	ThreadID     string
	Intent       string
	AccordGateID string
	Author       string
	// Tail, when true with SinceSeq == 0 and Limit > 0, returns the latest Limit
	// matching entries ordered ascending by seq.
	Tail bool
}

// SwarmStateStore abstracts durable persistence of a swarm's snapshot metadata,
// members, tasks, accords, board feed, and typed blackboard records.
type SwarmStateStore interface {
	BackendMode() string
	LoadSnapshot() (*SwarmSnapshot, error)
	SaveSnapshot(snap *SwarmSnapshot) error
	SaveDirty(snap *SwarmSnapshot, dirty SwarmDirtySet) error
	UpdateMemberCursor(snap *SwarmSnapshot, memberName string, lastReadSeq, lastSeenSeq uint64) error
	AppendBoard(entry BoardEntry) error
	ReadBoard(sinceSeq uint64, limit int) ([]BoardEntry, error)
	QueryBoard(q BoardPageQuery) ([]BoardEntry, error)
	BlackboardPersistence
}

type swarmDBProvider interface {
	AcquireSwarmDB(swarmID string, depth int) (*SwarmDBLease, error)
}

// NewSwarmStateStore resolves the SwarmStateStore for swarmDir/swarmID using
// the centralized fail-closed resolveSwarmBackendMode check shared with StoreBackend.
// PostgreSQL and custom non-sqlite drivers intentionally retain flatFileStateStore.
func NewSwarmStateStore(swarmDir, swarmID string, depth int, backend StoreBackend) (SwarmStateStore, error) {
	swarmDir = strings.TrimSpace(swarmDir)
	swarmID = strings.TrimSpace(swarmID)
	if swarmDir == "" {
		return nil, errors.New("NewSwarmStateStore: empty swarmDir")
	}

	switch b := backend.(type) {
	case *autoDetectStoreBackend:
		mode, err := resolveSwarmBackendMode(swarmDir, b.DefaultMode())
		if err != nil {
			return nil, err
		}
		switch mode {
		case StoreBackendLocal:
			return newFlatFileStateStore(swarmDir), nil
		case StoreBackendSQLite:
			sb, err := b.ensureSQLiteBackend()
			if err != nil {
				return nil, err
			}
			if !supportsSQLStateStore(sb) {
				return newFlatFileStateStore(swarmDir), nil
			}
			return newSQLStateStoreForDir(sb, swarmID, depth, swarmDir), nil
		default:
			return nil, fmt.Errorf("NewSwarmStateStore: unsupported resolved mode %q for %q", mode, swarmDir)
		}

	case *SQLStoreBackend:
		// Keep flatFileStateStore for PostgreSQL (sqlStateStore uses SQLite BLOB/? DDL).
		if b.dialect == nex.SQLDialectPostgres {
			return newFlatFileStateStore(swarmDir), nil
		}
		// Explicit sharedDB (NECTERE_SQL_DSN or caller-supplied *sql.DB).
		if b.sharedDB != nil {
			if !supportsSQLStateStore(b) {
				return newFlatFileStateStore(swarmDir), nil
			}
			return newSQLStateStore(b, swarmID, depth), nil
		}
		// Per-swarm SQLite files: enforce centralized fail-closed mode resolution
		// (forbids creating nexum.db when nexum/ exists and fails on split-brain).
		mode, err := resolveSwarmBackendMode(swarmDir, StoreBackendSQLite)
		if err != nil {
			return nil, err
		}
		if mode != StoreBackendSQLite {
			return nil, fmt.Errorf("refusing to open sqlStateStore in %q: existing %s backend detected", swarmDir, mode)
		}
		if !supportsSQLStateStore(b) {
			return newFlatFileStateStore(swarmDir), nil
		}
		return newSQLStateStoreForDir(b, swarmID, depth, swarmDir), nil

	default:
		// LocalEncryptedBackend or custom non-SQL StoreBackend.
		mode, err := resolveSwarmBackendMode(swarmDir, StoreBackendLocal)
		if err != nil {
			return nil, err
		}
		if mode != StoreBackendLocal {
			return nil, fmt.Errorf("refusing to open flatFileStateStore in %q: existing %s backend detected", swarmDir, mode)
		}
		return newFlatFileStateStore(swarmDir), nil
	}
}

// supportsSQLStateStore reports whether SQLStoreBackend targets a real SQLite driver
// capable of executing sqlStateStore DDL/DML (as opposed to PostgreSQL or minimal
// in-process mock SQL drivers that only emulate nex_checkpoints).
func supportsSQLStateStore(b *SQLStoreBackend) bool {
	if b == nil || b.dialect != nex.SQLDialectSQLite {
		return false
	}
	return b.driver == "" || b.driver == "sqlite" || b.driver == "sqlite3"
}

// --- flatFileStateStore (compatible with compact state.json + board.jsonl + blackboard.jsonl) ---

type flatFileStateStore struct {
	mu         sync.Mutex
	dir        string
	statePath  string
	boardPath  string
	blackboard *JSONLBlackboardPersistence
}

var (
	_ SwarmStateStore       = (*flatFileStateStore)(nil)
	_ BlackboardPersistence = (*flatFileStateStore)(nil)
)

func newFlatFileStateStore(swarmDir string) *flatFileStateStore {
	return &flatFileStateStore{
		dir:        swarmDir,
		statePath:  filepath.Join(swarmDir, "state.json"),
		boardPath:  filepath.Join(swarmDir, "board.jsonl"),
		blackboard: NewJSONLBlackboardPersistence(filepath.Join(swarmDir, "blackboard.jsonl")),
	}
}

func (s *flatFileStateStore) BackendMode() string {
	return StoreBackendLocal
}

func (s *flatFileStateStore) LoadSnapshot() (*SwarmSnapshot, error) {
	if s == nil {
		return nil, errors.New("nil flatFileStateStore")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, err := os.ReadFile(s.statePath)
	if err != nil {
		return nil, err
	}
	var st SwarmSnapshot
	if err := json.Unmarshal(raw, &st); err != nil {
		return nil, fmt.Errorf("unmarshal state.json: %w", err)
	}
	normalizeLoadedSnapshot(&st)
	return &st, nil
}

func (s *flatFileStateStore) SaveSnapshot(snap *SwarmSnapshot) error {
	if s == nil {
		return errors.New("nil flatFileStateStore")
	}
	if snap == nil {
		return errors.New("nil SwarmSnapshot")
	}
	raw, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := os.MkdirAll(s.dir, 0o700); err != nil {
		return err
	}
	tmp := fmt.Sprintf("%s.tmp.%d.%d", s.statePath, os.Getpid(), stateTmpSeq.Add(1))
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, s.statePath); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

func (s *flatFileStateStore) SaveDirty(snap *SwarmSnapshot, dirty SwarmDirtySet) error {
	if dirty.Empty() {
		return nil
	}
	return s.SaveSnapshot(snap)
}

func (s *flatFileStateStore) UpdateMemberCursor(snap *SwarmSnapshot, memberName string, lastReadSeq, lastSeenSeq uint64) error {
	if snap == nil {
		return errors.New("flatFileStateStore.UpdateMemberCursor requires non-nil snapshot")
	}
	if mem := snap.Members[memberName]; mem != nil {
		mem.LastReadSeq = lastReadSeq
		mem.LastSeenPromptSeq = lastSeenSeq
	}
	return s.SaveSnapshot(snap)
}

func (s *flatFileStateStore) AppendBoard(entry BoardEntry) error {
	if s == nil {
		return errors.New("nil flatFileStateStore")
	}
	if entry.Timestamp.IsZero() {
		entry.Timestamp = time.Now().UTC()
	}
	raw, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := os.MkdirAll(s.dir, 0o700); err != nil {
		return err
	}
	f, err := os.OpenFile(s.boardPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	_, wErr := f.Write(append(raw, '\n'))
	cErr := f.Close()
	if wErr != nil {
		return wErr
	}
	return cErr
}

func (s *flatFileStateStore) ReadBoard(sinceSeq uint64, limit int) ([]BoardEntry, error) {
	return s.QueryBoard(BoardPageQuery{SinceSeq: sinceSeq, Limit: limit})
}

func (s *flatFileStateStore) QueryBoard(q BoardPageQuery) ([]BoardEntry, error) {
	if s == nil {
		return nil, errors.New("nil flatFileStateStore")
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	f, err := os.Open(s.boardPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var all []BoardEntry
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var e BoardEntry
		if json.Unmarshal([]byte(line), &e) == nil {
			all = append(all, e)
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return filterBoardEntries(all, q), nil
}

func (s *flatFileStateStore) LoadBlackboard(swarmID string) ([]BlackboardEntry, error) {
	return s.blackboard.LoadBlackboard(swarmID)
}

func (s *flatFileStateStore) AppendBlackboard(swarmID string, entry BlackboardEntry) error {
	return s.blackboard.AppendBlackboard(swarmID, entry)
}

func (s *flatFileStateStore) QueryBlackboard(swarmID string, q BlackboardQuery) ([]BlackboardEntry, error) {
	return s.blackboard.QueryBlackboard(swarmID, q)
}

func filterBoardEntries(all []BoardEntry, q BoardPageQuery) []BoardEntry {
	taskFilter := strings.TrimSpace(q.TaskName)
	kindFilter := strings.ToLower(strings.TrimSpace(q.Kind))
	var kindsFilter []string
	for _, k := range q.Kinds {
		if ck := strings.ToLower(strings.TrimSpace(k)); ck != "" {
			kindsFilter = append(kindsFilter, ck)
		}
	}
	actionFilter := strings.ToLower(strings.TrimSpace(q.Action))
	var actionsFilter []string
	for _, a := range q.Actions {
		if ca := strings.ToLower(strings.TrimSpace(a)); ca != "" {
			actionsFilter = append(actionsFilter, ca)
		}
	}
	channelFilter := strings.TrimSpace(q.Channel)
	threadFilter := strings.TrimSpace(q.ThreadID)
	intentFilter := strings.ToLower(strings.TrimSpace(q.Intent))
	accordFilter := strings.TrimSpace(q.AccordGateID)
	authorFilter := strings.TrimSpace(q.Author)

	matches := func(e BoardEntry) bool {
		if q.SinceSeq > 0 && e.Seq <= q.SinceSeq {
			return false
		}
		if taskFilter != "" && !strings.EqualFold(e.TaskName, taskFilter) {
			return false
		}
		if kindFilter != "" && !strings.EqualFold(e.Kind, kindFilter) {
			return false
		}
		if len(kindsFilter) > 0 && !slices.Contains(kindsFilter, strings.ToLower(e.Kind)) {
			return false
		}
		if actionFilter != "" && !strings.EqualFold(e.Action, actionFilter) {
			return false
		}
		if len(actionsFilter) > 0 && !slices.Contains(actionsFilter, strings.ToLower(e.Action)) {
			return false
		}
		if accordFilter != "" && !strings.EqualFold(e.AccordGateID, accordFilter) {
			return false
		}
		if authorFilter != "" && !strings.EqualFold(e.Author, authorFilter) {
			return false
		}
		if channelFilter != "" || threadFilter != "" || intentFilter != "" {
			ch, th, intent, _ := boardEntryRoutingCols(e)
			if channelFilter != "" && ch != channelFilter {
				return false
			}
			if threadFilter != "" && th != threadFilter {
				return false
			}
			if intentFilter != "" && strings.ToLower(intent) != intentFilter {
				return false
			}
		}
		return true
	}

	if q.Tail && q.SinceSeq == 0 && q.Limit > 0 {
		var out []BoardEntry
		for i := len(all) - 1; i >= 0; i-- {
			if matches(all[i]) {
				out = append(out, all[i])
				if len(out) >= q.Limit {
					break
				}
			}
		}
		slices.Reverse(out)
		return out
	}

	var out []BoardEntry
	for _, e := range all {
		if !matches(e) {
			continue
		}
		out = append(out, e)
		if q.Limit > 0 && len(out) >= q.Limit {
			break
		}
	}
	return out
}

// --- sqlStateStore (row-level SQLite WAL persistence, zero cached *sql.DB pointers) ---

// sqlStateStore implements SwarmStateStore and BlackboardPersistence over per-swarm
// SQLite WAL databases. It intentionally NEVER caches raw *sql.DB pointers: every
// operation resolves writeDB/readDB through an active ref-counted SwarmDBLease.
// Callers MUST NOT nest a sqlStateStore write transaction around a nex store write
// transaction (or vice versa) on the single-connection writeDB pool.
type sqlStateStore struct {
	provider swarmDBProvider
	swarmID  string
	depth    int
	dbPath   string
}

var (
	_ SwarmStateStore       = (*sqlStateStore)(nil)
	_ BlackboardPersistence = (*sqlStateStore)(nil)
)

func newSQLStateStore(provider swarmDBProvider, swarmID string, depth int) *sqlStateStore {
	if depth < 0 {
		depth = 0
	}
	sid := strings.TrimSpace(swarmID)
	var dbPath string
	if sb, ok := provider.(*SQLStoreBackend); ok && sb != nil {
		if sb.sharedDB == nil && sb.baseDir != "" && sid != "" {
			dbPath = filepath.Join(sb.baseDir, sid, "nexum.db")
		} else if sb.sharedDB != nil && sb.dsn != "" {
			dbPath = sqlitePathFromDSN(sb.dsn)
		}
	}
	return &sqlStateStore{
		provider: provider,
		swarmID:  sid,
		depth:    depth,
		dbPath:   dbPath,
	}
}

func newSQLStateStoreForDir(provider swarmDBProvider, swarmID string, depth int, swarmDir string) *sqlStateStore {
	st := newSQLStateStore(provider, swarmID, depth)
	if swarmDir != "" {
		if sb, ok := provider.(*SQLStoreBackend); !ok || sb == nil || sb.sharedDB == nil {
			st.dbPath = filepath.Join(swarmDir, "nexum.db")
		}
	}
	return st
}

func (s *sqlStateStore) BackendMode() string {
	return StoreBackendSQLite
}

func (s *sqlStateStore) acquireLease() (*SwarmDBLease, error) {
	if s == nil || s.provider == nil {
		return nil, errors.New("sqlStateStore has nil db provider")
	}
	if s.swarmID == "" {
		return nil, errors.New("sqlStateStore has empty swarmID")
	}
	return s.provider.AcquireSwarmDB(s.swarmID, s.depth)
}

func (s *sqlStateStore) resolveSwarmID(arg string) (string, error) {
	arg = strings.TrimSpace(arg)
	if arg == "" {
		arg = s.swarmID
	}
	if arg == "" {
		return "", errors.New("sqlStateStore: empty swarm_id")
	}
	if s.swarmID != "" && arg != s.swarmID {
		return "", fmt.Errorf("sqlStateStore: swarm_id %q does not match bound %q", arg, s.swarmID)
	}
	return arg, nil
}

// LoadSnapshot loads the complete SwarmSnapshot from readDB inside a single
// read-only WAL transaction for point-in-time consistency across all four tables.
func (s *sqlStateStore) LoadSnapshot() (*SwarmSnapshot, error) {
	lease, err := s.acquireLease()
	if err != nil {
		return nil, err
	}
	defer func() { _ = lease.Release() }()
	return s.LoadSnapshotWithLease(lease)
}

// LoadSnapshotWithLease loads the SwarmSnapshot using an already-held SwarmDBLease.
func (s *sqlStateStore) LoadSnapshotWithLease(lease *SwarmDBLease) (*SwarmSnapshot, error) {
	if lease == nil || lease.ReadDB() == nil {
		return nil, errors.New("sqlStateStore.LoadSnapshotWithLease: nil readDB")
	}
	ctx, cancel := context.WithTimeout(context.Background(), sqlStateOpTimeout)
	defer cancel()

	tx, err := lease.ReadDB().BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("begin read snapshot tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	exists, err := sqliteTableExistsTx(ctx, tx, "swarm_meta")
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, os.ErrNotExist
	}

	var status string
	var boardSeq int64
	var updatedAtStr string
	var metaJSON []byte
	err = tx.QueryRowContext(ctx,
		`SELECT status, board_seq, updated_at, meta_json FROM swarm_meta WHERE swarm_id = ?`,
		s.swarmID,
	).Scan(&status, &boardSeq, &updatedAtStr, &metaJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, os.ErrNotExist
	}
	if err != nil {
		return nil, fmt.Errorf("query swarm_meta for %q: %w", s.swarmID, err)
	}

	var snap SwarmSnapshot
	if err := json.Unmarshal(metaJSON, &snap); err != nil {
		return nil, fmt.Errorf("unmarshal swarm_meta for %q: %w", s.swarmID, err)
	}
	snap.SwarmID = s.swarmID
	snap.Status = status
	if boardSeq >= 0 {
		snap.BoardSeq = uint64(boardSeq)
	}
	if ts, parseErr := time.Parse(time.RFC3339Nano, updatedAtStr); parseErr == nil {
		snap.UpdatedAt = ts
	}
	normalizeLoadedSnapshot(&snap)

	// Hydrate swarm_members, overlaying authoritative last_read_seq/last_seen_seq and
	// immutable fork_source_conv_id/fork_root_conv_id columns (handling pre-migration DBs).
	memberCols, err := sqliteTableColumnsTx(ctx, tx, "swarm_members")
	if err != nil {
		return nil, err
	}
	hasForkCols := memberCols["fork_source_conv_id"] && memberCols["fork_root_conv_id"]
	memberQuery := `SELECT name, last_read_seq, last_seen_seq, member_json FROM swarm_members WHERE swarm_id = ?`
	if hasForkCols {
		memberQuery = `SELECT name, last_read_seq, last_seen_seq, fork_source_conv_id, fork_root_conv_id, member_json FROM swarm_members WHERE swarm_id = ?`
	}
	memRows, err := tx.QueryContext(ctx, memberQuery, s.swarmID)
	if err != nil {
		return nil, fmt.Errorf("query swarm_members for %q: %w", s.swarmID, err)
	}
	for memRows.Next() {
		var name string
		var lastRead, lastSeen int64
		var forkSrc, forkRoot string
		var raw []byte
		if hasForkCols {
			if err := memRows.Scan(&name, &lastRead, &lastSeen, &forkSrc, &forkRoot, &raw); err != nil {
				_ = memRows.Close()
				return nil, fmt.Errorf("scan swarm_members: %w", err)
			}
		} else {
			if err := memRows.Scan(&name, &lastRead, &lastSeen, &raw); err != nil {
				_ = memRows.Close()
				return nil, fmt.Errorf("scan swarm_members: %w", err)
			}
		}
		var mem MemberRecord
		if err := json.Unmarshal(raw, &mem); err != nil {
			_ = memRows.Close()
			return nil, fmt.Errorf("unmarshal member %q: %w", name, err)
		}
		if mem.Name == "" {
			mem.Name = name
		}
		if lastRead >= 0 {
			mem.LastReadSeq = uint64(lastRead)
		}
		if lastSeen >= 0 {
			mem.LastSeenPromptSeq = uint64(lastSeen)
		}
		if strings.TrimSpace(forkSrc) != "" {
			mem.ForkSourceConvID = strings.TrimSpace(forkSrc)
		}
		if strings.TrimSpace(forkRoot) != "" {
			mem.ForkRootConvID = strings.TrimSpace(forkRoot)
		}
		cp := mem
		snap.Members[mem.Name] = &cp
	}
	if err := memRows.Err(); err != nil {
		_ = memRows.Close()
		return nil, fmt.Errorf("iterate swarm_members: %w", err)
	}
	_ = memRows.Close()

	// Hydrate swarm_tasks.
	taskRows, err := tx.QueryContext(ctx,
		`SELECT name, task_json FROM swarm_tasks WHERE swarm_id = ?`,
		s.swarmID,
	)
	if err != nil {
		return nil, fmt.Errorf("query swarm_tasks for %q: %w", s.swarmID, err)
	}
	for taskRows.Next() {
		var name string
		var raw []byte
		if err := taskRows.Scan(&name, &raw); err != nil {
			_ = taskRows.Close()
			return nil, fmt.Errorf("scan swarm_tasks: %w", err)
		}
		var tr TaskRecord
		if err := json.Unmarshal(raw, &tr); err != nil {
			_ = taskRows.Close()
			return nil, fmt.Errorf("unmarshal task %q: %w", name, err)
		}
		if tr.Name == "" {
			tr.Name = name
		}
		cp := tr
		snap.Tasks[tr.Name] = &cp
	}
	if err := taskRows.Err(); err != nil {
		_ = taskRows.Close()
		return nil, fmt.Errorf("iterate swarm_tasks: %w", err)
	}
	_ = taskRows.Close()

	// Hydrate swarm_accords.
	accRows, err := tx.QueryContext(ctx,
		`SELECT gate_id, accord_json FROM swarm_accords WHERE swarm_id = ?`,
		s.swarmID,
	)
	if err != nil {
		return nil, fmt.Errorf("query swarm_accords for %q: %w", s.swarmID, err)
	}
	for accRows.Next() {
		var gid string
		var raw []byte
		if err := accRows.Scan(&gid, &raw); err != nil {
			_ = accRows.Close()
			return nil, fmt.Errorf("scan swarm_accords: %w", err)
		}
		var ac AccordRecord
		if err := json.Unmarshal(raw, &ac); err != nil {
			_ = accRows.Close()
			return nil, fmt.Errorf("unmarshal accord %q: %w", gid, err)
		}
		if ac.GateID == "" {
			ac.GateID = gid
		}
		cp := ac
		snap.Accords[ac.GateID] = &cp
	}
	if err := accRows.Err(); err != nil {
		_ = accRows.Close()
		return nil, fmt.Errorf("iterate swarm_accords: %w", err)
	}
	_ = accRows.Close()

	return &snap, nil
}

// SaveSnapshot persists all tables for snap in a single writeDB transaction.
func (s *sqlStateStore) SaveSnapshot(snap *SwarmSnapshot) error {
	return s.SaveDirty(snap, SwarmDirtySet{All: true})
}

// SaveDirty persists only the dirty subsets of snap in a single writeDB transaction.
func (s *sqlStateStore) SaveDirty(snap *SwarmSnapshot, dirty SwarmDirtySet) error {
	if dirty.Empty() {
		return nil
	}
	lease, err := s.acquireLease()
	if err != nil {
		return err
	}
	defer func() { _ = lease.Release() }()
	return s.SaveDirtyWithLease(lease, snap, dirty)
}

// SaveDirtyWithLease persists only the dirty subsets of snap using an already-held SwarmDBLease.
func (s *sqlStateStore) SaveDirtyWithLease(lease *SwarmDBLease, snap *SwarmSnapshot, dirty SwarmDirtySet) (retErr error) {
	if dirty.Empty() {
		return nil
	}
	if snap == nil {
		return errors.New("sqlStateStore.SaveDirty: nil SwarmSnapshot")
	}
	if lease == nil || lease.WriteDB() == nil {
		return errors.New("sqlStateStore.SaveDirty: nil writeDB")
	}
	swarmID, err := s.resolveSwarmID(snap.SwarmID)
	if err != nil {
		return err
	}

	start := time.Now()
	defer func() {
		recordSQLiteWALFlush("wal_save_dirty", start, retErr)
		if retErr == nil {
			s.observeDBSize(lease)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), sqlStateOpTimeout)
	defer cancel()
	if err := lease.EnsureStateSchema(ctx); err != nil {
		return err
	}

	tx, err := lease.WriteDB().BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin save dirty tx: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	if dirty.All {
		if err := upsertMetaTx(ctx, tx, swarmID, snap); err != nil {
			return err
		}
		if err := syncAllMembersTx(ctx, tx, swarmID, snap.Members); err != nil {
			return err
		}
		if err := syncAllTasksTx(ctx, tx, swarmID, snap.Tasks); err != nil {
			return err
		}
		if err := syncAllAccordsTx(ctx, tx, swarmID, snap.Accords); err != nil {
			return err
		}
	} else {
		if dirty.Meta {
			if err := upsertMetaTx(ctx, tx, swarmID, snap); err != nil {
				return err
			}
		}
		for _, name := range sortedKeys(dirty.DeletedMembers) {
			if _, err := tx.ExecContext(ctx, `DELETE FROM swarm_members WHERE swarm_id = ? AND name = ?`, swarmID, name); err != nil {
				return fmt.Errorf("delete member %q: %w", name, err)
			}
		}
		for _, name := range sortedKeys(dirty.Members) {
			mem := snap.Members[name]
			if mem == nil {
				if _, err := tx.ExecContext(ctx, `DELETE FROM swarm_members WHERE swarm_id = ? AND name = ?`, swarmID, name); err != nil {
					return fmt.Errorf("delete absent member %q: %w", name, err)
				}
				continue
			}
			if err := upsertMemberTx(ctx, tx, swarmID, name, mem); err != nil {
				return err
			}
		}
		for _, name := range sortedKeys(dirty.CursorMembers) {
			if _, full := dirty.Members[name]; full {
				continue
			}
			if _, del := dirty.DeletedMembers[name]; del {
				continue
			}
			mem := snap.Members[name]
			if mem == nil {
				continue
			}
			res, err := tx.ExecContext(ctx,
				`UPDATE swarm_members SET last_read_seq = ?, last_seen_seq = ? WHERE swarm_id = ? AND name = ?`,
				int64(mem.LastReadSeq), int64(mem.LastSeenPromptSeq), swarmID, name,
			)
			if err != nil {
				return fmt.Errorf("update cursor for member %q: %w", name, err)
			}
			if rows, rErr := res.RowsAffected(); rErr == nil && rows == 0 {
				if err := upsertMemberTx(ctx, tx, swarmID, name, mem); err != nil {
					return err
				}
			}
		}

		for _, name := range sortedKeys(dirty.DeletedTasks) {
			if _, err := tx.ExecContext(ctx, `DELETE FROM swarm_tasks WHERE swarm_id = ? AND name = ?`, swarmID, name); err != nil {
				return fmt.Errorf("delete task %q: %w", name, err)
			}
		}
		for _, name := range sortedKeys(dirty.Tasks) {
			tr := snap.Tasks[name]
			if tr == nil {
				if _, err := tx.ExecContext(ctx, `DELETE FROM swarm_tasks WHERE swarm_id = ? AND name = ?`, swarmID, name); err != nil {
					return fmt.Errorf("delete absent task %q: %w", name, err)
				}
				continue
			}
			if err := upsertTaskTx(ctx, tx, swarmID, name, tr); err != nil {
				return err
			}
		}

		for _, gid := range sortedKeys(dirty.DeletedAccords) {
			if _, err := tx.ExecContext(ctx, `DELETE FROM swarm_accords WHERE swarm_id = ? AND gate_id = ?`, swarmID, gid); err != nil {
				return fmt.Errorf("delete accord %q: %w", gid, err)
			}
		}
		for _, gid := range sortedKeys(dirty.Accords) {
			ac := snap.Accords[gid]
			if ac == nil {
				if _, err := tx.ExecContext(ctx, `DELETE FROM swarm_accords WHERE swarm_id = ? AND gate_id = ?`, swarmID, gid); err != nil {
					return fmt.Errorf("delete absent accord %q: %w", gid, err)
				}
				continue
			}
			if err := upsertAccordTx(ctx, tx, swarmID, gid, ac); err != nil {
				return err
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit save dirty tx: %w", err)
	}
	committed = true
	return nil
}

// UpdateMemberCursor executes a fast cursor-only UPDATE on swarm_members without
// rewriting swarm_meta or member_json. Falls back to full member upsert only if
// the member row does not yet exist and snap provides the MemberRecord.
func (s *sqlStateStore) UpdateMemberCursor(snap *SwarmSnapshot, memberName string, lastReadSeq, lastSeenSeq uint64) error {
	lease, err := s.acquireLease()
	if err != nil {
		return err
	}
	defer func() { _ = lease.Release() }()
	return s.UpdateMemberCursorWithLease(lease, snap, memberName, lastReadSeq, lastSeenSeq)
}

// UpdateMemberCursorWithLease executes a fast cursor-only UPDATE using an active SwarmDBLease.
func (s *sqlStateStore) UpdateMemberCursorWithLease(lease *SwarmDBLease, snap *SwarmSnapshot, memberName string, lastReadSeq, lastSeenSeq uint64) (retErr error) {
	if lease == nil || lease.WriteDB() == nil {
		return errors.New("sqlStateStore.UpdateMemberCursor: nil writeDB")
	}
	memberName = strings.TrimSpace(memberName)
	if memberName == "" {
		return errors.New("sqlStateStore.UpdateMemberCursor: empty memberName")
	}
	start := time.Now()
	defer func() {
		recordSQLiteWALFlush("wal_update_cursor", start, retErr)
		if retErr == nil {
			s.observeDBSize(lease)
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), sqlStateOpTimeout)
	defer cancel()
	if err := lease.EnsureStateSchema(ctx); err != nil {
		return err
	}

	res, err := lease.WriteDB().ExecContext(ctx,
		`UPDATE swarm_members SET last_read_seq = ?, last_seen_seq = ? WHERE swarm_id = ? AND name = ?`,
		int64(lastReadSeq), int64(lastSeenSeq), s.swarmID, memberName,
	)
	if err != nil {
		return fmt.Errorf("update member cursor %q: %w", memberName, err)
	}
	if rows, rErr := res.RowsAffected(); rErr == nil && rows == 0 && snap != nil {
		if mem := snap.Members[memberName]; mem != nil {
			cp := *mem
			cp.LastReadSeq = lastReadSeq
			cp.LastSeenPromptSeq = lastSeenSeq
			tx, txErr := lease.WriteDB().BeginTx(ctx, nil)
			if txErr != nil {
				return txErr
			}
			if uErr := upsertMemberTx(ctx, tx, s.swarmID, memberName, &cp); uErr != nil {
				_ = tx.Rollback()
				return uErr
			}
			return tx.Commit()
		}
	}
	return nil
}

// AppendBoard inserts one indexed board entry into board_entries on writeDB.
func (s *sqlStateStore) AppendBoard(entry BoardEntry) error {
	lease, err := s.acquireLease()
	if err != nil {
		return err
	}
	defer func() { _ = lease.Release() }()
	return s.AppendBoardWithLease(lease, entry)
}

// AppendBoardWithLease inserts one board entry using an active SwarmDBLease.
func (s *sqlStateStore) AppendBoardWithLease(lease *SwarmDBLease, entry BoardEntry) (retErr error) {
	if lease == nil || lease.WriteDB() == nil {
		return errors.New("sqlStateStore.AppendBoard: nil writeDB")
	}
	if entry.Timestamp.IsZero() {
		entry.Timestamp = time.Now().UTC()
	}
	raw, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("marshal board entry: %w", err)
	}
	channel, threadID, intent, ttlHops := boardEntryRoutingCols(entry)

	start := time.Now()
	defer func() {
		recordSQLiteWALFlush("wal_append_board", start, retErr)
		if retErr == nil {
			s.observeDBSize(lease)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), sqlStateOpTimeout)
	defer cancel()
	if err := lease.EnsureStateSchema(ctx); err != nil {
		return err
	}

	_, err = lease.WriteDB().ExecContext(ctx,
		`INSERT INTO board_entries (
			swarm_id, seq, kind, action, author, task_name, accord_gate_id,
			channel, thread_id, intent, ttl_hops, entry_json
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(swarm_id, seq) DO UPDATE SET
			kind = excluded.kind,
			action = excluded.action,
			author = excluded.author,
			task_name = excluded.task_name,
			accord_gate_id = excluded.accord_gate_id,
			channel = excluded.channel,
			thread_id = excluded.thread_id,
			intent = excluded.intent,
			ttl_hops = excluded.ttl_hops,
			entry_json = excluded.entry_json`,
		s.swarmID, int64(entry.Seq), entry.Kind, entry.Action, entry.Author,
		entry.TaskName, entry.AccordGateID, channel, threadID, intent, ttlHops, raw,
	)
	if err != nil {
		return fmt.Errorf("insert board entry seq=%d: %w", entry.Seq, err)
	}
	return nil
}

// ReadBoard returns paginated board entries with seq > sinceSeq in ascending order.
func (s *sqlStateStore) ReadBoard(sinceSeq uint64, limit int) ([]BoardEntry, error) {
	return s.QueryBoard(BoardPageQuery{SinceSeq: sinceSeq, Limit: limit})
}

// QueryBoard executes an indexed paginated read on readDB.
func (s *sqlStateStore) QueryBoard(q BoardPageQuery) ([]BoardEntry, error) {
	lease, err := s.acquireLease()
	if err != nil {
		return nil, err
	}
	defer func() { _ = lease.Release() }()
	return s.QueryBoardWithLease(lease, q)
}

func (s *sqlStateStore) buildBoardWhereSQL(q BoardPageQuery) (string, []any) {
	var where []string
	var args []any
	where = append(where, "swarm_id = ?")
	args = append(args, s.swarmID)

	if q.SinceSeq > 0 {
		where = append(where, "seq > ?")
		args = append(args, int64(q.SinceSeq))
	}
	if v := strings.TrimSpace(q.TaskName); v != "" {
		where = append(where, "task_name = ?")
		args = append(args, v)
	}
	if v := strings.TrimSpace(q.Kind); v != "" {
		where = append(where, "kind = ?")
		args = append(args, v)
	} else if len(q.Kinds) > 0 {
		phs := make([]string, 0, len(q.Kinds))
		for _, k := range q.Kinds {
			if ck := strings.ToLower(strings.TrimSpace(k)); ck != "" {
				phs = append(phs, "?")
				args = append(args, ck)
			}
		}
		if len(phs) > 0 {
			where = append(where, "kind IN ("+strings.Join(phs, ",")+")")
		}
	}
	if v := strings.TrimSpace(q.Action); v != "" {
		where = append(where, "action = ?")
		args = append(args, v)
	} else if len(q.Actions) > 0 {
		phs := make([]string, 0, len(q.Actions))
		for _, a := range q.Actions {
			if ca := strings.ToLower(strings.TrimSpace(a)); ca != "" {
				phs = append(phs, "?")
				args = append(args, ca)
			}
		}
		if len(phs) > 0 {
			where = append(where, "action IN ("+strings.Join(phs, ",")+")")
		}
	}
	if v := strings.TrimSpace(q.Channel); v != "" {
		where = append(where, "channel = ?")
		args = append(args, v)
	}
	if v := strings.TrimSpace(q.ThreadID); v != "" {
		where = append(where, "thread_id = ?")
		args = append(args, v)
	}
	if v := strings.TrimSpace(q.Intent); v != "" {
		where = append(where, "intent = ?")
		args = append(args, strings.ToLower(v))
	}
	if v := strings.TrimSpace(q.AccordGateID); v != "" {
		where = append(where, "accord_gate_id = ?")
		args = append(args, v)
	}
	if v := strings.TrimSpace(q.Author); v != "" {
		where = append(where, "author = ?")
		args = append(args, v)
	}
	return strings.Join(where, " AND "), args
}

// CountBoardWithLease returns the total number of matching board entries using an active SwarmDBLease.
func (s *sqlStateStore) CountBoardWithLease(lease *SwarmDBLease, q BoardPageQuery) (int, error) {
	if lease == nil || lease.ReadDB() == nil {
		return 0, errors.New("sqlStateStore.CountBoard: nil readDB")
	}
	ctx, cancel := context.WithTimeout(context.Background(), sqlStateOpTimeout)
	defer cancel()

	exists, err := sqliteTableExistsDB(ctx, lease.ReadDB(), "board_entries")
	if err != nil {
		return 0, err
	}
	if !exists {
		return 0, nil
	}
	whereSQL, args := s.buildBoardWhereSQL(q)
	var count int
	if err := lease.ReadDB().QueryRowContext(ctx, "SELECT COUNT(*) FROM board_entries WHERE "+whereSQL, args...).Scan(&count); err != nil {
		return 0, fmt.Errorf("count board_entries: %w", err)
	}
	return count, nil
}

// QueryBoardWithLease executes an indexed paginated board read using an active SwarmDBLease.
func (s *sqlStateStore) QueryBoardWithLease(lease *SwarmDBLease, q BoardPageQuery) ([]BoardEntry, error) {
	if lease == nil || lease.ReadDB() == nil {
		return nil, errors.New("sqlStateStore.QueryBoard: nil readDB")
	}
	ctx, cancel := context.WithTimeout(context.Background(), sqlStateOpTimeout)
	defer cancel()

	exists, err := sqliteTableExistsDB(ctx, lease.ReadDB(), "board_entries")
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, nil
	}

	whereSQL, args := s.buildBoardWhereSQL(q)

	tailMode := q.Tail && q.SinceSeq == 0 && q.Limit > 0
	orderDir := "ASC"
	if tailMode {
		orderDir = "DESC"
	}

	query := "SELECT entry_json FROM board_entries WHERE " + whereSQL + " ORDER BY seq " + orderDir
	if q.Limit > 0 {
		query += " LIMIT ?"
		args = append(args, q.Limit)
	}

	rows, err := lease.ReadDB().QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query board_entries: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []BoardEntry
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, fmt.Errorf("scan board_entries: %w", err)
		}
		var e BoardEntry
		if err := json.Unmarshal(raw, &e); err != nil {
			return nil, fmt.Errorf("unmarshal board entry: %w", err)
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate board_entries: %w", err)
	}
	if tailMode {
		slices.Reverse(out)
	}
	return out, nil
}

// --- BlackboardPersistence implementation on sqlStateStore ---

// LoadBlackboard loads all blackboard entries for swarmID in ascending seq order from readDB.
func (s *sqlStateStore) LoadBlackboard(swarmID string) ([]BlackboardEntry, error) {
	sid, err := s.resolveSwarmID(swarmID)
	if err != nil {
		return nil, err
	}
	lease, err := s.acquireLease()
	if err != nil {
		return nil, err
	}
	defer func() { _ = lease.Release() }()
	return s.loadBlackboardWithLease(lease, sid)
}

func (s *sqlStateStore) loadBlackboardWithLease(lease *SwarmDBLease, swarmID string) ([]BlackboardEntry, error) {
	if lease == nil || lease.ReadDB() == nil {
		return nil, errors.New("sqlStateStore.LoadBlackboard: nil readDB")
	}
	ctx, cancel := context.WithTimeout(context.Background(), sqlStateOpTimeout)
	defer cancel()

	exists, err := sqliteTableExistsDB(ctx, lease.ReadDB(), "blackboard_entries")
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, nil
	}

	rows, err := lease.ReadDB().QueryContext(ctx,
		`SELECT entry_json FROM blackboard_entries WHERE swarm_id = ? ORDER BY seq ASC`,
		swarmID,
	)
	if err != nil {
		return nil, fmt.Errorf("query blackboard_entries: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []BlackboardEntry
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, fmt.Errorf("scan blackboard_entries: %w", err)
		}
		var e BlackboardEntry
		if err := json.Unmarshal(raw, &e); err != nil {
			return nil, fmt.Errorf("unmarshal blackboard entry: %w", err)
		}
		out = append(out, cloneBlackboardEntry(e))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate blackboard_entries: %w", err)
	}
	return out, nil
}

// AppendBlackboard inserts a single blackboard entry on writeDB, enforcing UNIQUE (swarm_id, id).
func (s *sqlStateStore) AppendBlackboard(swarmID string, entry BlackboardEntry) (retErr error) {
	sid, err := s.resolveSwarmID(swarmID)
	if err != nil {
		return err
	}
	if entry.SwarmID != "" && entry.SwarmID != sid {
		return fmt.Errorf("blackboard entry swarm_id %q does not match target %q", entry.SwarmID, sid)
	}
	if entry.SwarmID == "" {
		entry.SwarmID = sid
	}
	raw, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("marshal blackboard entry: %w", err)
	}

	lease, err := s.acquireLease()
	if err != nil {
		return err
	}
	defer func() { _ = lease.Release() }()

	start := time.Now()
	defer func() {
		recordSQLiteWALFlush("wal_append_blackboard", start, retErr)
		if retErr == nil {
			s.observeDBSize(lease)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), sqlStateOpTimeout)
	defer cancel()
	if err := lease.EnsureStateSchema(ctx); err != nil {
		return err
	}

	tx, err := lease.WriteDB().BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin append blackboard tx: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	_, err = tx.ExecContext(ctx,
		`INSERT INTO blackboard_entries (
			swarm_id, seq, id, kind, domain, status, author,
			entry_sha256, prev_sha256, entry_json
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		sid, int64(entry.Seq), entry.ID, entry.Kind, entry.Domain,
		entry.Status, entry.Author, entry.EntrySHA256, entry.PrevSHA256, raw,
	)
	if err != nil {
		if isSQLiteUniqueConstraintErr(err) {
			return fmt.Errorf("%w: id=%q (%v)", ErrDuplicateBlackboardID, entry.ID, err)
		}
		return fmt.Errorf("insert blackboard entry seq=%d id=%q: %w", entry.Seq, entry.ID, err)
	}
	if err := insertBlackboardFilesTx(ctx, tx, sid, entry.Seq, entry.Files); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit append blackboard tx: %w", err)
	}
	committed = true
	return nil
}

// QueryBlackboard queries blackboard_entries via readDB using idx_bb_domain_kind and blackboard_files.
func (s *sqlStateStore) QueryBlackboard(swarmID string, q BlackboardQuery) ([]BlackboardEntry, error) {
	sid, err := s.resolveSwarmID(swarmID)
	if err != nil {
		return nil, err
	}
	lease, err := s.acquireLease()
	if err != nil {
		return nil, err
	}
	defer func() { _ = lease.Release() }()

	if lease.ReadDB() == nil {
		return nil, errors.New("sqlStateStore.QueryBlackboard: nil readDB")
	}
	ctx, cancel := context.WithTimeout(context.Background(), sqlStateOpTimeout)
	defer cancel()

	exists, err := sqliteTableExistsDB(ctx, lease.ReadDB(), "blackboard_entries")
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, nil
	}

	var where []string
	var args []any
	where = append(where, "blackboard_entries.swarm_id = ?")
	args = append(args, sid)

	if domain := strings.TrimSpace(q.Domain); domain != "" {
		where = append(where, "blackboard_entries.domain = ?")
		args = append(args, domain)
	}
	if kind := strings.ToLower(strings.TrimSpace(q.Kind)); kind != "" {
		where = append(where, "blackboard_entries.kind = ?")
		args = append(args, kind)
	}
	if status := strings.ToLower(strings.TrimSpace(q.Status)); status != "" {
		where = append(where, "blackboard_entries.status = ?")
		args = append(args, status)
	}
	if q.SinceSeq > 0 {
		where = append(where, "blackboard_entries.seq > ?")
		args = append(args, int64(q.SinceSeq))
	}

	filePrefix := normalizeBlackboardFilePath(q.FilePrefix)
	hasFilesTable := false
	if filePrefix != "" {
		hasFilesTable, err = sqliteTableExistsDB(ctx, lease.ReadDB(), "blackboard_files")
		if err != nil {
			return nil, err
		}
		if hasFilesTable {
			lo, hi, hasHi := prefixByteRange(filePrefix)
			if hasHi {
				where = append(where, "EXISTS (SELECT 1 FROM blackboard_files bf WHERE bf.swarm_id = blackboard_entries.swarm_id AND bf.seq = blackboard_entries.seq AND bf.file >= ? AND bf.file < ?)")
				args = append(args, lo, hi)
			} else {
				where = append(where, "EXISTS (SELECT 1 FROM blackboard_files bf WHERE bf.swarm_id = blackboard_entries.swarm_id AND bf.seq = blackboard_entries.seq AND bf.file >= ?)")
				args = append(args, lo)
			}
		}
	}

	query := "SELECT entry_json FROM blackboard_entries WHERE " + strings.Join(where, " AND ") + " ORDER BY blackboard_entries.seq ASC"
	if q.Limit > 0 && (filePrefix == "" || hasFilesTable) {
		query += " LIMIT ?"
		args = append(args, q.Limit)
	}

	rows, err := lease.ReadDB().QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query blackboard_entries: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []BlackboardEntry
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, fmt.Errorf("scan blackboard_entries: %w", err)
		}
		var e BlackboardEntry
		if err := json.Unmarshal(raw, &e); err != nil {
			return nil, fmt.Errorf("unmarshal blackboard entry: %w", err)
		}
		out = append(out, cloneBlackboardEntry(e))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate blackboard_entries: %w", err)
	}
	if filePrefix != "" && !hasFilesTable {
		return FilterBlackboardEntries(out, q), nil
	}
	return out, nil
}

// --- Internal SQL & marshaling helpers ---

// boardEntryRoutingCols extracts Track-4 routing columns directly from BoardEntry's
// typed fields (Channel, ThreadID, Intent, TTLHops), falling back to legacy Meta
// keys when the typed fields are zero.
func boardEntryRoutingCols(e BoardEntry) (channel, threadID, intent string, ttlHops int) {
	channel = strings.TrimSpace(e.Channel)
	threadID = strings.TrimSpace(e.ThreadID)
	intent = strings.TrimSpace(e.Intent)
	ttlHops = e.TTLHops
	if len(e.Meta) > 0 {
		if channel == "" {
			channel = strings.TrimSpace(e.Meta["channel"])
		}
		if threadID == "" {
			threadID = strings.TrimSpace(e.Meta["thread_id"])
		}
		if intent == "" {
			intent = strings.TrimSpace(e.Meta["intent"])
		}
		if ttlHops == 0 {
			if rawTTL := strings.TrimSpace(e.Meta["ttl_hops"]); rawTTL != "" {
				if parsed, err := strconv.Atoi(rawTTL); err == nil {
					ttlHops = parsed
				}
			}
		}
	}
	return channel, threadID, intent, ttlHops
}

func marshalSwarmMetaJSON(snap *SwarmSnapshot) ([]byte, error) {
	// Shallow-copy and clear row-sharded maps so meta_json captures all scalar,
	// slice, attention, and future Track 2/3/4 SwarmSnapshot fields cleanly.
	meta := *snap
	meta.Members = nil
	meta.Tasks = nil
	meta.Accords = nil
	return json.Marshal(&meta)
}

func upsertMetaTx(ctx context.Context, tx *sql.Tx, swarmID string, snap *SwarmSnapshot) error {
	metaJSON, err := marshalSwarmMetaJSON(snap)
	if err != nil {
		return fmt.Errorf("marshal swarm_meta: %w", err)
	}
	updatedAt := snap.UpdatedAt
	if updatedAt.IsZero() {
		updatedAt = time.Now().UTC()
	}
	_, err = tx.ExecContext(ctx,
		`INSERT INTO swarm_meta (swarm_id, status, board_seq, updated_at, meta_json)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT(swarm_id) DO UPDATE SET
			status = excluded.status,
			board_seq = excluded.board_seq,
			updated_at = excluded.updated_at,
			meta_json = excluded.meta_json`,
		swarmID, snap.Status, int64(snap.BoardSeq), updatedAt.UTC().Format(time.RFC3339Nano), metaJSON,
	)
	if err != nil {
		return fmt.Errorf("upsert swarm_meta for %q: %w", swarmID, err)
	}
	return nil
}

func upsertMemberTx(ctx context.Context, tx *sql.Tx, swarmID, name string, mem *MemberRecord) error {
	raw, err := json.Marshal(mem)
	if err != nil {
		return fmt.Errorf("marshal member %q: %w", name, err)
	}
	_, err = tx.ExecContext(ctx,
		`INSERT INTO swarm_members (
			swarm_id, name, conv_id, role, state, last_read_seq, last_seen_seq,
			fork_source_conv_id, fork_root_conv_id, member_json
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(swarm_id, name) DO UPDATE SET
			conv_id = excluded.conv_id,
			role = excluded.role,
			state = excluded.state,
			last_read_seq = excluded.last_read_seq,
			last_seen_seq = excluded.last_seen_seq,
			fork_source_conv_id = CASE WHEN swarm_members.fork_source_conv_id != '' THEN swarm_members.fork_source_conv_id ELSE excluded.fork_source_conv_id END,
			fork_root_conv_id = CASE WHEN swarm_members.fork_root_conv_id != '' THEN swarm_members.fork_root_conv_id ELSE excluded.fork_root_conv_id END,
			member_json = excluded.member_json`,
		swarmID, name, mem.ConversationID, mem.Role, mem.State,
		int64(mem.LastReadSeq), int64(mem.LastSeenPromptSeq),
		strings.TrimSpace(mem.ForkSourceConvID), strings.TrimSpace(mem.ForkRootConvID), raw,
	)
	if err != nil {
		return fmt.Errorf("upsert swarm_members %q: %w", name, err)
	}
	return nil
}

func upsertTaskTx(ctx context.Context, tx *sql.Tx, swarmID, name string, tr *TaskRecord) error {
	raw, err := json.Marshal(tr)
	if err != nil {
		return fmt.Errorf("marshal task %q: %w", name, err)
	}
	_, err = tx.ExecContext(ctx,
		`INSERT INTO swarm_tasks (swarm_id, name, status, assignee, generation, task_json)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(swarm_id, name) DO UPDATE SET
			status = excluded.status,
			assignee = excluded.assignee,
			generation = excluded.generation,
			task_json = excluded.task_json`,
		swarmID, name, tr.Status, tr.Assignee, int64(tr.Generation), raw,
	)
	if err != nil {
		return fmt.Errorf("upsert swarm_tasks %q: %w", name, err)
	}
	return nil
}

func upsertAccordTx(ctx context.Context, tx *sql.Tx, swarmID, gateID string, ac *AccordRecord) error {
	raw, err := json.Marshal(ac)
	if err != nil {
		return fmt.Errorf("marshal accord %q: %w", gateID, err)
	}
	_, err = tx.ExecContext(ctx,
		`INSERT INTO swarm_accords (swarm_id, gate_id, phase, accord_json)
		VALUES (?, ?, ?, ?)
		ON CONFLICT(swarm_id, gate_id) DO UPDATE SET
			phase = excluded.phase,
			accord_json = excluded.accord_json`,
		swarmID, gateID, string(ac.Phase), raw,
	)
	if err != nil {
		return fmt.Errorf("upsert swarm_accords %q: %w", gateID, err)
	}
	return nil
}

func syncAllMembersTx(ctx context.Context, tx *sql.Tx, swarmID string, members map[string]*MemberRecord) error {
	existing, err := loadExistingKeysTx(ctx, tx, `SELECT name FROM swarm_members WHERE swarm_id = ?`, swarmID)
	if err != nil {
		return err
	}
	for _, name := range existing {
		if members[name] == nil {
			if _, err := tx.ExecContext(ctx, `DELETE FROM swarm_members WHERE swarm_id = ? AND name = ?`, swarmID, name); err != nil {
				return fmt.Errorf("delete stale member %q: %w", name, err)
			}
		}
	}
	names := make([]string, 0, len(members))
	for name, mem := range members {
		if mem != nil {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	for _, name := range names {
		if err := upsertMemberTx(ctx, tx, swarmID, name, members[name]); err != nil {
			return err
		}
	}
	return nil
}

func syncAllTasksTx(ctx context.Context, tx *sql.Tx, swarmID string, tasks map[string]*TaskRecord) error {
	existing, err := loadExistingKeysTx(ctx, tx, `SELECT name FROM swarm_tasks WHERE swarm_id = ?`, swarmID)
	if err != nil {
		return err
	}
	for _, name := range existing {
		if tasks[name] == nil {
			if _, err := tx.ExecContext(ctx, `DELETE FROM swarm_tasks WHERE swarm_id = ? AND name = ?`, swarmID, name); err != nil {
				return fmt.Errorf("delete stale task %q: %w", name, err)
			}
		}
	}
	names := make([]string, 0, len(tasks))
	for name, tr := range tasks {
		if tr != nil {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	for _, name := range names {
		if err := upsertTaskTx(ctx, tx, swarmID, name, tasks[name]); err != nil {
			return err
		}
	}
	return nil
}

func syncAllAccordsTx(ctx context.Context, tx *sql.Tx, swarmID string, accords map[string]*AccordRecord) error {
	existing, err := loadExistingKeysTx(ctx, tx, `SELECT gate_id FROM swarm_accords WHERE swarm_id = ?`, swarmID)
	if err != nil {
		return err
	}
	for _, gid := range existing {
		if accords[gid] == nil {
			if _, err := tx.ExecContext(ctx, `DELETE FROM swarm_accords WHERE swarm_id = ? AND gate_id = ?`, swarmID, gid); err != nil {
				return fmt.Errorf("delete stale accord %q: %w", gid, err)
			}
		}
	}
	gids := make([]string, 0, len(accords))
	for gid, ac := range accords {
		if ac != nil {
			gids = append(gids, gid)
		}
	}
	sort.Strings(gids)
	for _, gid := range gids {
		if err := upsertAccordTx(ctx, tx, swarmID, gid, accords[gid]); err != nil {
			return err
		}
	}
	return nil
}

func loadExistingKeysTx(ctx context.Context, tx *sql.Tx, query, swarmID string) ([]string, error) {
	rows, err := tx.QueryContext(ctx, query, swarmID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var keys []string
	for rows.Next() {
		var k string
		if err := rows.Scan(&k); err != nil {
			return nil, err
		}
		keys = append(keys, k)
	}
	return keys, rows.Err()
}

func sqliteTableExistsTx(ctx context.Context, tx *sql.Tx, table string) (bool, error) {
	var one int
	err := tx.QueryRowContext(ctx,
		`SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?`,
		table,
	).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check table %q: %w", table, err)
	}
	return true, nil
}

func sqliteTableExistsDB(ctx context.Context, db *sql.DB, table string) (bool, error) {
	var one int
	err := db.QueryRowContext(ctx,
		`SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?`,
		table,
	).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check table %q: %w", table, err)
	}
	return true, nil
}

func isSQLiteUniqueConstraintErr(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "UNIQUE constraint failed") ||
		strings.Contains(msg, "SQLITE_CONSTRAINT_UNIQUE") ||
		strings.Contains(msg, "constraint failed: UNIQUE")
}

func normalizeLoadedSnapshot(st *SwarmSnapshot) {
	if st.Members == nil {
		st.Members = make(map[string]*MemberRecord)
	}
	if st.Tasks == nil {
		st.Tasks = make(map[string]*TaskRecord)
	}
	if st.Accords == nil {
		st.Accords = make(map[string]*AccordRecord)
	}
}

func sortedKeys(m map[string]struct{}) []string {
	if len(m) == 0 {
		return nil
	}
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func sqlitePathFromDSN(dsn string) string {
	dsn = strings.TrimSpace(dsn)
	if dsn == "" || dsn == ":memory:" {
		return ""
	}
	lower := strings.ToLower(dsn)
	if strings.HasPrefix(lower, "file::memory:") || strings.Contains(lower, "mode=memory") {
		return ""
	}
	if strings.HasPrefix(lower, "file:") {
		u, err := url.Parse(dsn)
		if err != nil || u.Path == "" {
			return ""
		}
		return filepath.FromSlash(u.Path)
	}
	return dsn
}

func recordSQLiteWALFlush(action string, start time.Time, err error) {
	if telemetry.IsDisabled() {
		return
	}
	dur := time.Since(start)
	tel := telemetry.Default()
	tel.Nexum.ObserveWALFlush(dur)
	outcome := "ok"
	if err != nil {
		outcome = "error"
	}
	tel.Emit(telemetry.Event{
		Component:  "nexum",
		Action:     action,
		Outcome:    outcome,
		DurationMs: dur.Milliseconds(),
	})
}

func observeSQLiteDBSize(dbPath string) {
	if dbPath == "" || telemetry.IsDisabled() {
		return
	}
	info, err := os.Stat(dbPath)
	if err != nil {
		return
	}
	total := info.Size()
	if walInfo, err := os.Stat(dbPath + "-wal"); err == nil {
		total += walInfo.Size()
	}
	telemetry.Default().Nexum.ObserveDBSize(dbPath, total)
}

func (s *sqlStateStore) resolvedDBPath(lease *SwarmDBLease) string {
	if s != nil && s.dbPath != "" {
		return s.dbPath
	}
	if lease != nil && lease.backend != nil {
		if lease.sharedDB == nil && lease.backend.baseDir != "" && s != nil && s.swarmID != "" {
			return filepath.Join(lease.backend.baseDir, s.swarmID, "nexum.db")
		}
		if lease.sharedDB != nil && lease.backend.dsn != "" {
			return sqlitePathFromDSN(lease.backend.dsn)
		}
	}
	return ""
}

func (s *sqlStateStore) observeDBSize(lease *SwarmDBLease) {
	observeSQLiteDBSize(s.resolvedDBPath(lease))
}
