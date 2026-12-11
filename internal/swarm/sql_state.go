package swarm

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	sqlStateOpTimeout           = 15 * time.Second
	observeDBSizeSampleInterval = 60 * time.Second
	observeDBSizeWriteStride    = 256
	observeDBSizeByteStride     = 256 << 10
)

var sqlStateDDLTemplates = []string{
	`CREATE TABLE IF NOT EXISTS swarm_meta (swarm_id TEXT PRIMARY KEY, status TEXT NOT NULL, board_seq {INT} NOT NULL, updated_at TEXT NOT NULL, meta_json {BLOB} NOT NULL);`,
	`CREATE TABLE IF NOT EXISTS swarm_members (swarm_id TEXT NOT NULL, name TEXT NOT NULL, conv_id TEXT NOT NULL, role TEXT NOT NULL, state TEXT NOT NULL, last_read_seq {INT} NOT NULL, last_seen_seq {INT} NOT NULL, fork_source_conv_id TEXT NOT NULL DEFAULT '', fork_root_conv_id TEXT NOT NULL DEFAULT '', member_json {BLOB} NOT NULL, PRIMARY KEY (swarm_id, name));`,
	`CREATE TABLE IF NOT EXISTS swarm_tasks (swarm_id TEXT NOT NULL, name TEXT NOT NULL, status TEXT NOT NULL, assignee TEXT NOT NULL, generation {INT} NOT NULL, task_json {BLOB} NOT NULL, PRIMARY KEY (swarm_id, name));`,
	`CREATE TABLE IF NOT EXISTS swarm_accords (swarm_id TEXT NOT NULL, gate_id TEXT NOT NULL, phase TEXT NOT NULL, accord_json {BLOB} NOT NULL, PRIMARY KEY (swarm_id, gate_id));`,
	`CREATE TABLE IF NOT EXISTS board_entries (swarm_id TEXT NOT NULL, seq {INT} NOT NULL, kind TEXT NOT NULL, action TEXT NOT NULL, author TEXT NOT NULL, task_name TEXT NOT NULL, accord_gate_id TEXT NOT NULL, channel TEXT NOT NULL DEFAULT '', thread_id TEXT NOT NULL DEFAULT '', intent TEXT NOT NULL DEFAULT '', ttl_hops INTEGER NOT NULL DEFAULT 0, entry_json {BLOB} NOT NULL, PRIMARY KEY (swarm_id, seq));`,
	`CREATE INDEX IF NOT EXISTS idx_board_task ON board_entries (swarm_id, task_name, seq);`,
	`CREATE INDEX IF NOT EXISTS idx_board_kind ON board_entries (swarm_id, kind, action, seq);`,
	`CREATE INDEX IF NOT EXISTS idx_board_channel ON board_entries (swarm_id, channel, seq);`,
	`CREATE TABLE IF NOT EXISTS blackboard_entries (swarm_id TEXT NOT NULL, seq {INT} NOT NULL, id TEXT NOT NULL, kind TEXT NOT NULL, domain TEXT NOT NULL, status TEXT NOT NULL, author TEXT NOT NULL, entry_sha256 TEXT NOT NULL, prev_sha256 TEXT NOT NULL, entry_json {BLOB} NOT NULL, PRIMARY KEY (swarm_id, seq), UNIQUE (swarm_id, id));`,
	`CREATE INDEX IF NOT EXISTS idx_bb_domain_kind ON blackboard_entries (swarm_id, domain, kind, status, seq);`,
	`CREATE TABLE IF NOT EXISTS blackboard_files (swarm_id TEXT NOT NULL, seq {INT} NOT NULL, file TEXT NOT NULL, PRIMARY KEY (swarm_id, file, seq));`,
}

type (
	sqlQuerier interface {
		QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	}
	sqlRowQuerier interface {
		QueryRowContext(context.Context, string, ...any) *sql.Row
	}
)

func execInTx(ctx context.Context, db *sql.DB, opts *sql.TxOptions, fn func(*sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, opts)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func iterRows(ctx context.Context, q sqlQuerier, query string, args []any, scan func(*sql.Rows) error) error {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		if err := scan(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

func queryJSONList[T any](ctx context.Context, q sqlQuerier, query string, args []any, label string, post func(T) T) ([]T, error) {
	var out []T
	err := iterRows(ctx, q, query, args, func(rows *sql.Rows) error {
		var raw []byte
		var item T
		if err := rows.Scan(&raw); err != nil {
			return fmt.Errorf("scan %s: %w", label, err)
		}
		if err := json.Unmarshal(raw, &item); err != nil {
			return fmt.Errorf("unmarshal %s: %w", label, err)
		}
		if post != nil {
			item = post(item)
		}
		out = append(out, item)
		return nil
	})
	return out, err
}

func initSQLStateSchema(ctx context.Context, writeDB *sql.DB) error {
	return initSQLStateSchemaForDialect(ctx, writeDB, nex.SQLDialectSQLite)
}

func initSQLStateSchemaForDialect(ctx context.Context, writeDB *sql.DB, dialect nex.SQLDialect) error {
	if writeDB == nil {
		return errors.New("initSQLStateSchema: nil writeDB")
	}
	dialect = cmp.Or(dialect, nex.SQLDialectSQLite)
	var rep *strings.Replacer
	switch dialect {
	case nex.SQLDialectSQLite:
		rep = strings.NewReplacer("{INT}", "INTEGER", "{BLOB}", "BLOB")
	case nex.SQLDialectPostgres:
		rep = strings.NewReplacer("{INT}", "BIGINT", "{BLOB}", "BYTEA")
	default:
		return fmt.Errorf("initSQLStateSchema: unsupported SQL dialect %q", dialect)
	}
	if err := execInTx(ctx, writeDB, nil, func(tx *sql.Tx) error {
		for _, tpl := range sqlStateDDLTemplates {
			if _, err := tx.ExecContext(ctx, rep.Replace(tpl)); err != nil {
				return fmt.Errorf("exec sql state ddl (%s): %w", dialect, err)
			}
		}
		var cols map[string]bool
		if dialect != nex.SQLDialectPostgres {
			var err error
			if cols, err = sqliteTableColumnsTx(ctx, tx, "swarm_members"); err != nil {
				return err
			}
		}
		alterSQL := `ALTER TABLE swarm_members ADD COLUMN %s TEXT NOT NULL DEFAULT ''`
		if dialect == nex.SQLDialectPostgres {
			alterSQL = `ALTER TABLE swarm_members ADD COLUMN IF NOT EXISTS %s TEXT NOT NULL DEFAULT ''`
		}
		for _, col := range []string{"fork_source_conv_id", "fork_root_conv_id"} {
			if dialect == nex.SQLDialectPostgres || !cols[col] {
				if _, err := tx.ExecContext(ctx, fmt.Sprintf(alterSQL, col)); err != nil {
					return fmt.Errorf("migrate %s swarm_members add %s: %w", dialect, col, err)
				}
			}
		}
		if dialect == nex.SQLDialectPostgres {
			return nil
		}
		var hasEntries, hasFiles int
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM blackboard_entries), EXISTS(SELECT 1 FROM blackboard_files)`).Scan(&hasEntries, &hasFiles); err != nil {
			return fmt.Errorf("check blackboard backfill: %w", err)
		}
		if hasEntries == 0 || hasFiles != 0 {
			return nil
		}
		type bbBackfill struct {
			sid   string
			seq   uint64
			files []string
		}
		var pending []bbBackfill
		if err := iterRows(ctx, tx, `SELECT swarm_id, seq, entry_json FROM blackboard_entries`, nil, func(rows *sql.Rows) error {
			var sid string
			var seq int64
			var raw []byte
			var e BlackboardEntry
			if err := rows.Scan(&sid, &seq, &raw); err != nil {
				return fmt.Errorf("scan blackboard_entries backfill: %w", err)
			}
			if json.Unmarshal(raw, &e) == nil && len(e.Files) > 0 && seq > 0 {
				pending = append(pending, bbBackfill{sid, uint64(seq), e.Files})
			}
			return nil
		}); err != nil {
			return err
		}
		for _, item := range pending {
			if err := insertBlackboardFilesTx(ctx, tx, item.sid, item.seq, item.files); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if c := getOrCreateDBSchemaCache(writeDB); c != nil {
		c.markInitialized()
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
		if _, dup := seen[norm]; norm == "" || dup {
			continue
		}
		seen[norm] = struct{}{}
		if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO blackboard_files (swarm_id, seq, file) VALUES (?, ?, ?)`, swarmID, int64(seq), norm); err != nil {
			return fmt.Errorf("insert blackboard_files seq=%d file=%q: %w", seq, norm, err)
		}
	}
	return nil
}

func prefixByteRange(prefix string) (lo, hi string, hasHi bool) {
	b := []byte(prefix)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] < 0xff {
			b[i]++
			return prefix, string(b[:i+1]), true
		}
	}
	return prefix, "", false
}

func sqliteTableColumnsTx(ctx context.Context, tx *sql.Tx, table string) (map[string]bool, error) {
	cols := make(map[string]bool)
	err := iterRows(ctx, tx, fmt.Sprintf(`PRAGMA table_info(%s)`, table), nil, func(rows *sql.Rows) error {
		var cid, notnull, pk int
		var name, ctype string
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			return fmt.Errorf("scan table_info(%s): %w", table, err)
		}
		cols[strings.ToLower(strings.TrimSpace(name))] = true
		return nil
	})
	return cols, err
}

// SwarmDirtySet tracks row-level dirty entities for a liveSwarm.
type SwarmDirtySet struct {
	All, Meta                                    bool
	Members, CursorMembers, DeletedMembers       map[string]struct{}
	Tasks, DeletedTasks, Accords, DeletedAccords map[string]struct{}
}

func (d SwarmDirtySet) Empty() bool {
	return !d.All && !d.Meta && len(d.Members) == 0 && len(d.CursorMembers) == 0 && len(d.DeletedMembers) == 0 &&
		len(d.Tasks) == 0 && len(d.DeletedTasks) == 0 && len(d.Accords) == 0 && len(d.DeletedAccords) == 0
}
func markDirtySetKey(add *map[string]struct{}, key string, clear ...map[string]struct{}) {
	if key == "" {
		return
	}
	if *add == nil {
		*add = make(map[string]struct{})
	}
	(*add)[key] = struct{}{}
	for _, c := range clear {
		delete(c, key)
	}
}
func (d *SwarmDirtySet) MarkAll()                     { d.All = true }
func (d *SwarmDirtySet) MarkMeta()                    { d.Meta = true }
func (d *SwarmDirtySet) MarkMember(name string)       { markDirtySetKey(&d.Members, name, d.DeletedMembers) }
func (d *SwarmDirtySet) MarkMemberCursor(name string) { markDirtySetKey(&d.CursorMembers, name) }
func (d *SwarmDirtySet) MarkDeletedMember(name string) {
	markDirtySetKey(&d.DeletedMembers, name, d.Members, d.CursorMembers)
}
func (d *SwarmDirtySet) MarkTask(name string)        { markDirtySetKey(&d.Tasks, name, d.DeletedTasks) }
func (d *SwarmDirtySet) MarkDeletedTask(name string) { markDirtySetKey(&d.DeletedTasks, name, d.Tasks) }
func (d *SwarmDirtySet) MarkAccord(gateID string) {
	markDirtySetKey(&d.Accords, gateID, d.DeletedAccords)
}
func (d *SwarmDirtySet) MarkDeletedAccord(gateID string) {
	markDirtySetKey(&d.DeletedAccords, gateID, d.Accords)
}
func (d *SwarmDirtySet) Reset() { *d = SwarmDirtySet{} }

type BoardPageQuery struct {
	SinceSeq                                          uint64
	Limit                                             int
	TaskName, Kind, Action, Channel, ThreadID, Intent string
	AccordGateID, Author                              string
	Kinds, Actions                                    []string
	Tail                                              bool
}

type BoardDigestCounts struct {
	Total            int
	LatestSeq        uint64
	ByKind, ByAction map[string]int
}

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

func NewSwarmStateStore(swarmDir, swarmID string, depth int, backend StoreBackend) (SwarmStateStore, error) {
	swarmDir, swarmID = strings.TrimSpace(swarmDir), strings.TrimSpace(swarmID)
	if swarmDir == "" {
		return nil, errors.New("NewSwarmStateStore: empty swarmDir")
	}
	mode, sb, _, err := resolveConcreteBackend(backend, swarmDir, swarmID)
	if err != nil {
		return nil, err
	}
	if mode != StoreBackendSQLite || sb == nil || (sb.driver != "" && sb.driver != "sqlite" && sb.driver != "sqlite3") {
		if backend == nil {
			if err := requireSwarmBackendMode(swarmDir, StoreBackendLocal, "open flatFileStateStore"); err != nil {
				return nil, err
			}
		}
		return newFlatFileStateStore(swarmDir), nil
	}
	st := newSQLStateStore(sb, swarmID, depth)
	if sb.sharedDB == nil {
		st.dbPath = filepath.Join(swarmDir, "nexum.db")
	}
	return st, nil
}

// --- flatFileStateStore ---

type flatFileStateStore struct {
	mu                        sync.Mutex
	dir, statePath, boardPath string
	blackboard                *JSONLBlackboardPersistence
}

var (
	_ SwarmStateStore       = (*flatFileStateStore)(nil)
	_ BlackboardPersistence = (*flatFileStateStore)(nil)
)

func newFlatFileStateStore(swarmDir string) *flatFileStateStore {
	return &flatFileStateStore{
		dir: swarmDir, statePath: filepath.Join(swarmDir, "state.json"),
		boardPath: filepath.Join(swarmDir, "board.jsonl"), blackboard: NewJSONLBlackboardPersistence(filepath.Join(swarmDir, "blackboard.jsonl")),
	}
}
func (s *flatFileStateStore) BackendMode() string { return StoreBackendLocal }
func (s *flatFileStateStore) LoadSnapshot() (*SwarmSnapshot, error) {
	if s == nil {
		return nil, errors.New("nil flatFileStateStore")
	}
	s.mu.Lock()
	raw, err := os.ReadFile(s.statePath)
	s.mu.Unlock()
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
	if s == nil || snap == nil {
		return errors.New("nil flatFileStateStore or SwarmSnapshot")
	}
	raw, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeFileAtomic(s.statePath, raw, true)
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
		mem.LastReadSeq, mem.LastSeenPromptSeq = lastReadSeq, lastSeenSeq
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
	return appendJSONLLineLocked(&s.mu, s.boardPath, raw)
}
func (s *flatFileStateStore) ReadBoard(sinceSeq uint64, limit int) ([]BoardEntry, error) {
	return s.QueryBoard(BoardPageQuery{SinceSeq: sinceSeq, Limit: limit})
}
func (s *flatFileStateStore) QueryBoard(q BoardPageQuery) ([]BoardEntry, error) {
	if s == nil {
		return nil, errors.New("nil flatFileStateStore")
	}
	s.mu.Lock()
	all, err := readJSONLLines[BoardEntry](s.boardPath, 4*1024*1024, true, nil)
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return filterBoardEntries(all, q), nil
}
func (s *flatFileStateStore) LoadBlackboard(id string) ([]BlackboardEntry, error) {
	return s.blackboard.LoadBlackboard(id)
}
func (s *flatFileStateStore) AppendBlackboard(id string, e BlackboardEntry) error {
	return s.blackboard.AppendBlackboard(id, e)
}
func (s *flatFileStateStore) QueryBlackboard(id string, q BlackboardQuery) ([]BlackboardEntry, error) {
	return s.blackboard.QueryBlackboard(id, q)
}

func normalizeLowerTokens(vals []string) []string {
	var out []string
	for _, v := range vals {
		if c := strings.ToLower(strings.TrimSpace(v)); c != "" {
			out = append(out, c)
		}
	}
	return out
}

func filterBoardEntries(all []BoardEntry, q BoardPageQuery) []BoardEntry {
	taskF, kindF, actionF := strings.TrimSpace(q.TaskName), strings.ToLower(strings.TrimSpace(q.Kind)), strings.ToLower(strings.TrimSpace(q.Action))
	kindsF, actionsF := normalizeLowerTokens(q.Kinds), normalizeLowerTokens(q.Actions)
	chF, thF, intentF := strings.TrimSpace(q.Channel), strings.TrimSpace(q.ThreadID), strings.ToLower(strings.TrimSpace(q.Intent))
	accordF, authorF := strings.TrimSpace(q.AccordGateID), strings.TrimSpace(q.Author)
	var out []BoardEntry
	tail := q.Tail && q.SinceSeq == 0 && q.Limit > 0
	for i := range all {
		e := all[i]
		if tail {
			e = all[len(all)-1-i]
		}
		if (q.SinceSeq > 0 && e.Seq <= q.SinceSeq) || (taskF != "" && !strings.EqualFold(e.TaskName, taskF)) ||
			(kindF != "" && !strings.EqualFold(e.Kind, kindF)) || (len(kindsF) > 0 && !slices.Contains(kindsF, strings.ToLower(e.Kind))) ||
			(actionF != "" && !strings.EqualFold(e.Action, actionF)) || (len(actionsF) > 0 && !slices.Contains(actionsF, strings.ToLower(e.Action))) ||
			(accordF != "" && !strings.EqualFold(e.AccordGateID, accordF)) || (authorF != "" && !strings.EqualFold(e.Author, authorF)) {
			continue
		}
		if chF != "" || thF != "" || intentF != "" {
			ch, th, intent, _ := boardEntryRoutingCols(e)
			if (chF != "" && ch != chF) || (thF != "" && th != thF) || (intentF != "" && strings.ToLower(intent) != intentF) {
				continue
			}
		}
		out = append(out, e)
		if q.Limit > 0 && len(out) >= q.Limit {
			break
		}
	}
	if tail {
		slices.Reverse(out)
	}
	return out
}

// --- sqlStateStore (row-level SQLite WAL persistence, zero cached *sql.DB pointers) ---

type sqlStateStore struct {
	provider                    swarmDBProvider
	swarmID, dbPath             string
	depth                       int
	obsWrites                   atomic.Uint64
	obsApproxBytes, obsLastNano atomic.Int64
}

var (
	_ SwarmStateStore       = (*sqlStateStore)(nil)
	_ BlackboardPersistence = (*sqlStateStore)(nil)
)

func resolveSQLStateDBPath(sb *SQLStoreBackend, swarmID string) string {
	if sb == nil {
		return ""
	}
	if sb.sharedDB == nil && sb.baseDir != "" && swarmID != "" {
		return filepath.Join(sb.baseDir, swarmID, "nexum.db")
	}
	if sb.sharedDB != nil && sb.dsn != "" {
		return sqlitePathFromDSN(sb.dsn)
	}
	return ""
}

func newSQLStateStore(provider swarmDBProvider, swarmID string, depth int) *sqlStateStore {
	sid := strings.TrimSpace(swarmID)
	sb, _ := provider.(*SQLStoreBackend)
	return &sqlStateStore{provider: provider, swarmID: sid, depth: max(0, depth), dbPath: resolveSQLStateDBPath(sb, sid)}
}

func (s *sqlStateStore) BackendMode() string { return StoreBackendSQLite }

func (s *sqlStateStore) acquireLease() (*SwarmDBLease, error) {
	if s == nil || s.provider == nil || s.swarmID == "" {
		return nil, errors.New("sqlStateStore has nil provider or empty swarmID")
	}
	return s.provider.AcquireSwarmDB(s.swarmID, s.depth)
}

func (s *sqlStateStore) resolveSwarmID(arg string) (string, error) {
	arg = cmp.Or(strings.TrimSpace(arg), s.swarmID)
	if arg == "" || (s.swarmID != "" && arg != s.swarmID) {
		return "", fmt.Errorf("sqlStateStore: invalid swarm_id %q (bound %q)", arg, s.swarmID)
	}
	return arg, nil
}

func withLease[T any](s *sqlStateStore, fn func(*SwarmDBLease) (T, error)) (T, error) {
	lease, err := s.acquireLease()
	if err != nil {
		var zero T
		return zero, err
	}
	defer func() { _ = lease.Release() }()
	return fn(lease)
}

func withLeaseVoid(s *sqlStateStore, fn func(*SwarmDBLease) error) error {
	_, err := withLease(s, func(l *SwarmDBLease) (struct{}, error) { return struct{}{}, fn(l) })
	return err
}

func withSwarmLease[T any](s *sqlStateStore, swarmID string, fn func(string, *SwarmDBLease) (T, error)) (T, error) {
	sid, err := s.resolveSwarmID(swarmID)
	if err != nil {
		var zero T
		return zero, err
	}
	return withLease(s, func(l *SwarmDBLease) (T, error) { return fn(sid, l) })
}

func (s *sqlStateStore) withWriteOp(lease *SwarmDBLease, op string, approxBytes int, fn func(context.Context, *sql.DB) error) (retErr error) {
	if lease == nil || lease.WriteDB() == nil {
		return fmt.Errorf("sqlStateStore.%s: nil writeDB", op)
	}
	start := time.Now()
	defer func() {
		if !telemetry.IsDisabled() {
			dur, tel, outcome := time.Since(start), telemetry.Default(), "ok"
			tel.Nexum.ObserveWALFlush(dur)
			if retErr != nil {
				outcome = "error"
			}
			tel.Emit(telemetry.Event{Component: "nexum", Action: op, Outcome: outcome, DurationMs: dur.Milliseconds()})
			if retErr == nil {
				s.observeDBSizeBytes(lease, approxBytes)
			}
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), sqlStateOpTimeout)
	defer cancel()
	if err := lease.EnsureStateSchema(ctx); err != nil {
		return err
	}
	return fn(ctx, lease.WriteDB())
}

func (s *sqlStateStore) withReadTable(lease *SwarmDBLease, op, table string, fn func(context.Context, *sql.DB) error) error {
	if lease == nil || lease.ReadDB() == nil {
		return fmt.Errorf("sqlStateStore.%s: nil readDB", op)
	}
	ctx, cancel := context.WithTimeout(context.Background(), sqlStateOpTimeout)
	defer cancel()
	exists, err := cachedTableExists(ctx, lease, lease.ReadDB(), nil, table)
	if err != nil || !exists {
		return err
	}
	return fn(ctx, lease.ReadDB())
}

func loadJSONMapTx[T any](ctx context.Context, tx *sql.Tx, query, swarmID, label string, dst map[string]*T, keyOf func(*T, string) string) error {
	return iterRows(ctx, tx, query, []any{swarmID}, func(rows *sql.Rows) error {
		var k string
		var raw []byte
		var rec T
		if err := rows.Scan(&k, &raw); err != nil {
			return fmt.Errorf("scan %s: %w", label, err)
		}
		if err := json.Unmarshal(raw, &rec); err != nil {
			return fmt.Errorf("unmarshal %s %q: %w", label, k, err)
		}
		dst[keyOf(&rec, k)] = &rec
		return nil
	})
}

func (s *sqlStateStore) LoadSnapshot() (*SwarmSnapshot, error) {
	return withLease(s, s.LoadSnapshotWithLease)
}

func (s *sqlStateStore) LoadSnapshotWithLease(lease *SwarmDBLease) (*SwarmSnapshot, error) {
	if lease == nil || lease.ReadDB() == nil {
		return nil, errors.New("sqlStateStore.LoadSnapshotWithLease: nil readDB")
	}
	ctx, cancel := context.WithTimeout(context.Background(), sqlStateOpTimeout)
	defer cancel()
	var snap SwarmSnapshot
	err := execInTx(ctx, lease.ReadDB(), &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) error {
		exists, err := cachedTableExists(ctx, lease, lease.ReadDB(), tx, "swarm_meta")
		if err != nil {
			return err
		}
		if !exists {
			return os.ErrNotExist
		}
		var status, updatedAtStr string
		var boardSeq int64
		var metaJSON []byte
		err = tx.QueryRowContext(ctx, `SELECT status, board_seq, updated_at, meta_json FROM swarm_meta WHERE swarm_id = ?`, s.swarmID).Scan(&status, &boardSeq, &updatedAtStr, &metaJSON)
		if errors.Is(err, sql.ErrNoRows) {
			return os.ErrNotExist
		}
		if err != nil {
			return fmt.Errorf("query swarm_meta for %q: %w", s.swarmID, err)
		}
		if err := json.Unmarshal(metaJSON, &snap); err != nil {
			return fmt.Errorf("unmarshal swarm_meta for %q: %w", s.swarmID, err)
		}
		snap.SwarmID, snap.Status, snap.BoardSeq = s.swarmID, status, uint64(max(int64(0), boardSeq))
		if ts, pErr := time.Parse(time.RFC3339Nano, updatedAtStr); pErr == nil {
			snap.UpdatedAt = ts
		}
		normalizeLoadedSnapshot(&snap)

		memberCols, err := cachedTableColumns(ctx, lease, lease.ReadDB(), tx, "swarm_members")
		if err != nil {
			return err
		}
		hasForkCols := memberCols["fork_source_conv_id"] && memberCols["fork_root_conv_id"]
		colsSQL := "name, last_read_seq, last_seen_seq, member_json"
		if hasForkCols {
			colsSQL += ", fork_source_conv_id, fork_root_conv_id"
		}
		if err := iterRows(ctx, tx, "SELECT "+colsSQL+" FROM swarm_members WHERE swarm_id = ?", []any{s.swarmID}, func(rows *sql.Rows) error {
			var name, forkSrc, forkRoot string
			var lastRead, lastSeen int64
			var raw []byte
			dest := []any{&name, &lastRead, &lastSeen, &raw}
			if hasForkCols {
				dest = append(dest, &forkSrc, &forkRoot)
			}
			if err := rows.Scan(dest...); err != nil {
				return fmt.Errorf("scan swarm_members: %w", err)
			}
			var mem MemberRecord
			if err := json.Unmarshal(raw, &mem); err != nil {
				return fmt.Errorf("unmarshal member %q: %w", name, err)
			}
			mem.Name = cmp.Or(mem.Name, name)
			if lastRead >= 0 {
				mem.LastReadSeq = uint64(lastRead)
			}
			if lastSeen >= 0 {
				mem.LastSeenPromptSeq = uint64(lastSeen)
			}
			mem.ForkSourceConvID, mem.ForkRootConvID = cmp.Or(strings.TrimSpace(forkSrc), mem.ForkSourceConvID), cmp.Or(strings.TrimSpace(forkRoot), mem.ForkRootConvID)
			snap.Members[mem.Name] = &mem
			return nil
		}); err != nil {
			return err
		}
		if err := loadJSONMapTx(ctx, tx, `SELECT name, task_json FROM swarm_tasks WHERE swarm_id = ?`, s.swarmID, "swarm_tasks", snap.Tasks, func(tr *TaskRecord, k string) string {
			tr.Name = cmp.Or(tr.Name, k)
			return tr.Name
		}); err != nil {
			return err
		}
		return loadJSONMapTx(ctx, tx, `SELECT gate_id, accord_json FROM swarm_accords WHERE swarm_id = ?`, s.swarmID, "swarm_accords", snap.Accords, func(ac *AccordRecord, k string) string {
			ac.GateID = cmp.Or(ac.GateID, k)
			return ac.GateID
		})
	})
	if err != nil {
		return nil, err
	}
	return &snap, nil
}

func (s *sqlStateStore) SaveSnapshot(snap *SwarmSnapshot) error {
	return s.SaveDirty(snap, SwarmDirtySet{All: true})
}
func (s *sqlStateStore) SaveDirty(snap *SwarmSnapshot, dirty SwarmDirtySet) error {
	if dirty.Empty() {
		return nil
	}
	return withLeaseVoid(s, func(l *SwarmDBLease) error { return s.SaveDirtyWithLease(l, snap, dirty) })
}

func (s *sqlStateStore) SaveDirtyWithLease(lease *SwarmDBLease, snap *SwarmSnapshot, dirty SwarmDirtySet) error {
	if dirty.Empty() {
		return nil
	}
	if snap == nil {
		return errors.New("sqlStateStore.SaveDirty: nil SwarmSnapshot")
	}
	swarmID, err := s.resolveSwarmID(snap.SwarmID)
	if err != nil {
		return err
	}
	approxBytes := 256 + len(dirty.Members)*256 + len(dirty.Tasks)*512 + len(dirty.Accords)*512
	if dirty.All {
		approxBytes += len(snap.Members)*256 + len(snap.Tasks)*512 + len(snap.Accords)*512 + 4096
	}
	return s.withWriteOp(lease, "wal_save_dirty", approxBytes, func(ctx context.Context, writeDB *sql.DB) error {
		return execInTx(ctx, writeDB, nil, func(tx *sql.Tx) error {
			if dirty.All || dirty.Meta {
				meta := *snap
				meta.Members, meta.Tasks, meta.Accords = nil, nil, nil
				updatedAt := snap.UpdatedAt
				if updatedAt.IsZero() {
					updatedAt = time.Now().UTC()
				}
				if err := upsertJSONTx(ctx, tx, "swarm_meta",
					`INSERT INTO swarm_meta (swarm_id, status, board_seq, updated_at, meta_json) VALUES (?, ?, ?, ?, ?) ON CONFLICT(swarm_id) DO UPDATE SET status=excluded.status, board_seq=excluded.board_seq, updated_at=excluded.updated_at, meta_json=excluded.meta_json`,
					&meta, swarmID, snap.Status, int64(snap.BoardSeq), updatedAt.UTC().Format(time.RFC3339Nano)); err != nil {
					return err
				}
			}
			if err := syncRowsTx(ctx, tx, "swarm_members", "name", swarmID, dirty.All, dirty.DeletedMembers, dirty.Members, snap.Members, upsertMemberTx); err != nil {
				return err
			}
			if !dirty.All {
				for _, name := range sortedKeys(dirty.CursorMembers) {
					_, full := dirty.Members[name]
					_, del := dirty.DeletedMembers[name]
					if !full && !del && snap.Members[name] != nil {
						mem := snap.Members[name]
						if err := updateMemberCursorOrUpsert(ctx, tx, swarmID, name, mem.LastReadSeq, mem.LastSeenPromptSeq, mem); err != nil {
							return err
						}
					}
				}
			}
			if err := syncRowsTx(ctx, tx, "swarm_tasks", "name", swarmID, dirty.All, dirty.DeletedTasks, dirty.Tasks, snap.Tasks, func(ctx context.Context, tx *sql.Tx, sid, name string, tr *TaskRecord) error {
				return upsertJSONTx(ctx, tx, "swarm_tasks "+name, `INSERT INTO swarm_tasks (swarm_id, name, status, assignee, generation, task_json) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(swarm_id, name) DO UPDATE SET status=excluded.status, assignee=excluded.assignee, generation=excluded.generation, task_json=excluded.task_json`, tr, sid, name, tr.Status, tr.Assignee, int64(tr.Generation))
			}); err != nil {
				return err
			}
			return syncRowsTx(ctx, tx, "swarm_accords", "gate_id", swarmID, dirty.All, dirty.DeletedAccords, dirty.Accords, snap.Accords, func(ctx context.Context, tx *sql.Tx, sid, gid string, ac *AccordRecord) error {
				return upsertJSONTx(ctx, tx, "swarm_accords "+gid, `INSERT INTO swarm_accords (swarm_id, gate_id, phase, accord_json) VALUES (?, ?, ?, ?) ON CONFLICT(swarm_id, gate_id) DO UPDATE SET phase=excluded.phase, accord_json=excluded.accord_json`, ac, sid, gid, string(ac.Phase))
			})
		})
	})
}

func updateMemberCursorOrUpsert(ctx context.Context, execer interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, swarmID, memberName string, lastRead, lastSeen uint64, fallback *MemberRecord) error {
	res, err := execer.ExecContext(ctx, `UPDATE swarm_members SET last_read_seq = ?, last_seen_seq = ? WHERE swarm_id = ? AND name = ?`, int64(lastRead), int64(lastSeen), swarmID, memberName)
	if err != nil {
		return fmt.Errorf("update member cursor %q: %w", memberName, err)
	}
	if rows, rErr := res.RowsAffected(); rErr == nil && rows == 0 && fallback != nil {
		cp := *fallback
		cp.LastReadSeq, cp.LastSeenPromptSeq = lastRead, lastSeen
		if tx, ok := execer.(*sql.Tx); ok {
			return upsertMemberTx(ctx, tx, swarmID, memberName, &cp)
		}
		if db, ok := execer.(*sql.DB); ok {
			return execInTx(ctx, db, nil, func(tx *sql.Tx) error { return upsertMemberTx(ctx, tx, swarmID, memberName, &cp) })
		}
	}
	return nil
}

func (s *sqlStateStore) UpdateMemberCursor(snap *SwarmSnapshot, memberName string, lastReadSeq, lastSeenSeq uint64) error {
	return withLeaseVoid(s, func(l *SwarmDBLease) error {
		return s.UpdateMemberCursorWithLease(l, snap, memberName, lastReadSeq, lastSeenSeq)
	})
}

func (s *sqlStateStore) UpdateMemberCursorWithLease(lease *SwarmDBLease, snap *SwarmSnapshot, memberName string, lastReadSeq, lastSeenSeq uint64) error {
	if memberName = strings.TrimSpace(memberName); memberName == "" {
		return errors.New("sqlStateStore.UpdateMemberCursor: empty memberName")
	}
	return s.withWriteOp(lease, "wal_update_cursor", 128, func(ctx context.Context, writeDB *sql.DB) error {
		var fb *MemberRecord
		if snap != nil {
			fb = snap.Members[memberName]
		}
		return updateMemberCursorOrUpsert(ctx, writeDB, s.swarmID, memberName, lastReadSeq, lastSeenSeq, fb)
	})
}

func (s *sqlStateStore) AppendBoard(entry BoardEntry) error {
	return withLeaseVoid(s, func(l *SwarmDBLease) error { return s.AppendBoardWithLease(l, entry) })
}

func (s *sqlStateStore) AppendBoardWithLease(lease *SwarmDBLease, entry BoardEntry) error {
	if entry.Timestamp.IsZero() {
		entry.Timestamp = time.Now().UTC()
	}
	raw, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("marshal board entry: %w", err)
	}
	ch, th, intent, ttl := boardEntryRoutingCols(entry)
	return s.withWriteOp(lease, "wal_append_board", len(raw), func(ctx context.Context, writeDB *sql.DB) error {
		_, err := writeDB.ExecContext(ctx,
			`INSERT INTO board_entries (swarm_id, seq, kind, action, author, task_name, accord_gate_id, channel, thread_id, intent, ttl_hops, entry_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(swarm_id, seq) DO UPDATE SET kind=excluded.kind, action=excluded.action, author=excluded.author, task_name=excluded.task_name, accord_gate_id=excluded.accord_gate_id, channel=excluded.channel, thread_id=excluded.thread_id, intent=excluded.intent, ttl_hops=excluded.ttl_hops, entry_json=excluded.entry_json`,
			s.swarmID, int64(entry.Seq), entry.Kind, entry.Action, entry.Author, entry.TaskName, entry.AccordGateID, ch, th, intent, ttl, raw)
		if err != nil {
			return fmt.Errorf("insert board entry seq=%d: %w", entry.Seq, err)
		}
		return nil
	})
}

func (s *sqlStateStore) ReadBoard(sinceSeq uint64, limit int) ([]BoardEntry, error) {
	return s.QueryBoard(BoardPageQuery{SinceSeq: sinceSeq, Limit: limit})
}
func (s *sqlStateStore) QueryBoard(q BoardPageQuery) ([]BoardEntry, error) {
	return withLease(s, func(l *SwarmDBLease) ([]BoardEntry, error) { return s.QueryBoardWithLease(l, q) })
}
func (s *sqlStateStore) DigestBoard(q BoardPageQuery) (BoardDigestCounts, error) {
	return withLease(s, func(l *SwarmDBLease) (BoardDigestCounts, error) { return s.DigestBoardWithLease(l, q) })
}

func appendEqFilters(where *[]string, args *[]any, pairs ...[2]string) {
	for _, p := range pairs {
		if p[1] != "" {
			*where, *args = append(*where, p[0]+" = ?"), append(*args, p[1])
		}
	}
}

func appendInFilter(where *[]string, args *[]any, col, single string, multi []string) {
	if v := strings.TrimSpace(single); v != "" {
		*where, *args = append(*where, col+" = ?"), append(*args, v)
		return
	}
	if tokens := normalizeLowerTokens(multi); len(tokens) > 0 {
		*where = append(*where, col+" IN ("+strings.TrimSuffix(strings.Repeat("?,", len(tokens)), ",")+")")
		for _, t := range tokens {
			*args = append(*args, t)
		}
	}
}

func (s *sqlStateStore) buildBoardWhereSQL(q BoardPageQuery) (string, []any) {
	where, args := []string{"swarm_id = ?"}, []any{s.swarmID}
	if q.SinceSeq > 0 {
		where, args = append(where, "seq > ?"), append(args, int64(q.SinceSeq))
	}
	appendEqFilters(&where, &args,
		[2]string{"task_name", strings.TrimSpace(q.TaskName)}, [2]string{"channel", strings.TrimSpace(q.Channel)},
		[2]string{"thread_id", strings.TrimSpace(q.ThreadID)}, [2]string{"intent", strings.ToLower(strings.TrimSpace(q.Intent))},
		[2]string{"accord_gate_id", strings.TrimSpace(q.AccordGateID)}, [2]string{"author", strings.TrimSpace(q.Author)},
	)
	appendInFilter(&where, &args, "kind", q.Kind, q.Kinds)
	appendInFilter(&where, &args, "action", q.Action, q.Actions)
	return strings.Join(where, " AND "), args
}

func (s *sqlStateStore) DigestBoardWithLease(lease *SwarmDBLease, q BoardPageQuery) (BoardDigestCounts, error) {
	out := BoardDigestCounts{ByKind: make(map[string]int), ByAction: make(map[string]int)}
	err := s.withReadTable(lease, "DigestBoard", "board_entries", func(ctx context.Context, db *sql.DB) error {
		whereSQL, args := s.buildBoardWhereSQL(q)
		return iterRows(ctx, db, "SELECT kind, action, COUNT(*), COALESCE(MAX(seq), 0) FROM board_entries WHERE "+whereSQL+" GROUP BY kind, action", args, func(rows *sql.Rows) error {
			var kind, action string
			var cnt int
			var maxSeq int64
			if err := rows.Scan(&kind, &action, &cnt, &maxSeq); err != nil {
				return fmt.Errorf("scan digest board_entries: %w", err)
			}
			out.Total += cnt
			if kind != "" {
				out.ByKind[kind] += cnt
			}
			if action != "" {
				out.ByAction[action] += cnt
			}
			out.LatestSeq = max(out.LatestSeq, uint64(max(int64(0), maxSeq)))
			return nil
		})
	})
	return out, err
}

func (s *sqlStateStore) CountBoardWithLease(lease *SwarmDBLease, q BoardPageQuery) (int, error) {
	var count int
	err := s.withReadTable(lease, "CountBoard", "board_entries", func(ctx context.Context, db *sql.DB) error {
		whereSQL, args := s.buildBoardWhereSQL(q)
		return db.QueryRowContext(ctx, "SELECT COUNT(*) FROM board_entries WHERE "+whereSQL, args...).Scan(&count)
	})
	return count, err
}

func (s *sqlStateStore) QueryBoardWithLease(lease *SwarmDBLease, q BoardPageQuery) ([]BoardEntry, error) {
	var out []BoardEntry
	err := s.withReadTable(lease, "QueryBoard", "board_entries", func(ctx context.Context, db *sql.DB) error {
		whereSQL, args := s.buildBoardWhereSQL(q)
		tailMode, orderDir := q.Tail && q.SinceSeq == 0 && q.Limit > 0, "ASC"
		if tailMode {
			orderDir = "DESC"
		}
		query := "SELECT entry_json FROM board_entries WHERE " + whereSQL + " ORDER BY seq " + orderDir
		if q.Limit > 0 {
			query, args = query+" LIMIT ?", append(args, q.Limit)
		}
		var err error
		if out, err = queryJSONList[BoardEntry](ctx, db, query, args, "board_entries", nil); err != nil {
			return err
		}
		if tailMode {
			slices.Reverse(out)
		}
		return nil
	})
	return out, err
}

func (s *sqlStateStore) LoadBlackboard(swarmID string) ([]BlackboardEntry, error) {
	return withSwarmLease(s, swarmID, func(sid string, lease *SwarmDBLease) ([]BlackboardEntry, error) {
		var out []BlackboardEntry
		err := s.withReadTable(lease, "LoadBlackboard", "blackboard_entries", func(ctx context.Context, db *sql.DB) (err error) {
			out, err = queryJSONList(ctx, db, `SELECT entry_json FROM blackboard_entries WHERE swarm_id = ? ORDER BY seq ASC`, []any{sid}, "blackboard_entries", cloneBlackboardEntry)
			return err
		})
		return out, err
	})
}

func (s *sqlStateStore) AppendBlackboard(swarmID string, entry BlackboardEntry) error {
	_, err := withSwarmLease(s, swarmID, func(sid string, lease *SwarmDBLease) (struct{}, error) {
		if entry.SwarmID != "" && entry.SwarmID != sid {
			return struct{}{}, fmt.Errorf("blackboard entry swarm_id %q does not match target %q", entry.SwarmID, sid)
		}
		entry.SwarmID = cmp.Or(entry.SwarmID, sid)
		raw, err := json.Marshal(entry)
		if err != nil {
			return struct{}{}, fmt.Errorf("marshal blackboard entry: %w", err)
		}
		return struct{}{}, s.withWriteOp(lease, "wal_append_blackboard", len(raw), func(ctx context.Context, writeDB *sql.DB) error {
			return execInTx(ctx, writeDB, nil, func(tx *sql.Tx) error {
				if _, err := tx.ExecContext(ctx,
					`INSERT INTO blackboard_entries (swarm_id, seq, id, kind, domain, status, author, entry_sha256, prev_sha256, entry_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
					sid, int64(entry.Seq), entry.ID, entry.Kind, entry.Domain, entry.Status, entry.Author, entry.EntrySHA256, entry.PrevSHA256, raw,
				); err != nil {
					if msg := err.Error(); strings.Contains(msg, "UNIQUE constraint failed") || strings.Contains(msg, "SQLITE_CONSTRAINT_UNIQUE") || strings.Contains(msg, "constraint failed: UNIQUE") {
						return fmt.Errorf("%w: id=%q (%v)", ErrDuplicateBlackboardID, entry.ID, err)
					}
					return fmt.Errorf("insert blackboard entry seq=%d id=%q: %w", entry.Seq, entry.ID, err)
				}
				return insertBlackboardFilesTx(ctx, tx, sid, entry.Seq, entry.Files)
			})
		})
	})
	return err
}

func (s *sqlStateStore) QueryBlackboard(swarmID string, q BlackboardQuery) ([]BlackboardEntry, error) {
	return withSwarmLease(s, swarmID, func(sid string, lease *SwarmDBLease) ([]BlackboardEntry, error) {
		var out []BlackboardEntry
		filePrefix, hasFilesTable := normalizeBlackboardFilePath(q.FilePrefix), false
		err := s.withReadTable(lease, "QueryBlackboard", "blackboard_entries", func(ctx context.Context, db *sql.DB) (err error) {
			where, args := []string{"blackboard_entries.swarm_id = ?"}, []any{sid}
			appendEqFilters(&where, &args,
				[2]string{"blackboard_entries.domain", strings.TrimSpace(q.Domain)},
				[2]string{"blackboard_entries.kind", strings.ToLower(strings.TrimSpace(q.Kind))},
				[2]string{"blackboard_entries.status", strings.ToLower(strings.TrimSpace(q.Status))},
			)
			if q.SinceSeq > 0 {
				where, args = append(where, "blackboard_entries.seq > ?"), append(args, int64(q.SinceSeq))
			}
			if filePrefix != "" {
				if hasFilesTable, err = cachedTableExists(ctx, lease, db, nil, "blackboard_files"); err != nil {
					return err
				}
				if hasFilesTable {
					lo, hi, hasHi := prefixByteRange(filePrefix)
					cond := "EXISTS (SELECT 1 FROM blackboard_files bf WHERE bf.swarm_id = blackboard_entries.swarm_id AND bf.seq = blackboard_entries.seq AND bf.file >= ?"
					if hasHi {
						where, args = append(where, cond+" AND bf.file < ?)"), append(args, lo, hi)
					} else {
						where, args = append(where, cond+")"), append(args, lo)
					}
				}
			}
			query := "SELECT entry_json FROM blackboard_entries WHERE " + strings.Join(where, " AND ") + " ORDER BY blackboard_entries.seq ASC"
			if q.Limit > 0 && (filePrefix == "" || hasFilesTable) {
				query, args = query+" LIMIT ?", append(args, q.Limit)
			}
			out, err = queryJSONList(ctx, db, query, args, "blackboard_entries", cloneBlackboardEntry)
			return err
		})
		if err == nil && filePrefix != "" && !hasFilesTable {
			return FilterBlackboardEntries(out, q), nil
		}
		return out, err
	})
}

func boardEntryRoutingCols(e BoardEntry) (channel, threadID, intent string, ttlHops int) {
	channel, threadID, intent, ttlHops = strings.TrimSpace(e.Channel), strings.TrimSpace(e.ThreadID), strings.TrimSpace(e.Intent), e.TTLHops
	if len(e.Meta) > 0 {
		channel, threadID, intent = cmp.Or(channel, strings.TrimSpace(e.Meta["channel"])), cmp.Or(threadID, strings.TrimSpace(e.Meta["thread_id"])), cmp.Or(intent, strings.TrimSpace(e.Meta["intent"]))
		if ttlHops == 0 {
			if parsed, err := strconv.Atoi(strings.TrimSpace(e.Meta["ttl_hops"])); err == nil {
				ttlHops = parsed
			}
		}
	}
	return channel, threadID, intent, ttlHops
}

func upsertJSONTx(ctx context.Context, tx *sql.Tx, label, query string, val any, args ...any) error {
	raw, err := json.Marshal(val)
	if err != nil {
		return fmt.Errorf("marshal %s: %w", label, err)
	}
	if _, err := tx.ExecContext(ctx, query, append(args, raw)...); err != nil {
		return fmt.Errorf("upsert %s: %w", label, err)
	}
	return nil
}

func upsertMemberTx(ctx context.Context, tx *sql.Tx, swarmID, name string, mem *MemberRecord) error {
	return upsertJSONTx(ctx, tx, "swarm_members "+name,
		`INSERT INTO swarm_members (swarm_id, name, conv_id, role, state, last_read_seq, last_seen_seq, fork_source_conv_id, fork_root_conv_id, member_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(swarm_id, name) DO UPDATE SET conv_id=excluded.conv_id, role=excluded.role, state=excluded.state, last_read_seq=excluded.last_read_seq, last_seen_seq=excluded.last_seen_seq, fork_source_conv_id=CASE WHEN swarm_members.fork_source_conv_id != '' THEN swarm_members.fork_source_conv_id ELSE excluded.fork_source_conv_id END, fork_root_conv_id=CASE WHEN swarm_members.fork_root_conv_id != '' THEN swarm_members.fork_root_conv_id ELSE excluded.fork_root_conv_id END, member_json=excluded.member_json`,
		mem, swarmID, name, mem.ConversationID, mem.Role, mem.State, int64(mem.LastReadSeq), int64(mem.LastSeenPromptSeq),
		strings.TrimSpace(mem.ForkSourceConvID), strings.TrimSpace(mem.ForkRootConvID))
}

func syncRowsTx[T any](ctx context.Context, tx *sql.Tx, table, keyCol, swarmID string, all bool, deleted, dirty map[string]struct{}, items map[string]*T, upsert func(context.Context, *sql.Tx, string, string, *T) error) error {
	var toDelete, toUpsert []string
	if all {
		if err := iterRows(ctx, tx, fmt.Sprintf(`SELECT %s FROM %s WHERE swarm_id = ?`, keyCol, table), []any{swarmID}, func(rows *sql.Rows) error {
			var k string
			if err := rows.Scan(&k); err != nil {
				return err
			}
			if items[k] == nil {
				toDelete = append(toDelete, k)
			}
			return nil
		}); err != nil {
			return err
		}
		toUpsert = slices.Sorted(maps.Keys(items))
	} else {
		toDelete = sortedKeys(deleted)
		for _, k := range sortedKeys(dirty) {
			if items[k] == nil {
				toDelete = append(toDelete, k)
			} else {
				toUpsert = append(toUpsert, k)
			}
		}
	}
	if len(toDelete) > 0 {
		delSQL := fmt.Sprintf(`DELETE FROM %s WHERE swarm_id = ? AND %s = ?`, table, keyCol)
		for _, k := range toDelete {
			if _, err := tx.ExecContext(ctx, delSQL, swarmID, k); err != nil {
				return fmt.Errorf("delete %s %q: %w", table, k, err)
			}
		}
	}
	for _, k := range toUpsert {
		if v := items[k]; v != nil {
			if err := upsert(ctx, tx, swarmID, k, v); err != nil {
				return err
			}
		}
	}
	return nil
}

var sqlDBSchemaCacheByDB sync.Map // map[*sql.DB]*sqlHandleSchemaCache

func getOrCreateDBSchemaCache(db *sql.DB) *sqlHandleSchemaCache {
	return loadOrInitSyncMap(&sqlDBSchemaCacheByDB, db, newSQLHandleSchemaCache)
}

func clearSQLDBSchemaCache(db *sql.DB) {
	if db != nil {
		sqlDBSchemaCacheByDB.Delete(db)
	}
}

func schemaCacheForLease(lease *SwarmDBLease, db *sql.DB) *sqlHandleSchemaCache {
	if lease != nil && lease.handle != nil && lease.handle.schemaCache != nil {
		return lease.handle.schemaCache
	}
	return getOrCreateDBSchemaCache(db)
}

func cachedSchemaLookup[V any](lease *SwarmDBLease, db *sql.DB, get func(*sqlHandleSchemaCache) (V, bool), put func(*sqlHandleSchemaCache, V), fetch func() (V, bool, error)) (V, error) {
	cache := schemaCacheForLease(lease, db)
	if cache != nil {
		cache.mu.RLock()
		v, ok := get(cache)
		cache.mu.RUnlock()
		if ok {
			return v, nil
		}
	}
	v, store, err := fetch()
	if err == nil && store && cache != nil {
		cache.mu.Lock()
		put(cache, v)
		cache.mu.Unlock()
	}
	return v, err
}

func cachedTableExists(ctx context.Context, lease *SwarmDBLease, db *sql.DB, tx *sql.Tx, table string) (bool, error) {
	return cachedSchemaLookup(lease, db,
		func(c *sqlHandleSchemaCache) (bool, bool) { return c.tableExists[table], c.tableExists[table] },
		func(c *sqlHandleSchemaCache, _ bool) { c.tableExists[table] = true },
		func() (bool, bool, error) {
			var rq sqlRowQuerier = db
			if tx != nil {
				rq = tx
			}
			if rq == nil {
				return false, false, nil
			}
			var one int
			err := rq.QueryRowContext(ctx, `SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?`, table).Scan(&one)
			if errors.Is(err, sql.ErrNoRows) {
				return false, false, nil
			}
			if err != nil {
				return false, false, fmt.Errorf("check table %q: %w", table, err)
			}
			return true, true, nil
		})
}

func cachedTableColumns(ctx context.Context, lease *SwarmDBLease, db *sql.DB, tx *sql.Tx, table string) (map[string]bool, error) {
	return cachedSchemaLookup(lease, db,
		func(c *sqlHandleSchemaCache) (map[string]bool, bool) {
			cols := c.tableCols[table]
			return cols, len(cols) > 0
		},
		func(c *sqlHandleSchemaCache, cols map[string]bool) { c.tableCols[table] = cols },
		func() (map[string]bool, bool, error) {
			cols, err := sqliteTableColumnsTx(ctx, tx, table)
			return cols, err == nil && len(cols) > 0, err
		})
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

func sortedKeys(m map[string]struct{}) []string { return slices.Sorted(maps.Keys(m)) }

func sqlitePathFromDSN(dsn string) string {
	dsn = strings.TrimSpace(dsn)
	low := strings.ToLower(dsn)
	if dsn == "" || dsn == ":memory:" || strings.HasPrefix(low, "file::memory:") || strings.Contains(low, "mode=memory") {
		return ""
	}
	if strings.HasPrefix(low, "file:") {
		if u, err := url.Parse(dsn); err == nil && u.Path != "" {
			return filepath.FromSlash(u.Path)
		}
		return ""
	}
	return dsn
}

func (s *sqlStateStore) observeDBSizeBytes(lease *SwarmDBLease, approxBytes int) {
	if telemetry.IsDisabled() || s == nil {
		return
	}
	n := s.obsWrites.Add(1)
	b := s.obsApproxBytes.Add(int64(max(256, approxBytes)))
	nowNano, lastNano := time.Now().UnixNano(), s.obsLastNano.Load()
	if n != 1 && n%observeDBSizeWriteStride != 0 && b < observeDBSizeByteStride && (lastNano == 0 || nowNano-lastNano < int64(observeDBSizeSampleInterval)) {
		return
	}
	s.obsApproxBytes.Store(0)
	s.obsLastNano.Store(nowNano)
	dbPath := s.dbPath
	if dbPath == "" && lease != nil {
		dbPath = resolveSQLStateDBPath(lease.backend, s.swarmID)
	}
	if info, err := os.Stat(dbPath); dbPath != "" && err == nil {
		total := info.Size()
		if walInfo, err := os.Stat(dbPath + "-wal"); err == nil {
			total += walInfo.Size()
		}
		telemetry.Default().Nexum.ObserveDBSize(dbPath, total)
	}
}
