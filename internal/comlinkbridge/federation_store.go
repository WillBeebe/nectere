package comlinkbridge

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	EnvFederationStore    = "NECTERE_FEDERATION_STORE"
	FederationStoreJSON   = "json"
	FederationStoreSQLite = "sqlite"
	FederationDBFilename  = "comlink_federation.db"

	// fedTimeLayout is a fixed-width 30-char canonical UTC RFC3339Nano format whose
	// ASCII lexicographical order is strictly identical to chronological order (down to 1ns),
	// avoiding RFC3339Nano's variable-width '.' vs 'Z' ordering inversion in SQLite indexes.
	fedTimeLayout = "2006-01-02T15:04:05.000000000Z"

	upsertCircuitSQL  = `INSERT INTO fed_circuits(peer_number, circuit_json, updated_at) VALUES(?, ?, ?) ON CONFLICT(peer_number) DO UPDATE SET circuit_json=excluded.circuit_json, updated_at=excluded.updated_at`
	deleteCircuitSQL  = `DELETE FROM fed_circuits WHERE peer_number = ?`
	upsertDispatchSQL = `INSERT INTO fed_dispatches(dispatch_key, swarm_id, record_json, updated_at) VALUES(?, ?, ?, ?) ON CONFLICT(dispatch_key) DO UPDATE SET swarm_id=excluded.swarm_id, record_json=excluded.record_json, updated_at=excluded.updated_at`
	deleteDispatchSQL = `DELETE FROM fed_dispatches WHERE dispatch_key = ?`
	upsertChildSQL    = `INSERT INTO fed_children(child_swarm_id, parent_swarm_id, status, record_json, updated_at) VALUES(?, ?, ?, ?, ?) ON CONFLICT(child_swarm_id) DO UPDATE SET parent_swarm_id=excluded.parent_swarm_id, status=excluded.status, record_json=excluded.record_json, updated_at=excluded.updated_at`
	deleteChildSQL    = `DELETE FROM fed_children WHERE child_swarm_id = ?`
	getChildSQL       = `SELECT record_json FROM fed_children WHERE child_swarm_id = ?`
	upsertNonceSQL    = `INSERT INTO fed_nonces(nonce_key, expires_at, seen_at) VALUES(?, ?, ?) ON CONFLICT(nonce_key) DO UPDATE SET expires_at=excluded.expires_at, seen_at=excluded.seen_at`
	deleteNonceSQL    = `DELETE FROM fed_nonces WHERE nonce_key = ?`
	pruneNoncesSQL    = `DELETE FROM fed_nonces WHERE expires_at != '' AND expires_at <= ?`
)

func federationStoreBackendFromEnv(explicit string) string {
	v := strings.TrimSpace(explicit)
	if v == "" {
		v = strings.TrimSpace(os.Getenv(EnvFederationStore))
	}
	if strings.EqualFold(v, FederationStoreJSON) {
		return FederationStoreJSON
	}
	return FederationStoreSQLite
}

type federationStore interface {
	LoadAll() (persistedFederationState, error)
	SaveSnapshot(snap persistedFederationState) error
	UpsertChild(rc RemoteChildRecord) error
	DeleteChild(childSwarmID string) error
	GetChild(childSwarmID string) (*RemoteChildRecord, bool, error)
	RecordNonce(gn SeenGrantNonce) error
	DeleteNonce(nonceKey string) error
	PruneExpiredNonces(now time.Time) (int64, error)
	Close() error
}

var (
	_ federationStore    = (*sqlFederationStore)(nil)
	_ circuitPointStore  = (*sqlFederationStore)(nil)
	_ dispatchPointStore = (*sqlFederationStore)(nil)
)

type sqlFederationStore struct {
	dbPath                                 string
	mu                                     sync.Mutex
	db                                     *sql.DB
	closed                                 bool
	circuits, dispatches, children, nonces map[string]string

	stmtUpsertCircuit  *sql.Stmt
	stmtDeleteCircuit  *sql.Stmt
	stmtUpsertDispatch *sql.Stmt
	stmtDeleteDispatch *sql.Stmt
	stmtUpsertChild    *sql.Stmt
	stmtDeleteChild    *sql.Stmt
	stmtGetChild       *sql.Stmt
	stmtUpsertNonce    *sql.Stmt
	stmtDeleteNonce    *sql.Stmt
	stmtPruneNonces    *sql.Stmt
}

const federationSQLSchema = `
CREATE TABLE IF NOT EXISTS fed_circuits (peer_number TEXT PRIMARY KEY, circuit_json BLOB NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS fed_dispatches (dispatch_key TEXT PRIMARY KEY, swarm_id TEXT NOT NULL, record_json BLOB NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS fed_children (child_swarm_id TEXT PRIMARY KEY, parent_swarm_id TEXT NOT NULL, status TEXT NOT NULL, record_json BLOB NOT NULL, updated_at TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS idx_fed_children_parent ON fed_children(parent_swarm_id, status);
CREATE TABLE IF NOT EXISTS fed_nonces (nonce_key TEXT PRIMARY KEY, expires_at TEXT NOT NULL, seen_at TEXT NOT NULL DEFAULT '');
CREATE INDEX IF NOT EXISTS idx_fed_nonces_exp ON fed_nonces(expires_at);
`

func (s *sqlFederationStore) resetCaches() {
	s.circuits, s.dispatches, s.children, s.nonces = map[string]string{}, map[string]string{}, map[string]string{}, map[string]string{}
}

func (s *sqlFederationStore) prepareStmts() error {
	specs := []struct {
		dst   **sql.Stmt
		query string
	}{
		{&s.stmtUpsertCircuit, upsertCircuitSQL},
		{&s.stmtDeleteCircuit, deleteCircuitSQL},
		{&s.stmtUpsertDispatch, upsertDispatchSQL},
		{&s.stmtDeleteDispatch, deleteDispatchSQL},
		{&s.stmtUpsertChild, upsertChildSQL},
		{&s.stmtDeleteChild, deleteChildSQL},
		{&s.stmtGetChild, getChildSQL},
		{&s.stmtUpsertNonce, upsertNonceSQL},
		{&s.stmtDeleteNonce, deleteNonceSQL},
		{&s.stmtPruneNonces, pruneNoncesSQL},
	}
	for _, sp := range specs {
		st, err := s.db.Prepare(sp.query)
		if err != nil {
			s.closeStmtsLocked()
			return fmt.Errorf("prepare federation sqlite stmt: %w", err)
		}
		*sp.dst = st
	}
	return nil
}

func (s *sqlFederationStore) closeStmtsLocked() {
	for _, dst := range []**sql.Stmt{
		&s.stmtUpsertCircuit, &s.stmtDeleteCircuit,
		&s.stmtUpsertDispatch, &s.stmtDeleteDispatch,
		&s.stmtUpsertChild, &s.stmtDeleteChild, &s.stmtGetChild,
		&s.stmtUpsertNonce, &s.stmtDeleteNonce, &s.stmtPruneNonces,
	} {
		if *dst != nil {
			_ = (*dst).Close()
			*dst = nil
		}
	}
}

func newSQLFederationStore(dbPath, legacyJSONPath string) (*sqlFederationStore, error) {
	if strings.TrimSpace(dbPath) == "" {
		return nil, errors.New("comlinkbridge: federation sqlite db path is required")
	}
	if err := checkFederationWritableCompatibility(filepath.Dir(dbPath)); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		return nil, fmt.Errorf("mkdir federation db dir: %w", err)
	}
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("open federation sqlite db %s: %w", dbPath, err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, stmt := range []string{
		"PRAGMA journal_mode=WAL;",
		"PRAGMA busy_timeout=5000;",
		"PRAGMA synchronous=NORMAL;",
		"PRAGMA temp_store=MEMORY;",
		"PRAGMA cache_size=-16000;",
		federationSQLSchema,
	} {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("init federation sqlite: %w", err)
		}
	}
	_ = os.Chmod(dbPath, 0o600)

	s := &sqlFederationStore{dbPath: dbPath, db: db}
	s.resetCaches()
	if err := s.prepareStmts(); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := s.normalizeLegacyNonceTimestamps(); err != nil {
		_ = s.Close()
		return nil, err
	}
	if strings.TrimSpace(legacyJSONPath) != "" {
		if err := s.importLegacyJSONIfEmpty(legacyJSONPath); err != nil {
			_ = s.Close()
			return nil, err
		}
	}
	return s, nil
}

// normalizeLegacyNonceTimestamps rewrites any pre-existing variable-width RFC3339/RFC3339Nano
// or non-UTC offset rows in fed_nonces to canonical 30-char fedTimeLayout once on store open
// so indexed SQLite range pruning (expires_at <= ?) is exact for upgraded databases.
func (s *sqlFederationStore) normalizeLegacyNonceTimestamps() error {
	rows, err := s.db.Query(
		`SELECT nonce_key, expires_at, seen_at FROM fed_nonces
		 WHERE (expires_at != '' AND (length(expires_at) != 30 OR substr(expires_at, 20, 1) != '.' OR substr(expires_at, 30, 1) != 'Z'))
		    OR (seen_at != '' AND (length(seen_at) != 30 OR substr(seen_at, 20, 1) != '.' OR substr(seen_at, 30, 1) != 'Z'))`,
	)
	if err != nil {
		return fmt.Errorf("scan legacy nonce timestamps: %w", err)
	}
	type normRow struct {
		key, exp, seen string
	}
	var updates []normRow
	for rows.Next() {
		var key, expRaw, seenRaw string
		if err := rows.Scan(&key, &expRaw, &seenRaw); err != nil {
			_ = rows.Close()
			return err
		}
		expNorm, seenNorm := expRaw, seenRaw
		if expRaw != "" {
			if t := parseFedTime(expRaw); !t.IsZero() {
				expNorm = formatFedTime(t)
			}
		}
		if seenRaw != "" {
			if t := parseFedTime(seenRaw); !t.IsZero() {
				seenNorm = formatFedTime(t)
			}
		}
		if expNorm != expRaw || seenNorm != seenRaw {
			updates = append(updates, normRow{key: key, exp: expNorm, seen: seenNorm})
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	_ = rows.Close()
	if len(updates) == 0 {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()
	st := tx.Stmt(s.stmtUpsertNonce)
	for _, u := range updates {
		if _, err := st.Exec(u.key, u.exp, u.seen); err != nil {
			_ = st.Close()
			return err
		}
	}
	_ = st.Close()
	if err := tx.Commit(); err != nil {
		return err
	}
	tx = nil
	return nil
}

func (s *sqlFederationStore) importLegacyJSONIfEmpty(legacyJSONPath string) error {
	raw, err := os.ReadFile(legacyJSONPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read legacy federation json %s: %w", legacyJSONPath, err)
	}
	for _, tbl := range []string{"fed_circuits", "fed_dispatches", "fed_children", "fed_nonces"} {
		var n int
		if err := s.db.QueryRow("SELECT COUNT(*) FROM " + tbl).Scan(&n); err != nil {
			return fmt.Errorf("count %s: %w", tbl, err)
		}
		if n > 0 {
			return nil
		}
	}
	var snap persistedFederationState
	if err := json.Unmarshal(raw, &snap); err != nil {
		return fmt.Errorf("decode legacy federation json %s: %w", legacyJSONPath, err)
	}
	return s.SaveSnapshot(snap)
}

func formatFedTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(fedTimeLayout)
}

func parseFedTime(raw string) time.Time {
	raw = strings.TrimSpace(raw)
	for _, layout := range []string{fedTimeLayout, time.RFC3339Nano, time.RFC3339} {
		if t, err := time.Parse(layout, raw); err == nil {
			return t.UTC()
		}
	}
	return time.Time{}
}

func nonceFingerprint(gn SeenGrantNonce) string {
	return formatFedTime(gn.ExpiresAt) + "|" + formatFedTime(gn.SeenAt)
}

func (s *sqlFederationStore) withOpenDB(fn func(*sql.DB) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return errors.New("comlinkbridge: federation store closed")
	}
	return fn(s.db)
}

func loadFedJSONTable[T any](db *sql.DB, table, keyCol, jsonCol string, cache map[string]string) ([]T, error) {
	rows, err := db.Query("SELECT " + keyCol + ", " + jsonCol + " FROM " + table)
	if err != nil {
		return nil, fmt.Errorf("query %s: %w", table, err)
	}
	defer rows.Close()
	var out []T
	for rows.Next() {
		var key string
		var blob []byte
		if err := rows.Scan(&key, &blob); err != nil {
			return nil, err
		}
		var item T
		if err := json.Unmarshal(blob, &item); err != nil {
			return nil, fmt.Errorf("decode %s %s: %w", table, key, err)
		}
		out = append(out, item)
		cache[key] = string(blob)
	}
	return out, rows.Err()
}

type encodedFedRow struct {
	key  string
	fp   string
	args []any
}

type fedTableDelta struct {
	next    map[string]string
	upserts [][]any
	deletes []string
}

func encodeFedRows[T any](items []T, encode func(T) (string, string, []any, error)) ([]encodedFedRow, error) {
	rows := make([]encodedFedRow, 0, len(items))
	for _, item := range items {
		key, fp, args, err := encode(item)
		if err != nil {
			return nil, err
		}
		if key == "" {
			continue
		}
		rows = append(rows, encodedFedRow{key: key, fp: fp, args: args})
	}
	return rows, nil
}

func diffFedRows(prev map[string]string, rows []encodedFedRow) fedTableDelta {
	next := make(map[string]string, len(rows))
	var upserts [][]any
	for _, r := range rows {
		next[r.key] = r.fp
		if prev[r.key] != r.fp {
			upserts = append(upserts, r.args)
		}
	}
	var deletes []string
	for oldKey := range prev {
		if _, keep := next[oldKey]; !keep {
			deletes = append(deletes, oldKey)
		}
	}
	return fedTableDelta{next: next, upserts: upserts, deletes: deletes}
}

func applyFedTableDelta(tx *sql.Tx, upsertStmt, deleteStmt *sql.Stmt, d fedTableDelta) error {
	if len(d.upserts) > 0 {
		st := tx.Stmt(upsertStmt)
		for _, args := range d.upserts {
			if _, err := st.Exec(args...); err != nil {
				_ = st.Close()
				return err
			}
		}
		_ = st.Close()
	}
	if len(d.deletes) > 0 {
		st := tx.Stmt(deleteStmt)
		for _, k := range d.deletes {
			if _, err := st.Exec(k); err != nil {
				_ = st.Close()
				return err
			}
		}
		_ = st.Close()
	}
	return nil
}

func (s *sqlFederationStore) LoadAll() (persistedFederationState, error) {
	snap := persistedFederationState{Version: 1}
	err := s.withOpenDB(func(db *sql.DB) error {
		s.resetCaches()
		var err error
		if snap.Circuits, err = loadFedJSONTable[persistedCircuit](db, "fed_circuits", "peer_number", "circuit_json", s.circuits); err != nil {
			return err
		}
		if snap.ActiveDispatches, err = loadFedJSONTable[RemoteDispatchRecord](db, "fed_dispatches", "dispatch_key", "record_json", s.dispatches); err != nil {
			return err
		}
		if snap.RemoteChildren, err = loadFedJSONTable[RemoteChildRecord](db, "fed_children", "child_swarm_id", "record_json", s.children); err != nil {
			return err
		}
		rows, err := db.Query("SELECT nonce_key, expires_at, seen_at FROM fed_nonces")
		if err != nil {
			return fmt.Errorf("query fed_nonces: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var key, expRaw, seenRaw string
			if err := rows.Scan(&key, &expRaw, &seenRaw); err != nil {
				return err
			}
			gn := SeenGrantNonce{Key: key, ExpiresAt: parseFedTime(expRaw), SeenAt: parseFedTime(seenRaw)}
			snap.SeenGrantNonces = append(snap.SeenGrantNonces, gn)
			s.nonces[key] = nonceFingerprint(gn)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
		return loadRemoteJournalSQL(db, &snap)
	})
	return snap, err
}

// SaveSnapshot atomically reconciles changed and deleted rows inside one SQLite transaction,
// marshaling outside s.mu and reusing pre-prepared statements only for actual deltas.
func (s *sqlFederationStore) SaveSnapshot(snap persistedFederationState) error {
	circuitRows, err := encodeFedRows(snap.Circuits, func(pc persistedCircuit) (string, string, []any, error) {
		if pc.PeerNumber == "" {
			return "", "", nil, nil
		}
		raw, err := json.Marshal(pc)
		return pc.PeerNumber, string(raw), []any{pc.PeerNumber, raw, formatFedTime(pc.UpdatedAt)}, err
	})
	if err != nil {
		return err
	}
	dispatchRows, err := encodeFedRows(snap.ActiveDispatches, func(rec RemoteDispatchRecord) (string, string, []any, error) {
		key := dispatchKey(rec.SwarmID, rec.TaskName, rec.MemberName)
		raw, err := json.Marshal(rec)
		return key, string(raw), []any{key, rec.SwarmID, raw, formatFedTime(rec.DispatchedAt)}, err
	})
	if err != nil {
		return err
	}
	childRows, err := encodeFedRows(snap.RemoteChildren, func(rc RemoteChildRecord) (string, string, []any, error) {
		if rc.ChildSwarmID == "" {
			return "", "", nil, nil
		}
		raw, err := json.Marshal(rc)
		return rc.ChildSwarmID, string(raw), []any{rc.ChildSwarmID, rc.ParentSwarmID, rc.Status, raw, formatFedTime(rc.UpdatedAt)}, err
	})
	if err != nil {
		return err
	}
	nonceRows, err := encodeFedRows(snap.SeenGrantNonces, func(gn SeenGrantNonce) (string, string, []any, error) {
		if gn.Key == "" {
			return "", "", nil, nil
		}
		return gn.Key, nonceFingerprint(gn), []any{gn.Key, formatFedTime(gn.ExpiresAt), formatFedTime(gn.SeenAt)}, nil
	})
	if err != nil {
		return err
	}

	return s.withOpenDB(func(db *sql.DB) error {
		dCirc := diffFedRows(s.circuits, circuitRows)
		dDisp := diffFedRows(s.dispatches, dispatchRows)
		dChild := diffFedRows(s.children, childRows)
		dNonce := diffFedRows(s.nonces, nonceRows)

		totalChanges := len(dCirc.upserts) + len(dCirc.deletes) +
			len(dDisp.upserts) + len(dDisp.deletes) +
			len(dChild.upserts) + len(dChild.deletes) +
			len(dNonce.upserts) + len(dNonce.deletes)
		if totalChanges == 0 && snap.Compatibility == nil {
			return nil
		}

		if snap.Compatibility != nil {
			if _, err := db.Exec("PRAGMA synchronous=FULL"); err != nil {
				return err
			}
		}
		tx, err := db.Begin()
		if err != nil {
			return err
		}
		defer func() {
			if tx != nil {
				_ = tx.Rollback()
			}
		}()
		if err := saveRemoteJournalTx(tx, snap); err != nil {
			return err
		}
		if err := applyFedTableDelta(tx, s.stmtUpsertCircuit, s.stmtDeleteCircuit, dCirc); err != nil {
			return err
		}
		if err := applyFedTableDelta(tx, s.stmtUpsertDispatch, s.stmtDeleteDispatch, dDisp); err != nil {
			return err
		}
		if err := applyFedTableDelta(tx, s.stmtUpsertChild, s.stmtDeleteChild, dChild); err != nil {
			return err
		}
		if err := applyFedTableDelta(tx, s.stmtUpsertNonce, s.stmtDeleteNonce, dNonce); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		tx = nil
		s.circuits, s.dispatches, s.children, s.nonces = dCirc.next, dDisp.next, dChild.next, dNonce.next
		return nil
	})
}

func (s *sqlFederationStore) execStmtCache(cachePtr *map[string]string, key, cacheVal string, remove bool, stmt **sql.Stmt, args ...any) error {
	return s.withOpenDB(func(_ *sql.DB) error {
		cache := *cachePtr
		if !remove && cacheVal != "" && cache[key] == cacheVal {
			return nil
		}
		if _, err := (*stmt).Exec(args...); err != nil {
			return err
		}
		if remove {
			delete(cache, key)
		} else {
			cache[key] = cacheVal
		}
		return nil
	})
}

func (s *sqlFederationStore) UpsertCircuit(pc persistedCircuit) error {
	if pc.PeerNumber == "" {
		return nil
	}
	raw, err := json.Marshal(pc)
	if err != nil {
		return err
	}
	return s.execStmtCache(&s.circuits, pc.PeerNumber, string(raw), false, &s.stmtUpsertCircuit, pc.PeerNumber, raw, formatFedTime(pc.UpdatedAt))
}

func (s *sqlFederationStore) DeleteCircuit(peerNumber string) error {
	if peerNumber == "" {
		return nil
	}
	return s.execStmtCache(&s.circuits, peerNumber, "", true, &s.stmtDeleteCircuit, peerNumber)
}

func (s *sqlFederationStore) UpsertDispatch(rec RemoteDispatchRecord) error {
	key := dispatchKey(rec.SwarmID, rec.TaskName, rec.MemberName)
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return s.execStmtCache(&s.dispatches, key, string(raw), false, &s.stmtUpsertDispatch, key, rec.SwarmID, raw, formatFedTime(rec.DispatchedAt))
}

func (s *sqlFederationStore) DeleteDispatch(key string) error {
	if key == "" {
		return nil
	}
	return s.execStmtCache(&s.dispatches, key, "", true, &s.stmtDeleteDispatch, key)
}

func (s *sqlFederationStore) UpsertChild(rc RemoteChildRecord) error {
	raw, err := json.Marshal(rc)
	if err != nil {
		return err
	}
	return s.execStmtCache(&s.children, rc.ChildSwarmID, string(raw), false, &s.stmtUpsertChild, rc.ChildSwarmID, rc.ParentSwarmID, rc.Status, raw, formatFedTime(rc.UpdatedAt))
}

func (s *sqlFederationStore) DeleteChild(childSwarmID string) error {
	return s.execStmtCache(&s.children, childSwarmID, "", true, &s.stmtDeleteChild, childSwarmID)
}

func (s *sqlFederationStore) GetChild(childSwarmID string) (*RemoteChildRecord, bool, error) {
	var blob []byte
	var found bool
	err := s.withOpenDB(func(_ *sql.DB) error {
		err := s.stmtGetChild.QueryRow(childSwarmID).Scan(&blob)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		found = true
		return nil
	})
	if err != nil || !found {
		return nil, false, err
	}
	var rc RemoteChildRecord
	if err := json.Unmarshal(blob, &rc); err != nil {
		return nil, false, err
	}
	return &rc, true, nil
}

func (s *sqlFederationStore) RecordNonce(gn SeenGrantNonce) error {
	return s.execStmtCache(&s.nonces, gn.Key, nonceFingerprint(gn), false, &s.stmtUpsertNonce, gn.Key, formatFedTime(gn.ExpiresAt), formatFedTime(gn.SeenAt))
}

func (s *sqlFederationStore) DeleteNonce(nonceKey string) error {
	return s.execStmtCache(&s.nonces, nonceKey, "", true, &s.stmtDeleteNonce, nonceKey)
}

// DeleteNonces removes a batch of nonce keys inside a single SQLite transaction
// using the pre-prepared delete statement instead of per-key autocommit transactions.
func (s *sqlFederationStore) DeleteNonces(nonceKeys []string) error {
	if len(nonceKeys) == 0 {
		return nil
	}
	if len(nonceKeys) == 1 {
		return s.DeleteNonce(nonceKeys[0])
	}
	return s.withOpenDB(func(db *sql.DB) error {
		tx, err := db.Begin()
		if err != nil {
			return err
		}
		defer func() {
			if tx != nil {
				_ = tx.Rollback()
			}
		}()
		st := tx.Stmt(s.stmtDeleteNonce)
		for _, k := range nonceKeys {
			if k == "" {
				continue
			}
			if _, err := st.Exec(k); err != nil {
				_ = st.Close()
				return err
			}
		}
		_ = st.Close()
		if err := tx.Commit(); err != nil {
			return err
		}
		tx = nil
		for _, k := range nonceKeys {
			delete(s.nonces, k)
		}
		return nil
	})
}

func (s *sqlFederationStore) PruneExpiredNonces(now time.Time) (int64, error) {
	var pruned int64
	err := s.withOpenDB(func(_ *sql.DB) error {
		if now.IsZero() {
			return nil
		}
		cutoffTime := now.UTC()
		cutoff := formatFedTime(cutoffTime)
		res, err := s.stmtPruneNonces.Exec(cutoff)
		if err != nil {
			return err
		}
		pruned, _ = res.RowsAffected()
		if pruned > 0 {
			for k, fp := range s.nonces {
				if exp, _, _ := strings.Cut(fp, "|"); exp != "" {
					if len(exp) == len(fedTimeLayout) && exp[19] == '.' && exp[29] == 'Z' {
						if exp <= cutoff {
							delete(s.nonces, k)
						}
					} else if t := parseFedTime(exp); !t.IsZero() && !t.After(cutoffTime) {
						delete(s.nonces, k)
					}
				}
			}
		}
		return nil
	})
	return pruned, err
}

func (s *sqlFederationStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return nil
	}
	s.closed = true
	s.closeStmtsLocked()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, _ = s.db.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE);")
	cancel()
	err := s.db.Close()
	s.db = nil
	return err
}
