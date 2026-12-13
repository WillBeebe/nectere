package comlinkbridge

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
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

	federationSQLiteCacheSizeKB     = -256
	federationSQLiteShrinkInterval  = 30 * time.Second
	federationSQLiteShrinkWriteStep = 256
	nonceZeroUnixNano               = int64(math.MinInt64)
)

// fedBlobHash computes a 128-bit content hash (zero pointers, zero heap allocs)
// replacing full-JSON shadow strings in sqlFederationStore's dirty-check maps.
func fedBlobHash(raw []byte) [16]byte {
	sum := sha256.Sum256(raw)
	var out [16]byte
	copy(out[:], sum[:16])
	return out
}

// nonceDigest stores exact 1ns UTC timestamps in 16 pointer-free bytes (zero heap strings).
type nonceDigest struct {
	expiresUnixNano int64
	seenUnixNano    int64
}

func makeNonceDigest(exp, seen time.Time) nonceDigest {
	expNano := nonceZeroUnixNano
	if !exp.IsZero() {
		expNano = exp.UTC().UnixNano()
	}
	seenNano := nonceZeroUnixNano
	if !seen.IsZero() {
		seenNano = seen.UTC().UnixNano()
	}
	return nonceDigest{expiresUnixNano: expNano, seenUnixNano: seenNano}
}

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
	dbPath                         string
	mu                             sync.Mutex
	db                             *sql.DB
	closed                         bool
	circuits, dispatches, children map[string][16]byte
	nonces                         map[string]nonceDigest
	writesSinceShrink              int
	lastShrinkAt                   time.Time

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
	s.circuits = make(map[string][16]byte)
	s.dispatches = make(map[string][16]byte)
	s.children = make(map[string][16]byte)
	s.nonces = make(map[string]nonceDigest)
}

func (s *sqlFederationStore) maybeShrinkMemoryLocked(written int, force bool) {
	if s.db == nil || s.closed {
		return
	}
	s.writesSinceShrink += written
	now := time.Now()
	if !force && (s.writesSinceShrink < federationSQLiteShrinkWriteStep || (!s.lastShrinkAt.IsZero() && now.Sub(s.lastShrinkAt) < federationSQLiteShrinkInterval)) {
		return
	}
	s.writesSinceShrink = 0
	s.lastShrinkAt = now
	_, _ = s.db.Exec("PRAGMA shrink_memory;")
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
		fmt.Sprintf("PRAGMA cache_size=%d;", federationSQLiteCacheSizeKB),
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

func (s *sqlFederationStore) withOpenDB(fn func(*sql.DB) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return errors.New("comlinkbridge: federation store closed")
	}
	return fn(s.db)
}

func loadFedJSONTable[T any](db *sql.DB, table, keyCol, jsonCol string, cache map[string][16]byte) ([]T, error) {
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
		cache[key] = fedBlobHash(blob)
	}
	return out, rows.Err()
}

type fedDigestDelta[V comparable, R any] struct {
	next    map[string]V
	upserts []R
	deletes []string
}

func encodeIntoBuf(buf *bytes.Buffer, enc *json.Encoder, v any) ([]byte, error) {
	buf.Reset()
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte{'\n'}), nil
}

type circuitUpsertRow struct {
	peerNumber string
	raw        []byte
	updatedAt  string
}

type dispatchUpsertRow struct {
	key          string
	swarmID      string
	raw          []byte
	dispatchedAt string
}

type childUpsertRow struct {
	childSwarmID  string
	parentSwarmID string
	status        string
	raw           []byte
	updatedAt     string
}

type nonceUpsertRow struct {
	key       string
	expiresAt string
	seenAt    string
}

func applyFedDeletes(tx *sql.Tx, deleteStmt *sql.Stmt, deletes []string) error {
	if len(deletes) == 0 {
		return nil
	}
	st := tx.Stmt(deleteStmt)
	for _, k := range deletes {
		if _, err := st.Exec(k); err != nil {
			_ = st.Close()
			return err
		}
	}
	return st.Close()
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
			s.nonces[key] = makeNonceDigest(gn.ExpiresAt, gn.SeenAt)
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
// reusing a single scratch JSON buffer and 128-bit content digests so unchanged rows allocate
// zero copied JSON blobs or []any arg slices.
func (s *sqlFederationStore) SaveSnapshot(snap persistedFederationState) error {
	return s.withOpenDB(func(db *sql.DB) error {
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)

		dCirc := fedDigestDelta[[16]byte, circuitUpsertRow]{next: make(map[string][16]byte, len(snap.Circuits))}
		for _, pc := range snap.Circuits {
			if pc.PeerNumber == "" {
				continue
			}
			raw, err := encodeIntoBuf(&buf, enc, pc)
			if err != nil {
				return err
			}
			h := fedBlobHash(raw)
			dCirc.next[pc.PeerNumber] = h
			if prev, ok := s.circuits[pc.PeerNumber]; !ok || prev != h {
				dCirc.upserts = append(dCirc.upserts, circuitUpsertRow{
					peerNumber: pc.PeerNumber,
					raw:        bytes.Clone(raw),
					updatedAt:  formatFedTime(pc.UpdatedAt),
				})
			}
		}
		for oldKey := range s.circuits {
			if _, keep := dCirc.next[oldKey]; !keep {
				dCirc.deletes = append(dCirc.deletes, oldKey)
			}
		}

		dDisp := fedDigestDelta[[16]byte, dispatchUpsertRow]{next: make(map[string][16]byte, len(snap.ActiveDispatches))}
		for _, rec := range snap.ActiveDispatches {
			key := dispatchKey(rec.SwarmID, rec.TaskName, rec.MemberName)
			if key == "" {
				continue
			}
			raw, err := encodeIntoBuf(&buf, enc, rec)
			if err != nil {
				return err
			}
			h := fedBlobHash(raw)
			dDisp.next[key] = h
			if prev, ok := s.dispatches[key]; !ok || prev != h {
				dDisp.upserts = append(dDisp.upserts, dispatchUpsertRow{
					key:          key,
					swarmID:      rec.SwarmID,
					raw:          bytes.Clone(raw),
					dispatchedAt: formatFedTime(rec.DispatchedAt),
				})
			}
		}
		for oldKey := range s.dispatches {
			if _, keep := dDisp.next[oldKey]; !keep {
				dDisp.deletes = append(dDisp.deletes, oldKey)
			}
		}

		dChild := fedDigestDelta[[16]byte, childUpsertRow]{next: make(map[string][16]byte, len(snap.RemoteChildren))}
		for _, rc := range snap.RemoteChildren {
			if rc.ChildSwarmID == "" {
				continue
			}
			raw, err := encodeIntoBuf(&buf, enc, rc)
			if err != nil {
				return err
			}
			h := fedBlobHash(raw)
			dChild.next[rc.ChildSwarmID] = h
			if prev, ok := s.children[rc.ChildSwarmID]; !ok || prev != h {
				dChild.upserts = append(dChild.upserts, childUpsertRow{
					childSwarmID:  rc.ChildSwarmID,
					parentSwarmID: rc.ParentSwarmID,
					status:        rc.Status,
					raw:           bytes.Clone(raw),
					updatedAt:     formatFedTime(rc.UpdatedAt),
				})
			}
		}
		for oldKey := range s.children {
			if _, keep := dChild.next[oldKey]; !keep {
				dChild.deletes = append(dChild.deletes, oldKey)
			}
		}

		dNonce := fedDigestDelta[nonceDigest, nonceUpsertRow]{next: make(map[string]nonceDigest, len(snap.SeenGrantNonces))}
		for _, gn := range snap.SeenGrantNonces {
			if gn.Key == "" {
				continue
			}
			nd := makeNonceDigest(gn.ExpiresAt, gn.SeenAt)
			dNonce.next[gn.Key] = nd
			if prev, ok := s.nonces[gn.Key]; !ok || prev != nd {
				dNonce.upserts = append(dNonce.upserts, nonceUpsertRow{
					key:       gn.Key,
					expiresAt: formatFedTime(gn.ExpiresAt),
					seenAt:    formatFedTime(gn.SeenAt),
				})
			}
		}
		for oldKey := range s.nonces {
			if _, keep := dNonce.next[oldKey]; !keep {
				dNonce.deletes = append(dNonce.deletes, oldKey)
			}
		}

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
		if len(dCirc.upserts) > 0 {
			st := tx.Stmt(s.stmtUpsertCircuit)
			for _, u := range dCirc.upserts {
				if _, err := st.Exec(u.peerNumber, u.raw, u.updatedAt); err != nil {
					_ = st.Close()
					return err
				}
			}
			_ = st.Close()
		}
		if err := applyFedDeletes(tx, s.stmtDeleteCircuit, dCirc.deletes); err != nil {
			return err
		}
		if len(dDisp.upserts) > 0 {
			st := tx.Stmt(s.stmtUpsertDispatch)
			for _, u := range dDisp.upserts {
				if _, err := st.Exec(u.key, u.swarmID, u.raw, u.dispatchedAt); err != nil {
					_ = st.Close()
					return err
				}
			}
			_ = st.Close()
		}
		if err := applyFedDeletes(tx, s.stmtDeleteDispatch, dDisp.deletes); err != nil {
			return err
		}
		if len(dChild.upserts) > 0 {
			st := tx.Stmt(s.stmtUpsertChild)
			for _, u := range dChild.upserts {
				if _, err := st.Exec(u.childSwarmID, u.parentSwarmID, u.status, u.raw, u.updatedAt); err != nil {
					_ = st.Close()
					return err
				}
			}
			_ = st.Close()
		}
		if err := applyFedDeletes(tx, s.stmtDeleteChild, dChild.deletes); err != nil {
			return err
		}
		if len(dNonce.upserts) > 0 {
			st := tx.Stmt(s.stmtUpsertNonce)
			for _, u := range dNonce.upserts {
				if _, err := st.Exec(u.key, u.expiresAt, u.seenAt); err != nil {
					_ = st.Close()
					return err
				}
			}
			_ = st.Close()
		}
		if err := applyFedDeletes(tx, s.stmtDeleteNonce, dNonce.deletes); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		tx = nil
		s.circuits, s.dispatches, s.children, s.nonces = dCirc.next, dDisp.next, dChild.next, dNonce.next
		s.maybeShrinkMemoryLocked(totalChanges, false)
		return nil
	})
}

func (s *sqlFederationStore) execDigestStmtCache(cachePtr *map[string][16]byte, key string, digest [16]byte, remove bool, stmt **sql.Stmt, args ...any) error {
	return s.withOpenDB(func(_ *sql.DB) error {
		cache := *cachePtr
		if !remove {
			if prev, ok := cache[key]; ok && prev == digest {
				return nil
			}
		}
		if _, err := (*stmt).Exec(args...); err != nil {
			return err
		}
		if remove {
			delete(cache, key)
		} else {
			cache[key] = digest
		}
		s.maybeShrinkMemoryLocked(1, false)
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
	return s.execDigestStmtCache(&s.circuits, pc.PeerNumber, fedBlobHash(raw), false, &s.stmtUpsertCircuit, pc.PeerNumber, raw, formatFedTime(pc.UpdatedAt))
}

func (s *sqlFederationStore) DeleteCircuit(peerNumber string) error {
	if peerNumber == "" {
		return nil
	}
	return s.execDigestStmtCache(&s.circuits, peerNumber, [16]byte{}, true, &s.stmtDeleteCircuit, peerNumber)
}

func (s *sqlFederationStore) UpsertDispatch(rec RemoteDispatchRecord) error {
	key := dispatchKey(rec.SwarmID, rec.TaskName, rec.MemberName)
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return s.execDigestStmtCache(&s.dispatches, key, fedBlobHash(raw), false, &s.stmtUpsertDispatch, key, rec.SwarmID, raw, formatFedTime(rec.DispatchedAt))
}

func (s *sqlFederationStore) DeleteDispatch(key string) error {
	if key == "" {
		return nil
	}
	return s.execDigestStmtCache(&s.dispatches, key, [16]byte{}, true, &s.stmtDeleteDispatch, key)
}

func (s *sqlFederationStore) UpsertChild(rc RemoteChildRecord) error {
	raw, err := json.Marshal(rc)
	if err != nil {
		return err
	}
	return s.execDigestStmtCache(&s.children, rc.ChildSwarmID, fedBlobHash(raw), false, &s.stmtUpsertChild, rc.ChildSwarmID, rc.ParentSwarmID, rc.Status, raw, formatFedTime(rc.UpdatedAt))
}

func (s *sqlFederationStore) DeleteChild(childSwarmID string) error {
	return s.execDigestStmtCache(&s.children, childSwarmID, [16]byte{}, true, &s.stmtDeleteChild, childSwarmID)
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
	nd := makeNonceDigest(gn.ExpiresAt, gn.SeenAt)
	return s.withOpenDB(func(_ *sql.DB) error {
		if prev, ok := s.nonces[gn.Key]; ok && prev == nd {
			return nil
		}
		if _, err := s.stmtUpsertNonce.Exec(gn.Key, formatFedTime(gn.ExpiresAt), formatFedTime(gn.SeenAt)); err != nil {
			return err
		}
		s.nonces[gn.Key] = nd
		s.maybeShrinkMemoryLocked(1, false)
		return nil
	})
}

func (s *sqlFederationStore) DeleteNonce(nonceKey string) error {
	return s.withOpenDB(func(_ *sql.DB) error {
		if _, err := s.stmtDeleteNonce.Exec(nonceKey); err != nil {
			return err
		}
		delete(s.nonces, nonceKey)
		s.maybeShrinkMemoryLocked(1, false)
		return nil
	})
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
		s.maybeShrinkMemoryLocked(len(nonceKeys), false)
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
		cutoffNano := cutoffTime.UnixNano()
		res, err := s.stmtPruneNonces.Exec(cutoff)
		if err != nil {
			return err
		}
		pruned, _ = res.RowsAffected()
		if pruned > 0 {
			for k, nd := range s.nonces {
				if nd.expiresUnixNano != nonceZeroUnixNano && nd.expiresUnixNano <= cutoffNano {
					delete(s.nonces, k)
				}
			}
			s.maybeShrinkMemoryLocked(int(pruned), false)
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
	_, _ = s.db.ExecContext(ctx, "PRAGMA shrink_memory;")
	_, _ = s.db.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE);")
	cancel()
	err := s.db.Close()
	s.db = nil
	return err
}
