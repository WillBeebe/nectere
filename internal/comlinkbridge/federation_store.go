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
	// EnvFederationStore selects the daemon-wide Comlink federation persistence backend:
	// "sqlite" (default, indexed WAL database comlink_federation.db with automatic one-shot
	// legacy JSON import) or "json" (opt-out rollback to atomic 0600 comlink_federation.json).
	EnvFederationStore    = "NECTERE_FEDERATION_STORE"
	FederationStoreJSON   = "json"
	FederationStoreSQLite = "sqlite"
	FederationDBFilename  = "comlink_federation.db"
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

// federationStore abstracts daemon-wide Comlink federation persistence so operators
// can switch from full-file JSON snapshots to indexed SQLite WAL (or future Postgres)
// with zero protocol changes.
type federationStore interface {
	LoadAll() (persistedFederationState, error)
	SaveSnapshot(snap persistedFederationState) error
	UpsertCircuit(pc persistedCircuit) error
	DeleteCircuit(peerNumber string) error
	UpsertDispatch(rec RemoteDispatchRecord) error
	DeleteDispatch(key string) error
	UpsertChild(rc RemoteChildRecord) error
	DeleteChild(childSwarmID string) error
	GetChild(childSwarmID string) (*RemoteChildRecord, bool, error)
	RecordNonce(gn SeenGrantNonce) error
	DeleteNonce(nonceKey string) error
	PruneExpiredNonces(now time.Time) (int64, error)
	Close() error
}

type sqlFederationStore struct {
	dbPath string

	mu         sync.Mutex
	db         *sql.DB
	closed     bool
	circuits   map[string]string // peerNumber -> last persisted JSON
	dispatches map[string]string // dispatchKey -> last persisted JSON
	children   map[string]string // childSwarmID -> last persisted JSON
	nonces     map[string]string // nonceKey -> last persisted expires|seen key
}

const federationSQLSchema = `
CREATE TABLE IF NOT EXISTS fed_circuits (
	peer_number TEXT PRIMARY KEY,
	circuit_json BLOB NOT NULL,
	updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS fed_dispatches (
	dispatch_key TEXT PRIMARY KEY,
	swarm_id TEXT NOT NULL,
	record_json BLOB NOT NULL,
	updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS fed_children (
	child_swarm_id TEXT PRIMARY KEY,
	parent_swarm_id TEXT NOT NULL,
	status TEXT NOT NULL,
	record_json BLOB NOT NULL,
	updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_fed_children_parent ON fed_children(parent_swarm_id, status);
CREATE TABLE IF NOT EXISTS fed_nonces (
	nonce_key TEXT PRIMARY KEY,
	expires_at TEXT NOT NULL,
	seen_at TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_fed_nonces_exp ON fed_nonces(expires_at);
`

func newSQLFederationStore(dbPath, legacyJSONPath string) (*sqlFederationStore, error) {
	if strings.TrimSpace(dbPath) == "" {
		return nil, errors.New("comlinkbridge: federation sqlite db path is required")
	}
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		return nil, fmt.Errorf("mkdir federation db dir: %w", err)
	}
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("open federation sqlite db %s: %w", dbPath, err)
	}
	// Single connection serializes writers cleanly without SQLITE_BUSY contention.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, pragma := range []string{
		"PRAGMA journal_mode=WAL;",
		"PRAGMA busy_timeout=5000;",
		"PRAGMA synchronous=NORMAL;",
		"PRAGMA temp_store=MEMORY;",
	} {
		if _, err := db.ExecContext(ctx, pragma); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("apply federation pragma %q: %w", pragma, err)
		}
	}
	if _, err := db.ExecContext(ctx, federationSQLSchema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init federation sqlite schema: %w", err)
	}
	_ = os.Chmod(dbPath, 0o600)

	s := &sqlFederationStore{
		dbPath:     dbPath,
		db:         db,
		circuits:   make(map[string]string),
		dispatches: make(map[string]string),
		children:   make(map[string]string),
		nonces:     make(map[string]string),
	}
	if strings.TrimSpace(legacyJSONPath) != "" {
		if err := s.importLegacyJSONIfEmpty(legacyJSONPath); err != nil {
			_ = s.Close()
			return nil, err
		}
	}
	return s, nil
}

func (s *sqlFederationStore) importLegacyJSONIfEmpty(legacyJSONPath string) error {
	raw, err := os.ReadFile(legacyJSONPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read legacy federation json %s: %w", legacyJSONPath, err)
	}
	var total int
	for _, tbl := range []string{"fed_circuits", "fed_dispatches", "fed_children", "fed_nonces"} {
		var n int
		if err := s.db.QueryRow("SELECT COUNT(*) FROM " + tbl).Scan(&n); err != nil {
			return fmt.Errorf("count %s: %w", tbl, err)
		}
		total += n
		if total > 0 {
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
	return t.UTC().Format(time.RFC3339Nano)
}

func parseFedTime(raw string) time.Time {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}
	}
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return t.UTC()
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t.UTC()
	}
	return time.Time{}
}

func nonceFingerprint(gn SeenGrantNonce) string {
	return formatFedTime(gn.ExpiresAt) + "|" + formatFedTime(gn.SeenAt)
}

func (s *sqlFederationStore) LoadAll() (persistedFederationState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return persistedFederationState{}, errors.New("comlinkbridge: federation store closed")
	}
	snap := persistedFederationState{Version: 1}
	s.circuits = make(map[string]string)
	s.dispatches = make(map[string]string)
	s.children = make(map[string]string)
	s.nonces = make(map[string]string)

	rows, err := s.db.Query("SELECT peer_number, circuit_json FROM fed_circuits")
	if err != nil {
		return snap, fmt.Errorf("query fed_circuits: %w", err)
	}
	for rows.Next() {
		var peer string
		var blob []byte
		if err := rows.Scan(&peer, &blob); err != nil {
			_ = rows.Close()
			return snap, err
		}
		var pc persistedCircuit
		if err := json.Unmarshal(blob, &pc); err != nil {
			_ = rows.Close()
			return snap, fmt.Errorf("decode fed_circuit %s: %w", peer, err)
		}
		snap.Circuits = append(snap.Circuits, pc)
		s.circuits[peer] = string(blob)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return snap, err
	}
	_ = rows.Close()

	rows, err = s.db.Query("SELECT dispatch_key, record_json FROM fed_dispatches")
	if err != nil {
		return snap, fmt.Errorf("query fed_dispatches: %w", err)
	}
	for rows.Next() {
		var key string
		var blob []byte
		if err := rows.Scan(&key, &blob); err != nil {
			_ = rows.Close()
			return snap, err
		}
		var rec RemoteDispatchRecord
		if err := json.Unmarshal(blob, &rec); err != nil {
			_ = rows.Close()
			return snap, fmt.Errorf("decode fed_dispatch %s: %w", key, err)
		}
		snap.ActiveDispatches = append(snap.ActiveDispatches, rec)
		s.dispatches[key] = string(blob)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return snap, err
	}
	_ = rows.Close()

	rows, err = s.db.Query("SELECT child_swarm_id, record_json FROM fed_children")
	if err != nil {
		return snap, fmt.Errorf("query fed_children: %w", err)
	}
	for rows.Next() {
		var cid string
		var blob []byte
		if err := rows.Scan(&cid, &blob); err != nil {
			_ = rows.Close()
			return snap, err
		}
		var rc RemoteChildRecord
		if err := json.Unmarshal(blob, &rc); err != nil {
			_ = rows.Close()
			return snap, fmt.Errorf("decode fed_child %s: %w", cid, err)
		}
		snap.RemoteChildren = append(snap.RemoteChildren, rc)
		s.children[cid] = string(blob)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return snap, err
	}
	_ = rows.Close()

	rows, err = s.db.Query("SELECT nonce_key, expires_at, seen_at FROM fed_nonces")
	if err != nil {
		return snap, fmt.Errorf("query fed_nonces: %w", err)
	}
	for rows.Next() {
		var key, expRaw, seenRaw string
		if err := rows.Scan(&key, &expRaw, &seenRaw); err != nil {
			_ = rows.Close()
			return snap, err
		}
		gn := SeenGrantNonce{
			Key:       key,
			ExpiresAt: parseFedTime(expRaw),
			SeenAt:    parseFedTime(seenRaw),
		}
		snap.SeenGrantNonces = append(snap.SeenGrantNonces, gn)
		s.nonces[key] = nonceFingerprint(gn)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return snap, err
	}
	_ = rows.Close()
	return snap, nil
}

// SaveSnapshot atomically reconciles changed and deleted rows inside a single SQLite
// transaction so steady-state updates only write modified records.
func (s *sqlFederationStore) SaveSnapshot(snap persistedFederationState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return errors.New("comlinkbridge: federation store closed")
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

	nextCircuits := make(map[string]string, len(snap.Circuits))
	for _, pc := range snap.Circuits {
		if pc.PeerNumber == "" {
			continue
		}
		raw, err := json.Marshal(pc)
		if err != nil {
			return err
		}
		str := string(raw)
		nextCircuits[pc.PeerNumber] = str
		if s.circuits[pc.PeerNumber] != str {
			if _, err := tx.Exec(
				`INSERT INTO fed_circuits(peer_number, circuit_json, updated_at) VALUES(?, ?, ?)
				 ON CONFLICT(peer_number) DO UPDATE SET circuit_json=excluded.circuit_json, updated_at=excluded.updated_at`,
				pc.PeerNumber, raw, formatFedTime(pc.UpdatedAt),
			); err != nil {
				return err
			}
		}
	}
	for oldKey := range s.circuits {
		if _, keep := nextCircuits[oldKey]; !keep {
			if _, err := tx.Exec(`DELETE FROM fed_circuits WHERE peer_number = ?`, oldKey); err != nil {
				return err
			}
		}
	}

	nextDispatches := make(map[string]string, len(snap.ActiveDispatches))
	for _, rec := range snap.ActiveDispatches {
		key := dispatchKey(rec.SwarmID, rec.TaskName, rec.MemberName)
		raw, err := json.Marshal(rec)
		if err != nil {
			return err
		}
		str := string(raw)
		nextDispatches[key] = str
		if s.dispatches[key] != str {
			if _, err := tx.Exec(
				`INSERT INTO fed_dispatches(dispatch_key, swarm_id, record_json, updated_at) VALUES(?, ?, ?, ?)
				 ON CONFLICT(dispatch_key) DO UPDATE SET swarm_id=excluded.swarm_id, record_json=excluded.record_json, updated_at=excluded.updated_at`,
				key, rec.SwarmID, raw, formatFedTime(rec.DispatchedAt),
			); err != nil {
				return err
			}
		}
	}
	for oldKey := range s.dispatches {
		if _, keep := nextDispatches[oldKey]; !keep {
			if _, err := tx.Exec(`DELETE FROM fed_dispatches WHERE dispatch_key = ?`, oldKey); err != nil {
				return err
			}
		}
	}

	nextChildren := make(map[string]string, len(snap.RemoteChildren))
	for _, rc := range snap.RemoteChildren {
		if rc.ChildSwarmID == "" {
			continue
		}
		raw, err := json.Marshal(rc)
		if err != nil {
			return err
		}
		str := string(raw)
		nextChildren[rc.ChildSwarmID] = str
		if s.children[rc.ChildSwarmID] != str {
			if _, err := tx.Exec(
				`INSERT INTO fed_children(child_swarm_id, parent_swarm_id, status, record_json, updated_at) VALUES(?, ?, ?, ?, ?)
				 ON CONFLICT(child_swarm_id) DO UPDATE SET parent_swarm_id=excluded.parent_swarm_id, status=excluded.status, record_json=excluded.record_json, updated_at=excluded.updated_at`,
				rc.ChildSwarmID, rc.ParentSwarmID, rc.Status, raw, formatFedTime(rc.UpdatedAt),
			); err != nil {
				return err
			}
		}
	}
	for oldKey := range s.children {
		if _, keep := nextChildren[oldKey]; !keep {
			if _, err := tx.Exec(`DELETE FROM fed_children WHERE child_swarm_id = ?`, oldKey); err != nil {
				return err
			}
		}
	}

	nextNonces := make(map[string]string, len(snap.SeenGrantNonces))
	for _, gn := range snap.SeenGrantNonces {
		if gn.Key == "" {
			continue
		}
		fp := nonceFingerprint(gn)
		nextNonces[gn.Key] = fp
		if s.nonces[gn.Key] != fp {
			if _, err := tx.Exec(
				`INSERT INTO fed_nonces(nonce_key, expires_at, seen_at) VALUES(?, ?, ?)
				 ON CONFLICT(nonce_key) DO UPDATE SET expires_at=excluded.expires_at, seen_at=excluded.seen_at`,
				gn.Key, formatFedTime(gn.ExpiresAt), formatFedTime(gn.SeenAt),
			); err != nil {
				return err
			}
		}
	}
	for oldKey := range s.nonces {
		if _, keep := nextNonces[oldKey]; !keep {
			if _, err := tx.Exec(`DELETE FROM fed_nonces WHERE nonce_key = ?`, oldKey); err != nil {
				return err
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return err
	}
	tx = nil
	s.circuits = nextCircuits
	s.dispatches = nextDispatches
	s.children = nextChildren
	s.nonces = nextNonces
	return nil
}

func (s *sqlFederationStore) UpsertCircuit(pc persistedCircuit) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return errors.New("comlinkbridge: federation store closed")
	}
	raw, err := json.Marshal(pc)
	if err != nil {
		return err
	}
	if _, err := s.db.Exec(
		`INSERT INTO fed_circuits(peer_number, circuit_json, updated_at) VALUES(?, ?, ?)
		 ON CONFLICT(peer_number) DO UPDATE SET circuit_json=excluded.circuit_json, updated_at=excluded.updated_at`,
		pc.PeerNumber, raw, formatFedTime(pc.UpdatedAt),
	); err != nil {
		return err
	}
	s.circuits[pc.PeerNumber] = string(raw)
	return nil
}

func (s *sqlFederationStore) DeleteCircuit(peerNumber string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return errors.New("comlinkbridge: federation store closed")
	}
	if _, err := s.db.Exec(`DELETE FROM fed_circuits WHERE peer_number = ?`, peerNumber); err != nil {
		return err
	}
	delete(s.circuits, peerNumber)
	return nil
}

func (s *sqlFederationStore) UpsertDispatch(rec RemoteDispatchRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return errors.New("comlinkbridge: federation store closed")
	}
	key := dispatchKey(rec.SwarmID, rec.TaskName, rec.MemberName)
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if _, err := s.db.Exec(
		`INSERT INTO fed_dispatches(dispatch_key, swarm_id, record_json, updated_at) VALUES(?, ?, ?, ?)
		 ON CONFLICT(dispatch_key) DO UPDATE SET swarm_id=excluded.swarm_id, record_json=excluded.record_json, updated_at=excluded.updated_at`,
		key, rec.SwarmID, raw, formatFedTime(rec.DispatchedAt),
	); err != nil {
		return err
	}
	s.dispatches[key] = string(raw)
	return nil
}

func (s *sqlFederationStore) DeleteDispatch(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return errors.New("comlinkbridge: federation store closed")
	}
	if _, err := s.db.Exec(`DELETE FROM fed_dispatches WHERE dispatch_key = ?`, key); err != nil {
		return err
	}
	delete(s.dispatches, key)
	return nil
}

func (s *sqlFederationStore) UpsertChild(rc RemoteChildRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return errors.New("comlinkbridge: federation store closed")
	}
	raw, err := json.Marshal(rc)
	if err != nil {
		return err
	}
	if _, err := s.db.Exec(
		`INSERT INTO fed_children(child_swarm_id, parent_swarm_id, status, record_json, updated_at) VALUES(?, ?, ?, ?, ?)
		 ON CONFLICT(child_swarm_id) DO UPDATE SET parent_swarm_id=excluded.parent_swarm_id, status=excluded.status, record_json=excluded.record_json, updated_at=excluded.updated_at`,
		rc.ChildSwarmID, rc.ParentSwarmID, rc.Status, raw, formatFedTime(rc.UpdatedAt),
	); err != nil {
		return err
	}
	s.children[rc.ChildSwarmID] = string(raw)
	return nil
}

func (s *sqlFederationStore) DeleteChild(childSwarmID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return errors.New("comlinkbridge: federation store closed")
	}
	if _, err := s.db.Exec(`DELETE FROM fed_children WHERE child_swarm_id = ?`, childSwarmID); err != nil {
		return err
	}
	delete(s.children, childSwarmID)
	return nil
}

func (s *sqlFederationStore) GetChild(childSwarmID string) (*RemoteChildRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return nil, false, errors.New("comlinkbridge: federation store closed")
	}
	var blob []byte
	err := s.db.QueryRow(`SELECT record_json FROM fed_children WHERE child_swarm_id = ?`, childSwarmID).Scan(&blob)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	var rc RemoteChildRecord
	if err := json.Unmarshal(blob, &rc); err != nil {
		return nil, false, err
	}
	return &rc, true, nil
}

func (s *sqlFederationStore) RecordNonce(gn SeenGrantNonce) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return errors.New("comlinkbridge: federation store closed")
	}
	if _, err := s.db.Exec(
		`INSERT INTO fed_nonces(nonce_key, expires_at, seen_at) VALUES(?, ?, ?)
		 ON CONFLICT(nonce_key) DO UPDATE SET expires_at=excluded.expires_at, seen_at=excluded.seen_at`,
		gn.Key, formatFedTime(gn.ExpiresAt), formatFedTime(gn.SeenAt),
	); err != nil {
		return err
	}
	s.nonces[gn.Key] = nonceFingerprint(gn)
	return nil
}

func (s *sqlFederationStore) DeleteNonce(nonceKey string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return errors.New("comlinkbridge: federation store closed")
	}
	if _, err := s.db.Exec(`DELETE FROM fed_nonces WHERE nonce_key = ?`, nonceKey); err != nil {
		return err
	}
	delete(s.nonces, nonceKey)
	return nil
}

func (s *sqlFederationStore) PruneExpiredNonces(now time.Time) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return 0, errors.New("comlinkbridge: federation store closed")
	}
	cutoff := formatFedTime(now)
	res, err := s.db.Exec(`DELETE FROM fed_nonces WHERE expires_at != '' AND expires_at <= ?`, cutoff)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		for k, fp := range s.nonces {
			exp, _, _ := strings.Cut(fp, "|")
			if exp != "" && exp <= cutoff {
				delete(s.nonces, k)
			}
		}
	}
	return n, nil
}

func (s *sqlFederationStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return nil
	}
	s.closed = true
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, _ = s.db.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE);")
	cancel()
	err := s.db.Close()
	s.db = nil
	return err
}
