package comlinkbridge

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// RunHistoryDBFilename is the SQLite database storing synced shared run history
	// summaries and lazily cached UI graph snapshots inside the daemon dataDir.
	RunHistoryDBFilename = "run_history.db"

	HistoryRoleLeaf     = "leaf"
	HistoryRoleRegistry = "registry"

	DefaultLeafHistorySnapshotMaxBytes     int64 = 64 << 20  // 64 MiB LRU cache on leaf nodes
	DefaultRegistryHistorySnapshotMaxBytes int64 = 512 << 20 // 512 MiB durable cache on registry nodes
	DefaultLeafHistoryMaxRuns                    = 5000
	DefaultRegistryHistoryMaxRuns                = 50000
	DefaultHistoryMaxSnapshotBytes               = 8 << 20 // 8 MiB single snapshot cap
	DefaultHistoryMaxSummaryBytes                = 32 << 10

	historySQLiteCacheSizeKB = -256
	historySignDomain        = "nectere.comlink.run_history.v1"
	historySnapSignDomain    = "nectere.comlink.run_history_snap.v1"
)

var (
	ErrHistoryNotFound            = errors.New("comlinkbridge: run history not found")
	ErrHistorySnapshotUnavailable = errors.New("comlinkbridge: run history snapshot unavailable")
	ErrHistoryOriginMismatch      = errors.New("comlinkbridge: run history origin mismatch")
	ErrHistorySignatureInvalid    = errors.New("comlinkbridge: run history signature invalid")
	ErrHistoryPayloadTooLarge     = errors.New("comlinkbridge: run history payload too large")
)

// HistoryRunRecord is a lightweight, Ed25519-signed summary of a single Nectere
// swarm run replicated from its origin machine to the registry or leaf history store.
type HistoryRunRecord struct {
	SwarmID                 string          `json:"swarm_id"`
	OriginPeer              string          `json:"origin_peer"`
	OriginHost              string          `json:"origin_host"`
	OriginPubID             string          `json:"origin_pub_id"`
	OriginHostKind          string          `json:"origin_host_kind,omitempty"`
	OriginPub               *nex.Public     `json:"origin_pub,omitempty"`
	ParentSwarmID           string          `json:"parent_swarm_id,omitempty"`
	Title                   string          `json:"title,omitempty"`
	Status                  string          `json:"status"`
	Archived                bool            `json:"archived,omitempty"`
	Paused                  bool            `json:"paused,omitempty"`
	BoardSeq                uint64          `json:"board_seq"`
	CreatedAt               time.Time       `json:"created_at"`
	UpdatedAt               time.Time       `json:"updated_at"`
	SyncedAt                time.Time       `json:"synced_at,omitempty"`
	SummaryJSON             json.RawMessage `json:"summary_json"`
	SummarySHA256           string          `json:"summary_sha256,omitempty"`
	SnapshotBoardSeq        uint64          `json:"snapshot_board_seq,omitempty"`
	SnapshotUpdatedAt       time.Time       `json:"snapshot_updated_at,omitempty"`
	SnapshotSHA256          string          `json:"snapshot_sha256,omitempty"`
	SnapshotCached          bool            `json:"snapshot_cached,omitempty"`
	RemoteSnapshotAvailable bool            `json:"remote_snapshot_available,omitempty"`
	HistorySource           string          `json:"history_source,omitempty"`
	OriginSig               []byte          `json:"origin_sig,omitempty"`
	// Local provenance of the last accepted pull. Never taken from the wire.
	pullPeer string
}

// HistorySnapshotRecord is a lazily fetched, UI-projected detail payload for a
// single swarm (matching GET /api/swarms/{id}?view=ui), signed by the origin daemon.
type HistorySnapshotRecord struct {
	SwarmID        string          `json:"swarm_id"`
	OriginPeer     string          `json:"origin_peer"`
	OriginHost     string          `json:"origin_host"`
	OriginPubID    string          `json:"origin_pub_id"`
	OriginHostKind string          `json:"origin_host_kind,omitempty"`
	OriginPub      *nex.Public     `json:"origin_pub,omitempty"`
	BoardSeq       uint64          `json:"board_seq"`
	UpdatedAt      time.Time       `json:"updated_at"`
	SyncedAt       time.Time       `json:"synced_at,omitempty"`
	SHA256         string          `json:"sha256,omitempty"`
	PayloadJSON    json.RawMessage `json:"payload_json"`
	Source         string          `json:"source,omitempty"`
	OriginSig      []byte          `json:"origin_sig,omitempty"`
}

type signedHistoryRunPayload struct {
	SwarmID        string `json:"swarm_id"`
	OriginPeer     string `json:"origin_peer"`
	OriginHost     string `json:"origin_host"`
	OriginPubID    string `json:"origin_pub_id"`
	OriginHostKind string `json:"origin_host_kind,omitempty"`
	ParentSwarmID  string `json:"parent_swarm_id,omitempty"`
	Status         string `json:"status"`
	Archived       bool   `json:"archived,omitempty"`
	Paused         bool   `json:"paused,omitempty"`
	BoardSeq       uint64 `json:"board_seq"`
	CreatedAt      string `json:"created_at"`
	UpdatedAt      string `json:"updated_at"`
	SummarySHA256  string `json:"summary_sha256"`
}

type signedHistorySnapshotPayload struct {
	SwarmID        string `json:"swarm_id"`
	OriginPeer     string `json:"origin_peer"`
	OriginHost     string `json:"origin_host"`
	OriginPubID    string `json:"origin_pub_id"`
	OriginHostKind string `json:"origin_host_kind,omitempty"`
	BoardSeq       uint64 `json:"board_seq"`
	UpdatedAt      string `json:"updated_at"`
	SHA256         string `json:"sha256"`
}

func formatHistoryTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(fedTimeLayout)
}

func parseHistoryTime(raw string) time.Time {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}
	}
	if t, err := time.Parse(fedTimeLayout, raw); err == nil {
		return t.UTC()
	}
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return t.UTC()
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t.UTC()
	}
	return time.Time{}
}

func sha256HexBytes(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func isTerminalSwarmStatus(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case swarm.SwarmStatusCompleted, swarm.SwarmStatusCancelled, swarm.SwarmStatusPruned:
		return true
	default:
		return false
	}
}

func canonicalHistoryRunSignPayload(rec HistoryRunRecord) (signedHistoryRunPayload, string) {
	sumHash := sha256HexBytes(rec.SummaryJSON)
	return signedHistoryRunPayload{
		SwarmID:        strings.TrimSpace(rec.SwarmID),
		OriginPeer:     strings.TrimSpace(rec.OriginPeer),
		OriginHost:     strings.TrimSpace(rec.OriginHost),
		OriginPubID:    strings.TrimSpace(rec.OriginPubID),
		OriginHostKind: strings.TrimSpace(rec.OriginHostKind),
		ParentSwarmID:  strings.TrimSpace(rec.ParentSwarmID),
		Status:         strings.TrimSpace(rec.Status),
		Archived:       rec.Archived,
		Paused:         rec.Paused,
		BoardSeq:       rec.BoardSeq,
		CreatedAt:      formatHistoryTime(rec.CreatedAt),
		UpdatedAt:      formatHistoryTime(rec.UpdatedAt),
		SummarySHA256:  sumHash,
	}, sumHash
}

// SignHistoryRun signs rec with id so relayed peers and registries can verify
// origin authenticity without trusting intermediate hops.
func SignHistoryRun(id nex.Identity, rec *HistoryRunRecord) error {
	if rec == nil {
		return errors.New("comlinkbridge: nil history run record")
	}
	pub, err := id.Public()
	if err != nil {
		return fmt.Errorf("comlinkbridge: invalid signing identity: %w", err)
	}
	if err := pub.Validate(); err != nil {
		return fmt.Errorf("comlinkbridge: invalid signing identity: %w", err)
	}
	signHistoryRunAs(id, &pub, pub.ID(), rec, nil, nil)
	return nil
}

// The caller validates the signing identity once per index. The cache key is
// the exact signed content, including publishing identity and summary hash.
func signHistoryRunAs(id nex.Identity, pub *nex.Public, pubID string, rec *HistoryRunRecord, previous, next map[signedHistoryRunPayload][]byte) {
	rec.SwarmID = strings.TrimSpace(rec.SwarmID)
	rec.OriginPeer = strings.TrimSpace(rec.OriginPeer)
	rec.OriginHost = strings.TrimSpace(rec.OriginHost)
	rec.OriginHostKind = strings.TrimSpace(rec.OriginHostKind)
	rec.ParentSwarmID = strings.TrimSpace(rec.ParentSwarmID)
	rec.Status = strings.TrimSpace(rec.Status)
	rec.OriginPubID = pubID
	rec.OriginPub = pub
	payload, sumHash := canonicalHistoryRunSignPayload(*rec)
	rec.SummarySHA256 = sumHash
	rec.OriginSig = previous[payload]
	if len(rec.OriginSig) == 0 {
		rec.OriginSig = nex.Sign(id, historySignDomain, payload)
	}
	if next != nil {
		next[payload] = rec.OriginSig
	}
}

// VerifyHistoryRun validates the structure, content digest, optional expectedPubID,
// and Ed25519 signature of rec.
func VerifyHistoryRun(rec HistoryRunRecord, expectedPubID string) error {
	if strings.TrimSpace(rec.SwarmID) == "" || len(rec.SummaryJSON) == 0 {
		return fmt.Errorf("%w: missing swarm_id or summary_json", ErrHistorySignatureInvalid)
	}
	if len(rec.SummaryJSON) > DefaultHistoryMaxSummaryBytes {
		return fmt.Errorf("%w: summary exceeds %d bytes", ErrHistoryPayloadTooLarge, DefaultHistoryMaxSummaryBytes)
	}
	if rec.OriginPub == nil || rec.OriginPub.Validate() != nil {
		return fmt.Errorf("%w: missing or invalid origin_pub", ErrHistorySignatureInvalid)
	}
	pubID := rec.OriginPub.ID()
	if rec.OriginPubID != "" && rec.OriginPubID != pubID {
		return fmt.Errorf("%w: origin_pub_id does not match origin_pub", ErrHistoryOriginMismatch)
	}
	if expectedPubID != "" && pubID != expectedPubID {
		return fmt.Errorf("%w: origin_pub_id %s != expected %s", ErrHistoryOriginMismatch, pubID, expectedPubID)
	}
	payload, sumHash := canonicalHistoryRunSignPayload(rec)
	if payload.OriginPubID == "" {
		payload.OriginPubID = pubID
	}
	if rec.SummarySHA256 != "" && rec.SummarySHA256 != sumHash {
		return fmt.Errorf("%w: summary_sha256 mismatch", ErrHistorySignatureInvalid)
	}
	if err := nex.Verify(*rec.OriginPub, historySignDomain, payload, rec.OriginSig); err != nil {
		return fmt.Errorf("%w: %v", ErrHistorySignatureInvalid, err)
	}
	return nil
}

func canonicalHistorySnapshotSignPayload(snap HistorySnapshotRecord) (signedHistorySnapshotPayload, string) {
	hash := sha256HexBytes(snap.PayloadJSON)
	return signedHistorySnapshotPayload{
		SwarmID:        strings.TrimSpace(snap.SwarmID),
		OriginPeer:     strings.TrimSpace(snap.OriginPeer),
		OriginHost:     strings.TrimSpace(snap.OriginHost),
		OriginPubID:    strings.TrimSpace(snap.OriginPubID),
		OriginHostKind: strings.TrimSpace(snap.OriginHostKind),
		BoardSeq:       snap.BoardSeq,
		UpdatedAt:      formatHistoryTime(snap.UpdatedAt),
		SHA256:         hash,
	}, hash
}

// SignHistorySnapshot signs a lazily fetched UI graph snapshot with id.
func SignHistorySnapshot(id nex.Identity, snap *HistorySnapshotRecord) error {
	if snap == nil {
		return errors.New("comlinkbridge: nil history snapshot record")
	}
	pub, err := id.Public()
	if err != nil {
		return fmt.Errorf("comlinkbridge: invalid signing identity: %w", err)
	}
	if err := pub.Validate(); err != nil {
		return fmt.Errorf("comlinkbridge: invalid signing identity: %w", err)
	}
	snap.SwarmID = strings.TrimSpace(snap.SwarmID)
	snap.OriginPeer = strings.TrimSpace(snap.OriginPeer)
	snap.OriginHost = strings.TrimSpace(snap.OriginHost)
	snap.OriginHostKind = strings.TrimSpace(snap.OriginHostKind)
	snap.OriginPubID = pub.ID()
	pubCopy := pub
	snap.OriginPub = &pubCopy
	payload, hash := canonicalHistorySnapshotSignPayload(*snap)
	snap.SHA256 = hash
	snap.OriginSig = nex.Sign(id, historySnapSignDomain, payload)
	return nil
}

// VerifyHistorySnapshot validates the structure, SHA-256 digest, optional expectedPubID,
// and Ed25519 signature of snap.
func VerifyHistorySnapshot(snap HistorySnapshotRecord, expectedPubID string) error {
	if strings.TrimSpace(snap.SwarmID) == "" || len(snap.PayloadJSON) == 0 {
		return fmt.Errorf("%w: missing swarm_id or payload_json", ErrHistorySignatureInvalid)
	}
	if len(snap.PayloadJSON) > DefaultHistoryMaxSnapshotBytes {
		return fmt.Errorf("%w: snapshot exceeds %d bytes", ErrHistoryPayloadTooLarge, DefaultHistoryMaxSnapshotBytes)
	}
	if snap.OriginPub == nil || snap.OriginPub.Validate() != nil {
		return fmt.Errorf("%w: missing or invalid origin_pub", ErrHistorySignatureInvalid)
	}
	pubID := snap.OriginPub.ID()
	if snap.OriginPubID != "" && snap.OriginPubID != pubID {
		return fmt.Errorf("%w: origin_pub_id does not match origin_pub", ErrHistoryOriginMismatch)
	}
	if expectedPubID != "" && pubID != expectedPubID {
		return fmt.Errorf("%w: origin_pub_id %s != expected %s", ErrHistoryOriginMismatch, pubID, expectedPubID)
	}
	payload, hash := canonicalHistorySnapshotSignPayload(snap)
	if payload.OriginPubID == "" {
		payload.OriginPubID = pubID
	}
	if snap.SHA256 != "" && snap.SHA256 != hash {
		return fmt.Errorf("%w: snapshot sha256 mismatch", ErrHistorySignatureInvalid)
	}
	if err := nex.Verify(*snap.OriginPub, historySnapSignDomain, payload, snap.OriginSig); err != nil {
		return fmt.Errorf("%w: %v", ErrHistorySignatureInvalid, err)
	}
	return nil
}

const runHistorySQLSchema = `
CREATE TABLE IF NOT EXISTS history_runs (
	swarm_id TEXT PRIMARY KEY,
	origin_peer TEXT NOT NULL,
	origin_host TEXT NOT NULL,
	origin_pub_id TEXT NOT NULL,
	origin_host_kind TEXT NOT NULL DEFAULT '',
	origin_pub_json BLOB,
	parent_swarm_id TEXT NOT NULL DEFAULT '',
	title TEXT NOT NULL DEFAULT '',
	status TEXT NOT NULL DEFAULT '',
	archived INTEGER NOT NULL DEFAULT 0,
	paused INTEGER NOT NULL DEFAULT 0,
	board_seq INTEGER NOT NULL DEFAULT 0,
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL,
	synced_at TEXT NOT NULL,
	summary_json BLOB NOT NULL,
	summary_sha256 TEXT NOT NULL,
	snapshot_board_seq INTEGER NOT NULL DEFAULT 0,
	snapshot_updated_at TEXT NOT NULL DEFAULT '',
	snapshot_sha256 TEXT NOT NULL DEFAULT '',
	remote_snapshot_available INTEGER NOT NULL DEFAULT 0,
	history_source TEXT NOT NULL DEFAULT '',
	pull_peer TEXT NOT NULL DEFAULT '',
	origin_sig BLOB
);
CREATE INDEX IF NOT EXISTS idx_history_runs_updated ON history_runs(updated_at DESC, swarm_id DESC);
CREATE INDEX IF NOT EXISTS idx_history_runs_origin ON history_runs(origin_peer, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_history_runs_parent ON history_runs(parent_swarm_id);

CREATE TABLE IF NOT EXISTS history_snapshots (
	swarm_id TEXT PRIMARY KEY,
	origin_peer TEXT NOT NULL,
	origin_host TEXT NOT NULL,
	origin_pub_id TEXT NOT NULL,
	origin_host_kind TEXT NOT NULL DEFAULT '',
	origin_pub_json BLOB,
	board_seq INTEGER NOT NULL DEFAULT 0,
	updated_at TEXT NOT NULL,
	synced_at TEXT NOT NULL,
	sha256 TEXT NOT NULL,
	size_bytes INTEGER NOT NULL,
	last_accessed_at TEXT NOT NULL,
	source TEXT NOT NULL DEFAULT '',
	payload_json BLOB NOT NULL,
	origin_sig BLOB
);
CREATE INDEX IF NOT EXISTS idx_history_snapshots_lru ON history_snapshots(last_accessed_at ASC);
`

// RunHistoryStore persists shared run summaries and a bounded LRU cache of
// UI-projected snapshots in a single SQLite WAL database.
type RunHistoryStore struct {
	dbPath           string
	maxSnapshotBytes int64
	maxRuns          int
	mu               sync.Mutex
	db               *sql.DB
	closed           bool
}

// OpenRunHistoryStore opens or initializes the SQLite shared run history store at dbPath.
// The caller's binary (or test file) registers the "sqlite" database/sql driver.
func OpenRunHistoryStore(dbPath string, maxSnapshotBytes int64, maxRuns int) (*RunHistoryStore, error) {
	dbPath = strings.TrimSpace(dbPath)
	if dbPath == "" {
		return nil, errors.New("comlinkbridge: run history db path is required")
	}
	if maxSnapshotBytes <= 0 {
		maxSnapshotBytes = DefaultLeafHistorySnapshotMaxBytes
	}
	if maxRuns <= 0 {
		maxRuns = DefaultLeafHistoryMaxRuns
	}
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		return nil, fmt.Errorf("mkdir run history db dir: %w", err)
	}
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("open run history sqlite db %s: %w", dbPath, err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	for _, stmt := range []string{
		"PRAGMA journal_mode=WAL;",
		"PRAGMA busy_timeout=5000;",
		"PRAGMA synchronous=NORMAL;",
		"PRAGMA temp_store=MEMORY;",
		fmt.Sprintf("PRAGMA cache_size=%d;", historySQLiteCacheSizeKB),
		runHistorySQLSchema,
	} {
		if _, err := db.Exec(stmt); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("init run history sqlite: %w", err)
		}
	}
	// A v1 cache predating per-peer refreshes has no known pull authority.
	// Its first verified refresh establishes one without discarding history.
	var hasPullPeer int
	if err := db.QueryRow(`SELECT count(*) FROM pragma_table_info('history_runs') WHERE name='pull_peer'`).Scan(&hasPullPeer); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("inspect run history schema: %w", err)
	}
	if hasPullPeer == 0 {
		if _, err := db.Exec(`ALTER TABLE history_runs ADD COLUMN pull_peer TEXT NOT NULL DEFAULT ''`); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("upgrade run history schema: %w", err)
		}
	}
	_ = os.Chmod(dbPath, 0o600)
	return &RunHistoryStore{
		dbPath:           dbPath,
		maxSnapshotBytes: maxSnapshotBytes,
		maxRuns:          maxRuns,
		db:               db,
	}, nil
}

// Close closes the underlying SQLite handle.
func (s *RunHistoryStore) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return nil
	}
	s.closed = true
	_, _ = s.db.Exec("PRAGMA shrink_memory;")
	err := s.db.Close()
	s.db = nil
	return err
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func encodeOriginPub(pub *nex.Public) ([]byte, error) {
	if pub == nil {
		return nil, nil
	}
	return json.Marshal(pub)
}

func decodeOriginPub(raw []byte) *nex.Public {
	if len(raw) == 0 {
		return nil
	}
	var pub nex.Public
	if json.Unmarshal(raw, &pub) != nil {
		return nil
	}
	return &pub
}

// shouldReplaceRun compares candidate and existing run metadata monotonically so
// stale out-of-order deliveries never overwrite newer state.
func shouldReplaceRun(cand, cur HistoryRunRecord) bool {
	if cand.BoardSeq != cur.BoardSeq {
		return cand.BoardSeq > cur.BoardSeq
	}
	if !cand.UpdatedAt.Equal(cur.UpdatedAt) {
		return cand.UpdatedAt.After(cur.UpdatedAt)
	}
	candTerm := isTerminalSwarmStatus(cand.Status)
	curTerm := isTerminalSwarmStatus(cur.Status)
	if candTerm != curTerm && (!candTerm || cur.pullPeer == "") {
		// Preserve terminal precedence for ordinary out-of-order pushes.
		// Once an authoritative pull established the row, provenance still
		// applies to every equal-version replacement.
		return candTerm
	}
	// At the same version a push may be late. Only a fresh, verified pull
	// can revise signed content or retract an availability hint. The origin
	// takes precedence over a relay. Two relays cannot displace each other.
	if cand.pullPeer == "" || (cand.pullPeer != cand.OriginPeer && cur.pullPeer != "" && cur.pullPeer != cand.pullPeer) {
		return false
	}
	return cand.pullPeer != cur.pullPeer || !bytes.Equal(cand.OriginSig, cur.OriginSig) ||
		cand.RemoteSnapshotAvailable != cur.RemoteSnapshotAvailable ||
		cand.SnapshotBoardSeq != cur.SnapshotBoardSeq || cand.SnapshotSHA256 != cur.SnapshotSHA256 ||
		!cand.SnapshotUpdatedAt.Equal(cur.SnapshotUpdatedAt)
}

func (s *RunHistoryStore) UpsertRun(rec HistoryRunRecord) (bool, error) {
	if s == nil {
		return false, nil
	}
	return s.upsertRuns([]HistoryRunRecord{rec}, "")
}

// Admit a complete verified window together. A conflict or failed write on
// any row leaves the previous view intact and safe to retry.
func (s *RunHistoryStore) upsertRuns(runs []HistoryRunRecord, pullPeer string) (bool, error) {
	if s == nil {
		return false, errors.New("comlinkbridge: no run history store")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return false, errors.New("comlinkbridge: run history store closed")
	}
	if len(runs) > s.maxRuns {
		return false, errors.New("comlinkbridge: history window exceeds store capacity")
	}
	if len(runs) == 0 {
		return false, nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	changed := false
	for _, rec := range runs {
		rec.pullPeer = pullPeer
		updated, err := upsertRunTx(tx, rec)
		if err != nil {
			return false, err
		}
		changed = changed || updated
	}
	if changed {
		if err := s.pruneExcessRunsLocked(tx, runs[0].SwarmID); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return changed, nil
}

func upsertRunTx(tx *sql.Tx, rec HistoryRunRecord) (bool, error) {
	rec.SwarmID = strings.TrimSpace(rec.SwarmID)
	if rec.SwarmID == "" || len(rec.SummaryJSON) == 0 {
		return false, errors.New("comlinkbridge: history run requires swarm_id and summary_json")
	}
	if len(rec.SummaryJSON) > DefaultHistoryMaxSummaryBytes {
		return false, ErrHistoryPayloadTooLarge
	}
	if rec.OriginPub != nil && rec.OriginPubID == "" {
		rec.OriginPubID = rec.OriginPub.ID()
	}
	if rec.SummarySHA256 == "" {
		rec.SummarySHA256 = sha256HexBytes(rec.SummaryJSON)
	}
	now := time.Now().UTC()
	if rec.SyncedAt.IsZero() {
		rec.SyncedAt = now
	}
	// Signed timestamps must survive a store round-trip exactly.
	if len(rec.OriginSig) == 0 {
		if rec.UpdatedAt.IsZero() {
			rec.UpdatedAt = rec.CreatedAt
		}
		if rec.UpdatedAt.IsZero() {
			rec.UpdatedAt = now
		}
		if rec.CreatedAt.IsZero() {
			rec.CreatedAt = rec.UpdatedAt
		}
	}
	pubJSON, err := encodeOriginPub(rec.OriginPub)
	if err != nil {
		return false, err
	}

	// SnapshotCached describes the sender here. Local cache membership is
	// derived independently from history_snapshots on every read.
	rec.RemoteSnapshotAvailable = rec.RemoteSnapshotAvailable || rec.SnapshotCached
	cur, exists, err := lookupHistoryRun(tx, rec.SwarmID)
	if err != nil {
		return false, err
	}
	if exists {
		if cur.OriginPubID != "" && rec.OriginPubID != "" && cur.OriginPubID != rec.OriginPubID {
			return false, fmt.Errorf("%w: swarm %s owned by %s, not %s", ErrHistoryOriginMismatch, rec.SwarmID, cur.OriginPubID, rec.OriginPubID)
		}
		if cur.OriginPubID == "" && cur.OriginPeer != "" && rec.OriginPeer != "" && cur.OriginPeer != rec.OriginPeer {
			return false, fmt.Errorf("%w: swarm %s owned by peer %s, not %s", ErrHistoryOriginMismatch, rec.SwarmID, cur.OriginPeer, rec.OriginPeer)
		}
		if cur.SnapshotCached && (cur.SnapshotBoardSeq > rec.SnapshotBoardSeq ||
			cur.SnapshotBoardSeq == rec.SnapshotBoardSeq && !rec.SnapshotUpdatedAt.After(cur.SnapshotUpdatedAt)) {
			rec.SnapshotBoardSeq = cur.SnapshotBoardSeq
			rec.SnapshotUpdatedAt = cur.SnapshotUpdatedAt
			rec.SnapshotSHA256 = cur.SnapshotSHA256
		}
		if !shouldReplaceRun(rec, cur) {
			return false, nil
		}
		if len(rec.OriginSig) == 0 && rec.OriginHost == "" {
			rec.OriginHost = cur.OriginHost
		}
		if len(rec.OriginSig) == 0 && rec.OriginHostKind == "" {
			rec.OriginHostKind = cur.OriginHostKind
		}
	}
	_, err = tx.Exec(`
		INSERT INTO history_runs (
			swarm_id, origin_peer, origin_host, origin_pub_id, origin_host_kind, origin_pub_json,
			parent_swarm_id, title, status, archived, paused, board_seq,
			created_at, updated_at, synced_at, summary_json, summary_sha256,
			snapshot_board_seq, snapshot_updated_at, snapshot_sha256, remote_snapshot_available,
			history_source, origin_sig, pull_peer
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(swarm_id) DO UPDATE SET
			origin_peer=excluded.origin_peer,
			origin_host=excluded.origin_host,
			origin_pub_id=excluded.origin_pub_id,
			origin_host_kind=excluded.origin_host_kind,
			origin_pub_json=COALESCE(excluded.origin_pub_json, history_runs.origin_pub_json),
			parent_swarm_id=excluded.parent_swarm_id,
			title=excluded.title,
			status=excluded.status,
			archived=excluded.archived,
			paused=excluded.paused,
			board_seq=excluded.board_seq,
			created_at=excluded.created_at,
			updated_at=excluded.updated_at,
			synced_at=excluded.synced_at,
			summary_json=excluded.summary_json,
			summary_sha256=excluded.summary_sha256,
			snapshot_board_seq=excluded.snapshot_board_seq,
			snapshot_updated_at=excluded.snapshot_updated_at,
			snapshot_sha256=excluded.snapshot_sha256,
			remote_snapshot_available=excluded.remote_snapshot_available,
			history_source=excluded.history_source,
			pull_peer=excluded.pull_peer,
			origin_sig=COALESCE(excluded.origin_sig, history_runs.origin_sig)
	`,
		rec.SwarmID, rec.OriginPeer, rec.OriginHost, rec.OriginPubID, rec.OriginHostKind, pubJSON,
		rec.ParentSwarmID, rec.Title, rec.Status, boolToInt(rec.Archived), boolToInt(rec.Paused), rec.BoardSeq,
		formatHistoryTime(rec.CreatedAt), formatHistoryTime(rec.UpdatedAt), formatHistoryTime(rec.SyncedAt),
		[]byte(rec.SummaryJSON), rec.SummarySHA256,
		rec.SnapshotBoardSeq, formatHistoryTime(rec.SnapshotUpdatedAt), rec.SnapshotSHA256, boolToInt(rec.RemoteSnapshotAvailable),
		rec.HistorySource, rec.OriginSig, rec.pullPeer,
	)
	if err != nil {
		return false, err
	}
	return true, nil
}

func (s *RunHistoryStore) pruneExcessRunsLocked(tx *sql.Tx, keepSwarmID string) error {
	var count int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM history_runs`).Scan(&count); err != nil || count <= s.maxRuns {
		return err
	}
	const victims = `SELECT swarm_id FROM history_runs
		WHERE swarm_id != ?
		ORDER BY CASE WHEN status = ? THEN 1 ELSE 0 END ASC, updated_at ASC, swarm_id ASC
		LIMIT ?`
	for _, table := range []string{"history_snapshots", "history_runs"} {
		if _, err := tx.Exec("DELETE FROM "+table+" WHERE swarm_id IN ("+victims+")", keepSwarmID, swarm.SwarmStatusActive, count-s.maxRuns); err != nil {
			return err
		}
	}
	return nil
}

func (s *RunHistoryStore) UpsertSnapshot(snap HistorySnapshotRecord) (bool, error) {
	if s == nil {
		return false, nil
	}
	snap.SwarmID = strings.TrimSpace(snap.SwarmID)
	if snap.SwarmID == "" || len(snap.PayloadJSON) == 0 {
		return false, errors.New("comlinkbridge: history snapshot requires swarm_id and payload_json")
	}
	if len(snap.PayloadJSON) > DefaultHistoryMaxSnapshotBytes {
		return false, ErrHistoryPayloadTooLarge
	}
	if snap.OriginPub != nil && snap.OriginPubID == "" {
		snap.OriginPubID = snap.OriginPub.ID()
	}
	if snap.SHA256 == "" {
		snap.SHA256 = sha256HexBytes(snap.PayloadJSON)
	}
	now := time.Now().UTC()
	if snap.SyncedAt.IsZero() {
		snap.SyncedAt = now
	}
	// The origin signature covers the update time and origin metadata.
	// Defaults from the clock or the related summary are for unsigned data.
	unsigned := len(snap.OriginSig) == 0
	if unsigned && snap.UpdatedAt.IsZero() {
		snap.UpdatedAt = now
	}
	pubJSON, err := encodeOriginPub(snap.OriginPub)
	if err != nil {
		return false, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return false, errors.New("comlinkbridge: run history store closed")
	}

	if run, hasRun, err := lookupHistoryRun(s.db, snap.SwarmID); err == nil && hasRun {
		if run.OriginPubID != "" && snap.OriginPubID != "" && run.OriginPubID != snap.OriginPubID {
			return false, fmt.Errorf("%w: snapshot swarm %s owned by %s, not %s", ErrHistoryOriginMismatch, snap.SwarmID, run.OriginPubID, snap.OriginPubID)
		}
		if unsigned && snap.OriginHost == "" {
			snap.OriginHost = run.OriginHost
		}
		if unsigned && snap.OriginHostKind == "" {
			snap.OriginHostKind = run.OriginHostKind
		}
		if unsigned && snap.OriginPeer == "" {
			snap.OriginPeer = run.OriginPeer
		}
	}

	var curSeq uint64
	var curUpdatedRaw, curSHA, curPubID string
	err = s.db.QueryRow(`SELECT board_seq, updated_at, sha256, origin_pub_id FROM history_snapshots WHERE swarm_id = ?`, snap.SwarmID).
		Scan(&curSeq, &curUpdatedRaw, &curSHA, &curPubID)
	if err == nil {
		if curPubID != "" && snap.OriginPubID != "" && curPubID != snap.OriginPubID {
			return false, fmt.Errorf("%w: snapshot swarm %s owned by %s, not %s", ErrHistoryOriginMismatch, snap.SwarmID, curPubID, snap.OriginPubID)
		}
		curUpdated := parseHistoryTime(curUpdatedRaw)
		if snap.BoardSeq < curSeq || (snap.BoardSeq == curSeq && snap.UpdatedAt.Before(curUpdated)) {
			return false, nil
		}
		if snap.BoardSeq == curSeq && snap.UpdatedAt.Equal(curUpdated) && snap.SHA256 == curSHA {
			_, _ = s.db.Exec(`UPDATE history_snapshots SET last_accessed_at = ?, synced_at = ? WHERE swarm_id = ?`,
				formatHistoryTime(now), formatHistoryTime(snap.SyncedAt), snap.SwarmID)
			return false, nil
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}

	_, err = s.db.Exec(`
		INSERT INTO history_snapshots (
			swarm_id, origin_peer, origin_host, origin_pub_id, origin_host_kind, origin_pub_json,
			board_seq, updated_at, synced_at, sha256, size_bytes, last_accessed_at, source, payload_json, origin_sig
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(swarm_id) DO UPDATE SET
			origin_peer=excluded.origin_peer,
			origin_host=excluded.origin_host,
			origin_pub_id=excluded.origin_pub_id,
			origin_host_kind=excluded.origin_host_kind,
			origin_pub_json=COALESCE(excluded.origin_pub_json, history_snapshots.origin_pub_json),
			board_seq=excluded.board_seq,
			updated_at=excluded.updated_at,
			synced_at=excluded.synced_at,
			sha256=excluded.sha256,
			size_bytes=excluded.size_bytes,
			last_accessed_at=excluded.last_accessed_at,
			source=excluded.source,
			payload_json=excluded.payload_json,
			origin_sig=COALESCE(excluded.origin_sig, history_snapshots.origin_sig)
	`,
		snap.SwarmID, snap.OriginPeer, snap.OriginHost, snap.OriginPubID, snap.OriginHostKind, pubJSON,
		snap.BoardSeq, formatHistoryTime(snap.UpdatedAt), formatHistoryTime(snap.SyncedAt),
		snap.SHA256, len(snap.PayloadJSON), formatHistoryTime(now), snap.Source, []byte(snap.PayloadJSON), snap.OriginSig,
	)
	if err != nil {
		return false, err
	}
	_, _ = s.db.Exec(`
		UPDATE history_runs
		SET snapshot_board_seq = CASE WHEN ? >= snapshot_board_seq THEN ? ELSE snapshot_board_seq END,
			snapshot_updated_at = CASE WHEN ? >= snapshot_board_seq THEN ? ELSE snapshot_updated_at END,
			snapshot_sha256 = CASE WHEN ? >= snapshot_board_seq THEN ? ELSE snapshot_sha256 END
		WHERE swarm_id = ?
	`, snap.BoardSeq, snap.BoardSeq, snap.BoardSeq, formatHistoryTime(snap.UpdatedAt), snap.BoardSeq, snap.SHA256, snap.SwarmID)

	s.evictSnapshotsLocked(snap.SwarmID)
	return true, nil
}

func (s *RunHistoryStore) evictSnapshotsLocked(keepSwarmID string) {
	var total int64
	if err := s.db.QueryRow(`SELECT COALESCE(SUM(size_bytes), 0) FROM history_snapshots`).Scan(&total); err != nil || total <= s.maxSnapshotBytes {
		return
	}
	rows, err := s.db.Query(`
		SELECT swarm_id, size_bytes FROM history_snapshots
		WHERE swarm_id != ?
		ORDER BY last_accessed_at ASC, swarm_id ASC
	`, keepSwarmID)
	if err != nil {
		return
	}
	type victim struct {
		id   string
		size int64
	}
	var victims []victim
	for rows.Next() && total > s.maxSnapshotBytes {
		var v victim
		if rows.Scan(&v.id, &v.size) == nil {
			victims = append(victims, v)
			total -= v.size
		}
	}
	_ = rows.Close()
	for _, v := range victims {
		_, _ = s.db.Exec(`DELETE FROM history_snapshots WHERE swarm_id = ?`, v.id)
	}
}

func scanHistoryRun(scan func(dest ...any) error) (HistoryRunRecord, error) {
	var rec HistoryRunRecord
	var pubJSON, sigBytes, sumBytes []byte
	var archived, paused, remoteAvail, cached int
	var createdRaw, updatedRaw, syncedRaw, snapUpdatedRaw string
	err := scan(
		&rec.SwarmID, &rec.OriginPeer, &rec.OriginHost, &rec.OriginPubID, &rec.OriginHostKind, &pubJSON,
		&rec.ParentSwarmID, &rec.Title, &rec.Status, &archived, &paused, &rec.BoardSeq,
		&createdRaw, &updatedRaw, &syncedRaw, &sumBytes, &rec.SummarySHA256,
		&rec.SnapshotBoardSeq, &snapUpdatedRaw, &rec.SnapshotSHA256, &remoteAvail,
		&rec.HistorySource, &sigBytes, &rec.pullPeer, &cached,
	)
	if err != nil {
		return HistoryRunRecord{}, err
	}
	rec.OriginPub = decodeOriginPub(pubJSON)
	rec.Archived = archived != 0
	rec.Paused = paused != 0
	rec.RemoteSnapshotAvailable = remoteAvail != 0
	rec.SnapshotCached = cached != 0
	rec.CreatedAt = parseHistoryTime(createdRaw)
	rec.UpdatedAt = parseHistoryTime(updatedRaw)
	rec.SyncedAt = parseHistoryTime(syncedRaw)
	rec.SnapshotUpdatedAt = parseHistoryTime(snapUpdatedRaw)
	rec.SummaryJSON = json.RawMessage(append([]byte(nil), sumBytes...))
	if len(sigBytes) > 0 {
		rec.OriginSig = append([]byte(nil), sigBytes...)
	}
	return rec, nil
}

const selectHistoryRunCols = `
	r.swarm_id, r.origin_peer, r.origin_host, r.origin_pub_id, r.origin_host_kind, r.origin_pub_json,
	r.parent_swarm_id, r.title, r.status, r.archived, r.paused, r.board_seq,
	r.created_at, r.updated_at, r.synced_at, r.summary_json, r.summary_sha256,
	r.snapshot_board_seq, r.snapshot_updated_at, r.snapshot_sha256, r.remote_snapshot_available,
	r.history_source, r.origin_sig, r.pull_peer,
	CASE WHEN EXISTS(SELECT 1 FROM history_snapshots hs WHERE hs.swarm_id = r.swarm_id) THEN 1 ELSE 0 END AS snapshot_cached
`

func lookupHistoryRun(db interface{ QueryRow(string, ...any) *sql.Row }, swarmID string) (HistoryRunRecord, bool, error) {
	row := db.QueryRow(`SELECT `+selectHistoryRunCols+` FROM history_runs r WHERE r.swarm_id = ?`, swarmID)
	rec, err := scanHistoryRun(row.Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return HistoryRunRecord{}, false, nil
	}
	if err != nil {
		return HistoryRunRecord{}, false, err
	}
	return rec, true, nil
}

func (s *RunHistoryStore) GetRun(swarmID string) (HistoryRunRecord, bool, error) {
	if s == nil || strings.TrimSpace(swarmID) == "" {
		return HistoryRunRecord{}, false, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return HistoryRunRecord{}, false, nil
	}
	return lookupHistoryRun(s.db, strings.TrimSpace(swarmID))
}

func (s *RunHistoryStore) GetSnapshot(swarmID string) (HistorySnapshotRecord, bool, error) {
	if s == nil || strings.TrimSpace(swarmID) == "" {
		return HistorySnapshotRecord{}, false, nil
	}
	id := strings.TrimSpace(swarmID)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return HistorySnapshotRecord{}, false, nil
	}
	var snap HistorySnapshotRecord
	var pubJSON, payloadBytes, sigBytes []byte
	var updatedRaw, syncedRaw string
	err := s.db.QueryRow(`
		SELECT swarm_id, origin_peer, origin_host, origin_pub_id, origin_host_kind, origin_pub_json,
			board_seq, updated_at, synced_at, sha256, source, payload_json, origin_sig
		FROM history_snapshots WHERE swarm_id = ?
	`, id).Scan(
		&snap.SwarmID, &snap.OriginPeer, &snap.OriginHost, &snap.OriginPubID, &snap.OriginHostKind, &pubJSON,
		&snap.BoardSeq, &updatedRaw, &syncedRaw, &snap.SHA256, &snap.Source, &payloadBytes, &sigBytes,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return HistorySnapshotRecord{}, false, nil
	}
	if err != nil {
		return HistorySnapshotRecord{}, false, err
	}
	snap.OriginPub = decodeOriginPub(pubJSON)
	snap.UpdatedAt = parseHistoryTime(updatedRaw)
	snap.SyncedAt = parseHistoryTime(syncedRaw)
	snap.PayloadJSON = json.RawMessage(append([]byte(nil), payloadBytes...))
	if len(sigBytes) > 0 {
		snap.OriginSig = append([]byte(nil), sigBytes...)
	}
	_, _ = s.db.Exec(`UPDATE history_snapshots SET last_accessed_at = ? WHERE swarm_id = ?`, formatHistoryTime(time.Now().UTC()), id)
	return snap, true, nil
}

func (s *RunHistoryStore) TouchSnapshotSynced(swarmID string, syncedAt time.Time) {
	if s == nil || strings.TrimSpace(swarmID) == "" {
		return
	}
	if syncedAt.IsZero() {
		syncedAt = time.Now().UTC()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return
	}
	ts := formatHistoryTime(syncedAt)
	_, _ = s.db.Exec(`UPDATE history_snapshots SET synced_at = ?, last_accessed_at = ? WHERE swarm_id = ?`, ts, ts, strings.TrimSpace(swarmID))
}

func (s *RunHistoryStore) ListRuns(excludeOriginPeer string, limit, offset int) ([]HistoryRunRecord, int, error) {
	if s == nil {
		return nil, 0, nil
	}
	if limit <= 0 {
		limit = 200
	}
	if offset < 0 {
		offset = 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return nil, 0, nil
	}
	var total int
	var rows *sql.Rows
	var err error
	if excludeOriginPeer != "" {
		if err = s.db.QueryRow(`SELECT COUNT(*) FROM history_runs WHERE origin_peer != ?`, excludeOriginPeer).Scan(&total); err != nil {
			return nil, 0, err
		}
		rows, err = s.db.Query(`SELECT `+selectHistoryRunCols+` FROM history_runs r WHERE r.origin_peer != ? ORDER BY r.updated_at DESC, r.swarm_id DESC LIMIT ? OFFSET ?`, excludeOriginPeer, limit, offset)
	} else {
		if err = s.db.QueryRow(`SELECT COUNT(*) FROM history_runs`).Scan(&total); err != nil {
			return nil, 0, err
		}
		rows, err = s.db.Query(`SELECT `+selectHistoryRunCols+` FROM history_runs r ORDER BY r.updated_at DESC, r.swarm_id DESC LIMIT ? OFFSET ?`, limit, offset)
	}
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	out := make([]HistoryRunRecord, 0, min(limit, max(total-offset, 0)))
	for rows.Next() {
		rec, sErr := scanHistoryRun(rows.Scan)
		if sErr != nil {
			return nil, 0, sErr
		}
		out = append(out, rec)
	}
	return out, total, rows.Err()
}

func (s *RunHistoryStore) Count() int {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return 0
	}
	var n int
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM history_runs`).Scan(&n)
	return n
}

func (s *RunHistoryStore) SnapshotCountAndBytes() (int, int64) {
	if s == nil {
		return 0, 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return 0, 0
	}
	var n int
	var b int64
	_ = s.db.QueryRow(`SELECT COUNT(*), COALESCE(SUM(size_bytes), 0) FROM history_snapshots`).Scan(&n, &b)
	return n, b
}

func (s *RunHistoryStore) DeleteRun(swarmID string) error {
	if s == nil || strings.TrimSpace(swarmID) == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return nil
	}
	id := strings.TrimSpace(swarmID)
	_, _ = s.db.Exec(`DELETE FROM history_snapshots WHERE swarm_id = ?`, id)
	_, err := s.db.Exec(`DELETE FROM history_runs WHERE swarm_id = ?`, id)
	return err
}
