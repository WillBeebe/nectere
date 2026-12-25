// Package posta implements Nectere's opt-in local managed Posta invitation
// service backed by SQLite WAL, a private 0700 spool, Posta's managed keyring,
// and compiled Fari 5 decision rules.
package posta

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	libposta "github.com/WillBeebe/posta"

	"github.com/WillBeebe/nectere/v2/internal/posta/policy"
)

const (
	managedSpoolMetaFile  = "managed_spool.json"
	managedSpoolSchema    = "nectere/posta-spool/v1"
	serviceCheckpointKind = "nectere/posta-service-checkpoint/v1"
	incomingDirName       = "incoming"
	quarantineDirName     = "quarantine"
	outboxDirName         = "outbox"
	keyringDirName        = "keyring"
	defaultDBFileName     = "posta.sqlite"
	envelopeFileSuffix    = ".posta.json"
	currentSchemaVersion  = 1
	maxPolicyRequestIDLen = 128
	maxSafeIdentifierLen  = 64
	defaultReviewCopyTTL  = 15 * time.Minute
	maxReceiptJSONBytes   = 8 * 1024
)

// Sentinel errors surfaced by the managed Posta service.
var (
	ErrServiceDisabled     = errors.New("posta service: feature is disabled")
	ErrNoSQLiteDriver      = errors.New("posta service: no SQLite database/sql driver registered")
	ErrInvalidConfig       = errors.New("posta service: invalid configuration")
	ErrLegacyMailboxDir    = errors.New("posta service: refusing to share a legacy posta.Mailbox directory")
	ErrInsecurePath        = errors.New("posta service: insecure or symlinked spool path")
	ErrKeyLocked           = errors.New("posta service: local private key is locked")
	ErrHumanActorRequired  = errors.New("posta service: human operator confirmation required")
	ErrReviewOnlyMode      = errors.New("posta service: service is in backup-restore review-only mode")
	ErrClockRollback       = errors.New("posta service: clock rollback detected")
	ErrNotFound            = errors.New("posta service: record not found")
	ErrConflict            = errors.New("posta service: conflict")
	ErrCASMismatch         = errors.New("posta service: compare-and-swap revision mismatch")
	ErrTerminalState       = errors.New("posta service: terminal state cannot transition")
	ErrIllegalTransition   = errors.New("posta service: illegal state transition")
	ErrPolicyDenied        = errors.New("posta service: denied by policy")
	ErrQuotaExceeded       = errors.New("posta service: quota exceeded")
	ErrTrustBlocked        = errors.New("posta service: key trust blocked or revoked")
	ErrNeedsTrustRefresh   = errors.New("posta service: needs trust refresh")
	ErrReviewCopyExpired   = errors.New("posta service: local review copy expired; reissue required")
	ErrReplyNeedsOpen      = errors.New("posta service: open the invitation before sending a reply")
	ErrDuplicateLogicalReq = errors.New("posta service: duplicate logical request already committed")
	ErrCorruptSpoolFile    = errors.New("posta service: corrupt or mismatched spool file")
	ErrServiceClosed       = errors.New("posta service: closed")
)

type managedSpoolMetadata struct {
	Schema            string `json:"schema"`
	SpoolID           string `json:"spool_id"`
	CreatedAt         string `json:"created_at"`
	TranscriptCapture bool   `json:"transcript_capture"`
}

// serviceCheckpoint is persisted outside the spool/DB directory so restoring
// an older SQLite/spool backup is detected and forces review-only mode.
type serviceCheckpoint struct {
	Schema       string `json:"schema"`
	SpoolID      string `json:"spool_id"`
	StateSeq     int64  `json:"state_seq"`
	HighWaterSec int64  `json:"high_water_sec"`
	UpdatedAtSec int64  `json:"updated_at_sec"`
}

type serviceMetaRow struct {
	SchemaVersion       int64
	SpoolID             string
	StateSeq            int64
	HighWaterSec        int64
	ClockRollbackPaused bool
	ReviewOnlyMode      bool
	ReviewOnlyReason    string
	LastReconcileSec    int64
}

const schemaSQL = `
CREATE TABLE IF NOT EXISTS service_meta (
	id                    INTEGER PRIMARY KEY CHECK (id = 1),
	schema_version        INTEGER NOT NULL,
	spool_id              TEXT NOT NULL,
	state_seq             INTEGER NOT NULL DEFAULT 0,
	high_water_sec        INTEGER NOT NULL DEFAULT 0,
	clock_rollback_paused INTEGER NOT NULL DEFAULT 0,
	review_only_mode      INTEGER NOT NULL DEFAULT 0,
	review_only_reason    TEXT NOT NULL DEFAULT '',
	last_reconcile_sec    INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS contacts (
	contact_id            TEXT PRIMARY KEY,
	display_name          TEXT NOT NULL DEFAULT '',
	posta_fingerprint     TEXT NOT NULL DEFAULT '',
	active_key_gen        INTEGER NOT NULL DEFAULT 0,
	forum_listing_id      TEXT NOT NULL DEFAULT '',
	forum_revision        INTEGER NOT NULL DEFAULT 0,
	forum_listing_digest  TEXT NOT NULL DEFAULT '',
	forum_expires_at_sec  INTEGER NOT NULL DEFAULT 0,
	allowed_routes_json   TEXT NOT NULL DEFAULT '[]',
	ssh_host_alias        TEXT NOT NULL DEFAULT '',
	drop_host_alias       TEXT NOT NULL DEFAULT '',
	reply_mailbox_alias   TEXT NOT NULL DEFAULT '',
	comlink_identity      TEXT NOT NULL DEFAULT '',
	comlink_peer_id       TEXT NOT NULL DEFAULT '',
	nexum_principal       TEXT NOT NULL DEFAULT '',
	peer_card_digest      TEXT NOT NULL DEFAULT '',
	peer_card_fingerprint TEXT NOT NULL DEFAULT '',
	compute_identity      TEXT NOT NULL DEFAULT '',
	approved              INTEGER NOT NULL DEFAULT 0,
	status                TEXT NOT NULL DEFAULT 'approved',
	created_at_sec        INTEGER NOT NULL,
	updated_at_sec        INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS inbox_items (
	envelope_id              TEXT PRIMARY KEY,
	envelope_digest          TEXT NOT NULL UNIQUE,
	file_sha256              TEXT NOT NULL,
	byte_length              INTEGER NOT NULL,
	sender_id                TEXT NOT NULL,
	sender_fingerprint       TEXT NOT NULL,
	sender_key_gen           INTEGER NOT NULL,
	recipient_id             TEXT NOT NULL,
	recipient_fingerprint    TEXT NOT NULL,
	recipient_key_gen        INTEGER NOT NULL,
	spool_rel_path           TEXT NOT NULL,
	state                    TEXT NOT NULL,
	revision                 INTEGER NOT NULL DEFAULT 0,
	profile                  TEXT NOT NULL DEFAULT '',
	route_target             TEXT NOT NULL DEFAULT '',
	manual_readable_only     INTEGER NOT NULL DEFAULT 0,
	logical_open_count       INTEGER NOT NULL DEFAULT 0,
	logical_request_key      TEXT NOT NULL DEFAULT '',
	invitation_id_digest     TEXT NOT NULL DEFAULT '',
	last_request_id          TEXT NOT NULL DEFAULT '',
	operation_id             TEXT NOT NULL DEFAULT '',
	reply_intent_id          TEXT NOT NULL DEFAULT '',
	used_reserved_headroom   INTEGER NOT NULL DEFAULT 0,
	needs_trust_refresh      INTEGER NOT NULL DEFAULT 0,
	created_at_sec           INTEGER NOT NULL,
	expires_at_sec           INTEGER NOT NULL,
	effective_expires_at_sec INTEGER NOT NULL,
	admitted_at_sec          INTEGER NOT NULL,
	opened_at_sec            INTEGER NOT NULL DEFAULT 0,
	decided_at_sec           INTEGER NOT NULL DEFAULT 0,
	receipt_json             TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS replay_claims (
	envelope_id     TEXT PRIMARY KEY,
	envelope_digest TEXT NOT NULL UNIQUE,
	claimed_at_sec  INTEGER NOT NULL,
	expires_at_sec  INTEGER NOT NULL,
	retain_until_sec INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS local_review_copies (
	envelope_id          TEXT PRIMARY KEY REFERENCES inbox_items(envelope_id) ON DELETE CASCADE,
	review_envelope_id   TEXT NOT NULL UNIQUE,
	recipient_fingerprint TEXT NOT NULL,
	sealed_envelope_json TEXT NOT NULL,
	sealed_sha256        TEXT NOT NULL,
	created_at_sec       INTEGER NOT NULL,
	expires_at_sec       INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS tombstones (
	envelope_id      TEXT PRIMARY KEY,
	envelope_digest  TEXT NOT NULL UNIQUE,
	terminal_state   TEXT NOT NULL,
	closed_at_sec    INTEGER NOT NULL,
	expires_at_sec   INTEGER NOT NULL,
	retain_until_sec INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS reply_intents (
	intent_id                TEXT PRIMARY KEY,
	inbox_envelope_id        TEXT NOT NULL,
	target_contact_id        TEXT NOT NULL,
	route_id                 TEXT NOT NULL,
	decision                 TEXT NOT NULL,
	revision                 INTEGER NOT NULL,
	original_envelope_digest TEXT NOT NULL,
	evidence_digest          TEXT NOT NULL DEFAULT '',
	proposal_digest          TEXT NOT NULL DEFAULT '',
	expires_at_sec           INTEGER NOT NULL,
	outbox_id                TEXT NOT NULL DEFAULT '',
	state                    TEXT NOT NULL,
	created_at_sec           INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS continuation_operations (
	operation_id        TEXT PRIMARY KEY,
	inbox_envelope_id   TEXT NOT NULL UNIQUE,
	logical_request_key TEXT NOT NULL,
	workflow_kind       TEXT NOT NULL,
	input_digests_hash  TEXT NOT NULL,
	policy_revision     TEXT NOT NULL,
	continuation_target TEXT NOT NULL DEFAULT '',
	state               TEXT NOT NULL,
	external_ledger_ref TEXT NOT NULL DEFAULT '',
	created_at_sec      INTEGER NOT NULL,
	updated_at_sec      INTEGER NOT NULL,
	expires_at_sec      INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS outbox_items (
	outbox_id            TEXT PRIMARY KEY,
	envelope_id          TEXT NOT NULL UNIQUE,
	envelope_digest      TEXT NOT NULL UNIQUE,
	file_sha256          TEXT NOT NULL,
	byte_length          INTEGER NOT NULL,
	spool_rel_path       TEXT NOT NULL,
	contact_id           TEXT NOT NULL,
	route_id             TEXT NOT NULL,
	sender_key_gen       INTEGER NOT NULL,
	recipient_key_gen    INTEGER NOT NULL,
	recipient_fingerprint TEXT NOT NULL,
	profile              TEXT NOT NULL DEFAULT '',
	is_receipt_or_refusal INTEGER NOT NULL DEFAULT 0,
	state                TEXT NOT NULL,
	revision             INTEGER NOT NULL DEFAULT 0,
	attempt_count        INTEGER NOT NULL DEFAULT 0,
	next_retry_sec       INTEGER NOT NULL,
	created_at_sec       INTEGER NOT NULL,
	expires_at_sec       INTEGER NOT NULL,
	updated_at_sec       INTEGER NOT NULL,
	last_error_code      TEXT NOT NULL DEFAULT '',
	receipt_stage        TEXT NOT NULL DEFAULT '',
	receipt_json         TEXT NOT NULL DEFAULT '',
	request_id           TEXT NOT NULL DEFAULT '',
	operation_id         TEXT NOT NULL DEFAULT '',
	parent_envelope_id   TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_inbox_state_sender ON inbox_items(state, sender_id);
CREATE INDEX IF NOT EXISTS idx_inbox_logical_req ON inbox_items(logical_request_key);
CREATE INDEX IF NOT EXISTS idx_inbox_expires ON inbox_items(effective_expires_at_sec);
CREATE INDEX IF NOT EXISTS idx_outbox_state_retry ON outbox_items(state, next_retry_sec);
CREATE INDEX IF NOT EXISTS idx_outbox_contact ON outbox_items(contact_id, state);
CREATE INDEX IF NOT EXISTS idx_outbox_request_id ON outbox_items(request_id);
CREATE INDEX IF NOT EXISTS idx_cont_logical_req ON continuation_operations(logical_request_key);
CREATE INDEX IF NOT EXISTS idx_tombstones_retain ON tombstones(retain_until_sec);
CREATE INDEX IF NOT EXISTS idx_replay_retain ON replay_claims(retain_until_sec);
`

func detectSQLiteDriver() string {
	registered := sql.Drivers()
	for _, cand := range []string{"sqlite", "sqlite3", "sqlite_wal"} {
		if slices.Contains(registered, cand) {
			return cand
		}
	}
	return ""
}

func openSQLiteWAL(dbPath string) (*sql.DB, error) {
	driver := detectSQLiteDriver()
	if driver == "" {
		return nil, ErrNoSQLiteDriver
	}

	absPath, err := filepath.Abs(dbPath)
	if err != nil {
		return nil, fmt.Errorf("posta store: abs db path: %w", err)
	}
	if info, err := os.Lstat(absPath); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("%w: db path %q is a symlink", ErrInsecurePath, dbPath)
		}
		if info.IsDir() {
			return nil, fmt.Errorf("%w: db path %q is a directory", ErrInvalidConfig, dbPath)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("posta store: stat db path: %w", err)
	}

	if err := ensurePrivateDir(filepath.Dir(absPath)); err != nil {
		return nil, err
	}

	slash := filepath.ToSlash(absPath)
	if !strings.HasPrefix(slash, "/") {
		slash = "/" + slash
	}
	dsn := (&url.URL{
		Scheme:   "file",
		Path:     slash,
		RawQuery: "_txlock=immediate&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=foreign_keys(ON)&_pragma=busy_timeout(5000)",
	}).String()

	db, err := sql.Open(driver, dsn)
	if err != nil {
		return nil, fmt.Errorf("posta store: sql.Open: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0)
	db.SetConnMaxIdleTime(0)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for _, pragma := range []string{
		"PRAGMA journal_mode=WAL;",
		"PRAGMA synchronous=FULL;",
		"PRAGMA foreign_keys=ON;",
		"PRAGMA busy_timeout=5000;",
	} {
		if _, err := db.ExecContext(ctx, pragma); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("posta store: exec %s: %w", pragma, err)
		}
	}

	var mode string
	if err := db.QueryRowContext(ctx, "PRAGMA journal_mode;").Scan(&mode); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("posta store: query journal_mode: %w", err)
	}
	if !strings.EqualFold(strings.TrimSpace(mode), "wal") {
		_ = db.Close()
		return nil, fmt.Errorf("posta store: expected WAL journal_mode, got %q", mode)
	}

	if _, err := db.ExecContext(ctx, schemaSQL); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("posta store: init schema: %w", err)
	}

	// Best-effort tighten SQLite DB file permissions to 0600.
	_ = os.Chmod(absPath, 0o600)
	return db, nil
}

// initManagedSpool validates that spoolDir is NOT a legacy posta.Mailbox
// directory, enforces private 0700 directory permissions, creates managed
// subdirectories, and returns (spoolID, error).
func initManagedSpool(spoolDir string, now time.Time) (string, error) {
	if strings.TrimSpace(spoolDir) == "" {
		return "", fmt.Errorf("%w: empty spool directory", ErrInvalidConfig)
	}
	absDir, err := filepath.Abs(spoolDir)
	if err != nil {
		return "", fmt.Errorf("%w: resolve spool dir: %v", ErrInvalidConfig, err)
	}

	if info, err := os.Lstat(absDir); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("%w: spool dir %q must not be a symlink", ErrInsecurePath, spoolDir)
		}
		if !info.IsDir() {
			return "", fmt.Errorf("%w: spool path %q is not a directory", ErrInvalidConfig, spoolDir)
		}
		if err := rejectLegacyMailboxDir(absDir); err != nil {
			return "", err
		}
		if info.Mode().Perm()&0o077 != 0 {
			if err := os.Chmod(absDir, 0o700); err != nil {
				return "", fmt.Errorf("%w: tighten spool dir mode: %v", ErrInsecurePath, err)
			}
		}
	} else if errors.Is(err, os.ErrNotExist) {
		if err := os.MkdirAll(absDir, 0o700); err != nil {
			return "", fmt.Errorf("posta store: create spool dir: %w", err)
		}
		if err := os.Chmod(absDir, 0o700); err != nil {
			return "", fmt.Errorf("posta store: chmod spool dir: %w", err)
		}
	} else {
		return "", fmt.Errorf("posta store: stat spool dir: %w", err)
	}

	for _, sub := range []string{incomingDirName, quarantineDirName, outboxDirName} {
		subPath := filepath.Join(absDir, sub)
		if err := ensurePrivateDir(subPath); err != nil {
			return "", err
		}
	}

	metaPath := filepath.Join(absDir, managedSpoolMetaFile)
	if info, err := os.Lstat(metaPath); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return "", fmt.Errorf("%w: %s is not a regular file", ErrInsecurePath, managedSpoolMetaFile)
		}
		raw, err := os.ReadFile(metaPath)
		if err != nil {
			return "", fmt.Errorf("posta store: read %s: %w", managedSpoolMetaFile, err)
		}
		var meta managedSpoolMetadata
		if err := decodeStrictJSON(raw, &meta); err != nil {
			return "", fmt.Errorf("posta store: parse %s: %w", managedSpoolMetaFile, err)
		}
		if meta.Schema != managedSpoolSchema || strings.TrimSpace(meta.SpoolID) == "" || meta.TranscriptCapture {
			return "", fmt.Errorf("%w: invalid managed spool metadata", ErrInvalidConfig)
		}
		return meta.SpoolID, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("posta store: stat %s: %w", managedSpoolMetaFile, err)
	}

	spoolID, err := randomHexID("spool-", 16)
	if err != nil {
		return "", err
	}
	meta := managedSpoolMetadata{
		Schema:            managedSpoolSchema,
		SpoolID:           spoolID,
		CreatedAt:         now.UTC().Format(time.RFC3339Nano),
		TranscriptCapture: false,
	}
	raw, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return "", fmt.Errorf("posta store: marshal spool metadata: %w", err)
	}
	raw = append(raw, '\n')
	if err := writeFileAtomic(metaPath, raw, 0o600, false); err != nil {
		if errors.Is(err, libposta.ErrAlreadyExists) {
			// Concurrent initialization race: re-read metadata.
			existing, rErr := os.ReadFile(metaPath)
			if rErr != nil {
				return "", fmt.Errorf("posta store: reload spool metadata: %w", rErr)
			}
			var em managedSpoolMetadata
			if dErr := decodeStrictJSON(existing, &em); dErr != nil || em.Schema != managedSpoolSchema || em.SpoolID == "" {
				return "", fmt.Errorf("%w: invalid managed spool metadata", ErrInvalidConfig)
			}
			return em.SpoolID, nil
		}
		return "", err
	}
	return spoolID, nil
}

// rejectLegacyMailboxDir fails closed if dir shows any hallmarks of a legacy
// posta.Mailbox directory (mailbox.json, replay/*.seen, or legacy inbox/ without
// managed_spool.json).
func rejectLegacyMailboxDir(absDir string) error {
	if _, err := os.Lstat(filepath.Join(absDir, "mailbox.json")); err == nil {
		return fmt.Errorf("%w: found legacy mailbox.json in %q", ErrLegacyMailboxDir, absDir)
	}
	if _, err := os.Lstat(filepath.Join(absDir, "replay")); err == nil {
		return fmt.Errorf("%w: found legacy replay/ directory in %q", ErrLegacyMailboxDir, absDir)
	}
	if _, err := os.Lstat(filepath.Join(absDir, "inbox")); err == nil {
		return fmt.Errorf("%w: found legacy inbox/ directory in %q", ErrLegacyMailboxDir, absDir)
	}
	entries, err := os.ReadDir(absDir)
	if err != nil {
		return fmt.Errorf("posta store: inspect spool dir: %w", err)
	}
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".pub.json") {
			return fmt.Errorf("%w: found legacy pin file %q in %q", ErrLegacyMailboxDir, e.Name(), absDir)
		}
	}
	return nil
}

func ensurePrivateDir(dir string) error {
	if info, err := os.Lstat(dir); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: directory %q must not be a symlink", ErrInsecurePath, dir)
		}
		if !info.IsDir() {
			return fmt.Errorf("%w: %q is not a directory", ErrInvalidConfig, dir)
		}
		if info.Mode().Perm()&0o077 != 0 {
			if err := os.Chmod(dir, 0o700); err != nil {
				return fmt.Errorf("%w: chmod %q to 0700: %v", ErrInsecurePath, dir, err)
			}
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("posta store: stat dir %q: %w", dir, err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("posta store: mkdir %q: %w", dir, err)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		return fmt.Errorf("posta store: chmod %q: %w", dir, err)
	}
	return nil
}

func verifyPathOutside(rootDir, externalPath string) error {
	absRoot, err := resolveComparablePath(rootDir)
	if err != nil {
		return fmt.Errorf("%w: resolve root %q: %v", ErrInvalidConfig, rootDir, err)
	}
	absExt, err := resolveComparablePath(externalPath)
	if err != nil {
		return fmt.Errorf("%w: resolve external path %q: %v", ErrInvalidConfig, externalPath, err)
	}
	rel, err := filepath.Rel(absRoot, absExt)
	if err != nil {
		return fmt.Errorf("%w: compare paths: %v", ErrInvalidConfig, err)
	}
	if rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))) {
		return fmt.Errorf("%w: checkpoint path %q must reside outside %q", ErrInvalidConfig, externalPath, rootDir)
	}
	return nil
}

func resolveComparablePath(p string) (string, error) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", err
	}
	abs = filepath.Clean(abs)
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return filepath.Clean(resolved), nil
	}
	// Walk upward until an existing ancestor is found so symlinks such as
	// /var -> /private/var are resolved identically for nested non-existent paths.
	cur := abs
	var suffix []string
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			return abs, nil
		}
		suffix = append(suffix, filepath.Base(cur))
		cur = parent
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			out := resolved
			for i := len(suffix) - 1; i >= 0; i-- {
				out = filepath.Join(out, suffix[i])
			}
			return filepath.Clean(out), nil
		}
	}
}

func readServiceCheckpoint(path string) (*serviceCheckpoint, error) {
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("posta store: stat service checkpoint: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: service checkpoint %q must be a regular file", ErrInsecurePath, path)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("posta store: read service checkpoint: %w", err)
	}
	var cp serviceCheckpoint
	if err := decodeStrictJSON(raw, &cp); err != nil {
		return nil, fmt.Errorf("posta store: decode service checkpoint: %w", err)
	}
	if cp.Schema != serviceCheckpointKind || cp.SpoolID == "" || cp.StateSeq < 0 || cp.HighWaterSec < 0 {
		return nil, fmt.Errorf("%w: invalid service checkpoint schema or fields", ErrInvalidConfig)
	}
	return &cp, nil
}

func writeServiceCheckpoint(path string, cp serviceCheckpoint) error {
	cp.Schema = serviceCheckpointKind
	if err := ensurePrivateDir(filepath.Dir(path)); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(cp, "", "  ")
	if err != nil {
		return fmt.Errorf("posta store: marshal service checkpoint: %w", err)
	}
	raw = append(raw, '\n')
	return writeFileAtomic(path, raw, 0o600, true)
}

func readServiceMetaTx(ctx context.Context, tx *sql.Tx) (serviceMetaRow, error) {
	var row serviceMetaRow
	var clockPaused, reviewOnly int
	err := tx.QueryRowContext(ctx, `
		SELECT schema_version, spool_id, state_seq, high_water_sec,
		       clock_rollback_paused, review_only_mode, review_only_reason, last_reconcile_sec
		FROM service_meta WHERE id = 1
	`).Scan(
		&row.SchemaVersion,
		&row.SpoolID,
		&row.StateSeq,
		&row.HighWaterSec,
		&clockPaused,
		&reviewOnly,
		&row.ReviewOnlyReason,
		&row.LastReconcileSec,
	)
	if err != nil {
		return serviceMetaRow{}, err
	}
	row.ClockRollbackPaused = clockPaused != 0
	row.ReviewOnlyMode = reviewOnly != 0
	return row, nil
}

func readServiceMetaDB(ctx context.Context, db *sql.DB) (serviceMetaRow, error) {
	var row serviceMetaRow
	var clockPaused, reviewOnly int
	err := db.QueryRowContext(ctx, `
		SELECT schema_version, spool_id, state_seq, high_water_sec,
		       clock_rollback_paused, review_only_mode, review_only_reason, last_reconcile_sec
		FROM service_meta WHERE id = 1
	`).Scan(
		&row.SchemaVersion,
		&row.SpoolID,
		&row.StateSeq,
		&row.HighWaterSec,
		&clockPaused,
		&reviewOnly,
		&row.ReviewOnlyReason,
		&row.LastReconcileSec,
	)
	if err != nil {
		return serviceMetaRow{}, err
	}
	row.ClockRollbackPaused = clockPaused != 0
	row.ReviewOnlyMode = reviewOnly != 0
	return row, nil
}

func advanceMetaTx(ctx context.Context, tx *sql.Tx, nowSec int64) (serviceMetaRow, error) {
	meta, err := readServiceMetaTx(ctx, tx)
	if err != nil {
		return serviceMetaRow{}, err
	}
	meta.StateSeq++
	if nowSec > meta.HighWaterSec {
		meta.HighWaterSec = nowSec
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE service_meta
		SET state_seq = ?, high_water_sec = ?
		WHERE id = 1
	`, meta.StateSeq, meta.HighWaterSec); err != nil {
		return serviceMetaRow{}, err
	}
	return meta, nil
}

func checkAndRecordClockTx(ctx context.Context, tx *sql.Tx, nowSec int64) (rollback bool, meta serviceMetaRow, err error) {
	meta, err = readServiceMetaTx(ctx, tx)
	if err != nil {
		return false, serviceMetaRow{}, err
	}
	if nowSec < meta.HighWaterSec {
		meta.ClockRollbackPaused = true
		if _, err := tx.ExecContext(ctx, `UPDATE service_meta SET clock_rollback_paused = 1 WHERE id = 1`); err != nil {
			return true, meta, err
		}
		return true, meta, nil
	}
	if nowSec > meta.HighWaterSec || meta.ClockRollbackPaused {
		meta.HighWaterSec = nowSec
		meta.ClockRollbackPaused = false
		if _, err := tx.ExecContext(ctx, `
			UPDATE service_meta SET high_water_sec = ?, clock_rollback_paused = 0 WHERE id = 1
		`, meta.HighWaterSec); err != nil {
			return false, meta, err
		}
	}
	return false, meta, nil
}

func beginImmediateTx(ctx context.Context, db *sql.DB) (*sql.Tx, error) {
	// DSN sets _txlock=immediate so BeginTx opens a write-serialized IMMEDIATE transaction.
	return db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
}

// writeFileAtomic writes data to a temporary file in target's directory, syncs
// it, and publishes it atomically. When overwrite is false, os.Link guarantees
// no existing regular file is ever replaced (returning libposta.ErrAlreadyExists).
func writeFileAtomic(target string, data []byte, perm os.FileMode, overwrite bool) error {
	dir := filepath.Dir(target)
	tmpFile, err := os.CreateTemp(dir, ".posta-tmp-*")
	if err != nil {
		return fmt.Errorf("posta store: create temp file: %w", err)
	}
	tmpPath := tmpFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := tmpFile.Chmod(perm); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("posta store: chmod temp file: %w", err)
	}
	if _, err := tmpFile.Write(data); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("posta store: write temp file: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("posta store: sync temp file: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("posta store: close temp file: %w", err)
	}

	if overwrite {
		if err := os.Rename(tmpPath, target); err != nil {
			return fmt.Errorf("posta store: rename temp file: %w", err)
		}
		cleanup = false
	} else {
		if err := os.Link(tmpPath, target); err != nil {
			if errors.Is(err, os.ErrExist) {
				return fmt.Errorf("%w: %s", libposta.ErrAlreadyExists, filepath.Base(target))
			}
			return fmt.Errorf("posta store: link target file: %w", err)
		}
		_ = os.Remove(tmpPath)
		cleanup = false
	}

	_ = syncDir(dir)
	return nil
}

func readBoundedRegularFile(path string, maxBytes int64) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: %q is not a regular file", ErrInsecurePath, filepath.Base(path))
	}
	if maxBytes > 0 && info.Size() > maxBytes {
		return nil, fmt.Errorf("%w: file exceeds %d byte cap", libposta.ErrInvalidEnvelope, maxBytes)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	limit := maxBytes + 1
	if maxBytes <= 0 {
		limit = libposta.MaxEnvelopeBytes + 1
	}
	data, err := io.ReadAll(io.LimitReader(f, limit))
	if err != nil {
		return nil, err
	}
	if maxBytes > 0 && int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("%w: file exceeds %d byte cap", libposta.ErrInvalidEnvelope, maxBytes)
	}
	return data, nil
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func randomHexID(prefix string, numBytes int) (string, error) {
	b := make([]byte, numBytes)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("posta store: generate random id: %w", err)
	}
	return prefix + hex.EncodeToString(b), nil
}

func sha256Domain(domain string, parts ...string) string {
	h := sha256.New()
	h.Write([]byte(domain))
	h.Write([]byte{0})
	for _, p := range parts {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
	return "sha256:" + hex.EncodeToString(h.Sum(nil))
}

func decodeStrictJSON(data []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return errors.New("unexpected trailing JSON data")
	}
	return nil
}

func validateSafeID(id string) error {
	if len(id) == 0 || len(id) > maxSafeIdentifierLen {
		return fmt.Errorf("id length must be 1..%d", maxSafeIdentifierLen)
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		isPunct := c == '.' || c == '_' || c == '-'
		if i == 0 && !isAlphaNum {
			return fmt.Errorf("id %q must start with ASCII letter or digit", id)
		}
		if !isAlphaNum && !isPunct {
			return fmt.Errorf("id %q contains disallowed character %q", id, c)
		}
	}
	if strings.Contains(id, "..") {
		return fmt.Errorf("id %q must not contain '..'", id)
	}
	return nil
}

func validateBoundedRequestID(id string) error {
	if id == "" {
		return nil
	}
	if len(id) > maxPolicyRequestIDLen {
		return fmt.Errorf("request_id exceeds %d bytes", maxPolicyRequestIDLen)
	}
	if strings.ContainsAny(id, "\r\n\x00") {
		return fmt.Errorf("request_id contains disallowed control characters")
	}
	return nil
}

func boolToInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

func (s *Service) initAndReconcileMeta(ctx context.Context, spoolID string, forceReviewOnly bool, now time.Time) error {
	nowSec := now.Unix()
	extCP, err := readServiceCheckpoint(s.serviceCheckpointPath)
	if err != nil {
		return err
	}

	tx, err := beginImmediateTx(ctx, s.db)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	meta, err := readServiceMetaTx(ctx, tx)
	if errors.Is(err, sql.ErrNoRows) {
		reviewOnly := forceReviewOnly || s.keyringRollbackErr != nil
		reason := ""
		if forceReviewOnly {
			reason = "configured_review_only"
		}
		if s.keyringRollbackErr != nil {
			reason = "keyring_rollback_detected"
		}
		if extCP != nil && (extCP.StateSeq > 0 || extCP.SpoolID != spoolID) {
			reviewOnly = true
			reason = "backup_restore_detected"
		}
		hw := nowSec
		if extCP != nil && extCP.HighWaterSec > hw {
			hw = extCP.HighWaterSec
		}
		clockPaused := nowSec < hw
		if _, insErr := tx.ExecContext(ctx, `
			INSERT INTO service_meta (
				id, schema_version, spool_id, state_seq, high_water_sec,
				clock_rollback_paused, review_only_mode, review_only_reason, last_reconcile_sec
			) VALUES (1, ?, ?, 0, ?, ?, ?, ?, 0)
		`, currentSchemaVersion, spoolID, hw, boolToInt(clockPaused), boolToInt(reviewOnly), reason); insErr != nil {
			return fmt.Errorf("posta service: init meta: %w", insErr)
		}
		meta = serviceMetaRow{
			SchemaVersion:       currentSchemaVersion,
			SpoolID:             spoolID,
			StateSeq:            0,
			HighWaterSec:        hw,
			ClockRollbackPaused: clockPaused,
			ReviewOnlyMode:      reviewOnly,
			ReviewOnlyReason:    reason,
		}
	} else if err != nil {
		return fmt.Errorf("posta service: load meta: %w", err)
	} else {
		// Compare SQLite state against external service checkpoint.
		// db.StateSeq < extCP.StateSeq or SpoolID mismatch means an older backup
		// was restored -> automatically force review-only mode!
		// db.StateSeq >= extCP.StateSeq (same SpoolID) is normal forward crash recovery.
		reviewOnly := meta.ReviewOnlyMode || forceReviewOnly || s.keyringRollbackErr != nil
		reason := meta.ReviewOnlyReason
		if forceReviewOnly && reason == "" {
			reason = "configured_review_only"
		}
		if s.keyringRollbackErr != nil {
			reason = "keyring_rollback_detected"
		}
		if extCP != nil {
			if extCP.SpoolID != meta.SpoolID || meta.StateSeq < extCP.StateSeq {
				reviewOnly = true
				reason = "backup_restore_detected"
			}
			if extCP.HighWaterSec > meta.HighWaterSec {
				meta.HighWaterSec = extCP.HighWaterSec
			}
		}
		if meta.SpoolID != spoolID {
			reviewOnly = true
			reason = "backup_restore_detected"
		}

		clockPaused := nowSec < meta.HighWaterSec
		if !clockPaused && nowSec > meta.HighWaterSec {
			meta.HighWaterSec = nowSec
		}
		meta.ClockRollbackPaused = clockPaused
		meta.ReviewOnlyMode = reviewOnly
		meta.ReviewOnlyReason = reason

		if _, updErr := tx.ExecContext(ctx, `
			UPDATE service_meta
			SET high_water_sec = ?, clock_rollback_paused = ?,
			    review_only_mode = ?, review_only_reason = ?
			WHERE id = 1
		`, meta.HighWaterSec, boolToInt(meta.ClockRollbackPaused), boolToInt(meta.ReviewOnlyMode), meta.ReviewOnlyReason); updErr != nil {
			return fmt.Errorf("posta service: update meta on open: %w", updErr)
		}
	}

	if err := tx.Commit(); err != nil {
		return err
	}

	if !meta.ReviewOnlyMode {
		if extCP == nil || meta.StateSeq >= extCP.StateSeq {
			if err := writeServiceCheckpoint(s.serviceCheckpointPath, serviceCheckpoint{
				SpoolID:      meta.SpoolID,
				StateSeq:     meta.StateSeq,
				HighWaterSec: meta.HighWaterSec,
				UpdatedAtSec: nowSec,
			}); err != nil {
				return err
			}
		}
	}
	return nil
}

// EnterReviewOnlyMode explicitly puts the service into review-only mode.
func (s *Service) EnterReviewOnlyMode(ctx context.Context, reason string) error {
	if err := s.ensureOpen(); err != nil {
		return err
	}
	if strings.TrimSpace(reason) == "" {
		reason = "operator_review_only"
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	nowSec := s.now().Unix()
	tx, err := beginImmediateTx(ctx, s.db)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `
		UPDATE service_meta SET review_only_mode = 1, review_only_reason = ? WHERE id = 1
	`, reason); err != nil {
		return err
	}
	meta, err := advanceMetaTx(ctx, tx, nowSec)
	if err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.syncCheckpointBestEffort(meta, nowSec)
	return nil
}

// CompleteBackupReconciliation exits review-only mode after the operator has
// reconciled trust and pending operation records against external ledgers.
func (s *Service) CompleteBackupReconciliation(ctx context.Context, operatorID, note string) error {
	if err := s.ensureOpen(); err != nil {
		return err
	}
	if strings.TrimSpace(operatorID) == "" {
		return fmt.Errorf("%w: operator_id required to complete backup reconciliation", ErrHumanActorRequired)
	}
	if s.keyringRollbackErr != nil {
		return fmt.Errorf("%w: keyring rollback must be resolved before exiting review-only mode", ErrReviewOnlyMode)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	nowSec := s.now().Unix()
	tx, err := beginImmediateTx(ctx, s.db)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	meta, err := readServiceMetaTx(ctx, tx)
	if err != nil {
		return err
	}
	extCP, cpErr := readServiceCheckpoint(s.serviceCheckpointPath)
	if cpErr != nil {
		return cpErr
	}
	nextSeq := meta.StateSeq + 1
	if extCP != nil && extCP.StateSeq >= nextSeq {
		nextSeq = extCP.StateSeq + 1
	}
	hw := meta.HighWaterSec
	if nowSec > hw {
		hw = nowSec
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE service_meta
		SET state_seq = ?, high_water_sec = ?, review_only_mode = 0, review_only_reason = ''
		WHERE id = 1
	`, nextSeq, hw); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	_ = note
	return writeServiceCheckpoint(s.serviceCheckpointPath, serviceCheckpoint{
		SpoolID:      meta.SpoolID,
		StateSeq:     nextSeq,
		HighWaterSec: hw,
		UpdatedAtSec: nowSec,
	})
}

// CheckClockRollback updates the monotonic clock watermark and reports whether
// the wall clock moved backwards (pausing tombstone/replay pruning).
func (s *Service) CheckClockRollback(ctx context.Context) (bool, error) {
	if err := s.ensureOpen(); err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := beginImmediateTx(ctx, s.db)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()
	rollback, _, err := checkAndRecordClockTx(ctx, tx, s.now().Unix())
	if err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return rollback, nil
}

// ListInbox lists inbox metadata without consuming mail or decrypting payloads.
func (s *Service) ListInbox(ctx context.Context, filter ListInboxFilter) ([]InboxItem, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	nowSec := s.now().Unix()
	query := `
		SELECT i.envelope_id, i.envelope_digest, i.file_sha256, i.byte_length,
		       i.sender_id, i.sender_fingerprint, i.sender_key_gen,
		       i.recipient_id, i.recipient_fingerprint, i.recipient_key_gen,
		       i.state, i.revision, i.profile, i.route_target, i.manual_readable_only,
		       i.logical_open_count, i.last_request_id, i.operation_id, i.reply_intent_id,
		       i.used_reserved_headroom, i.needs_trust_refresh,
		       i.created_at_sec, i.expires_at_sec, i.effective_expires_at_sec,
		       i.admitted_at_sec, i.opened_at_sec, i.decided_at_sec,
		       COALESCE(r.expires_at_sec, 0)
		FROM inbox_items i
		LEFT JOIN local_review_copies r ON r.envelope_id = i.envelope_id
		WHERE 1=1
	`
	var args []any
	if filter.SenderID != "" {
		query += " AND i.sender_id = ?"
		args = append(args, filter.SenderID)
	}
	if len(filter.States) > 0 {
		placeholders := strings.Repeat("?,", len(filter.States))
		placeholders = placeholders[:len(placeholders)-1]
		query += " AND i.state IN (" + placeholders + ")"
		for _, st := range filter.States {
			args = append(args, st)
		}
	} else if !filter.IncludeTerminal {
		query += " AND i.state IN (?, ?, ?)"
		args = append(args, policy.DecisionReceived, policy.DecisionOpenedReview, policy.DecisionDeferred)
	}
	query += " ORDER BY i.admitted_at_sec ASC, i.envelope_id ASC"
	if filter.Limit > 0 {
		query += " LIMIT ?"
		args = append(args, filter.Limit)
	}

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []InboxItem
	for rows.Next() {
		item, err := scanInboxItem(rows, nowSec)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

// GetInboxItem returns non-plaintext metadata for a single inbox item.
func (s *Service) GetInboxItem(ctx context.Context, envelopeID string) (InboxItem, error) {
	if err := s.ensureOpen(); err != nil {
		return InboxItem{}, err
	}
	return getInboxItemDB(ctx, s.db, envelopeID, s.now().Unix())
}

// GetDepositReceipt returns the stored signed DepositReceipt for envelopeID, or
// nil when admitted in transport-only mode without a signing key.
func (s *Service) GetDepositReceipt(ctx context.Context, envelopeID string) (*libposta.DepositReceipt, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	var raw string
	err := s.db.QueryRowContext(ctx, `SELECT receipt_json FROM inbox_items WHERE envelope_id = ?`, envelopeID).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if raw == "" {
		return nil, nil
	}
	return libposta.UnmarshalDepositReceipt([]byte(raw))
}

// GetContinuation fetches a continuation operation by stable operation ID.
func (s *Service) GetContinuation(ctx context.Context, operationID string) (ContinuationOperation, error) {
	if err := s.ensureOpen(); err != nil {
		return ContinuationOperation{}, err
	}
	return getContinuationDB(ctx, s.db, operationID)
}

// UpdateContinuationState advances a continuation operation's execution state
// (e.g. pending -> running -> completed | failed | cancelled | uncertain) and
// binds an external owner ledger reference for crash reconciliation.
func (s *Service) UpdateContinuationState(ctx context.Context, operationID, expectedState, nextState, externalLedgerRef string) (ContinuationOperation, error) {
	if err := s.ensureOpen(); err != nil {
		return ContinuationOperation{}, err
	}
	switch nextState {
	case "pending", "running", "completed", "failed", "cancelled", "uncertain":
	default:
		return ContinuationOperation{}, fmt.Errorf("%w: unsupported continuation state %q", ErrInvalidConfig, nextState)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	nowSec := now.Unix()

	tx, err := beginImmediateTx(ctx, s.db)
	if err != nil {
		return ContinuationOperation{}, err
	}
	defer func() { _ = tx.Rollback() }()

	op, err := getContinuationTx(ctx, tx, operationID)
	if err != nil {
		return ContinuationOperation{}, err
	}
	if expectedState != "" && op.State != expectedState {
		return op, ErrCASMismatch
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE continuation_operations
		SET state = ?, external_ledger_ref = CASE WHEN ? != '' THEN ? ELSE external_ledger_ref END,
		    updated_at_sec = ?
		WHERE operation_id = ?
	`, nextState, externalLedgerRef, externalLedgerRef, nowSec, operationID); err != nil {
		return ContinuationOperation{}, err
	}
	op.State = nextState
	if externalLedgerRef != "" {
		op.ExternalLedgerRef = externalLedgerRef
	}
	op.UpdatedAt = now

	meta, err := advanceMetaTx(ctx, tx, nowSec)
	if err != nil {
		return ContinuationOperation{}, err
	}
	if err := tx.Commit(); err != nil {
		return ContinuationOperation{}, err
	}
	s.syncCheckpointBestEffort(meta, nowSec)
	return op, nil
}

func (s *Service) countQuarantinedFiles() int64 {
	entries, err := os.ReadDir(filepath.Join(s.spoolDir, quarantineDirName))
	if err != nil {
		return 0
	}
	var cnt int64
	for _, e := range entries {
		if !e.IsDir() && !strings.HasPrefix(e.Name(), ".") {
			cnt++
		}
	}
	return cnt
}

type inboxScanner interface {
	Scan(dest ...any) error
}

func scanInboxItem(row inboxScanner, nowSec int64) (InboxItem, error) {
	var item InboxItem
	var sGen, rGen int64
	var manualOnly, usedRes, needsRefresh int
	var createdSec, expSec, effExpSec, admittedSec, openedSec, decidedSec, revExpSec int64
	if err := row.Scan(
		&item.EnvelopeID, &item.EnvelopeDigest, &item.FileSHA256, &item.ByteLength,
		&item.SenderID, &item.SenderFingerprint, &sGen,
		&item.RecipientID, &item.RecipientFingerprint, &rGen,
		&item.State, &item.Revision, &item.Profile, &item.RouteTarget, &manualOnly,
		&item.LogicalOpenCount, &item.LastRequestID, &item.OperationID, &item.ReplyIntentID,
		&usedRes, &needsRefresh,
		&createdSec, &expSec, &effExpSec, &admittedSec, &openedSec, &decidedSec,
		&revExpSec,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return InboxItem{}, ErrNotFound
		}
		return InboxItem{}, err
	}
	if sGen > 0 {
		item.SenderKeyGen = uint64(sGen)
	}
	if rGen > 0 {
		item.RecipientKeyGen = uint64(rGen)
	}
	item.ManualReadableOnly = manualOnly != 0
	item.UsedReservedHeadroom = usedRes != 0
	item.NeedsTrustRefresh = needsRefresh != 0
	item.CreatedAt = timeFromUnixOrZero(createdSec)
	item.ExpiresAt = timeFromUnixOrZero(expSec)
	item.EffectiveExpiresAt = timeFromUnixOrZero(effExpSec)
	item.AdmittedAt = timeFromUnixOrZero(admittedSec)
	item.OpenedAt = timeFromUnixOrZero(openedSec)
	item.DecidedAt = timeFromUnixOrZero(decidedSec)
	if revExpSec > nowSec {
		item.HasActiveReviewCopy = true
		item.ReviewCopyExpiresAt = time.Unix(revExpSec, 0).UTC()
	}
	return item, nil
}

func getInboxItemDB(ctx context.Context, db *sql.DB, envelopeID string, nowSec int64) (InboxItem, error) {
	row := db.QueryRowContext(ctx, `
		SELECT i.envelope_id, i.envelope_digest, i.file_sha256, i.byte_length,
		       i.sender_id, i.sender_fingerprint, i.sender_key_gen,
		       i.recipient_id, i.recipient_fingerprint, i.recipient_key_gen,
		       i.state, i.revision, i.profile, i.route_target, i.manual_readable_only,
		       i.logical_open_count, i.last_request_id, i.operation_id, i.reply_intent_id,
		       i.used_reserved_headroom, i.needs_trust_refresh,
		       i.created_at_sec, i.expires_at_sec, i.effective_expires_at_sec,
		       i.admitted_at_sec, i.opened_at_sec, i.decided_at_sec,
		       COALESCE(r.expires_at_sec, 0)
		FROM inbox_items i
		LEFT JOIN local_review_copies r ON r.envelope_id = i.envelope_id
		WHERE i.envelope_id = ?
	`, envelopeID)
	return scanInboxItem(row, nowSec)
}

func getInboxItemWithPathTx(ctx context.Context, tx *sql.Tx, envelopeID string, nowSec int64) (InboxItem, string, error) {
	var item InboxItem
	var spoolRel string
	var sGen, rGen int64
	var manualOnly, usedRes, needsRefresh int
	var createdSec, expSec, effExpSec, admittedSec, openedSec, decidedSec, revExpSec int64
	err := tx.QueryRowContext(ctx, `
		SELECT i.envelope_id, i.envelope_digest, i.file_sha256, i.byte_length,
		       i.sender_id, i.sender_fingerprint, i.sender_key_gen,
		       i.recipient_id, i.recipient_fingerprint, i.recipient_key_gen,
		       i.spool_rel_path,
		       i.state, i.revision, i.profile, i.route_target, i.manual_readable_only,
		       i.logical_open_count, i.last_request_id, i.operation_id, i.reply_intent_id,
		       i.used_reserved_headroom, i.needs_trust_refresh,
		       i.created_at_sec, i.expires_at_sec, i.effective_expires_at_sec,
		       i.admitted_at_sec, i.opened_at_sec, i.decided_at_sec,
		       COALESCE(r.expires_at_sec, 0)
		FROM inbox_items i
		LEFT JOIN local_review_copies r ON r.envelope_id = i.envelope_id
		WHERE i.envelope_id = ?
	`, envelopeID).Scan(
		&item.EnvelopeID, &item.EnvelopeDigest, &item.FileSHA256, &item.ByteLength,
		&item.SenderID, &item.SenderFingerprint, &sGen,
		&item.RecipientID, &item.RecipientFingerprint, &rGen,
		&spoolRel,
		&item.State, &item.Revision, &item.Profile, &item.RouteTarget, &manualOnly,
		&item.LogicalOpenCount, &item.LastRequestID, &item.OperationID, &item.ReplyIntentID,
		&usedRes, &needsRefresh,
		&createdSec, &expSec, &effExpSec, &admittedSec, &openedSec, &decidedSec,
		&revExpSec,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return InboxItem{}, "", ErrNotFound
	}
	if err != nil {
		return InboxItem{}, "", err
	}
	if sGen > 0 {
		item.SenderKeyGen = uint64(sGen)
	}
	if rGen > 0 {
		item.RecipientKeyGen = uint64(rGen)
	}
	item.ManualReadableOnly = manualOnly != 0
	item.UsedReservedHeadroom = usedRes != 0
	item.NeedsTrustRefresh = needsRefresh != 0
	item.CreatedAt = timeFromUnixOrZero(createdSec)
	item.ExpiresAt = timeFromUnixOrZero(expSec)
	item.EffectiveExpiresAt = timeFromUnixOrZero(effExpSec)
	item.AdmittedAt = timeFromUnixOrZero(admittedSec)
	item.OpenedAt = timeFromUnixOrZero(openedSec)
	item.DecidedAt = timeFromUnixOrZero(decidedSec)
	if revExpSec > nowSec {
		item.HasActiveReviewCopy = true
		item.ReviewCopyExpiresAt = time.Unix(revExpSec, 0).UTC()
	}
	return item, spoolRel, nil
}

func getContinuationDB(ctx context.Context, db *sql.DB, operationID string) (ContinuationOperation, error) {
	row := db.QueryRowContext(ctx, `
		SELECT operation_id, inbox_envelope_id, logical_request_key,
		       workflow_kind, input_digests_hash, policy_revision,
		       continuation_target, state, external_ledger_ref,
		       created_at_sec, updated_at_sec, expires_at_sec
		FROM continuation_operations WHERE operation_id = ?
	`, operationID)
	return scanContinuation(row)
}

func getContinuationTx(ctx context.Context, tx *sql.Tx, operationID string) (ContinuationOperation, error) {
	row := tx.QueryRowContext(ctx, `
		SELECT operation_id, inbox_envelope_id, logical_request_key,
		       workflow_kind, input_digests_hash, policy_revision,
		       continuation_target, state, external_ledger_ref,
		       created_at_sec, updated_at_sec, expires_at_sec
		FROM continuation_operations WHERE operation_id = ?
	`, operationID)
	return scanContinuation(row)
}

func scanContinuation(row interface{ Scan(...any) error }) (ContinuationOperation, error) {
	var op ContinuationOperation
	var createdSec, updatedSec, expSec int64
	if err := row.Scan(
		&op.OperationID, &op.InboxEnvelopeID, &op.LogicalRequestKey,
		&op.WorkflowKind, &op.InputDigestsHash, &op.PolicyRevision,
		&op.ContinuationTarget, &op.State, &op.ExternalLedgerRef,
		&createdSec, &updatedSec, &expSec,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ContinuationOperation{}, ErrNotFound
		}
		return ContinuationOperation{}, err
	}
	op.CreatedAt = timeFromUnixOrZero(createdSec)
	op.UpdatedAt = timeFromUnixOrZero(updatedSec)
	op.ExpiresAt = timeFromUnixOrZero(expSec)
	return op, nil
}

func getReplyIntentTx(ctx context.Context, tx *sql.Tx, intentID string) (ReplyIntent, error) {
	var ri ReplyIntent
	var expSec, createdSec int64
	err := tx.QueryRowContext(ctx, `
		SELECT intent_id, inbox_envelope_id, target_contact_id, route_id,
		       decision, revision, original_envelope_digest,
		       evidence_digest, proposal_digest, expires_at_sec,
		       outbox_id, state, created_at_sec
		FROM reply_intents WHERE intent_id = ?
	`, intentID).Scan(
		&ri.IntentID, &ri.InboxEnvelopeID, &ri.TargetContactID, &ri.RouteID,
		&ri.Decision, &ri.Revision, &ri.OriginalEnvelopeDigest,
		&ri.EvidenceDigest, &ri.ProposalDigest, &expSec,
		&ri.OutboxID, &ri.State, &createdSec,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return ReplyIntent{}, ErrNotFound
	}
	if err != nil {
		return ReplyIntent{}, err
	}
	ri.ExpiresAt = timeFromUnixOrZero(expSec)
	ri.CreatedAt = timeFromUnixOrZero(createdSec)
	return ri, nil
}

// reviewCopyExpiry bounds the short review window by the invitation's effective expiry.
func (s *Service) reviewCopyExpiry(ttl time.Duration, now, effectiveExpiry time.Time) time.Time {
	if ttl <= 0 {
		ttl = s.reviewCopyTTL
	}
	if exp := now.Add(ttl); exp.Before(effectiveExpiry) {
		return exp
	}
	return effectiveExpiry
}

// setReviewCopyExpiryTx changes a live review copy's expiry. An expired copy is
// never revived, whether or not the reconciler has already deleted its row.
func setReviewCopyExpiryTx(ctx context.Context, tx *sql.Tx, envelopeID string, expiry time.Time, nowSec int64) error {
	res, err := tx.ExecContext(ctx, `
		UPDATE local_review_copies SET expires_at_sec = ?
		WHERE envelope_id = ? AND expires_at_sec > ?
	`, expiry.Unix(), envelopeID, nowSec)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrReviewCopyExpired
	}
	return nil
}
