// Package buildbroker implements Blueprint Phase 0B: a zero-internal-dependency
// single-flight build and test broker with host-wide CPU concurrency gating,
// fail-closed command/flag/env validation, and Ed25519-signed ExecutionReceipt
// caching (in-memory LRU + optional SQLite WAL persistence).
package buildbroker

import (
	"bytes"
	"container/list"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const (
	// ExecutionReceiptDomain is the domain-separation prefix for Ed25519 signatures.
	ExecutionReceiptDomain = "nexum/exec-receipt/v1\x00"

	// MaxStdoutTailBytes bounds ExecutionReceipt.StdoutTail to 64 KiB.
	MaxStdoutTailBytes = 64 * 1024

	// DefaultCacheTTL is the default bounded retention window for cached receipts.
	DefaultCacheTTL = time.Hour

	// DefaultCacheMaxRows is the default LRU capacity for memory and SQLite caches.
	DefaultCacheMaxRows = 4096

	receiptTimeLayout  = "2006-01-02T15:04:05.000000000Z"
	receiptSQLiteTTL   = 10 * time.Second
	receiptSQLiteCache = -2000

	receiptSQLSchema = `
CREATE TABLE IF NOT EXISTS build_receipts (
	cache_key     TEXT PRIMARY KEY,
	tree_sha256   TEXT NOT NULL,
	exit_code     INTEGER NOT NULL,
	receipt_json  BLOB NOT NULL,
	created_at_ns INTEGER NOT NULL,
	expires_at_ns INTEGER NOT NULL,
	last_used_ns  INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_build_receipts_last_used ON build_receipts(last_used_ns ASC);
CREATE INDEX IF NOT EXISTS idx_build_receipts_expires ON build_receipts(expires_at_ns ASC);`

	upsertReceiptSQL = `
INSERT INTO build_receipts(cache_key, tree_sha256, exit_code, receipt_json, created_at_ns, expires_at_ns, last_used_ns)
VALUES(?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(cache_key) DO UPDATE SET
	tree_sha256=excluded.tree_sha256,
	exit_code=excluded.exit_code,
	receipt_json=excluded.receipt_json,
	created_at_ns=excluded.created_at_ns,
	expires_at_ns=excluded.expires_at_ns,
	last_used_ns=excluded.last_used_ns`
)

var (
	// ErrInvalidReceipt indicates missing, malformed, or out-of-bounds receipt fields.
	ErrInvalidReceipt = errors.New("buildbroker: invalid execution receipt")
	// ErrInvalidSignature indicates Ed25519 signature verification failed.
	ErrInvalidSignature = errors.New("buildbroker: invalid Ed25519 receipt signature")
	// ErrInvalidKey indicates an invalid Ed25519 public or private key.
	ErrInvalidKey = errors.New("buildbroker: invalid Ed25519 key")
	// ErrNoSQLiteDriver indicates no SQLite database/sql driver is registered.
	ErrNoSQLiteDriver = errors.New("buildbroker: no SQLite database/sql driver registered")
)

// ProvenanceIdentity identifies the operator, host, and isolation domain
// attached to Tier-1 Speculum provenance attestations.
type ProvenanceIdentity struct {
	OperatorID      string `json:"operator_id,omitempty"`
	HostID          string `json:"host_id,omitempty"`
	IsolationDomain string `json:"isolation_domain,omitempty"`
}

// AttestationRef carries an optional Tier-1 Speculum attestation envelope and
// verification metadata attached to a BuildBroker run without introducing any
// internal or third-party imports into internal/buildbroker.
type AttestationRef struct {
	EnvelopeJSON  json.RawMessage `json:"envelope_json,omitempty"`
	Digest        string          `json:"digest,omitempty"`
	Verdict       string          `json:"verdict,omitempty"` // "attested" | "unverifiable" | "error"
	PublicKeyJSON json.RawMessage `json:"public_key_json,omitempty"`
	SignerID      string          `json:"signer_id,omitempty"`
	Reason        string          `json:"reason,omitempty"`
}

// Clone returns a deep copy of a.
func (a *AttestationRef) Clone() *AttestationRef {
	if a == nil {
		return nil
	}
	cp := *a
	if a.EnvelopeJSON != nil {
		cp.EnvelopeJSON = append(json.RawMessage(nil), a.EnvelopeJSON...)
	}
	if a.PublicKeyJSON != nil {
		cp.PublicKeyJSON = append(json.RawMessage(nil), a.PublicKeyJSON...)
	}
	return &cp
}

// ExecutionReceipt is the Ed25519-signed attestation of a brokered command run.
type ExecutionReceipt struct {
	Domain               string         `json:"domain"`
	RunnerID             string         `json:"runner_id"`
	WorkspaceKey         string         `json:"workspace_key"`
	BaseCommitSHA        string         `json:"base_commit_sha"`
	TreeSHA256           string         `json:"tree_sha256"`
	PkgClosureHash       string         `json:"pkg_closure_hash,omitempty"`
	CacheKey             string         `json:"cache_key,omitempty"`
	RunClass             RunClass       `json:"run_class,omitempty"`
	RepetitionID         string         `json:"repetition_id,omitempty"`
	Scope                string         `json:"scope,omitempty"`
	InputManifestSHA256  string         `json:"input_manifest_sha256,omitempty"`
	InputManifest        *InputManifest `json:"input_manifest,omitempty"`
	InputBundleSHA256    string         `json:"input_bundle_sha256,omitempty"`
	OutputArtifactSHA256 string         `json:"output_artifact_sha256,omitempty"`
	CommandArgv          []string       `json:"command_argv"`
	ExitCode             int            `json:"exit_code"`
	StdoutSHA256         string         `json:"stdout_sha256"`
	StdoutTail           string         `json:"stdout_tail"`
	StdoutBytes          int64          `json:"stdout_bytes,omitempty"`
	StdoutTruncated      bool           `json:"stdout_truncated,omitempty"`
	DurationMs           int64          `json:"duration_ms"`
	TimestampUTC         time.Time      `json:"timestamp_utc"`
	Signature            []byte         `json:"signature"`
}

type receiptSigningPayload struct {
	Domain               string         `json:"domain"`
	RunnerID             string         `json:"runner_id"`
	WorkspaceKey         string         `json:"workspace_key"`
	BaseCommitSHA        string         `json:"base_commit_sha"`
	TreeSHA256           string         `json:"tree_sha256"`
	PkgClosureHash       string         `json:"pkg_closure_hash,omitempty"`
	CacheKey             string         `json:"cache_key,omitempty"`
	RunClass             RunClass       `json:"run_class,omitempty"`
	RepetitionID         string         `json:"repetition_id,omitempty"`
	Scope                string         `json:"scope,omitempty"`
	InputManifestSHA256  string         `json:"input_manifest_sha256,omitempty"`
	InputManifest        *InputManifest `json:"input_manifest,omitempty"`
	InputBundleSHA256    string         `json:"input_bundle_sha256,omitempty"`
	OutputArtifactSHA256 string         `json:"output_artifact_sha256,omitempty"`
	CommandArgv          []string       `json:"command_argv"`
	ExitCode             int            `json:"exit_code"`
	StdoutSHA256         string         `json:"stdout_sha256"`
	StdoutTail           string         `json:"stdout_tail"`
	StdoutBytes          int64          `json:"stdout_bytes,omitempty"`
	StdoutTruncated      bool           `json:"stdout_truncated,omitempty"`
	DurationMs           int64          `json:"duration_ms"`
	TimestampUTC         string         `json:"timestamp_utc"`
}

// Clone returns a deep copy of r with isolated CommandArgv, InputManifest, and Signature slices.
func (r ExecutionReceipt) Clone() ExecutionReceipt {
	out := r
	if r.CommandArgv != nil {
		out.CommandArgv = append([]string(nil), r.CommandArgv...)
	}
	if r.InputManifest != nil {
		out.InputManifest = r.InputManifest.Clone()
	}
	if r.Signature != nil {
		out.Signature = append([]byte(nil), r.Signature...)
	}
	if !out.TimestampUTC.IsZero() {
		out.TimestampUTC = out.TimestampUTC.UTC()
	}
	return out
}

// ValidateFields validates structural invariants on r (excluding signature check).
func (r ExecutionReceipt) ValidateFields() error {
	if r.Domain != ExecutionReceiptDomain {
		return fmt.Errorf("%w: unexpected domain %q", ErrInvalidReceipt, r.Domain)
	}
	if strings.TrimSpace(r.RunnerID) == "" {
		return fmt.Errorf("%w: runner_id is required", ErrInvalidReceipt)
	}
	if strings.TrimSpace(r.WorkspaceKey) == "" {
		return fmt.Errorf("%w: workspace_key is required", ErrInvalidReceipt)
	}
	if strings.TrimSpace(r.TreeSHA256) == "" {
		return fmt.Errorf("%w: tree_sha256 is required", ErrInvalidReceipt)
	}
	if r.InputManifestSHA256 != "" {
		if err := validateSHA256("input_manifest_sha256", r.InputManifestSHA256); err != nil {
			return err
		}
	}
	if r.InputManifest != nil {
		if r.InputManifest.SchemaVersion != InputManifestSchemaVersion {
			return fmt.Errorf("%w: unexpected input_manifest schema_version %q", ErrInvalidReceipt, r.InputManifest.SchemaVersion)
		}
		if r.InputManifestSHA256 != "" && r.InputManifest.Digest() != r.InputManifestSHA256 {
			return fmt.Errorf("%w: input_manifest digest mismatch", ErrInvalidReceipt)
		}
	}
	if r.InputBundleSHA256 != "" {
		if err := validateSHA256("input_bundle_sha256", r.InputBundleSHA256); err != nil {
			return err
		}
	}
	if r.OutputArtifactSHA256 != "" {
		if err := validateSHA256("output_artifact_sha256", r.OutputArtifactSHA256); err != nil {
			return err
		}
	}
	if len(r.CommandArgv) == 0 {
		return fmt.Errorf("%w: command_argv is required", ErrInvalidReceipt)
	}
	for i, arg := range r.CommandArgv {
		if arg == "" && i == 0 {
			return fmt.Errorf("%w: executable in command_argv[0] is empty", ErrInvalidReceipt)
		}
		if strings.IndexByte(arg, 0) >= 0 {
			return fmt.Errorf("%w: NUL byte in command_argv[%d]", ErrInvalidReceipt, i)
		}
	}
	if strings.TrimSpace(r.StdoutSHA256) == "" {
		return fmt.Errorf("%w: stdout_sha256 is required", ErrInvalidReceipt)
	}
	if len(r.StdoutTail) > MaxStdoutTailBytes {
		return fmt.Errorf("%w: stdout_tail exceeds %d bytes (%d)", ErrInvalidReceipt, MaxStdoutTailBytes, len(r.StdoutTail))
	}
	if !utf8.ValidString(r.StdoutTail) {
		return fmt.Errorf("%w: stdout_tail must be valid UTF-8", ErrInvalidReceipt)
	}
	if r.StdoutBytes < 0 {
		return fmt.Errorf("%w: negative stdout_bytes %d", ErrInvalidReceipt, r.StdoutBytes)
	}
	if r.DurationMs < 0 {
		return fmt.Errorf("%w: negative duration_ms %d", ErrInvalidReceipt, r.DurationMs)
	}
	if r.TimestampUTC.IsZero() {
		return fmt.Errorf("%w: timestamp_utc is required", ErrInvalidReceipt)
	}
	return nil
}

// CanonicalSigningBytes returns the domain-separated deterministic payload signed by Ed25519.
func (r ExecutionReceipt) CanonicalSigningBytes() ([]byte, error) {
	payload := receiptSigningPayload{
		Domain:               r.Domain,
		RunnerID:             r.RunnerID,
		WorkspaceKey:         r.WorkspaceKey,
		BaseCommitSHA:        r.BaseCommitSHA,
		TreeSHA256:           r.TreeSHA256,
		PkgClosureHash:       r.PkgClosureHash,
		CacheKey:             r.CacheKey,
		RunClass:             r.RunClass,
		RepetitionID:         r.RepetitionID,
		Scope:                r.Scope,
		InputManifestSHA256:  r.InputManifestSHA256,
		InputManifest:        r.InputManifest,
		InputBundleSHA256:    r.InputBundleSHA256,
		OutputArtifactSHA256: r.OutputArtifactSHA256,
		CommandArgv:          r.CommandArgv,
		ExitCode:             r.ExitCode,
		StdoutSHA256:         r.StdoutSHA256,
		StdoutTail:           r.StdoutTail,
		StdoutBytes:          r.StdoutBytes,
		StdoutTruncated:      r.StdoutTruncated,
		DurationMs:           r.DurationMs,
		TimestampUTC:         r.TimestampUTC.UTC().Format(receiptTimeLayout),
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("buildbroker: marshal canonical receipt: %w", err)
	}
	out := make([]byte, 0, len(ExecutionReceiptDomain)+len(raw))
	out = append(out, ExecutionReceiptDomain...)
	out = append(out, raw...)
	return out, nil
}

// SignExecutionReceipt validates, normalizes, and signs r with priv using Ed25519.
func SignExecutionReceipt(priv ed25519.PrivateKey, r ExecutionReceipt) (ExecutionReceipt, error) {
	if len(priv) != ed25519.PrivateKeySize {
		return ExecutionReceipt{}, fmt.Errorf("%w: expected %d-byte private key, got %d", ErrInvalidKey, ed25519.PrivateKeySize, len(priv))
	}
	out := r.Clone()
	if out.Domain == "" {
		out.Domain = ExecutionReceiptDomain
	}
	if out.TimestampUTC.IsZero() {
		out.TimestampUTC = time.Now().UTC()
	} else {
		out.TimestampUTC = out.TimestampUTC.UTC()
	}
	if err := out.ValidateFields(); err != nil {
		return ExecutionReceipt{}, err
	}
	msg, err := out.CanonicalSigningBytes()
	if err != nil {
		return ExecutionReceipt{}, err
	}
	out.Signature = ed25519.Sign(priv, msg)
	return out, nil
}

// VerifyExecutionReceipt verifies all receipt invariants and its Ed25519 signature offline.
func VerifyExecutionReceipt(receipt ExecutionReceipt, pubKey ed25519.PublicKey) error {
	if len(pubKey) != ed25519.PublicKeySize {
		return fmt.Errorf("%w: expected %d-byte public key, got %d", ErrInvalidKey, ed25519.PublicKeySize, len(pubKey))
	}
	if err := receipt.ValidateFields(); err != nil {
		return err
	}
	if len(receipt.Signature) != ed25519.SignatureSize {
		return fmt.Errorf("%w: expected %d-byte signature, got %d", ErrInvalidSignature, ed25519.SignatureSize, len(receipt.Signature))
	}
	msg, err := receipt.CanonicalSigningBytes()
	if err != nil {
		return err
	}
	if !ed25519.Verify(pubKey, msg, receipt.Signature) {
		return ErrInvalidSignature
	}
	return nil
}

// GenerateSigningKeyPair generates a fresh Ed25519 keypair.
func GenerateSigningKeyPair() (ed25519.PrivateKey, ed25519.PublicKey, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, nil, fmt.Errorf("buildbroker: generate Ed25519 keypair: %w", err)
	}
	return priv, pub, nil
}

// LoadOrCreateSigningKey loads an Ed25519 seed/key from path (hex or raw seed/priv)
// or atomically creates and persists a new 0600 key seed if path does not exist.
func LoadOrCreateSigningKey(path string) (ed25519.PrivateKey, ed25519.PublicKey, error) {
	clean := filepath.Clean(strings.TrimSpace(path))
	if clean == "" || clean == "." {
		return nil, nil, fmt.Errorf("%w: signing key path is required", ErrInvalidKey)
	}
	if raw, err := os.ReadFile(clean); err == nil {
		trimmed := strings.TrimSpace(string(raw))
		if seed, decErr := hex.DecodeString(trimmed); decErr == nil && len(seed) == ed25519.SeedSize {
			priv := ed25519.NewKeyFromSeed(seed)
			return priv, priv.Public().(ed25519.PublicKey), nil
		}
		if len(raw) == ed25519.PrivateKeySize {
			priv := append(ed25519.PrivateKey(nil), raw...)
			return priv, priv.Public().(ed25519.PublicKey), nil
		}
		if len(raw) == ed25519.SeedSize {
			priv := ed25519.NewKeyFromSeed(raw)
			return priv, priv.Public().(ed25519.PublicKey), nil
		}
		return nil, nil, fmt.Errorf("%w: unrecognized key format in %s", ErrInvalidKey, clean)
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, nil, fmt.Errorf("buildbroker: read signing key %s: %w", clean, err)
	}

	if err := os.MkdirAll(filepath.Dir(clean), 0o700); err != nil {
		return nil, nil, fmt.Errorf("buildbroker: mkdir signing key dir: %w", err)
	}
	priv, pub, err := GenerateSigningKeyPair()
	if err != nil {
		return nil, nil, err
	}
	tmp, err := os.CreateTemp(filepath.Dir(clean), ".broker-key-*")
	if err != nil {
		return nil, nil, fmt.Errorf("buildbroker: create temp signing key: %w", err)
	}
	tmpName := tmp.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return nil, nil, err
	}
	if _, err := tmp.WriteString(hex.EncodeToString(priv.Seed()) + "\n"); err != nil {
		_ = tmp.Close()
		return nil, nil, err
	}
	if err := tmp.Close(); err != nil {
		return nil, nil, err
	}
	if err := os.Rename(tmpName, clean); err != nil {
		return nil, nil, err
	}
	cleanupTmp = false
	return priv, pub, nil
}

func validateSHA256(field, val string) error {
	if len(val) != 2*sha256.Size {
		return fmt.Errorf("%w: %s must be %d lowercase hex characters (got %d)", ErrInvalidReceipt, field, 2*sha256.Size, len(val))
	}
	for i := 0; i < len(val); i++ {
		c := val[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return fmt.Errorf("%w: %s must be lowercase hex", ErrInvalidReceipt, field)
		}
	}
	return nil
}

func publicKeyFingerprint(pub ed25519.PublicKey) string {
	if len(pub) == 0 {
		return ""
	}
	sum := sha256.Sum256(pub)
	return hex.EncodeToString(sum[:8])
}

// CacheConfig configures ReceiptCache retention, LRU bounds, and optional SQLite WAL storage.
type CacheConfig struct {
	DBPath     string
	MaxEntries int
	TTL        time.Duration
	VerifyKey  ed25519.PublicKey
	NowFn      func() time.Time
}

// CacheStats reports cache activity counters and current occupancy.
type CacheStats struct {
	Entries   int   `json:"entries"`
	Hits      int64 `json:"hits"`
	Misses    int64 `json:"misses"`
	Writes    int64 `json:"writes"`
	Evictions int64 `json:"evictions"`
	SQLite    bool  `json:"sqlite"`
}

type memoryCacheEntry struct {
	key       string
	receipt   ExecutionReceipt
	createdAt time.Time
	expiresAt time.Time
	lastUsed  time.Time
}

// ReceiptCache provides bounded TTL + LRU caching for signed ExecutionReceipts,
// backed by an in-memory LRU and an optional SQLite WAL persistent store.
type ReceiptCache struct {
	mu         sync.Mutex
	maxEntries int
	ttl        time.Duration
	verifyKey  ed25519.PublicKey
	nowFn      func() time.Time

	entries map[string]*list.Element
	lru     *list.List // front = MRU, back = LRU

	dbPath string
	driver string
	db     *sql.DB
	closed bool

	hits      int64
	misses    int64
	writes    int64
	evictions int64
}

// NewReceiptCache constructs an in-memory LRU ReceiptCache and optionally opens a
// SQLite WAL persistent cache when cfg.DBPath is non-empty.
func NewReceiptCache(cfg CacheConfig) (*ReceiptCache, error) {
	maxEntries := cfg.MaxEntries
	if maxEntries <= 0 {
		maxEntries = DefaultCacheMaxRows
	}
	ttl := cfg.TTL
	if ttl <= 0 {
		ttl = DefaultCacheTTL
	}
	if len(cfg.VerifyKey) > 0 && len(cfg.VerifyKey) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("%w: verify key must be %d bytes", ErrInvalidKey, ed25519.PublicKeySize)
	}
	nowFn := cfg.NowFn
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}

	c := &ReceiptCache{
		maxEntries: maxEntries,
		ttl:        ttl,
		verifyKey:  bytes.Clone(cfg.VerifyKey),
		nowFn:      nowFn,
		entries:    make(map[string]*list.Element),
		lru:        list.New(),
		dbPath:     strings.TrimSpace(cfg.DBPath),
	}
	if c.dbPath != "" {
		driver, db, err := openReceiptSQLiteWAL(c.dbPath)
		if err != nil {
			return nil, err
		}
		c.driver = driver
		c.db = db
	}
	return c, nil
}

func detectSQLiteDriver() string {
	registered := sql.Drivers()
	for _, cand := range []string{"sqlite", "sqlite3", "sqlite_wal"} {
		if slices.Contains(registered, cand) {
			return cand
		}
	}
	return ""
}

func receiptSQLiteURI(dbPath, rawQuery string) (string, error) {
	absPath, err := filepath.Abs(dbPath)
	if err != nil {
		return "", fmt.Errorf("buildbroker: abs sqlite path %q: %w", dbPath, err)
	}
	slash := filepath.ToSlash(absPath)
	if !strings.HasPrefix(slash, "/") {
		slash = "/" + slash
	}
	return (&url.URL{Scheme: "file", Path: slash, RawQuery: rawQuery}).String(), nil
}

func openReceiptSQLiteWAL(dbPath string) (string, *sql.DB, error) {
	driver := detectSQLiteDriver()
	if driver == "" {
		return "", nil, ErrNoSQLiteDriver
	}
	dsn := dbPath
	isMem := strings.EqualFold(dbPath, ":memory:")
	if !isMem {
		if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
			return "", nil, fmt.Errorf("buildbroker: mkdir sqlite cache dir: %w", err)
		}
		if driver == "sqlite" {
			var err error
			dsn, err = receiptSQLiteURI(dbPath, fmt.Sprintf("_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)&_pragma=temp_store(MEMORY)&_pragma=cache_size(%d)", receiptSQLiteCache))
			if err != nil {
				return "", nil, err
			}
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), receiptSQLiteTTL)
	defer cancel()

	db, err := sql.Open(driver, dsn)
	if err != nil {
		return "", nil, fmt.Errorf("buildbroker: open sqlite cache: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return "", nil, fmt.Errorf("buildbroker: ping sqlite cache: %w", err)
	}
	if driver != "sqlite" || isMem {
		for _, pragma := range []string{
			"PRAGMA journal_mode=WAL",
			"PRAGMA synchronous=NORMAL",
			"PRAGMA busy_timeout=5000",
			"PRAGMA temp_store=MEMORY",
		} {
			if _, err := db.ExecContext(ctx, pragma); err != nil {
				_ = db.Close()
				return "", nil, fmt.Errorf("buildbroker: %s: %w", pragma, err)
			}
		}
	}
	if err := retrySQLiteBusy(ctx, func() error {
		_, execErr := db.ExecContext(ctx, receiptSQLSchema)
		return execErr
	}); err != nil {
		_ = db.Close()
		return "", nil, fmt.Errorf("buildbroker: init sqlite receipt schema: %w", err)
	}
	if !isMem {
		_ = os.Chmod(dbPath, 0o600)
	}
	return driver, db, nil
}

func isSQLiteBusyErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "sqlite_busy") || strings.Contains(msg, "database is locked") || strings.Contains(msg, "database table is locked")
}

func retrySQLiteBusy(ctx context.Context, fn func() error) error {
	var err error
	backoff := 2 * time.Millisecond
	for attempt := 0; attempt < 8; attempt++ {
		if err = fn(); err == nil || !isSQLiteBusyErr(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 32*time.Millisecond)
	}
	return err
}

func (c *ReceiptCache) nowUTC() time.Time {
	if c != nil && c.nowFn != nil {
		return c.nowFn().UTC()
	}
	return time.Now().UTC()
}

// Get retrieves a non-expired, verified ExecutionReceipt by cacheKey.
func (c *ReceiptCache) Get(ctx context.Context, cacheKey string) (ExecutionReceipt, bool, error) {
	if c == nil || strings.TrimSpace(cacheKey) == "" {
		return ExecutionReceipt{}, false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ExecutionReceipt{}, false, nil
	}

	now := c.nowUTC()
	nowNS := now.UnixNano()

	if elem, ok := c.entries[cacheKey]; ok {
		ent := elem.Value.(*memoryCacheEntry)
		if !now.Before(ent.expiresAt) {
			c.removeMemElementLocked(elem)
			c.evictions++
			if c.db != nil {
				_ = c.deleteSQLiteLocked(ctx, cacheKey)
			}
		} else {
			if err := c.verifyReceiptLocked(ent.receipt); err != nil {
				c.removeMemElementLocked(elem)
				c.misses++
				return ExecutionReceipt{}, false, err
			}
			ent.lastUsed = now
			c.lru.MoveToFront(elem)
			if c.db != nil {
				_ = retrySQLiteBusy(ctx, func() error {
					_, uErr := c.db.ExecContext(ctx, `UPDATE build_receipts SET last_used_ns = ? WHERE cache_key = ?`, nowNS, cacheKey)
					return uErr
				})
			}
			c.hits++
			return ent.receipt.Clone(), true, nil
		}
	}

	if c.db == nil {
		c.misses++
		return ExecutionReceipt{}, false, nil
	}

	var (
		rawJSON     []byte
		createdAtNS int64
		expiresAtNS int64
	)
	err := retrySQLiteBusy(ctx, func() error {
		return c.db.QueryRowContext(
			ctx,
			`SELECT receipt_json, created_at_ns, expires_at_ns FROM build_receipts WHERE cache_key = ?`,
			cacheKey,
		).Scan(&rawJSON, &createdAtNS, &expiresAtNS)
	})
	if errors.Is(err, sql.ErrNoRows) {
		c.misses++
		return ExecutionReceipt{}, false, nil
	}
	if err != nil {
		c.misses++
		return ExecutionReceipt{}, false, fmt.Errorf("buildbroker: query sqlite receipt cache: %w", err)
	}

	if nowNS >= expiresAtNS {
		_ = c.deleteSQLiteLocked(ctx, cacheKey)
		c.evictions++
		c.misses++
		return ExecutionReceipt{}, false, nil
	}

	var receipt ExecutionReceipt
	if err := json.Unmarshal(rawJSON, &receipt); err != nil {
		_ = c.deleteSQLiteLocked(ctx, cacheKey)
		c.misses++
		return ExecutionReceipt{}, false, fmt.Errorf("%w: corrupt cached json: %v", ErrInvalidReceipt, err)
	}
	if err := c.verifyReceiptLocked(receipt); err != nil {
		_ = c.deleteSQLiteLocked(ctx, cacheKey)
		c.misses++
		return ExecutionReceipt{}, false, err
	}

	_ = retrySQLiteBusy(ctx, func() error {
		_, uErr := c.db.ExecContext(ctx, `UPDATE build_receipts SET last_used_ns = ? WHERE cache_key = ?`, nowNS, cacheKey)
		return uErr
	})
	c.upsertMemLocked(cacheKey, receipt, time.Unix(0, createdAtNS).UTC(), time.Unix(0, expiresAtNS).UTC(), now)
	c.hits++
	return receipt.Clone(), true, nil
}

// Put validates/verifies receipt and inserts it into both in-memory LRU and SQLite WAL (if enabled).
func (c *ReceiptCache) Put(ctx context.Context, cacheKey string, receipt ExecutionReceipt) error {
	if c == nil {
		return nil
	}
	if strings.TrimSpace(cacheKey) == "" {
		return fmt.Errorf("%w: cache_key is required", ErrInvalidReceipt)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return errors.New("buildbroker: receipt cache is closed")
	}
	if err := c.verifyReceiptLocked(receipt); err != nil {
		return err
	}

	now := c.nowUTC()
	expiresAt := now.Add(c.ttl)
	stored := receipt.Clone()
	keyMatchesLegacy := stored.CacheKey == "" || stored.CacheKey == cacheKey
	keyMatchesManifest := stored.InputManifest != nil && cacheKey == ComputeScopedManifestKey(stored.InputManifest)
	if !keyMatchesLegacy && !keyMatchesManifest {
		return fmt.Errorf("%w: receipt cache_key %q does not match key %q", ErrInvalidReceipt, stored.CacheKey, cacheKey)
	}

	if c.db != nil {
		rawJSON, err := json.Marshal(stored)
		if err != nil {
			return fmt.Errorf("buildbroker: marshal cached receipt: %w", err)
		}
		nowNS := now.UnixNano()
		expNS := expiresAt.UnixNano()
		if err := retrySQLiteBusy(ctx, func() error {
			tx, txErr := c.db.BeginTx(ctx, nil)
			if txErr != nil {
				return txErr
			}
			defer func() {
				if tx != nil {
					_ = tx.Rollback()
				}
			}()
			if _, eErr := tx.ExecContext(ctx, upsertReceiptSQL, cacheKey, stored.TreeSHA256, stored.ExitCode, rawJSON, nowNS, expNS, nowNS); eErr != nil {
				return eErr
			}
			if _, eErr := tx.ExecContext(ctx, `DELETE FROM build_receipts WHERE expires_at_ns <= ?`, nowNS); eErr != nil {
				return eErr
			}
			if _, eErr := tx.ExecContext(
				ctx,
				`DELETE FROM build_receipts WHERE cache_key IN (SELECT cache_key FROM build_receipts ORDER BY last_used_ns DESC, rowid DESC LIMIT -1 OFFSET ?)`,
				c.maxEntries,
			); eErr != nil {
				return eErr
			}
			if cErr := tx.Commit(); cErr != nil {
				return cErr
			}
			tx = nil
			return nil
		}); err != nil {
			return fmt.Errorf("buildbroker: persist sqlite receipt cache: %w", err)
		}
	}

	c.upsertMemLocked(cacheKey, stored, now, expiresAt, now)
	c.writes++
	return nil
}

// Delete removes cacheKey from both in-memory and SQLite caches.
func (c *ReceiptCache) Delete(ctx context.Context, cacheKey string) error {
	if c == nil || strings.TrimSpace(cacheKey) == "" {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.entries[cacheKey]; ok {
		c.removeMemElementLocked(elem)
	}
	if c.db != nil && !c.closed {
		return c.deleteSQLiteLocked(ctx, cacheKey)
	}
	return nil
}

// PruneExpired removes all entries whose TTL has elapsed from memory and SQLite.
func (c *ReceiptCache) PruneExpired(ctx context.Context) (int, error) {
	if c == nil {
		return 0, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return 0, nil
	}
	now := c.nowUTC()
	pruned := c.pruneMemExpiredLocked(now)
	if c.db != nil {
		var sqlPruned int64
		if err := retrySQLiteBusy(ctx, func() error {
			res, err := c.db.ExecContext(ctx, `DELETE FROM build_receipts WHERE expires_at_ns <= ?`, now.UnixNano())
			if err != nil {
				return err
			}
			sqlPruned, _ = res.RowsAffected()
			return nil
		}); err != nil {
			return pruned, err
		}
		if int(sqlPruned) > pruned {
			pruned = int(sqlPruned)
		}
	}
	c.evictions += int64(pruned)
	return pruned, nil
}

// Stats returns cache counters and current live entry count.
func (c *ReceiptCache) Stats() CacheStats {
	if c == nil {
		return CacheStats{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	count := c.lru.Len()
	if c.db != nil && !c.closed {
		var dbCount int
		if err := c.db.QueryRow(`SELECT COUNT(*) FROM build_receipts WHERE expires_at_ns > ?`, c.nowUTC().UnixNano()).Scan(&dbCount); err == nil && dbCount > count {
			count = dbCount
		}
	}
	return CacheStats{
		Entries:   count,
		Hits:      c.hits,
		Misses:    c.misses,
		Writes:    c.writes,
		Evictions: c.evictions,
		SQLite:    c.db != nil,
	}
}

// JournalMode returns the active SQLite journal mode (e.g. "wal") when SQLite is enabled.
func (c *ReceiptCache) JournalMode(ctx context.Context) (string, error) {
	if c == nil || c.db == nil {
		return "", nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return "", errors.New("buildbroker: receipt cache is closed")
	}
	var mode string
	if err := c.db.QueryRowContext(ctx, `PRAGMA journal_mode`).Scan(&mode); err != nil {
		return "", err
	}
	return strings.ToLower(strings.TrimSpace(mode)), nil
}

// Close closes the underlying SQLite connection (if open).
func (c *ReceiptCache) Close() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	if c.db != nil {
		err := c.db.Close()
		c.db = nil
		return err
	}
	return nil
}

func (c *ReceiptCache) verifyReceiptLocked(r ExecutionReceipt) error {
	if len(c.verifyKey) == ed25519.PublicKeySize {
		return VerifyExecutionReceipt(r, c.verifyKey)
	}
	return r.ValidateFields()
}

func (c *ReceiptCache) upsertMemLocked(key string, r ExecutionReceipt, createdAt, expiresAt, lastUsed time.Time) {
	c.evictions += int64(c.pruneMemExpiredLocked(lastUsed))
	if elem, ok := c.entries[key]; ok {
		ent := elem.Value.(*memoryCacheEntry)
		ent.receipt = r.Clone()
		ent.createdAt = createdAt
		ent.expiresAt = expiresAt
		ent.lastUsed = lastUsed
		c.lru.MoveToFront(elem)
		return
	}
	ent := &memoryCacheEntry{
		key:       key,
		receipt:   r.Clone(),
		createdAt: createdAt,
		expiresAt: expiresAt,
		lastUsed:  lastUsed,
	}
	elem := c.lru.PushFront(ent)
	c.entries[key] = elem
	for c.lru.Len() > c.maxEntries {
		back := c.lru.Back()
		if back == nil {
			break
		}
		c.removeMemElementLocked(back)
		c.evictions++
	}
}

func (c *ReceiptCache) pruneMemExpiredLocked(now time.Time) int {
	pruned := 0
	for elem := c.lru.Back(); elem != nil; {
		prev := elem.Prev()
		ent := elem.Value.(*memoryCacheEntry)
		if !now.Before(ent.expiresAt) {
			c.removeMemElementLocked(elem)
			pruned++
		}
		elem = prev
	}
	return pruned
}

func (c *ReceiptCache) removeMemElementLocked(elem *list.Element) {
	ent := elem.Value.(*memoryCacheEntry)
	delete(c.entries, ent.key)
	c.lru.Remove(elem)
}

func (c *ReceiptCache) deleteSQLiteLocked(ctx context.Context, cacheKey string) error {
	return retrySQLiteBusy(ctx, func() error {
		_, err := c.db.ExecContext(ctx, `DELETE FROM build_receipts WHERE cache_key = ?`, cacheKey)
		return err
	})
}
