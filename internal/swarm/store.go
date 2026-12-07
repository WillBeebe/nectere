// Package swarm implements Nectere's live Two-Plane Nexum Swarm engine:
// a cryptographic Commitment Plane backed by Nexum v2.3+ stores paired with
// a linked Discussion Plane, event-driven zero-token wakeups, and Zero-HITL
// supervision.
package swarm

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nexum/v2/nex"
)

const (
	// EnvStoreBackend selects the Nexum storage backend ("sqlite" default, "local", or "postgres").
	EnvStoreBackend = "NECTERE_STORE_BACKEND"
	// EnvSQLDriver optionally overrides the database/sql driver name for SQLStoreBackend.
	EnvSQLDriver = "NECTERE_SQL_DRIVER"
	// EnvSQLDSN optionally provides an explicit DSN for SQLStoreBackend (honored only when NECTERE_STORE_BACKEND is explicitly "sqlite" or "postgres").
	EnvSQLDSN = "NECTERE_SQL_DSN"

	// EnvNexumCacheMB configures the per-swarm Nexum in-memory cache byte ceiling in MiB.
	// Default is 256 MiB (lazy, zero pre-allocation); 0 keeps Nexum compile-time defaults; <0 disables caches.
	EnvNexumCacheMB     = "NECTERE_NEXUM_CACHE_MB"
	DefaultNexumCacheMB = 256
	// EnvNexumTotalCacheMB configures the soft daemon-wide plaintext Nexum cache ceiling in MiB.
	// Default is 1536 MiB; 0 disables global LRA rebalancing.
	EnvNexumTotalCacheMB     = "NECTERE_NEXUM_TOTAL_CACHE_MB"
	DefaultNexumTotalCacheMB = 1536

	cacheRebalanceGrowthBytes int64 = 8 << 20
	cacheRebalanceMinFloor    int64 = 512 << 10
	cacheRebalanceMaxFloor    int64 = 4 << 20
	cacheRebalanceCooldown          = 60 * time.Second

	StoreBackendLocal    = "local"
	StoreBackendSQLite   = "sqlite"
	StoreBackendPostgres = "postgres"

	sqliteRootReadMaxOpenConns  = 8
	sqliteChildReadMaxOpenConns = 2
	sqliteRootCachePages        = -16384 // 16 MiB
	sqliteChildCachePages       = -2048  // 2 MiB
	sqliteChildConnMaxIdleTime  = 30 * time.Second
)

// ErrSwarmBackendSplitBrain is returned when a swarm directory contains both a
// legacy local encrypted store (nexum/) and a non-empty SQLite database (nexum.db).
var ErrSwarmBackendSplitBrain = errors.New("swarm backend split-brain: both nexum/ and non-empty nexum.db exist")

// SQLiteWALPragmas are applied via ExecContext on SQLite connections opened by
// custom drivers or explicit NECTERE_SQL_DSN handles.
var SQLiteWALPragmas = []string{
	"PRAGMA journal_mode=WAL;",
	"PRAGMA synchronous=NORMAL;",
	"PRAGMA busy_timeout=5000;",
}

// NexumStores bundles the four encrypted Nexum stores for a single swarm.
type NexumStores struct {
	Goals        *nex.GoalStore
	Protocols    *nex.ProtocolStore
	Coordination *nex.CoordinationStore
	Accords      *nex.AccordStore
}

// Stats aggregates Nexum Store.Stats() across all four stores in this bundle.
func (ns *NexumStores) Stats(swarmID string) SwarmStoreStats {
	out := SwarmStoreStats{SwarmID: swarmID}
	if ns == nil {
		return out
	}
	if ns.Goals != nil {
		out.Goals = ns.Goals.Stats()
	}
	if ns.Protocols != nil {
		out.Protocols = ns.Protocols.Stats()
	}
	if ns.Coordination != nil {
		out.Coordination = ns.Coordination.Stats()
	}
	if ns.Accords != nil {
		out.Accords = ns.Accords.Stats()
	}
	out.Total = addStoreStats(out.Total, out.Goals)
	out.Total = addStoreStats(out.Total, out.Protocols)
	out.Total = addStoreStats(out.Total, out.Coordination)
	out.Total = addStoreStats(out.Total, out.Accords)
	return out
}

func addStoreStats(a, b nex.StoreStats) nex.StoreStats {
	return nex.StoreStats{
		LockAcquisitions:    a.LockAcquisitions + b.LockAcquisitions,
		LockWaitNanos:       a.LockWaitNanos + b.LockWaitNanos,
		CheckpointReads:     a.CheckpointReads + b.CheckpointReads,
		AuthDecryptOps:      a.AuthDecryptOps + b.AuthDecryptOps,
		ReplayValidationOps: a.ReplayValidationOps + b.ReplayValidationOps,
		CacheHits:           a.CacheHits + b.CacheHits,
		CacheMisses:         a.CacheMisses + b.CacheMisses,
		CacheEntries:        a.CacheEntries + b.CacheEntries,
		CacheBytes:          a.CacheBytes + b.CacheBytes,
		CacheEvictions:      a.CacheEvictions + b.CacheEvictions,
		CheckpointWrites:    a.CheckpointWrites + b.CheckpointWrites,
		DirSyncOps:          a.DirSyncOps + b.DirSyncOps,
		DirSyncNanos:        a.DirSyncNanos + b.DirSyncNanos,
	}
}

// nexumCacheBudgetBytesFromEnv returns the configured per-swarm Nexum cache budget in bytes:
//   - >0: pure byte-bounded ceiling (default 256 MiB)
//   - 0:  leave Nexum compile-time defaults untouched
//   - <0: disable caches (SetCacheLimits(-1, 0))
func nexumCacheBudgetBytesFromEnv() int64 {
	raw := strings.TrimSpace(os.Getenv(EnvNexumCacheMB))
	if raw == "" {
		return int64(DefaultNexumCacheMB) << 20
	}
	mb, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return int64(DefaultNexumCacheMB) << 20
	}
	if mb < 0 {
		return -1
	}
	if mb == 0 {
		return 0
	}
	return mb << 20
}

// nexumTotalCacheBudgetBytesFromEnv returns the soft daemon-wide Nexum cache ceiling in bytes.
// A value <= 0 disables global LRA rebalancing.
func nexumTotalCacheBudgetBytesFromEnv() int64 {
	raw := strings.TrimSpace(os.Getenv(EnvNexumTotalCacheMB))
	if raw == "" {
		return int64(DefaultNexumTotalCacheMB) << 20
	}
	mb, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return int64(DefaultNexumTotalCacheMB) << 20
	}
	if mb <= 0 {
		return 0
	}
	return mb << 20
}

// applyNexumCacheBudget applies a per-swarm byte-bounded Nexum cache split across
// all five caches using pure byte-bounded mode (maxEntries = 0):
//   - Protocols:             45%
//   - Coordination (tasks):  25%
//   - Accords:               20%
//   - Goals:                  5%
//   - Coordination (gates):   5%
//
// totalBytes == 0 leaves Nexum compile-time defaults untouched; totalBytes < 0 disables caches.
func applyNexumCacheBudget(ns *NexumStores, totalBytes int64) {
	if ns == nil || totalBytes == 0 {
		return
	}
	if totalBytes < 0 {
		if ns.Protocols != nil {
			ns.Protocols.SetCacheLimits(-1, 0)
		}
		if ns.Coordination != nil {
			ns.Coordination.SetCacheLimits(-1, 0)
			ns.Coordination.SetGateCacheLimits(-1, 0)
		}
		if ns.Accords != nil {
			ns.Accords.SetCacheLimits(-1, 0)
		}
		if ns.Goals != nil {
			ns.Goals.SetCacheLimits(-1, 0)
		}
		return
	}
	protoBytes := max(int64(1), totalBytes*45/100)
	coordBytes := max(int64(1), totalBytes*25/100)
	accordBytes := max(int64(1), totalBytes*20/100)
	goalBytes := max(int64(1), totalBytes*5/100)
	gateBytes := max(int64(1), totalBytes*5/100)
	if ns.Protocols != nil {
		ns.Protocols.SetCacheLimits(0, protoBytes)
	}
	if ns.Coordination != nil {
		ns.Coordination.SetCacheLimits(0, coordBytes)
		ns.Coordination.SetGateCacheLimits(0, gateBytes)
	}
	if ns.Accords != nil {
		ns.Accords.SetCacheLimits(0, accordBytes)
	}
	if ns.Goals != nil {
		ns.Goals.SetCacheLimits(0, goalBytes)
	}
}

func applyNexumCacheBudgetFromEnv(ns *NexumStores) int64 {
	budget := nexumCacheBudgetBytesFromEnv()
	applyNexumCacheBudget(ns, budget)
	return budget
}

// computeDynamicCacheFloor returns the dynamic per-swarm eviction floor from Plan §3.5:
// floorBytes = max(512 KiB, min(4 MiB, totalCapBytes / max(active, 1))).
func computeDynamicCacheFloor(totalCapBytes int64, activeSwarms int) int64 {
	if activeSwarms < 1 {
		activeSwarms = 1
	}
	perSwarm := totalCapBytes / int64(activeSwarms)
	if perSwarm > cacheRebalanceMaxFloor {
		perSwarm = cacheRebalanceMaxFloor
	}
	if perSwarm < cacheRebalanceMinFloor {
		perSwarm = cacheRebalanceMinFloor
	}
	return perSwarm
}

// StoreBackend abstracts Nexum store opening so the default zero-CGo local
// encrypted filesystem backend can be swapped for nex.OpenSQL*Store
// (SQLite WAL / PostgreSQL) without changing engine semantics.
type StoreBackend interface {
	OpenSwarmStores(swarmID string) (*NexumStores, error)
}

// DepthAwareStoreBackend is an optional extension of StoreBackend that lets
// callers supply swarm nesting depth (0 for root, >0 for nested child swarms)
// so SQLite read pools and page caches are tuned appropriately.
type DepthAwareStoreBackend interface {
	OpenSwarmStoresWithDepth(swarmID string, depth int) (*NexumStores, error)
}

// openSwarmStoresAtDepth opens swarmID's Nexum stores using DepthAwareStoreBackend
// when implemented, otherwise falling back to StoreBackend.OpenSwarmStores.
func openSwarmStoresAtDepth(backend StoreBackend, swarmID string, depth int) (*NexumStores, error) {
	if backend == nil {
		return nil, errors.New("nil store backend")
	}
	if da, ok := backend.(DepthAwareStoreBackend); ok {
		return da.OpenSwarmStoresWithDepth(swarmID, depth)
	}
	return backend.OpenSwarmStores(swarmID)
}

type leaseAwareStoreBackend interface {
	OpenSwarmStoresWithLease(swarmID string, depth int) (*NexumStores, *SwarmDBLease, error)
}

type swarmDBCloser interface {
	CloseSwarmDB(swarmID string) error
}

func openSwarmStoresWithLeaseAtDepth(backend StoreBackend, swarmID string, depth int) (*NexumStores, *SwarmDBLease, error) {
	if backend == nil {
		return nil, nil, errors.New("nil store backend")
	}
	if lb, ok := backend.(leaseAwareStoreBackend); ok {
		return lb.OpenSwarmStoresWithLease(swarmID, depth)
	}
	stores, err := openSwarmStoresAtDepth(backend, swarmID, depth)
	return stores, nil, err
}

func closeBackendSwarmDB(backend StoreBackend, swarmID string) error {
	if backend == nil {
		return nil
	}
	if c, ok := backend.(swarmDBCloser); ok {
		return c.CloseSwarmDB(swarmID)
	}
	return nil
}

// resolveSwarmBackendMode is the centralized, fail-closed backend resolver shared
// by StoreBackend and SwarmStateStore. It inspects both <swarmDir>/nexum/ and
// non-empty <swarmDir>/nexum.db:
//   - Any os.Stat error other than os.ErrNotExist fails closed immediately.
//   - If both nexum/ and non-empty nexum.db exist, returns ErrSwarmBackendSplitBrain.
//   - If nexum/ exists (and nexum.db is absent or 0 bytes), returns StoreBackendLocal.
//   - If non-empty nexum.db exists (and nexum/ is absent), returns StoreBackendSQLite.
//   - Otherwise returns the validated defaultMode (defaulting empty to StoreBackendLocal).
func resolveSwarmBackendMode(swarmDir, defaultMode string) (string, error) {
	swarmDir = strings.TrimSpace(swarmDir)
	if swarmDir == "" {
		return "", errors.New("resolveSwarmBackendMode: empty swarm directory")
	}
	normDefault := strings.ToLower(strings.TrimSpace(defaultMode))
	switch normDefault {
	case "":
		normDefault = StoreBackendLocal
	case StoreBackendLocal, StoreBackendSQLite, StoreBackendPostgres:
	default:
		return "", fmt.Errorf("resolveSwarmBackendMode: unsupported default backend mode %q", defaultMode)
	}

	nexumDir := filepath.Join(swarmDir, "nexum")
	nexumInfo, nexumErr := os.Stat(nexumDir)
	if nexumErr != nil && !errors.Is(nexumErr, os.ErrNotExist) {
		return "", fmt.Errorf("stat local store %q: %w", nexumDir, nexumErr)
	}
	hasLocal := false
	if nexumErr == nil {
		if !nexumInfo.IsDir() {
			return "", fmt.Errorf("corrupt swarm dir %q: %q exists and is not a directory", swarmDir, nexumDir)
		}
		hasLocal = true
	}

	dbPath := filepath.Join(swarmDir, "nexum.db")
	dbInfo, dbErr := os.Stat(dbPath)
	if dbErr != nil && !errors.Is(dbErr, os.ErrNotExist) {
		return "", fmt.Errorf("stat sqlite store %q: %w", dbPath, dbErr)
	}
	hasSQLite := false
	if dbErr == nil {
		if dbInfo.IsDir() {
			return "", fmt.Errorf("corrupt swarm dir %q: %q exists and is a directory", swarmDir, dbPath)
		}
		if dbInfo.Size() > 0 {
			hasSQLite = true
		}
	}

	if hasLocal && hasSQLite {
		return "", fmt.Errorf("%w: %q", ErrSwarmBackendSplitBrain, swarmDir)
	}
	if hasLocal {
		return StoreBackendLocal, nil
	}
	if hasSQLite {
		return StoreBackendSQLite, nil
	}
	return normDefault, nil
}

// DefaultStoreBackendFromEnv selects the StoreBackend based on NECTERE_STORE_BACKEND.
//
// Unset NECTERE_STORE_BACKEND defaults strictly fail-closed to StoreBackendSQLite
// wrapped in autoDetectStoreBackend so legacy nexum/ directories auto-detect as
// local, brand-new swarms use per-swarm SQLite WAL (nexum.db), and split-brain
// directories fail closed. NECTERE_SQL_DSN is honored ONLY when NECTERE_STORE_BACKEND
// is explicitly "sqlite" or "postgres" (never when unset or "local").
func DefaultStoreBackendFromEnv(swarmsRoot string, vaultKey []byte) (StoreBackend, error) {
	mode := strings.ToLower(strings.TrimSpace(os.Getenv(EnvStoreBackend)))
	switch mode {
	case StoreBackendLocal:
		// Intentionally ignore NECTERE_SQL_DSN when NECTERE_STORE_BACKEND is "local".
		local := NewLocalEncryptedBackend(swarmsRoot, vaultKey)
		return newAutoDetectStoreBackend(swarmsRoot, StoreBackendLocal, local, nil, vaultKey, ""), nil
	case "", StoreBackendSQLite:
		driver := strings.TrimSpace(os.Getenv(EnvSQLDriver))
		dsn := ""
		// Honor NECTERE_SQL_DSN ONLY when NECTERE_STORE_BACKEND is explicitly "sqlite".
		if mode == StoreBackendSQLite {
			dsn = strings.TrimSpace(os.Getenv(EnvSQLDSN))
		}
		sqlBackend, err := NewSQLiteFileBackend(swarmsRoot, driver, dsn, vaultKey)
		if err != nil {
			return nil, err
		}
		if dsn != "" {
			// Explicit NECTERE_SQL_DSN pins all swarms to a single shared SQLite handle;
			// return *SQLStoreBackend directly (preserves store_sql_test.go:258).
			return sqlBackend, nil
		}
		local := NewLocalEncryptedBackend(swarmsRoot, vaultKey)
		return newAutoDetectStoreBackend(swarmsRoot, StoreBackendSQLite, local, sqlBackend, vaultKey, driver), nil
	case StoreBackendPostgres:
		driver := strings.TrimSpace(os.Getenv(EnvSQLDriver))
		if driver == "" {
			driver = detectRegisteredDriver([]string{"pgx", "postgres", "pq"})
		}
		if driver == "" {
			return nil, errors.New("NECTERE_STORE_BACKEND=postgres requires a registered PostgreSQL database/sql driver (set NECTERE_SQL_DRIVER)")
		}
		dsn := strings.TrimSpace(os.Getenv(EnvSQLDSN))
		if dsn == "" {
			return nil, errors.New("NECTERE_STORE_BACKEND=postgres requires NECTERE_SQL_DSN")
		}
		db, err := sql.Open(driver, dsn)
		if err != nil {
			return nil, fmt.Errorf("open postgres store: %w", err)
		}
		b, err := NewSQLStoreBackend(db, nex.SQLDialectPostgres, vaultKey)
		if err != nil {
			_ = db.Close()
			return nil, err
		}
		b.ownsSharedDB = true
		return b, nil
	default:
		return nil, fmt.Errorf("unsupported %s=%q (want local, sqlite, or postgres)", EnvStoreBackend, mode)
	}
}

// autoDetectStoreBackend dispatches each swarm directory to LocalEncryptedBackend or
// SQLStoreBackend via resolveSwarmBackendMode, failing closed on split-brain or
// stat errors while preserving legacy nexum/ directories alongside per-swarm nexum.db.
type autoDetectStoreBackend struct {
	baseDir     string
	defaultMode string
	vaultKey    []byte
	sqlDriver   string
	local       *LocalEncryptedBackend

	mu     sync.Mutex
	sqlite *SQLStoreBackend
}

var (
	_ StoreBackend           = (*autoDetectStoreBackend)(nil)
	_ DepthAwareStoreBackend = (*autoDetectStoreBackend)(nil)
	_ io.Closer              = (*autoDetectStoreBackend)(nil)
)

func newAutoDetectStoreBackend(baseDir, defaultMode string, local *LocalEncryptedBackend, sqlite *SQLStoreBackend, vaultKey []byte, sqlDriver string) *autoDetectStoreBackend {
	return &autoDetectStoreBackend{
		baseDir:     baseDir,
		defaultMode: defaultMode,
		vaultKey:    append([]byte(nil), vaultKey...),
		sqlDriver:   strings.TrimSpace(sqlDriver),
		local:       local,
		sqlite:      sqlite,
	}
}

// DefaultMode returns the backend mode used for brand-new swarm directories.
func (b *autoDetectStoreBackend) DefaultMode() string {
	if b == nil {
		return StoreBackendLocal
	}
	return b.defaultMode
}

// SQLBackend returns the underlying *SQLStoreBackend if already initialized (may be nil).
func (b *autoDetectStoreBackend) SQLBackend() *SQLStoreBackend {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sqlite
}

func (b *autoDetectStoreBackend) ensureSQLiteBackend() (*SQLStoreBackend, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.sqlite != nil {
		return b.sqlite, nil
	}
	// Never pass NECTERE_SQL_DSN into auto-detected per-swarm SQLite files.
	sb, err := NewSQLiteFileBackend(b.baseDir, b.sqlDriver, "", b.vaultKey)
	if err != nil {
		return nil, err
	}
	b.sqlite = sb
	return sb, nil
}

// OpenSwarmStores opens swarmID's Nexum stores at depth 0 using auto-detected storage mode.
func (b *autoDetectStoreBackend) OpenSwarmStores(swarmID string) (*NexumStores, error) {
	return b.OpenSwarmStoresWithDepth(swarmID, 0)
}

// OpenSwarmStoresWithDepth opens swarmID's Nexum stores at depth using auto-detected storage mode.
func (b *autoDetectStoreBackend) OpenSwarmStoresWithDepth(swarmID string, depth int) (*NexumStores, error) {
	swarmDir := filepath.Join(b.baseDir, swarmID)
	mode, err := resolveSwarmBackendMode(swarmDir, b.defaultMode)
	if err != nil {
		return nil, err
	}
	switch mode {
	case StoreBackendLocal:
		return b.local.OpenSwarmStores(swarmID)
	case StoreBackendSQLite:
		sb, err := b.ensureSQLiteBackend()
		if err != nil {
			return nil, err
		}
		return sb.OpenSwarmStoresWithDepth(swarmID, depth)
	default:
		return nil, fmt.Errorf("autoDetectStoreBackend: unsupported resolved mode %q for %q", mode, swarmID)
	}
}

// OpenSwarmStoresWithLease atomically opens swarmID's Nexum stores and returns a
// ref-counted SwarmDBLease when SQLite-backed (nil lease when local-backed).
func (b *autoDetectStoreBackend) OpenSwarmStoresWithLease(swarmID string, depth int) (*NexumStores, *SwarmDBLease, error) {
	swarmDir := filepath.Join(b.baseDir, swarmID)
	mode, err := resolveSwarmBackendMode(swarmDir, b.defaultMode)
	if err != nil {
		return nil, nil, err
	}
	switch mode {
	case StoreBackendLocal:
		stores, err := b.local.OpenSwarmStores(swarmID)
		return stores, nil, err
	case StoreBackendSQLite:
		sb, err := b.ensureSQLiteBackend()
		if err != nil {
			return nil, nil, err
		}
		return sb.OpenSwarmStoresWithLease(swarmID, depth)
	default:
		return nil, nil, fmt.Errorf("autoDetectStoreBackend: unsupported resolved mode %q for %q", mode, swarmID)
	}
}

// AcquireSwarmDB acquires a ref-counted SQLite DB lease for swarmID if resolved to sqlite.
func (b *autoDetectStoreBackend) AcquireSwarmDB(swarmID string, depth int) (*SwarmDBLease, error) {
	swarmDir := filepath.Join(b.baseDir, swarmID)
	mode, err := resolveSwarmBackendMode(swarmDir, b.defaultMode)
	if err != nil {
		return nil, err
	}
	if mode != StoreBackendSQLite {
		return nil, fmt.Errorf("swarm %q resolves to %s backend (no SQLite DB handle)", swarmID, mode)
	}
	sb, err := b.ensureSQLiteBackend()
	if err != nil {
		return nil, err
	}
	return sb.AcquireSwarmDB(swarmID, depth)
}

// AcquireExistingSwarmDB acquires a ref-counted lease on an already-open SQLite handle if present.
func (b *autoDetectStoreBackend) AcquireExistingSwarmDB(swarmID string) (*SwarmDBLease, bool) {
	sb := b.SQLBackend()
	if sb == nil {
		return nil, false
	}
	return sb.AcquireExistingSwarmDB(swarmID)
}

// CloseSwarmDB marks swarmID's per-swarm SQLite handle closing (no-op for local swarms).
func (b *autoDetectStoreBackend) CloseSwarmDB(swarmID string) error {
	sb := b.SQLBackend()
	if sb == nil {
		return nil
	}
	return sb.CloseSwarmDB(swarmID)
}

// Close closes any underlying SQLStoreBackend handles.
func (b *autoDetectStoreBackend) Close() error {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	sb := b.sqlite
	b.mu.Unlock()
	if sb != nil {
		return sb.Close()
	}
	return nil
}

// LocalEncryptedBackend persists each swarm's four Nexum stores in isolated
// 0700 AES-256-GCM directories under baseDir/<swarmID>/nexum/.
type LocalEncryptedBackend struct {
	baseDir  string
	vaultKey []byte
}

var (
	_ StoreBackend           = (*LocalEncryptedBackend)(nil)
	_ DepthAwareStoreBackend = (*LocalEncryptedBackend)(nil)
)

// NewLocalEncryptedBackend returns a StoreBackend backed by encrypted local directories.
func NewLocalEncryptedBackend(baseDir string, vaultKey []byte) *LocalEncryptedBackend {
	return &LocalEncryptedBackend{
		baseDir:  baseDir,
		vaultKey: append([]byte(nil), vaultKey...),
	}
}

// OpenSwarmStores opens (or initializes) the four isolated Nexum stores for swarmID.
func (b *LocalEncryptedBackend) OpenSwarmStores(swarmID string) (*NexumStores, error) {
	swarmDir := filepath.Join(b.baseDir, swarmID)
	mode, err := resolveSwarmBackendMode(swarmDir, StoreBackendLocal)
	if err != nil {
		return nil, err
	}
	if mode != StoreBackendLocal {
		return nil, fmt.Errorf("refusing to open local encrypted store in %q: existing %s backend detected", swarmDir, mode)
	}
	root := filepath.Join(swarmDir, "nexum")
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, fmt.Errorf("mkdir nexum root for %q: %w", swarmID, err)
	}
	goals, err := nex.OpenGoalStore(filepath.Join(root, "goals"), b.vaultKey)
	if err != nil {
		return nil, fmt.Errorf("open goal store: %w", err)
	}
	protocols, err := nex.OpenProtocolStore(filepath.Join(root, "protocols"), b.vaultKey)
	if err != nil {
		return nil, fmt.Errorf("open protocol store: %w", err)
	}
	coord, err := nex.OpenCoordinationStore(filepath.Join(root, "coordination"), b.vaultKey, goals, protocols)
	if err != nil {
		return nil, fmt.Errorf("open coordination store: %w", err)
	}
	accords, err := nex.OpenAccordStore(filepath.Join(root, "accords"), b.vaultKey)
	if err != nil {
		return nil, fmt.Errorf("open accord store: %w", err)
	}
	stores := &NexumStores{
		Goals:        goals,
		Protocols:    protocols,
		Coordination: coord,
		Accords:      accords,
	}
	applyNexumCacheBudgetFromEnv(stores)
	return stores, nil
}

// OpenSwarmStoresWithDepth delegates to OpenSwarmStores (local dirs are depth-invariant).
func (b *LocalEncryptedBackend) OpenSwarmStoresWithDepth(swarmID string, _ int) (*NexumStores, error) {
	return b.OpenSwarmStores(swarmID)
}

// swarmDBHandle owns the split write/read *sql.DB pools and ref-counted lifetime
// for one per-swarm SQLite database.
type swarmDBHandle struct {
	swarmID string
	depth   int

	ready     chan struct{}
	readyDone bool
	openErr   error

	writeDB *sql.DB
	readDB  *sql.DB // equals writeDB when using custom drivers without mode=ro split

	schemaMu        sync.Mutex
	stateSchemaInit bool

	inFlight int
	closing  bool
	closed   bool
}

func (h *swarmDBHandle) closeDBs() error {
	if h == nil {
		return nil
	}
	var firstErr error
	if h.readDB != nil && h.readDB != h.writeDB {
		if err := h.readDB.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if h.writeDB != nil {
		if err := h.writeDB.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// SwarmDBLease represents one ref-counted active claim on a swarm's SQLite pools.
// While any lease is active (inFlight > 0), CloseSwarmDB defers closing the underlying
// *sql.DB pools until the final Release() drops inFlight to 0.
type SwarmDBLease struct {
	backend  *SQLStoreBackend
	handle   *swarmDBHandle
	sharedDB *sql.DB
	depth    int
	released atomic.Bool
}

// WriteDB returns the single-writer *sql.DB pool (MaxOpenConns(1) for SQLite).
func (l *SwarmDBLease) WriteDB() *sql.DB {
	if l == nil {
		return nil
	}
	if l.sharedDB != nil {
		return l.sharedDB
	}
	if l.handle != nil {
		return l.handle.writeDB
	}
	return nil
}

// ReadDB returns the concurrent read-only *sql.DB pool (or WriteDB for shared/custom handles).
func (l *SwarmDBLease) ReadDB() *sql.DB {
	if l == nil {
		return nil
	}
	if l.sharedDB != nil {
		return l.sharedDB
	}
	if l.handle != nil {
		if l.handle.readDB != nil {
			return l.handle.readDB
		}
		return l.handle.writeDB
	}
	return nil
}

// Depth returns the swarm nesting depth associated with this DB handle.
func (l *SwarmDBLease) Depth() int {
	if l == nil {
		return 0
	}
	if l.handle != nil {
		return l.handle.depth
	}
	return l.depth
}

// EnsureStateSchema lazily runs the SQLite state/board/blackboard DDL once per DB handle.
func (l *SwarmDBLease) EnsureStateSchema(ctx context.Context) error {
	if l == nil {
		return errors.New("nil swarm db lease")
	}
	writeDB := l.WriteDB()
	if writeDB == nil {
		return errors.New("swarm db lease has nil writeDB")
	}
	if l.handle != nil {
		l.handle.schemaMu.Lock()
		defer l.handle.schemaMu.Unlock()
		if l.handle.stateSchemaInit {
			return nil
		}
		if err := initSQLStateSchema(ctx, writeDB); err != nil {
			return err
		}
		l.handle.stateSchemaInit = true
		return nil
	}
	if l.backend != nil {
		l.backend.sharedSchemaMu.Lock()
		defer l.backend.sharedSchemaMu.Unlock()
		if l.backend.sharedStateSchemaInit {
			return nil
		}
		if err := initSQLStateSchema(ctx, writeDB); err != nil {
			return err
		}
		l.backend.sharedStateSchemaInit = true
		return nil
	}
	return initSQLStateSchema(ctx, writeDB)
}

// Release drops this ref-counted claim idempotently, closing the underlying *sql.DB
// handles if CloseSwarmDB/Close already marked the handle closing and inFlight reached 0.
func (l *SwarmDBLease) Release() error {
	if l == nil || !l.released.CompareAndSwap(false, true) {
		return nil
	}
	if l.sharedDB != nil || l.handle == nil || l.backend == nil {
		return nil
	}
	return l.backend.releaseHandle(l.handle)
}

// SQLStoreBackend persists each swarm's four Nexum stores inside a SQL database
// via nex.OpenSQLGoalStore, nex.OpenSQLProtocolStore, nex.OpenSQLCoordinationStore,
// and nex.OpenSQLAccordStore using distinct per-swarm namespaces and split WAL pools.
type SQLStoreBackend struct {
	mu           sync.Mutex
	baseDir      string
	driver       string
	dsn          string
	dialect      nex.SQLDialect
	vaultKey     []byte
	sharedDB     *sql.DB
	ownsSharedDB bool
	closed       bool
	handles      map[string]*swarmDBHandle // swarmID -> active per-swarm split-pool handle

	sharedSchemaMu        sync.Mutex
	sharedStateSchemaInit bool
}

var (
	_ StoreBackend           = (*SQLStoreBackend)(nil)
	_ DepthAwareStoreBackend = (*SQLStoreBackend)(nil)
	_ io.Closer              = (*SQLStoreBackend)(nil)
)

// NewSQLStoreBackend wraps an existing *sql.DB handle using dialect (sqlite or postgres).
// For SQLite handles, MaxOpenConns(1) and SQLiteWALPragmas are applied automatically.
func NewSQLStoreBackend(db *sql.DB, dialect nex.SQLDialect, vaultKey []byte) (*SQLStoreBackend, error) {
	if db == nil {
		return nil, errors.New("sql store backend requires non-nil *sql.DB")
	}
	if len(vaultKey) != 32 {
		return nil, errors.New("sql store backend requires 32-byte AES-256 key")
	}
	if dialect == "" {
		dialect = nex.SQLDialectSQLite
	}
	if dialect == nex.SQLDialectSQLite {
		// SQLite per-connection PRAGMAs (busy_timeout, synchronous) only hold across the
		// pool when pinned to a single open connection; this also prevents SQLITE_BUSY in childSQLiteTx.
		db.SetMaxOpenConns(1)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := applySQLiteWALPragmas(ctx, db); err != nil {
			return nil, err
		}
	}
	return &SQLStoreBackend{
		dialect:  dialect,
		vaultKey: append([]byte(nil), vaultKey...),
		sharedDB: db,
		handles:  make(map[string]*swarmDBHandle),
	}, nil
}

// NewSQLiteFileBackend opens SQLite WAL databases backed by driverName (auto-detected from
// sql.Drivers() when empty: checks "sqlite", "sqlite3", "sqlite_wal"). When dsn is empty,
// each swarm gets an isolated 0700 directory at <baseDir>/<swarmID>/nexum.db with split
// writeDB/readDB WAL pools.
func NewSQLiteFileBackend(baseDir, driverName, dsn string, vaultKey []byte) (*SQLStoreBackend, error) {
	if len(vaultKey) != 32 {
		return nil, errors.New("sqlite store backend requires 32-byte AES-256 key")
	}
	driver := strings.TrimSpace(driverName)
	if driver == "" {
		driver = detectRegisteredDriver([]string{"sqlite", "sqlite3", "sqlite_wal"})
	}
	if driver == "" {
		return nil, fmt.Errorf("NECTERE_STORE_BACKEND=sqlite requested, but no SQLite database/sql driver is registered (available drivers: %v; register a driver or set %s)", sql.Drivers(), EnvSQLDriver)
	}
	if !slices.Contains(sql.Drivers(), driver) {
		return nil, fmt.Errorf("sql driver %q is not registered (available: %v)", driver, sql.Drivers())
	}
	b := &SQLStoreBackend{
		baseDir:  baseDir,
		driver:   driver,
		dsn:      strings.TrimSpace(dsn),
		dialect:  nex.SQLDialectSQLite,
		vaultKey: append([]byte(nil), vaultKey...),
		handles:  make(map[string]*swarmDBHandle),
	}
	if b.dsn != "" {
		db, err := b.openSQLiteDB(b.dsn)
		if err != nil {
			return nil, err
		}
		b.sharedDB = db
		b.ownsSharedDB = true
	}
	return b, nil
}

func detectRegisteredDriver(candidates []string) string {
	registered := sql.Drivers()
	for _, cand := range candidates {
		if slices.Contains(registered, cand) {
			return cand
		}
	}
	return ""
}

func applySQLiteWALPragmas(ctx context.Context, db *sql.DB) error {
	for _, pragma := range SQLiteWALPragmas {
		if _, err := db.ExecContext(ctx, pragma); err != nil {
			return fmt.Errorf("apply SQLite pragma %q: %w", pragma, err)
		}
	}
	return nil
}

func sqliteCachePagesForDepth(depth int) int {
	if depth > 0 {
		return sqliteChildCachePages
	}
	return sqliteRootCachePages
}

func sqliteFileURI(dbPath, rawQuery string) (string, error) {
	absPath, err := filepath.Abs(dbPath)
	if err != nil {
		return "", fmt.Errorf("abs sqlite path %q: %w", dbPath, err)
	}
	slashPath := filepath.ToSlash(absPath)
	if !strings.HasPrefix(slashPath, "/") {
		slashPath = "/" + slashPath
	}
	u := &url.URL{
		Scheme:   "file",
		Path:     slashPath,
		RawQuery: rawQuery,
	}
	return u.String(), nil
}

func sqliteWriteURI(dbPath string, depth int) (string, error) {
	pages := sqliteCachePagesForDepth(depth)
	q := fmt.Sprintf("_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)&_pragma=temp_store(MEMORY)&_pragma=cache_size(%d)", pages)
	return sqliteFileURI(dbPath, q)
}

func sqliteReadURI(dbPath string, depth int) (string, error) {
	pages := sqliteCachePagesForDepth(depth)
	// Do NOT pass journal_mode or synchronous on readDB: they mutate the DB header
	// and fail under SQLITE_OPEN_READONLY (mode=ro).
	q := fmt.Sprintf("mode=ro&_pragma=busy_timeout(5000)&_pragma=temp_store(MEMORY)&_pragma=cache_size(%d)&_pragma=query_only(ON)", pages)
	return sqliteFileURI(dbPath, q)
}

func (b *SQLStoreBackend) openSQLiteDB(dsn string) (*sql.DB, error) {
	db, err := sql.Open(b.driver, dsn)
	if err != nil {
		return nil, fmt.Errorf("sql.Open(%q, %q): %w", b.driver, dsn, err)
	}
	// Single writer pool prevents SQLITE_BUSY lock storms while WAL enables concurrent reads.
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := applySQLiteWALPragmas(ctx, db); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

func (b *SQLStoreBackend) openPerSwarmPools(swarmID string, depth int) (*sql.DB, *sql.DB, error) {
	if depth < 0 {
		depth = 0
	}
	swarmDir := filepath.Join(b.baseDir, swarmID)
	mode, err := resolveSwarmBackendMode(swarmDir, StoreBackendSQLite)
	if err != nil {
		return nil, nil, err
	}
	if mode != StoreBackendSQLite {
		return nil, nil, fmt.Errorf("refusing to create nexum.db in %q: existing %s backend detected", swarmDir, mode)
	}
	if err := os.MkdirAll(swarmDir, 0o700); err != nil {
		return nil, nil, fmt.Errorf("mkdir sqlite swarm dir for %q: %w", swarmID, err)
	}
	dbPath := filepath.Join(swarmDir, "nexum.db")

	// Retain applySQLiteWALPragmas via ExecContext for custom / non-"sqlite" drivers.
	if b.driver != "sqlite" {
		db, err := b.openSQLiteDB(dbPath)
		if err != nil {
			return nil, nil, err
		}
		return db, db, nil
	}

	writeDSN, err := sqliteWriteURI(dbPath, depth)
	if err != nil {
		return nil, nil, err
	}
	writeDB, err := sql.Open(b.driver, writeDSN)
	if err != nil {
		return nil, nil, fmt.Errorf("sql.Open writeDB(%q): %w", b.driver, err)
	}
	writeDB.SetMaxOpenConns(1)
	writeDB.SetMaxIdleConns(1)
	if depth > 0 {
		writeDB.SetConnMaxIdleTime(sqliteChildConnMaxIdleTime)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// Open and ping writeDB FIRST so the DB/WAL/-shm files are created cleanly before readDB opens mode=ro.
	if err := writeDB.PingContext(ctx); err != nil {
		_ = writeDB.Close()
		return nil, nil, fmt.Errorf("ping sqlite writeDB for %q: %w", swarmID, err)
	}
	_ = os.Chmod(dbPath, 0o600)

	readDSN, err := sqliteReadURI(dbPath, depth)
	if err != nil {
		_ = writeDB.Close()
		return nil, nil, err
	}
	readDB, err := sql.Open(b.driver, readDSN)
	if err != nil {
		_ = writeDB.Close()
		return nil, nil, fmt.Errorf("sql.Open readDB(%q): %w", b.driver, err)
	}
	if depth > 0 {
		readDB.SetMaxOpenConns(sqliteChildReadMaxOpenConns)
		readDB.SetMaxIdleConns(sqliteChildReadMaxOpenConns)
		readDB.SetConnMaxIdleTime(sqliteChildConnMaxIdleTime)
	} else {
		readDB.SetMaxOpenConns(sqliteRootReadMaxOpenConns)
		readDB.SetMaxIdleConns(sqliteRootReadMaxOpenConns)
	}
	if err := readDB.PingContext(ctx); err != nil {
		_ = readDB.Close()
		_ = writeDB.Close()
		return nil, nil, fmt.Errorf("ping sqlite readDB for %q: %w", swarmID, err)
	}
	return writeDB, readDB, nil
}

// AcquireSwarmDB acquires a ref-counted SwarmDBLease for swarmID, opening the per-swarm
// split writeDB/readDB pools lazily at depth if not already open. Callers MUST invoke
// lease.Release() when done.
func (b *SQLStoreBackend) AcquireSwarmDB(swarmID string, depth int) (*SwarmDBLease, error) {
	if b == nil {
		return nil, errors.New("nil SQLStoreBackend")
	}
	if depth < 0 {
		depth = 0
	}
	for {
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			return nil, errors.New("sql store backend is closed")
		}
		if b.sharedDB != nil {
			shared := b.sharedDB
			b.mu.Unlock()
			return &SwarmDBLease{backend: b, sharedDB: shared, depth: depth}, nil
		}
		if h, ok := b.handles[swarmID]; ok && h != nil {
			if !h.readyDone {
				ch := h.ready
				b.mu.Unlock()
				<-ch
				continue
			}
			if !h.closing && !h.closed && h.writeDB != nil {
				h.inFlight++
				b.mu.Unlock()
				return &SwarmDBLease{backend: b, handle: h, depth: h.depth}, nil
			}
		}

		h := &swarmDBHandle{
			swarmID: swarmID,
			depth:   depth,
			ready:   make(chan struct{}),
		}
		b.handles[swarmID] = h
		b.mu.Unlock()

		writeDB, readDB, err := b.openPerSwarmPools(swarmID, depth)

		b.mu.Lock()
		if err != nil {
			h.openErr = err
			h.readyDone = true
			h.closed = true
			if b.handles[swarmID] == h {
				delete(b.handles, swarmID)
			}
			close(h.ready)
			b.mu.Unlock()
			return nil, err
		}
		h.writeDB = writeDB
		h.readDB = readDB
		h.readyDone = true
		if b.closed {
			h.closing = true
			h.closed = true
			if b.handles[swarmID] == h {
				delete(b.handles, swarmID)
			}
			close(h.ready)
			b.mu.Unlock()
			_ = h.closeDBs()
			return nil, errors.New("sql store backend is closed")
		}
		// Even if CloseSwarmDB detached h while we were opening, grant this caller its
		// ref-counted lease so h closes deterministically on lease.Release().
		h.inFlight = 1
		close(h.ready)
		b.mu.Unlock()
		return &SwarmDBLease{backend: b, handle: h, depth: h.depth}, nil
	}
}

// AcquireExistingSwarmDB acquires a ref-counted lease on swarmID's currently open,
// non-closing handle (or sharedDB) without opening a new DB. Used by t6a's
// acquireSwarmStores(ls) to pin the handle backing cached ls.stores.
func (b *SQLStoreBackend) AcquireExistingSwarmDB(swarmID string) (*SwarmDBLease, bool) {
	if b == nil {
		return nil, false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, false
	}
	if b.sharedDB != nil {
		return &SwarmDBLease{backend: b, sharedDB: b.sharedDB}, true
	}
	h, ok := b.handles[swarmID]
	if !ok || h == nil || !h.readyDone || h.closing || h.closed || h.writeDB == nil {
		return nil, false
	}
	h.inFlight++
	return &SwarmDBLease{backend: b, handle: h, depth: h.depth}, true
}

func (b *SQLStoreBackend) releaseHandle(h *swarmDBHandle) error {
	if b == nil || h == nil {
		return nil
	}
	b.mu.Lock()
	if h.inFlight > 0 {
		h.inFlight--
	}
	shouldClose := h.closing && h.inFlight == 0 && !h.closed
	if shouldClose {
		h.closed = true
		if b.handles[h.swarmID] == h {
			delete(b.handles, h.swarmID)
		}
	}
	b.mu.Unlock()
	if shouldClose {
		return h.closeDBs()
	}
	return nil
}

// CloseSwarmDB detaches swarmID's per-swarm DB handle and closes its *sql.DB pools
// once inFlight reaches 0. When b.sharedDB != nil, CloseSwarmDB is a strict no-op.
func (b *SQLStoreBackend) CloseSwarmDB(swarmID string) error {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	if b.sharedDB != nil {
		b.mu.Unlock()
		return nil
	}
	h, ok := b.handles[swarmID]
	if !ok || h == nil {
		b.mu.Unlock()
		return nil
	}
	delete(b.handles, swarmID)
	h.closing = true
	if !h.readyDone || h.inFlight > 0 || h.closed {
		b.mu.Unlock()
		return nil
	}
	h.closed = true
	b.mu.Unlock()
	return h.closeDBs()
}

// HasOpenSwarmDB reports whether swarmID currently has a resident non-closing handle.
func (b *SQLStoreBackend) HasOpenSwarmDB(swarmID string) bool {
	if b == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.sharedDB != nil {
		return true
	}
	h, ok := b.handles[swarmID]
	return ok && h != nil && h.readyDone && !h.closing && !h.closed
}

// OpenSwarmStores opens the four encrypted SQL-backed Nexum stores for swarmID at depth 0
// under isolated per-store namespaces (<swarmID>:goals, :protocols, :coordination, :accords),
// strictly bound to writeDB.
func (b *SQLStoreBackend) OpenSwarmStores(swarmID string) (*NexumStores, error) {
	return b.OpenSwarmStoresWithDepth(swarmID, 0)
}

// OpenSwarmStoresWithDepth opens the four encrypted SQL-backed Nexum stores for swarmID
// using depth-tuned WAL pools, strictly bound to writeDB.
func (b *SQLStoreBackend) OpenSwarmStoresWithDepth(swarmID string, depth int) (*NexumStores, error) {
	stores, lease, err := b.OpenSwarmStoresWithLease(swarmID, depth)
	if err != nil {
		return nil, err
	}
	_ = lease.Release()
	return stores, nil
}

// OpenSwarmStoresWithLease opens (or reuses) swarmID's DB handle at depth, keeps a
// ref-counted SwarmDBLease held for the caller, and binds all four nex.OpenSQL*Store
// instances strictly to writeDB. The caller MUST invoke lease.Release() when done.
func (b *SQLStoreBackend) OpenSwarmStoresWithLease(swarmID string, depth int) (*NexumStores, *SwarmDBLease, error) {
	cleanID := sanitizeSQLNamespacePrefix(swarmID)
	if cleanID == "" {
		return nil, nil, fmt.Errorf("invalid swarmID %q for SQLStoreBackend", swarmID)
	}
	lease, err := b.AcquireSwarmDB(swarmID, depth)
	if err != nil {
		return nil, nil, err
	}
	writeDB := lease.WriteDB()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	goals, err := nex.OpenSQLGoalStore(ctx, writeDB, b.dialect, cleanID+":goals", b.vaultKey)
	if err != nil {
		_ = lease.Release()
		return nil, nil, fmt.Errorf("open sql goal store: %w", err)
	}
	protocols, err := nex.OpenSQLProtocolStore(ctx, writeDB, b.dialect, cleanID+":protocols", b.vaultKey)
	if err != nil {
		_ = lease.Release()
		return nil, nil, fmt.Errorf("open sql protocol store: %w", err)
	}
	coord, err := nex.OpenSQLCoordinationStore(ctx, writeDB, b.dialect, cleanID+":coordination", b.vaultKey, goals, protocols)
	if err != nil {
		_ = lease.Release()
		return nil, nil, fmt.Errorf("open sql coordination store: %w", err)
	}
	accords, err := nex.OpenSQLAccordStore(ctx, writeDB, b.dialect, cleanID+":accords", b.vaultKey)
	if err != nil {
		_ = lease.Release()
		return nil, nil, fmt.Errorf("open sql accord store: %w", err)
	}
	stores := &NexumStores{
		Goals:        goals,
		Protocols:    protocols,
		Coordination: coord,
		Accords:      accords,
	}
	applyNexumCacheBudgetFromEnv(stores)
	return stores, lease, nil
}

// Close closes any *sql.DB handles owned by SQLStoreBackend (deferring any handle
// with active inFlight leases until its final Release()).
func (b *SQLStoreBackend) Close() error {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	b.closed = true
	var toClose []*swarmDBHandle
	for id, h := range b.handles {
		delete(b.handles, id)
		if h == nil {
			continue
		}
		h.closing = true
		if h.readyDone && h.inFlight == 0 && !h.closed {
			h.closed = true
			toClose = append(toClose, h)
		}
	}
	var shared *sql.DB
	if b.ownsSharedDB && b.sharedDB != nil {
		shared = b.sharedDB
		b.sharedDB = nil
	}
	b.mu.Unlock()

	var firstErr error
	for _, h := range toClose {
		if err := h.closeDBs(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if shared != nil {
		if err := shared.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func sanitizeSQLNamespacePrefix(s string) string {
	s = strings.TrimSpace(strings.ReplaceAll(s, "/", "-"))
	if len(s) > 100 {
		s = s[:100]
	}
	return s
}

// --- Ref-counted per-swarm NexumStores & Option B3 global LRA cache rebalancer ---

func (m *Manager) nowForCache() time.Time {
	if m != nil && m.cacheClockNow != nil {
		return m.cacheClockNow()
	}
	return time.Now()
}

// acquireSwarmStores returns a ref-counted handle to ls's NexumStores and optional
// sqlStateStore without ever acquiring Manager.mu or ls.mu (leaf lock ls.storesMu only).
// If stores are not yet hydrated or were previously released (e.g., terminal child swarm),
// they are lazily opened outside ls.storesMu. Callers MUST invoke the returned release fn.
func (m *Manager) acquireSwarmStores(ls *liveSwarm) (*NexumStores, *sqlStateStore, func(), error) {
	if m == nil || ls == nil {
		return nil, nil, nil, errors.New("acquireSwarmStores: nil manager or swarm")
	}
	ls.storesMu.Lock()
	if ls.stores != nil {
		ls.storesRefs++
		stores := ls.stores
		sqlSt := ls.sqlState
		ls.storesMu.Unlock()
		return stores, sqlSt, m.makeStoreReleaseFn(ls, stores, true), nil
	}
	ls.storesMu.Unlock()

	// Lazy open / reopen outside all locks.
	stores, lease, err := openSwarmStoresWithLeaseAtDepth(m.backend, ls.swarmID, ls.depth)
	if err != nil {
		return nil, nil, nil, err
	}
	capBytes := m.nexumCacheBytesPerSwarm
	if capBytes != 0 {
		applyNexumCacheBudget(stores, capBytes)
	}

	ls.storesMu.Lock()
	if ls.stores != nil {
		// Another goroutine raced and installed resident stores.
		ls.storesRefs++
		existing := ls.stores
		sqlSt := ls.sqlState
		ls.storesMu.Unlock()
		if lease != nil {
			_ = lease.Release()
		}
		return existing, sqlSt, m.makeStoreReleaseFn(ls, existing, true), nil
	}
	ls.stores = stores
	ls.storesLease = lease
	if capBytes > 0 {
		ls.storesCapBytes = capBytes
	} else {
		ls.storesCapBytes = 0
	}
	ls.storesRefs++
	sqlSt := ls.sqlState
	ls.storesMu.Unlock()
	return stores, sqlSt, m.makeStoreReleaseFn(ls, stores, true), nil
}

// tryAcquireResidentStores acquires a ref-counted handle ONLY if ls.stores is
// already resident in memory (never reopening terminal or unhydrated swarms).
func (m *Manager) tryAcquireResidentStores(ls *liveSwarm) (*NexumStores, *sqlStateStore, func(), bool) {
	if m == nil || ls == nil {
		return nil, nil, nil, false
	}
	ls.storesMu.Lock()
	if ls.stores == nil {
		ls.storesMu.Unlock()
		return nil, nil, nil, false
	}
	ls.storesRefs++
	stores := ls.stores
	sqlSt := ls.sqlState
	ls.storesMu.Unlock()
	return stores, sqlSt, m.makeStoreReleaseFn(ls, stores, false), true
}

func (m *Manager) makeStoreReleaseFn(ls *liveSwarm, stores *NexumStores, triggerRebalance bool) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			var leaseToRelease *SwarmDBLease
			closedNow := false

			ls.storesMu.Lock()
			if ls.storesRefs > 0 {
				ls.storesRefs--
			}
			if (ls.storesClosing || ls.releaseOnIdle) && ls.storesRefs == 0 {
				leaseToRelease = ls.storesLease
				ls.storesLease = nil
				ls.stores = nil
				ls.storesClosing = false
				ls.storesCapBytes = 0
				closedNow = true
				if leaseToRelease != nil {
					// Detach handle from SQLStoreBackend while leaseToRelease keeps
					// h.inFlight >= 1 (zero I/O under lock; prevents racing new opens).
					_ = closeBackendSwarmDB(m.backend, ls.swarmID)
				}
			}
			ls.storesMu.Unlock()

			if leaseToRelease != nil {
				_ = leaseToRelease.Release()
			}
			if closedNow {
				ls.lastCheckedCacheBytes.Store(0)
				return
			}
			if triggerRebalance {
				m.maybeTriggerCacheRebalance(ls, stores)
			}
		})
	}
}

// markSwarmStoresClosing marks ls's NexumStores for release: if no callers hold an
// in-flight acquireSwarmStores reference, it immediately nils ls.stores, detaches the
// SQLite handle via CloseSwarmDB, and closes the underlying *sql.DB pools outside locks.
// If in-flight references exist, closing is deferred until the final release() drops
// storesRefs to 0. Subsequent acquireSwarmStores calls lazily reopen and release on idle.
func (m *Manager) markSwarmStoresClosing(ls *liveSwarm) error {
	if m == nil || ls == nil {
		return nil
	}
	var leaseToRelease *SwarmDBLease
	callCloseNoLease := false

	ls.storesMu.Lock()
	ls.releaseOnIdle = true
	if ls.storesRefs > 0 {
		ls.storesClosing = true
		ls.storesMu.Unlock()
		return nil
	}
	leaseToRelease = ls.storesLease
	ls.storesLease = nil
	ls.stores = nil
	ls.storesClosing = false
	ls.storesCapBytes = 0
	if leaseToRelease != nil {
		_ = closeBackendSwarmDB(m.backend, ls.swarmID)
	} else {
		callCloseNoLease = true
	}
	ls.storesMu.Unlock()

	ls.lastCheckedCacheBytes.Store(0)
	if leaseToRelease != nil {
		return leaseToRelease.Release()
	}
	if callCloseNoLease {
		return closeBackendSwarmDB(m.backend, ls.swarmID)
	}
	return nil
}

// maybeTriggerCacheRebalance schedules an asynchronous global LRA cache rebalance
// (debounced via atomic.Bool) whenever a swarm's cached plaintext bytes grow by
// at least cacheRebalanceGrowthBytes (8 MiB) since its last check.
func (m *Manager) maybeTriggerCacheRebalance(ls *liveSwarm, stores *NexumStores) {
	if m == nil || ls == nil || stores == nil || m.nexumTotalCacheCapBytes <= 0 || m.closing.Load() {
		return
	}
	curBytes := stores.Stats(ls.swarmID).Total.CacheBytes
	prev := ls.lastCheckedCacheBytes.Load()
	if curBytes < prev {
		ls.lastCheckedCacheBytes.CompareAndSwap(prev, curBytes)
		return
	}
	if curBytes-prev < cacheRebalanceGrowthBytes {
		return
	}
	if !ls.lastCheckedCacheBytes.CompareAndSwap(prev, curBytes) {
		return
	}
	if !m.rebalanceInFlight.CompareAndSwap(false, true) {
		return
	}
	m.asyncWG.Add(1)
	go func() {
		defer m.asyncWG.Done()
		defer m.rebalanceInFlight.Store(false)
		m.rebalanceNexumCaches()
	}()
}

// rebalanceNexumCaches enforces the soft daemon-wide Nexum plaintext cache ceiling
// (Option B3, Plan §3.5) with a dynamic eviction floor, LRA ordering, measured
// post-eviction delta accounting, and 80%/60s hysteresis restoration.
// Safe to call concurrently; never holds Manager.mu or ls.mu during eviction.
func (m *Manager) rebalanceNexumCaches() {
	if m == nil || m.nexumTotalCacheCapBytes <= 0 || m.nexumCacheBytesPerSwarm < 0 {
		return
	}
	m.rebalanceMu.Lock()
	defer m.rebalanceMu.Unlock()

	totalCap := m.nexumTotalCacheCapBytes
	defaultPerSwarmCap := m.nexumCacheBytesPerSwarm
	if defaultPerSwarmCap <= 0 {
		defaultPerSwarmCap = int64(DefaultNexumCacheMB) << 20
	}

	m.mu.RLock()
	swarms := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		if ls != nil {
			swarms = append(swarms, ls)
		}
	}
	m.mu.RUnlock()

	type cacheSnapshot struct {
		ls       *liveSwarm
		stores   *NexumStores
		release  func()
		depth    int
		lastAct  int64
		curBytes int64
		capBytes int64
	}
	entries := make([]cacheSnapshot, 0, len(swarms))
	defer func() {
		for _, e := range entries {
			if e.release != nil {
				e.release()
			}
		}
	}()

	var sumBytes int64
	for _, ls := range swarms {
		stores, _, rel, ok := m.tryAcquireResidentStores(ls)
		if !ok {
			continue
		}
		st := stores.Stats(ls.swarmID)
		ls.storesMu.Lock()
		capB := ls.storesCapBytes
		ls.storesMu.Unlock()
		if capB <= 0 {
			capB = defaultPerSwarmCap
		}
		curB := st.Total.CacheBytes
		sumBytes += curB
		entries = append(entries, cacheSnapshot{
			ls:       ls,
			stores:   stores,
			release:  rel,
			depth:    ls.depth,
			lastAct:  ls.lastActivityUnixNano.Load(),
			curBytes: curB,
			capBytes: capB,
		})
	}
	if len(entries) == 0 {
		return
	}

	floorBytes := computeDynamicCacheFloor(totalCap, len(entries))
	now := m.nowForCache()

	if sumBytes > totalCap {
		// LRA ascending; ties break by deeper Depth, then larger CacheBytes, then swarmID.
		sort.Slice(entries, func(i, j int) bool {
			if entries[i].lastAct != entries[j].lastAct {
				return entries[i].lastAct < entries[j].lastAct
			}
			if entries[i].depth != entries[j].depth {
				return entries[i].depth > entries[j].depth
			}
			if entries[i].curBytes != entries[j].curBytes {
				return entries[i].curBytes > entries[j].curBytes
			}
			return entries[i].ls.swarmID < entries[j].ls.swarmID
		})

		trimmedAny := false
		for i := range entries {
			if sumBytes <= totalCap {
				break
			}
			e := &entries[i]
			if e.curBytes <= floorBytes && e.capBytes <= floorBytes {
				continue
			}
			excess := sumBytes - totalCap
			target := e.curBytes - excess
			if target < floorBytes {
				target = floorBytes
			}
			if target >= e.capBytes {
				target = e.capBytes - excess
				if target < floorBytes {
					target = floorBytes
				}
			}
			if target >= e.capBytes && e.curBytes <= floorBytes {
				continue
			}

			applyNexumCacheBudget(e.stores, target)
			postBytes := e.stores.Stats(e.ls.swarmID).Total.CacheBytes
			// If sub-store skew left bytes unevicted and we still have headroom above floor,
			// tighten all the way to floorBytes on this LRA victim.
			if postBytes >= e.curBytes && target > floorBytes && sumBytes > totalCap {
				target = floorBytes
				applyNexumCacheBudget(e.stores, target)
				postBytes = e.stores.Stats(e.ls.swarmID).Total.CacheBytes
			}
			delta := e.curBytes - postBytes
			if delta > 0 {
				sumBytes -= delta
			}
			e.curBytes = postBytes
			e.capBytes = target
			e.ls.storesMu.Lock()
			if e.ls.stores == e.stores {
				e.ls.storesCapBytes = target
			}
			e.ls.storesMu.Unlock()
			e.ls.lastCheckedCacheBytes.Store(postBytes)
			trimmedAny = true
		}
		if trimmedAny {
			m.lastCacheTrimAt = now
		}
		return
	}

	// Hysteresis restoration: expand trimmed swarms ONLY when sum <= 80% of totalCap
	// AND at least 60s have elapsed since the last trim, growing proportionally to headroom.
	if sumBytes > totalCap*80/100 {
		return
	}
	if !m.lastCacheTrimAt.IsZero() && now.Sub(m.lastCacheTrimAt) < cacheRebalanceCooldown {
		return
	}

	var totalDeficit int64
	trimmedIdx := make([]int, 0, len(entries))
	for i := range entries {
		if entries[i].capBytes < defaultPerSwarmCap {
			totalDeficit += defaultPerSwarmCap - entries[i].capBytes
			trimmedIdx = append(trimmedIdx, i)
		}
	}
	if len(trimmedIdx) == 0 || totalDeficit <= 0 {
		return
	}

	headroom := totalCap - sumBytes
	if headroom <= 0 {
		return
	}
	for _, idx := range trimmedIdx {
		e := &entries[idx]
		deficit := defaultPerSwarmCap - e.capBytes
		var grow int64
		if headroom >= totalDeficit {
			grow = deficit
		} else {
			grow = int64((float64(headroom) * float64(deficit)) / float64(totalDeficit))
		}
		if grow <= 0 {
			continue
		}
		newCap := e.capBytes + grow
		if newCap > defaultPerSwarmCap {
			newCap = defaultPerSwarmCap
		}
		if newCap <= e.capBytes {
			continue
		}
		applyNexumCacheBudget(e.stores, newCap)
		e.capBytes = newCap
		e.ls.storesMu.Lock()
		if e.ls.stores == e.stores {
			e.ls.storesCapBytes = newCap
		}
		e.ls.storesMu.Unlock()
	}
}
