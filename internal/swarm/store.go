// Package swarm implements Nectere's live Two-Plane Nexum Swarm engine.
package swarm

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	EnvStoreBackend             = "NECTERE_STORE_BACKEND"
	EnvSQLDriver                = "NECTERE_SQL_DRIVER"
	EnvSQLDSN                   = "NECTERE_SQL_DSN"
	EnvPostgresDSN              = "NECTERE_POSTGRES_DSN"
	EnvPostgresDriver           = "NECTERE_POSTGRES_DRIVER"
	EnvPostgresReadDSN          = "NECTERE_POSTGRES_READ_DSN"
	DefaultPostgresDriver       = "pgx"
	EnvNexumCacheMB             = "NECTERE_NEXUM_CACHE_MB"
	DefaultNexumCacheMB         = 256
	EnvNexumTotalCacheMB        = "NECTERE_NEXUM_TOTAL_CACHE_MB"
	DefaultNexumTotalCacheMB    = 1536
	cacheRebalanceGrowthBytes   = int64(8 << 20)
	cacheRebalanceMinFloor      = int64(512 << 10)
	cacheRebalanceMaxFloor      = int64(4 << 20)
	cacheRebalanceCooldown      = 60 * time.Second
	StoreBackendLocal           = "local"
	StoreBackendSQLite          = "sqlite"
	StoreBackendPostgres        = "postgres"
	EnvSQLiteLayout             = "NECTERE_SQLITE_LAYOUT"
	SQLiteLayoutPerSwarm        = "per_swarm"
	SQLiteLayoutPerTree         = "per_tree"
	dbOwnerMarkerFile           = ".db_owner"
	sqliteRootReadMaxOpenConns  = 8
	sqliteChildReadMaxOpenConns = 2
	sqliteRootCachePages        = -16384
	sqliteChildCachePages       = -2048
	sqliteMinCachePages         = -256
	sqliteDefaultPageSizeBytes  = int64(4096)
	sqliteChildConnMaxIdleTime  = 30 * time.Second
	sqlitePageCountCacheTTL     = 60 * time.Second
)

var (
	ErrSwarmBackendSplitBrain = errors.New("swarm backend split-brain: both nexum/ and non-empty nexum.db exist")
	SQLiteWALPragmas          = []string{"PRAGMA journal_mode=WAL;", "PRAGMA synchronous=NORMAL;", "PRAGMA busy_timeout=5000;"}
)

// NexumStores bundles the encrypted Nexum stores for a single swarm.
type NexumStores struct {
	Goals        *nex.GoalStore
	ShardedGoals *nex.ShardedGoalStore
	Protocols    *nex.ProtocolStore
	Coordination *nex.CoordinationStore
	Accords      *nex.AccordStore
}

func (ns *NexumStores) Close() error {
	if ns == nil || ns.ShardedGoals == nil {
		return nil
	}
	return ns.ShardedGoals.Close()
}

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
	for _, sub := range []nex.StoreStats{out.Goals, out.Protocols, out.Coordination, out.Accords} {
		out.Total = addStoreStats(out.Total, sub)
	}
	out.CombinedCacheBytes = out.Total.CacheBytes
	return out
}

func loadOrInitSyncMap[K comparable, V any](m *sync.Map, k K, newFn func() *V) *V {
	var zero K
	if k == zero {
		return nil
	}
	if v, ok := m.Load(k); ok {
		return v.(*V)
	}
	actual, _ := m.LoadOrStore(k, newFn())
	return actual.(*V)
}

func closeStoresLease(stores *NexumStores, lease *SwarmDBLease) error {
	var firstErr error
	if stores != nil {
		firstErr = stores.Close()
	}
	if lease != nil {
		firstErr = cmp.Or(firstErr, lease.Release())
	}
	return firstErr
}

func closeNonNilDBs(clearSchema bool, dbs ...*sql.DB) error {
	var firstErr error
	var prev *sql.DB
	for _, db := range dbs {
		if db == nil || db == prev {
			continue
		}
		prev = db
		if clearSchema {
			clearSQLDBSchemaCache(db)
		}
		firstErr = cmp.Or(firstErr, db.Close())
	}
	return firstErr
}

func (ns *NexumStores) statsWithLease(swarmID string, lease *SwarmDBLease, cached bool) SwarmStoreStats {
	out := ns.Stats(swarmID)
	if lease != nil && lease.handle != nil {
		out.SQLitePageCacheBytes, out.SQLiteCacheCapBytes, out.SQLiteOpenConns = lease.handle.pageCacheStatsWithMode(cached)
		out.CombinedCacheBytes = out.Total.CacheBytes + out.SQLitePageCacheBytes
	}
	return out
}
func (ns *NexumStores) StatsWithLeaseCached(swarmID string, lease *SwarmDBLease) SwarmStoreStats {
	return ns.statsWithLease(swarmID, lease, true)
}
func (ns *NexumStores) StatsWithLease(swarmID string, lease *SwarmDBLease) SwarmStoreStats {
	return ns.statsWithLease(swarmID, lease, false)
}

func addStoreStats(a, b nex.StoreStats) nex.StoreStats {
	return nex.StoreStats{
		LockAcquisitions: a.LockAcquisitions + b.LockAcquisitions, LockWaitNanos: a.LockWaitNanos + b.LockWaitNanos,
		CheckpointReads: a.CheckpointReads + b.CheckpointReads, AuthDecryptOps: a.AuthDecryptOps + b.AuthDecryptOps,
		ReplayValidationOps: a.ReplayValidationOps + b.ReplayValidationOps, CacheHits: a.CacheHits + b.CacheHits,
		CacheMisses: a.CacheMisses + b.CacheMisses, CacheEntries: a.CacheEntries + b.CacheEntries,
		CacheBytes: a.CacheBytes + b.CacheBytes, CacheEvictions: a.CacheEvictions + b.CacheEvictions,
		CheckpointWrites: a.CheckpointWrites + b.CheckpointWrites, DirSyncOps: a.DirSyncOps + b.DirSyncOps, DirSyncNanos: a.DirSyncNanos + b.DirSyncNanos,
	}
}

func parseEnvMiB(envVar string, defaultMiB int64, allowNegative bool) int64 {
	mb, err := strconv.ParseInt(strings.TrimSpace(os.Getenv(envVar)), 10, 64)
	if err != nil {
		return defaultMiB << 20
	}
	if mb < 0 {
		if allowNegative {
			return -1
		}
		return 0
	}
	return mb << 20
}
func nexumCacheBudgetBytesFromEnv() int64 {
	return parseEnvMiB(EnvNexumCacheMB, DefaultNexumCacheMB, true)
}
func nexumTotalCacheBudgetBytesFromEnv() int64 {
	return parseEnvMiB(EnvNexumTotalCacheMB, DefaultNexumTotalCacheMB, false)
}

func applyNexumCacheBudget(ns *NexumStores, totalBytes int64) {
	if ns == nil || totalBytes == 0 {
		return
	}
	set := func(fn func(int, int64), pct int64) {
		if totalBytes < 0 {
			fn(-1, 0)
		} else {
			fn(0, max(int64(1), totalBytes*pct/100))
		}
	}
	if ns.Protocols != nil {
		set(ns.Protocols.SetCacheLimits, 45)
	}
	if ns.Coordination != nil {
		set(ns.Coordination.SetCacheLimits, 25)
		set(ns.Coordination.SetGateCacheLimits, 5)
	}
	if ns.Accords != nil {
		set(ns.Accords.SetCacheLimits, 20)
	}
	if ns.Goals != nil {
		set(ns.Goals.SetCacheLimits, 5)
	}
}

func computeDynamicCacheFloor(totalCapBytes int64, activeSwarms int) int64 {
	return max(cacheRebalanceMinFloor, min(cacheRebalanceMaxFloor, totalCapBytes/int64(max(1, activeSwarms))))
}

func sqliteCachePagesToBytes(cachePages int, pageSize int64) int64 {
	if pageSize <= 0 {
		pageSize = sqliteDefaultPageSizeBytes
	}
	if cachePages < 0 {
		return -int64(cachePages) * 1024
	}
	return int64(max(0, cachePages)) * pageSize
}

type (
	StoreBackend interface {
		OpenSwarmStores(swarmID string) (*NexumStores, error)
	}
	DepthAwareStoreBackend interface {
		OpenSwarmStoresWithDepth(swarmID string, depth int) (*NexumStores, error)
	}
	leaseAwareStoreBackend interface {
		OpenSwarmStoresWithLease(swarmID string, depth int) (*NexumStores, *SwarmDBLease, error)
	}
	ShardedGoalStoreBackend interface {
		OpenSwarmStoresWithOptions(swarmID string, depth int, opts ShardedGoalStoreOptions) (*NexumStores, *SwarmDBLease, error)
	}
	swarmDBCloser      interface{ CloseSwarmDB(swarmID string) error }
	swarmDBOwnerBinder interface {
		BindSwarmDBOwner(swarmID, ownerSwarmID string) error
	}
)

func openSwarmStoresAtDepth(backend StoreBackend, swarmID string, depth int) (*NexumStores, error) {
	if da, ok := backend.(DepthAwareStoreBackend); ok {
		return da.OpenSwarmStoresWithDepth(swarmID, depth)
	}
	return backend.OpenSwarmStores(swarmID)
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

func openSwarmStoresWithOptionsAtDepth(backend StoreBackend, swarmID string, depth int, opts ShardedGoalStoreOptions) (*NexumStores, *SwarmDBLease, error) {
	if backend == nil {
		return nil, nil, errors.New("nil store backend")
	}
	if sb, ok := backend.(ShardedGoalStoreBackend); ok {
		return sb.OpenSwarmStoresWithOptions(swarmID, depth, opts)
	}
	stores, lease, err := openSwarmStoresWithLeaseAtDepth(backend, swarmID, depth)
	if err != nil {
		return nil, nil, err
	}
	if useSharded, sErr := resolveShardedGoalStoreEnabled(opts); sErr != nil || (useSharded && stores.ShardedGoals == nil) {
		_ = closeStoresLease(stores, lease)
		return nil, nil, cmp.Or(sErr, fmt.Errorf("store backend %T does not support ShardedGoalStoreOptions", backend))
	}
	return stores, lease, nil
}

type nexumStoreOpener struct {
	root, cleanID string
	ctx           context.Context
	write, read   *sql.DB
	dialect       nex.SQLDialect
	key           []byte
}

func openStoreStep[T any](errp *error, stage string, fn func() (*T, error)) *T {
	if *errp != nil {
		return nil
	}
	v, err := fn()
	if err != nil {
		*errp = fmt.Errorf("open %s store: %w", stage, err)
	}
	return v
}

func (o nexumStoreOpener) open(useSharded bool, shardTarget string, shardCfg nex.ShardedGoalStoreConfig) (*NexumStores, error) {
	var (
		goals        *nex.GoalStore
		protocols    *nex.ProtocolStore
		coord        *nex.CoordinationStore
		accords      *nex.AccordStore
		shardedGoals *nex.ShardedGoalStore
		err          error
	)
	if o.write != nil {
		goals = openStoreStep(&err, "goal", func() (*nex.GoalStore, error) {
			return nex.OpenSQLGoalStoreWithReadDB(o.ctx, o.write, o.read, o.dialect, o.cleanID+":goals", o.key)
		})
		protocols = openStoreStep(&err, "protocol", func() (*nex.ProtocolStore, error) {
			return nex.OpenSQLProtocolStoreWithReadDB(o.ctx, o.write, o.read, o.dialect, o.cleanID+":protocols", o.key)
		})
		coord = openStoreStep(&err, "coordination", func() (*nex.CoordinationStore, error) {
			return nex.OpenSQLCoordinationStoreWithReadDB(o.ctx, o.write, o.read, o.dialect, o.cleanID+":coordination", o.key, goals, protocols)
		})
		accords = openStoreStep(&err, "accord", func() (*nex.AccordStore, error) {
			return nex.OpenSQLAccordStoreWithReadDB(o.ctx, o.write, o.read, o.dialect, o.cleanID+":accords", o.key)
		})
		if useSharded {
			shardedGoals = openStoreStep(&err, "sharded goal", func() (*nex.ShardedGoalStore, error) {
				return nex.OpenSQLShardedGoalStoreWithReadDB(o.ctx, o.write, o.read, o.dialect, shardTarget, o.key, shardCfg)
			})
		}
	} else {
		goals = openStoreStep(&err, "goal", func() (*nex.GoalStore, error) { return nex.OpenGoalStore(filepath.Join(o.root, "goals"), o.key) })
		protocols = openStoreStep(&err, "protocol", func() (*nex.ProtocolStore, error) {
			return nex.OpenProtocolStore(filepath.Join(o.root, "protocols"), o.key)
		})
		coord = openStoreStep(&err, "coordination", func() (*nex.CoordinationStore, error) {
			return nex.OpenCoordinationStore(filepath.Join(o.root, "coordination"), o.key, goals, protocols)
		})
		accords = openStoreStep(&err, "accord", func() (*nex.AccordStore, error) { return nex.OpenAccordStore(filepath.Join(o.root, "accords"), o.key) })
		if useSharded {
			shardedGoals = openStoreStep(&err, "sharded goal", func() (*nex.ShardedGoalStore, error) {
				return nex.OpenLocalShardedGoalStore(shardTarget, o.key, shardCfg)
			})
		}
	}
	if err != nil {
		return nil, err
	}
	stores := &NexumStores{Goals: goals, ShardedGoals: shardedGoals, Protocols: protocols, Coordination: coord, Accords: accords}
	applyNexumCacheBudget(stores, nexumCacheBudgetBytesFromEnv())
	return stores, nil
}

func SQLiteLayoutFromEnv() string {
	if strings.EqualFold(strings.TrimSpace(os.Getenv(EnvSQLiteLayout)), SQLiteLayoutPerSwarm) {
		return SQLiteLayoutPerSwarm
	}
	return SQLiteLayoutPerTree
}

func readDBOwnerMarker(swarmDir string) (string, error) {
	p := filepath.Join(swarmDir, dbOwnerMarkerFile)
	raw, err := os.ReadFile(p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil
		}
		return "", fmt.Errorf("read db owner marker %q: %w", p, err)
	}
	owner := strings.TrimSpace(string(raw))
	if owner == "" || strings.ContainsAny(owner, "/\\\x00") || owner == "." || owner == ".." {
		return "", fmt.Errorf("invalid db owner marker %q in %q", owner, p)
	}
	return owner, nil
}

func bindBackendSwarmDBOwner(backend StoreBackend, childDir, childSwarmID, parentSwarmID, rootSwarmID string) error {
	binder, ok := backend.(swarmDBOwnerBinder)
	if !ok || backend == nil || childDir == "" || childSwarmID == "" {
		return nil
	}
	baseDir, ownerID := filepath.Dir(childDir), ""
	var candidates []string
	if rootSwarmID != "" && rootSwarmID != childSwarmID {
		candidates = append(candidates, rootSwarmID)
	}
	if parentSwarmID != "" && parentSwarmID != childSwarmID {
		if pOwner, err := readDBOwnerMarker(filepath.Join(baseDir, parentSwarmID)); err == nil && pOwner != "" && pOwner != childSwarmID {
			candidates = append(candidates, pOwner)
		}
		candidates = append(candidates, parentSwarmID)
	}
	for _, cand := range candidates {
		dir := filepath.Join(baseDir, cand)
		if ok, err := statSwarmArtifact(dir, "nexum.db", false); err == nil && ok {
			if mode, mErr := resolveSwarmBackendMode(dir, StoreBackendSQLite); mErr == nil && mode == StoreBackendSQLite {
				ownerID = cand
				break
			}
		}
	}
	if ownerID == "" {
		return nil
	}
	markerPath := filepath.Join(childDir, dbOwnerMarkerFile)
	if err := os.WriteFile(markerPath, []byte(ownerID+"\n"), 0o600); err != nil {
		return fmt.Errorf("write db owner marker %q: %w", markerPath, err)
	}
	return binder.BindSwarmDBOwner(childSwarmID, ownerID)
}

func closeBackendSwarmDB(backend StoreBackend, swarmID string) error {
	if c, ok := backend.(swarmDBCloser); ok && backend != nil {
		return c.CloseSwarmDB(swarmID)
	}
	return nil
}

func statSwarmArtifact(swarmDir, name string, expectDir bool) (bool, error) {
	p := filepath.Join(swarmDir, name)
	info, err := os.Stat(p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("stat %s %q: %w", name, p, err)
	}
	if info.IsDir() != expectDir {
		return false, fmt.Errorf("corrupt swarm dir %q: unexpected file/dir type for %q", swarmDir, p)
	}
	return expectDir || info.Size() > 0, nil
}

func resolveSwarmBackendMode(swarmDir, defaultMode string) (string, error) {
	if swarmDir = strings.TrimSpace(swarmDir); swarmDir == "" {
		return "", errors.New("resolveSwarmBackendMode: empty swarm directory")
	}
	normDefault := cmp.Or(strings.ToLower(strings.TrimSpace(defaultMode)), StoreBackendLocal)
	if normDefault != StoreBackendLocal && normDefault != StoreBackendSQLite && normDefault != StoreBackendPostgres {
		return "", fmt.Errorf("resolveSwarmBackendMode: unsupported default backend mode %q", defaultMode)
	}
	hasLocal, err := statSwarmArtifact(swarmDir, "nexum", true)
	if err != nil {
		return "", err
	}
	hasSQLite, err := statSwarmArtifact(swarmDir, "nexum.db", false)
	if err != nil {
		return "", err
	}
	if !hasSQLite {
		owner, ownerErr := readDBOwnerMarker(swarmDir)
		if ownerErr != nil {
			return "", ownerErr
		}
		hasSQLite = owner != ""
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

func requireSwarmBackendMode(swarmDir, wantMode, op string) error {
	mode, err := resolveSwarmBackendMode(swarmDir, wantMode)
	if err != nil {
		return err
	}
	if mode != wantMode {
		return fmt.Errorf("refusing to %s in %q: existing %s backend detected", op, swarmDir, mode)
	}
	return nil
}

func resolveConcreteBackend(backend StoreBackend, swarmDir, swarmID string) (string, *SQLStoreBackend, *LocalEncryptedBackend, error) {
	switch b := backend.(type) {
	case *autoDetectStoreBackend:
		dir := cmp.Or(swarmDir, filepath.Join(b.baseDir, swarmID))
		mode, err := resolveSwarmBackendMode(dir, b.DefaultMode())
		if err != nil {
			return "", nil, nil, err
		}
		if mode == StoreBackendLocal {
			return mode, nil, b.local, nil
		}
		if mode != StoreBackendSQLite {
			return "", nil, nil, fmt.Errorf("unsupported resolved backend mode %q for %q", mode, dir)
		}
		sb, err := b.ensureSQLiteBackend()
		return mode, sb, nil, err
	case *SQLStoreBackend:
		if b.dialect == nex.SQLDialectPostgres {
			return StoreBackendPostgres, b, nil, nil
		}
		if b.sharedDB == nil && swarmDir != "" {
			if err := requireSwarmBackendMode(swarmDir, StoreBackendSQLite, "open sqlite state"); err != nil {
				return "", nil, nil, err
			}
		}
		return StoreBackendSQLite, b, nil, nil
	case *LocalEncryptedBackend:
		return StoreBackendLocal, nil, b, nil
	default:
		return StoreBackendLocal, nil, nil, nil
	}
}

func firstNonEmptyEnv(keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
	}
	return ""
}

func DefaultStoreBackendFromEnv(swarmsRoot string, vaultKey []byte) (StoreBackend, error) {
	mode := strings.ToLower(strings.TrimSpace(os.Getenv(EnvStoreBackend)))
	switch mode {
	case StoreBackendLocal:
		return newAutoDetectStoreBackend(swarmsRoot, StoreBackendLocal, NewLocalEncryptedBackend(swarmsRoot, vaultKey), nil, vaultKey, ""), nil
	case "", StoreBackendSQLite:
		driver, dsn := strings.TrimSpace(os.Getenv(EnvSQLDriver)), ""
		if mode == StoreBackendSQLite {
			dsn = strings.TrimSpace(os.Getenv(EnvSQLDSN))
		}
		sqlBackend, err := NewSQLiteFileBackend(swarmsRoot, driver, dsn, vaultKey)
		if err != nil || dsn != "" {
			return sqlBackend, err
		}
		return newAutoDetectStoreBackend(swarmsRoot, StoreBackendSQLite, NewLocalEncryptedBackend(swarmsRoot, vaultKey), sqlBackend, vaultKey, driver), nil
	case StoreBackendPostgres:
		driver := cmp.Or(firstNonEmptyEnv(EnvPostgresDriver, EnvSQLDriver), detectRegisteredDriver([]string{DefaultPostgresDriver, "postgres", "pq"}))
		if driver == "" || !slices.Contains(sql.Drivers(), driver) {
			return nil, fmt.Errorf("NECTERE_STORE_BACKEND=postgres driver %q unavailable (registered: %v)", driver, sql.Drivers())
		}
		dsn := firstNonEmptyEnv(EnvPostgresDSN, EnvSQLDSN)
		if dsn == "" {
			return nil, fmt.Errorf("NECTERE_STORE_BACKEND=postgres requires %s (or %s)", EnvPostgresDSN, EnvSQLDSN)
		}
		db, err := sql.Open(driver, dsn)
		if err != nil {
			return nil, fmt.Errorf("open postgres store (%s): %w", driver, err)
		}
		var readDB *sql.DB
		if readDSN := strings.TrimSpace(os.Getenv(EnvPostgresReadDSN)); readDSN != "" {
			if readDB, err = sql.Open(driver, readDSN); err != nil {
				_ = db.Close()
				return nil, fmt.Errorf("open postgres read store (%s): %w", driver, err)
			}
		}
		b, err := NewSQLStoreBackendWithReadDB(db, readDB, nex.SQLDialectPostgres, vaultKey)
		if err != nil {
			_ = closeNonNilDBs(false, readDB, db)
			return nil, err
		}
		b.driver, b.dsn, b.ownsSharedDB, b.ownsSharedReadDB = driver, dsn, true, readDB != nil
		return b, nil
	default:
		return nil, fmt.Errorf("unsupported %s=%q (want local, sqlite, or postgres)", EnvStoreBackend, mode)
	}
}

type autoDetectStoreBackend struct {
	baseDir, defaultMode, sqlDriver string
	vaultKey                        []byte
	local                           *LocalEncryptedBackend
	mu                              sync.Mutex
	sqlite                          *SQLStoreBackend
}

var (
	_ StoreBackend           = (*autoDetectStoreBackend)(nil)
	_ DepthAwareStoreBackend = (*autoDetectStoreBackend)(nil)
	_ io.Closer              = (*autoDetectStoreBackend)(nil)
)

func newAutoDetectStoreBackend(baseDir, defaultMode string, local *LocalEncryptedBackend, sqlite *SQLStoreBackend, vaultKey []byte, sqlDriver string) *autoDetectStoreBackend {
	return &autoDetectStoreBackend{baseDir: baseDir, defaultMode: defaultMode, vaultKey: slices.Clone(vaultKey), sqlDriver: strings.TrimSpace(sqlDriver), local: local, sqlite: sqlite}
}
func (b *autoDetectStoreBackend) DefaultMode() string {
	if b == nil {
		return StoreBackendLocal
	}
	return b.defaultMode
}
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
	sb, err := NewSQLiteFileBackend(b.baseDir, b.sqlDriver, "", b.vaultKey)
	if err == nil {
		b.sqlite = sb
	}
	return sb, err
}
func (b *autoDetectStoreBackend) OpenSwarmStores(id string) (*NexumStores, error) {
	return b.OpenSwarmStoresWithDepth(id, 0)
}
func (b *autoDetectStoreBackend) OpenSwarmStoresWithLease(id string, d int) (*NexumStores, *SwarmDBLease, error) {
	return b.OpenSwarmStoresWithOptions(id, d, ShardedGoalStoreOptions{})
}
func (b *autoDetectStoreBackend) OpenSwarmStoresWithDepth(id string, d int) (*NexumStores, error) {
	stores, lease, err := b.OpenSwarmStoresWithOptions(id, d, ShardedGoalStoreOptions{})
	if lease != nil {
		_ = lease.Release()
	}
	return stores, err
}
func (b *autoDetectStoreBackend) OpenSwarmStoresWithOptions(swarmID string, depth int, opts ShardedGoalStoreOptions) (*NexumStores, *SwarmDBLease, error) {
	mode, sb, lb, err := resolveConcreteBackend(b, "", swarmID)
	if err != nil {
		return nil, nil, err
	}
	if mode == StoreBackendLocal {
		return lb.OpenSwarmStoresWithOptions(swarmID, depth, opts)
	}
	return sb.OpenSwarmStoresWithOptions(swarmID, depth, opts)
}
func (b *autoDetectStoreBackend) AcquireSwarmDB(swarmID string, depth int) (*SwarmDBLease, error) {
	mode, sb, _, err := resolveConcreteBackend(b, "", swarmID)
	if err != nil {
		return nil, err
	}
	if mode != StoreBackendSQLite {
		return nil, fmt.Errorf("swarm %q resolves to %s backend (no SQLite DB handle)", swarmID, mode)
	}
	return sb.AcquireSwarmDB(swarmID, depth)
}
func (b *autoDetectStoreBackend) AcquireExistingSwarmDB(swarmID string) (*SwarmDBLease, bool) {
	if sb := b.SQLBackend(); sb != nil {
		return sb.AcquireExistingSwarmDB(swarmID)
	}
	return nil, false
}
func (b *autoDetectStoreBackend) BindSwarmDBOwner(swarmID, ownerSwarmID string) error {
	sb, err := b.ensureSQLiteBackend()
	if err != nil {
		return err
	}
	return sb.BindSwarmDBOwner(swarmID, ownerSwarmID)
}
func (b *autoDetectStoreBackend) CloseSwarmDB(swarmID string) error {
	if sb := b.SQLBackend(); sb != nil {
		return sb.CloseSwarmDB(swarmID)
	}
	return nil
}
func (b *autoDetectStoreBackend) Close() error {
	if sb := b.SQLBackend(); sb != nil {
		return sb.Close()
	}
	return nil
}

type LocalEncryptedBackend struct {
	baseDir  string
	vaultKey []byte
}

var (
	_ StoreBackend           = (*LocalEncryptedBackend)(nil)
	_ DepthAwareStoreBackend = (*LocalEncryptedBackend)(nil)
)

func NewLocalEncryptedBackend(baseDir string, vaultKey []byte) *LocalEncryptedBackend {
	return &LocalEncryptedBackend{baseDir: baseDir, vaultKey: slices.Clone(vaultKey)}
}
func (b *LocalEncryptedBackend) OpenSwarmStores(id string) (*NexumStores, error) {
	s, _, err := b.OpenSwarmStoresWithOptions(id, 0, ShardedGoalStoreOptions{})
	return s, err
}
func (b *LocalEncryptedBackend) OpenSwarmStoresWithDepth(id string, _ int) (*NexumStores, error) {
	return b.OpenSwarmStores(id)
}
func (b *LocalEncryptedBackend) OpenSwarmStoresWithOptions(swarmID string, _ int, opts ShardedGoalStoreOptions) (*NexumStores, *SwarmDBLease, error) {
	swarmDir := filepath.Join(b.baseDir, swarmID)
	if err := requireSwarmBackendMode(swarmDir, StoreBackendLocal, "open local encrypted store"); err != nil {
		return nil, nil, err
	}
	useSharded, shardCfg, err := resolveShardedGoalOpts(opts)
	if err != nil {
		return nil, nil, err
	}
	root := filepath.Join(swarmDir, "nexum")
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, nil, fmt.Errorf("mkdir nexum root for %q: %w", swarmID, err)
	}
	stores, err := (nexumStoreOpener{root: root, key: b.vaultKey}).open(useSharded, cmp.Or(strings.TrimSpace(opts.Dir), filepath.Join(root, "sharded_goals")), shardCfg)
	return stores, nil, err
}

type sqlHandleSchemaCache struct {
	mu          sync.RWMutex
	tableExists map[string]bool
	tableCols   map[string]map[string]bool
}

func newSQLHandleSchemaCache() *sqlHandleSchemaCache {
	return &sqlHandleSchemaCache{tableExists: make(map[string]bool, 8), tableCols: make(map[string]map[string]bool, 2)}
}
func (c *sqlHandleSchemaCache) markInitialized() {
	if c == nil {
		return
	}
	c.mu.Lock()
	for _, tbl := range []string{"swarm_meta", "swarm_members", "swarm_tasks", "swarm_accords", "board_entries", "blackboard_entries", "blackboard_files"} {
		c.tableExists[tbl] = true
	}
	cols := make(map[string]bool, 10)
	for _, col := range []string{"swarm_id", "name", "conv_id", "role", "state", "last_read_seq", "last_seen_seq", "fork_source_conv_id", "fork_root_conv_id", "member_json"} {
		cols[col] = true
	}
	c.tableCols["swarm_members"] = cols
	c.mu.Unlock()
}

type swarmDBHandle struct {
	swarmID, dbPath                                 string
	depth, cachePages, defaultCachePages, inFlight  int
	ready                                           chan struct{}
	readyDone, pageSizeProbed, stateSchemaInit      bool
	closing, closed                                 bool
	writeDB, readDB                                 *sql.DB
	cacheMu, schemaMu                               sync.Mutex
	pageSizeBytes, lastPageCount, lastPageProbeNano int64
	schemaCache                                     *sqlHandleSchemaCache
}

func (h *swarmDBHandle) isLive() bool {
	return h != nil && h.readyDone && !h.closing && !h.closed && h.writeDB != nil
}
func (h *swarmDBHandle) uniqueDBs() []*sql.DB {
	if h == nil {
		return nil
	}
	var dbs []*sql.DB
	if h.writeDB != nil {
		dbs = append(dbs, h.writeDB)
	}
	if h.readDB != nil && h.readDB != h.writeDB {
		dbs = append(dbs, h.readDB)
	}
	return dbs
}

func (h *swarmDBHandle) openConnsCount() int {
	conns := 0
	for _, db := range h.uniqueDBs() {
		conns += db.Stats().OpenConnections
	}
	return conns
}
func (h *swarmDBHandle) ensureCachePagesLocked() (cachePages, defPages int) {
	h.defaultCachePages = cmp.Or(h.defaultCachePages, sqliteCachePagesForDepth(h.depth))
	h.cachePages = cmp.Or(h.cachePages, h.defaultCachePages)
	return h.cachePages, h.defaultCachePages
}

func (h *swarmDBHandle) pageCacheStatsWithMode(allowCached bool) (estBytes, capBytes int64, openConns int) {
	if openConns = h.openConnsCount(); openConns <= 0 {
		return 0, 0, 0
	}
	nowNano := time.Now().UnixNano()
	h.cacheMu.Lock()
	cachePages, _ := h.ensureCachePagesLocked()
	pageSize, probed, pageCount, lastProbe := h.pageSizeBytes, h.pageSizeProbed, h.lastPageCount, h.lastPageProbeNano
	h.cacheMu.Unlock()

	if !allowCached || pageCount <= 0 || !probed || pageSize <= 0 || (nowNano-lastProbe) >= int64(sqlitePageCountCacheTTL) {
		if db := cmp.Or(h.readDB, h.writeDB); db != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			var ps, pc int64
			if (!probed || pageSize <= 0) && db.QueryRowContext(ctx, "PRAGMA page_size;").Scan(&ps) == nil && ps > 0 {
				pageSize = ps
			}
			probed = true
			if db.QueryRowContext(ctx, "PRAGMA page_count;").Scan(&pc) == nil && pc > 0 {
				pageCount = pc
			}
			cancel()
		}
		if pageSize <= 0 {
			pageSize = sqliteDefaultPageSizeBytes
		}
		h.cacheMu.Lock()
		h.pageSizeBytes, h.pageSizeProbed = pageSize, probed
		if pageCount > 0 {
			h.lastPageCount, h.lastPageProbeNano = pageCount, nowNano
		}
		h.cacheMu.Unlock()
	}
	perConnCap := sqliteCachePagesToBytes(cachePages, pageSize)
	capBytes = perConnCap * int64(openConns)
	if pageCount <= 0 {
		return 0, capBytes, openConns
	}
	perConnEst := pageCount * pageSize
	if perConnCap > 0 && perConnEst > perConnCap {
		perConnEst = perConnCap
	}
	return perConnEst * int64(openConns), capBytes, openConns
}

func (h *swarmDBHandle) applyPageCacheBudget(targetTotalBytes int64) (int64, int64) {
	if h == nil {
		return 0, 0
	}
	effConns := max(1, h.openConnsCount())
	h.cacheMu.Lock()
	oldPages, defPages := h.ensureCachePagesLocked()
	h.cacheMu.Unlock()

	perConnKiB := max(-int64(sqliteMinCachePages), (targetTotalBytes/int64(effConns))/1024)
	if maxKiB := -int64(defPages); maxKiB > 0 && perConnKiB > maxKiB {
		perConnKiB = maxKiB
	}
	newPages := -int(perConnKiB)
	shrinking, pragmaCache := newPages > oldPages, fmt.Sprintf("PRAGMA cache_size = %d;", newPages)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	for _, db := range h.uniqueDBs() {
		_, _ = db.ExecContext(ctx, pragmaCache)
		if shrinking {
			_, _ = db.ExecContext(ctx, "PRAGMA shrink_memory;")
		}
	}
	cancel()
	h.cacheMu.Lock()
	h.cachePages = newPages
	h.cacheMu.Unlock()
	est, capB, _ := h.pageCacheStatsWithMode(false)
	return est, capB
}

func (h *swarmDBHandle) closeDBsWithMode(passiveOnly bool) error {
	if h == nil {
		return nil
	}
	var firstErr error
	if h.readDB != nil && h.readDB != h.writeDB {
		firstErr = h.readDB.Close()
	}
	clearSQLDBSchemaCache(h.readDB)
	if h.writeDB != nil {
		needCK := h.dbPath == ""
		if !needCK {
			if info, err := os.Stat(h.dbPath + "-wal"); err == nil && info.Size() > 0 {
				needCK = true
			}
		}
		if needCK {
			timeout, mode := 2*time.Second, "TRUNCATE"
			if passiveOnly {
				timeout, mode = 500*time.Millisecond, "PASSIVE"
			}
			ckCtx, ckCancel := context.WithTimeout(context.Background(), timeout)
			_, _ = h.writeDB.ExecContext(ckCtx, "PRAGMA wal_checkpoint("+mode+");")
			ckCancel()
		}
		firstErr = cmp.Or(firstErr, closeNonNilDBs(true, h.writeDB))
	}
	return firstErr
}

// SwarmDBLease represents one ref-counted active claim on a swarm's SQLite pools.
type SwarmDBLease struct {
	backend                *SQLStoreBackend
	handle                 *swarmDBHandle
	sharedDB, sharedReadDB *sql.DB
	dialect                nex.SQLDialect
	depth                  int
	released               atomic.Bool
}

func (l *SwarmDBLease) Dialect() nex.SQLDialect {
	if l != nil && l.dialect != "" {
		return l.dialect
	}
	if l != nil && l.backend != nil && l.backend.dialect != "" {
		return l.backend.dialect
	}
	return nex.SQLDialectSQLite
}
func (l *SwarmDBLease) WriteDB() *sql.DB {
	if l == nil {
		return nil
	}
	if l.handle != nil && l.sharedDB == nil {
		return l.handle.writeDB
	}
	return l.sharedDB
}
func (l *SwarmDBLease) ReadDB() *sql.DB {
	if l == nil {
		return nil
	}
	if db := cmp.Or(l.sharedReadDB, l.sharedDB); db != nil {
		return db
	}
	if l.handle != nil {
		return cmp.Or(l.handle.readDB, l.handle.writeDB)
	}
	return nil
}
func (l *SwarmDBLease) Depth() int {
	if l == nil {
		return 0
	}
	if l.handle != nil {
		return l.handle.depth
	}
	return l.depth
}

func (l *SwarmDBLease) EnsureStateSchema(ctx context.Context) error {
	if l == nil || l.WriteDB() == nil {
		return errors.New("swarm db lease has nil writeDB")
	}
	writeDB, dialect := l.WriteDB(), l.Dialect()
	if l.handle == nil && l.backend == nil {
		return initSQLStateSchemaForDialect(ctx, writeDB, dialect)
	}
	mu, done := &sync.Mutex{}, new(bool)
	if l.handle != nil {
		mu, done = &l.handle.schemaMu, &l.handle.stateSchemaInit
	} else {
		mu, done = &l.backend.sharedSchemaMu, &l.backend.sharedStateSchemaInit
	}
	mu.Lock()
	defer mu.Unlock()
	if *done {
		return nil
	}
	if err := initSQLStateSchemaForDialect(ctx, writeDB, dialect); err != nil {
		return err
	}
	*done = true
	if l.handle != nil {
		l.handle.schemaCache = cmp.Or(l.handle.schemaCache, newSQLHandleSchemaCache())
		l.handle.schemaCache.markInitialized()
	}
	return nil
}

func (l *SwarmDBLease) Release() error {
	if l == nil || !l.released.CompareAndSwap(false, true) || l.sharedDB != nil || l.handle == nil || l.backend == nil {
		return nil
	}
	return l.backend.releaseHandle(l.handle)
}
func (l *SwarmDBLease) PageCacheStats() (int64, int64, int) {
	if l == nil || l.handle == nil {
		return 0, 0, 0
	}
	return l.handle.pageCacheStatsWithMode(false)
}
func (l *SwarmDBLease) CachedPageCacheStats() (int64, int64, int) {
	if l == nil || l.handle == nil {
		return 0, 0, 0
	}
	return l.handle.pageCacheStatsWithMode(true)
}
func (l *SwarmDBLease) ApplyPageCacheBudget(targetTotalBytes int64) (int64, int64) {
	if l == nil || l.handle == nil {
		return 0, 0
	}
	return l.handle.applyPageCacheBudget(targetTotalBytes)
}

type SQLStoreBackend struct {
	mu, sharedSchemaMu             sync.Mutex
	baseDir, driver, dsn           string
	dialect                        nex.SQLDialect
	vaultKey                       []byte
	sharedDB, sharedReadDB         *sql.DB
	ownsSharedDB, ownsSharedReadDB bool
	closed, sharedStateSchemaInit  bool
	handles                        map[string]*swarmDBHandle
	dbOwners                       map[string]string
}

var (
	_ StoreBackend           = (*SQLStoreBackend)(nil)
	_ DepthAwareStoreBackend = (*SQLStoreBackend)(nil)
	_ io.Closer              = (*SQLStoreBackend)(nil)
)

func (b *SQLStoreBackend) Dialect() nex.SQLDialect {
	if b == nil || b.dialect == "" {
		return nex.SQLDialectSQLite
	}
	return b.dialect
}
func (b *SQLStoreBackend) SharedReadDB() *sql.DB {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sharedReadDB
}

func configureSQLiteWritePool(db *sql.DB) error {
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, pragma := range SQLiteWALPragmas {
		if _, err := db.ExecContext(ctx, pragma); err != nil {
			return fmt.Errorf("apply SQLite pragma %q: %w", pragma, err)
		}
	}
	return nil
}

func NewSQLStoreBackend(db *sql.DB, dialect nex.SQLDialect, vaultKey []byte) (*SQLStoreBackend, error) {
	return NewSQLStoreBackendWithReadDB(db, nil, dialect, vaultKey)
}

func NewSQLStoreBackendWithReadDB(db, readDB *sql.DB, dialect nex.SQLDialect, vaultKey []byte) (*SQLStoreBackend, error) {
	if db == nil || len(vaultKey) != 32 {
		return nil, errors.New("sql store backend requires non-nil *sql.DB and 32-byte AES-256 key")
	}
	dialect = cmp.Or(dialect, nex.SQLDialectSQLite)
	if dialect == nex.SQLDialectSQLite {
		if err := configureSQLiteWritePool(db); err != nil {
			return nil, err
		}
	}
	return &SQLStoreBackend{dialect: dialect, vaultKey: slices.Clone(vaultKey), sharedDB: db, sharedReadDB: readDB, handles: make(map[string]*swarmDBHandle)}, nil
}

func openSQLPool(driver, dsn string, maxOpen, maxIdle int, idleTime, pingTimeout time.Duration) (*sql.DB, error) {
	db, err := sql.Open(driver, dsn)
	if err != nil {
		return nil, fmt.Errorf("sql.Open(%q): %w", driver, err)
	}
	db.SetMaxOpenConns(maxOpen)
	db.SetMaxIdleConns(maxIdle)
	if idleTime > 0 {
		db.SetConnMaxIdleTime(idleTime)
	}
	ctx, cancel := context.WithTimeout(context.Background(), pingTimeout)
	err = db.PingContext(ctx)
	cancel()
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

func connIdleForDepth(depth int) time.Duration {
	if depth > 0 {
		return sqliteChildConnMaxIdleTime
	}
	return 0
}

func openSQLiteReadPool(driver, dbPath string, depth int, pingTimeout time.Duration) (*sql.DB, error) {
	readDSN, err := sqliteReadURI(dbPath, depth)
	if err != nil {
		return nil, err
	}
	maxConns := sqliteRootReadMaxOpenConns
	if depth > 0 {
		maxConns = sqliteChildReadMaxOpenConns
	}
	return openSQLPool(driver, readDSN, maxConns, maxConns, connIdleForDepth(depth), pingTimeout)
}

func NewSQLiteFileBackend(baseDir, driverName, dsn string, vaultKey []byte) (*SQLStoreBackend, error) {
	if len(vaultKey) != 32 {
		return nil, errors.New("sqlite store backend requires 32-byte AES-256 key")
	}
	driver := cmp.Or(strings.TrimSpace(driverName), detectRegisteredDriver([]string{"sqlite", "sqlite3", "sqlite_wal"}))
	if driver == "" || !slices.Contains(sql.Drivers(), driver) {
		return nil, fmt.Errorf("sql driver %q unavailable for %s (available: %v)", driver, EnvSQLDriver, sql.Drivers())
	}
	b := &SQLStoreBackend{baseDir: baseDir, driver: driver, dsn: strings.TrimSpace(dsn), dialect: nex.SQLDialectSQLite, vaultKey: slices.Clone(vaultKey), handles: make(map[string]*swarmDBHandle)}
	if b.dsn != "" {
		db, err := b.openSQLiteDB(b.dsn)
		if err != nil {
			return nil, err
		}
		b.sharedDB, b.ownsSharedDB = db, true
		if b.driver == "sqlite" {
			if dbPath := sqlitePathFromDSN(b.dsn); dbPath != "" && !strings.EqualFold(dbPath, ":memory:") {
				if rdb, rErr := openSQLiteReadPool(b.driver, dbPath, 0, 5*time.Second); rErr == nil {
					b.sharedReadDB, b.ownsSharedReadDB = rdb, true
				}
			}
		}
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

func sqliteCachePagesForDepth(depth int) int {
	if depth > 0 {
		return sqliteChildCachePages
	}
	return sqliteRootCachePages
}

func sqliteURIWithQuery(dbPath, rawQuery string) (string, error) {
	absPath, err := filepath.Abs(dbPath)
	if err != nil {
		return "", fmt.Errorf("abs sqlite path %q: %w", dbPath, err)
	}
	slashPath := filepath.ToSlash(absPath)
	if !strings.HasPrefix(slashPath, "/") {
		slashPath = "/" + slashPath
	}
	return (&url.URL{Scheme: "file", Path: slashPath, RawQuery: rawQuery}).String(), nil
}
func sqliteWriteURI(dbPath string, depth int) (string, error) {
	return sqliteURIWithQuery(dbPath, fmt.Sprintf("_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)&_pragma=temp_store(MEMORY)&_pragma=cache_size(%d)", sqliteCachePagesForDepth(depth)))
}
func sqliteReadURI(dbPath string, depth int) (string, error) {
	return sqliteURIWithQuery(dbPath, fmt.Sprintf("mode=ro&_pragma=busy_timeout(5000)&_pragma=temp_store(MEMORY)&_pragma=cache_size(%d)&_pragma=query_only(ON)", sqliteCachePagesForDepth(depth)))
}

func (b *SQLStoreBackend) openSQLiteDB(dsn string) (*sql.DB, error) {
	db, err := sql.Open(b.driver, dsn)
	if err != nil {
		return nil, fmt.Errorf("sql.Open(%q, %q): %w", b.driver, dsn, err)
	}
	if err := configureSQLiteWritePool(db); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

func (b *SQLStoreBackend) openPerSwarmPools(swarmID string, depth int) (*sql.DB, *sql.DB, error) {
	depth = max(0, depth)
	swarmDir := filepath.Join(b.baseDir, swarmID)
	if err := requireSwarmBackendMode(swarmDir, StoreBackendSQLite, "create nexum.db"); err != nil {
		return nil, nil, err
	}
	if err := os.MkdirAll(swarmDir, 0o700); err != nil {
		return nil, nil, fmt.Errorf("mkdir sqlite swarm dir for %q: %w", swarmID, err)
	}
	dbPath := filepath.Join(swarmDir, "nexum.db")
	if b.driver != "sqlite" {
		db, err := b.openSQLiteDB(dbPath)
		return db, db, err
	}
	writeDSN, err := sqliteWriteURI(dbPath, depth)
	if err != nil {
		return nil, nil, err
	}
	writeDB, err := openSQLPool(b.driver, writeDSN, 1, 1, connIdleForDepth(depth), 10*time.Second)
	if err != nil {
		return nil, nil, fmt.Errorf("open sqlite writeDB for %q: %w", swarmID, err)
	}
	_ = os.Chmod(dbPath, 0o600)
	readDB, err := openSQLiteReadPool(b.driver, dbPath, depth, 10*time.Second)
	if err != nil {
		_ = writeDB.Close()
		return nil, nil, fmt.Errorf("open sqlite readDB for %q: %w", swarmID, err)
	}
	return writeDB, readDB, nil
}

func (b *SQLStoreBackend) BindSwarmDBOwner(swarmID, ownerSwarmID string) error {
	if b == nil || swarmID == "" || ownerSwarmID == "" || swarmID == ownerSwarmID {
		return nil
	}
	b.mu.Lock()
	if b.dbOwners == nil {
		b.dbOwners = make(map[string]string)
	}
	b.dbOwners[swarmID] = ownerSwarmID
	b.mu.Unlock()
	return nil
}

func (b *SQLStoreBackend) resolveDBOwnerLocked(swarmID string, depth int) (string, int) {
	if b == nil || swarmID == "" || b.baseDir == "" {
		return swarmID, depth
	}
	if owner := b.dbOwners[swarmID]; owner != "" && owner != swarmID {
		return owner, 0
	}
	childDir := filepath.Join(b.baseDir, swarmID)
	if info, err := os.Stat(filepath.Join(childDir, "nexum.db")); err == nil && !info.IsDir() && info.Size() > 0 {
		return swarmID, depth
	}
	if owner, err := readDBOwnerMarker(childDir); err == nil && owner != "" && owner != swarmID {
		if b.dbOwners == nil {
			b.dbOwners = make(map[string]string)
		}
		b.dbOwners[swarmID] = owner
		return owner, 0
	}
	return swarmID, depth
}

func (b *SQLStoreBackend) OpenHandleCount() int {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for _, h := range b.handles {
		if h != nil && !h.closing && !h.closed {
			n++
		}
	}
	return n
}

func (b *SQLStoreBackend) acquireLiveLeaseLocked(swarmID string, depth int) (*SwarmDBLease, chan struct{}, bool) {
	if b.closed {
		return nil, nil, false
	}
	if b.sharedDB != nil {
		return &SwarmDBLease{backend: b, sharedDB: b.sharedDB, sharedReadDB: b.sharedReadDB, dialect: b.dialect, depth: depth}, nil, true
	}
	ownerID, _ := b.resolveDBOwnerLocked(swarmID, depth)
	if h := b.handles[ownerID]; h != nil {
		if !h.readyDone {
			return nil, h.ready, false
		}
		if h.isLive() {
			h.inFlight++
			return &SwarmDBLease{backend: b, handle: h, dialect: b.dialect, depth: h.depth}, nil, true
		}
	}
	return nil, nil, false
}

func (b *SQLStoreBackend) AcquireSwarmDB(swarmID string, depth int) (*SwarmDBLease, error) {
	if b == nil {
		return nil, errors.New("nil SQLStoreBackend")
	}
	depth = max(0, depth)
	for {
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			return nil, errors.New("sql store backend is closed")
		}
		if lease, waitCh, ok := b.acquireLiveLeaseLocked(swarmID, depth); ok {
			b.mu.Unlock()
			return lease, nil
		} else if waitCh != nil {
			b.mu.Unlock()
			<-waitCh
			continue
		}
		ownerID, openDepth := b.resolveDBOwnerLocked(swarmID, depth)
		var dbPath string
		if b.baseDir != "" && ownerID != "" {
			dbPath = filepath.Join(b.baseDir, ownerID, "nexum.db")
		}
		pages := sqliteCachePagesForDepth(openDepth)
		h := &swarmDBHandle{
			swarmID: ownerID, depth: openDepth, dbPath: dbPath, ready: make(chan struct{}),
			cachePages: pages, defaultCachePages: pages, pageSizeBytes: sqliteDefaultPageSizeBytes, schemaCache: newSQLHandleSchemaCache(),
		}
		b.handles[ownerID] = h
		b.mu.Unlock()

		writeDB, readDB, err := b.openPerSwarmPools(ownerID, openDepth)
		b.mu.Lock()
		h.writeDB, h.readDB, h.readyDone = writeDB, readDB, true
		if err != nil || b.closed {
			h.closing, h.closed = true, true
			if b.handles[ownerID] == h {
				delete(b.handles, ownerID)
			}
			close(h.ready)
			b.mu.Unlock()
			if err != nil {
				return nil, err
			}
			_ = h.closeDBsWithMode(false)
			return nil, errors.New("sql store backend is closed")
		}
		h.inFlight = 1
		dialect := b.dialect
		close(h.ready)
		b.mu.Unlock()
		return &SwarmDBLease{backend: b, handle: h, dialect: dialect, depth: h.depth}, nil
	}
}

func (b *SQLStoreBackend) AcquireExistingSwarmDB(swarmID string) (*SwarmDBLease, bool) {
	if b == nil {
		return nil, false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	lease, _, ok := b.acquireLiveLeaseLocked(swarmID, 0)
	return lease, ok
}

func (b *SQLStoreBackend) closeRetiredHandle(h *swarmDBHandle, onLock func() bool) error {
	if b == nil || h == nil {
		return nil
	}
	b.mu.Lock()
	shouldClose := onLock()
	if shouldClose {
		if b.handles[h.swarmID] == h {
			delete(b.handles, h.swarmID)
		}
		shouldClose = h.readyDone && h.inFlight == 0 && !h.closed
		if shouldClose {
			h.closed = true
		}
	}
	b.mu.Unlock()
	if shouldClose {
		return h.closeDBsWithMode(false)
	}
	return nil
}

func (b *SQLStoreBackend) releaseHandle(h *swarmDBHandle) error {
	return b.closeRetiredHandle(h, func() bool {
		if h.inFlight > 0 {
			h.inFlight--
		}
		return h.closing
	})
}

func (b *SQLStoreBackend) CloseSwarmDB(swarmID string) error {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	if b.sharedDB != nil {
		b.mu.Unlock()
		return nil
	}
	ownerID, _ := b.resolveDBOwnerLocked(swarmID, 0)
	h := b.handles[ownerID]
	b.mu.Unlock()
	if h == nil {
		return nil
	}
	return b.closeRetiredHandle(h, func() bool {
		if ownerID != swarmID && h.inFlight > 1 {
			return false
		}
		h.closing = true
		return true
	})
}

func (b *SQLStoreBackend) HasOpenSwarmDB(swarmID string) bool {
	if b == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.sharedDB != nil {
		return true
	}
	ownerID, _ := b.resolveDBOwnerLocked(swarmID, 0)
	h := b.handles[ownerID]
	return h != nil && h.readyDone && !h.closing && !h.closed
}

func (b *SQLStoreBackend) OpenSwarmStores(id string) (*NexumStores, error) {
	return b.OpenSwarmStoresWithDepth(id, 0)
}
func (b *SQLStoreBackend) OpenSwarmStoresWithLease(id string, d int) (*NexumStores, *SwarmDBLease, error) {
	return b.OpenSwarmStoresWithOptions(id, d, ShardedGoalStoreOptions{})
}
func (b *SQLStoreBackend) OpenSwarmStoresWithDepth(swarmID string, depth int) (*NexumStores, error) {
	stores, lease, err := b.OpenSwarmStoresWithLease(swarmID, depth)
	if lease != nil {
		_ = lease.Release()
	}
	return stores, err
}

func (b *SQLStoreBackend) acquireCleanDBs(swarmID string, depth int) (string, *SwarmDBLease, *sql.DB, *sql.DB, error) {
	cleanID := sanitizeSQLNamespacePrefix(swarmID)
	if cleanID == "" {
		return "", nil, nil, nil, fmt.Errorf("invalid swarmID %q for SQLStoreBackend", swarmID)
	}
	lease, err := b.AcquireSwarmDB(swarmID, depth)
	if err != nil {
		return "", nil, nil, nil, err
	}
	writeDB, readDB := lease.WriteDB(), lease.ReadDB()
	if readDB == writeDB {
		readDB = nil
	}
	return cleanID, lease, writeDB, readDB, nil
}

func (b *SQLStoreBackend) OpenSwarmStoresWithOptions(swarmID string, depth int, opts ShardedGoalStoreOptions) (*NexumStores, *SwarmDBLease, error) {
	useSharded, shardCfg, err := resolveShardedGoalOpts(opts)
	if err != nil {
		return nil, nil, err
	}
	cleanID, lease, writeDB, nexReadDB, err := b.acquireCleanDBs(swarmID, depth)
	if err != nil {
		return nil, nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	stores, err := (nexumStoreOpener{cleanID: cleanID, ctx: ctx, write: writeDB, read: nexReadDB, dialect: b.dialect, key: b.vaultKey}).
		open(useSharded, cmp.Or(strings.TrimSpace(opts.Namespace), cleanID+":sharded_goals"), shardCfg)
	if err != nil {
		_ = lease.Release()
		return nil, nil, fmt.Errorf("open sql %w", err)
	}
	return stores, lease, nil
}

func (b *SQLStoreBackend) OpenSQLContractStore(ctx context.Context, swarmID, namespace string) (*nex.Store, *SwarmDBLease, error) {
	cleanID, lease, writeDB, nexReadDB, err := b.acquireCleanDBs(swarmID, 0)
	if err != nil {
		return nil, nil, err
	}
	st, err := nex.OpenSQLStoreWithReadDB(ctx, writeDB, nexReadDB, b.dialect, cmp.Or(sanitizeSQLNamespacePrefix(namespace), cleanID+":contracts"), b.vaultKey)
	if err != nil {
		_ = lease.Release()
		return nil, nil, fmt.Errorf("open sql contract store: %w", err)
	}
	return st, lease, nil
}

func (b *SQLStoreBackend) Close() error {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	b.closed = true
	var toClose []*swarmDBHandle
	for id, h := range b.handles {
		delete(b.handles, id)
		if h != nil {
			h.closing = true
			if h.readyDone && h.inFlight == 0 && !h.closed {
				h.closed = true
				toClose = append(toClose, h)
			}
		}
	}
	var shared, sharedRead *sql.DB
	if b.ownsSharedDB && b.sharedDB != nil {
		shared, b.sharedDB = b.sharedDB, nil
	}
	if b.ownsSharedReadDB && b.sharedReadDB != nil {
		sharedRead, b.sharedReadDB = b.sharedReadDB, nil
	}
	b.mu.Unlock()

	var firstErr error
	for _, h := range toClose {
		firstErr = cmp.Or(firstErr, h.closeDBsWithMode(true))
	}
	return cmp.Or(firstErr, closeNonNilDBs(true, sharedRead, shared))
}

func sanitizeSQLNamespacePrefix(s string) string {
	if s = strings.TrimSpace(strings.ReplaceAll(s, "/", "-")); len(s) > 100 {
		return s[:100]
	}
	return s
}

// --- Ref-counted per-swarm NexumStores & Option B3 global LRA cache rebalancer ---

func (m *Manager) snapshotLiveSwarms() []*liveSwarm {
	m.mu.RLock()
	swarms := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		if ls != nil {
			swarms = append(swarms, ls)
		}
	}
	m.mu.RUnlock()
	return swarms
}

func (m *Manager) tryAcquireResidentStores(ls *liveSwarm) (*NexumStores, *sqlStateStore, func(), bool) {
	return m.acquireResident(ls, false)
}

func (m *Manager) acquireResident(ls *liveSwarm, triggerRebalance bool) (*NexumStores, *sqlStateStore, func(), bool) {
	if m == nil || ls == nil {
		return nil, nil, nil, false
	}
	ls.storesMu.Lock()
	if ls.stores == nil {
		ls.storesMu.Unlock()
		return nil, nil, nil, false
	}
	ls.storesRefs++
	stores, sqlSt := ls.stores, ls.sqlState
	ls.storesMu.Unlock()
	return stores, sqlSt, m.makeStoreReleaseFn(ls, stores, triggerRebalance), true
}

func (m *Manager) acquireSwarmStores(ls *liveSwarm) (*NexumStores, *sqlStateStore, func(), error) {
	if m == nil || ls == nil {
		return nil, nil, nil, errors.New("acquireSwarmStores: nil manager or swarm")
	}
	if stores, sqlSt, rel, ok := m.acquireResident(ls, true); ok {
		return stores, sqlSt, rel, nil
	}
	stores, lease, err := openSwarmStoresWithLeaseAtDepth(m.backend, ls.swarmID, ls.depth)
	if err != nil {
		return nil, nil, nil, err
	}
	if capBytes := m.nexumCacheBytesPerSwarm; capBytes != 0 {
		applyNexumCacheBudget(stores, capBytes)
	}
	ls.storesMu.Lock()
	if ls.stores != nil {
		ls.storesRefs++
		existing, sqlSt := ls.stores, ls.sqlState
		ls.storesMu.Unlock()
		_ = closeStoresLease(stores, lease)
		return existing, sqlSt, m.makeStoreReleaseFn(ls, existing, true), nil
	}
	ls.stores, ls.storesLease, ls.storesCapBytes = stores, lease, max(int64(0), m.nexumCacheBytesPerSwarm)
	if !ls.active.Load() {
		ls.releaseOnIdle = true
	}
	ls.storesRefs++
	sqlSt := ls.sqlState
	ls.storesMu.Unlock()
	return stores, sqlSt, m.makeStoreReleaseFn(ls, stores, true), nil
}

func closeDetachedStores(m *Manager, ls *liveSwarm, stores *NexumStores, lease *SwarmDBLease) error {
	err := closeStoresLease(stores, lease)
	if prev := ls.lastCheckedCacheBytes.Swap(0); prev != 0 {
		adjustManagerCacheTotal(m, -prev)
	}
	return err
}

func detachResidentStoresLocked(m *Manager, ls *liveSwarm) (*NexumStores, *SwarmDBLease) {
	lease, stores := ls.storesLease, ls.stores
	ls.storesLease, ls.stores, ls.storesClosing, ls.storesCapBytes = nil, nil, false, 0
	if lease != nil {
		_ = closeBackendSwarmDB(m.backend, ls.swarmID)
	}
	return stores, lease
}

func (m *Manager) makeStoreReleaseFn(ls *liveSwarm, stores *NexumStores, triggerRebalance bool) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			var storesToClose *NexumStores
			var leaseToRelease *SwarmDBLease
			ls.storesMu.Lock()
			if ls.storesRefs > 0 {
				ls.storesRefs--
			}
			closedNow := (ls.storesClosing || ls.releaseOnIdle) && ls.storesRefs == 0
			if closedNow {
				storesToClose, leaseToRelease = detachResidentStoresLocked(m, ls)
			}
			ls.storesMu.Unlock()
			if closedNow {
				_ = closeDetachedStores(m, ls, storesToClose, leaseToRelease)
			} else if triggerRebalance {
				m.maybeTriggerCacheRebalance(ls, stores)
			}
		})
	}
}

func (m *Manager) markSwarmStoresClosing(ls *liveSwarm) error {
	if m == nil || ls == nil {
		return nil
	}
	ls.storesMu.Lock()
	ls.releaseOnIdle = true
	if ls.storesRefs > 0 {
		ls.storesClosing = true
		ls.storesMu.Unlock()
		return nil
	}
	storesToClose, leaseToRelease := detachResidentStoresLocked(m, ls)
	ls.storesMu.Unlock()
	err := closeDetachedStores(m, ls, storesToClose, leaseToRelease)
	if leaseToRelease == nil {
		err = cmp.Or(err, closeBackendSwarmDB(m.backend, ls.swarmID))
	}
	return err
}

type managerCacheTracker struct{ approxBytes, trimmedCount atomic.Int64 }

var managerCacheTrackers sync.Map // map[*Manager]*managerCacheTracker

func getManagerCacheTracker(m *Manager) *managerCacheTracker {
	return loadOrInitSyncMap(&managerCacheTrackers, m, func() *managerCacheTracker { return &managerCacheTracker{} })
}

func adjustManagerCacheTotal(m *Manager, delta int64) {
	t := getManagerCacheTracker(m)
	if delta == 0 || t == nil {
		return
	}
	for {
		cur := t.approxBytes.Load()
		if t.approxBytes.CompareAndSwap(cur, max(int64(0), cur+delta)) {
			return
		}
	}
}

func (m *Manager) maybeTriggerCacheRebalance(ls *liveSwarm, stores *NexumStores) {
	if m == nil || ls == nil || stores == nil || m.nexumTotalCacheCapBytes <= 0 || m.closing.Load() {
		return
	}
	ls.storesMu.Lock()
	lease := ls.storesLease
	ls.storesMu.Unlock()
	curBytes := stores.StatsWithLeaseCached(ls.swarmID, lease).CombinedCacheBytes
	prev := ls.lastCheckedCacheBytes.Load()
	if curBytes < prev {
		if ls.lastCheckedCacheBytes.CompareAndSwap(prev, curBytes) {
			adjustManagerCacheTotal(m, curBytes-prev)
		}
		return
	}
	if curBytes-prev < cacheRebalanceGrowthBytes || !ls.lastCheckedCacheBytes.CompareAndSwap(prev, curBytes) {
		return
	}
	adjustManagerCacheTotal(m, curBytes-prev)
	if tracker := getManagerCacheTracker(m); tracker != nil {
		approxTotal, hasTrimmed := tracker.approxBytes.Load(), tracker.trimmedCount.Load() > 0
		if approxTotal <= m.nexumTotalCacheCapBytes && (!hasTrimmed || approxTotal > m.nexumTotalCacheCapBytes*80/100) {
			return
		}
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

func (m *Manager) SwarmCacheStats(swarmID string) SwarmStoreStats {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil || ls == nil {
		return SwarmStoreStats{SwarmID: swarmID}
	}
	stores, _, rel, ok := m.tryAcquireResidentStores(ls)
	if !ok {
		return SwarmStoreStats{SwarmID: swarmID}
	}
	defer rel()
	ls.storesMu.Lock()
	lease := ls.storesLease
	ls.storesMu.Unlock()
	return stores.StatsWithLease(swarmID, lease)
}

type cacheItem struct {
	ls                             *liveSwarm
	stores                         *NexumStores
	lease                          *SwarmDBLease
	handle                         *swarmDBHandle
	release                        func()
	swarmID                        string
	depth                          int
	lastAct, cur, capB, def, floor int64
}

func (m *Manager) collectResidentCacheState(defaultCap int64) (entries, sqlItems []*cacheItem, nexumSum, sqliteSum int64) {
	swarms := m.snapshotLiveSwarms()
	entries, sqlItems = make([]*cacheItem, 0, len(swarms)), make([]*cacheItem, 0, len(swarms))
	seenHandles := make(map[*swarmDBHandle]int, len(swarms))
	for _, ls := range swarms {
		stores, _, rel, ok := m.tryAcquireResidentStores(ls)
		if !ok {
			continue
		}
		ls.storesMu.Lock()
		capB, lease := cmp.Or(ls.storesCapBytes, defaultCap), ls.storesLease
		ls.storesMu.Unlock()
		curB, lastAct := stores.Stats(ls.swarmID).Total.CacheBytes, ls.lastActivityUnixNano.Load()
		nexumSum += curB
		entries = append(entries, &cacheItem{ls: ls, stores: stores, lease: lease, release: rel, swarmID: ls.swarmID, depth: ls.depth, lastAct: lastAct, cur: curB, capB: capB, def: defaultCap})
		if lease != nil && lease.handle != nil {
			if idx, exists := seenHandles[lease.handle]; !exists {
				est, capSQL, conns := lease.PageCacheStats()
				var defSQL int64
				if conns > 0 && defaultCap > 0 {
					lease.handle.cacheMu.Lock()
					_, defPages := lease.handle.ensureCachePagesLocked()
					ps := lease.handle.pageSizeBytes
					lease.handle.cacheMu.Unlock()
					defSQL = sqliteCachePagesToBytes(defPages, ps) * int64(conns)
				}
				seenHandles[lease.handle] = len(sqlItems)
				sqlItems = append(sqlItems, &cacheItem{
					handle: lease.handle, swarmID: ls.swarmID, depth: ls.depth, lastAct: lastAct,
					cur: est, capB: capSQL, def: defSQL, floor: -int64(sqliteMinCachePages) * 1024 * int64(max(1, conns)),
				})
				sqliteSum += est
			} else if lastAct > sqlItems[idx].lastAct {
				sqlItems[idx].lastAct = lastAct
			}
		}
	}
	return entries, sqlItems, nexumSum, sqliteSum
}

func (m *Manager) DaemonCacheStats() (nexumBytes, sqliteBytes, combinedBytes int64) {
	if m == nil {
		return 0, 0, 0
	}
	entries, _, nexSum, sqlSum := m.collectResidentCacheState(0)
	for _, e := range entries {
		e.release()
	}
	return nexSum, sqlSum, nexSum + sqlSum
}

func setCacheItemBudget(it *cacheItem, target int64, clamp bool, totalCap, usedSum int64) int64 {
	if it.handle != nil {
		newEst, newCap := it.handle.applyPageCacheBudget(target)
		delta := max(int64(0), it.cur-newEst)
		it.cur, it.capB = newEst, newCap
		return delta
	}
	applyNexumCacheBudget(it.stores, target)
	var delta int64
	if clamp {
		post := it.stores.Stats(it.swarmID).Total.CacheBytes
		if post >= it.cur && target > it.floor && usedSum > totalCap {
			target = it.floor
			applyNexumCacheBudget(it.stores, target)
			post = it.stores.Stats(it.swarmID).Total.CacheBytes
		}
		delta, it.cur = max(int64(0), it.cur-post), post
	}
	it.capB = target
	it.ls.storesMu.Lock()
	if it.ls.stores == it.stores {
		it.ls.storesCapBytes = target
	}
	it.ls.storesMu.Unlock()
	if clamp {
		it.ls.lastCheckedCacheBytes.Store(it.stores.StatsWithLease(it.swarmID, it.lease).CombinedCacheBytes)
	}
	return delta
}

func trimCacheItems(items []*cacheItem, totalCap int64, sum *int64) bool {
	if *sum <= totalCap || len(items) == 0 {
		return false
	}
	slices.SortFunc(items, func(a, b *cacheItem) int {
		return cmp.Or(cmp.Compare(a.lastAct, b.lastAct), cmp.Compare(b.depth, a.depth), cmp.Compare(b.cur, a.cur), cmp.Compare(a.swarmID, b.swarmID))
	})
	trimmed := false
	for _, it := range items {
		if *sum <= totalCap {
			break
		}
		if it.cur <= it.floor && it.capB <= it.floor {
			continue
		}
		excess := *sum - totalCap
		target := max(it.floor, it.cur-excess)
		if target >= it.capB {
			target = max(it.floor, it.capB-excess)
		}
		if target >= it.capB && it.cur <= it.floor {
			continue
		}
		*sum -= setCacheItemBudget(it, target, true, totalCap, *sum)
		trimmed = true
	}
	return trimmed
}

func restoreCacheItems(items []*cacheItem, totalCap, usedSum int64) {
	var totalDeficit int64
	for _, it := range items {
		if it.def > 0 && it.capB < it.def {
			totalDeficit += it.def - it.capB
		}
	}
	if headroom := totalCap - usedSum; totalDeficit > 0 && headroom > 0 {
		for _, it := range items {
			if it.def <= 0 || it.capB >= it.def {
				continue
			}
			deficit := it.def - it.capB
			grow := deficit
			if headroom < totalDeficit {
				grow = int64((float64(headroom) * float64(deficit)) / float64(totalDeficit))
			}
			if newCap := min(it.def, it.capB+grow); grow > 0 && newCap > it.capB {
				setCacheItemBudget(it, newCap, false, totalCap, usedSum)
			}
		}
	}
}

func (m *Manager) rebalanceNexumCaches() {
	if m == nil || m.nexumTotalCacheCapBytes <= 0 || m.nexumCacheBytesPerSwarm < 0 {
		return
	}
	m.rebalanceMu.Lock()
	defer m.rebalanceMu.Unlock()

	totalCap, defaultCap := m.nexumTotalCacheCapBytes, cmp.Or(m.nexumCacheBytesPerSwarm, int64(DefaultNexumCacheMB)<<20)
	entries, sqlItems, nexumSum, sqliteSum := m.collectResidentCacheState(defaultCap)
	defer func() {
		if m.closing.Load() {
			managerCacheTrackers.Delete(m)
		} else if tracker := getManagerCacheTracker(m); tracker != nil {
			var finalCombined, trimmedCnt int64
			for _, list := range [2][]*cacheItem{entries, sqlItems} {
				for _, it := range list {
					finalCombined += it.cur
					if it.def > 0 && it.capB < it.def {
						trimmedCnt++
					}
				}
			}
			tracker.approxBytes.Store(finalCombined)
			tracker.trimmedCount.Store(trimmedCnt)
		}
		for _, e := range entries {
			if e.release != nil {
				e.release()
			}
		}
	}()
	if len(entries) == 0 {
		return
	}
	floorBytes := computeDynamicCacheFloor(totalCap, len(entries))
	for _, e := range entries {
		e.floor = floorBytes
	}
	now, combinedSum := time.Now(), nexumSum+sqliteSum
	if m.cacheClockNow != nil {
		now = m.cacheClockNow()
	}
	trimmedSQL := sqliteSum > 0 && trimCacheItems(sqlItems, totalCap, &combinedSum)
	trimmedNex := trimCacheItems(entries, totalCap, &nexumSum)
	if trimmedSQL || trimmedNex {
		m.lastCacheTrimAt = now
		return
	}
	if nexumSum > totalCap*80/100 || (!m.lastCacheTrimAt.IsZero() && now.Sub(m.lastCacheTrimAt) < cacheRebalanceCooldown) {
		return
	}
	restoreCacheItems(entries, totalCap, nexumSum)
	if combinedSum <= totalCap*80/100 {
		restoreCacheItems(sqlItems, totalCap, combinedSum)
	}
}
