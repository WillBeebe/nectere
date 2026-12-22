// Package backend owns encrypted store opening, SQL pools, leases and schema caches.
package backend

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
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
	SQLiteRootReadMaxOpenConns  = 4
	SQLiteChildReadMaxOpenConns = 2
	SQLiteRootCachePages        = -512
	SQLiteChildCachePages       = -256
	SQLiteColdCachePages        = -256
	SQLiteMinCachePages         = -256
	sqliteRootReadMaxOpenConns  = SQLiteRootReadMaxOpenConns
	sqliteChildReadMaxOpenConns = SQLiteChildReadMaxOpenConns
	sqliteRootCachePages        = SQLiteRootCachePages
	sqliteChildCachePages       = SQLiteChildCachePages
	sqliteColdCachePages        = SQLiteColdCachePages
	sqliteMinCachePages         = SQLiteMinCachePages
	sqliteDefaultPageSizeBytes  = int64(4096)
	SQLiteConnMaxIdleTime       = 30 * time.Second
	sqliteConnMaxIdleTime       = SQLiteConnMaxIdleTime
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
	Protocols    *nex.ProtocolV3Store
	Coordination *nex.CoordinationStore
	Accords      *nex.AccordV3Store
	shardedLease *SwarmDBLease
}

// ShardedLease returns the dedicated SQLite pool lease backing ShardedGoals (nil
// when ShardedGoals is disabled or uses a local/memory backend).
func (ns *NexumStores) ShardedLease() *SwarmDBLease {
	if ns == nil {
		return nil
	}
	return ns.shardedLease
}

func (ns *NexumStores) Close() error {
	if ns == nil {
		return nil
	}
	var firstErr error
	if ns.ShardedGoals != nil {
		firstErr = ns.ShardedGoals.Close()
	}
	if ns.shardedLease != nil {
		firstErr = cmp.Or(firstErr, ns.shardedLease.releaseAndRetireIfIdle())
		ns.shardedLease = nil
	}
	return firstErr
}

func (ns *NexumStores) Stats(swarmID string) model.SwarmStoreStats {
	out := model.SwarmStoreStats{SwarmID: swarmID}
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

func closeStoresLeaseAndRetireIfIdle(stores *NexumStores, lease *SwarmDBLease) error {
	var firstErr error
	if stores != nil {
		firstErr = stores.Close()
	}
	if lease != nil {
		firstErr = cmp.Or(firstErr, lease.releaseAndRetireIfIdle())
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

func (ns *NexumStores) statsWithLease(swarmID string, lease *SwarmDBLease, cached bool) model.SwarmStoreStats {
	out := ns.Stats(swarmID)
	if lease != nil && lease.handle != nil {
		out.SQLitePageCacheBytes, out.SQLiteCacheCapBytes, out.SQLiteOpenConns = lease.handle.pageCacheStatsWithMode(cached)
		out.CombinedCacheBytes = out.Total.CacheBytes + out.SQLitePageCacheBytes
	}
	return out
}
func (ns *NexumStores) StatsWithLeaseCached(swarmID string, lease *SwarmDBLease) model.SwarmStoreStats {
	return ns.statsWithLease(swarmID, lease, true)
}
func (ns *NexumStores) StatsWithLease(swarmID string, lease *SwarmDBLease) model.SwarmStoreStats {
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
	root, cleanID             string
	ctx                       context.Context
	write, read               *sql.DB
	shardedWrite, shardedRead *sql.DB
	dialect                   nex.SQLDialect
	key                       []byte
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
		protocols    *nex.ProtocolV3Store
		coord        *nex.CoordinationStore
		accords      *nex.AccordV3Store
		shardedGoals *nex.ShardedGoalStore
		err          error
	)
	if o.write != nil {
		goals = openStoreStep(&err, "goal", func() (*nex.GoalStore, error) {
			return nex.OpenSQLGoalStoreWithReadDB(o.ctx, o.write, o.read, o.dialect, o.cleanID+":goals", o.key)
		})
		protocols = openStoreStep(&err, "protocol", func() (*nex.ProtocolV3Store, error) {
			return nex.OpenSQLProtocolV3StoreWithReadDB(o.ctx, o.write, o.read, o.dialect, o.cleanID+":protocols", o.key)
		})
		coord = openStoreStep(&err, "coordination", func() (*nex.CoordinationStore, error) {
			return nex.OpenSQLCoordinationStoreWithReadDB(o.ctx, o.write, o.read, o.dialect, o.cleanID+":coordination", o.key, goals, protocols)
		})
		accords = openStoreStep(&err, "accord", func() (*nex.AccordV3Store, error) {
			return nex.OpenSQLAccordV3StoreWithReadDB(o.ctx, o.write, o.read, o.dialect, o.cleanID+":accords", o.key)
		})
		if useSharded {
			shWrite, shRead := o.write, o.read
			if o.shardedWrite != nil {
				shWrite, shRead = o.shardedWrite, o.shardedRead
			}
			shardedGoals = openStoreStep(&err, "sharded goal", func() (*nex.ShardedGoalStore, error) {
				return nex.OpenSQLShardedGoalStoreWithReadDB(o.ctx, shWrite, shRead, o.dialect, shardTarget, o.key, shardCfg)
			})
		}
	} else {
		goals = openStoreStep(&err, "goal", func() (*nex.GoalStore, error) { return nex.OpenGoalStore(filepath.Join(o.root, "goals"), o.key) })
		protocols = openStoreStep(&err, "protocol", func() (*nex.ProtocolV3Store, error) {
			return nex.OpenProtocolV3Store(filepath.Join(o.root, "protocols"), o.key)
		})
		coord = openStoreStep(&err, "coordination", func() (*nex.CoordinationStore, error) {
			return nex.OpenCoordinationStore(filepath.Join(o.root, "coordination"), o.key, goals, protocols)
		})
		accords = openStoreStep(&err, "accord", func() (*nex.AccordV3Store, error) {
			return nex.OpenAccordV3Store(filepath.Join(o.root, "accords"), o.key)
		})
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
		hasSQLite, err = statSwarmArtifact(swarmDir, "sharded_goals.db", false)
		if err != nil {
			return "", err
		}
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
	case *AutoDetectStoreBackend:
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

type AutoDetectStoreBackend struct {
	baseDir, defaultMode, sqlDriver string
	vaultKey                        []byte
	local                           *LocalEncryptedBackend
	mu                              sync.Mutex
	sqlite                          *SQLStoreBackend
}

var (
	_ StoreBackend           = (*AutoDetectStoreBackend)(nil)
	_ DepthAwareStoreBackend = (*AutoDetectStoreBackend)(nil)
	_ io.Closer              = (*AutoDetectStoreBackend)(nil)
)

func newAutoDetectStoreBackend(baseDir, defaultMode string, local *LocalEncryptedBackend, sqlite *SQLStoreBackend, vaultKey []byte, sqlDriver string) *AutoDetectStoreBackend {
	return &AutoDetectStoreBackend{baseDir: baseDir, defaultMode: defaultMode, vaultKey: slices.Clone(vaultKey), sqlDriver: strings.TrimSpace(sqlDriver), local: local, sqlite: sqlite}
}
func (b *AutoDetectStoreBackend) DefaultMode() string {
	if b == nil {
		return StoreBackendLocal
	}
	return b.defaultMode
}
func (b *AutoDetectStoreBackend) SQLBackend() *SQLStoreBackend {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sqlite
}
func (b *AutoDetectStoreBackend) ensureSQLiteBackend() (*SQLStoreBackend, error) {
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
func (b *AutoDetectStoreBackend) OpenSwarmStores(id string) (*NexumStores, error) {
	return b.OpenSwarmStoresWithDepth(id, 0)
}
func (b *AutoDetectStoreBackend) OpenSwarmStoresWithLease(id string, d int) (*NexumStores, *SwarmDBLease, error) {
	return b.OpenSwarmStoresWithOptions(id, d, ShardedGoalStoreOptions{})
}
func (b *AutoDetectStoreBackend) OpenSwarmStoresWithDepth(id string, d int) (*NexumStores, error) {
	stores, lease, err := b.OpenSwarmStoresWithOptions(id, d, ShardedGoalStoreOptions{})
	if lease != nil {
		_ = lease.Release()
	}
	return stores, err
}
func (b *AutoDetectStoreBackend) OpenSwarmStoresWithOptions(swarmID string, depth int, opts ShardedGoalStoreOptions) (*NexumStores, *SwarmDBLease, error) {
	mode, sb, lb, err := resolveConcreteBackend(b, "", swarmID)
	if err != nil {
		return nil, nil, err
	}
	if mode == StoreBackendLocal {
		return lb.OpenSwarmStoresWithOptions(swarmID, depth, opts)
	}
	return sb.OpenSwarmStoresWithOptions(swarmID, depth, opts)
}
func (b *AutoDetectStoreBackend) AcquireSwarmDB(swarmID string, depth int) (*SwarmDBLease, error) {
	mode, sb, _, err := resolveConcreteBackend(b, "", swarmID)
	if err != nil {
		return nil, err
	}
	if mode != StoreBackendSQLite {
		return nil, fmt.Errorf("swarm %q resolves to %s backend (no SQLite DB handle)", swarmID, mode)
	}
	return sb.AcquireSwarmDB(swarmID, depth)
}
func (b *AutoDetectStoreBackend) AcquireExistingSwarmDB(swarmID string) (*SwarmDBLease, bool) {
	if sb := b.SQLBackend(); sb != nil {
		return sb.AcquireExistingSwarmDB(swarmID)
	}
	return nil, false
}
func (b *AutoDetectStoreBackend) BindSwarmDBOwner(swarmID, ownerSwarmID string) error {
	sb, err := b.ensureSQLiteBackend()
	if err != nil {
		return err
	}
	return sb.BindSwarmDBOwner(swarmID, ownerSwarmID)
}
func (b *AutoDetectStoreBackend) CloseSwarmDB(swarmID string) error {
	if sb := b.SQLBackend(); sb != nil {
		return sb.CloseSwarmDB(swarmID)
	}
	return nil
}
func (b *AutoDetectStoreBackend) CloseIdleSwarmDB(swarmID string) error {
	if sb := b.SQLBackend(); sb != nil {
		return sb.CloseIdleSwarmDB(swarmID)
	}
	return nil
}
func (b *AutoDetectStoreBackend) Close() error {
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
