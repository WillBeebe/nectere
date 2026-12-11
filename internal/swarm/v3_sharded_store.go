package swarm

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime/metrics"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	EnvGoalStore              = "NECTERE_GOAL_STORE"
	EnvGoalStoreShards        = "NECTERE_GOAL_STORE_SHARDS"
	EnvGoalStoreMaxShardBytes = "NECTERE_GOAL_STORE_MAX_SHARD_BYTES"

	GoalStoreDefault = "default"
	GoalStoreSharded = "sharded"
)

// ShardedGoalStoreOptions configures per-swarm or standalone ShardedGoalStore opening.
type ShardedGoalStoreOptions struct {
	Mode, Backend, Dir, Namespace string
	Enabled                       *bool
	SQLDialect                    nex.SQLDialect
	WriteDB, ReadDB               *sql.DB `json:"-"`
	Key                           []byte  `json:"-"`
	Config                        nex.ShardedGoalStoreConfig
}

// ShardedStoreStats aggregates ShardedGoalStore shard distribution, task counts, heap metrics, and cache stats.
type ShardedStoreStats struct {
	SwarmID         string                    `json:"swarm_id,omitempty"`
	Enabled         bool                      `json:"enabled"`
	Backend         string                    `json:"backend,omitempty"`
	ShardCount      int                       `json:"shard_count"`
	MaxShardBytes   int64                     `json:"max_shard_bytes"`
	TotalShardBytes int64                     `json:"total_shard_bytes"`
	AvgShardBytes   int64                     `json:"avg_shard_bytes"`
	TotalTasks      int                       `json:"total_tasks"`
	PendingTasks    int                       `json:"pending_tasks"`
	ReadyTasks      int                       `json:"ready_tasks"`
	DequeuedTasks   int                       `json:"dequeued_tasks"`
	CompletedTasks  int                       `json:"completed_tasks"`
	LogAppends      int64                     `json:"log_appends"`
	Compactions     int64                     `json:"compactions"`
	ReadOps         int64                     `json:"read_ops"`
	WriteOps        int64                     `json:"write_ops"`
	PerShardTasks   []int                     `json:"per_shard_tasks,omitempty"`
	PerShardBytes   []int64                   `json:"per_shard_bytes,omitempty"`
	HeapAllocBytes  uint64                    `json:"heap_alloc_bytes"`
	HeapInuseBytes  uint64                    `json:"heap_inuse_bytes"`
	HeapSysBytes    uint64                    `json:"heap_sys_bytes"`
	HeapObjects     uint64                    `json:"heap_objects"`
	CacheBytes      int64                     `json:"cache_bytes"`
	CacheEntries    int64                     `json:"cache_entries"`
	StoreCacheBytes int64                     `json:"store_cache_bytes,omitempty"`
	SQLitePageBytes int64                     `json:"sqlite_page_bytes,omitempty"`
	SQLiteCapBytes  int64                     `json:"sqlite_cap_bytes,omitempty"`
	Raw             nex.ShardedGoalStoreStats `json:"-"`
}

func NormalizeGoalStoreMode(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", GoalStoreDefault, "standard", "v2", "legacy":
		return GoalStoreDefault, nil
	case GoalStoreSharded, "v3":
		return GoalStoreSharded, nil
	default:
		return "", fmt.Errorf("unsupported %s=%q (want %q or %q)", EnvGoalStore, raw, GoalStoreDefault, GoalStoreSharded)
	}
}

func GoalStoreModeFromEnv() (string, error) { return NormalizeGoalStoreMode(os.Getenv(EnvGoalStore)) }

func resolveShardedGoalStoreEnabled(opts ShardedGoalStoreOptions) (bool, error) {
	if opts.Enabled != nil {
		return *opts.Enabled, nil
	}
	mode, err := NormalizeGoalStoreMode(nonEmpty(opts.Mode, os.Getenv(EnvGoalStore)))
	return mode == GoalStoreSharded, err
}

func resolveShardedGoalStoreConfig(cfg nex.ShardedGoalStoreConfig) (nex.ShardedGoalStoreConfig, error) {
	out := cfg
	for _, b := range []struct {
		env, label string
		dst        *int
		lo, hi     int
	}{
		{EnvGoalStoreShards, "shard count", &out.ShardCount, nex.MinShardCount, nex.MaxShardCount},
		{EnvGoalStoreMaxShardBytes, "max shard bytes", &out.MaxShardBytes, nex.MinAllowedShardBytes, nex.MaxAllowedShardBytes},
	} {
		if *b.dst == 0 {
			if raw := strings.TrimSpace(os.Getenv(b.env)); raw != "" {
				n, err := strconv.Atoi(raw)
				if err != nil {
					return nex.ShardedGoalStoreConfig{}, fmt.Errorf("invalid %s=%q: %w", b.env, raw, err)
				}
				*b.dst = n
			}
		}
		if *b.dst != 0 && (*b.dst < b.lo || *b.dst > b.hi) {
			return nex.ShardedGoalStoreConfig{}, fmt.Errorf("%w: %s %d outside [%d,%d]", nex.ErrInvalidShardConfig, b.label, *b.dst, b.lo, b.hi)
		}
	}
	return out, nil
}

func resolveShardedGoalOpts(opts ShardedGoalStoreOptions) (bool, nex.ShardedGoalStoreConfig, error) {
	useSharded, err := resolveShardedGoalStoreEnabled(opts)
	if err != nil || !useSharded {
		return false, nex.ShardedGoalStoreConfig{}, err
	}
	cfg, err := resolveShardedGoalStoreConfig(opts.Config)
	return true, cfg, err
}

func openSQLShardedStore(writeDB, readDB *sql.DB, dialect nex.SQLDialect, ns string, key []byte, cfg nex.ShardedGoalStoreConfig) (*nex.ShardedGoalStore, error) {
	if readDB == writeDB {
		readDB = nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return nex.OpenSQLShardedGoalStoreWithReadDB(ctx, writeDB, readDB, cmp.Or(dialect, nex.SQLDialectSQLite), ns, key, cfg)
}

type ShardedGoalStore struct {
	mu      sync.RWMutex
	raw     *nex.ShardedGoalStore
	backend string
	lease   *SwarmDBLease
	closed  bool
}

func WrapShardedGoalStore(raw *nex.ShardedGoalStore, backendName string) *ShardedGoalStore {
	if raw == nil {
		return nil
	}
	return &ShardedGoalStore{raw: raw, backend: nonEmpty(strings.TrimSpace(backendName), "custom")}
}

func OpenShardedGoalStore(opts ShardedGoalStoreOptions) (*ShardedGoalStore, error) {
	cfg, err := resolveShardedGoalStoreConfig(opts.Config)
	if err != nil {
		return nil, err
	}
	kind := strings.ToLower(strings.TrimSpace(opts.Backend))
	if kind == "" || kind == "auto" {
		if opts.WriteDB != nil {
			kind = "sql"
		} else if strings.TrimSpace(opts.Dir) != "" {
			kind = "local"
		} else {
			kind = "memory"
		}
	}
	if kind == "memory" {
		raw, err := nex.OpenMemoryShardedGoalStore(cfg)
		return &ShardedGoalStore{raw: raw, backend: "memory"}, err
	}
	if (kind != "local" && kind != "sql") || len(opts.Key) != 32 {
		return nil, fmt.Errorf("%w: invalid backend %q or missing 32-byte Key", nex.ErrInvalidShardConfig, opts.Backend)
	}
	if kind == "local" {
		if strings.TrimSpace(opts.Dir) == "" {
			return nil, fmt.Errorf("%w: local ShardedGoalStore requires non-empty Dir", nex.ErrInvalidShardConfig)
		}
		raw, err := nex.OpenLocalShardedGoalStore(opts.Dir, opts.Key, cfg)
		return &ShardedGoalStore{raw: raw, backend: "local"}, err
	}
	if opts.WriteDB == nil {
		return nil, fmt.Errorf("%w: sql ShardedGoalStore requires non-nil WriteDB", nex.ErrInvalidShardConfig)
	}
	dialect := cmp.Or(opts.SQLDialect, nex.SQLDialectSQLite)
	raw, err := openSQLShardedStore(opts.WriteDB, opts.ReadDB, dialect, nonEmpty(strings.TrimSpace(opts.Namespace), "nectere:sharded_goals"), opts.Key, cfg)
	return &ShardedGoalStore{raw: raw, backend: "sql:" + string(dialect)}, err
}

func OpenSwarmShardedGoalStore(swarmID, swarmDir string, backend StoreBackend, vaultKey []byte, opts ShardedGoalStoreOptions) (*ShardedGoalStore, error) {
	if strings.TrimSpace(swarmID) == "" {
		return nil, errors.New("OpenSwarmShardedGoalStore: empty swarmID")
	}
	openLocal := func(base string, key []byte) (*ShardedGoalStore, error) {
		dir := strings.TrimSpace(opts.Dir)
		if dir == "" {
			dir = filepath.Join(cmp.Or(base, swarmDir), "nexum", "sharded_goals")
			if base != "" {
				dir = filepath.Join(base, swarmID, "nexum", "sharded_goals")
			}
		}
		if len(key) == 0 {
			key = vaultKey
		}
		return OpenShardedGoalStore(ShardedGoalStoreOptions{Backend: "local", Dir: dir, Key: key, Config: opts.Config})
	}
	switch strings.ToLower(strings.TrimSpace(opts.Backend)) {
	case "memory":
		return OpenShardedGoalStore(ShardedGoalStoreOptions{Backend: "memory", Config: opts.Config})
	case "local":
		return openLocal("", opts.Key)
	}
	_, sb, lb, err := resolveConcreteBackend(backend, "", swarmID)
	if err != nil {
		return nil, err
	}
	if sb != nil {
		cleanID := sanitizeSQLNamespacePrefix(swarmID)
		if cleanID == "" {
			return nil, fmt.Errorf("invalid swarmID %q for SQL ShardedGoalStore", swarmID)
		}
		cfg, cfgErr := resolveShardedGoalStoreConfig(opts.Config)
		if cfgErr != nil {
			return nil, cfgErr
		}
		lease, lErr := sb.AcquireSwarmDB(swarmID, 0)
		if lErr != nil {
			return nil, lErr
		}
		raw, oErr := openSQLShardedStore(lease.WriteDB(), lease.ReadDB(), sb.dialect, nonEmpty(strings.TrimSpace(opts.Namespace), cleanID+":sharded_goals"), sb.vaultKey, cfg)
		if oErr != nil {
			_ = lease.Release()
			return nil, oErr
		}
		return &ShardedGoalStore{raw: raw, backend: "sql:" + string(sb.dialect), lease: lease}, nil
	}
	if lb != nil {
		return openLocal(lb.baseDir, lb.vaultKey)
	}
	if strings.TrimSpace(swarmDir) == "" || len(vaultKey) != 32 {
		return nil, fmt.Errorf("%w: cannot open ShardedGoalStore for swarm %q without StoreBackend or swarmDir+vaultKey", nex.ErrInvalidShardConfig, swarmID)
	}
	return openLocal("", vaultKey)
}

func (s *ShardedGoalStore) activeRaw() (*nex.ShardedGoalStore, error) {
	if s == nil {
		return nil, nex.ErrInvalidShardConfig
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed || s.raw == nil {
		return nil, nex.ErrInvalidShardConfig
	}
	return s.raw, nil
}
func withRawErr1[A any](s *ShardedGoalStore, fn func(*nex.ShardedGoalStore, A) error, a A) error {
	raw, err := s.activeRaw()
	if err != nil {
		return err
	}
	return fn(raw, a)
}
func withRaw1[A, R any](s *ShardedGoalStore, fn func(*nex.ShardedGoalStore, A) (R, error), a A) (R, error) {
	raw, err := s.activeRaw()
	if err != nil {
		var zero R
		return zero, err
	}
	return fn(raw, a)
}
func withRawVal[R any](s *ShardedGoalStore, fn func(*nex.ShardedGoalStore) R) R {
	raw, err := s.activeRaw()
	if err != nil {
		var zero R
		return zero
	}
	return fn(raw)
}

func (s *ShardedGoalStore) Raw() *nex.ShardedGoalStore {
	return withRawVal(s, func(r *nex.ShardedGoalStore) *nex.ShardedGoalStore { return r })
}
func (s *ShardedGoalStore) Backend() string {
	if s == nil {
		return ""
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.backend
}
func (s *ShardedGoalStore) PutTask(t nex.ShardedTask) error {
	return withRawErr1(s, (*nex.ShardedGoalStore).PutTask, t)
}
func (s *ShardedGoalStore) PutSpec(spec nex.TaskSpec) error {
	return s.PutTask(nex.ShardedTaskFromSpec(spec))
}
func (s *ShardedGoalStore) PutTasksBatch(t []nex.ShardedTask) error {
	return withRawErr1(s, (*nex.ShardedGoalStore).PutTasksBatch, t)
}
func (s *ShardedGoalStore) PutSpecsBatch(specs []nex.TaskSpec) error {
	if len(specs) == 0 {
		return nil
	}
	tasks := make([]nex.ShardedTask, len(specs))
	for i, sp := range specs {
		tasks[i] = nex.ShardedTaskFromSpec(sp)
	}
	return s.PutTasksBatch(tasks)
}
func (s *ShardedGoalStore) ReadyDequeue() (nex.ShardedTask, bool, error) {
	raw, err := s.activeRaw()
	if err != nil {
		return nex.ShardedTask{}, false, err
	}
	return raw.ReadyDequeue()
}
func (s *ShardedGoalStore) ReadyBatch(n int) ([]nex.ShardedTask, error) {
	return withRaw1(s, (*nex.ShardedGoalStore).ReadyBatch, n)
}
func (s *ShardedGoalStore) CompleteTask(taskID string, outcome nex.TaskOutcome, resultDigest string) ([]string, error) {
	raw, err := s.activeRaw()
	if err != nil {
		return nil, err
	}
	return raw.CompleteTask(taskID, outcome, resultDigest)
}
func (s *ShardedGoalStore) CompleteTasksBatch(c []nex.ShardedTaskCompletion) ([]string, error) {
	return withRaw1(s, (*nex.ShardedGoalStore).CompleteTasksBatch, c)
}
func (s *ShardedGoalStore) GetTask(id string) (nex.ShardedTask, error) {
	return withRaw1(s, (*nex.ShardedGoalStore).GetTask, id)
}
func (s *ShardedGoalStore) ReadShard(sh int) ([]nex.ShardedTask, error) {
	return withRaw1(s, (*nex.ShardedGoalStore).ReadShard, sh)
}
func (s *ShardedGoalStore) ReadyCount() int { return withRawVal(s, (*nex.ShardedGoalStore).ReadyCount) }
func (s *ShardedGoalStore) TaskCount() int  { return withRawVal(s, (*nex.ShardedGoalStore).TaskCount) }
func (s *ShardedGoalStore) ShardCount() int { return withRawVal(s, (*nex.ShardedGoalStore).ShardCount) }
func (s *ShardedGoalStore) CompactShard(sh int) error {
	return withRawErr1(s, (*nex.ShardedGoalStore).CompactShard, sh)
}
func (s *ShardedGoalStore) InDegree(taskID string) (int, bool) {
	raw, err := s.activeRaw()
	if err != nil {
		return 0, false
	}
	return raw.InDegree(taskID)
}
func (s *ShardedGoalStore) ShardForTask(id string) int {
	return withRawVal(s, func(r *nex.ShardedGoalStore) int { return r.ShardForTask(id) })
}
func (s *ShardedGoalStore) CompactAll() error {
	raw, err := s.activeRaw()
	if err != nil {
		return err
	}
	return raw.CompactAll()
}
func (s *ShardedGoalStore) SetReadDB(readDB *sql.DB) {
	if raw, err := s.activeRaw(); err == nil {
		raw.SetReadDB(readDB)
	}
}
func (s *ShardedGoalStore) Reopen() (*ShardedGoalStore, error) {
	raw, err := s.activeRaw()
	if err != nil {
		return nil, err
	}
	reopened, err := raw.Reopen()
	return &ShardedGoalStore{raw: reopened, backend: s.Backend()}, err
}
func (s *ShardedGoalStore) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	raw, lease := s.raw, s.lease
	s.lease = nil
	s.mu.Unlock()
	var firstErr error
	if raw != nil {
		firstErr = raw.Close()
	}
	if lease != nil {
		firstErr = cmp.Or(firstErr, lease.Release())
	}
	return firstErr
}

func (s *ShardedGoalStore) Stats(swarmID string) ShardedStoreStats {
	return s.StatsWithStores(swarmID, nil, nil)
}

func (s *ShardedGoalStore) StatsWithStores(swarmID string, stores *NexumStores, lease *SwarmDBLease) ShardedStoreStats {
	var heapAlloc, unusedB, freeB, releasedB, heapObjs uint64
	samples := [5]metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}, {Name: "/memory/classes/heap/unused:bytes"}, {Name: "/memory/classes/heap/free:bytes"}, {Name: "/memory/classes/heap/released:bytes"}, {Name: "/gc/heap/objects:objects"}}
	metrics.Read(samples[:])
	for i, dst := range [5]*uint64{&heapAlloc, &unusedB, &freeB, &releasedB, &heapObjs} {
		if samples[i].Value.Kind() == metrics.KindUint64 {
			*dst = samples[i].Value.Uint64()
		}
	}
	out := ShardedStoreStats{SwarmID: swarmID, HeapAllocBytes: heapAlloc, HeapInuseBytes: heapAlloc + unusedB, HeapSysBytes: heapAlloc + unusedB + freeB + releasedB, HeapObjects: heapObjs}
	var raw *nex.ShardedGoalStore
	var backendName string
	if s != nil {
		s.mu.RLock()
		if !s.closed {
			raw, backendName, lease = s.raw, s.backend, cmp.Or(lease, s.lease)
		}
		s.mu.RUnlock()
	} else if stores != nil {
		raw = stores.ShardedGoals
	}
	if raw != nil {
		st := raw.Stats()
		out.Enabled, out.Backend, out.Raw = true, backendName, st
		out.ShardCount, out.MaxShardBytes, out.TotalShardBytes, out.AvgShardBytes = st.ShardCount, st.MaxShardBytes, st.TotalShardBytes, st.AvgShardBytes
		out.TotalTasks, out.PendingTasks, out.ReadyTasks, out.DequeuedTasks, out.CompletedTasks = st.TotalTasks, st.PendingTasks, st.ReadyTasks, st.DequeuedTasks, st.CompletedTasks
		out.LogAppends, out.Compactions, out.ReadOps, out.WriteOps = st.LogAppends, st.Compactions, st.ReadOps, st.WriteOps
		out.PerShardTasks, out.PerShardBytes, out.CacheBytes, out.CacheEntries = st.PerShardTasks, st.PerShardBytes, st.TotalShardBytes, int64(st.TotalTasks)
	}
	if stores != nil {
		stStats := stores.StatsWithLeaseCached(swarmID, lease)
		out.StoreCacheBytes, out.CacheBytes, out.CacheEntries = stStats.Total.CacheBytes, out.CacheBytes+stStats.Total.CacheBytes, out.CacheEntries+stStats.Total.CacheEntries
		out.SQLitePageBytes, out.SQLiteCapBytes = stStats.SQLitePageCacheBytes, stStats.SQLiteCacheCapBytes
	} else if lease != nil {
		out.SQLitePageBytes, out.SQLiteCapBytes, _ = lease.CachedPageCacheStats()
	}
	return out
}

func (ns *NexumStores) ShardedStats(swarmID string) ShardedStoreStats {
	var wrapped *ShardedGoalStore
	if ns != nil && ns.ShardedGoals != nil {
		wrapped = WrapShardedGoalStore(ns.ShardedGoals, "attached")
	}
	return wrapped.StatsWithStores(swarmID, ns, nil)
}

func (m *Manager) SwarmShardedStats(swarmID string) (ShardedStoreStats, error) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return ShardedStoreStats{}, err
	}
	stores, _, releaseStores, err := m.acquireSwarmStores(ls)
	if err != nil {
		return ShardedStoreStats{}, err
	}
	defer releaseStores()
	ls.storesMu.Lock()
	lease := ls.storesLease
	ls.storesMu.Unlock()
	return WrapShardedGoalStore(stores.ShardedGoals, "swarm").StatsWithStores(swarmID, stores, lease), nil
}

func (m *Manager) OpenSwarmShardedGoalStore(swarmID string, opts ShardedGoalStoreOptions) (*ShardedGoalStore, error) {
	if m == nil {
		return nil, errors.New("OpenSwarmShardedGoalStore: nil manager")
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	return OpenSwarmShardedGoalStore(swarmID, ls.dir, m.backend, m.vaultKey, opts)
}
