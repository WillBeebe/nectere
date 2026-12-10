package swarm

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// EnvGoalStore selects the Nexum goal store mode:
	// unset/"default"/"standard"/"v2" keeps v2 GoalStore behavior;
	// "sharded"/"v3" also opens Nexum v3 ShardedGoalStore.
	EnvGoalStore = "NECTERE_GOAL_STORE"

	// EnvGoalStoreShards optionally overrides ShardedGoalStoreConfig.ShardCount (1..1024;
	// 0 or unset uses nex.DefaultShardCount=64).
	EnvGoalStoreShards = "NECTERE_GOAL_STORE_SHARDS"

	// EnvGoalStoreMaxShardBytes optionally overrides ShardedGoalStoreConfig.MaxShardBytes.
	EnvGoalStoreMaxShardBytes = "NECTERE_GOAL_STORE_MAX_SHARD_BYTES"

	GoalStoreDefault = "default"
	GoalStoreSharded = "sharded"
)

// ShardedGoalStoreOptions configures per-swarm or standalone ShardedGoalStore opening.
type ShardedGoalStoreOptions struct {
	// Mode optionally selects "default" (v2) or "sharded" (v3); empty defers to NECTERE_GOAL_STORE.
	Mode string `json:"mode,omitempty"`
	// Enabled explicitly enables or disables ShardedGoalStore when non-nil (overrides Mode and env).
	Enabled *bool `json:"enabled,omitempty"`
	// Backend selects "auto" (default), "sql", "local", or "memory" for standalone OpenShardedGoalStore.
	Backend string `json:"backend,omitempty"`
	// Dir sets the encrypted directory for OpenLocalShardedGoalStore.
	Dir string `json:"dir,omitempty"`
	// Namespace sets the isolated SQL namespace for OpenSQLShardedGoalStoreWithReadDB.
	Namespace string `json:"namespace,omitempty"`
	// SQLDialect, WriteDB, and ReadDB configure OpenSQLShardedGoalStoreWithReadDB when Backend=="sql".
	SQLDialect nex.SQLDialect `json:"dialect,omitempty"`
	WriteDB    *sql.DB        `json:"-"`
	ReadDB     *sql.DB        `json:"-"`
	// Key is the 32-byte AES-256-GCM key required for local and SQL backends.
	Key []byte `json:"-"`
	// Config passes ShardCount, MaxShardBytes, and DisableSync to Nexum.
	Config nex.ShardedGoalStoreConfig `json:"config,omitempty"`
}

// ShardedStoreStats aggregates ShardedGoalStore shard distribution, task lifecycle counts,
// bounded payload telemetry, Go runtime heap metrics, and Nexum/SQLite cache stats.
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

// NormalizeGoalStoreMode normalizes raw goal-store selector values and fails closed on unknown modes.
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

// GoalStoreModeFromEnv reads and validates NECTERE_GOAL_STORE (defaulting to GoalStoreDefault).
func GoalStoreModeFromEnv() (string, error) {
	return NormalizeGoalStoreMode(os.Getenv(EnvGoalStore))
}

func resolveShardedGoalStoreEnabled(opts ShardedGoalStoreOptions) (bool, error) {
	if opts.Enabled != nil {
		return *opts.Enabled, nil
	}
	if strings.TrimSpace(opts.Mode) != "" {
		mode, err := NormalizeGoalStoreMode(opts.Mode)
		if err != nil {
			return false, err
		}
		return mode == GoalStoreSharded, nil
	}
	mode, err := GoalStoreModeFromEnv()
	if err != nil {
		return false, err
	}
	return mode == GoalStoreSharded, nil
}

func resolveShardedGoalStoreConfig(cfg nex.ShardedGoalStoreConfig) (nex.ShardedGoalStoreConfig, error) {
	out := cfg
	if out.ShardCount == 0 {
		if raw := strings.TrimSpace(os.Getenv(EnvGoalStoreShards)); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil {
				return nex.ShardedGoalStoreConfig{}, fmt.Errorf("invalid %s=%q: %w", EnvGoalStoreShards, raw, err)
			}
			out.ShardCount = n
		}
	}
	if out.MaxShardBytes == 0 {
		if raw := strings.TrimSpace(os.Getenv(EnvGoalStoreMaxShardBytes)); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil {
				return nex.ShardedGoalStoreConfig{}, fmt.Errorf("invalid %s=%q: %w", EnvGoalStoreMaxShardBytes, raw, err)
			}
			out.MaxShardBytes = n
		}
	}
	if out.ShardCount != 0 && (out.ShardCount < nex.MinShardCount || out.ShardCount > nex.MaxShardCount) {
		return nex.ShardedGoalStoreConfig{}, fmt.Errorf("%w: shard count %d outside [%d,%d]", nex.ErrInvalidShardConfig, out.ShardCount, nex.MinShardCount, nex.MaxShardCount)
	}
	if out.MaxShardBytes != 0 && (out.MaxShardBytes < nex.MinAllowedShardBytes || out.MaxShardBytes > nex.MaxAllowedShardBytes) {
		return nex.ShardedGoalStoreConfig{}, fmt.Errorf("%w: max shard bytes %d outside [%d,%d]", nex.ErrInvalidShardConfig, out.MaxShardBytes, nex.MinAllowedShardBytes, nex.MaxAllowedShardBytes)
	}
	return out, nil
}

// ShardedGoalStore wraps *nex.ShardedGoalStore with Nectere lifecycle, lease management,
// TaskSpec batch adaptation, and heap/cache telemetry.
type ShardedGoalStore struct {
	mu      sync.RWMutex
	raw     *nex.ShardedGoalStore
	backend string
	lease   *SwarmDBLease
	closed  bool
}

// WrapShardedGoalStore wraps an existing *nex.ShardedGoalStore without owning any DB lease.
func WrapShardedGoalStore(raw *nex.ShardedGoalStore, backendName string) *ShardedGoalStore {
	if raw == nil {
		return nil
	}
	if strings.TrimSpace(backendName) == "" {
		backendName = "custom"
	}
	return &ShardedGoalStore{
		raw:     raw,
		backend: backendName,
	}
}

// OpenShardedGoalStore opens a standalone ShardedGoalStore over SQL (WriteDB/ReadDB),
// encrypted local directory, or memory according to opts.
func OpenShardedGoalStore(opts ShardedGoalStoreOptions) (*ShardedGoalStore, error) {
	cfg, err := resolveShardedGoalStoreConfig(opts.Config)
	if err != nil {
		return nil, err
	}
	backendKind := strings.ToLower(strings.TrimSpace(opts.Backend))
	if backendKind == "" || backendKind == "auto" {
		switch {
		case opts.WriteDB != nil:
			backendKind = "sql"
		case strings.TrimSpace(opts.Dir) != "":
			backendKind = "local"
		default:
			backendKind = "memory"
		}
	}

	switch backendKind {
	case "memory":
		raw, err := nex.OpenMemoryShardedGoalStore(cfg)
		if err != nil {
			return nil, err
		}
		return &ShardedGoalStore{raw: raw, backend: "memory"}, nil

	case "local":
		if strings.TrimSpace(opts.Dir) == "" {
			return nil, fmt.Errorf("%w: local ShardedGoalStore requires non-empty Dir", nex.ErrInvalidShardConfig)
		}
		if len(opts.Key) != 32 {
			return nil, fmt.Errorf("%w: local ShardedGoalStore requires 32-byte Key", nex.ErrInvalidShardConfig)
		}
		raw, err := nex.OpenLocalShardedGoalStore(opts.Dir, opts.Key, cfg)
		if err != nil {
			return nil, err
		}
		return &ShardedGoalStore{raw: raw, backend: "local"}, nil

	case "sql":
		if opts.WriteDB == nil {
			return nil, fmt.Errorf("%w: sql ShardedGoalStore requires non-nil WriteDB", nex.ErrInvalidShardConfig)
		}
		if len(opts.Key) != 32 {
			return nil, fmt.Errorf("%w: sql ShardedGoalStore requires 32-byte Key", nex.ErrInvalidShardConfig)
		}
		dialect := opts.SQLDialect
		if dialect == "" {
			dialect = nex.SQLDialectSQLite
		}
		ns := strings.TrimSpace(opts.Namespace)
		if ns == "" {
			ns = "nectere:sharded_goals"
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		raw, err := nex.OpenSQLShardedGoalStoreWithReadDB(ctx, opts.WriteDB, opts.ReadDB, dialect, ns, opts.Key, cfg)
		if err != nil {
			return nil, err
		}
		return &ShardedGoalStore{raw: raw, backend: "sql:" + string(dialect)}, nil

	default:
		return nil, fmt.Errorf("%w: unsupported ShardedGoalStore backend %q", nex.ErrInvalidShardConfig, opts.Backend)
	}
}

// OpenSwarmShardedGoalStore opens a per-swarm ShardedGoalStore using the swarm's StoreBackend
// (SQLite/Postgres via OpenSQLShardedGoalStoreWithReadDB, or local AEAD via OpenLocalShardedGoalStore).
func OpenSwarmShardedGoalStore(swarmID, swarmDir string, backend StoreBackend, vaultKey []byte, opts ShardedGoalStoreOptions) (*ShardedGoalStore, error) {
	cfg, err := resolveShardedGoalStoreConfig(opts.Config)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(swarmID) == "" {
		return nil, errors.New("OpenSwarmShardedGoalStore: empty swarmID")
	}

	// Respect explicit non-auto backend overrides cleanly.
	switch strings.ToLower(strings.TrimSpace(opts.Backend)) {
	case "memory":
		return OpenShardedGoalStore(ShardedGoalStoreOptions{Backend: "memory", Config: cfg})
	case "local":
		dir := opts.Dir
		if strings.TrimSpace(dir) == "" {
			dir = filepath.Join(swarmDir, "nexum", "sharded_goals")
		}
		key := opts.Key
		if len(key) == 0 {
			key = vaultKey
		}
		return OpenShardedGoalStore(ShardedGoalStoreOptions{Backend: "local", Dir: dir, Key: key, Config: cfg})
	}

	// Resolve SQL vs Local through the live StoreBackend when available.
	if ab, ok := backend.(*autoDetectStoreBackend); ok && ab != nil {
		mode, mErr := resolveSwarmBackendMode(filepath.Join(ab.baseDir, swarmID), ab.defaultMode)
		if mErr != nil {
			return nil, mErr
		}
		if mode == StoreBackendLocal {
			dir := opts.Dir
			if strings.TrimSpace(dir) == "" {
				dir = filepath.Join(ab.baseDir, swarmID, "nexum", "sharded_goals")
			}
			return OpenShardedGoalStore(ShardedGoalStoreOptions{Backend: "local", Dir: dir, Key: ab.vaultKey, Config: cfg})
		}
		sb, sErr := ab.ensureSQLiteBackend()
		if sErr != nil {
			return nil, sErr
		}
		backend = sb
	}

	if sb, ok := backend.(*SQLStoreBackend); ok && sb != nil {
		cleanID := sanitizeSQLNamespacePrefix(swarmID)
		if cleanID == "" {
			return nil, fmt.Errorf("invalid swarmID %q for SQL ShardedGoalStore", swarmID)
		}
		lease, lErr := sb.AcquireSwarmDB(swarmID, 0)
		if lErr != nil {
			return nil, lErr
		}
		writeDB := lease.WriteDB()
		readDB := lease.ReadDB()
		var nexReadDB *sql.DB
		if readDB != nil && readDB != writeDB {
			nexReadDB = readDB
		}
		ns := strings.TrimSpace(opts.Namespace)
		if ns == "" {
			ns = cleanID + ":sharded_goals"
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		raw, oErr := nex.OpenSQLShardedGoalStoreWithReadDB(ctx, writeDB, nexReadDB, sb.dialect, ns, sb.vaultKey, cfg)
		if oErr != nil {
			_ = lease.Release()
			return nil, oErr
		}
		return &ShardedGoalStore{
			raw:     raw,
			backend: "sql:" + string(sb.dialect),
			lease:   lease,
		}, nil
	}

	if lb, ok := backend.(*LocalEncryptedBackend); ok && lb != nil {
		dir := opts.Dir
		if strings.TrimSpace(dir) == "" {
			dir = filepath.Join(lb.baseDir, swarmID, "nexum", "sharded_goals")
		}
		return OpenShardedGoalStore(ShardedGoalStoreOptions{
			Backend: "local",
			Dir:     dir,
			Key:     lb.vaultKey,
			Config:  cfg,
		})
	}

	if strings.TrimSpace(swarmDir) == "" || len(vaultKey) != 32 {
		return nil, fmt.Errorf("%w: cannot open ShardedGoalStore for swarm %q without StoreBackend or swarmDir+vaultKey", nex.ErrInvalidShardConfig, swarmID)
	}
	return OpenShardedGoalStore(ShardedGoalStoreOptions{
		Backend: "local",
		Dir:     filepath.Join(swarmDir, "nexum", "sharded_goals"),
		Key:     vaultKey,
		Config:  cfg,
	})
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

// Raw returns the underlying *nex.ShardedGoalStore (or nil if closed).
func (s *ShardedGoalStore) Raw() *nex.ShardedGoalStore {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil
	}
	return s.raw
}

// Backend returns the backend label ("memory", "local", "sql:sqlite", "sql:postgres", etc.).
func (s *ShardedGoalStore) Backend() string {
	if s == nil {
		return ""
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.backend
}

// PutTask inserts a single ShardedTask into its deterministic shard.
func (s *ShardedGoalStore) PutTask(task nex.ShardedTask) error {
	raw, err := s.activeRaw()
	if err != nil {
		return err
	}
	return raw.PutTask(task)
}

// PutSpec adapts spec via nex.ShardedTaskFromSpec and inserts it into its shard.
func (s *ShardedGoalStore) PutSpec(spec nex.TaskSpec) error {
	return s.PutTask(nex.ShardedTaskFromSpec(spec))
}

// PutTasksBatch atomically appends a batch of ShardedTasks across their SHA-256 shards.
func (s *ShardedGoalStore) PutTasksBatch(tasks []nex.ShardedTask) error {
	raw, err := s.activeRaw()
	if err != nil {
		return err
	}
	return raw.PutTasksBatch(tasks)
}

// PutSpecsBatch adapts all TaskSpecs via nex.ShardedTaskFromSpec and atomically appends them.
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

// ReadyDequeue pops one ready task in O(1) amortized time and persists its dequeued marker.
func (s *ShardedGoalStore) ReadyDequeue() (nex.ShardedTask, bool, error) {
	raw, err := s.activeRaw()
	if err != nil {
		return nex.ShardedTask{}, false, err
	}
	return raw.ReadyDequeue()
}

// ReadyBatch pops up to n ready tasks in O(1) amortized time per task across touched shards.
func (s *ShardedGoalStore) ReadyBatch(n int) ([]nex.ShardedTask, error) {
	raw, err := s.activeRaw()
	if err != nil {
		return nil, err
	}
	return raw.ReadyBatch(n)
}

// CompleteTask completes taskID with outcome and resultDigest and returns newly unlocked task IDs.
func (s *ShardedGoalStore) CompleteTask(taskID string, outcome nex.TaskOutcome, resultDigest string) ([]string, error) {
	raw, err := s.activeRaw()
	if err != nil {
		return nil, err
	}
	return raw.CompleteTask(taskID, outcome, resultDigest)
}

// CompleteTasksBatch atomically completes a batch of tasks across touched shards and propagates readiness.
func (s *ShardedGoalStore) CompleteTasksBatch(completions []nex.ShardedTaskCompletion) ([]string, error) {
	raw, err := s.activeRaw()
	if err != nil {
		return nil, err
	}
	return raw.CompleteTasksBatch(completions)
}

// GetTask returns a detached copy of taskID in O(1).
func (s *ShardedGoalStore) GetTask(taskID string) (nex.ShardedTask, error) {
	raw, err := s.activeRaw()
	if err != nil {
		return nex.ShardedTask{}, err
	}
	return raw.GetTask(taskID)
}

// ReadShard cold-reads all tasks stored in shard (using lock-free readDB on SQL backends).
func (s *ShardedGoalStore) ReadShard(shard int) ([]nex.ShardedTask, error) {
	raw, err := s.activeRaw()
	if err != nil {
		return nil, err
	}
	return raw.ReadShard(shard)
}

// ReadyCount returns the exact count of ready tasks in O(1).
func (s *ShardedGoalStore) ReadyCount() int {
	raw, err := s.activeRaw()
	if err != nil {
		return 0
	}
	return raw.ReadyCount()
}

// TaskCount returns the total number of tasks in O(1).
func (s *ShardedGoalStore) TaskCount() int {
	raw, err := s.activeRaw()
	if err != nil {
		return 0
	}
	return raw.TaskCount()
}

// InDegree returns the current unsatisfied dependency count for taskID in O(1).
func (s *ShardedGoalStore) InDegree(taskID string) (int, bool) {
	raw, err := s.activeRaw()
	if err != nil {
		return 0, false
	}
	return raw.InDegree(taskID)
}

// ShardCount returns the configured shard count.
func (s *ShardedGoalStore) ShardCount() int {
	raw, err := s.activeRaw()
	if err != nil {
		return 0
	}
	return raw.ShardCount()
}

// ShardForTask returns the deterministic SHA-256 shard index for taskID.
func (s *ShardedGoalStore) ShardForTask(taskID string) int {
	raw, err := s.activeRaw()
	if err != nil {
		return 0
	}
	return raw.ShardForTask(taskID)
}

// CompactShard compacts one shard's append-only log into a bounded snapshot.
func (s *ShardedGoalStore) CompactShard(shard int) error {
	raw, err := s.activeRaw()
	if err != nil {
		return err
	}
	return raw.CompactShard(shard)
}

// CompactAll compacts all shards in parallel.
func (s *ShardedGoalStore) CompactAll() error {
	raw, err := s.activeRaw()
	if err != nil {
		return err
	}
	return raw.CompactAll()
}

// SetReadDB configures an optional lock-free read-only SQL pool on SQL-backed stores.
func (s *ShardedGoalStore) SetReadDB(readDB *sql.DB) {
	raw, err := s.activeRaw()
	if err != nil {
		return
	}
	raw.SetReadDB(readDB)
}

// Reopen opens a fresh cold ShardedGoalStore instance backed by the same storage.
func (s *ShardedGoalStore) Reopen() (*ShardedGoalStore, error) {
	raw, err := s.activeRaw()
	if err != nil {
		return nil, err
	}
	reopened, err := raw.Reopen()
	if err != nil {
		return nil, err
	}
	return &ShardedGoalStore{
		raw:     reopened,
		backend: s.Backend(),
	}, nil
}

// Close closes the underlying ShardedGoalStore and releases any owned SwarmDBLease.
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
	raw := s.raw
	lease := s.lease
	s.lease = nil
	s.mu.Unlock()

	var firstErr error
	if raw != nil {
		firstErr = raw.Close()
	}
	if lease != nil {
		if lErr := lease.Release(); lErr != nil && firstErr == nil {
			firstErr = lErr
		}
	}
	return firstErr
}

// Stats returns ShardedStoreStats including shard sizes, task counts, and Go heap/cache metrics.
func (s *ShardedGoalStore) Stats(swarmID string) ShardedStoreStats {
	return s.StatsWithStores(swarmID, nil, nil)
}

// StatsWithStores returns ShardedStoreStats enriched with NexumStores cache and SQLite page-cache stats.
func (s *ShardedGoalStore) StatsWithStores(swarmID string, stores *NexumStores, lease *SwarmDBLease) ShardedStoreStats {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	out := ShardedStoreStats{
		SwarmID:        swarmID,
		HeapAllocBytes: ms.HeapAlloc,
		HeapInuseBytes: ms.HeapInuse,
		HeapSysBytes:   ms.HeapSys,
		HeapObjects:    ms.HeapObjects,
	}

	var raw *nex.ShardedGoalStore
	var backendName string
	if s != nil {
		s.mu.RLock()
		if !s.closed {
			raw = s.raw
			backendName = s.backend
			if lease == nil {
				lease = s.lease
			}
		}
		s.mu.RUnlock()
	} else if stores != nil {
		raw = stores.ShardedGoals
	}

	if raw != nil {
		st := raw.Stats()
		out.Enabled = true
		out.Backend = backendName
		out.ShardCount = st.ShardCount
		out.MaxShardBytes = st.MaxShardBytes
		out.TotalShardBytes = st.TotalShardBytes
		out.AvgShardBytes = st.AvgShardBytes
		out.TotalTasks = st.TotalTasks
		out.PendingTasks = st.PendingTasks
		out.ReadyTasks = st.ReadyTasks
		out.DequeuedTasks = st.DequeuedTasks
		out.CompletedTasks = st.CompletedTasks
		out.LogAppends = st.LogAppends
		out.Compactions = st.Compactions
		out.ReadOps = st.ReadOps
		out.WriteOps = st.WriteOps
		out.PerShardTasks = st.PerShardTasks
		out.PerShardBytes = st.PerShardBytes
		out.CacheBytes = st.TotalShardBytes
		out.CacheEntries = int64(st.TotalTasks)
		out.Raw = st
	}

	if stores != nil {
		stStats := stores.StatsWithLeaseCached(swarmID, lease)
		out.StoreCacheBytes = stStats.Total.CacheBytes
		out.CacheBytes += stStats.Total.CacheBytes
		out.CacheEntries += stStats.Total.CacheEntries
		out.SQLitePageBytes = stStats.SQLitePageCacheBytes
		out.SQLiteCapBytes = stStats.SQLiteCacheCapBytes
	} else if lease != nil {
		estBytes, capBytes, _ := lease.CachedPageCacheStats()
		out.SQLitePageBytes = estBytes
		out.SQLiteCapBytes = capBytes
	}
	return out
}

// ShardedStats returns ShardedStoreStats for this NexumStores bundle.
func (ns *NexumStores) ShardedStats(swarmID string) ShardedStoreStats {
	if ns == nil || ns.ShardedGoals == nil {
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		st := ShardedStoreStats{
			SwarmID:        swarmID,
			HeapAllocBytes: ms.HeapAlloc,
			HeapInuseBytes: ms.HeapInuse,
			HeapSysBytes:   ms.HeapSys,
			HeapObjects:    ms.HeapObjects,
		}
		if ns != nil {
			s := ns.Stats(swarmID)
			st.StoreCacheBytes = s.Total.CacheBytes
			st.CacheBytes = s.Total.CacheBytes
			st.CacheEntries = s.Total.CacheEntries
		}
		return st
	}
	return WrapShardedGoalStore(ns.ShardedGoals, "attached").StatsWithStores(swarmID, ns, nil)
}

// SwarmShardedStats returns ShardedStoreStats for swarmID (including resident Nexum and SQLite cache telemetry).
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

	if stores.ShardedGoals == nil {
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		s := stores.StatsWithLeaseCached(swarmID, lease)
		return ShardedStoreStats{
			SwarmID:         swarmID,
			Enabled:         false,
			HeapAllocBytes:  ms.HeapAlloc,
			HeapInuseBytes:  ms.HeapInuse,
			HeapSysBytes:    ms.HeapSys,
			HeapObjects:     ms.HeapObjects,
			StoreCacheBytes: s.Total.CacheBytes,
			CacheBytes:      s.Total.CacheBytes,
			CacheEntries:    s.Total.CacheEntries,
			SQLitePageBytes: s.SQLitePageCacheBytes,
			SQLiteCapBytes:  s.SQLiteCacheCapBytes,
		}, nil
	}
	return WrapShardedGoalStore(stores.ShardedGoals, "swarm").StatsWithStores(swarmID, stores, lease), nil
}

// OpenSwarmShardedGoalStore opens a ShardedGoalStore bound to swarmID's Manager backend and vault key.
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
