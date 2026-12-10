package nexumledger

import (
	"errors"
	"fmt"
	"os"
	"runtime"
	"strings"

	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// EnvGoalStore selects the goal store mode ("default" v2 GoalStore, or "sharded" Nexum v3 ShardedGoalStore).
	EnvGoalStore = "NECTERE_GOAL_STORE"

	GoalStoreDefault = "default"
	GoalStoreSharded = "sharded"
)

// RunLedgerOptions configures optional Nexum v3 ShardedGoalStore wiring for a RunLedger.
type RunLedgerOptions struct {
	GoalStoreMode    string
	ShardConfig      nex.ShardedGoalStoreConfig
	UseMemorySharded bool
	ShardedStore     *nex.ShardedGoalStore
}

// ShardedLedgerStats reports ShardedGoalStore sizing, task lifecycle counts, and Go heap/cache stats.
type ShardedLedgerStats struct {
	Enabled         bool   `json:"enabled"`
	GoalStoreMode   string `json:"goal_store_mode"`
	ShardCount      int    `json:"shard_count"`
	MaxShardBytes   int64  `json:"max_shard_bytes"`
	TotalShardBytes int64  `json:"total_shard_bytes"`
	AvgShardBytes   int64  `json:"avg_shard_bytes"`
	TotalTasks      int    `json:"total_tasks"`
	PendingTasks    int    `json:"pending_tasks"`
	ReadyTasks      int    `json:"ready_tasks"`
	DequeuedTasks   int    `json:"dequeued_tasks"`
	CompletedTasks  int    `json:"completed_tasks"`
	LogAppends      int64  `json:"log_appends"`
	Compactions     int64  `json:"compactions"`
	HeapAllocBytes  uint64 `json:"heap_alloc_bytes"`
	HeapInuseBytes  uint64 `json:"heap_inuse_bytes"`
	HeapObjects     uint64 `json:"heap_objects"`
	CacheBytes      int64  `json:"cache_bytes"`
	CacheEntries    int64  `json:"cache_entries"`
}

func normalizeGoalStoreMode(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", GoalStoreDefault, "standard", "v2", "legacy":
		return GoalStoreDefault, nil
	case GoalStoreSharded, "v3":
		return GoalStoreSharded, nil
	default:
		return "", fmt.Errorf("unsupported %s=%q (want %q or %q)", EnvGoalStore, raw, GoalStoreDefault, GoalStoreSharded)
	}
}

func resolveLedgerGoalStoreMode(opts RunLedgerOptions) (string, error) {
	if strings.TrimSpace(opts.GoalStoreMode) != "" {
		return normalizeGoalStoreMode(opts.GoalStoreMode)
	}
	if opts.ShardedStore != nil || opts.UseMemorySharded {
		return GoalStoreSharded, nil
	}
	return normalizeGoalStoreMode(os.Getenv(EnvGoalStore))
}

// OpenRunLedgerWithOptions opens a RunLedger with explicit Nexum v3 ShardedGoalStore options
// while preserving full compatibility with v2 GoalStore, ProtocolStore, CoordinationStore, and AccordStore.
func OpenRunLedgerWithOptions(baseDir, runID, purpose, constraints, completionPolicy string, key []byte, opts RunLedgerOptions) (*RunLedger, error) {
	return openRunLedgerCore(baseDir, runID, purpose, constraints, completionPolicy, key, opts)
}

// GoalStoreMode returns the active goal store mode ("default" or "sharded").
func (l *RunLedger) GoalStoreMode() string {
	if l == nil || l.goalStoreMode == "" {
		return GoalStoreDefault
	}
	return l.goalStoreMode
}

// ShardedGoalStore returns the attached Nexum v3 ShardedGoalStore, or nil when running in v2 default mode.
func (l *RunLedger) ShardedGoalStore() *nex.ShardedGoalStore {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.shardedGoals
}

// Close releases any owned ShardedGoalStore resources.
func (l *RunLedger) Close() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	sg := l.shardedGoals
	owns := l.ownsShardedGoals
	l.shardedGoals = nil
	l.ownsShardedGoals = false
	l.mu.Unlock()
	if owns && sg != nil {
		return sg.Close()
	}
	return nil
}

// RegisterShardedTasksBatch adapts specs via nex.ShardedTaskFromSpec and atomically
// appends them into the RunLedger's ShardedGoalStore.
func (l *RunLedger) RegisterShardedTasksBatch(specs []nex.TaskSpec) error {
	if l == nil {
		return errors.New("nil RunLedger")
	}
	l.mu.Lock()
	sg := l.shardedGoals
	l.mu.Unlock()
	if sg == nil {
		return errors.New("RunLedger ShardedGoalStore is not enabled")
	}
	if len(specs) == 0 {
		return nil
	}
	tasks := make([]nex.ShardedTask, len(specs))
	for i, sp := range specs {
		tasks[i] = nex.ShardedTaskFromSpec(sp)
	}
	return sg.PutTasksBatch(tasks)
}

// PutShardedTasksBatch atomically appends a batch of ShardedTasks into the RunLedger's ShardedGoalStore.
func (l *RunLedger) PutShardedTasksBatch(tasks []nex.ShardedTask) error {
	if l == nil {
		return errors.New("nil RunLedger")
	}
	l.mu.Lock()
	sg := l.shardedGoals
	l.mu.Unlock()
	if sg == nil {
		return errors.New("RunLedger ShardedGoalStore is not enabled")
	}
	return sg.PutTasksBatch(tasks)
}

// ReadyDequeue pops one ready task in O(1) amortized time from the RunLedger's ShardedGoalStore.
func (l *RunLedger) ReadyDequeue() (nex.ShardedTask, bool, error) {
	if l == nil {
		return nex.ShardedTask{}, false, errors.New("nil RunLedger")
	}
	l.mu.Lock()
	sg := l.shardedGoals
	l.mu.Unlock()
	if sg == nil {
		return nex.ShardedTask{}, false, errors.New("RunLedger ShardedGoalStore is not enabled")
	}
	return sg.ReadyDequeue()
}

// ReadyBatch pops up to n ready tasks in O(1) amortized time per task from ShardedGoalStore.
func (l *RunLedger) ReadyBatch(n int) ([]nex.ShardedTask, error) {
	if l == nil {
		return nil, errors.New("nil RunLedger")
	}
	l.mu.Lock()
	sg := l.shardedGoals
	l.mu.Unlock()
	if sg == nil {
		return nil, errors.New("RunLedger ShardedGoalStore is not enabled")
	}
	return sg.ReadyBatch(n)
}

// CompleteShardedTasksBatch atomically completes a batch of tasks in ShardedGoalStore.
func (l *RunLedger) CompleteShardedTasksBatch(completions []nex.ShardedTaskCompletion) ([]string, error) {
	if l == nil {
		return nil, errors.New("nil RunLedger")
	}
	l.mu.Lock()
	sg := l.shardedGoals
	l.mu.Unlock()
	if sg == nil {
		return nil, errors.New("RunLedger ShardedGoalStore is not enabled")
	}
	return sg.CompleteTasksBatch(completions)
}

// ShardedStats returns ShardedLedgerStats when ShardedGoalStore is enabled (plus live heap stats).
func (l *RunLedger) ShardedStats() (ShardedLedgerStats, bool) {
	if l == nil {
		return ShardedLedgerStats{}, false
	}
	l.mu.Lock()
	sg := l.shardedGoals
	mode := l.goalStoreMode
	l.mu.Unlock()

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	if sg == nil {
		return ShardedLedgerStats{
			Enabled:        false,
			GoalStoreMode:  nonEmpty(mode, GoalStoreDefault),
			HeapAllocBytes: ms.HeapAlloc,
			HeapInuseBytes: ms.HeapInuse,
			HeapObjects:    ms.HeapObjects,
		}, false
	}
	st := sg.Stats()
	var goalCacheBytes int64
	var goalCacheEntries int64
	if l.goals != nil {
		gs := l.goals.Stats()
		goalCacheBytes = gs.CacheBytes
		goalCacheEntries = gs.CacheEntries
	}
	return ShardedLedgerStats{
		Enabled:         true,
		GoalStoreMode:   GoalStoreSharded,
		ShardCount:      st.ShardCount,
		MaxShardBytes:   st.MaxShardBytes,
		TotalShardBytes: st.TotalShardBytes,
		AvgShardBytes:   st.AvgShardBytes,
		TotalTasks:      st.TotalTasks,
		PendingTasks:    st.PendingTasks,
		ReadyTasks:      st.ReadyTasks,
		DequeuedTasks:   st.DequeuedTasks,
		CompletedTasks:  st.CompletedTasks,
		LogAppends:      st.LogAppends,
		Compactions:     st.Compactions,
		HeapAllocBytes:  ms.HeapAlloc,
		HeapInuseBytes:  ms.HeapInuse,
		HeapObjects:     ms.HeapObjects,
		CacheBytes:      st.TotalShardBytes + goalCacheBytes,
		CacheEntries:    int64(st.TotalTasks) + goalCacheEntries,
	}, true
}
