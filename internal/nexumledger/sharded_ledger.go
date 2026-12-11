package nexumledger

import (
	"cmp"
	"errors"
	"fmt"
	"runtime/metrics"
	"strings"

	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	EnvGoalStore     = "NECTERE_GOAL_STORE"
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

func OpenRunLedgerWithOptions(baseDir, runID, purpose, constraints, completionPolicy string, key []byte, opts RunLedgerOptions) (*RunLedger, error) {
	return openRunLedgerCore(baseDir, runID, purpose, constraints, completionPolicy, key, opts)
}

func (l *RunLedger) requireSharded(mustExist bool) (*nex.ShardedGoalStore, error) {
	if l == nil {
		if mustExist {
			return nil, errors.New("nil RunLedger")
		}
		return nil, nil
	}
	l.mu.Lock()
	sg := l.shardedGoals
	l.mu.Unlock()
	if sg == nil && mustExist {
		return nil, errors.New("RunLedger ShardedGoalStore is not enabled")
	}
	return sg, nil
}

func withSharded1[A, R any](l *RunLedger, fn func(*nex.ShardedGoalStore, A) (R, error), a A) (R, error) {
	sg, err := l.requireSharded(true)
	if err != nil {
		var zero R
		return zero, err
	}
	return fn(sg, a)
}

func (l *RunLedger) GoalStoreMode() string {
	if l == nil {
		return GoalStoreDefault
	}
	return cmp.Or(l.goalStoreMode, GoalStoreDefault)
}
func (l *RunLedger) ShardedGoalStore() *nex.ShardedGoalStore {
	sg, _ := l.requireSharded(false)
	return sg
}

func (l *RunLedger) Close() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	sg, owns := l.shardedGoals, l.ownsShardedGoals
	l.shardedGoals, l.ownsShardedGoals = nil, false
	l.mu.Unlock()
	if owns && sg != nil {
		return sg.Close()
	}
	return nil
}

func (l *RunLedger) RegisterShardedTasksBatch(specs []nex.TaskSpec) error {
	sg, err := l.requireSharded(true)
	if err != nil || len(specs) == 0 {
		return err
	}
	tasks := make([]nex.ShardedTask, len(specs))
	for i, sp := range specs {
		tasks[i] = nex.ShardedTaskFromSpec(sp)
	}
	return sg.PutTasksBatch(tasks)
}

func (l *RunLedger) PutShardedTasksBatch(tasks []nex.ShardedTask) error {
	_, err := withSharded1(l, func(sg *nex.ShardedGoalStore, t []nex.ShardedTask) (struct{}, error) {
		return struct{}{}, sg.PutTasksBatch(t)
	}, tasks)
	return err
}

func (l *RunLedger) ReadyDequeue() (nex.ShardedTask, bool, error) {
	sg, err := l.requireSharded(true)
	if err != nil {
		return nex.ShardedTask{}, false, err
	}
	return sg.ReadyDequeue()
}

func (l *RunLedger) ReadyBatch(n int) ([]nex.ShardedTask, error) {
	return withSharded1(l, (*nex.ShardedGoalStore).ReadyBatch, n)
}
func (l *RunLedger) CompleteShardedTasksBatch(c []nex.ShardedTaskCompletion) ([]string, error) {
	return withSharded1(l, (*nex.ShardedGoalStore).CompleteTasksBatch, c)
}

// ShardedStats returns ShardedLedgerStats when ShardedGoalStore is enabled (plus live heap stats).
func (l *RunLedger) ShardedStats() (ShardedLedgerStats, bool) {
	if l == nil {
		return ShardedLedgerStats{}, false
	}
	sg, _ := l.requireSharded(false)
	var allocB, unusedB, objs uint64
	samples := [3]metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}, {Name: "/memory/classes/heap/unused:bytes"}, {Name: "/gc/heap/objects:objects"}}
	metrics.Read(samples[:])
	for i, dst := range [3]*uint64{&allocB, &unusedB, &objs} {
		if samples[i].Value.Kind() == metrics.KindUint64 {
			*dst = samples[i].Value.Uint64()
		}
	}
	out := ShardedLedgerStats{GoalStoreMode: nonEmpty(l.goalStoreMode, GoalStoreDefault), HeapAllocBytes: allocB, HeapInuseBytes: allocB + unusedB, HeapObjects: objs}
	if sg == nil {
		return out, false
	}
	st := sg.Stats()
	var gBytes, gEntries int64
	if l.goals != nil {
		gs := l.goals.Stats()
		gBytes, gEntries = gs.CacheBytes, gs.CacheEntries
	}
	out.Enabled, out.GoalStoreMode = true, GoalStoreSharded
	out.ShardCount, out.MaxShardBytes, out.TotalShardBytes, out.AvgShardBytes = st.ShardCount, st.MaxShardBytes, st.TotalShardBytes, st.AvgShardBytes
	out.TotalTasks, out.PendingTasks, out.ReadyTasks, out.DequeuedTasks, out.CompletedTasks = st.TotalTasks, st.PendingTasks, st.ReadyTasks, st.DequeuedTasks, st.CompletedTasks
	out.LogAppends, out.Compactions, out.CacheBytes, out.CacheEntries = st.LogAppends, st.Compactions, st.TotalShardBytes+gBytes, int64(st.TotalTasks)+gEntries
	return out, true
}
