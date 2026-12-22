package backend

import (
	"runtime/metrics"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

// ReadShardedStats snapshots heap, shard and leased cache statistics without retaining domain state.
func ReadShardedStats(swarmID string, raw *nex.ShardedGoalStore, backendName string, stores *NexumStores, lease *SwarmDBLease) model.ShardedStoreStats {
	var heapAlloc, unusedB, freeB, releasedB, heapObjs uint64
	samples := [5]metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}, {Name: "/memory/classes/heap/unused:bytes"}, {Name: "/memory/classes/heap/free:bytes"}, {Name: "/memory/classes/heap/released:bytes"}, {Name: "/gc/heap/objects:objects"}}
	metrics.Read(samples[:])
	for i, dst := range [5]*uint64{&heapAlloc, &unusedB, &freeB, &releasedB, &heapObjs} {
		if samples[i].Value.Kind() == metrics.KindUint64 {
			*dst = samples[i].Value.Uint64()
		}
	}
	out := model.ShardedStoreStats{SwarmID: swarmID, HeapAllocBytes: heapAlloc, HeapInuseBytes: heapAlloc + unusedB, HeapSysBytes: heapAlloc + unusedB + freeB + releasedB, HeapObjects: heapObjs}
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
		if shLease := stores.ShardedLease(); shLease != nil && (lease == nil || shLease.PoolID() != lease.PoolID()) {
			shBytes, shCap, _ := shLease.CachedPageCacheStats()
			out.SQLitePageBytes += shBytes
			out.SQLiteCapBytes += shCap
		}
	} else if lease != nil {
		out.SQLitePageBytes, out.SQLiteCapBytes, _ = lease.CachedPageCacheStats()
	}
	return out
}

func (ns *NexumStores) ShardedStats(swarmID string) model.ShardedStoreStats {
	var raw *nex.ShardedGoalStore
	var kind string
	if ns != nil && ns.ShardedGoals != nil {
		raw = ns.ShardedGoals
		kind = "attached"
	}
	return ReadShardedStats(swarmID, raw, kind, ns, nil)
}
