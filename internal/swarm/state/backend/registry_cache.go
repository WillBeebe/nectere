package backend

import (
	"cmp"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"slices"
	"sync/atomic"
	"time"
)

type registryCacheTracker struct{ approxBytes, trimmedCount atomic.Int64 }

func getRegistryCacheTracker(m *Registry) *registryCacheTracker {
	if m == nil {
		return nil
	}
	if existing := m.storeCacheTracker.Load(); existing != nil {
		return existing
	}
	created := &registryCacheTracker{}
	if m.storeCacheTracker.CompareAndSwap(nil, created) {
		return created
	}
	return m.storeCacheTracker.Load()
}

func adjustRegistryCacheTotal(m *Registry, delta int64) {
	t := getRegistryCacheTracker(m)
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

func (m *Registry) maybeTriggerCacheRebalance(ls *Residency, stores *NexumStores) {
	if m == nil || ls == nil || stores == nil || m.nexumTotalCacheCapBytes.Load() <= 0 || m.closing.Load() {
		return
	}
	ls.storesMu.Lock()
	lease := ls.storesLease
	ls.storesMu.Unlock()
	curBytes := stores.StatsWithLeaseCached(ls.swarmID, lease).CombinedCacheBytes
	prev := ls.lastCheckedCacheBytes.Load()
	if curBytes < prev {
		if ls.lastCheckedCacheBytes.CompareAndSwap(prev, curBytes) {
			adjustRegistryCacheTotal(m, curBytes-prev)
		}
		return
	}
	if curBytes-prev < cacheRebalanceGrowthBytes || !ls.lastCheckedCacheBytes.CompareAndSwap(prev, curBytes) {
		return
	}
	adjustRegistryCacheTotal(m, curBytes-prev)
	if tracker := getRegistryCacheTracker(m); tracker != nil {
		approxTotal, hasTrimmed := tracker.approxBytes.Load(), tracker.trimmedCount.Load() > 0
		if approxTotal <= m.nexumTotalCacheCapBytes.Load() && (!hasTrimmed || approxTotal > m.nexumTotalCacheCapBytes.Load()*80/100) {
			return
		}
	}
	m.scheduleMu.Lock()
	if m.closing.Load() || !m.rebalanceInFlight.CompareAndSwap(false, true) {
		m.scheduleMu.Unlock()
		return
	}
	m.asyncWG.Add(1)
	m.scheduleMu.Unlock()
	go func() {
		defer m.asyncWG.Done()
		defer m.rebalanceInFlight.Store(false)
		m.Rebalance()
	}()
}

func (m *Registry) SwarmCacheStats(swarmID string) model.SwarmStoreStats {
	m.mu.Lock()
	ls := m.entries[swarmID]
	m.mu.Unlock()
	if ls == nil {
		return model.SwarmStoreStats{SwarmID: swarmID}
	}
	stores, lease, release, ok := ls.TryAcquire()
	if !ok {
		return model.SwarmStoreStats{SwarmID: swarmID}
	}
	defer release()
	return stores.StatsWithLease(swarmID, lease)
}

type cacheItem struct {
	ls                             *Residency
	stores                         *NexumStores
	lease                          *SwarmDBLease
	poolLease                      *SwarmDBLease
	release                        func()
	swarmID                        string
	depth                          int
	lastAct, cur, capB, def, floor int64
}

func (m *Registry) collectResidentCacheState(defaultCap int64) (entries, sqlItems []*cacheItem, nexumSum, sqliteSum int64) {
	swarms := m.snapshotResidencies()
	entries, sqlItems = make([]*cacheItem, 0, len(swarms)), make([]*cacheItem, 0, len(swarms))
	seenHandles := make(map[PoolID]int, len(swarms))
	for _, ls := range swarms {
		stores, _, rel, ok := ls.TryAcquire()
		if !ok {
			continue
		}
		ls.storesMu.Lock()
		capB, lease := cmp.Or(ls.storesCapBytes, defaultCap), ls.storesLease
		ls.storesMu.Unlock()
		curB, lastAct := stores.Stats(ls.swarmID).Total.CacheBytes, ls.lastActivity()
		nexumSum += curB
		entries = append(entries, &cacheItem{ls: ls, stores: stores, lease: lease, release: rel, swarmID: ls.swarmID, depth: ls.depth, lastAct: lastAct, cur: curB, capB: capB, def: defaultCap})
		if lease != nil && !lease.PoolID().IsZero() {
			if idx, exists := seenHandles[lease.PoolID()]; !exists {
				est, capSQL, conns := lease.PageCacheStats()
				var defSQL int64
				if conns > 0 && defaultCap > 0 {
					defSQL = lease.DefaultPageCacheBytes()
				}
				seenHandles[lease.PoolID()] = len(sqlItems)
				sqlItems = append(sqlItems, &cacheItem{
					poolLease: lease, swarmID: ls.swarmID, depth: ls.depth, lastAct: lastAct,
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

func (m *Registry) DaemonCacheStats() (nexumBytes, sqliteBytes, combinedBytes int64) {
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
	if it.poolLease != nil {
		newEst, newCap := it.poolLease.ApplyPageCacheBudget(target)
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

func (m *Registry) Rebalance() {
	if m == nil || m.nexumTotalCacheCapBytes.Load() <= 0 || m.nexumCacheBytesPerSwarm.Load() < 0 {
		return
	}
	m.rebalanceMu.Lock()
	defer m.rebalanceMu.Unlock()

	totalCap, defaultCap := m.nexumTotalCacheCapBytes.Load(), cmp.Or(m.nexumCacheBytesPerSwarm.Load(), int64(DefaultNexumCacheMB)<<20)
	entries, sqlItems, nexumSum, sqliteSum := m.collectResidentCacheState(defaultCap)
	defer func() {
		if m.closing.Load() {
			m.storeCacheTracker.Store(nil)
		} else if tracker := getRegistryCacheTracker(m); tracker != nil {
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
