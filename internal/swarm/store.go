// Package swarm implements Nectere's live Two-Plane Nexum Swarm engine.
package swarm

import (
	"cmp"
	"database/sql"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm/state/backend"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	EnvStoreBackend           = backend.EnvStoreBackend
	EnvSQLDriver              = backend.EnvSQLDriver
	EnvSQLDSN                 = backend.EnvSQLDSN
	EnvPostgresDSN            = backend.EnvPostgresDSN
	EnvPostgresDriver         = backend.EnvPostgresDriver
	EnvPostgresReadDSN        = backend.EnvPostgresReadDSN
	DefaultPostgresDriver     = backend.DefaultPostgresDriver
	EnvNexumCacheMB           = backend.EnvNexumCacheMB
	DefaultNexumCacheMB       = backend.DefaultNexumCacheMB
	EnvNexumTotalCacheMB      = backend.EnvNexumTotalCacheMB
	DefaultNexumTotalCacheMB  = backend.DefaultNexumTotalCacheMB
	StoreBackendLocal         = backend.StoreBackendLocal
	StoreBackendSQLite        = backend.StoreBackendSQLite
	StoreBackendPostgres      = backend.StoreBackendPostgres
	EnvSQLiteLayout           = backend.EnvSQLiteLayout
	SQLiteLayoutPerSwarm      = backend.SQLiteLayoutPerSwarm
	SQLiteLayoutPerTree       = backend.SQLiteLayoutPerTree
	cacheRebalanceGrowthBytes = int64(8 << 20)
	cacheRebalanceMinFloor    = int64(512 << 10)
	cacheRebalanceMaxFloor    = int64(4 << 20)
	cacheRebalanceCooldown    = 60 * time.Second
	sqliteMinCachePages       = -256
)

const dbOwnerMarkerFile = ".db_owner"

var ErrSwarmBackendSplitBrain = backend.ErrSwarmBackendSplitBrain
var SQLiteWALPragmas = backend.SQLiteWALPragmas

type NexumStores = backend.NexumStores
type SwarmDBLease = backend.SwarmDBLease
type StoreBackend = backend.StoreBackend
type DepthAwareStoreBackend = backend.DepthAwareStoreBackend
type ShardedGoalStoreBackend = backend.ShardedGoalStoreBackend
type SQLStoreBackend = backend.SQLStoreBackend
type LocalEncryptedBackend = backend.LocalEncryptedBackend
type autoDetectStoreBackend = backend.AutoDetectStoreBackend

func SQLiteLayoutFromEnv() string { return backend.SQLiteLayoutFromEnv() }
func DefaultStoreBackendFromEnv(dir string, key []byte) (StoreBackend, error) {
	return backend.DefaultStoreBackendFromEnv(dir, key)
}
func NewLocalEncryptedBackend(dir string, key []byte) *LocalEncryptedBackend {
	return backend.NewLocalEncryptedBackend(dir, key)
}
func NewSQLStoreBackend(db *sql.DB, d nex.SQLDialect, key []byte) (*SQLStoreBackend, error) {
	return backend.NewSQLStoreBackend(db, d, key)
}
func NewSQLStoreBackendWithReadDB(db, readDB *sql.DB, d nex.SQLDialect, key []byte) (*SQLStoreBackend, error) {
	return backend.NewSQLStoreBackendWithReadDB(db, readDB, d, key)
}
func NewSQLiteFileBackend(dir, driver, dsn string, key []byte) (*SQLStoreBackend, error) {
	return backend.NewSQLiteFileBackend(dir, driver, dsn, key)
}
func openSwarmStoresAtDepth(b StoreBackend, id string, d int) (*NexumStores, error) {
	return backend.OpenStoresAtDepth(b, id, d)
}
func openSwarmStoresWithLeaseAtDepth(b StoreBackend, id string, d int) (*NexumStores, *SwarmDBLease, error) {
	return backend.OpenStoresWithLeaseAtDepth(b, id, d)
}
func openSwarmStoresWithOptionsAtDepth(b StoreBackend, id string, d int, o ShardedGoalStoreOptions) (*NexumStores, *SwarmDBLease, error) {
	return backend.OpenStoresWithOptionsAtDepth(b, id, d, o)
}
func closeStoresLease(s *NexumStores, l *SwarmDBLease) error { return backend.CloseStoresLease(s, l) }
func closeBackendSwarmDB(b StoreBackend, id string) error    { return backend.CloseSwarmDB(b, id) }
func readDBOwnerMarker(dir string) (string, error)           { return backend.ReadDBOwnerMarker(dir) }
func bindBackendSwarmDBOwner(b StoreBackend, dir, child, parent, root string) error {
	return backend.BindSwarmDBOwner(b, dir, child, parent, root)
}
func resolveConcreteBackend(b StoreBackend, dir, id string) (string, *SQLStoreBackend, *LocalEncryptedBackend, error) {
	return backend.ResolveConcreteBackend(b, dir, id)
}
func resolveSwarmBackendMode(dir, mode string) (string, error) {
	return backend.ResolveSwarmBackendMode(dir, mode)
}
func nexumCacheBudgetBytesFromEnv() int64           { return backend.NexumCacheBudgetBytesFromEnv() }
func nexumTotalCacheBudgetBytesFromEnv() int64      { return backend.NexumTotalCacheBudgetBytesFromEnv() }
func applyNexumCacheBudget(s *NexumStores, n int64) { backend.ApplyNexumCacheBudget(s, n) }
func computeDynamicCacheFloor(n int64, active int) int64 {
	return backend.ComputeDynamicCacheFloor(n, active)
}
func addStoreStats(a, b nex.StoreStats) nex.StoreStats { return backend.AddStoreStats(a, b) }
func sqliteReadURI(p string, d int) (string, error)    { return backend.SQLiteReadURI(p, d) }
func sqliteWriteURI(p string, d int) (string, error)   { return backend.SQLiteWriteURI(p, d) }

// P07 compatibility bridge, removed at P19 when aggregate residency is transferred.
// liveSwarm remains the only owner of resident store references, borrower counts,
// closing/idle flags, and activity/cap values. This bridge acquires/releases those
// references and coordinates daemon cache budgets. Backend owns physical pools,
// schema/page caches and ref-counted SQL leases; no lower package can call Manager.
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

func getManagerCacheTracker(m *Manager) *managerCacheTracker {
	if m == nil {
		return nil
	}
	if existing := m.storeCacheTracker.Load(); existing != nil {
		return existing
	}
	created := &managerCacheTracker{}
	if m.storeCacheTracker.CompareAndSwap(nil, created) {
		return created
	}
	return m.storeCacheTracker.Load()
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
	poolLease                      *SwarmDBLease
	release                        func()
	swarmID                        string
	depth                          int
	lastAct, cur, capB, def, floor int64
}

func (m *Manager) collectResidentCacheState(defaultCap int64) (entries, sqlItems []*cacheItem, nexumSum, sqliteSum int64) {
	swarms := m.snapshotLiveSwarms()
	entries, sqlItems = make([]*cacheItem, 0, len(swarms)), make([]*cacheItem, 0, len(swarms))
	seenHandles := make(map[backend.PoolID]int, len(swarms))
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
			m.storeCacheTracker.Store(nil)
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
