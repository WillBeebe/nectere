package swarm

import (
	"strings"
	"sync"
	"sync/atomic"
)

type cachedSwarmSummaries struct {
	summaries []SwarmSummary
	counts    SwarmCounts
	seq       uint64
}

// summariesCacheOwner is the Manager-scoped owner for the lock-free copy-on-write
// swarm summaries cache and monotonic mutation sequence counter.
type summariesCacheOwner struct {
	cache       atomic.Pointer[cachedSwarmSummaries]
	buildMu     sync.Mutex
	mutationSeq atomic.Uint64
}

func (o *summariesCacheOwner) MutationSeq() uint64 {
	if o == nil {
		return 0
	}
	return o.mutationSeq.Load()
}

// Invalidate bumps mutationSeq BEFORE clearing cache so concurrent readers observing
// a pre-mutation lightView either fail their seqBefore check or have any stale store
// rejected by Load()'s c.seq == seq verification.
func (o *summariesCacheOwner) Invalidate() {
	if o == nil {
		return
	}
	o.mutationSeq.Add(1)
	o.cache.Store(nil)
}

// Load returns the cached summaries only when its sequence matches the current
// mutationSeq, eliminating any TOCTOU window between a builder's seq check and store.
func (o *summariesCacheOwner) Load() (*cachedSwarmSummaries, uint64) {
	if o == nil {
		return nil, 0
	}
	seq := o.mutationSeq.Load()
	if c := o.cache.Load(); c != nil && c.seq == seq {
		return c, seq
	}
	return nil, seq
}

func (o *summariesCacheOwner) storeIfSeq(built *cachedSwarmSummaries, seqBefore uint64) {
	if o == nil || built == nil {
		return
	}
	if o.mutationSeq.Load() == seqBefore {
		o.cache.Store(built)
	}
}

func (o *summariesCacheOwner) clear() {
	if o == nil {
		return
	}
	o.cache.Store(nil)
}

// snapshotCache is the per-swarm scoped owner for published immutable copy-on-write
// snapshots and summaries-cache invalidation, keeping Manager and SwarmSnapshot fields
// off liveSwarm (preserving TestLiveSwarmRetainsOnlyScopedOwners).
type snapshotCache struct {
	published atomic.Pointer[SwarmSnapshot]
	summaries atomic.Pointer[summariesCacheOwner]
	buildMu   sync.Mutex
}

func (c *snapshotCache) bindSummaries(owner *summariesCacheOwner) {
	if c == nil || owner == nil {
		return
	}
	if c.summaries.Load() != owner {
		c.summaries.Store(owner)
	}
}

func (c *snapshotCache) loadPublished() *SwarmSnapshot {
	if c == nil {
		return nil
	}
	return c.published.Load()
}

func (c *snapshotCache) storePublished(snap *SwarmSnapshot) {
	if c == nil {
		return
	}
	c.published.Store(snap)
}

func (c *snapshotCache) casPublished(oldSnap, newSnap *SwarmSnapshot) bool {
	if c == nil {
		return false
	}
	return c.published.CompareAndSwap(oldSnap, newSnap)
}

func (c *snapshotCache) invalidatePublished() {
	if c == nil {
		return
	}
	c.published.Store(nil)
}

func (c *snapshotCache) invalidateSummaries() {
	if c == nil {
		return
	}
	if owner := c.summaries.Load(); owner != nil {
		owner.Invalidate()
	}
}

func (c *snapshotCache) clear() {
	if c == nil {
		return
	}
	c.published.Store(nil)
}

// MutationSeq returns a monotonically increasing sequence number bumped whenever
// swarm membership, summaries, or task state mutates.
func (m *Manager) MutationSeq() uint64 {
	if m == nil {
		return 0
	}
	return m.summaries.MutationSeq()
}

func (m *Manager) invalidateSummariesCache() {
	if m == nil {
		return
	}
	m.summaries.Invalidate()
}

func (m *Manager) getOrInternConvActKey(cid string) any {
	m.actKeyMu.RLock()
	box := m.convActKeyBox[cid]
	m.actKeyMu.RUnlock()
	if box != nil {
		return box
	}
	m.actKeyMu.Lock()
	if m.convActKeyBox == nil {
		m.convActKeyBox = make(map[string]any)
	}
	box = m.convActKeyBox[cid]
	if box == nil {
		box = "conv:" + cid
		m.convActKeyBox[cid] = box
	}
	m.actKeyMu.Unlock()
	return box
}

func (m *Manager) getOrInternMemActKey(sid, mn string) any {
	pair := memberActKeyPair{swarmID: sid, memberName: mn}
	m.actKeyMu.RLock()
	box := m.memActKeyBox[pair]
	m.actKeyMu.RUnlock()
	if box != nil {
		return box
	}
	m.actKeyMu.Lock()
	if m.memActKeyBox == nil {
		m.memActKeyBox = make(map[memberActKeyPair]any)
	}
	box = m.memActKeyBox[pair]
	if box == nil {
		box = "mem:" + sid + "|" + mn
		m.memActKeyBox[pair] = box
	}
	m.actKeyMu.Unlock()
	return box
}

func (m *Manager) pruneSwarmActivityKeys(swarmID string, convIDs []string) {
	if m == nil || swarmID == "" {
		return
	}
	m.actKeyMu.Lock()
	for pair, box := range m.memActKeyBox {
		if pair.swarmID == swarmID {
			m.memberActivityNano.Delete(box)
			if m.wsBus != nil {
				m.wsBus.DeleteMemberActivityKey(box)
			}
			delete(m.memActKeyBox, pair)
		}
	}
	for _, cid := range convIDs {
		cid = strings.TrimSpace(cid)
		if cid == "" {
			continue
		}
		if box := m.convActKeyBox[cid]; box != nil {
			m.memberActivityNano.Delete(box)
			delete(m.convActKeyBox, cid)
		}
		m.mcpSuccessSeq.Delete(cid)
	}
	m.actKeyMu.Unlock()
}

func (m *Manager) clearRuntimeCachesOnClose() {
	if shares := m.localAuthoritySharesOwner.Swap(nil); shares != nil {
		shares.WipeAll()
	}
	m.v3Accords.Store(nil)
	m.v3AuthorityLogs.Store(nil)
	m.summaries.clear()
	m.actKeyMu.Lock()
	m.convActKeyBox = nil
	m.memActKeyBox = nil
	m.actKeyMu.Unlock()
	m.memberActivityNano.Range(func(k, _ any) bool {
		m.memberActivityNano.Delete(k)
		return true
	})
	m.mcpSuccessSeq.Range(func(k, _ any) bool {
		m.mcpSuccessSeq.Delete(k)
		return true
	})
	m.histLRUMu.Lock()
	clear(m.histLRU)
	m.histLRU = nil
	m.histLRUMu.Unlock()
	m.syncIdxMu.Lock()
	m.writtenActiveConv = nil
	m.swarmConvEntries = nil
	m.syncIdxMu.Unlock()
	m.mu.Lock()
	for _, ls := range m.swarms {
		if ls != nil {
			ls.snapshots.clear()
			ls.lightView.Store(nil)
		}
	}
	m.swarms = nil
	m.byConv = nil
	m.treeTrackers = nil
	m.mu.Unlock()
}
