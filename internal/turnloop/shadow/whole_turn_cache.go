package shadow

import (
	"cmp"
	"maps"
	"slices"
	"sync"

	"github.com/WillBeebe/mater/kernel"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

type wtBatchCacheKey struct {
	policyVersion  string
	actorRole      contract.MemberRole
	snapshotDigest string
	indexEpoch     uint64
}

type wtDimCacheKey struct {
	policyVersion string
	dim           contract.Dimension
}

type wtCachedDimEntry struct {
	inputDigest string
	snapshotID  string
	disposition contract.DimensionDisposition
}

type wtSwarmCache struct {
	batchCache      map[wtBatchCacheKey]contract.DecisionBatch
	batchCacheOrder []wtBatchCacheKey
	dimCache        map[wtDimCacheKey]wtCachedDimEntry
	dimPolicies     []string
	priorSources    []kernel.SourceEntry
	cachedValues    []kernel.CachedValue
	sourceRevs      map[string]uint64
	lastDecision    *WholeTurnDecision
}

func newWTSwarmCache() *wtSwarmCache {
	return &wtSwarmCache{
		batchCache: make(map[wtBatchCacheKey]contract.DecisionBatch),
		dimCache:   make(map[wtDimCacheKey]wtCachedDimEntry),
		sourceRevs: make(map[string]uint64),
	}
}

// WholeTurnCache is a strictly independent, bounded, concurrency-safe per-swarm
// shadow cache holding coalesced batches, dimension reuse entries, and Mater
// incremental source/view caches. It never shares pointers or state with the
// legacy FrontierIndex or oracle caches.
type WholeTurnCache struct {
	mu     sync.RWMutex
	swarms map[string]*wtSwarmCache
	order  []string
}

// NewWholeTurnCache allocates an empty independent shadow cache.
func NewWholeTurnCache() *WholeTurnCache {
	return &WholeTurnCache{
		swarms: make(map[string]*wtSwarmCache),
	}
}

// Reset clears all cached entries across all swarms.
func (c *WholeTurnCache) Reset() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.swarms = make(map[string]*wtSwarmCache)
	c.order = nil
}

// ResetSwarm clears cached entries for one swarm only.
func (c *WholeTurnCache) ResetSwarm(swarmID string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.swarms, swarmID)
	c.order = slices.DeleteFunc(c.order, func(id string) bool { return id == swarmID })
}

// HasCachedBatch reports whether swarmID currently holds a cached coalesced
// batch matching the exact key, without mutating the cache or invoking callbacks.
func (c *WholeTurnCache) HasCachedBatch(
	swarmID, policyVersion string,
	actorRole contract.MemberRole,
	snapshotDigest string,
	indexEpoch uint64,
) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	s, ok := c.swarms[swarmID]
	if !ok {
		return false
	}
	_, found := s.batchCache[wtBatchCacheKey{
		policyVersion:  policyVersion,
		actorRole:      actorRole,
		snapshotDigest: snapshotDigest,
		indexEpoch:     indexEpoch,
	}]
	return found
}

type wtCacheState struct {
	snapshot     collective.IndexCacheSnapshot
	priorSources []kernel.SourceEntry
	cachedValues []kernel.CachedValue
	sourceRevs   map[string]uint64
	lastDecision *WholeTurnDecision
}

func (c *WholeTurnCache) readState(swarmID string) wtCacheState {
	if c == nil {
		return wtCacheState{}
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	s, ok := c.swarms[swarmID]
	if !ok {
		return wtCacheState{}
	}
	st := wtCacheState{
		priorSources: cloneSourceEntries(s.priorSources),
		cachedValues: cloneCachedValues(s.cachedValues),
		sourceRevs:   maps.Clone(s.sourceRevs),
		lastDecision: cloneWholeTurnDecision(s.lastDecision),
	}
	if len(s.batchCache) > 0 {
		st.snapshot.Batches = make([]collective.CachedBatchSnapshot, 0, len(s.batchCache))
		for k, b := range s.batchCache {
			st.snapshot.Batches = append(st.snapshot.Batches, collective.CachedBatchSnapshot{
				PolicyVersion:  k.policyVersion,
				ActorRole:      k.actorRole,
				SnapshotDigest: k.snapshotDigest,
				IndexEpoch:     k.indexEpoch,
				Batch:          collective.CloneDecisionBatch(b),
			})
		}
		slices.SortFunc(st.snapshot.Batches, func(a, b collective.CachedBatchSnapshot) int {
			if d := cmp.Compare(a.PolicyVersion, b.PolicyVersion); d != 0 {
				return d
			}
			if d := cmp.Compare(string(a.ActorRole), string(b.ActorRole)); d != 0 {
				return d
			}
			if d := cmp.Compare(a.SnapshotDigest, b.SnapshotDigest); d != 0 {
				return d
			}
			return cmp.Compare(a.IndexEpoch, b.IndexEpoch)
		})
	}
	if len(s.dimCache) > 0 {
		st.snapshot.Dimensions = make([]collective.CachedDimensionSnapshot, 0, len(s.dimCache))
		for k, e := range s.dimCache {
			st.snapshot.Dimensions = append(st.snapshot.Dimensions, collective.CachedDimensionSnapshot{
				PolicyVersion: k.policyVersion,
				Dimension:     k.dim,
				InputDigest:   e.inputDigest,
				SnapshotID:    e.snapshotID,
				Disposition:   wtCloneDisposition(e.disposition),
			})
		}
		slices.SortFunc(st.snapshot.Dimensions, func(a, b collective.CachedDimensionSnapshot) int {
			if d := cmp.Compare(a.PolicyVersion, b.PolicyVersion); d != 0 {
				return d
			}
			return cmp.Compare(string(a.Dimension), string(b.Dimension))
		})
	}
	return st
}

// Snapshot returns a canonically sorted, deep-cloned copy of swarmID's cached
// batch and dimension entries.
func (c *WholeTurnCache) Snapshot(swarmID string) collective.IndexCacheSnapshot {
	return c.readState(swarmID).snapshot
}

func (c *WholeTurnCache) recordPass(swarmID string, res WholeTurnResult) {
	if c == nil || swarmID == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	s, ok := c.swarms[swarmID]
	if !ok {
		if len(c.order) >= MaxWholeTurnCachedSwarms {
			evict := c.order[0]
			c.order = c.order[1:]
			delete(c.swarms, evict)
		}
		s = newWTSwarmCache()
		c.swarms[swarmID] = s
		c.order = append(c.order, swarmID)
	}

	if len(res.Sources) > 0 {
		s.priorSources = cloneSourceEntries(res.Sources)
		for _, src := range res.Sources {
			s.sourceRevs[src.ID] = src.Revision
		}
	}
	if len(res.Views) > 0 {
		s.cachedValues = MergeCachedValues(s.cachedValues, res.Views)
	}
	if res.Decision == nil {
		return
	}
	s.lastDecision = cloneWholeTurnDecision(res.Decision)

	dec := res.Decision
	if dec.ShouldStoreDims {
		if !slices.Contains(s.dimPolicies, dec.EffectivePolicyVersion) {
			if len(s.dimPolicies) >= MaxWholeTurnCachedPolicies {
				evictPol := s.dimPolicies[0]
				s.dimPolicies = s.dimPolicies[1:]
				for _, d := range contract.AllDimensions() {
					delete(s.dimCache, wtDimCacheKey{policyVersion: evictPol, dim: d})
				}
			}
			s.dimPolicies = append(s.dimPolicies, dec.EffectivePolicyVersion)
		}
		items := dec.Batch.Dispositions.Slice()
		for i, d := range contract.AllDimensions() {
			if dec.ComputedDimDigests[i] == "" {
				continue
			}
			disp := wtCloneDisposition(items[i])
			origSnap := dec.Batch.SnapshotID
			if disp.ReusedFromSnapshotID != "" {
				origSnap = disp.ReusedFromSnapshotID
			}
			disp.ReusedFromSnapshotID = ""
			s.dimCache[wtDimCacheKey{policyVersion: dec.EffectivePolicyVersion, dim: d}] = wtCachedDimEntry{
				inputDigest: dec.ComputedDimDigests[i],
				snapshotID:  origSnap,
				disposition: disp,
			}
		}
	}
	if dec.ShouldStoreBatch {
		key := wtBatchCacheKey{
			policyVersion:  dec.EffectivePolicyVersion,
			actorRole:      dec.ActorRole,
			snapshotDigest: dec.SnapshotDigest,
			indexEpoch:     dec.IndexEpoch,
		}
		if _, exists := s.batchCache[key]; !exists {
			if len(s.batchCacheOrder) >= MaxWholeTurnCachedBatches {
				evict := s.batchCacheOrder[0]
				s.batchCacheOrder = s.batchCacheOrder[1:]
				delete(s.batchCache, evict)
			}
			s.batchCacheOrder = append(s.batchCacheOrder, key)
		}
		s.batchCache[key] = collective.CloneDecisionBatch(dec.Batch)
	}
}

func wtCloneDisposition(d contract.DimensionDisposition) contract.DimensionDisposition {
	cp := d
	cp.EvidenceRefs = slices.Clone(d.EvidenceRefs)
	cp.BlockerOverlay = d.BlockerOverlay.Clone()
	return cp
}

func cloneWholeTurnDecision(d *WholeTurnDecision) *WholeTurnDecision {
	if d == nil {
		return nil
	}
	cp := *d
	cp.ReusedDimensions = slices.Clone(d.ReusedDimensions)
	cp.Batch = collective.CloneDecisionBatch(d.Batch)
	return &cp
}
