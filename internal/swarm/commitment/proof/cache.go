package proof

import (
	"container/list"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// DefaultProofCacheMaxEntries caps VerifiedProofCache cardinality so memory stays bounded.
	DefaultProofCacheMaxEntries = 4096
	// DefaultProofCacheMaxBytes caps VerifiedProofCache approximate payload memory at 4 MiB.
	DefaultProofCacheMaxBytes int64 = 4 << 20

	proofCacheKeyDomain = "nectere/proof-cache/v1"
)

type proofCacheEntry struct {
	key    string
	val    any
	weight int64
}

// VerifiedProofCache is a concurrency-safe, bounded LRU cache storing ONLY
// offline-verified Nexum proofs keyed strictly by canonical SHA-256 digests and
// exact expected verification pins. Failed or tampered proofs are never cached
// and always fail closed at full 3072-bit / Ed25519 / SHA-256 strength.
type VerifiedProofCache struct {
	mu         sync.Mutex
	maxEntries int
	maxBytes   int64
	curBytes   int64
	ll         *list.List
	entries    map[string]*list.Element

	hits   atomic.Int64
	misses atomic.Int64
	evicts atomic.Int64
}

var defaultProofCache = NewVerifiedProofCache(DefaultProofCacheMaxEntries, DefaultProofCacheMaxBytes)

// DefaultProofCache returns the process-wide bounded VerifiedProofCache shared
// across swarm /verify, nex_proof_export, and offline ProofVerifierEngine checks.
func DefaultProofCache() *VerifiedProofCache {
	return defaultProofCache
}

// NewVerifiedProofCache creates a bounded LRU proof cache. Non-positive limits
// fall back to DefaultProofCacheMaxEntries / DefaultProofCacheMaxBytes.
func NewVerifiedProofCache(maxEntries int, maxBytes int64) *VerifiedProofCache {
	if maxEntries <= 0 {
		maxEntries = DefaultProofCacheMaxEntries
	}
	if maxBytes <= 0 {
		maxBytes = DefaultProofCacheMaxBytes
	}
	return &VerifiedProofCache{
		maxEntries: maxEntries,
		maxBytes:   maxBytes,
		ll:         list.New(),
		entries:    make(map[string]*list.Element, min(maxEntries, 64)),
	}
}

// ProofCacheKey builds an injective, length-framed, domain-separated SHA-256 cache key.
func ProofCacheKey(domain string, parts ...[]byte) string {
	h := sha256.New()
	writeFramedPart(h, []byte(proofCacheKeyDomain))
	writeFramedPart(h, []byte(domain))
	for _, p := range parts {
		writeFramedPart(h, p)
	}
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return hex.EncodeToString(sum[:])
}

func writeFramedPart(h interface{ Write([]byte) (int, error) }, p []byte) {
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(p)))
	_, _ = h.Write(lenBuf[:])
	if len(p) > 0 {
		_, _ = h.Write(p)
	}
}

func uint64KeyBytes(v uint64) []byte {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], v)
	return b[:]
}

func boolKeyByte(v bool) []byte {
	if v {
		return []byte{1}
	}
	return []byte{0}
}

// canonicalJSONDigest returns the SHA-256 hex digest and encoded byte length of v.
func canonicalJSONDigest(v any) (string, int64, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return "", 0, err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), int64(len(raw)), nil
}

// Get retrieves a previously verified proof payload and promotes it to MRU.
func (c *VerifiedProofCache) Get(key string) (any, bool) {
	if c == nil || key == "" {
		return nil, false
	}
	c.mu.Lock()
	el, ok := c.entries[key]
	if ok {
		c.ll.MoveToFront(el)
		val := el.Value.(*proofCacheEntry).val
		c.mu.Unlock()
		c.hits.Add(1)
		return val, true
	}
	c.mu.Unlock()
	c.misses.Add(1)
	return nil, false
}

// Put inserts or refreshes a verified proof entry under weight bytes and evicts LRU items if over budget.
func (c *VerifiedProofCache) Put(key string, val any, weight int64) {
	if c == nil || key == "" {
		return
	}
	if weight <= 0 {
		weight = 256
	}
	if c.maxBytes > 0 && weight > c.maxBytes {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.entries[key]; ok {
		ent := el.Value.(*proofCacheEntry)
		c.curBytes -= ent.weight
		ent.val = val
		ent.weight = weight
		c.curBytes += weight
		c.ll.MoveToFront(el)
	} else {
		el := c.ll.PushFront(&proofCacheEntry{key: key, val: val, weight: weight})
		c.entries[key] = el
		c.curBytes += weight
	}
	for (c.maxEntries > 0 && len(c.entries) > c.maxEntries) || (c.maxBytes > 0 && c.curBytes > c.maxBytes) {
		back := c.ll.Back()
		if back == nil {
			break
		}
		c.removeElementLocked(back)
		c.evicts.Add(1)
	}
}

func (c *VerifiedProofCache) removeElementLocked(el *list.Element) {
	c.ll.Remove(el)
	ent := el.Value.(*proofCacheEntry)
	delete(c.entries, ent.key)
	c.curBytes -= ent.weight
	if c.curBytes < 0 {
		c.curBytes = 0
	}
}

// Reset clears all cached entries and counters.
func (c *VerifiedProofCache) Reset() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.ll.Init()
	if len(c.entries) > 256 {
		c.entries = make(map[string]*list.Element, min(c.maxEntries, 64))
	} else {
		clear(c.entries)
	}
	c.curBytes = 0
	c.mu.Unlock()
	c.hits.Store(0)
	c.misses.Store(0)
	c.evicts.Store(0)
}

// Len returns the number of cached verified proof entries.
func (c *VerifiedProofCache) Len() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

// Bytes returns the approximate tracked byte weight in the cache.
func (c *VerifiedProofCache) Bytes() int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.curBytes
}

// Stats returns cumulative (hits, misses, evictions).
func (c *VerifiedProofCache) Stats() (hits, misses, evicts int64) {
	if c == nil {
		return 0, 0, 0
	}
	return c.hits.Load(), c.misses.Load(), c.evicts.Load()
}

// CloneVerifiedEvidenceFact returns a concurrency-safe shallow+slice clone of f.
func CloneVerifiedEvidenceFact(f nex.VerifiedEvidenceFact) nex.VerifiedEvidenceFact {
	fc := f
	fc.DissentingWitnesses = slices.Clone(f.DissentingWitnesses)
	fc.ReviewingWitnesses = slices.Clone(f.ReviewingWitnesses)
	fc.MissingWitnesses = slices.Clone(f.MissingWitnesses)
	fc.Participants = slices.Clone(f.Participants)
	fc.Artifacts = slices.Clone(f.Artifacts)
	fc.ArtifactRefs = slices.Clone(f.ArtifactRefs)
	fc.SuccessorSpecs = slices.Clone(f.SuccessorSpecs)
	return fc
}

func cloneOptionBinding(b nex.OptionBinding) nex.OptionBinding {
	cp := b
	if b.ProtocolSpecV3 != nil {
		ps := model.CloneNexProtocolSpec(*b.ProtocolSpecV3)
		cp.ProtocolSpecV3 = &ps
	}
	if b.TaskSpec != nil {
		ts := model.CloneNexTaskSpec(*b.TaskSpec)
		cp.TaskSpec = &ts
	}
	return cp
}

// CloneV3AccordVerifiedResult returns a concurrency-safe shallow+slice defensive
// clone of v so callers never alias slices or bindings inside VerifiedProofCache.
func CloneV3AccordVerifiedResult(v nex.V3AccordVerifiedResult) nex.V3AccordVerifiedResult {
	out := v
	if v.WinningOption != nil {
		wo := *v.WinningOption
		wo.Guard.AllOf = slices.Clone(v.WinningOption.Guard.AllOf)
		wo.Guard.AnyOf = slices.Clone(v.WinningOption.Guard.AnyOf)
		wo.ExtraMandatoryRoles = slices.Clone(v.WinningOption.ExtraMandatoryRoles)
		wo.Binding = cloneOptionBinding(v.WinningOption.Binding)
		out.WinningOption = &wo
	}
	if v.WinningBinding != nil {
		wb := cloneOptionBinding(*v.WinningBinding)
		out.WinningBinding = &wb
	}
	if v.Evidence != nil {
		ev := make([]nex.VerifiedEvidenceFact, len(v.Evidence))
		for i, f := range v.Evidence {
			ev[i] = CloneVerifiedEvidenceFact(f)
		}
		out.Evidence = ev
	}
	return out
}

// CloneTaskResult returns a concurrency-safe clone of r.
func CloneTaskResult(r nex.TaskResult) nex.TaskResult {
	out := r
	if r.Artifacts != nil {
		out.Artifacts = slices.Clone(r.Artifacts)
	}
	if r.Lease.ParentLease != nil {
		pl := *r.Lease.ParentLease
		pl.AncestorWorkers = slices.Clone(pl.AncestorWorkers)
		pl.AncestorWitnesses = slices.Clone(pl.AncestorWitnesses)
		out.Lease.ParentLease = &pl
	}
	if r.Lease.Envelope != nil {
		env := *r.Lease.Envelope
		if env.PathPrefixes != nil {
			env.PathPrefixes = slices.Clone(env.PathPrefixes)
		}
		if env.ParentPathPrefixes != nil {
			env.ParentPathPrefixes = slices.Clone(env.ParentPathPrefixes)
		}
		out.Lease.Envelope = &env
	}
	return out
}

type cachedHandoffV3 struct {
	result nex.TaskResult
	fact   nex.VerifiedEvidenceFact
}

func sodContextKeyPart(sod nex.TrustedSoDContextV3) (string, bool) {
	if sod.FallbackValidator != nil {
		return "", false
	}
	d, _, err := canonicalJSONDigest(struct {
		RequireCausalSoD     bool                 `json:"require_causal_sod,omitempty"`
		PolicyOverride       *nex.CausalSoDPolicy `json:"policy_override,omitempty"`
		ExpectedPolicyDigest string               `json:"expected_policy_digest,omitempty"`
	}{
		RequireCausalSoD:     sod.RequireCausalSoD,
		PolicyOverride:       sod.PolicyOverride,
		ExpectedPolicyDigest: sod.ExpectedPolicyDigest,
	})
	if err != nil {
		return "", false
	}
	return d, true
}

func handoffV3PinsKeyPart(pins nex.TaskHandoffV3Pins) (string, bool) {
	sodPart, ok := sodContextKeyPart(pins.SoDContext)
	if !ok {
		return "", false
	}
	d, _, err := canonicalJSONDigest(struct {
		ExpectedTaskID     string `json:"task_id"`
		ExpectedResultHash string `json:"result_hash"`
		ExpectedGoalID     string `json:"goal_id,omitempty"`
		ExpectedAuthority  string `json:"authority,omitempty"`
		ExpectedSpecDigest string `json:"spec_digest,omitempty"`
		MinGeneration      uint64 `json:"min_gen,omitempty"`
		SoDDigest          string `json:"sod"`
	}{
		ExpectedTaskID:     pins.ExpectedTaskID,
		ExpectedResultHash: pins.ExpectedResultHash,
		ExpectedGoalID:     pins.ExpectedGoalID,
		ExpectedAuthority:  pins.ExpectedAuthority,
		ExpectedSpecDigest: pins.ExpectedSpecDigest,
		MinGeneration:      pins.MinGeneration,
		SoDDigest:          sodPart,
	})
	if err != nil {
		return "", false
	}
	return d, true
}

// VerifyV3AccordBundleCached verifies a native V3 export bundle offline on cache
// miss, caching V3AccordVerifiedResult under canonical bundle + pins + SoD context.
func VerifyV3AccordBundleCached(cache *VerifiedProofCache, bundle nex.V3AccordExportBundle, expectedAccordID, expectedHead string, sodCtx nex.TrustedSoDContextV3) (nex.V3AccordVerifiedResult, error) {
	sodPart, cacheableSoD := sodContextKeyPart(sodCtx)
	if cache == nil || !cacheableSoD {
		return nex.VerifyV3AccordBundle(bundle, expectedAccordID, expectedHead, sodCtx)
	}
	bundleDigest, size, err := canonicalJSONDigest(bundle)
	if err != nil {
		return nex.VerifyV3AccordBundle(bundle, expectedAccordID, expectedHead, sodCtx)
	}
	key := ProofCacheKey("v3_accord_bundle/v3", []byte(bundleDigest), []byte(expectedAccordID), []byte(expectedHead), []byte(sodPart))
	if raw, ok := cache.Get(key); ok {
		if view, ok := raw.(nex.V3AccordVerifiedResult); ok {
			return CloneV3AccordVerifiedResult(view), nil
		}
	}
	view, err := nex.VerifyV3AccordBundle(bundle, expectedAccordID, expectedHead, sodCtx)
	if err != nil {
		return nex.V3AccordVerifiedResult{}, err
	}
	cache.Put(key, CloneV3AccordVerifiedResult(view), size+512)
	return CloneV3AccordVerifiedResult(view), nil
}

// VerifyTwoPhaseSealedAccordCached caches strictly verified v3 TwoPhaseSealedAccordBundles
// by full canonical bundle SHA-256.
func VerifyTwoPhaseSealedAccordCached(cache *VerifiedProofCache, bundle nex.TwoPhaseSealedAccordBundle) error {
	if cache == nil {
		return nex.VerifyTwoPhaseSealedAccord(bundle)
	}
	bundleDigest, size, err := canonicalJSONDigest(bundle)
	if err != nil {
		return nex.VerifyTwoPhaseSealedAccord(bundle)
	}
	key := ProofCacheKey("v3_two_phase_sealed/v1", []byte(bundleDigest), []byte(bundle.Spec.AccordID))
	if _, ok := cache.Get(key); ok {
		return nil
	}
	if err := nex.VerifyTwoPhaseSealedAccord(bundle); err != nil {
		return err
	}
	cache.Put(key, struct{}{}, size+128)
	return nil
}

// VerifyTwoPhaseThresholdAccordCached caches strictly verified v3 TwoPhaseThresholdAccordBundles
// by full canonical bundle SHA-256.
func VerifyTwoPhaseThresholdAccordCached(cache *VerifiedProofCache, bundle nex.TwoPhaseThresholdAccordBundle) error {
	if cache == nil {
		return nex.VerifyTwoPhaseThresholdAccord(bundle)
	}
	bundleDigest, size, err := canonicalJSONDigest(bundle)
	if err != nil {
		return nex.VerifyTwoPhaseThresholdAccord(bundle)
	}
	key := ProofCacheKey("v3_two_phase_threshold/v1", []byte(bundleDigest), []byte(bundle.Accord.Spec.AccordID))
	if _, ok := cache.Get(key); ok {
		return nil
	}
	if err := nex.VerifyTwoPhaseThresholdAccord(bundle); err != nil {
		return err
	}
	cache.Put(key, struct{}{}, size+128)
	return nil
}

// VerifyAnchoredTwoPhaseThresholdAccordCached caches verified checkpoint-anchored
// v3 threshold accord bundles by authoritySet + bundle + cluster checkpoint digests.
func VerifyAnchoredTwoPhaseThresholdAccordCached(cache *VerifiedProofCache, authSet nex.AuthoritySet, bundle nex.TwoPhaseThresholdAccordBundle, cp nex.CertifiedCheckpoint) error {
	if cache == nil {
		return nex.VerifyAnchoredTwoPhaseThresholdAccord(authSet, bundle, cp)
	}
	authDigest, s1, err1 := canonicalJSONDigest(authSet)
	bundleDigest, s2, err2 := canonicalJSONDigest(bundle)
	cpDigest, s3, err3 := canonicalJSONDigest(cp)
	if err1 != nil || err2 != nil || err3 != nil {
		return nex.VerifyAnchoredTwoPhaseThresholdAccord(authSet, bundle, cp)
	}
	key := ProofCacheKey("v3_anchored_two_phase_threshold/v1",
		[]byte(authDigest),
		[]byte(bundleDigest),
		[]byte(cpDigest),
		[]byte(cp.Commit.ClusterID),
		uint64KeyBytes(cp.Commit.Height),
		[]byte(cp.Commit.StateRoot),
	)
	if _, ok := cache.Get(key); ok {
		return nil
	}
	if err := nex.VerifyAnchoredTwoPhaseThresholdAccord(authSet, bundle, cp); err != nil {
		return err
	}
	cache.Put(key, struct{}{}, s1+s2+s3+128)
	return nil
}

// VerifyTaskHandoffV3Cached verifies a native V3 TaskHandoffV3 on cache miss and
// caches its verified TaskResult + VerifiedEvidenceFact keyed by canonical digest + pins.
func VerifyTaskHandoffV3Cached(cache *VerifiedProofCache, h nex.TaskHandoffV3, pins nex.TaskHandoffV3Pins) (nex.TaskResult, nex.VerifiedEvidenceFact, error) {
	pinsDigest, cacheablePins := handoffV3PinsKeyPart(pins)
	if cache == nil || !cacheablePins {
		return nex.VerifyTaskHandoffV3(h, pins)
	}
	hDigest, size, err := canonicalJSONDigest(h)
	if err != nil {
		return nex.VerifyTaskHandoffV3(h, pins)
	}
	key := ProofCacheKey("task_handoff_v3/v3", []byte(hDigest), []byte(pinsDigest))
	if raw, ok := cache.Get(key); ok {
		if cached, ok := raw.(cachedHandoffV3); ok {
			return CloneTaskResult(cached.result), CloneVerifiedEvidenceFact(cached.fact), nil
		}
	}
	res, fact, err := nex.VerifyTaskHandoffV3(h, pins)
	if err != nil {
		return nex.TaskResult{}, nex.VerifiedEvidenceFact{}, err
	}
	cache.Put(key, cachedHandoffV3{
		result: CloneTaskResult(res),
		fact:   CloneVerifiedEvidenceFact(fact),
	}, size+512)
	return CloneTaskResult(res), CloneVerifiedEvidenceFact(fact), nil
}

// VerifyTaskHandoffsV3Cached verifies a batch of V3 handoffs using cache lookups first
// and running nex.VerifyTaskHandoffsV3 in parallel across workers only for uncached entries,
// preserving lowest-index error determinism.
func VerifyTaskHandoffsV3Cached(cache *VerifiedProofCache, handoffs []nex.TaskHandoffV3, pins []nex.TaskHandoffV3Pins, workers int) ([]nex.TaskResult, error) {
	if len(handoffs) != len(pins) {
		return nil, nex.ErrTaskHandoffV3
	}
	n := len(handoffs)
	if n == 0 {
		return nil, nil
	}
	results := make([]nex.TaskResult, n)
	if cache == nil {
		return nex.VerifyTaskHandoffsV3(handoffs, pins, workers)
	}
	keys := make([]string, n)
	sizes := make([]int64, n)
	computeKeysV3(handoffs, pins, keys, sizes, workers)

	var missIdx []int
	for i := range n {
		if keys[i] != "" {
			if raw, ok := cache.Get(keys[i]); ok {
				if cached, ok := raw.(cachedHandoffV3); ok {
					results[i] = CloneTaskResult(cached.result)
					continue
				}
			}
		}
		missIdx = append(missIdx, i)
	}
	if len(missIdx) == 0 {
		return results, nil
	}

	missH := make([]nex.TaskHandoffV3, len(missIdx))
	missPins := make([]nex.TaskHandoffV3Pins, len(missIdx))
	for j, idx := range missIdx {
		missH[j] = handoffs[idx]
		missPins[j] = pins[idx]
	}
	missRes, err := nex.VerifyTaskHandoffsV3(missH, missPins, workers)
	if err != nil {
		return nil, err
	}
	for j, idx := range missIdx {
		results[idx] = missRes[j]
		if keys[idx] != "" {
			// VerifyTaskHandoffsV3 returns TaskResult without VerifiedEvidenceFact; derive only on direct single-item VerifyTaskHandoffV3Cached.
			_, fact, fErr := nex.VerifyTaskHandoffV3(missH[j], missPins[j])
			if fErr == nil {
				cache.Put(keys[idx], cachedHandoffV3{
					result: CloneTaskResult(missRes[j]),
					fact:   CloneVerifiedEvidenceFact(fact),
				}, sizes[idx]+512)
			}
		}
	}
	return results, nil
}

// VerifyTaskHandoffsV3PerItemCached verifies a batch of TaskHandoffV3 entries with cache
// lookup + parallel batch verification, falling back per item only on batch failure.
func VerifyTaskHandoffsV3PerItemCached(cache *VerifiedProofCache, handoffs []nex.TaskHandoffV3, pins []nex.TaskHandoffV3Pins, workers int) ([]nex.TaskResult, []error) {
	n := len(handoffs)
	results := make([]nex.TaskResult, n)
	errs := make([]error, n)
	if len(pins) != n {
		for i := range n {
			errs[i] = nex.ErrTaskHandoffV3
		}
		return results, errs
	}
	if n == 0 {
		return results, errs
	}
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	if workers > 64 {
		workers = 64
	}
	if workers < 1 {
		workers = 1
	}

	keys := make([]string, n)
	sizes := make([]int64, n)
	if cache != nil {
		computeKeysV3(handoffs, pins, keys, sizes, workers)
	}

	var missIdx []int
	for i := range n {
		if cache != nil && keys[i] != "" {
			if raw, ok := cache.Get(keys[i]); ok {
				if cached, ok := raw.(cachedHandoffV3); ok {
					results[i] = CloneTaskResult(cached.result)
					continue
				}
			}
		}
		missIdx = append(missIdx, i)
	}
	if len(missIdx) == 0 {
		return results, errs
	}

	missH := make([]nex.TaskHandoffV3, len(missIdx))
	missPins := make([]nex.TaskHandoffV3Pins, len(missIdx))
	for j, idx := range missIdx {
		missH[j] = handoffs[idx]
		missPins[j] = pins[idx]
	}
	missRes, batchErr := nex.VerifyTaskHandoffsV3(missH, missPins, workers)
	if batchErr == nil {
		for j, idx := range missIdx {
			results[idx] = missRes[j]
		}
		return results, errs
	}

	par := min(workers, len(missIdx))
	if par <= 1 {
		for _, idx := range missIdx {
			res, fact, err := nex.VerifyTaskHandoffV3(handoffs[idx], pins[idx])
			if err != nil {
				errs[idx] = err
				continue
			}
			results[idx] = res
			if cache != nil && keys[idx] != "" {
				cache.Put(keys[idx], cachedHandoffV3{
					result: CloneTaskResult(res),
					fact:   CloneVerifiedEvidenceFact(fact),
				}, sizes[idx]+512)
			}
		}
		return results, errs
	}

	var wg sync.WaitGroup
	jobs := make(chan int, len(missIdx))
	for _, idx := range missIdx {
		jobs <- idx
	}
	close(jobs)
	for range par {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				res, fact, err := nex.VerifyTaskHandoffV3(handoffs[idx], pins[idx])
				if err != nil {
					errs[idx] = err
					continue
				}
				results[idx] = res
				if cache != nil && keys[idx] != "" {
					cache.Put(keys[idx], cachedHandoffV3{
						result: CloneTaskResult(res),
						fact:   CloneVerifiedEvidenceFact(fact),
					}, sizes[idx]+512)
				}
			}
		}()
	}
	wg.Wait()
	return results, errs
}

func computeKeysV3(handoffs []nex.TaskHandoffV3, pins []nex.TaskHandoffV3Pins, keys []string, sizes []int64, workers int) {
	n := len(handoffs)
	fillOne := func(i int) {
		pPart, ok := handoffV3PinsKeyPart(pins[i])
		if !ok {
			return
		}
		if d, sz, err := canonicalJSONDigest(handoffs[i]); err == nil {
			keys[i] = ProofCacheKey("task_handoff_v3/v3", []byte(d), []byte(pPart))
			sizes[i] = sz
		}
	}
	if n < 8 {
		for i := range n {
			fillOne(i)
		}
		return
	}
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	par := min(workers, n)
	var wg sync.WaitGroup
	var next atomic.Int64
	for range par {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1) - 1)
				if i >= n {
					return
				}
				fillOne(i)
			}
		}()
	}
	wg.Wait()
}

// VerifyProtocolV3EvidenceBundleCached verifies a ProtocolV3EvidenceBundle offline
// and caches the resulting VerifiedEvidenceFact under canonical bundle + pins.
func VerifyProtocolV3EvidenceBundleCached(cache *VerifiedProofCache, bundle nex.ProtocolV3EvidenceBundle, pins nex.ProtocolV3EvidencePins) (nex.VerifiedEvidenceFact, error) {
	sodPart, cacheableSoD := sodContextKeyPart(pins.SoDContext)
	if cache == nil || !cacheableSoD {
		return nex.VerifyProtocolV3EvidenceBundle(bundle, pins)
	}
	bundleDigest, size, err := canonicalJSONDigest(bundle)
	if err != nil {
		return nex.VerifyProtocolV3EvidenceBundle(bundle, pins)
	}
	key := ProofCacheKey("protocol_v3_bundle/v3",
		[]byte(bundleDigest),
		[]byte(pins.ExpectedProtocolID),
		[]byte(pins.ExpectedAuthority),
		[]byte(pins.ExpectedHead),
		[]byte(pins.ExpectedSpecDigest),
		[]byte(sodPart),
	)
	if raw, ok := cache.Get(key); ok {
		if fact, ok := raw.(nex.VerifiedEvidenceFact); ok {
			return CloneVerifiedEvidenceFact(fact), nil
		}
	}
	fact, err := nex.VerifyProtocolV3EvidenceBundle(bundle, pins)
	if err != nil {
		return nex.VerifiedEvidenceFact{}, err
	}
	cache.Put(key, CloneVerifiedEvidenceFact(fact), size+256)
	return CloneVerifiedEvidenceFact(fact), nil
}

// VerifyArtifactStoreCached verifies an artifact in ArtifactStore on cache miss via
// GetByDigestResolved and caches verified (storeDir, fullDigest, size, modTimeUnixNano) entries.
func VerifyArtifactStoreCached(cache *VerifiedProofCache, arts *ArtifactStore, digest string) error {
	if arts == nil {
		return errors.New("nil ArtifactStore")
	}
	if cache == nil {
		_, err := arts.GetByDigest(digest)
		return err
	}
	full, err := arts.ResolveDigest(digest)
	if err != nil {
		return err
	}
	p := filepath.Join(arts.Directory(), full)
	info, statErr := os.Stat(p)
	if statErr != nil || info.IsDir() {
		_, err := arts.GetByDigest(full)
		return err
	}
	key := ProofCacheKey(
		"artifact_digest/v1",
		[]byte(arts.Directory()),
		[]byte(full),
		uint64KeyBytes(uint64(info.Size())),
		uint64KeyBytes(uint64(info.ModTime().UnixNano())),
	)
	if _, ok := cache.Get(key); ok {
		return nil
	}
	resolvedFull, raw, err := arts.GetByDigestResolved(full)
	if err != nil {
		return err
	}
	if afterInfo, afterErr := os.Stat(filepath.Join(arts.Directory(), resolvedFull)); afterErr == nil && !afterInfo.IsDir() {
		afterKey := ProofCacheKey(
			"artifact_digest/v1",
			[]byte(arts.Directory()),
			[]byte(resolvedFull),
			uint64KeyBytes(uint64(afterInfo.Size())),
			uint64KeyBytes(uint64(afterInfo.ModTime().UnixNano())),
		)
		cache.Put(afterKey, struct{}{}, min(int64(len(raw))+128, 4096))
	}
	return nil
}

// VerifyCausalSoDProofCached verifies a CausalSoDProofBundle offline on cache miss,
// keyed by its canonical SHA-256 graph/bundle digest.
func VerifyCausalSoDProofCached(cache *VerifiedProofCache, bundle nex.CausalSoDProofBundle) error {
	if cache == nil {
		return nex.VerifyCausalSoDProof(bundle)
	}
	bundleDigest, size, err := canonicalJSONDigest(bundle)
	if err != nil {
		return nex.VerifyCausalSoDProof(bundle)
	}
	key := ProofCacheKey("causal_sod/v1", []byte(bundleDigest))
	if _, ok := cache.Get(key); ok {
		return nil
	}
	if err := nex.VerifyCausalSoDProof(bundle); err != nil {
		return err
	}
	cache.Put(key, struct{}{}, size+128)
	return nil
}

// VerifyStreamingWorkReportCached verifies a StreamingWorkReport (unsealed, strict,
// or checkpoint-anchored) on cache miss and caches strictly verified reports keyed
// by streamingRootDigest + sealedRootDigest + sealSignature + task/gen/worker + canonical SHA-256.
func VerifyStreamingWorkReportCached(
	cache *VerifiedProofCache,
	workerPub nex.Public,
	rep *nex.StreamingWorkReport,
	strict bool,
	anchoredAuthSet *nex.AuthoritySet,
	anchoredCP *nex.CertifiedCheckpoint,
) error {
	runVerify := func() error {
		if anchoredCP != nil {
			if anchoredAuthSet == nil {
				return errors.New("missing AuthoritySet for anchored streaming work report")
			}
			return nex.VerifyAnchoredStreamingWorkReport(*anchoredAuthSet, workerPub, rep, *anchoredCP)
		}
		if strict {
			return nex.VerifyStreamingWorkReportStrict(workerPub, rep)
		}
		return nex.VerifyStreamingWorkReport(workerPub, rep)
	}
	if cache == nil || rep == nil {
		return runVerify()
	}
	repDigest, s1, err1 := canonicalJSONDigest(rep)
	if err1 != nil {
		return runVerify()
	}
	var authDigest, cpDigest string
	var s2, s3 int64
	if anchoredCP != nil && anchoredAuthSet != nil {
		var e2, e3 error
		authDigest, s2, e2 = canonicalJSONDigest(anchoredAuthSet)
		cpDigest, s3, e3 = canonicalJSONDigest(anchoredCP)
		if e2 != nil || e3 != nil {
			return runVerify()
		}
	}
	key := ProofCacheKey(
		"streaming_work_report/v1",
		[]byte(rep.SealedRootDigest),
		rep.SealSignature,
		[]byte(rep.TaskID),
		uint64KeyBytes(rep.Generation),
		[]byte(workerPub.ID()),
		boolKeyByte(strict),
		[]byte(repDigest),
		[]byte(authDigest),
		[]byte(cpDigest),
	)
	if _, ok := cache.Get(key); ok {
		return nil
	}
	if err := runVerify(); err != nil {
		return err
	}
	cache.Put(key, struct{}{}, s1+s2+s3+128)
	return nil
}

// VerifyEpochChainCached verifies a cluster's QuorumCertificate / EpochCommit chain
// / CertifiedCheckpoints offline and caches valid results by clusterID, height,
// head/stateRoot, and canonical digests of the full signed chain components.
func VerifyEpochChainCached(
	cache *VerifiedProofCache,
	authSet nex.AuthoritySet,
	quorumCert *nex.QuorumCertificate,
	anchorPrevHash string,
	startHeight uint64,
	commits []nex.EpochCommit,
	checkpoints []nex.CertifiedCheckpoint,
) error {
	runVerify := func() error {
		if quorumCert != nil {
			if err := nex.VerifyQuorumCertificate(authSet, *quorumCert); err != nil {
				return err
			}
		}
		if len(commits) > 0 {
			if anchorPrevHash != "" || startHeight > 0 {
				if err := nex.VerifyEpochSubchain(authSet, anchorPrevHash, startHeight, commits); err != nil {
					return err
				}
			} else {
				if err := nex.VerifyEpochChain(authSet, commits); err != nil {
					return err
				}
			}
		}
		if len(checkpoints) > 0 {
			if err := nex.VerifyReplicatedCheckpoints(authSet, checkpoints); err != nil {
				return err
			}
		}
		return nil
	}
	if cache == nil {
		return runVerify()
	}
	authD, s1, e1 := canonicalJSONDigest(authSet)
	qcD, s2, e2 := canonicalJSONDigest(quorumCert)
	cmD, s3, e3 := canonicalJSONDigest(commits)
	cpD, s4, e4 := canonicalJSONDigest(checkpoints)
	if e1 != nil || e2 != nil || e3 != nil || e4 != nil {
		return runVerify()
	}
	var clusterID, headHash string
	var height uint64
	if quorumCert != nil {
		clusterID = quorumCert.ClusterID
		height = quorumCert.Height
		headHash = quorumCert.StateRoot
	}
	if len(commits) > 0 {
		last := commits[len(commits)-1]
		clusterID = last.ClusterID
		height = last.Height
		headHash = last.StateRoot
	}
	if len(checkpoints) > 0 {
		last := checkpoints[len(checkpoints)-1]
		clusterID = last.Commit.ClusterID
		height = last.Commit.Height
		headHash = last.Commit.StateRoot
	}
	key := ProofCacheKey(
		"epoch_chain/v1",
		[]byte(clusterID),
		uint64KeyBytes(height),
		[]byte(headHash),
		[]byte(anchorPrevHash),
		uint64KeyBytes(startHeight),
		[]byte(authD),
		[]byte(qcD),
		[]byte(cmD),
		[]byte(cpD),
	)
	if _, ok := cache.Get(key); ok {
		return nil
	}
	if err := runVerify(); err != nil {
		return err
	}
	cache.Put(key, struct{}{}, s1+s2+s3+s4+128)
	return nil
}

// VerifyProtocolV3TranscriptCached verifies a ProtocolV3Transcript offline (with
// optional CausalSoDValidator or CertifiedCheckpoint anchor) and caches valid results.
func VerifyProtocolV3TranscriptCached(
	cache *VerifiedProofCache,
	spec nex.ProtocolSpecV3,
	transcript nex.ProtocolV3Transcript,
	sodBundle *nex.CausalSoDProofBundle,
	anchoredAuthSet *nex.AuthoritySet,
	anchoredCP *nex.CertifiedCheckpoint,
) error {
	runVerify := func() error {
		if anchoredCP != nil {
			if anchoredAuthSet == nil {
				return errors.New("missing AuthoritySet for anchored ProtocolV3Transcript")
			}
			return nex.VerifyAnchoredProtocolV3Transcript(*anchoredAuthSet, spec, transcript, *anchoredCP)
		}
		if cv, ok := spec.SoDValidator.(*nex.CausalSoDValidator); ok {
			return cv.VerifyTranscriptAndProof(spec, transcript)
		}
		return nex.VerifyProtocolV3Transcript(spec, transcript)
	}
	if cache == nil {
		return runVerify()
	}
	if sodBundle == nil && spec.SoDValidator != nil {
		if cv, ok := spec.SoDValidator.(*nex.CausalSoDValidator); ok && cv != nil && cv.Graph() != nil {
			if exported, expErr := cv.Graph().ExportProofBundle(); expErr == nil {
				sodBundle = &exported
			} else {
				return runVerify()
			}
		} else {
			return runVerify()
		}
	}
	specD, s1, e1 := canonicalJSONDigest(spec)
	trD, s2, e2 := canonicalJSONDigest(transcript)
	sodD, s3, e3 := canonicalJSONDigest(sodBundle)
	if e1 != nil || e2 != nil || e3 != nil {
		return runVerify()
	}
	var authD, cpD string
	var s4, s5 int64
	if anchoredCP != nil && anchoredAuthSet != nil {
		var e4, e5 error
		authD, s4, e4 = canonicalJSONDigest(anchoredAuthSet)
		cpD, s5, e5 = canonicalJSONDigest(anchoredCP)
		if e4 != nil || e5 != nil {
			return runVerify()
		}
	}
	key := ProofCacheKey(
		"protocol_v3_transcript/v1",
		[]byte(spec.ProtocolID),
		[]byte(transcript.ProtocolID),
		[]byte(specD),
		[]byte(trD),
		[]byte(sodD),
		[]byte(authD),
		[]byte(cpD),
	)
	if _, ok := cache.Get(key); ok {
		return nil
	}
	if err := runVerify(); err != nil {
		return err
	}
	cache.Put(key, struct{}{}, s1+s2+s3+s4+s5+128)
	return nil
}
