package v3

import (
	"container/list"
	"encoding/json"
	"sync"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

// DefaultMaxAccordCacheEntries caps the recoverable Accord spec and closed
// proposal policy caches. Unclosed proposal policies are never evicted while
// their proposal window remains open so restarts and cache pressure cannot
// cause fail-open ballot acceptance.
const DefaultMaxAccordCacheEntries = 64

type boundedLRUEntry[V any] struct {
	key string
	val V
}

type boundedLRU[V any] struct {
	mu      sync.Mutex
	ll      *list.List
	entries map[string]*list.Element
}

func (c *boundedLRU[V]) load(key string) (V, bool) {
	var zero V
	if key == "" {
		return zero, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.entries[key]; ok {
		c.ll.MoveToFront(el)
		return el.Value.(*boundedLRUEntry[V]).val, true
	}
	return zero, false
}

func (c *boundedLRU[V]) store(key string, val V, limit int, canEvict func(V) bool) {
	if key == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.ll = list.New()
		c.entries = make(map[string]*list.Element)
	}
	if el, ok := c.entries[key]; ok {
		el.Value.(*boundedLRUEntry[V]).val = val
		c.ll.MoveToFront(el)
		c.evictLocked(limit, canEvict, el)
		return
	}
	el := c.ll.PushFront(&boundedLRUEntry[V]{key: key, val: val})
	c.entries[key] = el
	c.evictLocked(limit, canEvict, nil)
}

func (c *boundedLRU[V]) update(key string, fn func(*V), limit int, canEvict func(V) bool) bool {
	if key == "" {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.entries[key]
	if !ok {
		return false
	}
	entry := el.Value.(*boundedLRUEntry[V])
	fn(&entry.val)
	c.ll.MoveToFront(el)
	c.evictLocked(limit, canEvict, el)
	return true
}

func (c *boundedLRU[V]) evictLocked(limit int, canEvict func(V) bool, skip *list.Element) {
	if limit <= 0 {
		limit = DefaultMaxAccordCacheEntries
	}
	for len(c.entries) > limit {
		var victim *list.Element
		if canEvict == nil {
			for cur := c.ll.Back(); cur != nil; cur = cur.Prev() {
				if cur == skip {
					continue
				}
				victim = cur
				break
			}
		} else {
			for cur := c.ll.Back(); cur != nil; cur = cur.Prev() {
				if cur == skip {
					continue
				}
				if canEvict(cur.Value.(*boundedLRUEntry[V]).val) {
					victim = cur
					break
				}
			}
		}
		if victim == nil {
			break
		}
		vKey := victim.Value.(*boundedLRUEntry[V]).key
		c.ll.Remove(victim)
		delete(c.entries, vKey)
	}
}

func (c *boundedLRU[V]) delete(key string) {
	if key == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.entries[key]; ok {
		c.ll.Remove(el)
		delete(c.entries, key)
	}
}

func (c *boundedLRU[V]) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

func canEvictProposalPolicy(p ProposalPolicy) bool {
	return p.Closed
}

// AccordSupport owns operation serialization and bounded recoverable caches.
// Persisted Accord records remain authoritative; cached values can be discarded
// on restart and rehydrated from persisted state or stores.
type AccordSupport struct {
	operations      sync.Map
	maxCacheEntries int
	specs           boundedLRU[[]byte]
	policies        boundedLRU[ProposalPolicy]
}

var defaultAccordSupport = NewAccordSupport(DefaultMaxAccordCacheEntries)

// NewAccordSupport constructs an AccordSupport with a bounded cache capacity.
// Non-positive capacities fall back to DefaultMaxAccordCacheEntries.
func NewAccordSupport(maxCacheEntries int) *AccordSupport {
	if maxCacheEntries <= 0 {
		maxCacheEntries = DefaultMaxAccordCacheEntries
	}
	return &AccordSupport{maxCacheEntries: maxCacheEntries}
}

func DefaultAccordSupport() *AccordSupport { return defaultAccordSupport }

func (s *AccordSupport) MaxCacheEntries() int {
	if s == nil || s.maxCacheEntries <= 0 {
		return DefaultMaxAccordCacheEntries
	}
	return s.maxCacheEntries
}

type ProposalPolicy struct {
	RequireClose   bool
	MinProposals   int
	Deadline       time.Time
	GenesisOptions int
	Closed         bool
}

// Acquire returns a release capability, never a lock or registry entry.
func (s *AccordSupport) Acquire(swarm, gate string) func() {
	key := swarm + ":" + sanitizeName(gate)
	fresh := &sync.Mutex{}
	actual, _ := s.operations.LoadOrStore(key, fresh)
	lock := actual.(*sync.Mutex)
	lock.Lock()
	var once sync.Once
	return func() { once.Do(lock.Unlock) }
}

// The cache stores encoded immutable specifications; reads decode detached
// slices and keys instead of exposing a mutable object retained by the owner.
func (s *AccordSupport) StoreSpec(key string, spec nex.PublicAccordV3Spec) {
	if s == nil || key == "" {
		return
	}
	raw, err := json.Marshal(spec)
	if err == nil {
		s.specs.store(key, raw, s.MaxCacheEntries(), nil)
	}
}

func (s *AccordSupport) Spec(key string) (nex.PublicAccordV3Spec, bool) {
	if s == nil || key == "" {
		return nex.PublicAccordV3Spec{}, false
	}
	raw, ok := s.specs.load(key)
	if !ok {
		return nex.PublicAccordV3Spec{}, false
	}
	var spec nex.PublicAccordV3Spec
	if json.Unmarshal(raw, &spec) != nil {
		return nex.PublicAccordV3Spec{}, false
	}
	return spec, true
}

func (s *AccordSupport) ForgetSpec(key string) {
	if s == nil || key == "" {
		return
	}
	s.specs.delete(key)
}

func (s *AccordSupport) SpecLen() int {
	if s == nil {
		return 0
	}
	return s.specs.len()
}

func (s *AccordSupport) StoreProposal(key string, p ProposalPolicy) {
	if s == nil || key == "" {
		return
	}
	s.policies.store(key, p, s.MaxCacheEntries(), canEvictProposalPolicy)
}

func (s *AccordSupport) Proposal(key string) (ProposalPolicy, bool) {
	if s == nil || key == "" {
		return ProposalPolicy{}, false
	}
	return s.policies.load(key)
}

func (s *AccordSupport) CloseProposal(key string) {
	if s == nil || key == "" {
		return
	}
	s.policies.update(key, func(p *ProposalPolicy) {
		p.Closed = true
	}, s.MaxCacheEntries(), canEvictProposalPolicy)
}

func (s *AccordSupport) ForgetProposal(key string) {
	if s == nil || key == "" {
		return
	}
	s.policies.delete(key)
}

func (s *AccordSupport) ProposalLen() int {
	if s == nil {
		return 0
	}
	return s.policies.len()
}
