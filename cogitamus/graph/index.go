package graph

import (
	"errors"
	"maps"
	"sync"
)

// Address includes the relation so different typed edges can share a source.
type Address[K, R comparable] struct {
	Source   K
	Relation R
}
type path[K, R comparable] struct {
	source    K
	length    int
	relations [MaxDepth]R
}

// Snapshot is immutable except for its own bounded cache. A caller holding
// an earlier snapshot can finish a read during publication of a new one.
// Use values with stable equality (integers and strings, for example).
type Snapshot[K, R comparable] struct {
	edges       map[Address[K, R]]K
	mu          sync.Mutex
	cache       map[path[K, R]]K
	slots       []path[K, R]
	limit, next int
	stats       Stats
}

type Stats struct{ Requests, Hits, Traversals, Fills, Evictions, Missing uint64 }

// NewSnapshot takes a private copy. A zero cache limit selects indexed
// traversal only. Counts and destinations never cross snapshot boundaries.
func NewSnapshot[K, R comparable](edges map[Address[K, R]]K, limit int) (*Snapshot[K, R], error) {
	if limit < 0 {
		return nil, errors.New("graph: negative shortcut budget")
	}
	return snapshot(maps.Clone(edges), limit), nil
}
func snapshot[K, R comparable](edges map[Address[K, R]]K, limit int) *Snapshot[K, R] {
	return &Snapshot[K, R]{edges: edges, limit: limit, cache: map[path[K, R]]K{}}
}

// Revise returns a new snapshot. A nil value retracts a fact. Invalidate
// even paths whose intermediate edges could have changed. Copy cost is
// linear in the index size, so group updates by publication.
func (s *Snapshot[K, R]) Revise(updates map[Address[K, R]]*K) *Snapshot[K, R] {
	m := make(map[Address[K, R]]K, len(s.edges))
	maps.Copy(m, s.edges)
	for a, v := range updates {
		if v == nil {
			delete(m, a)
		} else {
			m[a] = *v
		}
	}
	return snapshot(m, s.limit)
}

func (s *Snapshot[K, R]) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats
}

// Lookup follows only the requested edges. A missing edge is distinct from
// reaching the zero value. Cache misses pay for every edge examined.
func (s *Snapshot[K, R]) Lookup(start K, relations []R) (K, bool, error) {
	var zero K
	if s == nil || len(relations) == 0 || len(relations) > MaxDepth {
		return zero, false, errors.New("graph: missing snapshot or invalid path length")
	}
	key := path[K, R]{source: start, length: len(relations)}
	copy(key.relations[:], relations)
	if s.limit > 0 {
		s.mu.Lock()
		v, ok := s.cache[key]
		if ok {
			s.stats.Requests++
			s.stats.Hits++
		}
		s.mu.Unlock()
		if ok {
			return v, true, nil
		}
	}
	// Traversal uses only immutable edges. Other readers can work on the
	// same snapshot while we follow the path.
	node := start
	for i, rel := range relations {
		v, ok := s.edges[Address[K, R]{node, rel}]
		if !ok {
			s.mu.Lock()
			s.stats.Requests++
			s.stats.Traversals += uint64(i + 1)
			s.stats.Missing++
			s.mu.Unlock()
			return zero, false, nil
		}
		node = v
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stats.Requests++
	s.stats.Traversals += uint64(len(relations))
	// Concurrent misses pay for their own traversals but share a single slot.
	if _, filled := s.cache[key]; s.limit > 0 && !filled {
		if len(s.slots) < s.limit {
			s.slots = append(s.slots, key)
		} else {
			delete(s.cache, s.slots[s.next])
			s.stats.Evictions++
			s.slots[s.next] = key
			s.next = (s.next + 1) % s.limit
		}
		s.cache[key] = node
		s.stats.Fills++
	}
	return node, true, nil
}
