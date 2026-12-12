package v3

import (
	"encoding/json"
	"sync"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

// AccordSupport owns operation serialization and recoverable caches. Persisted
// Accord records remain authoritative; these values can be discarded on restart.
type AccordSupport struct {
	operations sync.Map
	specs      sync.Map
	policies   sync.Map
	policyMu   sync.Mutex
}

var defaultAccordSupport = &AccordSupport{}

func DefaultAccordSupport() *AccordSupport { return defaultAccordSupport }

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
func (s *AccordSupport) StoreSpec(key string, spec nex.AccordSpec) {
	raw, err := json.Marshal(spec)
	if err == nil {
		s.specs.Store(key, raw)
	}
}
func (s *AccordSupport) Spec(key string) (nex.AccordSpec, bool) {
	raw, ok := s.specs.Load(key)
	if !ok {
		return nex.AccordSpec{}, false
	}
	var spec nex.AccordSpec
	if json.Unmarshal(raw.([]byte), &spec) != nil {
		return nex.AccordSpec{}, false
	}
	return spec, true
}
func (s *AccordSupport) ForgetSpec(key string) { s.specs.Delete(key) }
func (s *AccordSupport) StoreProposal(key string, p ProposalPolicy) {
	s.policyMu.Lock()
	defer s.policyMu.Unlock()
	s.policies.Store(key, p)
}
func (s *AccordSupport) Proposal(key string) (ProposalPolicy, bool) {
	s.policyMu.Lock()
	defer s.policyMu.Unlock()
	raw, ok := s.policies.Load(key)
	if !ok {
		return ProposalPolicy{}, false
	}
	return raw.(ProposalPolicy), true
}
func (s *AccordSupport) CloseProposal(key string) {
	s.policyMu.Lock()
	defer s.policyMu.Unlock()
	if raw, ok := s.policies.Load(key); ok {
		p := raw.(ProposalPolicy)
		p.Closed = true
		s.policies.Store(key, p)
	}
}
func (s *AccordSupport) ForgetProposal(key string) {
	s.policyMu.Lock()
	defer s.policyMu.Unlock()
	s.policies.Delete(key)
}
