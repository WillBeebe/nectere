package v3

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

// Test fixture APIs are disabled in daemon binaries. They preserve real 3072-bit
// cryptography while allowing independent restoration and isolated wipe guards.
func requireTesting() {
	if !testing.Testing() {
		panic("v3 test fixture API outside test binary")
	}
}
func NewPaillierKeyPoolForTesting(size, concurrency int, generate func() (*nex.SealedTallyKey, error)) *PaillierKeyPool {
	requireTesting()
	p := NewPaillierKeyPool(size, concurrency)
	p.keygenFn = generate
	return p
}
func ConfigurePaillierForTesting(size, concurrency int, generate func() (*nex.SealedTallyKey, error)) {
	requireTesting()
	p := NewPaillierKeyPoolForTesting(size, concurrency, generate)
	defaultPaillierPoolMu.Lock()
	defaultPaillierPool = p
	defaultPaillierPoolMu.Unlock()
}
func SuppressThresholdRefillForTesting(bits, threshold, total int) {
	requireTesting()
	defaultThresholdKeyPool.mu.Lock()
	defer defaultThresholdKeyPool.mu.Unlock()
	defaultThresholdKeyPool.inflight[normalizeThresholdPoolKey(bits, threshold, total)] = defaultThresholdPoolMaxPerShape
}
func NewSharedThresholdCustodyForTesting(authorities []nex.Public, dist *nex.ThresholdKeyDistribution) (*ThresholdDKGCustody, error) {
	requireTesting()
	pkJSON, err := json.Marshal(dist.PublicKey)
	if err != nil {
		return nil, err
	}
	roster, err := BuildRealThresholdRoster(2, authorities)
	if err != nil {
		return nil, err
	}
	if len(roster) != 3 {
		return nil, fmt.Errorf("shared threshold fixture requires 3 authorities, got %d", len(roster))
	}
	pk := dist.PublicKey

	custodians := make(map[string]*ThresholdAuthorityCustodian, len(roster))
	for i, placeholderAuth := range dist.Authorities {
		share := dist.Shares[placeholderAuth.Actor]
		if share == nil || share.Index != i+1 {
			return nil, fmt.Errorf("shared threshold fixture missing share index %d", i+1)
		}
		realAuth := roster[i]
		var wiped atomic.Bool
		custodians[realAuth.Actor] = &ThresholdAuthorityCustodian{
			index:  realAuth.Index,
			actor:  realAuth.Actor,
			public: realAuth.Public,
			signPartial: func(authRoster []nex.ThresholdAuthority, snap nex.TwoPhaseThresholdSnapshot, authority nex.Identity, createdAt int64) (nex.TwoPhaseThresholdPartialDecryption, error) {
				if wiped.Load() {
					return nex.TwoPhaseThresholdPartialDecryption{}, errors.New("threshold key share has been wiped")
				}
				return nex.ComputeTwoPhaseThresholdPartial(pk, authRoster, snap, authority, share, createdAt)
			},
			wipeFn: func() {
				wiped.Store(true)
			},
		}
	}

	return &ThresholdDKGCustody{
		threshold:   pk.Threshold,
		total:       pk.Total,
		authorities: roster,
		pubBundle: &ThresholdPublicBundle{
			Threshold:   pk.Threshold,
			Total:       pk.Total,
			PublicKey:   append([]byte(nil), pkJSON...),
			Authorities: CloneThresholdAuthorities(roster),
		},
		custodians: custodians,
	}, nil
}

// ReplaceSingleBundleForTesting exercises fail-closed offline verification without
// exposing an Accord entry, its mutex, or mutable owner maps.
func (m *V3AccordManager) ReplaceSingleBundleForTesting(swarm, gate string, bundle *nex.TwoPhaseSealedAccordBundle) (func(), error) {
	requireTesting()
	entry, err := m.getEntry(swarm, gate)
	if err != nil {
		return nil, err
	}
	entry.mu.Lock()
	old := entry.singleBundle
	entry.singleBundle = bundle
	entry.mu.Unlock()
	return func() { entry.mu.Lock(); entry.singleBundle = old; entry.mu.Unlock() }, nil
}

func (m *V3AccordManager) InstallThresholdBundleForTesting(swarm, gate, accord string, threshold int, bundle nex.TwoPhaseThresholdAccordBundle) {
	requireTesting()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.accords[v3AccordKey(swarm, gate)] = &v3AccordEntry{swarmID: swarm, gateID: gate, accordID: accord, privacy: BallotPrivacyThresholdPaillier, thresholdEnabled: true, threshold: threshold, thresholdBundle: &bundle}
}
