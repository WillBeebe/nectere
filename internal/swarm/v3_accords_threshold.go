package swarm

import (
	"github.com/WillBeebe/nectere/internal/swarm/commitment/v3"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	BallotPrivacyTwoPhaseSealed    = v3.BallotPrivacyTwoPhaseSealed
	BallotPrivacyThresholdPaillier = v3.BallotPrivacyThresholdPaillier
)

var (
	ErrV3AccordNotFound          = v3.ErrV3AccordNotFound
	ErrV3AccordExists            = v3.ErrV3AccordExists
	ErrV3ThresholdDisabled       = v3.ErrV3ThresholdDisabled
	ErrV3ThresholdEnabled        = v3.ErrV3ThresholdEnabled
	ErrV3ThresholdBundleRequired = v3.ErrV3ThresholdBundleRequired
)

func (m *Manager) V3Accords() *V3AccordManager {
	if m == nil {
		return nil
	}
	if v := m.v3Accords.Load(); v != nil {
		return v
	}
	fresh := v3.NewV3AccordManager()
	if m.v3Accords.CompareAndSwap(nil, fresh) {
		return fresh
	}
	return m.v3Accords.Load()
}
func (m *Manager) localAuthorityShares() *v3.LocalAuthorityShares {
	if m == nil {
		return v3.NewLocalAuthorityShares()
	}
	if v := m.localAuthoritySharesOwner.Load(); v != nil {
		return v
	}
	fresh := v3.NewLocalAuthorityShares()
	if m.localAuthoritySharesOwner.CompareAndSwap(nil, fresh) {
		return fresh
	}
	return m.localAuthoritySharesOwner.Load()
}
func (m *Manager) storeLocalAuthorityCustodians(s, g string, items map[string]*ThresholdAuthorityCustodian) {
	if m != nil {
		m.localAuthorityShares().Store(s, g, items)
	}
}
func (m *Manager) getLocalAuthorityCustodian(s, g, n string) (*ThresholdAuthorityCustodian, bool) {
	if m == nil {
		return nil, false
	}
	return m.localAuthorityShares().Get(s, g, n)
}
func (m *Manager) wipeLocalAuthorityCustodians(s, g string) {
	if m != nil {
		m.localAuthorityShares().Wipe(s, g)
	}
}
func IsV3AccordPrivacy(p nex.BallotPrivacy) bool { return v3.IsV3AccordPrivacy(p) }

type ThresholdAuthorityCustodian = v3.ThresholdAuthorityCustodian

type ThresholdPublicBundle = v3.ThresholdPublicBundle

func applyThresholdPublicBundleToSpec(spec *nex.TwoPhaseSealedAccordSpec, b *ThresholdPublicBundle) error {
	return v3.ApplyThresholdPublicBundleToSpec(spec, b)
}

type ThresholdDKGCustody = v3.ThresholdDKGCustody

func WarmThresholdKeyPool(bits, threshold, total, count int) {
	v3.WarmThresholdKeyPool(bits, threshold, total, count)
}

func buildRealThresholdRoster(threshold int, authorities []nex.Public) ([]nex.ThresholdAuthority, error) {
	return v3.BuildRealThresholdRoster(threshold, authorities)
}

func NewThresholdDKGCustody(bits, threshold int, authorities []nex.Public) (*ThresholdDKGCustody, error) {
	return v3.NewThresholdDKGCustody(bits, threshold, authorities)
}

func cloneThresholdAuthorities(in []nex.ThresholdAuthority) []nex.ThresholdAuthority {
	return v3.CloneThresholdAuthorities(in)
}

type V3AccordOpenRequest = v3.V3AccordOpenRequest

type V3AccordRecord = v3.V3AccordRecord

type V3AccordManager = v3.V3AccordManager

func NewV3AccordManager() *V3AccordManager { return v3.NewV3AccordManager() }

func cloneThresholdSnapshot(in nex.TwoPhaseThresholdSnapshot) nex.TwoPhaseThresholdSnapshot {
	return v3.CloneThresholdSnapshot(in)
}

func v3OutcomeToAccordOutcome(
	spec nex.TwoPhaseSealedAccordSpec,
	frozenOpts []nex.AccordOption,
	partCount, partWeight uint64,
	tallies []nex.OptionTally,
	winnerID string,
	deadlock nex.DeadlockReason,
	facts []nex.VerifiedEvidenceFact,
	resolvedHeight uint64,
) *nex.AccordOutcome {
	return v3.V3OutcomeToAccordOutcome(spec, frozenOpts, partCount, partWeight, tallies, winnerID, deadlock, facts, resolvedHeight)
}

func v3RecordToAccordOptionSpecs(opts []nex.AccordOption) []AccordOptionSpec {
	return v3.V3RecordToAccordOptionSpecs(opts)
}

func v3GuardStatusesFromFacts(opts []nex.AccordOption, facts []nex.VerifiedEvidenceFact) []nex.OptionGuardStatus {
	return v3.V3GuardStatusesFromFacts(opts, facts)
}

func evaluateV3EvidencePredicate(p nex.EvidencePredicate, facts map[string]nex.VerifiedEvidenceFact) (bool, string) {
	return v3.EvaluateV3EvidencePredicate(p, facts)
}

func jsonRawEqual(a, b any) bool { return v3.JsonRawEqual(a, b) }
