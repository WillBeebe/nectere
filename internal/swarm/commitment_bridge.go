package swarm

import (
	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment"
	"github.com/WillBeebe/nexum/v3/nex"
)

// memberSigner binds a commitment adapter to one vault identity. The adapter
// cannot read private keys, select other members, or reach the live aggregate.
type memberSigner struct {
	vault  *KeyVault
	member string
}

var _ commitment.SignerV3 = memberSigner{}

func (s memberSigner) SignDomain(domain string, payload any) ([]byte, error) {
	return s.vault.SignDomain(s.member, domain, payload)
}

func (s memberSigner) SignTaskClaimV3(claim nex.TaskClaimV3) (nex.TaskClaimV3, error) {
	return s.vault.SignTaskClaimV3(s.member, claim)
}

func (s memberSigner) SignStageReport(report nex.StageReport) (nex.StageReport, error) {
	return s.vault.SignStageReport(s.member, report)
}

func (s memberSigner) SignGradedReview(rev nex.GradedReview) (nex.GradedReview, error) {
	return s.vault.SignGradedReview(s.member, rev)
}

func (s memberSigner) SignTaskTerminalBindingV3(binding nex.TaskTerminalBindingV3) (nex.TaskTerminalBindingV3, error) {
	return s.vault.SignTaskTerminalBindingV3(s.member, binding)
}
