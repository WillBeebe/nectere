// Package commitment owns Nexum I/O and scoped signing. Requests are values;
// adapters have no access to the Manager or mutable swarm aggregate.
package commitment

import "github.com/WillBeebe/nexum/v3/nex"

// Signer is bound by the facade to one identity for one operation. A request
// cannot select another key or extract private key material.
type Signer interface {
	SignDomain(domain string, payload any) ([]byte, error)
}

// SignerV3 signs native V3 protocol objects without exposing raw private keys.
type SignerV3 interface {
	Signer
	SignTaskClaimV3(nex.TaskClaimV3) (nex.TaskClaimV3, error)
	SignStageReport(nex.StageReport) (nex.StageReport, error)
	SignGradedReview(nex.GradedReview) (nex.GradedReview, error)
	SignTaskTerminalBindingV3(nex.TaskTerminalBindingV3) (nex.TaskTerminalBindingV3, error)
}

type identitySigner struct {
	id nex.Identity
}

// NewIdentitySigner wraps id as a SignerV3 for self-contained tests or local callers.
func NewIdentitySigner(id nex.Identity) SignerV3 {
	return identitySigner{id: id}
}

func (s identitySigner) SignDomain(domain string, payload any) ([]byte, error) {
	return nex.Sign(s.id, domain, payload), nil
}

func (s identitySigner) SignTaskClaimV3(claim nex.TaskClaimV3) (nex.TaskClaimV3, error) {
	return nex.SignTaskClaimV3(s.id, claim)
}

func (s identitySigner) SignStageReport(report nex.StageReport) (nex.StageReport, error) {
	return nex.SignStageReport(s.id, report)
}

func (s identitySigner) SignGradedReview(rev nex.GradedReview) (nex.GradedReview, error) {
	return nex.SignGradedReview(s.id, rev)
}

func (s identitySigner) SignTaskTerminalBindingV3(binding nex.TaskTerminalBindingV3) (nex.TaskTerminalBindingV3, error) {
	return nex.SignTaskTerminalBindingV3(s.id, binding)
}
