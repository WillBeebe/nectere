package commitment

import (
	"fmt"

	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

// ReviewAdapter is scoped to the opened protocol store and assigned witness.
type ReviewAdapter struct {
	Protocols *nex.ProtocolStore
	Witness   Signer
}

func (a ReviewAdapter) CommitReview(in lifecycle.ReviewCommit) (lifecycle.ReviewReceipt, error) {
	if a.Protocols == nil || a.Witness == nil {
		return lifecycle.ReviewReceipt{}, fmt.Errorf("review adapter requires protocols and scoped witness signer")
	}
	cmd, err := a.Protocols.Prepare(in.ProtocolID, in.ActorID, "witness-"+model.SanitizeName(in.Caller), in.Scope, "review", model.SanitizeName(fmt.Sprintf("review-%s-%s-g%d", in.TaskName, in.Caller, in.Generation)), in.Height)
	if err != nil {
		return lifecycle.ReviewReceipt{}, err
	}
	cmd.Review = &nex.WitnessReview{ReportHash: in.ReportHash, AssessmentHash: in.AssessmentHash, Dissent: in.Dissent, Attestation: in.Attestation}
	sig, err := a.Witness.SignDomain("protocol", cmd)
	if err != nil {
		return lifecycle.ReviewReceipt{}, fmt.Errorf("sign WitnessReview for @%s: %w", in.Caller, err)
	}
	head, err := a.Protocols.Apply(in.ProtocolID, cmd, sig, in.Height)
	if err != nil {
		return lifecycle.ReviewReceipt{}, fmt.Errorf("nexum ProtocolStore.Apply(review): %w", err)
	}
	return lifecycle.ReviewReceipt{ProtocolID: in.ProtocolID, ReportHash: in.ReportHash, Head: head, CommitHash: nex.Hash(in), Generation: in.Generation, Height: in.Height, Dissent: in.Dissent}, nil
}
