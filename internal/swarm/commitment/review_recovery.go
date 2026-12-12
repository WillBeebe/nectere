package commitment

import (
	"fmt"
	"reflect"

	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

// RecoverReviewReceipt locates and cryptographically verifies the existing
// deterministic review event. It never signs or applies a second command.
func RecoverReviewReceipt(protocols *nex.ProtocolStore, command lifecycle.ReviewCommit, expectedHead string) (lifecycle.ReviewReceipt, error) {
	if protocols == nil {
		return lifecycle.ReviewReceipt{}, fmt.Errorf("review recovery requires protocol store")
	}
	bundle, err := protocols.Export(command.ProtocolID)
	if err != nil {
		return lifecycle.ReviewReceipt{}, err
	}
	requestID := model.SanitizeName(fmt.Sprintf("review-%s-%s-g%d", command.TaskName, command.Caller, command.Generation))
	for i, event := range bundle.Events {
		cmd := event.Command
		if cmd.RequestID != requestID {
			continue
		}
		if cmd.ProtocolID != command.ProtocolID || cmd.Action != "review" || cmd.Actor != command.ActorID || cmd.Scope != command.Scope ||
			cmd.GrantID != "witness-"+model.SanitizeName(command.Caller) || cmd.Height != command.Height || cmd.Head != expectedHead || cmd.Review == nil ||
			cmd.Review.ReportHash != command.ReportHash || cmd.Review.AssessmentHash != command.AssessmentHash || cmd.Review.Dissent != command.Dissent ||
			!reflect.DeepEqual(cmd.Review.Attestation, command.Attestation) || bundle.Spec.Generation != command.Generation {
			return lifecycle.ReviewReceipt{}, fmt.Errorf("review recovery signed command binding mismatch")
		}
		prefix := nex.ProtocolBundle{Spec: bundle.Spec, Events: bundle.Events[:i+1]}
		if _, err := nex.VerifyProtocolBundle(prefix, command.ProtocolID, event.ReceiptHash); err != nil {
			return lifecycle.ReviewReceipt{}, err
		}
		return lifecycle.ReviewReceipt{ProtocolID: command.ProtocolID, ReportHash: command.ReportHash, Head: event.ReceiptHash,
			CommitHash: nex.Hash(command), Generation: command.Generation, Height: command.Height, Dissent: command.Dissent}, nil
	}
	return lifecycle.ReviewReceipt{}, fmt.Errorf("review recovery has no verified matching protocol event")
}
