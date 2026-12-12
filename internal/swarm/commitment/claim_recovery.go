package commitment

import (
	"fmt"
	"reflect"

	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nectere/internal/swarm/state/backend"
	"github.com/WillBeebe/nexum/v3/nex"
)

type ClaimProofReader interface {
	Claim(protocolID string) (nex.ClaimRequest, []byte, bool)
}

// VerifyClaimReceipt is read-only. Recovery never replays a possibly committed
// claim: it requires the saved receipt, current authenticated lease/protocol,
// and the exact signed claim proof to agree with the immutable command.
func VerifyClaimReceipt(stores *backend.NexumStores, proofs ClaimProofReader, command lifecycle.ClaimCommit, receipt lifecycle.ClaimReceipt) error {
	if stores == nil || stores.Coordination == nil || stores.Protocols == nil || proofs == nil {
		return fmt.Errorf("claim recovery requires authenticated stores and claim proof")
	}
	lease := receipt.Lease
	if lease.GoalID != command.GoalID || lease.TaskID != command.TaskID || lease.WorkerID != command.Worker.ID() ||
		lease.Generation != command.Expected.Generation+1 || lease.LeaseUntilHeight != command.LeaseUntil ||
		lease.RequestID != model.SanitizeName(fmt.Sprintf("claim-%s-g%d", command.TaskName, lease.Generation)) ||
		lease.ProtocolID == "" || receipt.ProtocolHead == "" || !reflect.DeepEqual(lease.ParentLease, command.ParentLease) ||
		!reflect.DeepEqual(lease.Envelope, command.Envelope) {
		return fmt.Errorf("claim recovery receipt binding mismatch")
	}
	current, err := stores.Coordination.Current(command.GoalID, command.TaskID)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(current, lease) {
		return fmt.Errorf("claim recovery current lease mismatch")
	}
	view, err := stores.Protocols.View(lease.ProtocolID)
	if err != nil {
		return err
	}
	if view.ID != lease.ProtocolID || view.Head != receipt.ProtocolHead || view.Phase != "working" || view.Height != command.Height {
		return fmt.Errorf("claim recovery protocol receipt mismatch")
	}
	bundle, err := stores.Protocols.Export(lease.ProtocolID)
	if err != nil {
		return err
	}
	spec := bundle.Spec
	if spec.TaskID != command.TaskID || spec.Generation != lease.Generation || spec.Initiator != command.Coordinator.ID() ||
		spec.WorkByHeight != command.WorkBy || spec.ReturnByHeight != command.ReturnBy || spec.DissentPolicy != command.DissentPolicy ||
		!reflect.DeepEqual(spec.RequiredWitnesses, command.RequiredWitnessIDs) || !reflect.DeepEqual(spec.Participants, command.Participants) {
		return fmt.Errorf("claim recovery protocol command mismatch")
	}
	if _, err := nex.VerifyProtocolBundle(bundle, lease.ProtocolID, receipt.ProtocolHead); err != nil {
		return err
	}
	request, signature, ok := proofs.Claim(lease.ProtocolID)
	if !ok || request.GoalID != lease.GoalID || request.TaskID != lease.TaskID || request.WorkerID != lease.WorkerID ||
		request.RequestID != lease.RequestID || request.ProtocolID != lease.ProtocolID || request.ExpectedGeneration != command.Expected.Generation ||
		request.LeaseUntilHeight != command.LeaseUntil || !reflect.DeepEqual(request.ResolvedDependencies, receipt.ResolvedDependencies) ||
		!reflect.DeepEqual(request.ParentLease, command.ParentLease) || !reflect.DeepEqual(request.Envelope, command.Envelope) {
		return fmt.Errorf("claim recovery signed proof mismatch")
	}
	return nex.Verify(command.Coordinator, nex.ClaimSignatureDomain, request, signature)
}
