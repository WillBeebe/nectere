package commitment

import (
	"fmt"
	"reflect"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	"github.com/WillBeebe/nexum/v3/nex"
)

type ClaimProofReader interface {
	Claim(protocolID string) (nex.ClaimRequest, []byte, bool)
}

type ClaimV3ProofReader interface {
	ClaimProofReader
	ClaimV3(protocolID string) (nex.TaskClaimV3, bool)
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
	idx, err := stores.Protocols.View(lease.ProtocolID)
	if err != nil {
		return err
	}
	if idx.ProtocolID != lease.ProtocolID || idx.SpecDigest != receipt.ProtocolHead || idx.ProtocolPhase == "" {
		return fmt.Errorf("claim recovery protocol receipt mismatch")
	}
	rawSpec, _, _, _, err := stores.Protocols.ExportSignedBytes(lease.ProtocolID)
	if err != nil {
		return err
	}
	spec, err := nex.DecodeProtocolSpecV3Strict(rawSpec)
	if err != nil {
		return err
	}
	if err := spec.Validate(); err != nil {
		return err
	}
	digest, err := spec.Digest()
	if err != nil || digest != receipt.ProtocolHead || spec.ProtocolID != lease.ProtocolID {
		return fmt.Errorf("claim recovery spec digest mismatch")
	}
	expectedAllowed := command.AllowedWitnessIDs
	if len(expectedAllowed) == 0 {
		expectedAllowed = command.RequiredWitnessIDs
	}
	if len(spec.Stages) == 0 || !reflect.DeepEqual(spec.Stages[0].AllowedWorkers, []string{command.Worker.ID()}) ||
		!reflect.DeepEqual(spec.Stages[0].AllowedWitnesses, expectedAllowed) {
		return fmt.Errorf("claim recovery protocol command mismatch")
	}
	request, signature, ok := proofs.Claim(lease.ProtocolID)
	if !ok || request.GoalID != lease.GoalID || request.TaskID != lease.TaskID || request.WorkerID != lease.WorkerID ||
		request.RequestID != lease.RequestID || request.ProtocolID != lease.ProtocolID || request.ExpectedGeneration != command.Expected.Generation ||
		request.LeaseUntilHeight != command.LeaseUntil || !reflect.DeepEqual(request.ResolvedDependencies, receipt.ResolvedDependencies) ||
		!reflect.DeepEqual(request.ParentLease, command.ParentLease) || !reflect.DeepEqual(request.Envelope, command.Envelope) {
		return fmt.Errorf("claim recovery signed proof mismatch")
	}
	if err := nex.Verify(command.Coordinator, nex.ClaimSignatureDomain, request, signature); err != nil {
		return err
	}
	if v3Proofs, ok := proofs.(ClaimV3ProofReader); ok {
		if cV3, found := v3Proofs.ClaimV3(lease.ProtocolID); found {
			if cV3.SpecDigest != receipt.ProtocolHead || cV3.Generation != lease.Generation {
				return fmt.Errorf("claim recovery v3 claim binding mismatch")
			}
			if err := nex.VerifyTaskClaimV3(command.Coordinator, cV3); err != nil {
				return err
			}
		}
	}
	return nil
}
