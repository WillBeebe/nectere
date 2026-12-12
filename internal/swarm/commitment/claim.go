package commitment

import (
	"fmt"
	"slices"

	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nectere/internal/swarm/state/backend"
	"github.com/WillBeebe/nexum/v3/nex"
)

// ClaimRecorder persists the exact signed request for offline proof export.
type ClaimRecorder interface {
	PutClaim(protocolID string, request nex.ClaimRequest, signature []byte) error
}

// ClaimAdapter applies a claim using already leased stores and member-scoped
// signing capabilities. It does not own the aggregate or schedule execution.
type ClaimAdapter struct {
	Stores  *backend.NexumStores
	Signers map[string]Signer
	Claims  ClaimRecorder
}

func (a ClaimAdapter) CommitClaim(req lifecycle.ClaimCommit) (lifecycle.ClaimReceipt, error) {
	if a.Stores == nil || a.Stores.Goals == nil || a.Stores.Coordination == nil || a.Stores.Protocols == nil || a.Claims == nil {
		return lifecycle.ClaimReceipt{}, fmt.Errorf("claim adapter requires stores and claim recorder")
	}
	if a.Signers[model.RoleCoordinator] == nil {
		return lifecycle.ClaimReceipt{}, fmt.Errorf("coordinator claim signer missing")
	}
	for _, actor := range req.AdmitActors {
		if a.Signers[actor.Name] == nil {
			return lifecycle.ClaimReceipt{}, fmt.Errorf("claim admission signer @%s missing", actor.Name)
		}
	}
	taskName, goalID, taskID := req.TaskName, req.GoalID, req.TaskID
	coordPub, workerPub, subleaseDeciderPub := req.Coordinator, req.Worker, req.SubleaseDecider
	expectedGen, nextGen := req.Expected.Generation, req.Expected.Generation+1
	h, workBy, returnBy, leaseUntil := req.Height, req.WorkBy, req.ReturnBy, req.LeaseUntil
	participants, admitActors, witnessMeta := req.Participants, req.AdmitActors, req.Witnesses
	reqWitnessPubIDs, effectiveDissentPolicy := req.RequiredWitnessIDs, req.DissentPolicy
	preResolvedDeps := slices.Clone(req.ResolvedDependencies)
	claimParentLease, claimEnvelope := model.CloneNexParentLeaseRef(req.ParentLease), model.CloneNexAttenuatedEnvelope(req.Envelope)
	stores := a.Stores
	var lease nex.TaskLease
	var head string
	var resolvedDeps []nex.TaskDependency
	var ioErr error
	func() {
		taskSpec, tErr := stores.Goals.Task(goalID, taskID)
		if tErr != nil {
			ioErr = fmt.Errorf("load TaskSpec %q: %w", taskName, tErr)
			return
		}
		ownerPerms := []nex.ProtocolPermission{nex.PermitCommit, nex.PermitDecide, nex.PermitReturn}
		if claimParentLease != nil {
			ownerPerms = []nex.ProtocolPermission{nex.PermitCommit, nex.PermitReturn}
		}
		roles := []nex.RoleGrant{
			{
				ID:                 "owner",
				Actor:              coordPub.ID(),
				Label:              "owner",
				Scope:              taskSpec.Scope,
				Permissions:        ownerPerms,
				ExpiresAtHeight:    returnBy,
				LimitsHash:         nex.Hash(taskSpec.Scope + ":owner"),
				EvidenceObligation: taskSpec.AcceptanceHash,
			},
			{
				ID:                 "worker",
				Actor:              workerPub.ID(),
				Label:              "worker",
				Scope:              taskSpec.Scope,
				Permissions:        []nex.ProtocolPermission{nex.PermitWork, nex.PermitReturn},
				ExpiresAtHeight:    returnBy,
				LimitsHash:         nex.Hash(taskSpec.Scope + ":worker"),
				EvidenceObligation: taskSpec.AcceptanceHash,
			},
		}
		if claimParentLease != nil {
			roles = append(roles, nex.RoleGrant{
				ID:                 "decider",
				Actor:              subleaseDeciderPub.ID(),
				Label:              "decider",
				Scope:              taskSpec.Scope,
				Permissions:        []nex.ProtocolPermission{nex.PermitDecide, nex.PermitReturn},
				ExpiresAtHeight:    returnBy,
				LimitsHash:         nex.Hash(taskSpec.Scope + ":decider"),
				EvidenceObligation: taskSpec.AcceptanceHash,
			})
		}
		for _, wm := range witnessMeta {
			roles = append(roles, nex.RoleGrant{
				ID:                 "witness-" + model.SanitizeName(wm.Name),
				Actor:              wm.PublicID,
				Label:              "witness",
				Scope:              taskSpec.Scope,
				Permissions:        []nex.ProtocolPermission{nex.PermitReview},
				ExpiresAtHeight:    returnBy,
				LimitsHash:         nex.Hash(taskSpec.Scope + ":witness:" + wm.Name),
				EvidenceObligation: taskSpec.AcceptanceHash,
			})
		}

		pSpec := nex.ProtocolSpec{
			Version:           nex.ProtocolVersionV2,
			TaskID:            taskSpec.ID(),
			Generation:        nextGen,
			Nonce:             model.SanitizeName(fmt.Sprintf("%s-g%d", taskName, nextGen)),
			Purpose:           taskSpec.Purpose,
			IntendedOutcome:   taskSpec.Purpose,
			Scope:             taskSpec.Scope,
			SpecificationHash: taskSpec.SpecificationHash,
			AcceptanceHash:    taskSpec.AcceptanceHash,
			FailurePolicyHash: taskSpec.FailurePolicyHash,
			Initiator:         coordPub.ID(),
			Participants:      participants,
			Roles:             roles,
			WorkByHeight:      workBy,
			ReturnByHeight:    returnBy,
			RequiredWitnesses: reqWitnessPubIDs,
			DissentPolicy:     effectiveDissentPolicy,
			MaxEvents:         32,
			Resources: []nex.ResourceLimit{
				{Resource: "tokens", Maximum: req.TokenLimit},
			},
			Return: nex.ReturnRequirements{
				SuccessArtifacts:   taskSpec.Outputs,
				FailureArtifacts:   taskSpec.FailureOutputs,
				AllowedDisposition: []string{"continue", "retry", "renegotiate", "refuse"},
				AllowSuccessors:    true,
			},
		}
		protoInst, pErr := nex.NewProtocol(pSpec)
		if pErr != nil {
			ioErr = fmt.Errorf("nexum NewProtocol(%q): %w", taskName, pErr)
			return
		}
		if len(taskSpec.PlannedDependencies) > 0 {
			resolvedDeps = preResolvedDeps
		}
		claimReq := nex.ClaimRequest{
			GoalID:               goalID,
			TaskID:               taskSpec.ID(),
			WorkerID:             workerPub.ID(),
			RequestID:            model.SanitizeName(fmt.Sprintf("claim-%s-g%d", taskName, nextGen)),
			ProtocolID:           protoInst.View().ID,
			ExpectedGeneration:   expectedGen,
			LeaseUntilHeight:     leaseUntil,
			ResolvedDependencies: resolvedDeps,
			ParentLease:          claimParentLease,
			Envelope:             claimEnvelope,
		}
		claimSig, signErr := a.Signers[model.RoleCoordinator].SignDomain(nex.ClaimSignatureDomain, claimReq)
		if signErr != nil {
			ioErr = signErr
			return
		}
		cLease, cErr := stores.Coordination.Claim(claimReq, claimSig, pSpec, h)
		if cErr != nil {
			ioErr = fmt.Errorf("nexum CoordinationStore.Claim(%q): %w", taskName, cErr)
			return
		}
		if vErr := a.Claims.PutClaim(cLease.ProtocolID, claimReq, claimSig); vErr != nil {
			ioErr = vErr
			return
		}

		steps := make([]nex.ProtocolStep, 0, len(admitActors)+1)
		for _, p := range admitActors {
			actor := p
			steps = append(steps, func(view nex.ProtocolView) (nex.ProtocolCommand, []byte, bool, error) {
				cmd := nex.ProtocolCommand{
					ProtocolID: cLease.ProtocolID,
					Head:       view.Head,
					Actor:      actor.Public.ID(),
					GrantID:    "",
					Scope:      "",
					Action:     "admit",
					RequestID:  model.SanitizeName("admit-" + actor.Name),
					Height:     h,
				}
				sig, sErr := a.Signers[actor.Name].SignDomain("protocol", cmd)
				if sErr != nil {
					return cmd, nil, false, sErr
				}
				return cmd, sig, true, nil
			})
		}
		steps = append(steps, func(view nex.ProtocolView) (nex.ProtocolCommand, []byte, bool, error) {
			cmd := nex.ProtocolCommand{
				ProtocolID: cLease.ProtocolID,
				Head:       view.Head,
				Actor:      coordPub.ID(),
				GrantID:    "owner",
				Scope:      taskSpec.Scope,
				Action:     "commit",
				RequestID:  model.SanitizeName(fmt.Sprintf("commit-%s-g%d", taskName, nextGen)),
				Height:     h,
			}
			sig, err := a.Signers[model.RoleCoordinator].SignDomain("protocol", cmd)
			return cmd, sig, err == nil, err
		})
		transView, tErr := stores.Protocols.Transact(cLease.ProtocolID, h, steps...)
		if tErr != nil {
			ioErr = fmt.Errorf("nexum ProtocolStore.Transact(admit+commit %q): %w", taskName, tErr)
			return
		}
		lease = cLease
		head = transView.Head
	}()
	if ioErr != nil {
		return lifecycle.ClaimReceipt{}, ioErr
	}
	return lifecycle.ClaimReceipt{Lease: lease, ProtocolHead: head, ResolvedDependencies: slices.Clone(resolvedDeps)}, nil
}
