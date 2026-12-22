package commitment

import (
	"fmt"
	"slices"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	"github.com/WillBeebe/nexum/v3/nex"
)

// ClaimRecorder persists the exact signed request for offline proof export.
type ClaimRecorder interface {
	PutClaim(protocolID string, request nex.ClaimRequest, signature []byte) error
}

// ClaimV3Recorder persists native V3 signed TaskClaimV3 proofs alongside legacy requests.
type ClaimV3Recorder interface {
	PutClaimV3(protocolID string, claim nex.TaskClaimV3) error
}

// ClaimAdapter applies a claim using already leased stores and member-scoped
// signing capabilities. It does not own the aggregate or schedule execution.
type ClaimAdapter struct {
	Stores  *backend.NexumStores
	Signers map[string]Signer
	Claims  ClaimRecorder
}

func buildClaimProtocolSpecV3(protocolID string, taskSpec nex.TaskSpec, nextGen uint64, req lifecycle.ClaimCommit) (nex.ProtocolSpecV3, error) {
	seenID := make(map[string]bool, len(req.Participants)+3)
	participants := make([]nex.Public, 0, len(req.Participants)+3)
	addPart := func(p nex.Public) {
		if len(p.Signing) == 0 {
			return
		}
		id := p.ID()
		if !seenID[id] {
			seenID[id] = true
			participants = append(participants, p)
		}
	}
	for _, p := range req.Participants {
		addPart(p)
	}
	addPart(req.Coordinator)
	addPart(req.Worker)
	if len(req.SubleaseDecider.Signing) > 0 {
		addPart(req.SubleaseDecider)
	}

	witnessIDs := slices.Clone(req.RequiredWitnessIDs)
	allowedWitnessIDs := slices.Clone(req.AllowedWitnessIDs)
	if len(allowedWitnessIDs) == 0 {
		allowedWitnessIDs = witnessIDs
	}
	var quorum *nex.WitnessQuorum
	if len(witnessIDs) > 0 {
		reqM := len(witnessIDs)
		if req.DissentPolicy == "majority" {
			reqM = (len(witnessIDs) / 2) + 1
		}
		reqFams := req.RequiredFamilies
		if reqFams < 0 {
			reqFams = 0
		}
		if reqFams > reqM {
			reqFams = reqM
		}
		quorum = &nex.WitnessQuorum{
			RequiredM:                reqM,
			TotalN:                   len(witnessIDs),
			RequiredFamilies:         reqFams,
			RequireStrictCrossFamily: req.RequireStrictCrossFamily,
		}
	}
	deciderID := req.Coordinator.ID()
	if len(req.SubleaseDecider.Signing) > 0 {
		deciderID = req.SubleaseDecider.ID()
	}

	spec := nex.ProtocolSpecV3{
		Version:      nex.ProtocolVersionV3,
		ProtocolID:   protocolID,
		Nonce:        model.SanitizeName(fmt.Sprintf("%s-g%d", req.TaskName, nextGen)),
		Purpose:      taskSpec.Purpose,
		Participants: participants,
		Stages: []nex.StageSpec{
			{
				ID:               "work",
				Name:             taskSpec.Purpose,
				Kind:             nex.StageKindWork,
				Entry:            true,
				Terminal:         true,
				Quorum:           quorum,
				AllowedWorkers:   []string{req.Worker.ID()},
				AllowedWitnesses: allowedWitnessIDs,
				AllowedDeciders:  []string{deciderID},
			},
		},
	}
	if err := spec.Validate(); err != nil {
		return nex.ProtocolSpecV3{}, err
	}
	return spec, nil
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
	coordPub, workerPub := req.Coordinator, req.Worker
	expectedGen, nextGen := req.Expected.Generation, req.Expected.Generation+1
	h, leaseUntil := req.Height, req.LeaseUntil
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
		nonce := model.SanitizeName(fmt.Sprintf("%s-g%d", taskName, nextGen))
		protocolID := nex.Hash(struct {
			Domain     string `json:"domain"`
			GoalID     string `json:"goal_id"`
			TaskID     string `json:"task_id"`
			Generation uint64 `json:"generation"`
			Nonce      string `json:"nonce"`
		}{
			Domain:     "nectere/protocol-v3/task-attempt",
			GoalID:     goalID,
			TaskID:     taskID,
			Generation: nextGen,
			Nonce:      nonce,
		})
		pSpec, pErr := buildClaimProtocolSpecV3(protocolID, taskSpec, nextGen, req)
		if pErr != nil {
			ioErr = fmt.Errorf("build ProtocolSpecV3(%q): %w", taskName, pErr)
			return
		}
		specDigest, dErr := pSpec.Digest()
		if dErr != nil {
			ioErr = fmt.Errorf("digest ProtocolSpecV3(%q): %w", taskName, dErr)
			return
		}
		if len(taskSpec.PlannedDependencies) > 0 {
			resolvedDeps = preResolvedDeps
		}
		reqID := model.SanitizeName(fmt.Sprintf("claim-%s-g%d", taskName, nextGen))
		claimReq := nex.ClaimRequest{
			GoalID:               goalID,
			TaskID:               taskSpec.ID(),
			WorkerID:             workerPub.ID(),
			RequestID:            reqID,
			ProtocolID:           pSpec.ProtocolID,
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
		if v3Rec, ok := a.Claims.(ClaimV3Recorder); ok {
			if coordV3, ok := a.Signers[model.RoleCoordinator].(SignerV3); ok {
				claimV3, sErr := coordV3.SignTaskClaimV3(nex.TaskClaimV3{
					GoalID:               goalID,
					TaskID:               taskSpec.ID(),
					AuthorityID:          coordPub.ID(),
					WorkerID:             workerPub.ID(),
					RequestID:            cLease.RequestID,
					ProtocolID:           cLease.ProtocolID,
					SpecDigest:           specDigest,
					ExpectedGeneration:   expectedGen,
					Generation:           cLease.Generation,
					LeaseUntilHeight:     cLease.LeaseUntilHeight,
					ResolvedDependencies: slices.Clone(resolvedDeps),
					ParentLease:          claimParentLease,
					Envelope:             claimEnvelope,
				})
				if sErr != nil {
					ioErr = sErr
					return
				}
				if pV3Err := v3Rec.PutClaimV3(cLease.ProtocolID, claimV3); pV3Err != nil {
					ioErr = pV3Err
					return
				}
			}
		}
		idx, vErr := stores.Protocols.View(cLease.ProtocolID)
		if vErr != nil {
			ioErr = fmt.Errorf("nexum ProtocolV3Store.View(%q): %w", taskName, vErr)
			return
		}
		lease = cLease
		head = idx.SpecDigest
	}()
	if ioErr != nil {
		return lifecycle.ClaimReceipt{}, ioErr
	}
	return lifecycle.ClaimReceipt{Lease: lease, ProtocolHead: head, ResolvedDependencies: slices.Clone(resolvedDeps)}, nil
}
