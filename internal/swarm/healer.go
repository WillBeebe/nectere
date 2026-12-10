package swarm

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nexum/v3/nex"
)

const healerActionSignatureDomain = "healer-action"

// HealerActionReceipt is a domain-separated Ed25519-signed audit record emitted
// on the Commitment Plane whenever a RoleHealer (or @coordinator) executes an
// attenuated recovery verb (swap_stalled_witness or break_review_pin_livelock).
type HealerActionReceipt struct {
	Action             string    `json:"action"`
	SwarmID            string    `json:"swarm_id"`
	TaskName           string    `json:"task_name"`
	PriorGeneration    uint64    `json:"prior_generation,omitempty"`
	Generation         uint64    `json:"generation,omitempty"`
	Actor              string    `json:"actor"`
	ActorPublicID      string    `json:"actor_public_id"`
	StalledWitness     string    `json:"stalled_witness,omitempty"`
	ReplacementWitness string    `json:"replacement_witness,omitempty"`
	StalledSeconds     int64     `json:"stalled_seconds,omitempty"`
	DroppedPaths       []string  `json:"dropped_paths,omitempty"`
	UnblockedWriters   []string  `json:"unblocked_writers,omitempty"`
	Reason             string    `json:"reason"`
	Timestamp          time.Time `json:"timestamp"`
	SignatureHex       string    `json:"signature_hex,omitempty"`
	ReceiptHash        string    `json:"receipt_hash,omitempty"`
}

// VerifyHealerActionReceipt verifies the Ed25519 signature and receipt hash of
// a HealerActionReceipt offline against the actor's public key.
func VerifyHealerActionReceipt(pub nex.Public, r HealerActionReceipt) bool {
	if strings.TrimSpace(r.SignatureHex) == "" || pub.ID() == "" || pub.ID() != r.ActorPublicID {
		return false
	}
	sig, err := hex.DecodeString(strings.TrimSpace(r.SignatureHex))
	if err != nil || len(sig) == 0 {
		return false
	}
	unsigned := r
	unsigned.SignatureHex = ""
	unsigned.ReceiptHash = ""
	if err := nex.Verify(pub, healerActionSignatureDomain, unsigned, sig); err != nil {
		return false
	}
	if r.ReceiptHash != "" {
		withSig := unsigned
		withSig.SignatureHex = r.SignatureHex
		if nex.Hash(withSig) != r.ReceiptHash {
			return false
		}
	}
	return true
}

func signHealerReceipt(vault *KeyVault, actorName string, r HealerActionReceipt) (HealerActionReceipt, error) {
	if vault == nil {
		return HealerActionReceipt{}, errors.New("healer action signing vault unavailable")
	}
	pub, ok, err := vault.PublicKey(actorName)
	if err != nil || !ok {
		return HealerActionReceipt{}, fmt.Errorf("signing key missing for @%s", actorName)
	}
	unsigned := r
	unsigned.ActorPublicID = pub.ID()
	unsigned.SignatureHex = ""
	unsigned.ReceiptHash = ""
	sig, err := vault.SignDomain(actorName, healerActionSignatureDomain, unsigned)
	if err != nil {
		return HealerActionReceipt{}, fmt.Errorf("sign healer receipt for @%s: %w", actorName, err)
	}
	signed := unsigned
	signed.SignatureHex = hex.EncodeToString(sig)
	signed.ReceiptHash = nex.Hash(signed)
	return signed, nil
}

// SwapStalledWitnessRequest configures the RoleHealer attenuated action
// swap_stalled_witness.
type SwapStalledWitnessRequest struct {
	SwarmID            string `json:"swarm_id"`
	CallerConvID       string `json:"caller_conv_id"`
	TaskName           string `json:"task_name"`
	StalledWitness     string `json:"stalled_witness"`
	ReplacementWitness string `json:"replacement_witness,omitempty"`
	Reason             string `json:"reason,omitempty"`
}

// SwapStalledWitnessResult summarizes a completed kernel-verified witness swap.
type SwapStalledWitnessResult struct {
	Task               *TaskRecord         `json:"task"`
	StalledWitness     string              `json:"stalled_witness"`
	ReplacementWitness string              `json:"replacement_witness"`
	PriorGeneration    uint64              `json:"prior_generation"`
	NewGeneration      uint64              `json:"new_generation"`
	StalledSeconds     int64               `json:"stalled_seconds"`
	Receipt            HealerActionReceipt `json:"receipt"`
}

// BreakReviewPinLivelockRequest configures the RoleHealer attenuated action
// break_review_pin_livelock.
type BreakReviewPinLivelockRequest struct {
	SwarmID      string `json:"swarm_id"`
	CallerConvID string `json:"caller_conv_id"`
	TaskName     string `json:"task_name"`
	Reason       string `json:"reason,omitempty"`
}

// BreakReviewPinLivelockResult summarizes a completed review_pin livelock break.
type BreakReviewPinLivelockResult struct {
	Task             *TaskRecord         `json:"task"`
	DroppedPaths     []string            `json:"dropped_paths"`
	UnblockedWriters []string            `json:"unblocked_writers,omitempty"`
	AffectedSwarms   []string            `json:"affected_swarms,omitempty"`
	Receipt          HealerActionReceipt `json:"receipt"`
}

func memberEffectiveFamily(mem *MemberRecord) string {
	if mem == nil {
		return ""
	}
	if fam := strings.ToLower(strings.TrimSpace(mem.ModelFamily)); fam != "" {
		return fam
	}
	return inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
}

func (m *Manager) resolveHealerOrCoordinator(swarmID, callerConvID string) (*liveSwarm, string, string, error) {
	if strings.TrimSpace(callerConvID) == "" {
		return nil, "", "", errors.New("caller_conv_id is required for healer recovery actions")
	}
	if ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID); err == nil {
		ls.mu.RLock()
		mem := ls.state.Members[caller]
		role := ""
		killed := false
		if mem != nil {
			role = mem.Role
			killed = mem.State == MemberStateKilled
		}
		ls.mu.RUnlock()
		if killed {
			return nil, "", "", fmt.Errorf("caller @%s is killed", caller)
		}
		if role == RoleHealer || role == RoleCoordinator {
			return ls, caller, caller, nil
		}
		if m.isCoordinatorOrAncestor(ls, callerConvID) {
			return ls, caller, RoleCoordinator, nil
		}
		return nil, "", "", fmt.Errorf("only healer or coordinator may invoke attenuated recovery actions (caller=@%s role=%q)", caller, role)
	}
	if strings.TrimSpace(swarmID) == "" {
		return nil, "", "", errors.New("swarm_id is required when invoking healer actions as ancestor coordinator")
	}
	ls, err := m.getLive(swarmID)
	if err != nil {
		return nil, "", "", err
	}
	if !m.isCoordinatorOrAncestor(ls, callerConvID) {
		return nil, "", "", fmt.Errorf("caller %q is not authorized as healer or coordinator for swarm %q", callerConvID, swarmID)
	}
	return ls, RoleCoordinator, RoleCoordinator, nil
}

// SwapStalledWitness executes the RoleHealer attenuated recovery verb
// swap_stalled_witness:
//  1. Enforces caller is RoleHealer or RoleCoordinator (rejects workers/verifiers/planners).
//  2. Kernel-enforces >90s stall duration since ReportedAt (strictly > defaultWitnessEscalateTimeout).
//  3. Kernel-enforces isCrossTreeWitnessDisjointLocked on the replacement witness.
//  4. Kernel-enforces RequireStrictCrossFamily (preserving family diversity and rejecting FallbackFrom3P).
//  5. Atomically rolls Nexum ProtocolV2 (incomplete gen N -> gen N+1 claim with replacement PermitReview
//     -> preserved SHA-256 WorkReport) so the new witness can sign a valid WitnessReview.
//  6. Emits an Ed25519-signed HealerActionReceipt on the Commitment Plane and wakes witnesses.
func (m *Manager) SwapStalledWitness(ctx context.Context, req SwapStalledWitnessRequest) (*SwapStalledWitnessResult, error) {
	if m == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	ls, caller, signActor, err := m.resolveHealerOrCoordinator(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	taskName := sanitizeName(req.TaskName)
	if taskName == "" {
		return nil, errors.New("task_name is required for swap_stalled_witness")
	}
	stalledWitness := normalizeMemberName(req.StalledWitness)
	if stalledWitness == "" {
		return nil, errors.New("stalled_witness is required for swap_stalled_witness")
	}
	explicitReplacement := normalizeMemberName(req.ReplacementWitness)
	reason := strings.TrimSpace(req.Reason)
	if reason == "" {
		reason = fmt.Sprintf("swapped stalled witness @%s (>%s)", stalledWitness, defaultWitnessEscalateTimeout)
	}

	ls.mu.Lock()
	if ls.state == nil || ls.state.Status != SwarmStatusActive {
		ls.mu.Unlock()
		return nil, fmt.Errorf("swarm %q is not active", ls.swarmID)
	}
	rec, ok := ls.state.Tasks[taskName]
	if !ok || rec == nil {
		ls.mu.Unlock()
		return nil, fmt.Errorf("task %q not found in swarm %q", req.TaskName, ls.state.SwarmID)
	}
	if rec.Status != TaskStatusReported && rec.Status != TaskStatusReviewed {
		ls.mu.Unlock()
		return nil, fmt.Errorf("task %q is not awaiting witness review (status=%s)", taskName, rec.Status)
	}
	if !slices.Contains(rec.RequiredWitnesses, stalledWitness) {
		ls.mu.Unlock()
		return nil, fmt.Errorf("@%s is not a required witness on task %q (witnesses=%v)", stalledWitness, taskName, rec.RequiredWitnesses)
	}
	if slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Witness == stalledWitness }) {
		ls.mu.Unlock()
		return nil, fmt.Errorf("witness @%s already submitted a review for task %q (gen %d)", stalledWitness, taskName, rec.Generation)
	}
	if slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Dissent }) {
		ls.mu.Unlock()
		return nil, fmt.Errorf("cannot swap stalled witness on task %q (gen %d): an existing witness review already recorded dissent (resolve or reject instead)", taskName, rec.Generation)
	}

	now := m.nowForLineage().UTC()
	refTime := rec.UpdatedAt
	if rec.ReportedAt != nil && !rec.ReportedAt.IsZero() {
		refTime = *rec.ReportedAt
	}
	stalledFor := now.Sub(refTime)
	if stalledFor <= defaultWitnessEscalateTimeout {
		ls.mu.Unlock()
		return nil, fmt.Errorf("kernel stall guard: witness @%s on task %q has been pending for %s (requires strictly > %s)",
			stalledWitness, taskName, stalledFor.Truncate(time.Second), defaultWitnessEscalateTimeout)
	}

	assigneeMem := ls.state.Members[rec.Assignee]
	if assigneeMem == nil {
		ls.mu.Unlock()
		return nil, fmt.Errorf("assignee @%s for task %q missing", rec.Assignee, taskName)
	}
	oldWitMem := ls.state.Members[stalledWitness]
	oldFam := memberEffectiveFamily(oldWitMem)
	assigneeFam := memberEffectiveFamily(assigneeMem)

	otherFams := make(map[string]bool)
	for _, wn := range rec.RequiredWitnesses {
		if wn == stalledWitness {
			continue
		}
		if f := memberEffectiveFamily(ls.state.Members[wn]); f != "" && f != "other" {
			otherFams[f] = true
		}
	}

	validateReplacementLocked := func(cand *MemberRecord) error {
		if cand == nil || cand.State == MemberStateKilled {
			return fmt.Errorf("replacement witness is not an active swarm member")
		}
		if cand.Role != RoleVerifier {
			return fmt.Errorf("nexum independence violation: replacement @%s has role %q (must be verifier)", cand.Name, cand.Role)
		}
		if cand.Name == stalledWitness {
			return fmt.Errorf("replacement witness @%s must differ from stalled witness", cand.Name)
		}
		if slices.Contains(rec.RequiredWitnesses, cand.Name) {
			return fmt.Errorf("replacement witness @%s is already assigned to task %q", cand.Name, taskName)
		}
		if !ls.isCrossTreeWitnessDisjointLocked(cand.Name, cand.PublicID, cand.ConversationID, assigneeMem) {
			return fmt.Errorf("nexum independence violation: replacement witness @%s fails cross-tree witness disjointness on task %q", cand.Name, taskName)
		}
		if ls.state.RequireStrictCrossFamily {
			if cand.FallbackFrom3P {
				return fmt.Errorf("strict cross-family violation: replacement witness @%s is a 3P-exhausted fallback verifier", cand.Name)
			}
			candFam := memberEffectiveFamily(cand)
			if oldFam != "" && oldFam != "other" && !otherFams[oldFam] && candFam != oldFam {
				return fmt.Errorf("strict cross-family violation: replacing sole %s witness @%s requires %s verifier, got @%s (%s)",
					oldFam, stalledWitness, oldFam, cand.Name, nonEmpty(candFam, "unknown"))
			}
			if len(rec.RequiredWitnesses) == 1 && assigneeFam != "" && assigneeFam != "other" && candFam == assigneeFam {
				return fmt.Errorf("strict cross-family violation: replacement witness @%s (%s) matches assignee @%s family (%s)",
					cand.Name, candFam, assigneeMem.Name, assigneeFam)
			}
		}
		return nil
	}

	var replacementMem *MemberRecord
	if explicitReplacement != "" {
		cand := ls.state.Members[explicitReplacement]
		if cand == nil {
			ls.mu.Unlock()
			return nil, fmt.Errorf("replacement witness @%s not found in swarm %q", explicitReplacement, ls.state.SwarmID)
		}
		if vErr := validateReplacementLocked(cand); vErr != nil {
			ls.mu.Unlock()
			return nil, vErr
		}
		replacementMem = cand
	} else {
		var names []string
		for mn, mem := range ls.state.Members {
			if mem != nil && mem.Role == RoleVerifier && mem.State != MemberStateKilled {
				names = append(names, mn)
			}
		}
		sort.Strings(names)
		for _, mn := range names {
			cand := ls.state.Members[mn]
			if validateReplacementLocked(cand) == nil {
				replacementMem = cand
				break
			}
		}
		if replacementMem == nil {
			ls.mu.Unlock()
			return nil, fmt.Errorf("no eligible independent replacement verifier available for task %q (require_strict_cross_family=%t)",
				taskName, ls.state.RequireStrictCrossFamily)
		}
	}

	opTok, opOwned, opErr := ls.acquireTaskOpLocked(taskName, 0)
	if opErr != nil {
		ls.mu.Unlock()
		return nil, opErr
	}

	newWitnessList := make([]string, 0, len(rec.RequiredWitnesses))
	for _, wn := range rec.RequiredWitnesses {
		if wn == stalledWitness {
			newWitnessList = append(newWitnessList, replacementMem.Name)
		} else {
			newWitnessList = append(newWitnessList, wn)
		}
	}

	// Collect vault identities and Nexum metadata before unlocking ls.mu for pure Nexum I/O.
	coordID, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		ls.mu.Unlock()
		return nil, errors.New("coordinator identity missing")
	}
	workerID, workerPub, ok, err := ls.vault.Identity(rec.Assignee)
	if err != nil || !ok {
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		ls.mu.Unlock()
		return nil, fmt.Errorf("worker @%s identity missing", rec.Assignee)
	}
	callerVault := ls.memberVaultLocked(signActor)
	if callerVault == nil {
		callerVault = ls.vault
	}

	type actorPair struct {
		name  string
		vault *KeyVault
		pub   nex.Public
	}
	type witnessRoleMeta struct {
		name  string
		pubID string
	}
	participants := []nex.Public{coordPub, workerPub}
	admitActors := []actorPair{
		{RoleCoordinator, ls.vault, coordPub},
		{rec.Assignee, ls.vault, workerPub},
	}
	var witnessMeta []witnessRoleMeta
	var reqWitnessPubIDs []string
	for _, wn := range newWitnessList {
		wVault := ls.memberVaultLocked(wn)
		if wVault == nil {
			ls.releaseTaskOpLocked(taskName, opTok, opOwned)
			ls.mu.Unlock()
			return nil, fmt.Errorf("witness @%s keyvault missing", wn)
		}
		wPub, wOK, wErr := wVault.PublicKey(wn)
		if wErr != nil || !wOK {
			ls.releaseTaskOpLocked(taskName, opTok, opOwned)
			ls.mu.Unlock()
			return nil, fmt.Errorf("witness @%s identity missing", wn)
		}
		reqWitnessPubIDs = append(reqWitnessPubIDs, wPub.ID())
		witnessMeta = append(witnessMeta, witnessRoleMeta{name: wn, pubID: wPub.ID()})
		if wn != RoleCoordinator {
			participants = append(participants, wPub)
			admitActors = append(admitActors, actorPair{wn, wVault, wPub})
		}
	}

	if rec.Lease == nil {
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		ls.mu.Unlock()
		return nil, fmt.Errorf("task %q has no active Nexum TaskLease", taskName)
	}

	oldGen := rec.Generation
	nextGen := oldGen + 1
	oldProtoID := rec.ProtocolID
	oldLease := *rec.Lease
	oldReturnByH := rec.ReturnByHeight
	oldHead := rec.ProtocolHead
	oldStatus := rec.Status
	goalID := ls.state.NexumGoalID
	swarmID := ls.state.SwarmID
	taskID := rec.TaskID
	scope := rec.Scope
	purpose := rec.Purpose
	assignee := rec.Assignee
	dissentPolicy := nonEmpty(rec.DissentPolicy, "block")
	if !rec.DissentPolicyExplicit && dissentPolicy == "block" && len(reqWitnessPubIDs) >= 2 {
		dissentPolicy = "block_fast"
	}
	artifactsCopy := maps.Clone(rec.Artifacts)
	outputsCopy := slices.Clone(rec.Outputs)
	pinnedDepsCopy := slices.Clone(rec.PinnedDeps)
	reportSummary := rec.ReportSummary
	reportOutcome := rec.ReportOutcome
	if reportOutcome == "" {
		reportOutcome = nex.WorkCompleted
	}
	var reportAtt *nex.ExecutionAttestation
	if rec.ReportAttestation != nil {
		attCp := *rec.ReportAttestation
		reportAtt = &attCp
	}

	newH := ls.state.Height
	if newH <= oldReturnByH {
		newH = oldReturnByH + 2
	}
	ls.state.Height = newH + 2
	workBy := newH + 10000
	returnBy := newH + 20000
	leaseUntil := newH + 25000
	vault := ls.vault
	artsStore := ls.artifacts
	replacementName := replacementMem.Name
	stalledSec := int64(stalledFor / time.Second)
	swapParentLease := cloneNexParentLeaseRef(oldLease.ParentLease)
	swapEnvelope := cloneNexAttenuatedEnvelope(oldLease.Envelope)
	var swapDeciderPub nex.Public
	if swapParentLease != nil {
		_, dPub, dErr := ls.vault.EnsureIdentity(subleaseDeciderVaultKey)
		if dErr != nil {
			ls.releaseTaskOpLocked(taskName, opTok, opOwned)
			ls.mu.Unlock()
			return nil, fmt.Errorf("ensure sublease decider identity for witness swap: %w", dErr)
		}
		swapDeciderPub = dPub
		participants = append(participants, dPub)
		admitActors = append(admitActors, actorPair{subleaseDeciderVaultKey, ls.vault, dPub})
	}

	ls.mu.Unlock()

	var newLease nex.TaskLease
	var commitHead string
	var reportHead string
	var newReport nex.WorkReport
	var signedReceipt HealerActionReceipt
	var closedOldGen bool
	var oldIncHead string
	var claimedNewGen bool
	var ioErr error

	stores, _, releaseStores, sErr := m.acquireSwarmStores(ls)
	if sErr != nil {
		ioErr = fmt.Errorf("acquire swarm stores for witness swap %q: %w", taskName, sErr)
	} else {
		func() {
			defer releaseStores()
			// 0. Pre-validate TaskSpec, ProtocolSpec, and healer receipt signature BEFORE
			//    mutating/closing the stalled generation N so spec/signing defects fail cleanly.
			taskSpec, tsErr := stores.Goals.Task(goalID, taskID)
			if tsErr != nil {
				ioErr = fmt.Errorf("load TaskSpec %q: %w", taskName, tsErr)
				return
			}
			ownerPerms := []nex.ProtocolPermission{nex.PermitCommit, nex.PermitDecide, nex.PermitReturn}
			if swapParentLease != nil {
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
			if swapParentLease != nil {
				roles = append(roles, nex.RoleGrant{
					ID:                 "decider",
					Actor:              swapDeciderPub.ID(),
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
					ID:                 "witness-" + sanitizeName(wm.name),
					Actor:              wm.pubID,
					Label:              "witness",
					Scope:              taskSpec.Scope,
					Permissions:        []nex.ProtocolPermission{nex.PermitReview},
					ExpiresAtHeight:    returnBy,
					LimitsHash:         nex.Hash(taskSpec.Scope + ":witness:" + wm.name),
					EvidenceObligation: taskSpec.AcceptanceHash,
				})
			}
			pSpec := nex.ProtocolSpec{
				Version:           nex.ProtocolVersionV2,
				TaskID:            taskSpec.ID(),
				Generation:        nextGen,
				Nonce:             sanitizeName(fmt.Sprintf("%s-g%d", taskName, nextGen)),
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
				DissentPolicy:     dissentPolicy,
				MaxEvents:         32,
				Resources: []nex.ResourceLimit{
					{Resource: "tokens", Maximum: defaultProtocolTokenResourceLimit},
				},
				Return: nex.ReturnRequirements{
					SuccessArtifacts:   taskSpec.Outputs,
					FailureArtifacts:   taskSpec.FailureOutputs,
					AllowedDisposition: []string{"continue", "retry", "renegotiate", "refuse"},
				},
			}
			protoInst, pErr := nex.NewProtocol(pSpec)
			if pErr != nil {
				ioErr = fmt.Errorf("nexum NewProtocol(%q gen %d): %w", taskName, nextGen, pErr)
				return
			}
			rcpt, rSigErr := signHealerReceipt(callerVault, signActor, HealerActionReceipt{
				Action:             "swap_stalled_witness",
				SwarmID:            swarmID,
				TaskName:           taskName,
				PriorGeneration:    oldGen,
				Generation:         nextGen,
				Actor:              caller,
				StalledWitness:     stalledWitness,
				ReplacementWitness: replacementName,
				StalledSeconds:     stalledSec,
				Reason:             reason,
				Timestamp:          now,
			})
			if rSigErr != nil {
				ioErr = rSigErr
				return
			}

			// 1. Close stalled generation N cleanly via Nexum incomplete, preserving existing artifact digests.
			slotKeys := make([]string, 0, len(artifactsCopy))
			for k := range artifactsCopy {
				slotKeys = append(slotKeys, k)
			}
			sort.Strings(slotKeys)
			var arts []nex.NamedArtifact
			var ev []string
			for _, sk := range slotKeys {
				ref := artifactsCopy[sk]
				arts = append(arts, nex.NamedArtifact{Name: sk, Ref: ref})
				if ref.Digest != "" && !slices.Contains(ev, ref.Digest) {
					ev = append(ev, ref.Digest)
				}
			}
			incPayload := &nex.IncompleteReturn{
				ReasonHash: nex.Hash(fmt.Sprintf("healer swap_stalled_witness @%s -> @%s: %s", stalledWitness, replacementName, reason)),
				Evidence:   ev,
				Artifacts:  arts,
			}
			incView, tErr := stores.Protocols.Transact(oldProtoID, oldReturnByH, func(view nex.ProtocolView) (nex.ProtocolCommand, []byte, bool, error) {
				cmd := nex.ProtocolCommand{
					ProtocolID: oldProtoID,
					Head:       view.Head,
					Actor:      coordPub.ID(),
					GrantID:    "owner",
					Scope:      scope,
					Action:     "incomplete",
					RequestID:  sanitizeName(fmt.Sprintf("swap-inc-%s-g%d", taskName, oldGen)),
					Height:     oldReturnByH,
					Incomplete: incPayload,
				}
				return cmd, nex.Sign(coordID, "protocol", cmd), true, nil
			})
			if tErr != nil {
				ioErr = fmt.Errorf("nexum close stalled generation %d for %q: %w", oldGen, taskName, tErr)
				return
			}
			if _, fErr := stores.Coordination.Finalize(oldLease, incView.Head, oldReturnByH); fErr != nil {
				ioErr = fmt.Errorf("nexum finalize stalled generation %d for %q: %w", oldGen, taskName, fErr)
				return
			}
			closedOldGen = true
			oldIncHead = incView.Head

			// 2. Claim generation N+1 with the swapped witness list granting PermitReview to replacementName.
			var resolvedDeps []nex.TaskDependency
			if len(taskSpec.PlannedDependencies) > 0 {
				resolvedDeps = pinnedDepsCopy
			}
			claimReq := nex.ClaimRequest{
				GoalID:               goalID,
				TaskID:               taskSpec.ID(),
				WorkerID:             workerPub.ID(),
				RequestID:            sanitizeName(fmt.Sprintf("swap-claim-%s-g%d", taskName, nextGen)),
				ProtocolID:           protoInst.View().ID,
				ExpectedGeneration:   oldGen,
				LeaseUntilHeight:     leaseUntil,
				ResolvedDependencies: resolvedDeps,
				ParentLease:          swapParentLease,
				Envelope:             swapEnvelope,
			}
			claimSig := nex.Sign(coordID, nex.ClaimSignatureDomain, claimReq)
			cLease, cErr := stores.Coordination.Claim(claimReq, claimSig, pSpec, newH)
			if cErr != nil {
				ioErr = fmt.Errorf("nexum Claim(%q gen %d): %w", taskName, nextGen, cErr)
				return
			}
			if vErr := vault.PutClaim(cLease.ProtocolID, claimReq, claimSig); vErr != nil {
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
						Actor:      actor.pub.ID(),
						Action:     "admit",
						RequestID:  sanitizeName("admit-" + actor.name),
						Height:     newH,
					}
					sig, sigErr := actor.vault.SignDomain(actor.name, "protocol", cmd)
					if sigErr != nil {
						return cmd, nil, false, sigErr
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
					RequestID:  sanitizeName(fmt.Sprintf("commit-%s-g%d", taskName, nextGen)),
					Height:     newH,
				}
				return cmd, nex.Sign(coordID, "protocol", cmd), true, nil
			})
			trView, trErr := stores.Protocols.Transact(cLease.ProtocolID, newH, steps...)
			if trErr != nil {
				ioErr = fmt.Errorf("nexum Transact(admit+commit %q gen %d): %w", taskName, nextGen, trErr)
				return
			}
			newLease = cLease
			commitHead = trView.Head
			claimedNewGen = true

			// 3. Re-submit the preserved immutable SHA-256 WorkReport on gen N+1 so the worker
			//    never repeats completed work and replacementName can review immediately.
			var outputsList []nex.NamedArtifact
			emitted := make(map[string]bool)
			for _, declSlot := range outputsCopy {
				if ref, exists := artifactsCopy[declSlot]; exists && ref.Digest != "" {
					outputsList = append(outputsList, nex.NamedArtifact{Name: declSlot, Ref: ref})
					emitted[declSlot] = true
				}
			}
			for _, sk := range slotKeys {
				if emitted[sk] {
					continue
				}
				if ref, exists := artifactsCopy[sk]; exists && ref.Digest != "" {
					outputsList = append(outputsList, nex.NamedArtifact{Name: sk, Ref: ref})
					emitted[sk] = true
				}
			}
			var inputs []nex.NamedArtifact
			for _, dep := range resolvedDeps {
				sz := uint64(1)
				mt := "application/octet-stream"
				if artsStore != nil {
					if raw, gErr := artsStore.GetByDigest(dep.Digest); gErr == nil && len(raw) > 0 {
						sz = uint64(len(raw))
						mt = "text/markdown"
					}
				}
				inputs = append(inputs, nex.NamedArtifact{
					Name: dep.Input,
					Ref:  nex.ArtifactRef{Digest: dep.Digest, Size: sz, MediaType: mt},
				})
			}
			newReport = nex.WorkReport{
				Outcome:    reportOutcome,
				Stage:      "report-" + taskName,
				ReasonHash: nex.Hash(nonEmpty(reportSummary, purpose)),
				Evidence:   ev,
				Resources:  []nex.ResourceUse{{Resource: "tokens", Used: 0}},
				Manifest: &nex.EvidenceManifest{
					Inputs:     inputs,
					Outputs:    outputsList,
					Claims:     []string{nex.Hash(nonEmpty(reportSummary, purpose))},
					MethodHash: nex.Hash("nectere-healer-witness-swap"),
				},
				Attestation: reportAtt,
			}
			repCmd, prepErr := stores.Protocols.Prepare(cLease.ProtocolID, workerPub.ID(), "worker", taskSpec.Scope, "report", sanitizeName(fmt.Sprintf("report-%s-g%d", taskName, nextGen)), newH+1)
			if prepErr != nil {
				ioErr = fmt.Errorf("nexum Prepare(report %q gen %d): %w", taskName, nextGen, prepErr)
				return
			}
			repCmd.Report = &newReport
			rHead, rErr := stores.Protocols.Apply(cLease.ProtocolID, repCmd, nex.Sign(workerID, "protocol", repCmd), newH+1)
			if rErr != nil {
				ioErr = fmt.Errorf("nexum Apply(report %q gen %d): %w", taskName, nextGen, rErr)
				return
			}

			reportHead = rHead
			signedReceipt = rcpt
		}()
	}

	ls.mu.Lock()
	if ioErr != nil {
		// Reconcile state.json/swarms.db with committed Nexum state if a mid-flight I/O
		// failure occurred after closing gen N or claiming gen N+1 so stores never diverge.
		if rec = ls.state.Tasks[taskName]; rec != nil {
			if claimedNewGen {
				rec.DissentPolicy = dissentPolicy
				rec.RequiredWitnesses = newWitnessList
				rec.Generation = nextGen
				rec.ProtocolID = newLease.ProtocolID
				rec.ProtocolHead = commitHead
				rec.Lease = &newLease
				rec.AttemptHeight = newH + 1
				rec.WorkByHeight = workBy
				rec.ReturnByHeight = returnBy
				rec.Reviews = nil
				rec.ChallengeCount = 0
				setTaskStatusLocked(rec, TaskStatusActive, now)
				rec.UpdatedAt = now
				ls.state.UpdatedAt = now
				ls.dirtySet.MarkMeta()
				ls.dirtySet.MarkTask(taskName)
				_ = ls.flushDirtyLocked()
			} else if closedOldGen {
				rec.ProtocolHead = oldIncHead
				rec.Outcome = nex.TaskIncomplete
				rec.ResolutionOutcome = "incomplete"
				rec.ResolutionReason = fmt.Sprintf("partial witness swap failure after closing gen %d: %v", oldGen, ioErr)
				setTaskStatusLocked(rec, TaskStatusIncomplete, now)
				rec.UpdatedAt = now
				ls.state.UpdatedAt = now
				ls.dirtySet.MarkMeta()
				ls.dirtySet.MarkTask(taskName)
				_ = ls.flushDirtyLocked()
			}
		}
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		ls.mu.Unlock()
		return nil, ioErr
	}
	rec = ls.state.Tasks[taskName]
	if rec == nil || rec.Generation != oldGen || rec.ProtocolHead != oldHead || rec.Status != oldStatus {
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		ls.mu.Unlock()
		return nil, fmt.Errorf("task %q state changed concurrently during swap_stalled_witness", taskName)
	}

	rec.DissentPolicy = dissentPolicy
	rec.RequiredWitnesses = newWitnessList
	rec.Generation = nextGen
	rec.ProtocolID = newLease.ProtocolID
	rec.ProtocolHead = reportHead
	rec.Lease = &newLease
	rec.AttemptHeight = newH + 2
	rec.WorkByHeight = workBy
	rec.ReturnByHeight = returnBy
	rec.ReportHash = nex.Hash(newReport)
	rec.ReportedAt = &now
	rec.Reviews = nil
	rec.ChallengeCount = 0
	rec.ResolutionOutcome = ""
	rec.ResolutionReason = ""
	setTaskStatusLocked(rec, TaskStatusReported, now)
	rec.UpdatedAt = now
	ls.state.UpdatedAt = now
	if cm := ls.state.Members[caller]; cm != nil {
		cm.LastActiveAt = now
		ls.dirtySet.MarkMember(caller)
	}
	ls.syncTaskSubscriptionsOnClaimLocked(rec, assignee, newWitnessList)
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask(taskName)

	entry, _ := ls.appendBoardLocked(BoardEntry{
		Kind:        BoardKindCommitment,
		Action:      "healer_swap_stalled_witness",
		Author:      caller,
		Mentions:    newWitnessList,
		TaskName:    taskName,
		Channel:     "task:" + taskName,
		Text:        fmt.Sprintf("Healer @%s swapped stalled witness @%s (%ds > 90s) -> @%s on task %q (gen %d -> %d): %s", caller, stalledWitness, stalledSec, replacementName, taskName, oldGen, nextGen, reason),
		ReceiptHash: signedReceipt.ReceiptHash,
		Head:        reportHead,
		Meta: map[string]string{
			"action":              "swap_stalled_witness",
			"stalled_witness":     stalledWitness,
			"replacement_witness": replacementName,
			"stalled_seconds":     fmt.Sprintf("%d", stalledSec),
			"prior_generation":    fmt.Sprintf("%d", oldGen),
			"new_generation":      fmt.Sprintf("%d", nextGen),
			"actor_public_id":     signedReceipt.ActorPublicID,
			"signature_hex":       signedReceipt.SignatureHex,
			"channel":             "task:" + taskName,
		},
	})
	_ = ls.flushDirtyLocked()

	var wakes []wakeRequest
	primaryDigest, _, _ := primaryTaskArtifact(rec)
	for _, wn := range newWitnessList {
		wm := ls.state.Members[wn]
		if wm == nil || wm.State == MemberStateKilled || wm.Transport == TransportComlink || wm.Transport == TransportExec || activeconv.IsSyntheticConvID(wm.ConversationID) {
			continue
		}
		wakes = append(wakes, wakeRequest{
			swarmID:    swarmID,
			memberName: wn,
			convID:     wm.ConversationID,
			modelEnum:  wm.ModelEnum,
			seq:        entry.Seq,
			reason:     fmt.Sprintf("witness swap on task %q (gen %d; replaced stalled @%s)", taskName, nextGen, stalledWitness),
			actionPrompt: fmt.Sprintf("- Review task %q (gen %d, assignee=@%s, sha256=%s) after witness swap (@%s -> @%s) -> call `nex_artifact_read(swarm_id=%q, task_name=%q)` then `nex_witness_review(swarm_id=%q, task_name=%q, dissent=false|true, assessment=\"...\", park=true)`.",
				taskName, nextGen, assignee, shortStr(primaryDigest, 16), stalledWitness, replacementName, swarmID, taskName, swarmID, taskName),
			urgent:     true,
			commitment: true,
		})
	}
	cp := cloneTask(rec)
	ls.releaseTaskOpLocked(taskName, opTok, opOwned)
	ls.mu.Unlock()

	for _, wk := range wakes {
		m.waker.ScheduleEvent(wk)
	}
	m.syncActiveConvsIndex()

	return &SwapStalledWitnessResult{
		Task:               cp,
		StalledWitness:     stalledWitness,
		ReplacementWitness: replacementName,
		PriorGeneration:    oldGen,
		NewGeneration:      nextGen,
		StalledSeconds:     stalledSec,
		Receipt:            signedReceipt,
	}, nil
}

// BreakReviewPinLivelock executes the RoleHealer attenuated recovery verb
// break_review_pin_livelock:
//  1. Enforces caller is RoleHealer or RoleCoordinator (rejects workers/verifiers/planners).
//  2. Verifies taskName holds an active ReviewPin=true read lease AND that a real
//     livelock/starvation condition holds (blocked waiting_paths writer, terminal task
//     dangling pin, or pin age > 90s).
//  3. Drops ONLY the ReviewPin=true read leases for (swarmID, taskName), emits an
//     Ed25519-signed HealerActionReceipt on the Commitment Plane, and drains blocked
//     waiting_paths writers across affected swarms.
func (m *Manager) BreakReviewPinLivelock(ctx context.Context, req BreakReviewPinLivelockRequest) (*BreakReviewPinLivelockResult, error) {
	if m == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	ls, caller, signActor, err := m.resolveHealerOrCoordinator(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	taskName := sanitizeName(req.TaskName)
	if taskName == "" {
		return nil, errors.New("task_name is required for break_review_pin_livelock")
	}
	reason := strings.TrimSpace(req.Reason)
	if reason == "" {
		reason = fmt.Sprintf("break review_pin livelock on task %q", taskName)
	}

	ls.mu.Lock()
	if ls.state == nil || ls.state.Status != SwarmStatusActive {
		ls.mu.Unlock()
		return nil, fmt.Errorf("swarm %q is not active", ls.swarmID)
	}
	rec, ok := ls.state.Tasks[taskName]
	if !ok || rec == nil {
		ls.mu.Unlock()
		return nil, fmt.Errorf("task %q not found in swarm %q", req.TaskName, ls.state.SwarmID)
	}
	if m.pathIndex == nil {
		ls.mu.Unlock()
		return nil, errors.New("path lease index unavailable")
	}

	swarmID := ls.state.SwarmID
	hasPin, pinnedPaths, blockedWriters := m.pathIndex.InspectReviewPin(swarmID, taskName)
	if !hasPin {
		ls.mu.Unlock()
		return nil, fmt.Errorf("task %q does not hold an active review_pin", taskName)
	}

	// Also detect local waiting_paths tasks overlapping pinnedPaths even if they
	// haven't been added to pendingWriters yet.
	for _, other := range ls.state.Tasks {
		if other == nil || other.Name == taskName || other.Status != TaskStatusWaitingPaths {
			continue
		}
		ref := swarmID + ":" + other.Name
		if slices.Contains(blockedWriters, ref) {
			continue
		}
		if healerPathsOverlapAny(pinnedPaths, other.OwnedPaths) {
			blockedWriters = append(blockedWriters, ref)
		}
	}
	sort.Strings(blockedWriters)

	now := m.nowForLineage().UTC()
	refTime := rec.UpdatedAt
	if rec.ReportedAt != nil && !rec.ReportedAt.IsZero() {
		refTime = *rec.ReportedAt
	}
	pinAge := now.Sub(refTime)
	isTerminal := rec.Status == TaskStatusAccepted || rec.Status == TaskStatusRejected || rec.Status == TaskStatusIncomplete
	if len(blockedWriters) == 0 && !isTerminal && pinAge <= defaultWitnessEscalateTimeout {
		ls.mu.Unlock()
		return nil, fmt.Errorf("task %q review_pin is not livelocked (0 blocked waiting_paths writers and review_pin age %s <= %s)",
			taskName, pinAge.Truncate(time.Second), defaultWitnessEscalateTimeout)
	}

	callerVault := ls.memberVaultLocked(signActor)
	if callerVault == nil {
		callerVault = ls.vault
	}

	droppedPaths, affectedSwarms := m.pathIndex.DropReviewPin(swarmID, taskName)
	if len(droppedPaths) == 0 {
		ls.mu.Unlock()
		return nil, fmt.Errorf("task %q review_pin was released concurrently", taskName)
	}
	if !slices.Contains(affectedSwarms, swarmID) {
		affectedSwarms = append(affectedSwarms, swarmID)
	}

	signedReceipt, sigErr := signHealerReceipt(callerVault, signActor, HealerActionReceipt{
		Action:           "break_review_pin_livelock",
		SwarmID:          swarmID,
		TaskName:         taskName,
		Generation:       rec.Generation,
		Actor:            caller,
		StalledSeconds:   int64(pinAge / time.Second),
		DroppedPaths:     droppedPaths,
		UnblockedWriters: blockedWriters,
		Reason:           reason,
		Timestamp:        now,
	})
	if sigErr != nil {
		ls.mu.Unlock()
		return nil, sigErr
	}

	rec.UpdatedAt = now
	ls.state.UpdatedAt = now
	if cm := ls.state.Members[caller]; cm != nil {
		cm.LastActiveAt = now
		ls.dirtySet.MarkMember(caller)
	}
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask(taskName)
	_, _ = ls.appendBoardLocked(BoardEntry{
		Kind:        BoardKindCommitment,
		Action:      "healer_break_review_pin_livelock",
		Author:      caller,
		TaskName:    taskName,
		Channel:     "task:" + taskName,
		Text:        fmt.Sprintf("Healer @%s dropped contested review_pin on task %q (paths=%s, unblocked=%s): %s", caller, taskName, strings.Join(droppedPaths, ","), nonEmpty(strings.Join(blockedWriters, ","), "none"), reason),
		ReceiptHash: signedReceipt.ReceiptHash,
		Meta: map[string]string{
			"action":            "break_review_pin_livelock",
			"dropped_paths":     strings.Join(droppedPaths, ","),
			"unblocked_writers": strings.Join(blockedWriters, ","),
			"pin_age_seconds":   fmt.Sprintf("%d", int64(pinAge/time.Second)),
			"actor_public_id":   signedReceipt.ActorPublicID,
			"signature_hex":     signedReceipt.SignatureHex,
			"channel":           "task:" + taskName,
		},
	})
	_ = ls.flushDirtyLocked()
	wsURIs := slices.Clone(ls.state.WorkspaceURIs)
	cp := cloneTask(rec)
	ls.mu.Unlock()

	m.notifyWorkspaceLeaseChanged(swarmID, wsURIs)
	m.DrainWaitingPathsForSwarms(affectedSwarms)
	m.syncActiveConvsIndex()

	return &BreakReviewPinLivelockResult{
		Task:             cp,
		DroppedPaths:     droppedPaths,
		UnblockedWriters: blockedWriters,
		AffectedSwarms:   affectedSwarms,
		Receipt:          signedReceipt,
	}, nil
}

func healerPathsOverlapAny(a, b []string) bool {
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	cleanA, errA := SanitizePathList(a)
	cleanB, errB := SanitizePathList(b)
	if errA != nil || errB != nil {
		return false
	}
	for _, pa := range cleanA {
		for _, pb := range cleanB {
			if pa == "." || pb == "." || pa == pb || strings.HasPrefix(pa, pb+"/") || strings.HasPrefix(pb, pa+"/") {
				return true
			}
		}
	}
	return false
}
