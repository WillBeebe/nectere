package revision

import (
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/revision/internal/revw5"
)

// ValidateConsolidationProposal performs complete, strictly read-only
// validation of a ConsolidationProposal: pending merges, intermediate artifact
// preservation, safe responsibility handoffs, speculative branch drains, and
// safe member retirements without unaccounted state.
func (v *Validator) ValidateConsolidationProposal(state GraphState, p ConsolidationProposal) (ValidationReport, error) {
	snap := state.Clone()
	if strings.TrimSpace(p.ProposalID) == "" {
		return ValidationReport{}, fmt.Errorf("%w: consolidation requires proposal_id", ErrInvalidProposal)
	}
	if p.SwarmID != "" && snap.SwarmID != "" && p.SwarmID != snap.SwarmID {
		return ValidationReport{}, fmt.Errorf("%w: consolidation swarm %q != graph swarm %q", ErrInvalidProposal, p.SwarmID, snap.SwarmID)
	}
	if len(p.Merges) == 0 && len(p.PreservedArtifacts) == 0 && len(p.Handoffs) == 0 &&
		len(p.SpeculativeDrains) == 0 && len(p.Retirements) == 0 {
		return ValidationReport{}, fmt.Errorf("%w: empty consolidation proposal", ErrInvalidProposal)
	}
	if err := validateEvidenceRefs(p.EvidenceRefs); err != nil {
		return ValidationReport{}, err
	}
	if err := validatePreconditions(snap, p.Preconditions, nil); err != nil {
		return ValidationReport{}, err
	}
	if _, alreadyCharged := snap.Budget.ChargedActionIDs[p.ProposalID]; alreadyCharged {
		return ValidationReport{}, fmt.Errorf("%w: consolidation %q already charged in swarm budget", ErrDuplicatedCharge, p.ProposalID)
	}

	// 1. Validate embedded merges sequentially on our local clone, ensuring
	// disjoint sources and distinct proposal IDs across merges in one consolidation.
	claimedSources := make(map[string]bool)
	seenProposalIDs := map[string]bool{p.ProposalID: true}
	superseded := make([]string, 0)
	created := make([]string, 0)
	rewiredSet := make(map[string]bool)
	var rewired []string
	var embeddedMergeBudget uint64

	for i, mp := range p.Merges {
		if strings.TrimSpace(mp.ProposalID) == "" {
			mp.ProposalID = fmt.Sprintf("%s-merge-%d", p.ProposalID, i)
		}
		if seenProposalIDs[mp.ProposalID] {
			return ValidationReport{}, fmt.Errorf("%w: duplicate proposal_id %q inside consolidation", ErrDuplicatedCharge, mp.ProposalID)
		}
		seenProposalIDs[mp.ProposalID] = true
		if mp.SwarmID == "" {
			mp.SwarmID = snap.SwarmID
		}
		if mp.Preconditions.ExpectedPlanHead == "" {
			mp.Preconditions = p.Preconditions
		}
		if mp.Actor.MemberName == "" {
			mp.Actor = p.Actor
		}
		for _, src := range mp.SourceTaskNames {
			if claimedSources[src] {
				return ValidationReport{}, fmt.Errorf("%w: merge[%d] overlaps source task %q with earlier merge", ErrInvalidProposal, i, src)
			}
			claimedSources[src] = true
		}
		rep, err := v.ValidateMergeProposal(snap, mp)
		if err != nil {
			return ValidationReport{}, fmt.Errorf("consolidation.merges[%d]: %w", i, err)
		}
		superseded = append(superseded, rep.SupersededTasks...)
		created = append(created, rep.CreatedTasks...)
		embeddedMergeBudget += mp.BudgetDeltaUnits
		for _, rw := range rep.RewiredDownstream {
			if !rewiredSet[rw] {
				rewiredSet[rw] = true
				rewired = append(rewired, rw)
			}
		}
		// Reflect merged task, downstream rewires, and embedded budget charge in
		// our local clone so subsequent merges/artifacts/handoffs validate against
		// the updated DAG and remaining budget.
		applyMergeToClone(&snap, mp)
	}

	// 2. Validate speculative branch drains.
	drainedTasks := make(map[string]bool)
	for i, dr := range p.SpeculativeDrains {
		if strings.TrimSpace(dr.GroupID) == "" || len(dr.CancelTaskNames) == 0 {
			return ValidationReport{}, fmt.Errorf("%w: speculative_drains[%d] requires group_id and cancel_task_names", ErrSpeculationUnsafe, i)
		}
		if !dr.NoDuplicateExternalEffects {
			return ValidationReport{}, fmt.Errorf("%w: speculative_drains[%d] must confirm no_duplicate_external_effects", ErrSpeculationUnsafe, i)
		}
		for _, tn := range dr.CancelTaskNames {
			t, ok := snap.Tasks[tn]
			found := ok && t != nil
			drainIn := revw5.SpecDrainTaskIn{Found: found}
			if found {
				drainIn.GroupMatches = t.SpeculativeGroup == dr.GroupID
				drainIn.ActiveOpToken = t.ActiveOperationToken
				drainIn.HasActiveLease = t.ActiveLease != nil
				if t.ActiveLease != nil {
					drainIn.SafeYieldPoint = t.ActiveLease.SafeYieldPoint
				}
			}
			code, err := revw5.TryCheckSpeculativeDrainTask(drainIn)
			if err != nil {
				return ValidationReport{}, fmt.Errorf("%w: speculative drain check failed: %v", ErrSpeculationUnsafe, err)
			}
			switch code {
			case 1:
				return ValidationReport{}, fmt.Errorf("%w: speculative drain task %q not found", ErrInvalidProposal, tn)
			case 2:
				return ValidationReport{}, fmt.Errorf("%w: task %q belongs to speculative group %q, not %q",
					ErrSpeculationUnsafe, tn, t.SpeculativeGroup, dr.GroupID)
			case 3:
				return ValidationReport{}, fmt.Errorf("%w: speculative task %q has active operation token %d",
					ErrOperationInFlight, tn, t.ActiveOperationToken)
			case 4:
				return ValidationReport{}, fmt.Errorf("%w: speculative task %q active lease is not at a safe yield point",
					ErrActiveLeaseMutation, tn)
			}
			drainedTasks[tn] = true
		}
	}

	// 3. Validate preserved intermediate artifacts.
	preservedByID := make(map[string]PreservedArtifact, len(p.PreservedArtifacts))
	for i, art := range p.PreservedArtifacts {
		if strings.TrimSpace(art.ArtifactID) == "" || strings.TrimSpace(art.SourceTaskName) == "" ||
			!isValidNexumSlotName(art.Slot) || !isLowerHex64(art.SHA256Digest) || strings.TrimSpace(art.BoundToTaskName) == "" {
			return ValidationReport{}, fmt.Errorf("%w: preserved_artifacts[%d] missing required fields or invalid sha256",
				ErrUnaccountedState, i)
		}
		if _, ok := state.Tasks[art.SourceTaskName]; !ok {
			return ValidationReport{}, fmt.Errorf("%w: preserved artifact %q references unknown source task %q",
				ErrUnaccountedState, art.ArtifactID, art.SourceTaskName)
		}
		boundTask, ok := snap.Tasks[art.BoundToTaskName]
		if !ok || boundTask == nil || boundTask.Status.IsTerminal() {
			return ValidationReport{}, fmt.Errorf("%w: preserved artifact %q must bind to an active or pending task (got %q)",
				ErrUnaccountedState, art.ArtifactID, art.BoundToTaskName)
		}
		preservedByID[art.ArtifactID] = art
	}

	// 4. Validate safe responsibility handoffs.
	retiringMembers := make(map[string]bool, len(p.Retirements))
	for _, r := range p.Retirements {
		retiringMembers[r.MemberName] = true
	}
	handoffByID := make(map[string]SafeHandoffSpec, len(p.Handoffs))
	handedOffFromTask := make(map[string]string)
	for i, h := range p.Handoffs {
		reqOK := strings.TrimSpace(h.HandoffID) != "" && strings.TrimSpace(h.FromTaskName) != "" &&
			strings.TrimSpace(h.FromMember) != "" && strings.TrimSpace(h.ToTaskName) != "" &&
			strings.TrimSpace(h.ToMember) != ""
		srcTask, srcOK := state.Tasks[h.FromTaskName]
		dstTask, dstOK := snap.Tasks[h.ToTaskName]
		dstMem, dstMemOK := snap.Members[h.ToMember]
		hin := revw5.HandoffCheckIn{
			RequiredFieldsOk:    reqOK,
			SafePointVerified:   h.SafePointVerified,
			CheckpointHex64:     isLowerHex64(h.CheckpointDigest),
			SrcFound:            srcOK && srcTask != nil,
			ToMemberRetiring:    retiringMembers[h.ToMember],
			ToMemberIsCoordName: h.ToMember == string(contract.RoleCoordinator),
			Depth:               int64(state.Depth),
		}
		if srcOK && srcTask != nil && srcTask.ActiveLease != nil {
			hin.SrcHasLease = true
			hin.LeaseMemberMatches = srcTask.ActiveLease.MemberName == h.FromMember
			hin.LeaseGenMatches = h.FromGeneration == srcTask.ActiveLease.Generation
			hin.LeaseSafeHandoff = srcTask.ActiveLease.SafeHandoffPoint
		}
		if dstOK && dstTask != nil && !dstTask.Status.IsTerminal() {
			hin.DstValidNonTerminal = true
			hin.DstIsVerif = dstTask.Kind.IsVerificationLike()
			hin.DstAuthorMatchesTo = dstTask.AuthorMember != "" && dstTask.AuthorMember == h.ToMember
		}
		if dstMemOK && dstMem != nil {
			hin.DstMemFound = true
			hin.DstMemIsVerifier = dstMem.Role == contract.RoleVerifier
			hin.DstMemIsAttenuatedOrPlanner = dstMem.IsAttenuatedOrPlanner()
			hin.DstMemIsExec = dstMem.Role == contract.RoleExec
			hin.DstMemIsCoord = dstMem.Role == contract.RoleCoordinator
		}
		hcode, err := revw5.TryCheckHandoffRules(hin)
		if err != nil {
			return ValidationReport{}, fmt.Errorf("%w: handoff %q check failed: %v", ErrInvalidProposal, h.HandoffID, err)
		}
		switch hcode {
		case 1:
			return ValidationReport{}, fmt.Errorf("%w: handoffs[%d] missing required fields", ErrInvalidProposal, i)
		case 2:
			return ValidationReport{}, fmt.Errorf("%w: handoff %q requires safe_point_verified=true (cannot rewrite active lease mid-flight)",
				ErrActiveLeaseMutation, h.HandoffID)
		case 3:
			return ValidationReport{}, fmt.Errorf("%w: handoff %q requires 64-hex checkpoint_digest", ErrUnaccountedState, h.HandoffID)
		case 4:
			return ValidationReport{}, fmt.Errorf("%w: handoff %q references unknown from_task %q", ErrInvalidProposal, h.HandoffID, h.FromTaskName)
		case 5:
			return ValidationReport{}, fmt.Errorf("%w: handoff %q from_member %q != active lease holder %q",
				ErrActiveLeaseMutation, h.HandoffID, h.FromMember, srcTask.ActiveLease.MemberName)
		case 6:
			return ValidationReport{}, fmt.Errorf("%w: handoff %q generation %d != live lease generation %d",
				ErrStaleGeneration, h.HandoffID, h.FromGeneration, srcTask.ActiveLease.Generation)
		case 7:
			return ValidationReport{}, fmt.Errorf("%w: task %q lease is not at a verified safe handoff point",
				ErrActiveLeaseMutation, h.FromTaskName)
		case 8:
			return ValidationReport{}, fmt.Errorf("%w: handoff %q to_task %q must exist and be non-terminal",
				ErrUnaccountedState, h.HandoffID, h.ToTaskName)
		case 9:
			return ValidationReport{}, fmt.Errorf("%w: handoff %q cannot transfer work to retiring member %q",
				ErrUnaccountedState, h.HandoffID, h.ToMember)
		case 10:
			return ValidationReport{}, fmt.Errorf("%w: handoff %q cannot assign author %q to review own task %q",
				ErrWitnessIndependenceViolation, h.HandoffID, h.ToMember, h.ToTaskName)
		case 11:
			return ValidationReport{}, fmt.Errorf("%w: handoff %q cannot assign coordinator to child swarm review task %q (depth=%d)",
				ErrWitnessIndependenceViolation, h.HandoffID, h.ToTaskName, state.Depth)
		case 12:
			return ValidationReport{}, fmt.Errorf("%w: handoff %q cannot assign verifier %q to implementation task %q",
				ErrWitnessIndependenceViolation, h.HandoffID, h.ToMember, h.ToTaskName)
		case 13:
			return ValidationReport{}, fmt.Errorf("%w: handoff %q violates witness independence for %q",
				ErrWitnessIndependenceViolation, h.HandoffID, h.ToMember)
		}
		if err := validateWitnessIndependence(snap, dstTask.Name, dstTask.Verification, dstTask.AuthorMember, h.ToMember); err != nil {
			return ValidationReport{}, fmt.Errorf("handoff %q: %w", h.HandoffID, err)
		}
		handoffByID[h.HandoffID] = h
		handedOffFromTask[h.FromMember+":"+h.FromTaskName] = h.HandoffID
	}

	// 5. Validate clean member retirements with zero unaccounted state.
	targetSlotsChanged := p.TargetSlotsAfter != nil && *p.TargetSlotsAfter != state.TargetSlots
	if p.TargetSlotsAfter != nil && *p.TargetSlotsAfter < 0 {
		return ValidationReport{}, fmt.Errorf("%w: target_slots_after cannot be negative", ErrInvalidProposal)
	}
	for i, ret := range p.Retirements {
		mem, ok := snap.Members[ret.MemberName]
		rin := revw5.RetirementCheckIn{
			MemberNameEmpty:    strings.TrimSpace(ret.MemberName) == "",
			MemberFound:        ok && mem != nil,
			HasApproval:        p.Actor.Approval != nil,
			TargetSlotsChanged: targetSlotsChanged,
			ChangesTargetSlots: ret.ChangesTargetSlots,
		}
		if ok && mem != nil {
			rin.MemberIsCoord = mem.Role == contract.RoleCoordinator
			rin.StrictPinned = mem.StrictPinned
		}
		rcode, err := revw5.TryCheckRetirementRules(rin)
		if err != nil {
			return ValidationReport{}, fmt.Errorf("%w: retirement check failed: %v", ErrInvalidProposal, err)
		}
		switch rcode {
		case 1:
			return ValidationReport{}, fmt.Errorf("%w: retirements[%d] missing member_name", ErrInvalidProposal, i)
		case 2:
			return ValidationReport{}, fmt.Errorf("%w: retiring member %q not found", ErrInvalidProposal, ret.MemberName)
		case 3:
			return ValidationReport{}, fmt.Errorf("%w: cannot retire coordinator %q", contract.ErrAuthorityDenied, mem.Name)
		case 4:
			return ValidationReport{}, fmt.Errorf("%w: strict-pinned member %q requires explicit approval to retire",
				ErrNotAutoApplicable, mem.Name)
		case 5:
			return ValidationReport{}, fmt.Errorf("%w: retirement of %q forbids target_slots change without changes_target_slots=true",
				ErrInvalidProposal, mem.Name)
		}
		for _, activeTask := range mem.ActiveTasks {
			if !drainedTasks[activeTask] && handedOffFromTask[mem.Name+":"+activeTask] == "" {
				return ValidationReport{}, fmt.Errorf("%w: retiring member %q has unaccounted active task %q",
					ErrUnaccountedState, mem.Name, activeTask)
			}
		}
		for _, revTask := range mem.PendingReviews {
			if handedOffFromTask[mem.Name+":"+revTask] == "" {
				return ValidationReport{}, fmt.Errorf("%w: retiring member %q has unaccounted pending review %q",
					ErrUnaccountedState, mem.Name, revTask)
			}
		}
		for _, artID := range mem.UnsettledArtifacts {
			if _, ok := preservedByID[artID]; !ok || !slices.Contains(ret.PreservedArtifactIDs, artID) {
				return ValidationReport{}, fmt.Errorf("%w: retiring member %q has unaccounted unsettled artifact %q",
					ErrUnaccountedState, mem.Name, artID)
			}
		}
		for _, hid := range mem.PendingHandoffs {
			if _, ok := handoffByID[hid]; !ok || !slices.Contains(ret.HandoffIDs, hid) {
				return ValidationReport{}, fmt.Errorf("%w: retiring member %q has unaccounted pending handoff %q",
					ErrUnaccountedState, mem.Name, hid)
			}
		}
	}

	digest, err := p.ProposalDigest()
	if err != nil {
		return ValidationReport{}, err
	}
	totalBudgetDelta := p.BudgetDeltaUnits + embeddedMergeBudget
	withinScope := !targetSlotsChanged || p.Actor.Role == contract.RoleCoordinator
	auth, err := v.EvaluateAuthority(state, p.Actor, contract.ActionConsolidate, totalBudgetDelta, withinScope, false, digest)
	if err != nil {
		return ValidationReport{}, err
	}

	return ValidationReport{
		ProposalID:          p.ProposalID,
		ProposalDigest:      digest,
		Kind:                "consolidation",
		Authority:           auth,
		RewiredDownstream:   rewired,
		SupersededTasks:     superseded,
		CreatedTasks:        created,
		NetBudgetDeltaUnits: totalBudgetDelta,
	}, nil
}

func (v *Validator) minSpeedup() float64 {
	var cfgVal float64
	if v != nil {
		cfgVal = v.cfg.MinSplitSpeedup
	}
	res, err := revw5.TryEffectiveMinSpeedup(cfgVal, DefaultMinSplitSpeedup)
	if err != nil {
		if cfgVal > 0 {
			return cfgVal
		}
		return DefaultMinSplitSpeedup
	}
	return res
}

func (v *Validator) maxChunkTasks() int {
	var cfgVal int
	if v != nil {
		cfgVal = v.cfg.MaxRevisionChunkTasks
	}
	res, err := revw5.TryEffectiveMaxChunkTasks(int64(cfgVal), int64(DefaultMaxRevisionChunkTasks))
	if err != nil {
		if cfgVal > 0 && cfgVal <= DefaultMaxRevisionChunkTasks {
			return cfgVal
		}
		return DefaultMaxRevisionChunkTasks
	}
	return int(res)
}

func validatePreconditions(state GraphState, pre RevisionPreconditions, targetTasks []string) error {
	code, err := revw5.TryValidatePreconditionScalars(revw5.PrecondCheckIn{
		ExpHeadEmpty:  strings.TrimSpace(pre.ExpectedPlanHead) == "",
		HeadMatches:   pre.ExpectedPlanHead == state.PlanHead,
		ExpHeight:     pre.ExpectedPlanHeight,
		LiveHeight:    state.PlanHeight,
		ExpEpoch:      pre.ExpectedSteeringEpoch,
		LiveEpoch:     state.SteeringEpoch,
		ExpWfRev:      pre.ExpectedWorkforceRev,
		LiveWfRev:     state.WorkforceRev,
		ExpDemandRev:  pre.ExpectedDemandRev,
		LiveDemandRev: state.DemandRev,
		ExpPoolRev:    pre.ExpectedPoolRev,
		LivePoolRev:   state.PoolRev,
	})
	if err != nil {
		return fmt.Errorf("%w: precondition check failed: %v", ErrInvalidProposal, err)
	}
	switch code {
	case 1:
		return fmt.Errorf("%w: expected_plan_head is required", ErrInvalidProposal)
	case 2:
		return fmt.Errorf("%w: expected plan_head %q, live %q", ErrConflictingWriter, pre.ExpectedPlanHead, state.PlanHead)
	case 3:
		return fmt.Errorf("%w: expected plan_height %d, live %d", ErrConflictingWriter, pre.ExpectedPlanHeight, state.PlanHeight)
	case 4:
		return fmt.Errorf("%w: expected steering_epoch %d, live %d", ErrConflictingWriter, pre.ExpectedSteeringEpoch, state.SteeringEpoch)
	case 5:
		return fmt.Errorf("%w: expected workforce_rev %d, live %d", contract.ErrStaleWorkforceRevision, pre.ExpectedWorkforceRev, state.WorkforceRev)
	case 6:
		return fmt.Errorf("%w: expected demand_rev %d, live %d", contract.ErrStaleDemandRevision, pre.ExpectedDemandRev, state.DemandRev)
	case 7:
		return fmt.Errorf("%w: expected pool_rev %d, live %d", contract.ErrStalePoolRevision, pre.ExpectedPoolRev, state.PoolRev)
	}
	for taskName, expectedGen := range pre.ExpectedTaskGenerations {
		t, ok := state.Tasks[taskName]
		if !ok || t == nil {
			return fmt.Errorf("%w: expected generation for unknown task %q", ErrStaleGeneration, taskName)
		}
		if t.Generation != expectedGen {
			return fmt.Errorf("%w: task %q expected generation %d, live %d", ErrStaleGeneration, taskName, expectedGen, t.Generation)
		}
	}
	for _, tn := range targetTasks {
		t := state.Tasks[tn]
		if t != nil && t.Generation > 0 {
			exp, ok := pre.ExpectedTaskGenerations[tn]
			if !ok || exp != t.Generation {
				return fmt.Errorf("%w: target task %q requires pinned generation %d (got %d)", ErrStaleGeneration, tn, t.Generation, exp)
			}
		}
	}
	return nil
}

func validateTaskEditable(t *TaskNode, role string) error {
	tin := revw5.TaskEditableIn{IsNil: t == nil}
	if t != nil {
		tin.HasActiveLease = t.ActiveLease != nil
		tin.ActiveOpToken = t.ActiveOperationToken
		raw := string(t.Status)
		if len(raw) <= 32 && utf8.ValidString(raw) {
			tin.Status = raw
			tin.StatusValidShort = true
		}
	}
	code, err := revw5.TryValidateTaskEditable(tin)
	if err != nil {
		return fmt.Errorf("%w: task editability check failed: %v", ErrInvalidProposal, err)
	}
	switch code {
	case 1:
		return fmt.Errorf("%w: nil %s", ErrInvalidProposal, role)
	case 2:
		return fmt.Errorf("%w: %s %q holds an active lease", ErrActiveLeaseMutation, role, t.Name)
	case 3:
		return fmt.Errorf("%w: %s %q has active operation token %d", ErrOperationInFlight, role, t.Name, t.ActiveOperationToken)
	case 4:
		return fmt.Errorf("%w: %s %q in status %q is not editable", ErrInvalidProposal, role, t.Name, t.Status)
	}
	return nil
}

func validateWritePathsWithinParent(taskName string, paths []string, parentReadOnly bool, parentOwnedPaths, swarmEnvelope []string) error {
	if parentReadOnly && len(paths) > 0 {
		return fmt.Errorf("%w: task %q declares write paths %v under read-only parent", ErrScopeWidened, taskName, paths)
	}
	for _, raw := range paths {
		norm := normalizePath(raw)
		unsafe := false
		if len(norm) <= 1024 && utf8.ValidString(norm) {
			u, err := revw5.TryIsUnsafeNormalizedPath(norm)
			if err != nil {
				return fmt.Errorf("%w: task %q path check failed: %v", ErrScopeWidened, taskName, err)
			}
			unsafe = u
		} else {
			unsafe = norm == "" || norm == ".." || strings.HasPrefix(norm, "../") || strings.Contains(norm, "/../") || strings.HasSuffix(norm, "/..")
		}
		if unsafe {
			return fmt.Errorf("%w: task %q contains unsafe write path %q", ErrScopeWidened, taskName, raw)
		}
		if !pathAllowedByEnvelope(norm, swarmEnvelope) {
			return fmt.Errorf("%w: task %q write path %q escapes swarm path envelope %v", ErrScopeWidened, taskName, norm, swarmEnvelope)
		}
		if len(parentOwnedPaths) > 0 && !pathAllowedByEnvelope(norm, parentOwnedPaths) {
			return fmt.Errorf("%w: task %q write path %q widens beyond parent owned_paths %v", ErrScopeWidened, taskName, norm, parentOwnedPaths)
		}
	}
	return nil
}

func encodeDissentForW5(d DissentPolicy) (string, bool) {
	raw := string(d)
	if raw == "" {
		return "", false
	}
	if len(raw) <= 32 && utf8.ValidString(raw) {
		return raw, true
	}
	return "__unknown__", true
}

func verificationPolicyPreserved(before, after VerificationPolicy) error {
	bDis, bDisNE := encodeDissentForW5(before.DissentPolicy)
	aDis, aDisNE := encodeDissentForW5(after.DissentPolicy)
	out, err := revw5.TryVerificationPolicyPreserved(revw5.VerifPreserveIn{
		BeforeMinWitness:          int64(before.MinWitnessCount),
		BeforeReqLen:              int64(len(before.RequiredWitnesses)),
		BeforeDissent:             bDis,
		BeforeDissentNonEmpty:     bDisNE,
		BeforeReqRepro:            before.RequireReproduction,
		BeforeReproHashNonEmpty:   before.ReproductionMethodHash != "",
		BeforeReqAgg:              before.RequireAggregation,
		BeforeAggHashNonEmpty:     before.AggregationMethodHash != "",
		BeforeReqCounter:          before.RequireCounterexample,
		BeforeCounterHashNonEmpty: before.CounterexampleMethodHash != "",
		AfterMinWitness:           int64(after.MinWitnessCount),
		AfterReqLen:               int64(len(after.RequiredWitnesses)),
		AfterDissent:              aDis,
		AfterDissentNonEmpty:      aDisNE,
		AfterReqRepro:             after.RequireReproduction,
		ReproHashMatches:          after.ReproductionMethodHash == before.ReproductionMethodHash,
		AfterReqAgg:               after.RequireAggregation,
		AggHashMatches:            after.AggregationMethodHash == before.AggregationMethodHash,
		AfterReqCounter:           after.RequireCounterexample,
		CounterHashMatches:        after.CounterexampleMethodHash == before.CounterexampleMethodHash,
	})
	if err != nil {
		return fmt.Errorf("%w: verification policy check failed: %v", ErrReviewPolicyWeakened, err)
	}
	switch out.Code {
	case 1:
		return fmt.Errorf("%w: min_witness_count lowered from %d to %d",
			ErrReviewPolicyWeakened, out.BeforeEffMin, out.AfterEffMin)
	case 2:
		return fmt.Errorf("%w: dissent_policy weakened from %q to %q",
			ErrReviewPolicyWeakened, before.EffectiveDissentPolicy(), after.EffectiveDissentPolicy())
	case 3:
		return fmt.Errorf("%w: multi-witness policy (%d) must enforce block_fast dissent policy (got %q)",
			ErrReviewPolicyWeakened, out.AfterEffMin, after.EffectiveDissentPolicy())
	case 4:
		return fmt.Errorf("%w: reproduction verification method policy weakened or dropped", ErrReviewPolicyWeakened)
	case 5:
		return fmt.Errorf("%w: aggregation verification method policy weakened or dropped", ErrReviewPolicyWeakened)
	case 6:
		return fmt.Errorf("%w: counterexample verification method policy weakened or dropped", ErrReviewPolicyWeakened)
	}
	return nil
}

func validateWitnessChanges(state GraphState, actor ActorContext, before, after VerificationPolicy, taskName string) error {
	if slices.Equal(sortedUnique(before.RequiredWitnesses), sortedUnique(after.RequiredWitnesses)) {
		return nil
	}
	mem := state.Members[actor.MemberName]
	memberCanAssign := mem != nil && mem.CanAssignWitnesses
	canAssign, err := revw5.TryCanModifyWitnesses(actor.Role == contract.RoleCoordinator, actor.CanAssignWitnesses, memberCanAssign)
	if err != nil {
		return fmt.Errorf("%w: witness modification check failed: %v", ErrWitnessIndependenceViolation, err)
	}
	if !canAssign {
		return fmt.Errorf("%w: actor %q lacks coordinator or can_assign_witnesses permit to modify witnesses on %q",
			ErrWitnessIndependenceViolation, actor.MemberName, taskName)
	}
	return nil
}

func validateWitnessIndependence(state GraphState, taskName string, policy VerificationPolicy, authorMember, assignedMember string) error {
	for _, w := range policy.RequiredWitnesses {
		wn := strings.TrimSpace(w)
		mem := state.Members[wn]
		win := revw5.WitnessIndepIn{
			WitnessEmpty:    wn == "",
			MatchesAuthor:   authorMember != "" && wn == authorMember,
			MatchesAssigned: assignedMember != "" && wn == assignedMember,
			IsCoordName:     wn == string(contract.RoleCoordinator),
			Depth:           int64(state.Depth),
			HasMember:       mem != nil,
		}
		if mem != nil {
			win.MemberIsCoord = mem.Role == contract.RoleCoordinator
			win.MemberIsAttenuatedOrPlanner = mem.IsAttenuatedOrPlanner()
			win.MemberIsExec = mem.Role == contract.RoleExec
		}
		code, err := revw5.TryCheckWitnessIndependenceEntry(win)
		if err != nil {
			return fmt.Errorf("%w: witness independence check failed: %v", ErrWitnessIndependenceViolation, err)
		}
		switch code {
		case 1:
			return fmt.Errorf("%w: empty witness name on task %q", ErrWitnessIndependenceViolation, taskName)
		case 2:
			return fmt.Errorf("%w: author %q cannot witness own task %q", ErrWitnessIndependenceViolation, wn, taskName)
		case 3:
			return fmt.Errorf("%w: implementer/owner %q cannot witness task %q", ErrWitnessIndependenceViolation, wn, taskName)
		case 4:
			return fmt.Errorf("%w: coordinator cannot witness child swarm task %q (depth=%d)",
				ErrWitnessIndependenceViolation, taskName, state.Depth)
		case 5:
			return fmt.Errorf("%w: coordinator member %q cannot witness child swarm task %q (depth=%d)",
				ErrWitnessIndependenceViolation, wn, taskName, state.Depth)
		case 6:
			return fmt.Errorf("%w: %s %q cannot witness task %q", ErrWitnessIndependenceViolation, mem.SubRole, wn, taskName)
		case 7:
			return fmt.Errorf("%w: exec member %q cannot witness task %q", ErrWitnessIndependenceViolation, wn, taskName)
		}
	}
	return nil
}

func strongestVerificationPolicy(sources []*TaskNode) VerificationPolicy {
	witnesses := make([]string, 0)
	for _, src := range sources {
		for _, w := range src.Verification.RequiredWitnesses {
			if !slices.Contains(witnesses, w) {
				witnesses = append(witnesses, w)
			}
		}
	}
	if len(sources) <= 128 {
		items := make([]revw5.VerifSourceIn, len(sources))
		for i, src := range sources {
			vp := src.Verification
			dis, disNE := encodeDissentForW5(vp.DissentPolicy)
			items[i] = revw5.VerifSourceIn{
				MinWitness:      int64(vp.MinWitnessCount),
				ReqLen:          int64(len(vp.RequiredWitnesses)),
				Dissent:         dis,
				DissentNonEmpty: disNE,
				ReqRepro:        vp.RequireReproduction,
				HasReproHash:    vp.ReproductionMethodHash != "",
				ReqAgg:          vp.RequireAggregation,
				HasAggHash:      vp.AggregationMethodHash != "",
				ReqCounter:      vp.RequireCounterexample,
				HasCounterHash:  vp.CounterexampleMethodHash != "",
			}
		}
		res, err := revw5.TryStrongestVerificationPolicy(items)
		if err == nil {
			out := VerificationPolicy{
				MinWitnessCount:       int(res.MinWitness),
				RequiredWitnesses:     witnesses,
				RequireReproduction:   res.ReqRepro,
				RequireAggregation:    res.ReqAgg,
				RequireCounterexample: res.ReqCounter,
			}
			if res.DissentFromIdx >= 0 && int(res.DissentFromIdx) < len(sources) {
				out.DissentPolicy = sources[res.DissentFromIdx].Verification.EffectiveDissentPolicy()
			} else if res.Dissent != "" {
				out.DissentPolicy = DissentPolicy(res.Dissent)
			}
			if res.ReproHashIdx >= 0 && int(res.ReproHashIdx) < len(sources) {
				out.ReproductionMethodHash = sources[res.ReproHashIdx].Verification.ReproductionMethodHash
			}
			if res.AggHashIdx >= 0 && int(res.AggHashIdx) < len(sources) {
				out.AggregationMethodHash = sources[res.AggHashIdx].Verification.AggregationMethodHash
			}
			if res.CounterHashIdx >= 0 && int(res.CounterHashIdx) < len(sources) {
				out.CounterexampleMethodHash = sources[res.CounterHashIdx].Verification.CounterexampleMethodHash
			}
			return out
		}
	}
	var out VerificationPolicy
	for _, src := range sources {
		vp := src.Verification
		if vp.EffectiveMinWitnessCount() > out.MinWitnessCount {
			out.MinWitnessCount = vp.EffectiveMinWitnessCount()
		}
		if vp.EffectiveDissentPolicy().strength() > out.EffectiveDissentPolicy().strength() {
			out.DissentPolicy = vp.EffectiveDissentPolicy()
		}
		if vp.RequireReproduction {
			out.RequireReproduction = true
			if vp.ReproductionMethodHash != "" && out.ReproductionMethodHash == "" {
				out.ReproductionMethodHash = vp.ReproductionMethodHash
			}
		}
		if vp.RequireAggregation {
			out.RequireAggregation = true
			if vp.AggregationMethodHash != "" && out.AggregationMethodHash == "" {
				out.AggregationMethodHash = vp.AggregationMethodHash
			}
		}
		if vp.RequireCounterexample {
			out.RequireCounterexample = true
			if vp.CounterexampleMethodHash != "" && out.CounterexampleMethodHash == "" {
				out.CounterexampleMethodHash = vp.CounterexampleMethodHash
			}
		}
	}
	out.RequiredWitnesses = witnesses
	return out
}

func findDownstreamTasksRewired(state GraphState, replaced map[string]bool, replacementOutputs []string) ([]string, error) {
	affected := make(map[string]bool)
	for _, name := range state.OrderedTaskNames() {
		if replaced[name] {
			continue
		}
		t := state.Tasks[name]
		if t == nil || t.Status.IsTerminal() {
			continue
		}
		dependsOnReplaced := false
		for _, dep := range t.Deps {
			if replaced[dep.TaskName] {
				dependsOnReplaced = true
				slot := dep.EffectiveSlot()
				if !slices.Contains(replacementOutputs, slot) {
					return nil, fmt.Errorf("%w: downstream task %q requires slot %q not produced by replacement outputs %v",
						ErrInvalidProposal, t.Name, slot, replacementOutputs)
				}
			}
		}
		if dependsOnReplaced {
			if err := validateTaskEditable(t, "downstream rewired task"); err != nil {
				return nil, err
			}
			affected[t.Name] = true
		}
	}
	if len(affected) == 0 {
		return nil, nil
	}
	// Expand across the full non-terminal transitive downstream closure
	// (matching rewireAndCollectDownstreamMap) so active leases or in-flight
	// operations on transitively re-anchored tasks fail fast at validation time.
	changed := true
	for changed {
		changed = false
		for _, name := range state.OrderedTaskNames() {
			if affected[name] || replaced[name] {
				continue
			}
			t := state.Tasks[name]
			if t == nil || t.Status.IsTerminal() {
				continue
			}
			for _, dep := range t.Deps {
				if affected[dep.TaskName] {
					if err := validateTaskEditable(t, "downstream rewired task"); err != nil {
						return nil, err
					}
					affected[name] = true
					changed = true
					break
				}
			}
		}
	}
	rewired := make([]string, 0, len(affected))
	for _, name := range state.OrderedTaskNames() {
		if affected[name] {
			rewired = append(rewired, name)
		}
	}
	return rewired, nil
}

func checkTransitiveDownstreamEditable(state GraphState, replaced map[string]bool) error {
	affected := make(map[string]bool)
	for _, name := range state.OrderedTaskNames() {
		if replaced[name] {
			continue
		}
		t := state.Tasks[name]
		if t == nil || t.Status.IsTerminal() {
			continue
		}
		for _, dep := range t.Deps {
			if replaced[dep.TaskName] {
				if err := validateTaskEditable(t, "downstream rewired task"); err != nil {
					return err
				}
				affected[name] = true
				break
			}
		}
	}
	changed := true
	for changed {
		changed = false
		for _, name := range state.OrderedTaskNames() {
			if affected[name] || replaced[name] {
				continue
			}
			t := state.Tasks[name]
			if t == nil || t.Status.IsTerminal() {
				continue
			}
			for _, dep := range t.Deps {
				if affected[dep.TaskName] {
					if err := validateTaskEditable(t, "downstream rewired task"); err != nil {
						return err
					}
					affected[name] = true
					changed = true
					break
				}
			}
		}
	}
	return nil
}

func checkSplitCyclesProjected(state GraphState, p SplitJoinProposal, rewired []string) error {
	parent := state.Tasks[p.ParentTaskName]
	adj := make(map[string][]string, len(state.Tasks)+len(p.Children)+1)
	rewiredSet := make(map[string]bool, len(rewired))
	for _, rw := range rewired {
		rewiredSet[rw] = true
	}

	childSet := make(map[string]bool, len(p.Children))
	for _, c := range p.Children {
		childSet[c.Name] = true
	}

	for name, t := range state.Tasks {
		if name == p.ParentTaskName || t == nil || t.Status.IsTerminal() {
			continue
		}
		deps := make([]string, 0, len(t.Deps))
		for _, d := range t.Deps {
			target := d.TaskName
			if target == p.ParentTaskName && rewiredSet[name] {
				target = p.Join.Name
			}
			if !slices.Contains(deps, target) {
				deps = append(deps, target)
			}
		}
		adj[name] = deps
	}

	parentDepNames := make([]string, 0, len(parent.Deps))
	for _, d := range parent.Deps {
		parentDepNames = append(parentDepNames, d.TaskName)
	}
	for _, c := range p.Children {
		deps := slices.Clone(parentDepNames)
		for _, ed := range c.ExtraDeps {
			if ed.TaskName == p.ParentTaskName {
				return fmt.Errorf("%w: child %q cannot depend on superseded parent %q", ErrGraphCycle, c.Name, p.ParentTaskName)
			}
			if _, ok := state.Tasks[ed.TaskName]; !ok && !childSet[ed.TaskName] {
				return fmt.Errorf("%w: child %q extra_dep references unknown task %q", ErrInvalidProposal, c.Name, ed.TaskName)
			}
			if !slices.Contains(deps, ed.TaskName) {
				deps = append(deps, ed.TaskName)
			}
		}
		adj[c.Name] = deps
	}

	joinDeps := make([]string, 0, len(p.Children))
	for _, c := range p.Children {
		joinDeps = append(joinDeps, c.Name)
	}
	adj[p.Join.Name] = joinDeps

	return detectGraphCycle(adj)
}

func checkMergeCycleProjected(state GraphState, sourceNames []string, mergedName string, explicitMergedDeps []TaskEdge) error {
	sourceSet := make(map[string]bool, len(sourceNames))
	for _, s := range sourceNames {
		sourceSet[s] = true
	}
	adj := make(map[string][]string, len(state.Tasks)+1)
	for name, t := range state.Tasks {
		if sourceSet[name] || t == nil || t.Status.IsTerminal() {
			continue
		}
		deps := make([]string, 0, len(t.Deps))
		for _, d := range t.Deps {
			target := d.TaskName
			if sourceSet[target] {
				target = mergedName
			}
			if !slices.Contains(deps, target) {
				deps = append(deps, target)
			}
		}
		adj[name] = deps
	}
	var mergedDeps []string
	if explicitMergedDeps != nil {
		for _, d := range explicitMergedDeps {
			if !slices.Contains(mergedDeps, d.TaskName) {
				mergedDeps = append(mergedDeps, d.TaskName)
			}
		}
	} else {
		for _, s := range sourceNames {
			if src := state.Tasks[s]; src != nil {
				for _, d := range src.Deps {
					if !sourceSet[d.TaskName] && !slices.Contains(mergedDeps, d.TaskName) {
						mergedDeps = append(mergedDeps, d.TaskName)
					}
				}
			}
		}
	}
	adj[mergedName] = mergedDeps
	return detectGraphCycle(adj)
}

func detectGraphCycle(adj map[string][]string) error {
	names := make([]string, 0, len(adj))
	for n := range adj {
		names = append(names, n)
	}
	slices.Sort(names)

	if len(names) <= 64 {
		idxByName := make(map[string]int64, len(names))
		for i, n := range names {
			idxByName[n] = int64(i)
		}
		totalEdges := 0
		for _, n := range names {
			for _, dep := range adj[n] {
				if _, ok := idxByName[dep]; ok {
					totalEdges++
				}
			}
		}
		if totalEdges <= 256 {
			rowStart := make([]int64, len(names)+1)
			edgeTo := make([]int64, 0, totalEdges)
			for i, n := range names {
				rowStart[i] = int64(len(edgeTo))
				for _, dep := range adj[n] {
					if idx, ok := idxByName[dep]; ok {
						edgeTo = append(edgeTo, idx)
					}
				}
			}
			rowStart[len(names)] = int64(len(edgeTo))
			out, err := revw5.TryDetectGraphCycle(int64(len(names)), rowStart, edgeTo)
			if err != nil {
				return fmt.Errorf("%w: cycle check failed: %v", ErrGraphCycle, err)
			}
			if out.HasCycle && out.CycleNode >= 0 && int(out.CycleNode) < len(names) {
				return fmt.Errorf("%w: cycle detected involving task %q", ErrGraphCycle, names[out.CycleNode])
			}
			return nil
		}
	}

	const (
		unvisited = 0
		visiting  = 1
		visited   = 2
	)
	color := make(map[string]int, len(adj))
	var dfs func(u string) error
	dfs = func(u string) error {
		switch color[u] {
		case visiting:
			return fmt.Errorf("%w: cycle detected involving task %q", ErrGraphCycle, u)
		case visited:
			return nil
		}
		color[u] = visiting
		for _, dep := range adj[u] {
			if _, ok := adj[dep]; !ok {
				continue
			}
			if err := dfs(dep); err != nil {
				return err
			}
		}
		color[u] = visited
		return nil
	}
	for _, n := range names {
		if err := dfs(n); err != nil {
			return err
		}
	}
	return nil
}

func validateSplitCostBenefit(parentUnits, maxChildUnits uint64, cb SplitCostBenefit, defaultMinSpeedup float64) error {
	out, err := revw5.TryValidateSplitCostBenefit(revw5.SplitCostBenefitCheckIn{
		ParentUnits:         parentUnits,
		CbParentUnits:       cb.ParentEstimatedUnits,
		MaxChildUnits:       maxChildUnits,
		JoinOverhead:        cb.JoinOverheadUnits,
		CoordOverhead:       cb.CoordinationOverheadUnits,
		EstimatedSpeedup:    cb.EstimatedSpeedupFactor,
		MinSpeedupThreshold: cb.MinSpeedupThreshold,
		DefaultMinSpeedup:   defaultMinSpeedup,
	})
	if err != nil {
		return fmt.Errorf("%w: split cost-benefit check failed: %v", ErrSplitNotCostEffective, err)
	}
	switch out.Code {
	case 1:
		return fmt.Errorf("%w: join+coordination overhead (%d) >= parent cost (%d)",
			ErrSplitNotCostEffective, out.Overhead, out.EffParent)
	case 2:
		return fmt.Errorf("%w: estimated speedup %.2fx below minimum threshold %.2fx",
			ErrSplitNotCostEffective, out.Speedup, out.Threshold)
	}
	return nil
}

func validateEvidenceRefs(refs []contract.EvidenceRef) error {
	for i, ref := range refs {
		if err := ref.Validate(); err != nil {
			return fmt.Errorf("%w: evidence_refs[%d]: %v", ErrInvalidProposal, i, err)
		}
	}
	return nil
}

func snapshotTaskSet(snap contract.DecisionSnapshot) map[string]bool {
	out := make(map[string]bool)
	for _, rt := range snap.Frontier.ReadyTasks {
		out[rt.TaskName] = true
	}
	for _, bt := range snap.Frontier.BlockedTasks {
		out[bt.TaskName] = true
	}
	for _, al := range snap.Frontier.ActiveLeases {
		out[al.TaskName] = true
	}
	for _, rv := range snap.Frontier.EligibleReviews {
		out[rv.TaskName] = true
	}
	return out
}

func joinEffectiveOutputs(j ProposedJoinTask) []string {
	out := make([]string, 0, 1+len(j.AdditionalOutputs))
	primary := strings.TrimSpace(j.OutputSlot)
	if primary == "" {
		primary = "output"
	}
	out = append(out, primary)
	for _, extra := range j.AdditionalOutputs {
		if s := strings.TrimSpace(extra); s != "" && !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	return out
}

func nonEmptyTrimmed(in []string) []string {
	out := make([]string, 0, len(in))
	for _, s := range in {
		if t := strings.TrimSpace(s); t != "" {
			out = append(out, t)
		}
	}
	return out
}

func sortedUnique(in []string) []string {
	var out []string
	for _, s := range in {
		if t := strings.TrimSpace(s); t != "" && !slices.Contains(out, t) {
			out = append(out, t)
		}
	}
	slices.Sort(out)
	return out
}

// applyMergeToClone updates a temporary validation clone (never caller state)
// so later steps in a ConsolidationProposal see the merged task, rewired
// downstream edges, and deducted embedded merge budget charge.
func applyMergeToClone(snap *GraphState, mp MergeProposal) {
	sourceSet := make(map[string]bool, len(mp.SourceTaskNames))
	for _, s := range mp.SourceTaskNames {
		sourceSet[s] = true
		if t := snap.Tasks[s]; t != nil {
			t.Status = StatusSuperseded
			t.SupersededBy = []string{mp.MergedTask.Name}
			t.SupersededReason = mp.Reason
		}
	}
	outs := slices.Clone(mp.MergedTask.Outputs)
	if len(outs) == 0 {
		outs = []string{"output"}
	}
	snap.Tasks[mp.MergedTask.Name] = &TaskNode{
		Name:               mp.MergedTask.Name,
		Kind:               mp.MergedTask.Kind,
		Status:             StatusUnclaimed,
		Purpose:            mp.MergedTask.Purpose,
		Scope:              mp.MergedTask.Scope,
		AcceptanceCriteria: slices.Clone(mp.MergedTask.AcceptanceCriteria),
		RequiredChecks:     slices.Clone(mp.MergedTask.RequiredChecks),
		OwnedPaths:         slices.Clone(mp.MergedTask.OwnedPaths),
		ReadPaths:          slices.Clone(mp.MergedTask.ReadPaths),
		ReadOnly:           mp.MergedTask.ReadOnly,
		Outputs:            outs,
		Deps:               slices.Clone(mp.MergedTask.Deps),
		GateDeps:           slices.Clone(mp.MergedTask.GateDeps),
		Verification:       mp.MergedTask.Verification.Clone(),
		AssignedMember:     mp.MergedTask.AssignedMember,
		EstimatedCostUnits: mp.MergedTask.EstimatedCostUnits,
		CostTier:           mp.MergedTask.CostTier,
		ProvenanceLinks:    slices.Clone(mp.MergedTask.ProvenanceLinks),
	}
	snap.TaskOrder = append(snap.TaskOrder, mp.MergedTask.Name)

	// Rewire non-terminal downstream edges in the temporary clone so subsequent
	// merges in the same consolidation observe the updated dependency graph.
	for _, name := range snap.OrderedTaskNames() {
		if sourceSet[name] || name == mp.MergedTask.Name {
			continue
		}
		t := snap.Tasks[name]
		if t == nil || t.Status.IsTerminal() {
			continue
		}
		changed := false
		dedup := make(map[string]bool, len(t.Deps))
		newDeps := make([]TaskEdge, 0, len(t.Deps))
		for _, dep := range t.Deps {
			nextDep := dep
			if sourceSet[dep.TaskName] {
				nextDep.TaskName = mp.MergedTask.Name
				changed = true
			}
			key := nextDep.TaskName + "|" + nextDep.EffectiveSlot() + "|" + string(nextDep.EffectiveOutcome())
			if !dedup[key] {
				dedup[key] = true
				newDeps = append(newDeps, nextDep)
			}
		}
		if changed {
			t.Deps = newDeps
		}
	}
	applyBudgetCharge(&snap.Budget, mp.ProposalID, mp.BudgetDeltaUnits)
}
