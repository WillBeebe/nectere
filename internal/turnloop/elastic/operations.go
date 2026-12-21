package elastic

import (
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// PlanConsolidation validates and constructs compatible consolidation actions:
// merging compatible pending tasks (preserving checks and provenance links) and
// retiring redundant workers ONLY after their state is accounted for.
//
// Invariants enforced (Revision 5 §§1.4, 5:232):
//   - Never rewrite an active lease in place (ErrActiveLeaseRewrite).
//   - Never merge independent witness reviews or convert reviewers into implementers.
//   - Never retire independent verifiers, active-lease holders, or unaccounted workers.
//   - A swarm may consolidate without changing its target concurrency.
func (a *Arbitrator) PlanConsolidation(
	snap contract.DecisionSnapshot,
	req ConsolidationRequest,
) (ConsolidationPlan, error) {
	if err := snap.Validate(); err != nil {
		return ConsolidationPlan{}, err
	}

	activeLeaseTasks := make(map[string]struct{}, len(snap.Frontier.ActiveLeases))
	activeLeaseMembers := make(map[string]struct{}, len(snap.Frontier.ActiveLeases))
	pinnedMembers := make(map[string]struct{}, len(snap.Quota.PinnedMembers)+len(snap.Frontier.ActiveLeases))
	for _, p := range snap.Quota.PinnedMembers {
		pinnedMembers[p] = struct{}{}
	}
	for _, al := range snap.Frontier.ActiveLeases {
		activeLeaseTasks[al.TaskName] = struct{}{}
		activeLeaseMembers[al.MemberName] = struct{}{}
		if al.ModelPinned {
			pinnedMembers[al.MemberName] = struct{}{}
		}
	}

	witnessTasks := make(map[string]struct{}, len(req.WitnessTaskNames)+len(snap.Frontier.EligibleReviews))
	for _, wt := range req.WitnessTaskNames {
		if t := strings.TrimSpace(wt); t != "" {
			witnessTasks[t] = struct{}{}
		}
	}
	for _, rev := range snap.Frontier.EligibleReviews {
		if rev.TaskName != "" {
			witnessTasks[rev.TaskName] = struct{}{}
		}
		if rev.ReviewID != "" {
			witnessTasks[rev.ReviewID] = struct{}{}
		}
	}

	snapTok := sanitizeActionToken(snap.SnapshotID)
	precond := contract.ActionPreconditions{
		ExpectedPlanHead:     snap.PlanHead,
		ExpectedWorkforceRev: snap.WorkforceRev,
		ExpectedDemandRev:    snap.DemandRev,
	}

	var actions []contract.Action
	var mergedTasks []string
	seenMergeTargets := make(map[string]struct{}, len(req.Merges))

	for i, m := range req.Merges {
		if err := m.Validate(); err != nil {
			return ConsolidationPlan{}, err
		}
		if _, dup := seenMergeTargets[m.MergedTaskName]; dup {
			return ConsolidationPlan{}, fmt.Errorf("%w: duplicate merged_task_name %q", contract.ErrInvalidDecision, m.MergedTaskName)
		}
		seenMergeTargets[m.MergedTaskName] = struct{}{}

		for _, src := range m.SourceTaskNames {
			if _, active := activeLeaseTasks[src]; active {
				return ConsolidationPlan{}, fmt.Errorf("%w: cannot merge actively leased task %q", contract.ErrActiveLeaseRewrite, src)
			}
			if _, witness := witnessTasks[src]; witness {
				return ConsolidationPlan{}, fmt.Errorf("%w: cannot merge independent witness task %q", contract.ErrAuthorityDenied, src)
			}
		}

		mergeCopy := m
		mergeCopy.SourceTaskNames = slices.Clone(m.SourceTaskNames)
		mode, err := contract.CheckActionAuthority(contract.ActionMergeTasks, contract.RoleCoordinator, true, true, false)
		if err != nil {
			return ConsolidationPlan{}, err
		}
		actions = append(actions, contract.Action{
			ActionID:      fmt.Sprintf("elastic-merge-%d-%s", i+1, snapTok),
			Kind:          contract.ActionMergeTasks,
			Dimension:     contract.DimGraph,
			Subject:       contract.ActionSubject{TaskName: m.MergedTaskName},
			AuthorityMode: mode,
			Preconditions: precond,
			Reason:        contract.ReasonOK,
			Params: contract.ActionParams{
				Merge: &mergeCopy,
			},
		})
		mergedTasks = append(mergedTasks, m.MergedTaskName)
	}

	var retired []string
	var skipped []string
	seenMembers := make(map[string]struct{}, len(req.RetireCandidates))

	for _, cand := range req.RetireCandidates {
		name := strings.TrimSpace(cand.Name)
		if name == "" {
			continue
		}
		if _, dup := seenMembers[name]; dup {
			continue
		}
		seenMembers[name] = struct{}{}

		// Never retire independent verifiers, coordinators, active-lease holders,
		// running/starting/draining members, or members with unaccounted state.
		if cand.Role == contract.RoleVerifier || cand.Role == contract.RoleCoordinator {
			skipped = append(skipped, name)
			continue
		}
		if _, active := activeLeaseMembers[name]; active {
			skipped = append(skipped, name)
			continue
		}
		if cand.State != MemberStateIdle && cand.State != MemberStateParked {
			skipped = append(skipped, name)
			continue
		}
		if !cand.StateAccounted {
			skipped = append(skipped, name)
			continue
		}
		if cand.IsStrictlyPinned(pinnedMembers) {
			skipped = append(skipped, name)
			continue
		}

		mode, err := contract.CheckActionAuthority(contract.ActionRetireMember, contract.RoleCoordinator, true, true, false)
		if err != nil {
			return ConsolidationPlan{}, err
		}
		actions = append(actions, contract.Action{
			ActionID:      fmt.Sprintf("elastic-retire-%s-%s", sanitizeActionToken(name), snapTok),
			Kind:          contract.ActionRetireMember,
			Dimension:     contract.DimWorkforce,
			Subject:       contract.ActionSubject{MemberName: name},
			AuthorityMode: mode,
			Preconditions: contract.ActionPreconditions{
				ExpectedWorkforceRev: snap.WorkforceRev,
				ExpectedDemandRev:    snap.DemandRev,
			},
			Reason: contract.ReasonOK,
		})
		retired = append(retired, name)
	}

	pending := max(snap.Workforce.Starting, snap.Frontier.PendingLaunches)
	occupied := snap.Workforce.Active + pending
	baseTarget := max(snap.Workforce.Desired, occupied)
	targetActive := baseTarget
	if !req.KeepTargetActive && len(retired) > 0 {
		targetActive = max(0, baseTarget-len(retired))
	}

	if len(mergedTasks) > 0 || len(retired) > 0 {
		mode, err := contract.CheckActionAuthority(contract.ActionConsolidate, contract.RoleCoordinator, true, true, false)
		if err != nil {
			return ConsolidationPlan{}, err
		}
		actions = append(actions, contract.Action{
			ActionID:      "elastic-consolidate-" + snapTok,
			Kind:          contract.ActionConsolidate,
			Dimension:     contract.DimCompletion,
			Subject:       contract.ActionSubject{GroupID: GroupWorkersMain},
			AuthorityMode: mode,
			Preconditions: precond,
			Reason:        contract.ReasonOK,
			Params: contract.ActionParams{
				TargetSlots:     targetActive,
				AssignTaskNames: mergedTasks,
			},
		})
	}

	sorted, err := contract.SortActionsForExecution(actions)
	if err != nil {
		return ConsolidationPlan{}, err
	}
	slices.Sort(retired)
	slices.Sort(skipped)

	explanation := fmt.Sprintf("consolidated %d merged task groups and retired %d accounted redundant workers (target_active=%d)",
		len(mergedTasks), len(retired), targetActive)
	if len(mergedTasks) == 0 && len(retired) == 0 {
		explanation = fmt.Sprintf("no eligible consolidation actions (%d candidates skipped for safety)", len(skipped))
	}
	return ConsolidationPlan{
		TargetActive:    targetActive,
		MergedTaskNames: mergedTasks,
		RetiredMembers:  retired,
		SkippedMembers:  skipped,
		Actions:         sorted,
		Explanation:     explanation,
	}, nil
}

// PlanSpeculation enforces Revision 5 §1.4 bounded speculation guardrails using
// contract.SpeculationSpec.Validate() and the compiled Fari 2 decision
// speculation_admissible:
//   - Requires explicit positive budget, distinct hypothesis, evidence target,
//     stop rule, safe cancellation, and zero duplicate external effects.
//   - Forbidden on unknown dispositions or degraded fallback mode.
//   - When WinnerBranchID is set, preserves winner evidence and drains all
//     losing branches cleanly.
func (a *Arbitrator) PlanSpeculation(
	snap contract.DecisionSnapshot,
	req SpeculationRequest,
) (SpeculationPlan, error) {
	if err := snap.Validate(); err != nil {
		return SpeculationPlan{}, err
	}

	hasWinner := strings.TrimSpace(req.WinnerBranchID) != ""
	specErr := req.Spec.Validate()
	specValid := specErr == nil && len(req.Branches) >= 2

	withinBudget := snap.Quota.BudgetRemainingPct > 0 &&
		req.EstimatedCostUnits > 0 &&
		req.EstimatedCostUnits <= req.Spec.BudgetLimitUnits

	// Check joint fit of candidate branches in pool.Free without withholding.
	var totalVec contract.ResourceVector
	fitsPool := len(req.Branches) > 0 && !snap.Pool.Cordoned && !snap.Pool.Pressure.PauseStarts
	limitingDim := ""
	if fitsPool {
		for _, b := range req.Branches {
			if b.Active {
				continue
			}
			var addErr error
			totalVec, addErr = totalVec.Add(b.Vector)
			if addErr != nil {
				fitsPool = false
				limitingDim = "capacity"
				break
			}
		}
		if fitsPool {
			fitsPool, limitingDim = totalVec.FitsIn(snap.Pool.Free)
		}
	}

	fariRes, err := ElasticPolicySpeculationAdmissible(ElasticPolicySpeculationAdmissibleInput{
		SpecValid:             specValid,
		HasUnknownDisposition: req.HasUnknownDisposition,
		FallbackMode:          req.FallbackMode,
		WithinBudget:          withinBudget,
		FitsPool:              fitsPool,
		HasWinner:             hasWinner,
	})
	if err != nil {
		return SpeculationPlan{}, fmt.Errorf("%w: speculation fari evaluation failed: %v", contract.ErrInvalidDecision, err)
	}

	snapTok := sanitizeActionToken(snap.SnapshotID)
	groupID := strings.TrimSpace(req.Spec.GroupID)
	if groupID == "" {
		groupID = "speculation-group"
	}

	if fariRes.Ruling != "grant" {
		reason := contract.ReasonNoChange
		switch {
		case !specValid:
			if specErr != nil {
				return SpeculationPlan{
					Ruling:      "deny",
					Reason:      contract.ReasonAuthorityExceeded,
					Explanation: fariRes.Reason,
				}, specErr
			}
			return SpeculationPlan{
				Ruling:      "deny",
				Reason:      contract.ReasonNoChange,
				Explanation: "speculation requires at least 2 distinct branches",
			}, fmt.Errorf("%w: speculation requires >= 2 branches", contract.ErrInvalidDecision)
		case req.HasUnknownDisposition:
			reason = contract.ReasonMissingEvidence
		case req.FallbackMode:
			reason = contract.ReasonFallbackDeterministic
		case !withinBudget:
			reason = contract.ReasonBudgetExhausted
		case !fitsPool:
			if snap.Pool.Cordoned {
				reason = contract.ReasonPoolCordoned
			} else {
				reason = reasonForLimitingDimension(limitingDim)
			}
		}
		return SpeculationPlan{
			Ruling:      "deny",
			Reason:      reason,
			Explanation: fariRes.Reason,
		}, nil
	}

	switch fariRes.Value {
	case "drain_losers":
		foundWinner := false
		var losers []string
		for _, b := range req.Branches {
			if b.BranchID == req.WinnerBranchID {
				foundWinner = true
			} else {
				losers = append(losers, b.BranchID)
			}
		}
		if !foundWinner {
			return SpeculationPlan{}, fmt.Errorf("%w: winner branch %q not found in speculation group %q", contract.ErrInvalidDecision, req.WinnerBranchID, groupID)
		}
		slices.Sort(losers)
		mode, authErr := contract.CheckActionAuthority(contract.ActionContract, contract.RoleCoordinator, true, true, false)
		if authErr != nil {
			return SpeculationPlan{}, authErr
		}
		actions := []contract.Action{
			{
				ActionID:      "elastic-spec-drain-" + sanitizeActionToken(groupID) + "-" + snapTok,
				Kind:          contract.ActionContract,
				Dimension:     contract.DimCompletion,
				Subject:       contract.ActionSubject{GroupID: groupID},
				AuthorityMode: mode,
				Preconditions: contract.ActionPreconditions{
					ExpectedWorkforceRev: snap.WorkforceRev,
					ExpectedDemandRev:    snap.DemandRev,
				},
				Reason: contract.ReasonOK,
				Params: contract.ActionParams{
					TargetSlots: 1,
					DeltaSlots:  -len(losers),
				},
			},
		}
		return SpeculationPlan{
			Ruling:                   "drain_losers",
			DrainBranches:            losers,
			PreserveEvidenceBranchID: req.WinnerBranchID,
			Actions:                  actions,
			Reason:                   contract.ReasonOK,
			Explanation:              fmt.Sprintf("winner branch %s preserved; draining %d losing speculative branches", req.WinnerBranchID, len(losers)),
		}, nil

	case "allow":
		admitted := make([]string, 0, len(req.Branches))
		taskNames := make([]string, 0, len(req.Branches))
		for _, b := range req.Branches {
			if b.Active {
				continue
			}
			admitted = append(admitted, b.BranchID)
			if b.TaskName != "" {
				taskNames = append(taskNames, b.TaskName)
			}
		}
		slices.Sort(admitted)
		slices.Sort(taskNames)
		specCopy := req.Spec
		mode, authErr := contract.CheckActionAuthority(contract.ActionExpand, contract.RoleCoordinator, true, true, false)
		if authErr != nil {
			return SpeculationPlan{}, authErr
		}
		actions := []contract.Action{
			{
				ActionID:      "elastic-spec-expand-" + sanitizeActionToken(groupID) + "-" + snapTok,
				Kind:          contract.ActionExpand,
				Dimension:     contract.DimWorkforce,
				Subject:       contract.ActionSubject{GroupID: groupID},
				AuthorityMode: mode,
				Preconditions: contract.ActionPreconditions{
					ExpectedWorkforceRev: snap.WorkforceRev,
					ExpectedDemandRev:    snap.DemandRev,
					ExpectedPoolRev:      snap.PoolRev,
				},
				Reason: contract.ReasonOK,
				Params: contract.ActionParams{
					TargetSlots:     len(admitted),
					DeltaSlots:      len(admitted),
					SpawnBatchCount: len(admitted),
					AssignTaskNames: taskNames,
					Speculation:     &specCopy,
				},
			},
		}
		return SpeculationPlan{
			Ruling:           "allow",
			AdmittedBranches: admitted,
			Actions:          actions,
			Reason:           contract.ReasonOK,
			Explanation:      fmt.Sprintf("admitted %d bounded speculative branches within budget %d", len(admitted), req.Spec.BudgetLimitUnits),
		}, nil
	}
	return SpeculationPlan{}, fmt.Errorf("%w: unexpected speculation ruling %q", contract.ErrInvalidDecision, fariRes.Value)
}
