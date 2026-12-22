package collective

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func (d *DeliberativeEvaluator) applyEligibilityChallenge(
	snap contract.DecisionSnapshot,
	proposed contract.DecisionBatch,
	wakeTaskNames []string,
	eligs []contract.CandidateEligibility,
) (contract.DecisionBatch, bool, bool, bool) {
	if len(eligs) == 0 {
		return proposed, false, false, true
	}

	byTask := make(map[string]contract.CandidateEligibility, len(eligs))
	for _, ce := range eligs {
		byTask[ce.TaskName] = ce
	}

	// Preserve deterministic task order from wakeTaskNames, then any additional probed tasks.
	orderedTasks := make([]string, 0, max(len(wakeTaskNames), len(eligs)))
	seenTasks := make(map[string]struct{}, len(eligs))
	for _, tn := range wakeTaskNames {
		if _, ok := byTask[tn]; ok {
			if _, dup := seenTasks[tn]; !dup {
				seenTasks[tn] = struct{}{}
				orderedTasks = append(orderedTasks, tn)
			}
		}
	}
	extraNames := make([]string, 0)
	for tn := range byTask {
		if _, dup := seenTasks[tn]; !dup {
			extraNames = append(extraNames, tn)
		}
	}
	slices.Sort(extraNames)
	orderedTasks = append(orderedTasks, extraNames...)

	if len(orderedTasks) == 0 {
		return proposed, false, false, true
	}

	eligibleTasks := make([]string, 0, len(orderedTasks))
	eligibleWorkerSet := make(map[string]struct{})
	raceWonTasks := make(map[string]struct{})
	spawnableMismatchTasks := make([]string, 0)
	hardBlockedTasks := make(map[string]contract.EligibilityRejectionReason)
	var firstHardBlockReason contract.EligibilityRejectionReason
	var firstMismatchReason contract.EligibilityRejectionReason

	for _, tn := range orderedTasks {
		ce := byTask[tn]
		if ce.RaceWonElsewhere {
			raceWonTasks[tn] = struct{}{}
			continue
		}
		if ce.HasEligibleWorker() {
			eligibleTasks = append(eligibleTasks, tn)
			for _, w := range ce.EligibleWorkers {
				eligibleWorkerSet[w] = struct{}{}
			}
			continue
		}
		reason := classifyTaskRejection(ce.RejectedPairs)
		if isHardTaskRejection(reason) {
			hardBlockedTasks[tn] = reason
			if firstHardBlockReason == "" {
				firstHardBlockReason = reason
			}
		} else {
			spawnableMismatchTasks = append(spawnableMismatchTasks, tn)
			if firstMismatchReason == "" {
				firstMismatchReason = reason
			}
		}
	}

	allRaceWon := len(raceWonTasks) == len(orderedTasks)
	if !allRaceWon && len(raceWonTasks) == 0 && len(spawnableMismatchTasks) == 0 && len(hardBlockedTasks) == 0 {
		// Every probed task has at least one compatible eligible worker: Pass 1 confirmed.
		return proposed, false, false, true
	}

	challenged := cloneBatch(proposed)
	pack := PackFrontier(snap)
	pending := max(snap.Workforce.Starting, snap.Frontier.PendingLaunches)
	occupied := snap.Workforce.Active + pending

	droppedWakeIDs := make(map[string]struct{})
	updatedActions := make([]contract.Action, 0, len(challenged.Actions))
	eligibleSet := make(map[string]struct{}, len(eligibleTasks))
	for _, tn := range eligibleTasks {
		eligibleSet[tn] = struct{}{}
	}

	hasExistingExpand := false
	for _, a := range challenged.Actions {
		if a.Kind == contract.ActionExpand && a.Subject.GroupID != "reviewers-main" {
			hasExistingExpand = true
			break
		}
	}

	eligibleWakeCap := min(len(eligibleTasks), len(eligibleWorkerSet))
	newWakeCount := 0
	newSpawnCount := 0
	reviewStarts := 0

	for _, a := range challenged.Actions {
		switch {
		case isWorkerWakeOrAssignAction(a):
			if eligibleWakeCap == 0 {
				droppedWakeIDs[a.ActionID] = struct{}{}
				continue
			}
			narrowed := a
			if len(a.Params.AssignTaskNames) > 0 {
				kept := filterTasksInSet(a.Params.AssignTaskNames, eligibleSet)
				if len(kept) == 0 {
					droppedWakeIDs[a.ActionID] = struct{}{}
					continue
				}
				if len(kept) > eligibleWakeCap {
					kept = kept[:eligibleWakeCap]
				}
				narrowed.Params.AssignTaskNames = kept
				narrowed.Params.ReuseIdleCount = len(kept)
			} else if a.Subject.TaskName != "" {
				if _, ok := eligibleSet[a.Subject.TaskName]; !ok {
					droppedWakeIDs[a.ActionID] = struct{}{}
					continue
				}
				narrowed.Params.ReuseIdleCount = 1
			} else {
				narrowed.Params.AssignTaskNames = slices.Clone(eligibleTasks[:eligibleWakeCap])
				narrowed.Params.ReuseIdleCount = eligibleWakeCap
			}
			newWakeCount += narrowed.Params.ReuseIdleCount
			updatedActions = append(updatedActions, narrowed)

		case a.Kind == contract.ActionExpand && a.Subject.GroupID != "reviewers-main":
			// Remove race-won and hard-blocked tasks from expand; shift
			// worker-compatibility mismatches from ReuseIdleCount -> SpawnBatchCount
			// without exceeding Pass 1's physical resource fit or EffectiveOpenings.
			exp := a
			var keptTasks []string
			if len(a.Params.AssignTaskNames) > 0 {
				for _, tn := range a.Params.AssignTaskNames {
					if _, won := raceWonTasks[tn]; won {
						continue
					}
					if _, blocked := hardBlockedTasks[tn]; blocked {
						continue
					}
					keptTasks = append(keptTasks, tn)
				}
			} else {
				keptTasks = append(keptTasks, eligibleTasks...)
				keptTasks = append(keptTasks, spawnableMismatchTasks...)
			}
			if len(keptTasks) == 0 {
				continue
			}

			// Count only kept tasks that actually have an eligible idle worker.
			keptEligible := 0
			for _, tn := range keptTasks {
				if _, ok := eligibleSet[tn]; ok {
					keptEligible++
				}
			}
			reuseCnt := min(eligibleWakeCap, keptEligible)
			spawnCnt := len(keptTasks) - reuseCnt

			// Never exceed Pass 1's physical fit ceiling, EffectiveOpenings, or pool block.
			origWorkerCap := a.Params.ReuseIdleCount + a.Params.SpawnBatchCount
			if origWorkerCap > 0 && reuseCnt+spawnCnt > origWorkerCap {
				spawnCnt = max(0, origWorkerCap-reuseCnt)
			}
			if pack.PoolBlocked || pack.EffectiveOpenings <= 0 {
				spawnCnt = 0
			} else if reuseCnt+spawnCnt > pack.EffectiveOpenings {
				spawnCnt = max(0, pack.EffectiveOpenings-reuseCnt)
			}
			if reuseCnt+spawnCnt == 0 {
				continue
			}

			if len(exp.DependsOnActions) > 0 && len(droppedWakeIDs) > 0 {
				cleanDeps := make([]string, 0, len(exp.DependsOnActions))
				for _, dep := range exp.DependsOnActions {
					if _, dropped := droppedWakeIDs[dep]; !dropped {
						cleanDeps = append(cleanDeps, dep)
					}
				}
				exp.DependsOnActions = cleanDeps
			}
			exp.Params.AssignTaskNames = keptTasks
			exp.Params.ReuseIdleCount = reuseCnt
			exp.Params.SpawnBatchCount = spawnCnt
			newSpawnCount += spawnCnt
			updatedActions = append(updatedActions, exp)

		case a.Kind == contract.ActionStartVerification:
			reviewStarts += a.Params.SpawnBatchCount + a.Params.ReuseIdleCount
			updatedActions = append(updatedActions, a)

		default:
			updatedActions = append(updatedActions, a)
		}
	}

	// Normalize ActionExpand TargetSlots/DeltaSlots and drop any stale
	// dependencies on dropped wakes.
	totalWorkerStarts := newWakeCount + newSpawnCount
	totalStarts := totalWorkerStarts + reviewStarts
	newTargetActive := occupied + totalStarts
	for i := range updatedActions {
		if updatedActions[i].Kind == contract.ActionExpand && updatedActions[i].Subject.GroupID != "reviewers-main" {
			updatedActions[i].Params.TargetSlots = newTargetActive
			updatedActions[i].Params.DeltaSlots = totalStarts
		}
		if len(updatedActions[i].DependsOnActions) > 0 && len(droppedWakeIDs) > 0 {
			cleanDeps := make([]string, 0, len(updatedActions[i].DependsOnActions))
			for _, dep := range updatedActions[i].DependsOnActions {
				if _, dropped := droppedWakeIDs[dep]; !dropped {
					cleanDeps = append(cleanDeps, dep)
				}
			}
			updatedActions[i].DependsOnActions = cleanDeps
		}
	}

	quotaConfigured := snap.QuotaRev > 0 || snap.Quota.QuotaRev > 0 ||
		snap.Quota.BudgetRemainingPct > 0 || snap.Quota.QuotaRemainingPct > 0
	withinBudget := !(quotaConfigured && (snap.Quota.BudgetRemainingPct == 0 || snap.Quota.QuotaRemainingPct == 0))

	challenged.Actions = d.base.det.finalizeActions(snap, updatedActions, withinBudget, challenged.Fallback || challenged.Dispositions.HasUnknown())
	challenged.TargetActive = occupied + totalPlannedStarts(challenged.Actions)
	if !hasExistingExpand && len(challenged.Actions) == 0 {
		challenged.TargetActive = occupied
	}

	switch {
	case allRaceWon && totalWorkerStarts == 0:
		challenged.Dispositions.Workforce = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonNoChange,
			Summary:   "eligibility challenge confirmed target task race already won elsewhere; skipped redundant wake",
		}
		if len(challenged.Actions) == 0 {
			challenged.NoChangeReason = contract.ReasonNoChange
			challenged.NoChangeExplanation = "eligibility challenge confirmed target task race already won elsewhere; skipped zero-claim wake"
		}
	case len(hardBlockedTasks) > 0 && totalWorkerStarts == 0:
		rc := mapEligibilityRejectionToReason(firstHardBlockReason)
		challenged.Dispositions.Workforce = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionBlocked,
			Reason:    rc,
			Summary:   fmt.Sprintf("eligibility challenge blocked wake: %s (%d task(s) waiting for release)", firstHardBlockReason, len(hardBlockedTasks)),
		}
		if len(challenged.Actions) == 0 {
			challenged.NoChangeReason = rc
			challenged.NoChangeExplanation = fmt.Sprintf("eligibility challenge avoided zero-claim wake: %s; waiting for release", firstHardBlockReason)
		}
	case totalWorkerStarts == 0 && len(spawnableMismatchTasks) > 0:
		rc := mapEligibilityRejectionToReason(firstMismatchReason)
		challenged.Dispositions.Workforce = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionBlocked,
			Reason:    rc,
			Summary:   fmt.Sprintf("eligibility challenge avoided zero-claim wake: %s with no permitted expansion", firstMismatchReason),
		}
		if len(challenged.Actions) == 0 {
			challenged.NoChangeReason = rc
			challenged.NoChangeExplanation = fmt.Sprintf("eligibility challenge avoided zero-claim wake: %s; awaiting compatible worker release", firstMismatchReason)
		}
	case newSpawnCount > 0 && newWakeCount == 0 && len(spawnableMismatchTasks) > 0:
		challenged.Dispositions.Workforce = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   fmt.Sprintf("eligibility challenge shifted %d incompatible wake slot(s) (%s) to permitted spawn", newSpawnCount, firstMismatchReason),
		}
	case len(eligibleTasks) < len(orderedTasks) && newWakeCount > 0:
		challenged.Dispositions.Workforce = contract.DimensionDisposition{
			Dimension: contract.DimWorkforce,
			Status:    contract.DispositionAct,
			Reason:    contract.ReasonOK,
			Summary:   fmt.Sprintf("eligibility challenge narrowed wake to %d eligible task(s) and planned %d compatible spawn(s)", newWakeCount, newSpawnCount),
		}
	}

	if len(challenged.Actions) == 0 && (challenged.NoChangeReason == "" || challenged.NoChangeExplanation == "") {
		challenged.NoChangeReason, challenged.NoChangeExplanation = buildNoChangeExplanation(snap, pack, challenged.Dispositions)
	}
	if expl := buildUnusedSlotsExplanation(snap, pack, totalPlannedStarts(challenged.Actions)); expl != "" {
		challenged.UnusedSlotsExplanation = expl
	}

	if err := d.validateChallengeCandidate(snap, proposed, challenged); err != nil {
		return proposed, allRaceWon, false, false
	}
	return challenged, allRaceWon, true, true
}

func (d *DeliberativeEvaluator) refineBatchForBlockerOverlay(
	snap contract.DecisionSnapshot,
	idxCtx indexContextSnapshot,
	overlay *contract.BlockerOverlay,
	batch *contract.DecisionBatch,
) {
	if overlay == nil {
		return
	}

	// Attach a validated opaque evidence reference surfacing the masked blocker
	// without relaxing Progress=unknown or HasUnknown() safety guards.
	refID := overlay.MissingFactRef
	if refID == "" {
		refID = sanitizeOpaqueToken("blocker-"+string(overlay.Blocker), "blocker-local")
	}
	evRef := contract.EvidenceRef{
		Kind:  "blocker_overlay",
		RefID: refID,
	}
	if evRef.Validate() == nil {
		alreadyPresent := false
		for _, existing := range batch.Dispositions.Progress.EvidenceRefs {
			if existing.Kind == evRef.Kind && existing.RefID == evRef.RefID {
				alreadyPresent = true
				break
			}
		}
		if !alreadyPresent {
			batch.Dispositions.Progress.EvidenceRefs = append(batch.Dispositions.Progress.EvidenceRefs, evRef)
		}
	}

	snapTag := sanitizeToken(snap.SnapshotID)
	quotaConfigured := snap.QuotaRev > 0 || snap.Quota.QuotaRev > 0 ||
		snap.Quota.BudgetRemainingPct > 0 || snap.Quota.QuotaRemainingPct > 0
	withinBudget := !(quotaConfigured && (snap.Quota.BudgetRemainingPct == 0 || snap.Quota.QuotaRemainingPct == 0))

	switch overlay.Blocker {
	case contract.BlockerQuota:
		hasHelperAct := false
		hasTaperAct := false
		for _, a := range batch.Actions {
			if a.Kind == contract.ActionInvokeHelper {
				hasHelperAct = true
			}
			if a.Kind == contract.ActionTaperModel {
				hasTaperAct = true
			}
		}
		if len(snap.Quota.AvailableHelpers) > 0 && !hasHelperAct {
			helperAct := contract.Action{
				ActionID:      "delib-helper-" + snapTag,
				Kind:          contract.ActionInvokeHelper,
				Dimension:     contract.DimModels,
				Subject:       contract.ActionSubject{GroupID: "helpers-main"},
				AuthorityMode: contract.AuthorityAutoApply,
				Preconditions: contract.ActionPreconditions{ExpectedWorkforceRev: snap.WorkforceRev},
				Reason:        contract.ReasonQuotaExhausted,
				Params:        contract.ActionParams{HelperName: snap.Quota.AvailableHelpers[0]},
			}
			batch.Actions = d.base.det.finalizeActions(snap, append(batch.Actions, helperAct), withinBudget, batch.Fallback || batch.Dispositions.HasUnknown())
			batch.Dispositions.Models = contract.DimensionDisposition{
				Dimension: contract.DimModels,
				Status:    contract.DispositionAct,
				Reason:    contract.ReasonQuotaExhausted,
				Summary:   "challenge routed masked quota blocker to zero-model executable helper",
			}
		} else if !hasTaperAct {
			if target := firstUnpinnedActiveMember(snap); target != "" {
				taperAct := contract.Action{
					ActionID:      "delib-taper-" + snapTag,
					Kind:          contract.ActionTaperModel,
					Dimension:     contract.DimModels,
					Subject:       contract.ActionSubject{MemberName: target},
					AuthorityMode: contract.AuthorityAutoApply,
					Preconditions: contract.ActionPreconditions{ExpectedWorkforceRev: snap.WorkforceRev},
					Reason:        contract.ReasonQuotaExhausted,
					Params:        contract.ActionParams{TargetModel: "taper-down"},
				}
				batch.Actions = d.base.det.finalizeActions(snap, append(batch.Actions, taperAct), withinBudget, batch.Fallback || batch.Dispositions.HasUnknown())
				batch.Dispositions.Models = contract.DimensionDisposition{
					Dimension: contract.DimModels,
					Status:    contract.DispositionAct,
					Reason:    contract.ReasonQuotaExhausted,
					Summary:   "challenge proposed permitted downward taper for masked quota blocker",
				}
			}
		}
	case contract.BlockerCompute:
		expanding := false
		alreadyYield := false
		for _, a := range batch.Actions {
			if a.Kind == contract.ActionExpand {
				expanding = true
			}
			if a.Kind == contract.ActionYield {
				alreadyYield = true
			}
		}
		if !expanding && !alreadyYield && snap.Pool.Contention.BlockedSwarmCount > 0 {
			safeMember := ""
			for _, al := range snap.Frontier.ActiveLeases {
				if al.SafeYieldPoint {
					safeMember = al.MemberName
					break
				}
			}
			if safeMember == "" && idxCtx.latestEvent != nil && idxCtx.latestEvent.Cogito != nil && idxCtx.latestEvent.Cogito.SafeYieldPoint {
				safeMember = idxCtx.latestEvent.MemberName
			}
			if safeMember != "" {
				yieldAct := contract.Action{
					ActionID:      "delib-yield-" + snapTag,
					Kind:          contract.ActionYield,
					Dimension:     contract.DimCooperation,
					Subject:       contract.ActionSubject{GroupID: "workers-main", MemberName: safeMember},
					AuthorityMode: contract.AuthorityAutoApply,
					Preconditions: contract.ActionPreconditions{
						ExpectedWorkforceRev: snap.WorkforceRev,
						ExpectedDemandRev:    snap.DemandRev,
						ExpectedPoolRev:      snap.PoolRev,
					},
					Reason: contract.ReasonWaitingCapacity,
					Params: contract.ActionParams{TargetSlots: snap.Workforce.Desired},
				}
				batch.Actions = d.base.det.finalizeActions(snap, append(batch.Actions, yieldAct), withinBudget, batch.Fallback || batch.Dispositions.HasUnknown())
				batch.Dispositions.Cooperation = contract.DimensionDisposition{
					Dimension: contract.DimCooperation,
					Status:    contract.DispositionAct,
					Reason:    contract.ReasonWaitingCapacity,
					Summary:   "challenge surfaced masked compute blocker and emitted voluntary safe-boundary yield",
				}
			}
		}
	}

	if len(batch.Actions) == 0 {
		if overlay.MissingFactRef != "" {
			batch.NoChangeExplanation = fmt.Sprintf("progress unknown under coverage gap; masked %s blocker (%s) preserved with missing fact ref",
				overlay.Blocker, overlay.Reason)
		} else {
			batch.NoChangeExplanation = fmt.Sprintf("progress unknown under coverage gap; masked %s blocker (%s) preserved in overlay",
				overlay.Blocker, overlay.Reason)
		}
		if !batch.NoChangeReason.Valid() {
			batch.NoChangeReason = overlay.Reason
		}
	}
}

func (d *DeliberativeEvaluator) validateChallengeCandidate(
	snap contract.DecisionSnapshot,
	baseline contract.DecisionBatch,
	cand contract.DecisionBatch,
) error {
	if err := cand.Validate(); err != nil {
		return err
	}
	if cand.SwarmID != snap.SwarmID || cand.SnapshotID != snap.SnapshotID ||
		cand.SnapshotDigest != baseline.SnapshotDigest || cand.TriggerEventID != snap.TriggerEventID ||
		cand.ExpectedPlanHead != snap.PlanHead || cand.ExpectedWorkforceRev != snap.WorkforceRev ||
		cand.ExpectedDemandRev != snap.DemandRev {
		return fmt.Errorf("%w: challenge candidate drifted from snapshot identity/preconditions", contract.ErrInvalidDecision)
	}
	// Hard safety invariant: deliberation NEVER clears an unknown disposition or
	// permits speculative/settlement mutations when baseline has unknown/fallback.
	if baseline.Dispositions.HasUnknown() && !cand.Dispositions.HasUnknown() {
		return fmt.Errorf("%w: challenge candidate cannot clear DispositionUnknown", contract.ErrInvalidDecision)
	}
	if baseline.Dispositions.HasUnknown() || baseline.Fallback {
		if hasSpeculativeOrSettlementAction(cand.Actions) {
			return fmt.Errorf("%w: challenge candidate emitted forbidden speculative/settlement action", contract.ErrInvalidDecision)
		}
	}
	return nil
}

func isWorkerWakeOrAssignAction(a contract.Action) bool {
	if a.Kind != contract.ActionWakeMember && a.Kind != contract.ActionAssignMember {
		return false
	}
	if a.Subject.GroupID == "reviewers-main" || len(a.Params.ReviewTaskNames) > 0 {
		return false
	}
	return true
}

func extractWorkerWakeOrAssignTasks(snap contract.DecisionSnapshot, actions []contract.Action) ([]string, bool) {
	found := false
	seen := make(map[string]struct{})
	var tasks []string
	for _, a := range actions {
		if !isWorkerWakeOrAssignAction(a) {
			continue
		}
		found = true
		for _, tn := range a.Params.AssignTaskNames {
			if tn = strings.TrimSpace(tn); tn != "" {
				if _, dup := seen[tn]; !dup {
					seen[tn] = struct{}{}
					tasks = append(tasks, tn)
				}
			}
		}
		if tn := strings.TrimSpace(a.Subject.TaskName); tn != "" {
			if _, dup := seen[tn]; !dup {
				seen[tn] = struct{}{}
				tasks = append(tasks, tn)
			}
		}
	}
	if found && len(tasks) == 0 {
		for _, rt := range snap.Frontier.ReadyTasks {
			if tn := strings.TrimSpace(rt.TaskName); tn != "" {
				if _, dup := seen[tn]; !dup {
					seen[tn] = struct{}{}
					tasks = append(tasks, tn)
				}
			}
		}
	}
	return tasks, found
}

func hasSpecializedRoleTarget(snap contract.DecisionSnapshot, taskNames []string) bool {
	if len(taskNames) == 0 {
		return false
	}
	targetSet := make(map[string]struct{}, len(taskNames))
	for _, tn := range taskNames {
		targetSet[tn] = struct{}{}
	}
	for _, rt := range snap.Frontier.ReadyTasks {
		if _, ok := targetSet[rt.TaskName]; !ok {
			continue
		}
		if rt.RequiredRole != "" && rt.RequiredRole != contract.RoleWorker {
			return true
		}
	}
	return false
}

func hasMaskedOrConflictingBlocker(batch contract.DecisionBatch) bool {
	overlay := batch.Dispositions.Progress.BlockerOverlay
	if overlay == nil {
		return false
	}
	if batch.Dispositions.Progress.Status == contract.DispositionUnknown {
		return true
	}
	switch overlay.Blocker {
	case contract.BlockerQuota:
		for _, a := range batch.Actions {
			if a.Kind == contract.ActionExpand || a.Kind == contract.ActionWakeMember || a.Kind == contract.ActionAssignMember {
				return true
			}
		}
	case contract.BlockerWorkspaceConflict:
		for _, a := range batch.Actions {
			if a.Kind == contract.ActionWakeMember || a.Kind == contract.ActionAssignMember {
				return true
			}
		}
	}
	return false
}

func classifyTaskRejection(pairs []contract.PairRejection) contract.EligibilityRejectionReason {
	if len(pairs) == 0 {
		return contract.EligibilityRejectNoIdleWorker
	}
	// Hard task-level blockers take precedence over worker compatibility mismatches.
	for _, pr := range pairs {
		if isHardTaskRejection(pr.Reason) {
			return pr.Reason
		}
	}
	return pairs[0].Reason
}

func isHardTaskRejection(r contract.EligibilityRejectionReason) bool {
	switch r {
	case contract.EligibilityRejectPathConflict,
		contract.EligibilityRejectQuotaBlocked,
		contract.EligibilityRejectPinProtected,
		contract.EligibilityRejectDependencyUnmet:
		return true
	default:
		return false
	}
}

func mapEligibilityRejectionToReason(r contract.EligibilityRejectionReason) contract.ReasonCode {
	switch r {
	case contract.EligibilityRejectPathConflict:
		return contract.ReasonWorkspaceConflict
	case contract.EligibilityRejectQuotaBlocked:
		return contract.ReasonQuotaExhausted
	case contract.EligibilityRejectPinProtected:
		return contract.ReasonPinProtected
	case contract.EligibilityRejectDependencyUnmet:
		return contract.ReasonWaitingDependency
	case contract.EligibilityRejectRaceWonElsewhere:
		return contract.ReasonNoChange
	default:
		return contract.ReasonWaitingCapacity
	}
}

func filterTasksInSet(tasks []string, set map[string]struct{}) []string {
	out := make([]string, 0, len(tasks))
	for _, tn := range tasks {
		if _, ok := set[tn]; ok {
			out = append(out, tn)
		}
	}
	return out
}

func firstUnpinnedActiveMember(snap contract.DecisionSnapshot) string {
	pinned := make(map[string]bool, len(snap.Quota.PinnedMembers))
	for _, m := range snap.Quota.PinnedMembers {
		pinned[m] = true
	}
	for _, al := range snap.Frontier.ActiveLeases {
		if !al.ModelPinned && !pinned[al.MemberName] && al.MemberName != "" {
			return al.MemberName
		}
	}
	return ""
}

func canonicalCandidateHash(b contract.DecisionBatch) string {
	type canonAction struct {
		Kind            contract.ActionKind    `json:"k"`
		Dimension       contract.Dimension     `json:"d"`
		Subject         contract.ActionSubject `json:"s"`
		AuthorityMode   contract.AuthorityMode `json:"a"`
		TargetSlots     int                    `json:"ts,omitempty"`
		DeltaSlots      int                    `json:"ds,omitempty"`
		ReuseIdleCount  int                    `json:"ri,omitempty"`
		SpawnBatchCount int                    `json:"sb,omitempty"`
		AssignTaskNames []string               `json:"at,omitempty"`
		ReviewTaskNames []string               `json:"rt,omitempty"`
		ProfileID       string                 `json:"p,omitempty"`
		TargetModel     string                 `json:"tm,omitempty"`
		HelperName      string                 `json:"h,omitempty"`
		HasSplit        bool                   `json:"sp,omitempty"`
		HasMerge        bool                   `json:"mg,omitempty"`
		HasSpec         bool                   `json:"sx,omitempty"`
	}
	type canonDisp struct {
		Status  contract.DispositionStatus `json:"st"`
		Reason  contract.ReasonCode        `json:"r"`
		Lim     string                     `json:"l,omitempty"`
		Overlay *contract.BlockerOverlay   `json:"o,omitempty"`
		EvRefs  []contract.EvidenceRef     `json:"e,omitempty"`
	}
	acts := make([]canonAction, len(b.Actions))
	for i, a := range b.Actions {
		acts[i] = canonAction{
			Kind:            a.Kind,
			Dimension:       a.Dimension,
			Subject:         a.Subject,
			AuthorityMode:   a.AuthorityMode,
			TargetSlots:     a.Params.TargetSlots,
			DeltaSlots:      a.Params.DeltaSlots,
			ReuseIdleCount:  a.Params.ReuseIdleCount,
			SpawnBatchCount: a.Params.SpawnBatchCount,
			AssignTaskNames: a.Params.AssignTaskNames,
			ReviewTaskNames: a.Params.ReviewTaskNames,
			ProfileID:       a.Params.ProfileID,
			TargetModel:     a.Params.TargetModel,
			HelperName:      a.Params.HelperName,
			HasSplit:        a.Params.Split != nil,
			HasMerge:        a.Params.Merge != nil,
			HasSpec:         a.Params.Speculation != nil,
		}
	}
	var disps [8]canonDisp
	for i, d := range b.Dispositions.Slice() {
		disps[i] = canonDisp{
			Status:  d.Status,
			Reason:  d.Reason,
			Lim:     d.LimitingDimension,
			Overlay: d.BlockerOverlay,
			EvRefs:  d.EvidenceRefs,
		}
	}
	payload := struct {
		TargetActive   int                 `json:"ta"`
		Fallback       bool                `json:"fb,omitempty"`
		NoChangeReason contract.ReasonCode `json:"nc,omitempty"`
		Disps          [8]canonDisp        `json:"dp"`
		Actions        []canonAction       `json:"ac,omitempty"`
	}{
		TargetActive:   b.TargetActive,
		Fallback:       b.Fallback,
		NoChangeReason: b.NoChangeReason,
		Disps:          disps,
		Actions:        acts,
	}
	raw, _ := json.Marshal(payload)
	sum := sha256.Sum256(raw)
	return "cand:" + hex.EncodeToString(sum[:8])
}

func hashEligibilityList(eligs []contract.CandidateEligibility) string {
	cp := make([]contract.CandidateEligibility, len(eligs))
	for i, ce := range eligs {
		cp[i] = ce.Clone()
		slices.Sort(cp[i].EligibleWorkers)
	}
	slices.SortFunc(cp, func(a, b contract.CandidateEligibility) int {
		return strings.Compare(a.TaskName, b.TaskName)
	})
	raw, _ := json.Marshal(cp)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:8])
}

func sanitizeOpaqueToken(s, fallback string) string {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return fallback
	}
	var b strings.Builder
	for i := 0; i < len(trimmed) && b.Len() < 120; i++ {
		c := trimmed[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '_' || c == '-' || c == ':' || c == '.' {
			b.WriteByte(c)
		}
	}
	out := b.String()
	for strings.Contains(out, "..") {
		out = strings.ReplaceAll(out, "..", ".")
	}
	if out == "" {
		return fallback
	}
	return out
}
