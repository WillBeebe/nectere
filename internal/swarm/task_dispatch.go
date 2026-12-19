package swarm

import (
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/internal/swarm/resources"
)

// ensureCodexClaimRouteLocked is shared by direct claims, work stealing, and
// quota admission. An unsuccessful catalog read cannot justify a model change.
func (m *Manager) ensureCodexClaimRouteLocked(ls *liveSwarm, member *MemberRecord, taskName string) (switched, available bool) {
	if member.ModelEnum == "" || member.Transport == TransportExec || !m.isCodexMember(member) {
		return false, true
	}
	models := m.recoveryModelsSnapshot()
	if len(models) == 0 || codexCatalogSupportsRoute(models, member.ModelEnum) {
		return false, true
	}
	switched, _ = m.tryCascadeMemberModelLocked(ls, member, taskName, models)
	return switched, switched
}

func (m *Manager) gateWorkerBucketForDispatchLocked(ls *liveSwarm, chosen *MemberRecord, taskName string) (bid, fam string, switched, blocked bool) {
	if ls == nil || m == nil || chosen == nil || chosen.Transport == TransportComlink {
		return "", "", false, false
	}
	if IsDispatchableWorkerRole(chosen.Role) {
		minRank := 0
		if tn := sanitizeName(taskName); tn != "" {
			if tk := ls.aggregate.Task(tn); tk != nil {
				minRank = annealMinRank(tk.CostTier)
			}
		} else if raw := strings.TrimSpace(taskName); raw != "" {
			if tk := ls.aggregate.Task(raw); tk != nil {
				minRank = annealMinRank(tk.CostTier)
			}
		}
		if annealed, _ := m.maybeAnnealEligibleWorkerLocked(ls, chosen, taskName, minRank); annealed {
			switched = true
		}
	}
	if changed, available := m.ensureCodexClaimRouteLocked(ls, chosen, taskName); !available {
		return chosen.BucketID, chosen.ModelFamily, switched, true
	} else if changed {
		switched = true
	}
	fam = nonEmpty(chosen.ModelFamily, inferModelFamily(chosen.ModelLabel, chosen.ModelEnum, chosen.ModelRequested))
	bid = chosen.BucketID
	if bid == "" && m.bucketCtrl != nil && (chosen.ModelEnum != "" || chosen.ModelLabel != "" || chosen.ModelRequested != "") {
		bid = m.bucketCtrl.BucketForModel(nonEmpty(chosen.ModelEnum, chosen.ModelRequested), chosen.ModelLabel)
		if next, err := ls.aggregate.SetMemberBucket(lifecycle.ObserveMemberModel(chosen), bid); err == nil {
			*chosen = *next
		} else {
			return bid, fam, switched, true
		}
	}

	bucketFrozen := m.bucketCtrl != nil && bid != "" && m.bucketCtrl.IsBucketFrozen(bid)
	reserveBlocked := m.bucketCtrl != nil && bid != "" && !UsesVerifierReserve(chosen.QuotaClass, chosen.Role) && m.bucketCtrl.IsVerifierReserveActive(bid)
	quotaDegraded := m.bucketCtrl != nil && bid != "" && m.bucketCtrl.IsBucketDegradedQuota(bid)
	recent429s := 0
	if m.bucketCtrl != nil && bid != "" {
		recent429s = m.bucketCtrl.Recent429Count(bid)
	}
	congDegraded := m.CongestionSnapshot().IsDegraded(chosen.ModelEnum, chosen.ModelLabel)
	famFrozen := m.quotaCtrl != nil && (fam == "google" || fam == "anthropic") && m.quotaCtrl.IsFrozen(fam)

	if bucketFrozen || reserveBlocked || quotaDegraded || recent429s >= 2 || congDegraded || famFrozen {
		if ok, _ := m.tryCascadeMemberModelLocked(ls, chosen, taskName, m.recoveryModelsSnapshot()); ok {
			switched = true
			fam = nonEmpty(chosen.ModelFamily, inferModelFamily(chosen.ModelLabel, chosen.ModelEnum, chosen.ModelRequested))
			bid = chosen.BucketID
		}

		// Legacy SpilloverModel fallback for sparse test catalogs where only 1 model per family exists,
		// strictly enforcing BucketQuotaController freeze & 40% verifier reserve gates.
		stillBucketBlocked := m.bucketCtrl != nil && bid != "" &&
			(m.bucketCtrl.IsBucketFrozen(bid) || (!UsesVerifierReserve(chosen.QuotaClass, chosen.Role) && m.bucketCtrl.IsVerifierReserveActive(bid)))
		stillFamFrozen := m.quotaCtrl != nil && (fam == "google" || fam == "anthropic") && m.quotaCtrl.IsFrozen(fam)
		if (stillBucketBlocked || stillFamFrozen) && m.quotaCtrl != nil && !m.isCodexMember(chosen) {
			spillAlias := SpilloverModel(nonEmpty(chosen.ModelRequested, nonEmpty(chosen.ModelEnum, chosen.ModelLabel)), "", m.quotaCtrl)
			if spillAlias != "" {
				if sEnum, sLabel, sFam, sRank, known := CanonicalModelSpec(spillAlias); known {
					if checkModelRankCap(sRank, ls.maxCostTierRankLocked()) == nil {
						sBid := ""
						if m.bucketCtrl != nil {
							sBid = m.bucketCtrl.BucketForModel(sEnum, sLabel)
						}
						targetBlocked := m.bucketCtrl != nil && sBid != "" &&
							(m.bucketCtrl.IsBucketFrozen(sBid) || (!UsesVerifierReserve(chosen.QuotaClass, chosen.Role) && m.bucketCtrl.IsVerifierReserveActive(sBid)))
						if !targetBlocked && checkMemberModelGuideLocked(ls, chosen, taskName, sEnum, sLabel, spillAlias) == nil {
							prevLabel := nonEmpty(chosen.ModelLabel, nonEmpty(chosen.ModelRequested, "default"))
							now := m.nowForLineage().UTC()
							next, err := ls.aggregate.AdaptMemberModel(lifecycle.AutomaticModelChange{
								Expected: lifecycle.ObserveMemberModel(chosen), Kind: lifecycle.ModelCascade,
								Requested: spillAlias, Enum: sEnum, Label: sLabel, Family: sFam, CostTier: CostTierFromRank(sRank),
								BucketID: sBid, UpdateBucket: true, Now: now,
							})
							if err != nil {
								return bid, fam, switched, true
							}
							*chosen = *next
							ls.dirtySet.MarkMember(chosen.Name)
							_, _ = m.appendBoardLocked(ls, BoardEntry{
								Kind:     BoardKindSystem,
								Action:   "model_cascaded",
								Author:   RoleCoordinator,
								Mentions: []string{chosen.Name},
								TaskName: taskName,
								Text:     fmt.Sprintf("Quota-cascaded @%s from %s -> %s (%s): family spillover", chosen.Name, prevLabel, sLabel, sEnum),
								Meta: map[string]string{
									"from_model": prevLabel,
									"to_model":   sLabel,
									"to_enum":    sEnum,
									"to_alias":   spillAlias,
									"bucket_id":  sBid,
								},
							})
							fam = sFam
							bid = sBid
							switched = true
						}
					}
				}
			}
		}

		// Re-check hard blocks after spillover attempt.
		if m.bucketCtrl != nil && bid != "" &&
			(m.bucketCtrl.IsBucketFrozen(bid) || (!UsesVerifierReserve(chosen.QuotaClass, chosen.Role) && m.bucketCtrl.IsVerifierReserveActive(bid))) {
			m.bucketCtrl.MarkDeferredBucket(bid)
			if m.quotaCtrl != nil && (fam == "google" || fam == "anthropic") {
				m.quotaCtrl.MarkDeferred(fam)
			}
			return bid, fam, switched, true
		}
		if m.quotaCtrl != nil && (fam == "google" || fam == "anthropic") && m.quotaCtrl.IsFrozen(fam) {
			m.quotaCtrl.MarkDeferred(fam)
			if m.bucketCtrl != nil && bid != "" {
				m.bucketCtrl.MarkDeferredBucket(bid)
			}
			return bid, fam, switched, true
		}
	}
	return bid, fam, switched, false
}

func memberCostRank(mem *MemberRecord) int {
	if mem == nil {
		return 3
	}
	if r := CostTierRank(mem.CostTier); r > 0 {
		return r
	}
	return InferModelCostRank(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
}

func (ls *liveSwarm) isReadOnlyWorkerBlockedFromWritableTaskLocked(mem *MemberRecord, t *TaskRecord) bool {
	if ls == nil || !ls.aggregate.Hydrated() || mem == nil || t == nil || t.ReadOnly {
		return false
	}
	if !ls.aggregate.MemberPriorTaskWasReadOnly(mem.Name) {
		return false
	}
	if mem.TaskPrefix != "" && strings.HasPrefix(t.Name, mem.TaskPrefix) {
		return false
	}
	return true
}

// A high-tier worker that cannot take the task must not prevent fallback
// to a lower tier. Busy qualified workers still reserve their tier.
func (m *Manager) hasQualifyingWorkerLocked(ls *liveSwarm, members map[string]*MemberRecord, t *TaskRecord, rank int) bool {
	for _, w := range members {
		if w == nil || !IsDispatchableWorkerRole(w.Role) || w.State == MemberStateKilled || w.State == MemberStateMCPDetached {
			continue
		}
		if memberCostRank(w) >= rank && memberMatchesTaskRequirements(w, t) && m.checkObligationLocked(ls, w, t) == nil {
			return true
		}
	}
	return false
}

// findAutoDispatchTaskForWorkerLocked returns the best unclaimed ready, non-conflicting task
// eligible for mem (honoring mem.TaskPrefix, dedicated prefix pools, and cost-optimal tier matching
// so cheap tasks route to cheap workers and critical tasks stay reserved for capable tiers).
func (m *Manager) findAutoDispatchTaskForWorkerLocked(ls *liveSwarm, mem *MemberRecord) *TaskRecord {
	if ls == nil || !ls.aggregate.Hydrated() || ls.aggregate.Paused() || mem == nil || !IsDispatchableWorkerRole(mem.Role) || mem.State == MemberStateKilled || mem.State == MemberStateMCPDetached {
		return nil
	}
	if ls.memberHasActiveTaskLeaseLocked(mem.Name, "") {
		return nil
	}
	myRank := memberCostRank(mem)
	var allLiveWorkerPrefixes []string
	members := ls.aggregate.Members()
	busyWorkers := make(map[string]bool)
	for _, t := range ls.aggregate.Tasks() {
		if t != nil && t.Status == TaskStatusActive && t.Assignee != "" {
			busyWorkers[t.Assignee] = true
		}
	}
	for _, other := range members {
		if other != nil && IsDispatchableWorkerRole(other.Role) && other.State != MemberStateKilled {
			if other.TaskPrefix != "" && !slices.Contains(allLiveWorkerPrefixes, other.TaskPrefix) {
				allLiveWorkerPrefixes = append(allLiveWorkerPrefixes, other.TaskPrefix)
			}
		}
	}

	var now time.Time
	if ls.aggregate.AllowPrefixStealAfterSec() > 0 {
		if m != nil {
			now = m.nowForLineage().UTC()
		} else {
			now = time.Now().UTC()
		}
	}

	var bestTask *TaskRecord
	var bestScore int
	bestGap := 999
	bestIsStolen := false
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t == nil || !t.PlanRegistered || t.Status != TaskStatusUnclaimed {
			continue
		}
		if !ls.taskDepsAndGatesReadyLocked(t) {
			continue
		}
		if m.checkObligationLocked(ls, mem, t) != nil {
			continue
		}
		if m.findOwnedPathConflictForMemberLocked(ls, t, mem, mem.WorkspaceMode) != nil {
			if m != nil && m.pathIndex != nil {
				m.pathIndex.RegisterWaitingTask(ls.aggregate.WorkspaceURIs(), ls.buildPathLeaseReqLocked(t, ""))
			}
			continue
		}
		score, eligible := taskRouteScore(mem, t)
		if !eligible {
			continue
		}
		if ls.isReadOnlyWorkerBlockedFromWritableTaskLocked(mem, t) {
			continue
		}
		isStolen := false
		if mem.TaskPrefix != "" {
			if !strings.HasPrefix(t.Name, mem.TaskPrefix) {
				if !m.isPrefixTaskStealableLocked(ls, t, now) {
					continue
				}
				isStolen = true
			}
		} else {
			hasDedicatedPool := false
			for _, pfx := range allLiveWorkerPrefixes {
				if strings.HasPrefix(t.Name, pfx) {
					hasDedicatedPool = true
					break
				}
			}
			if hasDedicatedPool {
				if !m.isPrefixTaskStealableLocked(ls, t, now) {
					continue
				}
				isStolen = true
			}
		}

		reqRank := CostTierRank(t.CostTier)
		gap := 50
		if reqRank > 0 {
			if myRank < reqRank && m.hasQualifyingWorkerLocked(ls, members, t, reqRank) {
				continue
			}
			// Avoid burning an expensive worker on a lower-tier task if a strictly cheaper idle matching worker can handle it.
			if myRank > reqRank {
				cheaperIdleExists := false
				for _, other := range members {
					if other == nil || other.Name == mem.Name || !IsDispatchableWorkerRole(other.Role) || other.State != MemberStateWaiting || busyWorkers[other.Name] {
						continue
					}
					if !memberMatchesTaskRequirements(other, t) || m.checkObligationLocked(ls, other, t) != nil {
						continue
					}
					if other.TaskPrefix != "" && !strings.HasPrefix(t.Name, other.TaskPrefix) {
						continue
					}
					oRank := memberCostRank(other)
					if oRank >= reqRank && oRank < myRank {
						cheaperIdleExists = true
						break
					}
				}
				if cheaperIdleExists {
					continue
				}
			}
			gap = myRank - reqRank
			if gap < 0 {
				gap = 100 - gap
			}
		}
		// Prefix ownership takes precedence. For equal scores keep the
		// existing cost-gap preference and then the original task order.
		if bestTask == nil || (!isStolen && bestIsStolen) || (isStolen == bestIsStolen &&
			(score > bestScore || (score == bestScore && reqRank > 0 && gap < bestGap))) {
			bestTask, bestScore, bestGap, bestIsStolen = t, score, gap, isStolen
		}
	}
	return bestTask
}

func normalizeAutoPausePolicy(p *AutoPausePolicy) *AutoPausePolicy {
	if p == nil {
		return nil
	}
	cp := *p
	if cp.MaxFailedTasks < 0 {
		cp.MaxFailedTasks = 0
	}
	if cp.MaxIssueRatio < 0 {
		cp.MaxIssueRatio = 0
	}
	return &cp
}

// maybeTriggerAutoPauseLocked evaluates opt-in AutoPausePolicy thresholds atomically under ls.mu.
// When any configured threshold trips, it sets Paused=true, appends a #hazards board card,
// and returns an urgent @coordinator wakeRequest.
func (m *Manager) maybeTriggerAutoPauseLocked(ls *liveSwarm, deferPersist bool) ([]wakeRequest, bool) {
	if ls == nil || !ls.aggregate.Hydrated() {
		return nil, false
	}
	if ls.aggregate.Paused() {
		return nil, true
	}
	meta := ls.aggregate.Metadata()
	var pol *AutoPausePolicy
	if meta != nil {
		pol = meta.AutoPausePolicy
	}
	if pol == nil || (pol.MaxFailedTasks <= 0 && pol.MaxIssueRatio <= 0 && !pol.PauseOnTamperedRationale) {
		return nil, false
	}

	var reasons []string
	eff := ls.aggregate.EffectiveTaskStats()
	if pol.MaxFailedTasks > 0 && eff.Failed >= pol.MaxFailedTasks {
		reasons = append(reasons, fmt.Sprintf("failed_tasks=%d >= max_failed_tasks=%d", eff.Failed, pol.MaxFailedTasks))
	}
	if pol.MaxIssueRatio > 0 && eff.EffectiveTotal > 0 && eff.IssueCount > 0 {
		ratio := float64(eff.IssueCount) / float64(eff.EffectiveTotal)
		if ratio >= pol.MaxIssueRatio {
			reasons = append(reasons, fmt.Sprintf("issue_ratio=%.3f (%d/%d) >= max_issue_ratio=%.3f", ratio, eff.IssueCount, eff.EffectiveTotal, pol.MaxIssueRatio))
		}
	}
	tamperedTotal := 0
	if pol.PauseOnTamperedRationale {
		if accords := ls.aggregate.Accords().Snapshot(); len(accords) > 0 {
			var tamperedGates []string
			for gid, acc := range accords {
				if acc != nil && acc.TamperedRationales > 0 {
					tamperedTotal += acc.TamperedRationales
					tamperedGates = append(tamperedGates, fmt.Sprintf("%s(%d)", gid, acc.TamperedRationales))
				}
			}
			if tamperedTotal > 0 {
				slices.Sort(tamperedGates)
				reasons = append(reasons, fmt.Sprintf("tampered_rationales=%d on %s", tamperedTotal, strings.Join(tamperedGates, ",")))
			}
		}
	}
	if len(reasons) == 0 {
		return nil, false
	}

	now := time.Now().UTC()
	if m != nil {
		now = m.nowForLineage().UTC()
	}
	ls.aggregate.SetPaused(true)
	ls.aggregate.Touch(now)
	swarmID := ls.aggregate.SwarmID()
	reasonText := strings.Join(reasons, "; ")
	entry, _ := m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindCommitment,
		Action:   "auto_paused",
		Author:   RoleCoordinator,
		Channel:  DefaultChannelHazards,
		Intent:   BoardIntentRequestReply,
		Mentions: []string{RoleCoordinator},
		Text:     fmt.Sprintf("@coordinator Auto-paused swarm %s (%s). Inspect issues and resume via nex_task_mutate(action=\"resume\", swarm_wide=true).", swarmID, reasonText),
		Meta: map[string]string{
			"paused":           "true",
			"reason":           reasonText,
			"failed_tasks":     strconv.Itoa(eff.Failed),
			"issue_count":      strconv.Itoa(eff.IssueCount),
			"effective_total":  strconv.Itoa(eff.EffectiveTotal),
			"tampered_accords": strconv.Itoa(tamperedTotal),
		},
	})
	ls.dirtySet.MarkMeta()
	if !deferPersist {
		m.scheduleDirtyFlushLocked(ls)
	}

	var wakes []wakeRequest
	if coordMem := ls.aggregate.Member(RoleCoordinator); coordMem != nil && coordMem.State != MemberStateKilled && coordMem.ConversationID != "" {
		wakes = append(wakes, wakeRequest{
			swarmID:      swarmID,
			memberName:   RoleCoordinator,
			convID:       coordMem.ConversationID,
			modelEnum:    coordMem.ModelEnum,
			seq:          entry.Seq,
			reason:       fmt.Sprintf("auto-pause circuit breaker tripped (%s)", reasonText),
			actionPrompt: fmt.Sprintf("- [AUTO-PAUSED] Swarm %s auto-paused by AutoPausePolicy (%s). Inspect failed/blocked tasks or tampered Accords, resolve hazards, and resume via `nex_task_mutate(swarm_id=%q, action=\"resume\", swarm_wide=true)`.", swarmID, reasonText, swarmID),
			urgent:       true,
			commitment:   true,
		})
	}
	return wakes, true
}

// autoDispatchUnlockedLocked matches unclaimed ready tasks to idle parked workers/integrators,
// honoring longest TaskPrefix matches, OwnedPaths exclusivity, TreeBudget limits,
// MaxConcurrentActive, NECTERE_MAX_LOCAL_ACTIVE, AIMD family windows + worker-only spillover,
// and cost-tier constraints. Within a prefix, prefer model fit, then cost, warmth and name.
func (m *Manager) autoDispatchUnlockedLocked(ls *liveSwarm, deferPersist bool) []wakeRequest {
	if ls == nil || !ls.aggregate.Hydrated() || ls.aggregate.Paused() {
		return nil
	}
	if pauseWakes, pausedNow := m.maybeTriggerAutoPauseLocked(ls, deferPersist); pausedNow {
		return pauseWakes
	}
	if ls.treeTracker != nil {
		var ut *UsageTracker
		if m != nil {
			ut = m.usageTracker
		}
		if exceeded, _ := ls.treeTracker.IsBudgetExceeded(ls.swarmID, ut); exceeded {
			return nil
		}
	}
	busyWorkers := make(map[string]bool)
	for _, t := range ls.aggregate.Tasks() {
		if t != nil && t.Status == TaskStatusActive && t.Assignee != "" {
			busyWorkers[t.Assignee] = true
		}
	}

	var allLiveWorkerPrefixes []string
	var idleWorkers []*MemberRecord
	members := ls.aggregate.Members()
	for _, mem := range members {
		if mem == nil || !IsDispatchableWorkerRole(mem.Role) || mem.State == MemberStateKilled || mem.State == MemberStateMCPDetached {
			continue
		}
		if mem.TaskPrefix != "" && !slices.Contains(allLiveWorkerPrefixes, mem.TaskPrefix) {
			allLiveWorkerPrefixes = append(allLiveWorkerPrefixes, mem.TaskPrefix)
		}
		if mem.State == MemberStateWaiting && !busyWorkers[mem.Name] {
			idleWorkers = append(idleWorkers, mem)
		}
	}
	if len(ls.readyDispatchErr) > 0 {
		for tn := range ls.readyDispatchErr {
			if t := ls.aggregate.Task(tn); t == nil || t.Status != TaskStatusUnclaimed {
				delete(ls.readyDispatchErr, tn)
			}
		}
	}
	if len(idleWorkers) == 0 {
		return nil
	}
	// Sort idle workers cheapest-first, then warm (KickoffDelivered=true) before cold, then name.
	sort.Slice(idleWorkers, func(i, j int) bool {
		ri, rj := memberCostRank(idleWorkers[i]), memberCostRank(idleWorkers[j])
		if ri != rj {
			return ri < rj
		}
		if idleWorkers[i].KickoffDelivered != idleWorkers[j].KickoffDelivered {
			return idleWorkers[i].KickoffDelivered
		}
		return idleWorkers[i].Name < idleWorkers[j].Name
	})

	var now time.Time
	if ls.aggregate.AllowPrefixStealAfterSec() > 0 {
		if m != nil {
			now = m.nowForLineage().UTC()
		} else {
			now = time.Now().UTC()
		}
	}
	var wakes []wakeRequest
	taskOrder := slices.Clone(ls.aggregate.TaskOrder())
	for _, tn := range taskOrder {
		t := ls.aggregate.Task(tn)
		if t == nil || !t.PlanRegistered || t.Status != TaskStatusUnclaimed {
			continue
		}
		if ls.aggregate.TaskOperationToken(t.Name) != 0 {
			continue
		}
		if !ls.taskDepsAndGatesReadyLocked(t) {
			continue
		}
		// Does any live worker pool explicitly claim this task's prefix?
		hasDedicatedPool := false
		for _, pfx := range allLiveWorkerPrefixes {
			if strings.HasPrefix(t.Name, pfx) {
				hasDedicatedPool = true
				break
			}
		}
		reqRank := CostTierRank(t.CostTier)
		requireQualifying := reqRank > 0 && m.hasQualifyingWorkerLocked(ls, members, t, reqRank)
		isLowCostTask := reqRank == 1 || reqRank == 2 || (reqRank == 0 && t.ReadOnly)
		stealable := m.isPrefixTaskStealableLocked(ls, t, now)
		isPrefixEligible := func(curW *MemberRecord) (int, bool) {
			if curW.TaskPrefix != "" {
				if strings.HasPrefix(t.Name, curW.TaskPrefix) {
					return len(curW.TaskPrefix), true
				}
				if !stealable {
					return 0, false
				}
				return -2, true
			}
			if hasDedicatedPool && !stealable {
				return 0, false
			}
			return -1, true
		}
		hasIdleLowRankWorker := false
		if isLowCostTask {
			for _, cw := range idleWorkers {
				if busyWorkers[cw.Name] || cw.State != MemberStateWaiting {
					continue
				}
				cRank := memberCostRank(cw)
				if cRank <= 0 || cRank > 2 {
					continue
				}
				if requireQualifying && cRank < reqRank {
					continue
				}
				if !memberMatchesTaskRequirements(cw, t) || m.checkObligationLocked(ls, cw, t) != nil {
					continue
				}
				if ls.isReadOnlyWorkerBlockedFromWritableTaskLocked(cw, t) {
					continue
				}
				if _, ok := isPrefixEligible(cw); !ok {
					continue
				}
				if m.findOwnedPathConflictForMemberLocked(ls, t, cw, cw.WorkspaceMode) != nil {
					continue
				}
				hasIdleLowRankWorker = true
				break
			}
		}

		var chosen *MemberRecord
		var guideReason string
		var bestScore int
		bestPrefixLen := -1
		bestRank := 999
		var mismatchReq, mismatchRO, mismatchRank, mismatchPath, mismatchPrefix, mismatchDuty int
		for _, w := range idleWorkers {
			if busyWorkers[w.Name] {
				continue
			}
			curW := ls.aggregate.Member(w.Name)
			if curW == nil || curW.State == MemberStateKilled {
				continue
			}
			if !memberMatchesTaskSpecialty(curW, t) {
				mismatchReq++
				continue
			}
			advice := guideForTask(curW, t)
			if !advice.Allowed {
				guideReason = advice.Reason
				continue
			}
			if m.checkObligationLocked(ls, curW, t) != nil {
				mismatchDuty++
				continue
			}
			if ls.isReadOnlyWorkerBlockedFromWritableTaskLocked(curW, t) {
				mismatchRO++
				continue
			}
			wRank := memberCostRank(curW)
			if requireQualifying && wRank < reqRank {
				mismatchRank++
				continue
			}
			if isLowCostTask && hasIdleLowRankWorker && wRank >= 3 {
				continue
			}
			if m.findOwnedPathConflictForMemberLocked(ls, t, curW, curW.WorkspaceMode) != nil {
				mismatchPath++
				if m != nil && m.pathIndex != nil {
					m.pathIndex.RegisterWaitingTask(ls.aggregate.WorkspaceURIs(), ls.buildPathLeaseReqLocked(t, ""))
				}
				continue
			}
			pfxLen, pfxOK := isPrefixEligible(curW)
			if !pfxOK {
				mismatchPrefix++
				continue
			}
			// A positive guide preference cannot displace a dedicated prefix owner.
			better := false
			switch {
			case chosen == nil:
				better = true
			case pfxLen != bestPrefixLen:
				better = pfxLen > bestPrefixLen
			case advice.Score != bestScore:
				better = advice.Score > bestScore
			case wRank != bestRank:
				better = wRank < bestRank
			case curW.KickoffDelivered != chosen.KickoffDelivered:
				better = curW.KickoffDelivered
			}
			if better {
				chosen = curW
				bestPrefixLen = pfxLen
				bestRank = wRank
				bestScore = advice.Score
			}
		}
		if chosen == nil {
			switch {
			case mismatchPath > 0:
				ls.setReadyDispatchErrLocked(t.Name, "blocked by owned_paths conflict")
			case mismatchPrefix > 0:
				ls.setReadyDispatchErrLocked(t.Name, "no idle waiting worker matches task_prefix")
			case mismatchRank > 0:
				ls.setReadyDispatchErrLocked(t.Name, fmt.Sprintf("no idle waiting worker meets cost_tier %q", t.CostTier))
			case mismatchRO > 0:
				ls.setReadyDispatchErrLocked(t.Name, "writable task blocked on read-only idle workers")
			case mismatchDuty > 0:
				ls.setReadyDispatchErrLocked(t.Name, "no available worker satisfies the pinned obligation policy")
			case guideReason != "":
				ls.setReadyDispatchErrLocked(t.Name, "model guide excluded idle workers: "+guideReason)
			case mismatchReq > 0:
				ls.setReadyDispatchErrLocked(t.Name, "no idle waiting worker matches required_agent/capability_tags")
			default:
				ls.setReadyDispatchErrLocked(t.Name, "no eligible idle waiting worker available")
			}
			continue
		}
		chosenName := chosen.Name
		// Enforce per-host NECTERE_MAX_LOCAL_ACTIVE and tree-wide MaxConcurrentActive before claiming.
		if ls.treeTracker != nil && ls.treeTracker.ConcurrentActiveCount() >= ls.treeTracker.ConcurrentActiveLimit() {
			if m != nil {
				if m.quotaCtrl != nil {
					m.quotaCtrl.MarkDeferred("")
				}
				if m.bucketCtrl != nil {
					m.bucketCtrl.MarkDeferredBucket("")
				}
			}
			continue
		}
		if isLocalActiveConvEligible(chosen.ConversationID, chosen.Transport) && m != nil && m.localActive != nil &&
			m.localActive.Count() >= m.maxLocalActiveLimit() {
			if m.quotaCtrl != nil {
				m.quotaCtrl.MarkDeferred(chosen.ModelFamily)
			}
			if m.bucketCtrl != nil {
				m.bucketCtrl.MarkDeferredBucket(chosen.BucketID)
			}
			continue
		}

		// Per-bucket AIMD quota gating (plus legacy FamilyQuotaController lockstep) + horizontal spillover
		// + deferred start-router quota pre-acquisition (zero MemberRecord mutation prior to commit).
		quotaReservation, switched, blocked := m.acquireStartQuotaForDispatchLocked(ls, chosen, t.Name, reqRank, true)
		if blocked {
			continue
		}

		quotaGeneration := t.Generation + 1
		claimed, wk, err := m.claimTaskLocked(ls, RoleCoordinator, ClaimTaskRequest{
			SwarmID:  ls.aggregate.SwarmID(),
			TaskName: t.Name,
			Assignee: chosenName,
		}, deferPersist, fmt.Sprintf("auto-dispatched newly unlocked task %q", t.Name), 0, false)
		if err != nil {
			if errors.Is(err, ErrClaimOutcomeUnknown) {
				m.taskResources.SetQuota(resources.Scope{SwarmID: ls.swarmID, TaskName: t.Name, Generation: quotaGeneration}, quotaReservation)
				busyWorkers[chosenName] = true
			} else {
				quotaReservation.Release(false)
			}
			ls.setReadyDispatchErrLocked(t.Name, "claim failed: "+err.Error())
			continue
		}
		if quotaReservation != nil {
			m.taskResources.SetQuota(resources.Scope{SwarmID: ls.swarmID, TaskName: claimed.Name, Generation: claimed.Generation}, quotaReservation)
		}
		if curChosen := ls.aggregate.Member(chosenName); curChosen != nil && !switched && curChosen.HorizontalSwitches != 0 && memberUsesLocalAIMDQuota(curChosen) {
			if next, rErr := ls.aggregate.ResetMemberHorizontalSwitches(lifecycle.ObserveMemberModel(curChosen)); rErr == nil {
				*curChosen = *next
			}
			ls.dirtySet.MarkMember(chosenName)
		}
		busyWorkers[chosenName] = true
		if wk != nil {
			wakes = append(wakes, *wk)
		}
	}
	if !deferPersist && len(wakes) > 0 {
		m.scheduleDirtyFlushLocked(ls)
	}
	return wakes
}

func (ls *liveSwarm) setReadyDispatchErrLocked(taskName, reason string) {
	if ls == nil || taskName == "" || reason == "" {
		return
	}
	if ls.readyDispatchErr == nil {
		ls.readyDispatchErr = make(map[string]string)
	}
	ls.readyDispatchErr[taskName] = reason
}

func (m *Manager) acquireStartQuotaForDispatchLocked(
	ls *liveSwarm,
	chosen *MemberRecord,
	taskName string,
	fallbackMinRank int,
	requireAnyQuotaCtrl bool,
) (res *resources.QuotaReservation, switched, blocked bool) {
	if m == nil || ls == nil || chosen == nil || !memberUsesLocalAIMDQuota(chosen) {
		return nil, false, false
	}
	var bid, fam string
	var hasTaper bool
	if m.dynamicModel != nil {
		var tBid, tFam string
		tBid, tFam, hasTaper = m.dynamicModel.preparedStartQuotaTargetLocked(ls, chosen.Name, taskName, chosen.Name)
		if hasTaper {
			if m.bucketCtrl == nil && m.quotaCtrl == nil {
				return nil, false, false
			}
			bid, fam = tBid, tFam
		}
	}
	if !hasTaper {
		hasQuota := m.bucketCtrl != nil
		if requireAnyQuotaCtrl {
			hasQuota = m.bucketCtrl != nil || m.quotaCtrl != nil
		}
		if !hasQuota {
			_, _ = m.maybeAnnealEligibleWorkerLocked(ls, chosen, taskName, fallbackMinRank)
			return nil, false, false
		}
		var blk bool
		bid, fam, switched, blk = m.gateWorkerBucketForDispatchLocked(ls, chosen, taskName)
		if blk {
			return nil, switched, true
		}
	}
	quotaFamily := fam
	if fam != "google" && fam != "anthropic" {
		quotaFamily = ""
	}
	quotaRes, quotaErr := resources.ReserveQuota(bid, quotaFamily, UsesVerifierReserve(chosen.QuotaClass, chosen.Role), m.bucketCtrl.admission(), m.quotaCtrl.admission())
	if quotaErr != nil {
		if m.bucketCtrl != nil && bid != "" {
			m.bucketCtrl.MarkDeferredBucket(bid)
		}
		if m.quotaCtrl != nil && quotaFamily != "" {
			m.quotaCtrl.MarkDeferred(quotaFamily)
		}
		return nil, switched, true
	}
	return quotaRes, switched, false
}

func (m *Manager) runPostSettlementAutoDispatch(ls *liveSwarm) {
	if m == nil || ls == nil || m.closing.Load() || !ls.active.Load() {
		return
	}
	if m.dynamicModel != nil {
		m.dynamicModel.preEvaluateReadyTasks(ls)
	}
	ls.dispatchMu.Lock()
	ls.mu.Lock()
	var dWakes []wakeRequest
	if ls.active.Load() && ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive && ls.aggregate.AutoDispatch() {
		dWakes = m.autoDispatchUnlockedLocked(ls, true)
		if len(dWakes) > 0 || ls.aggregate.Paused() {
			m.scheduleDirtyFlushLocked(ls)
		}
	}
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	ls.dispatchMu.Unlock()
	m.runPostUnlockEffects(eff)
	if len(dWakes) > 0 {
		m.scheduleActiveConvsSync()
		for _, wk := range dWakes {
			m.waker.ScheduleEvent(wk)
		}
	}
}

func (ls *liveSwarm) hasWaitingPathTasksLocked() bool {
	if ls == nil || !ls.aggregate.Hydrated() {
		return false
	}
	for _, t := range ls.aggregate.Tasks() {
		if t != nil && t.Status == TaskStatusWaitingPaths && t.PendingReclaim != nil {
			return true
		}
	}
	return false
}

// drainWaitingPathsLocked attempts to reclaim any TaskStatusWaitingPaths tasks in
// ls (writer-preferred) whose conflicting readers/writers have released.
func (m *Manager) drainWaitingPathsLocked(ls *liveSwarm, deferPersist bool) []wakeRequest {
	if ls == nil || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() || !ls.hasWaitingPathTasksLocked() {
		return nil
	}
	var wakes []wakeRequest
	taskOrder := slices.Clone(ls.aggregate.TaskOrder())
	for _, tn := range taskOrder {
		t := ls.aggregate.Task(tn)
		if t == nil || t.Status != TaskStatusWaitingPaths || t.PendingReclaim == nil {
			continue
		}
		if ls.aggregate.TaskOperationToken(tn) != 0 {
			continue
		}
		pr := *t.PendingReclaim
		guided := guidedReviewEnabledForSwarm(ls)
		if m.reworkAssigneeUnavailableLocked(ls, t, pr.Assignee) {
			if idle := m.findIdleReworkWorkerLocked(ls, t, pr.Assignee); idle != nil {
				updated, updateErr := ls.aggregate.ReroutePendingReclaim(tn, lifecycle.VersionOf(t), idle.Name, guided)
				if updateErr != nil {
					continue
				}
				t = updated
				pr = *updated.PendingReclaim
			} else {
				_ = m.deferRejectedTaskReadyLocked(ls, t, pr.Caller, pr.Reason, time.Now().UTC(), 0)
				continue
			}
		}
		am := ls.aggregate.Member(pr.Assignee)
		if am == nil || am.State == MemberStateKilled {
			now := time.Now().UTC()
			updated, updateErr := ls.aggregate.AbandonPendingReclaim(tn, lifecycle.VersionOf(t), now)
			if updateErr != nil {
				continue
			}
			t = updated
			ls.dirtySet.MarkMeta()
			ls.dirtySet.MarkTask(tn)
			if m != nil && m.pathIndex != nil {
				m.pathIndex.ReleaseTask(ls.aggregate.SwarmID(), tn)
				m.notifyWorkspaceLeaseChanged(ls.aggregate.SwarmID(), ls.aggregate.WorkspaceURIs())
			}
			continue
		}
		leaseHeld := false
		if !memberBypassesLocalPathIndex(am) && m != nil && m.pathIndex != nil && (len(t.OwnedPaths) > 0 || len(t.ReadPaths) > 0) {
			conflict, pErr := m.pathIndex.TryAcquire(ls.aggregate.WorkspaceURIs(), ls.buildPathLeaseReqLocked(t, pr.Assignee))
			if pErr != nil || conflict != nil {
				continue
			}
			leaseHeld = true
			m.notifyWorkspaceLeaseChanged(ls.aggregate.SwarmID(), ls.aggregate.WorkspaceURIs())
		}
		updated, updateErr := ls.aggregate.PrepareTaskReclaim(tn, lifecycle.VersionOf(t), 0, guided)
		if updateErr != nil {
			continue
		}
		t = updated
		_, wk, cErr := m.claimTaskLocked(ls, RoleCoordinator, ClaimTaskRequest{
			SwarmID:   ls.aggregate.SwarmID(),
			TaskName:  tn,
			Assignee:  pr.Assignee,
			Witnesses: pr.Witnesses,
		}, deferPersist, pr.Reason, 0, leaseHeld)
		if cErr != nil {
			continue
		}
		if wk != nil {
			wakes = append(wakes, *wk)
		}
	}
	return wakes
}

// hasIndependentReworkWitnessRLocked reports whether selectIndependentReworkWitnessesLocked
// can pick at least one disjoint witness for assignee without mutating ls.witnessRR,
// attaching lazy pool verifiers, or queuing post-unlock effects (safe under ls.mu.RLock).
func (m *Manager) hasIndependentReworkWitnessRLocked(ls *liveSwarm, rec *TaskRecord, assignee string) bool {
	if ls == nil || !ls.aggregate.Hydrated() || assignee == "" {
		return false
	}
	am := ls.aggregate.Member(assignee)
	if am == nil || am.State == MemberStateKilled {
		return false
	}
	if rec != nil {
		for _, wn := range rec.RequiredWitnesses {
			if wn == assignee || (ls.depth > 0 && wn == RoleCoordinator) {
				continue
			}
			wm := ls.aggregate.Member(wn)
			if wm == nil || wm.State == MemberStateKilled || wm.Role == RolePlanner || IsAttenuatedSubRole(wm.Role) {
				continue
			}
			if ls.isCrossTreeWitnessDisjointLocked(wn, wm.PublicID, wm.ConversationID, am) {
				return true
			}
		}
	}
	var verifiers []*MemberRecord
	for _, mem := range ls.aggregate.Members() {
		if mem == nil || mem.Role != RoleVerifier || mem.State == MemberStateKilled || mem.Name == assignee {
			continue
		}
		if ls.isCrossTreeWitnessDisjointLocked(mem.Name, mem.PublicID, mem.ConversationID, am) {
			verifiers = append(verifiers, mem)
		}
	}
	strategy := strings.ToLower(strings.TrimSpace(ls.aggregate.DefaultWitnessStrategy()))
	normFamily := func(fam, label, enum, req string) string {
		if fam == "" {
			fam = inferModelFamily(label, enum, req)
		}
		fam = strings.ToLower(strings.TrimSpace(fam))
		if fam == "" {
			return "other"
		}
		return fam
	}
	if len(verifiers) == 0 {
		if lin := ls.aggregate.Lineage(); lin != nil && ls.treeTracker != nil && lin.VerifierPoolSwarmID != "" {
			for _, pv := range ls.treeTracker.ListPoolVerifiers(lin.VerifierPoolSwarmID) {
				if pv.Name == "" || ls.aggregate.EnrollmentReserved(pv.Name) {
					continue
				}
				if strings.TrimSpace(pv.ForkRootConvID) != "" || strings.TrimSpace(pv.ForkSourceConvID) != "" {
					continue
				}
				if !ls.isCrossTreeWitnessDisjointLocked(pv.Name, pv.PublicID, pv.ConvID, am) {
					continue
				}
				if strategy == "cross_family" && normFamily(pv.ModelFamily, pv.ModelLabel, pv.ModelEnum, pv.ModelRequested) == "auto" {
					continue
				}
				return true
			}
		}
		if ls.depth == 0 && assignee != RoleCoordinator {
			cm := ls.aggregate.Member(RoleCoordinator)
			return cm != nil && cm.State != MemberStateKilled && cm.Role != RolePlanner &&
				!IsAttenuatedSubRole(cm.Role) && ls.isCrossTreeWitnessDisjointLocked(RoleCoordinator, cm.PublicID, cm.ConversationID, am)
		}
		return false
	}
	if strategy != "cross_family" {
		return true
	}
	hasNonAuto := false
	hasHealthyNonFallbackAnth := false
	for _, vm := range verifiers {
		fam := normFamily(vm.ModelFamily, vm.ModelLabel, vm.ModelEnum, vm.ModelRequested)
		if fam == "auto" {
			continue
		}
		hasNonAuto = true
		if fam == "anthropic" && !vm.FallbackFrom3P {
			hasHealthyNonFallbackAnth = true
		}
	}
	if !hasNonAuto {
		return false
	}
	if ls.aggregate.RequireStrictCrossFamily() {
		anthExhausted := m != nil && m.bucketCtrl != nil && m.bucketCtrl.IsFamilyExhausted("anthropic")
		if anthExhausted || !hasHealthyNonFallbackAnth {
			return false
		}
	}
	return true
}

// Reclaim decisions are rechecked after an unlock and when a path wait ends.
// A member's model may have changed since the previous lease.
func (m *Manager) reworkAssigneeUnavailableLocked(ls *liveSwarm, rec *TaskRecord, name string) bool {
	mem := ls.aggregate.Member(name)
	return ls.memberHasActiveTaskLeaseLocked(name, rec.Name) || m.checkObligationLocked(ls, mem, rec) != nil ||
		(mem != nil && !guideForTask(mem, rec).Allowed)
}

// Speculative pre-evaluation runs under ls.mu.RLock and must not mutate
// witness or pool state.
func (m *Manager) peekIdleReworkWorkerRLocked(ls *liveSwarm, rec *TaskRecord, excludeMember string) *MemberRecord {
	return m.bestIdleReworkWorkerLocked(ls, rec, excludeMember, func(name string) bool {
		_, hasKey, err := ls.vault.PublicKey(name)
		return err == nil && hasKey && m.hasIndependentReworkWitnessRLocked(ls, rec, name)
	})
}

// Share the same ranking and eligibility between speculative and final rework
// routing. Only the identity and independent-witness checks differ.
func (m *Manager) bestIdleReworkWorkerLocked(ls *liveSwarm, rec *TaskRecord, excludeMember string, canSign func(string) bool) *MemberRecord {
	if m == nil || ls == nil || !ls.aggregate.Hydrated() || rec == nil {
		return nil
	}
	type candidate struct {
		member *MemberRecord
		score  int
	}
	var cands []candidate
	hasDedicatedPool := false
	maxQualRank := 0
	reqRank := CostTierRank(rec.CostTier)
	for _, mem := range ls.aggregate.Members() {
		if mem == nil || !IsDispatchableWorkerRole(mem.Role) || mem.State == MemberStateKilled || mem.State == MemberStateMCPDetached {
			continue
		}
		if m.checkObligationLocked(ls, mem, rec) != nil {
			continue
		}
		if mem.TaskPrefix != "" && strings.HasPrefix(rec.Name, mem.TaskPrefix) {
			hasDedicatedPool = true
		}
		score, eligible := taskRouteScore(mem, rec)
		if !eligible {
			continue
		}
		maxQualRank = max(maxQualRank, memberCostRank(mem))
		if mem.Name == excludeMember || ls.memberHasActiveTaskLeaseLocked(mem.Name, rec.Name) || ls.isReadOnlyWorkerBlockedFromWritableTaskLocked(mem, rec) {
			continue
		}
		cands = append(cands, candidate{mem, score})
	}
	sort.Slice(cands, func(i, j int) bool {
		a, b := cands[i], cands[j]
		wi, wj := a.member.State == MemberStateWaiting, b.member.State == MemberStateWaiting
		if wi != wj {
			return wi
		}
		if a.score != b.score {
			return a.score > b.score
		}
		ri, rj := memberCostRank(a.member), memberCostRank(b.member)
		if ri != rj {
			return ri < rj
		}
		if a.member.KickoffDelivered != b.member.KickoffDelivered {
			return a.member.KickoffDelivered
		}
		return a.member.Name < b.member.Name
	})
	for _, c := range cands {
		mem := c.member
		if mem.TaskPrefix != "" {
			if !strings.HasPrefix(rec.Name, mem.TaskPrefix) {
				continue
			}
		} else if hasDedicatedPool {
			continue
		}
		if reqRank > 0 && maxQualRank >= reqRank && memberCostRank(mem) < reqRank {
			continue
		}
		if m.findOwnedPathConflictForMemberLocked(ls, rec, mem, mem.WorkspaceMode) == nil && canSign(mem.Name) {
			return mem
		}
	}
	return nil
}

// preEvaluateWaitingPaths pre-evaluates pending TaskStatusWaitingPaths reclaims
// strictly off-lock via prepareClaimTask before drainWaitingPathsLocked acquires ls.mu.
func (m *Manager) preEvaluateWaitingPaths(ls *liveSwarm) {
	if m == nil || m.dynamicModel == nil || ls == nil || m.closing.Load() {
		return
	}
	type waitPair struct {
		taskName string
		assignee string
	}
	ls.mu.RLock()
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() || !ls.hasWaitingPathTasksLocked() {
		ls.mu.RUnlock()
		return
	}
	pol := m.dynamicModel.effectivePolicyLocked(ls)
	if b, _ := m.taperBackendLocked(ls); !b.Available() || !isTaperEnabledMode(pol.Mode) || !pol.StartRoutingEnabled {
		ls.mu.RUnlock()
		return
	}
	swarmID := ls.aggregate.SwarmID()
	var pairs []waitPair
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t == nil || t.Status != TaskStatusWaitingPaths || t.PendingReclaim == nil {
			continue
		}
		if ls.aggregate.TaskOperationToken(tn) != 0 {
			continue
		}
		pr := *t.PendingReclaim
		assignee := normalizeMemberName(pr.Assignee)
		if m.reworkAssigneeUnavailableLocked(ls, t, assignee) {
			idle := m.peekIdleReworkWorkerRLocked(ls, t, assignee)
			if idle == nil {
				continue
			}
			assignee = idle.Name
		}
		am := ls.aggregate.Member(assignee)
		if am == nil || am.State == MemberStateKilled {
			continue
		}
		if !memberBypassesLocalPathIndex(am) && m.pathIndex != nil && (len(t.OwnedPaths) > 0 || len(t.ReadPaths) > 0) {
			if conflict, pErr := m.pathIndex.CheckConflict(ls.aggregate.WorkspaceURIs(), ls.buildPathLeaseReqLocked(t, assignee)); pErr != nil || conflict != nil {
				continue
			}
		}
		if m.dynamicModel.needsStartEvalLocked(ls, t, am) &&
			!m.dynamicModel.hasPreparedStartLocked(swarmID, t.Name, assignee, t.Generation) {
			pairs = append(pairs, waitPair{taskName: t.Name, assignee: assignee})
		}
	}
	ls.mu.RUnlock()

	for _, p := range pairs {
		if m.closing.Load() {
			return
		}
		m.dynamicModel.prepareClaimTask(ls, RoleCoordinator, ClaimTaskRequest{
			SwarmID:  swarmID,
			TaskName: p.taskName,
			Assignee: p.assignee,
		})
	}
}

// DrainWaitingPathsForSwarms drains TaskStatusWaitingPaths reclaims (first) and
// AutoDispatch tasks across swarmIDs without holding any parent/child lock nesting.
// Exported for t6b's PruneChildSwarm and deterministic tests.
func (m *Manager) DrainWaitingPathsForSwarms(swarmIDs []string) {
	if m == nil || len(swarmIDs) == 0 || m.closing.Load() {
		return
	}
	seen := make(map[string]struct{}, len(swarmIDs))
	targets := make([]*liveSwarm, 0, len(swarmIDs))
	m.mu.RLock()
	for _, sid := range swarmIDs {
		if sid == "" {
			continue
		}
		if _, dup := seen[sid]; dup {
			continue
		}
		seen[sid] = struct{}{}
		if ls := m.swarms[sid]; ls != nil && ls.active.Load() {
			targets = append(targets, ls)
		}
	}
	m.mu.RUnlock()

	orderSwarmsFairly(targets, m.waitingPathCursor.Add(1)-1, m.isLocalActiveUnderPressure())

	var allWakes []wakeRequest
	anyChanged := false
	for _, ls := range targets {
		if m.closing.Load() {
			return
		}
		if m.dynamicModel != nil {
			m.preEvaluateWaitingPaths(ls)
			m.dynamicModel.preEvaluateReadyTasks(ls)
		}
		ls.dispatchMu.Lock()
		ls.mu.Lock()
		if ls.aggregate.Status() == SwarmStatusActive {
			w1 := m.drainWaitingPathsLocked(ls, false)
			allWakes = append(allWakes, w1...)
			if len(w1) > 0 {
				anyChanged = true
			}
			if ls.aggregate.AutoDispatch() {
				w2 := m.autoDispatchUnlockedLocked(ls, false)
				allWakes = append(allWakes, w2...)
				if len(w2) > 0 {
					anyChanged = true
				}
			}
		}
		eff := ls.takePostUnlockEffectsLocked()
		ls.mu.Unlock()
		ls.dispatchMu.Unlock()
		m.runPostUnlockEffects(eff)
	}
	if anyChanged {
		m.scheduleActiveConvsSync()
	}
	for _, wk := range allWakes {
		m.waker.ScheduleEvent(wk)
	}
}

// scheduleDrainWaitingPathsAndDispatch runs DrainWaitingPathsForSwarms asynchronously
// AFTER releasing both pathLeaseIndex.mu and ls.mu (preventing cross-swarm lock inversion).
func (m *Manager) scheduleDrainWaitingPathsAndDispatch(swarmIDs []string) {
	if m == nil || len(swarmIDs) == 0 || m.closing.Load() {
		return
	}
	cp := slices.Clone(swarmIDs)
	m.asyncWG.Add(1)
	go func() {
		defer m.asyncWG.Done()
		m.DrainWaitingPathsForSwarms(cp)
	}()
}

func (ls *liveSwarm) hasReworkableRejectedTaskLocked() bool {
	if ls == nil || !ls.aggregate.Hydrated() {
		return false
	}
	for _, tn := range ls.aggregate.TaskOrder() {
		if t := ls.aggregate.Task(tn); t != nil && t.Status == TaskStatusRejected && (t.ResolutionDisposition == "" || t.ResolutionDisposition == "retry") {
			return true
		}
	}
	return false
}

func (m *Manager) unlockDownstreamTasksLocked(ls *liveSwarm) []string {
	now := time.Now().UTC()
	unlocked, syncTasks, _, sErr := m.unlockSurgeryDownstreamLocked(ls, now, true)
	if sErr == nil {
		for _, st := range syncTasks {
			if st == nil {
				continue
			}
			ls.dirtySet.MarkTask(st.Name)
			if ls.aggregate.AutoDispatch() && m != nil && m.pathIndex != nil && st.Status == TaskStatusUnclaimed && (len(st.OwnedPaths) > 0 || len(st.ReadPaths) > 0) {
				m.pathIndex.RegisterWaitingTask(ls.aggregate.WorkspaceURIs(), ls.buildPathLeaseReqLocked(st, ""))
			}
		}
		if !ls.hasReworkableRejectedTaskLocked() {
			if bypassed := m.autoBypassDeadBranchesLocked(ls, RoleCoordinator, "", now); len(bypassed) > 0 {
				m.jevEnqueueBypassedLocked(ls, RoleCoordinator, bypassed)
			}
		}
		return unlocked
	}

	var legacyCandidates []*TaskRecord
	for _, tn := range ls.aggregate.TaskOrder() {
		other := ls.aggregate.Task(tn)
		if other == nil {
			continue
		}
		if !other.PlanRegistered {
			legacyCandidates = append(legacyCandidates, other)
			continue
		}
		// Upfront-registered PlannedDependencies tasks unlock locally with ZERO extra GoalStore.Apply writes!
		if other.Status == TaskStatusWaitingDeps {
			pinned, depsReady, pinErr := ls.resolvePinnedDepsLocked(other)
			if pinErr != nil || !depsReady {
				continue
			}
			gatesReady, mismatch := ls.evaluateGateDepsLocked(other)
			next, _, readinessErr := ls.aggregate.RefreshTaskReadiness(other.Name, lifecycle.VersionOf(other), 0, pinned, true, gatesReady, mismatch, now)
			if readinessErr != nil {
				continue
			}
			other = next

			if ls.aggregate.AutoDispatch() && m != nil && m.pathIndex != nil && other.Status == TaskStatusUnclaimed && (len(other.OwnedPaths) > 0 || len(other.ReadPaths) > 0) {
				m.pathIndex.RegisterWaitingTask(ls.aggregate.WorkspaceURIs(), ls.buildPathLeaseReqLocked(other, ""))
			}
			unlocked = append(unlocked, other.Name)
		}
	}
	if len(legacyCandidates) > 0 {
		reg, _ := m.tryRegisterTasksInPlanLocked(ls, legacyCandidates)
		for _, r := range reg {
			unlocked = append(unlocked, r.Name)
		}
	}
	return unlocked
}

func isSurgeryResolveOutcome(outcome string) bool {
	switch strings.ToLower(strings.TrimSpace(outcome)) {
	case "skip", "supersede", "cancel":
		return true
	default:
		return false
	}
}
