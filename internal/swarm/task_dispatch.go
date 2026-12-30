package swarm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/impact"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/taskflow"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/resources"
)

func filterModelsForMemberLocked(ls *liveSwarm, member *MemberRecord, task *TaskRecord, models []lsclient.ModelInfo) ([]lsclient.ModelInfo, []uint8, error) {
	if len(models) == 0 {
		return nil, nil, fmt.Errorf("%w: %s", errNoGuideModel, modelguide.OutcomeHoldUnavailable)
	}
	var work modelguide.Work
	if member != nil && member.Role == RoleVerifier {
		tier := ""
		var hints []string
		if task != nil {
			tier = task.CostTier
			hints = append(hints, task.Name, task.Purpose)
			hints = append(hints, task.OwnedPaths...)
		} else {
			tier = member.CostTier
			hints = append(hints, member.Agent, member.Brief)
		}
		work = modelGuideWork(RoleVerifier, tier, true, hints...)
	} else if task != nil {
		work = modelGuideWork(RoleWorker, task.CostTier, task.ReadOnly, task.RequiredAgent, task.Name, task.Purpose)
	} else if member != nil {
		work = modelGuideWork(member.Role, member.CostTier, false, member.Agent, member.Brief)
	} else {
		work = modelGuideWork(RoleWorker, "", false)
	}
	var opt eligibilityOptions
	if ls != nil {
		opt = ls.eligibilityOptionsForTaskLocked(member, task)
	}
	var baseMem *MemberRecord
	if member != nil {
		cp := *member
		cp.ModelEnum, cp.ModelLabel, cp.ModelRequested, cp.ModelFamily, cp.ProviderFamily = "", "", "", "", ""
		baseMem = &cp
	}
	return guidedCatalogForEligibility(models, work, opt, task, baseMem)
}

func revertMemberModelLocked(ls *liveSwarm, mem, snap *MemberRecord) {
	if ls == nil || mem == nil || snap == nil {
		return
	}
	if reverted, err := ls.aggregate.RestoreMemberModelSnapshot(lifecycle.ObserveEnrollment(mem), snap); err == nil && reverted != nil {
		*mem = *reverted
		ls.dirtySet.MarkMember(mem.Name)
		return
	}
	*mem = *snap
}

// ensureCodexClaimRouteLocked is shared by direct claims, work stealing, and
// quota admission. An empty catalog is rejected whenever the member is ineligible.
func (m *Manager) ensureCodexClaimRouteLocked(ls *liveSwarm, member *MemberRecord, taskName string) (switched, available bool) {
	if member == nil || member.ModelEnum == "" || member.Transport == TransportExec || !m.isCodexMember(member) {
		return false, true
	}
	var task *TaskRecord
	if ls != nil && ls.aggregate.Hydrated() {
		task = ls.aggregate.Task(nonEmpty(sanitizeName(taskName), strings.TrimSpace(taskName)))
	}
	curAllowed := memberEligibilityLocked(ls, member, task).Allowed
	models := m.recoveryModelsSnapshot()
	if len(models) == 0 {
		return false, curAllowed
	}
	if codexCatalogSupportsRoute(models, member.ModelEnum) && curAllowed {
		return false, true
	}
	filtered, _, fErr := filterModelsForMemberLocked(ls, member, task, models)
	if fErr != nil || len(filtered) == 0 {
		return false, false
	}
	pre := cloneMember(member)
	switched, _ = m.tryCascadeMemberModelLocked(ls, member, taskName, filtered)
	if switched && !memberEligibilityLocked(ls, member, task).Allowed {
		revertMemberModelLocked(ls, member, pre)
		return false, false
	}
	return switched, switched
}

func (m *Manager) emitBoardLocked(ls *liveSwarm, kind, action, author, taskName, gateID, channel, intent, rcptHash, head, text string, meta map[string]string, mentions ...string) BoardEntry {
	e, _ := m.appendBoardLocked(ls, BoardEntry{
		Kind: kind, Action: action, Author: author, Mentions: mentions,
		TaskName: taskName, AccordGateID: gateID, Channel: channel, Intent: intent,
		ReceiptHash: nonEmpty(rcptHash, head), Head: head, Text: text, Meta: meta,
	})
	return e
}

func newCommitmentWake(swarmID, memberName string, mem *MemberRecord, seq uint64, reason, prompt string, urgent, fanIn bool) (wakeRequest, bool) {
	if mem == nil || mem.State == MemberStateKilled || mem.ConversationID == "" {
		return wakeRequest{}, false
	}
	return wakeRequest{
		swarmID: swarmID, memberName: memberName, convID: mem.ConversationID, modelEnum: mem.ModelEnum,
		seq: seq, reason: reason, actionPrompt: prompt, urgent: urgent, fanIn: fanIn, commitment: true,
		freshStatus: true,
	}, true
}

func (m *Manager) scheduleDispatchWakes(wakes []wakeRequest, changed bool) {
	if m == nil {
		return
	}
	if changed || len(wakes) > 0 {
		m.scheduleActiveConvsSync()
	}
	for _, wk := range wakes {
		guarded, ok := m.prepareGuardedWake(context.Background(), wk, "dispatch_wake", wk.review || isInferredReviewWake(wk))
		if !ok {
			continue
		}
		if m.waker != nil {
			m.waker.ScheduleEvent(guarded)
		}
	}
}

func (m *Manager) applyAutomaticModelChangeLocked(ls *liveSwarm, mem *MemberRecord, task *TaskRecord, ch lifecycle.AutomaticModelChange, touchMeta bool) (*MemberRecord, error) {
	if ls == nil || mem == nil {
		return nil, errors.New("automatic model change requires swarm and member")
	}
	policySHA := modelguide.EligibilityPolicySHA()
	if policySHA == "" || modelguide.Err() != nil || modelguide.Active() == nil {
		return nil, fmt.Errorf("automatic model change blocked: %s (policy unavailable)", modelguide.OutcomeHoldUnresolvedFacts)
	}
	if exp := strings.TrimSpace(ch.ExpectedPolicySHA); exp != "" && exp != policySHA {
		return nil, fmt.Errorf("automatic model change blocked: eligibility policy_sha256 mismatch")
	}
	cand := candidateMemberWithModel(mem, ch.Enum, ch.Label, ch.Requested)
	if ch.Family != "" {
		cand.ModelFamily = ch.Family
		cand.ProviderFamily = ch.Family
	}
	if ch.Kind == lifecycle.ModelRestore {
		cand.FallbackFrom3P = false
		cand.OriginalModel = ""
	} else if ch.FallbackFrom3P {
		cand.FallbackFrom3P = true
	}
	taskName := ""
	if task != nil {
		taskName = task.Name
	}
	dec := memberEligibilityLocked(ls, &cand, task)
	if !dec.Allowed {
		return nil, checkEligibility(dec, mem.Role)
	}
	if dec.PolicySHA != policySHA {
		return nil, fmt.Errorf("automatic model change blocked: eligibility policy_sha256 mismatch")
	}
	if _, wErr := checkMemberRequiredWitnessesEligibilityLocked(ls, &cand, policySHA); wErr != nil {
		return nil, wErr
	}
	baseMem := *mem
	baseMem.ModelFamily = cand.ModelFamily
	baseMem.ProviderFamily = cand.ProviderFamily
	baseMem.FallbackFrom3P = cand.FallbackFrom3P
	if err := checkMemberModelGuideLocked(ls, &baseMem, taskName, ch.Enum, ch.Label, ch.Requested); err != nil {
		return nil, err
	}
	adv := eligibilityDecisionToAdvice(dec, dec.Advice.Work, dec.Advice.Model)
	ch.ModelGuide = &adv
	ch.PolicySHA = dec.PolicySHA
	ch.ExpectedPolicySHA = policySHA
	ch.EnforceEligibility = true
	prevEnumRaw, prevLabelRaw, prevReqRaw := mem.ModelEnum, mem.ModelLabel, mem.ModelRequested
	next, err := ls.aggregate.AdaptMemberModel(ch)
	if err != nil {
		return nil, err
	}
	if next != nil && m != nil {
		m.OnExperimentModelSwitchLocked(ls, task, next, prevEnumRaw, prevLabelRaw, prevReqRaw, ch.Now)
	}
	ls.dirtySet.MarkMember(mem.Name)
	if touchMeta {
		ls.aggregate.Touch(ch.Now)
		ls.dirtySet.MarkMeta()
	}
	return next, nil
}

func memberModelFamily(mem *MemberRecord) string {
	return normalizedMemberModelFamily(mem.ModelFamily, mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
}

func (m *Manager) gateWorkerBucketForDispatchLocked(ls *liveSwarm, chosen *MemberRecord, taskName string) (bid, fam string, switched, blocked bool) {
	if ls == nil || m == nil || chosen == nil || chosen.Transport == TransportComlink {
		return "", "", false, false
	}
	tk := ls.aggregate.Task(nonEmpty(sanitizeName(taskName), strings.TrimSpace(taskName)))
	preGate := cloneMember(chosen)
	if IsDispatchableWorkerRole(chosen.Role) {
		minRank := 0
		if tk != nil {
			minRank = annealMinRank(tk.CostTier)
		}
		if annealed, _ := m.maybeAnnealEligibleWorkerLocked(ls, chosen, taskName, minRank); annealed {
			if !memberEligibilityLocked(ls, chosen, tk).Allowed {
				revertMemberModelLocked(ls, chosen, preGate)
				return chosen.BucketID, chosen.ModelFamily, false, true
			}
			switched = true
		}
	}
	if changed, available := m.ensureCodexClaimRouteLocked(ls, chosen, taskName); !available {
		if switched {
			revertMemberModelLocked(ls, chosen, preGate)
		}
		return chosen.BucketID, chosen.ModelFamily, false, true
	} else if changed {
		switched = true
	}
	fam, bid = nonEmpty(chosen.ModelFamily, inferModelFamily(chosen.ModelLabel, chosen.ModelEnum, chosen.ModelRequested)), chosen.BucketID
	if bid == "" && m.bucketCtrl != nil && (chosen.ModelEnum != "" || chosen.ModelLabel != "" || chosen.ModelRequested != "") {
		bid = m.bucketCtrl.BucketForModel(nonEmpty(chosen.ModelEnum, chosen.ModelRequested), chosen.ModelLabel)
		next, err := ls.aggregate.SetMemberBucket(lifecycle.ObserveMemberModel(chosen), bid)
		if err != nil {
			return bid, fam, switched, true
		}
		*chosen = *next
	}
	isBucketBlk := func(id string) bool {
		return m.bucketCtrl != nil && id != "" && (m.bucketCtrl.IsBucketFrozen(id) || (!UsesVerifierReserve(chosen.QuotaClass, chosen.Role) && m.bucketCtrl.IsVerifierReserveActive(id)))
	}
	isFamFzn := func(f string) bool { return m.quotaCtrl != nil && isTrackedQuotaFamily(f) && m.quotaCtrl.IsFrozen(f) }
	recent429s, quotaDegraded := 0, false
	if m.bucketCtrl != nil && bid != "" {
		recent429s, quotaDegraded = m.bucketCtrl.Recent429Count(bid), m.bucketCtrl.IsBucketDegradedQuota(bid)
	}
	if !isBucketBlk(bid) && !quotaDegraded && recent429s < 2 && !m.CongestionSnapshot().IsDegraded(chosen.ModelEnum, chosen.ModelLabel) && !isFamFzn(fam) {
		if !memberEligibilityLocked(ls, chosen, tk).Allowed {
			return bid, fam, switched, true
		}
		return bid, fam, switched, false
	}
	var cascOK bool
	if filtered, _, fErr := filterModelsForMemberLocked(ls, chosen, tk, m.recoveryModelsSnapshot()); fErr == nil && len(filtered) > 0 {
		preCasc := cloneMember(chosen)
		cascOK, _ = m.tryCascadeMemberModelLocked(ls, chosen, taskName, filtered)
		if cascOK && !memberEligibilityLocked(ls, chosen, tk).Allowed {
			revertMemberModelLocked(ls, chosen, preCasc)
			cascOK = false
		}
	}
	if cascOK {
		switched = true
		fam, bid = nonEmpty(chosen.ModelFamily, inferModelFamily(chosen.ModelLabel, chosen.ModelEnum, chosen.ModelRequested)), chosen.BucketID
	}
	postBucketBlk, postFamFzn := isBucketBlk(bid), isFamFzn(fam)
	var spillAlias, sEnum, sLabel, sFam, sBid string
	var sRank int
	var spillOK, spillTargetBlk, spillGuideOK bool
	if (postBucketBlk || postFamFzn) && m.quotaCtrl != nil && !m.isCodexMember(chosen) {
		if spillAlias = SpilloverModel(nonEmpty(chosen.ModelRequested, nonEmpty(chosen.ModelEnum, chosen.ModelLabel)), "", m.quotaCtrl); spillAlias != "" {
			if sEnum, sLabel, sFam, sRank, spillOK = CanonicalModelSpec(spillAlias); spillOK && checkModelRankCap(sRank, ls.maxCostTierRankLocked()) == nil {
				if m.bucketCtrl != nil {
					sBid = m.bucketCtrl.BucketForModel(sEnum, sLabel)
				}
				spillCand := candidateMemberWithModel(chosen, sEnum, sLabel, spillAlias)
				if sFam != "" {
					spillCand.ModelFamily, spillCand.ProviderFamily = sFam, sFam
				}
				spillBase := *chosen
				spillBase.ModelFamily, spillBase.ProviderFamily = spillCand.ModelFamily, spillCand.ProviderFamily
				spillTargetBlk = isBucketBlk(sBid)
				spillGuideOK = memberEligibilityLocked(ls, &spillCand, tk).Allowed &&
					checkMemberModelGuideLocked(ls, &spillBase, taskName, sEnum, sLabel, spillAlias) == nil
			} else {
				spillOK = false
			}
		}
	}
	gb, gbErr := taskflow.TryAppEvalGateWorkerBucket(
		true, m.bucketCtrl != nil, m.quotaCtrl != nil, m.isCodexMember(chosen), cascOK,
		postBucketBlk, postFamFzn, m.quotaCtrl != nil && !m.isCodexMember(chosen), spillOK, sBid != "",
		spillTargetBlk, spillGuideOK, isBucketBlk(sBid), isFamFzn(sFam), bid != "", isTrackedQuotaFamily(fam),
	)
	if gbErr != nil {
		return bid, fam, switched, true
	}
	if gb.NeedSpillover {
		prevLabel := nonEmpty(chosen.ModelLabel, nonEmpty(chosen.ModelRequested, "default"))
		next, err := m.applyAutomaticModelChangeLocked(ls, chosen, ls.aggregate.Task(taskName), lifecycle.AutomaticModelChange{
			Expected: lifecycle.ObserveMemberModel(chosen), Kind: lifecycle.ModelCascade, Requested: spillAlias, Enum: sEnum,
			Label: sLabel, Family: sFam, CostTier: CostTierFromRank(sRank), BucketID: sBid, UpdateBucket: true, Now: m.nowForLineage().UTC(),
		}, false)
		if err != nil {
			return bid, fam, switched, true
		}
		*chosen, fam, bid, switched = *next, sFam, sBid, true
		m.emitBoardLocked(ls, BoardKindSystem, "model_cascaded", RoleCoordinator, taskName, "", "", "", "", "",
			fmt.Sprintf("Quota-cascaded @%s from %s -> %s (%s): family spillover", chosen.Name, prevLabel, sLabel, sEnum),
			map[string]string{"from_model": prevLabel, "to_model": sLabel, "to_enum": sEnum, "to_alias": spillAlias, "bucket_id": sBid}, chosen.Name)
		if isBucketBlk(bid) || isFamFzn(fam) {
			markDispatchDeferred(m, fam, bid)
			return bid, fam, switched, true
		}
	}
	if gb.PostBlock {
		if gb.MarkBucketDeferred && m.bucketCtrl != nil {
			m.bucketCtrl.MarkDeferredBucket(bid)
		}
		if gb.MarkFamilyDeferred && m.quotaCtrl != nil {
			m.quotaCtrl.MarkDeferred(fam)
		}
		return bid, fam, switched, true
	}
	if !memberEligibilityLocked(ls, chosen, tk).Allowed {
		return bid, fam, switched, true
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
	return ls != nil && ls.aggregate.Hydrated() && mem != nil && t != nil && !t.ReadOnly &&
		ls.aggregate.MemberPriorTaskWasReadOnly(mem.Name) && !(mem.TaskPrefix != "" && strings.HasPrefix(t.Name, mem.TaskPrefix))
}

// hasEligibleWorkerForTaskLocked checks whether any live dispatchable worker meets rank [minRank, maxRankExcl) and task requirements.
func (m *Manager) hasEligibleWorkerForTaskLocked(ls *liveSwarm, members map[string]*MemberRecord, busy map[string]bool, self string, t *TaskRecord, minRank, maxRankExcl int, idleOnly bool) bool {
	for _, w := range members {
		if w == nil || (self != "" && w.Name == self) || !IsDispatchableWorkerRole(w.Role) || w.State == MemberStateKilled || w.State == MemberStateMCPDetached {
			continue
		}
		if idleOnly && (w.State != MemberStateWaiting || busy[w.Name] || (w.TaskPrefix != "" && !strings.HasPrefix(t.Name, w.TaskPrefix))) {
			continue
		}
		r := memberCostRank(w)
		if r >= minRank && (maxRankExcl <= 0 || r < maxRankExcl) && memberMatchesTaskRequirementsLocked(ls, w, t) && m.checkObligationLocked(ls, w, t) == nil {
			return true
		}
	}
	return false
}

func collectBusyWorkersLocked(ls *liveSwarm) map[string]bool {
	busy := make(map[string]bool)
	for _, t := range ls.aggregate.Tasks() {
		if t != nil && t.Status == TaskStatusActive && t.Assignee != "" {
			busy[t.Assignee] = true
		}
	}
	return busy
}

func dispatchStealNow(m *Manager, ls *liveSwarm) time.Time {
	if ls.aggregate.AllowPrefixStealAfterSec() <= 0 {
		return time.Time{}
	}
	if m != nil {
		return m.nowForLineage().UTC()
	}
	return time.Now().UTC()
}

// findAutoDispatchTaskForWorkerLocked returns the best unclaimed ready, non-conflicting task
// eligible for mem (honoring mem.TaskPrefix, dedicated prefix pools, and cost-optimal tier matching
// so cheap tasks route to cheap workers and critical tasks stay reserved for capable tiers).
func (m *Manager) findAutoDispatchTaskForWorkerLocked(ls *liveSwarm, mem *MemberRecord) *TaskRecord {
	if ls == nil || !ls.aggregate.Hydrated() || ls.aggregate.Paused() || mem == nil || !IsDispatchableWorkerRole(mem.Role) || mem.State == MemberStateKilled || mem.State == MemberStateMCPDetached || ls.memberHasActiveTaskLeaseLocked(mem.Name, "") {
		return nil
	}
	myRank, members, busyWorkers, now := memberCostRank(mem), ls.aggregate.Members(), collectBusyWorkersLocked(ls), dispatchStealNow(m, ls)
	var allPrefixes []string
	for _, other := range members {
		if other != nil && IsDispatchableWorkerRole(other.Role) && other.State != MemberStateKilled && other.TaskPrefix != "" && !slices.Contains(allPrefixes, other.TaskPrefix) {
			allPrefixes = append(allPrefixes, other.TaskPrefix)
		}
	}
	var tasks []*TaskRecord
	var elig, isStol, hasQual, hasCheaper []bool
	var scores, reqRanks []int64
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t == nil || !t.PlanRegistered || t.Status != TaskStatusUnclaimed || !ls.taskDepsAndGatesReadyLocked(t) || m.checkObligationLocked(ls, mem, t) != nil {
			continue
		}
		wsMode := mem.WorkspaceMode
		if wsMode == "" {
			wsMode = m.ResolveTaskWorkspaceModeLocked(ls, t, mem.Role, mem.Transport == TransportComlink || strings.TrimSpace(mem.ComlinkPeer) != "").Mode
		}
		if conflict := m.findOwnedPathConflictForMemberLocked(ls, t, mem, wsMode); conflict != nil {
			registerWaitingTaskPathsLocked(m, ls, t, conflict)
			continue
		}
		score, ok := taskRouteScoreLocked(ls, mem, t)
		st := (mem.TaskPrefix != "" && !strings.HasPrefix(t.Name, mem.TaskPrefix)) || (mem.TaskPrefix == "" && slices.ContainsFunc(allPrefixes, func(pfx string) bool { return strings.HasPrefix(t.Name, pfx) }))
		reqRank := CostTierRank(t.CostTier)
		el := ok && !ls.isReadOnlyWorkerBlockedFromWritableTaskLocked(mem, t) && (!st || m.isPrefixTaskStealableLocked(ls, t, now))
		hq, hc := el && reqRank > 0 && myRank < reqRank && m.hasEligibleWorkerForTaskLocked(ls, members, nil, "", t, reqRank, 0, false), el && reqRank > 0 && myRank > reqRank && m.hasEligibleWorkerForTaskLocked(ls, members, busyWorkers, mem.Name, t, reqRank, myRank, true)
		tasks, scores, reqRanks = append(tasks, t), append(scores, int64(score)), append(reqRanks, int64(reqRank))
		elig, isStol, hasQual, hasCheaper = append(elig, el), append(isStol, st), append(hasQual, hq), append(hasCheaper, hc)
	}
	var bestTask *TaskRecord
	var bestScore, bestGap int64 = 0, 999
	var bestStolen bool
	for start := 0; start < len(tasks); start += 1024 {
		end := min(start+1024, len(tasks))
		out, err := taskflow.TryAppFindTaskForWorker(int64(myRank), elig[start:end], scores[start:end], reqRanks[start:end], isStol[start:end], hasQual[start:end], hasCheaper[start:end])
		if err != nil || out.ErrCode != 0 || out.PickedIdx < 0 {
			continue
		}
		if idx := start + int(out.PickedIdx); bestTask == nil || (!out.BestIsStolen && bestStolen) || (out.BestIsStolen == bestStolen && (out.BestScore > bestScore || (out.BestScore == bestScore && reqRanks[idx] > 0 && out.BestGap < bestGap))) {
			bestTask, bestScore, bestGap, bestStolen = tasks[idx], out.BestScore, out.BestGap, out.BestIsStolen
		}
	}
	return bestTask
}

func pickChunkedFariWinner[T any](items []T, chunkSize int, origFn func(T) int, pickFn func([]T) (int64, error)) int {
	var winners []T
	for start := 0; start < len(items); start += chunkSize {
		if idx, err := pickFn(items[start:min(len(items), start+chunkSize)]); err == nil && idx >= 0 {
			winners = append(winners, items[start+int(idx)])
		}
	}
	if len(winners) == 0 {
		return -1
	}
	if len(winners) > 1 {
		if idx, err := pickFn(winners); err == nil && idx >= 0 {
			return origFn(winners[idx])
		}
	}
	return origFn(winners[0])
}

func registerWaitingTaskPathsLocked(m *Manager, ls *liveSwarm, t *TaskRecord, conflict *pathConflict) {
	if m != nil && m.pathIndex != nil && t != nil && (len(t.OwnedPaths) > 0 || len(t.ReadPaths) > 0) {
		m.pathIndex.RegisterWaitingTask(ls.aggregate.WorkspaceURIs(), ls.buildPathLeaseReqLocked(t, ""))
		if conflict != nil {
			m.registerCrossSwarmPathWatcherLocked(ls, t.Name, len(t.OwnedPaths) > 0, conflict)
		}
	}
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
	var pol *AutoPausePolicy
	if meta := ls.aggregate.Metadata(); meta != nil {
		pol = meta.AutoPausePolicy
	}
	if pol == nil || (pol.MaxFailedTasks <= 0 && pol.MaxIssueRatio <= 0 && !pol.PauseOnTamperedRationale) {
		return nil, false
	}
	eff, tamperedTotal := ls.aggregate.EffectiveTaskStats(), 0
	var tamperedGates, reasons []string
	if pol.PauseOnTamperedRationale {
		for gid, acc := range ls.aggregate.Accords().Snapshot() {
			if acc != nil && acc.TamperedRationales > 0 {
				tamperedTotal += acc.TamperedRationales
				tamperedGates = append(tamperedGates, fmt.Sprintf("%s(%d)", gid, acc.TamperedRationales))
			}
		}
	}
	ap, apErr := taskflow.TryAppEvalAutoPause(int64(pol.MaxFailedTasks), int64(eff.Failed), f5FiniteOrZero(pol.MaxIssueRatio), int64(eff.IssueCount), int64(eff.EffectiveTotal), pol.PauseOnTamperedRationale, int64(tamperedTotal))
	if apErr != nil || !ap.Trigger {
		return nil, false
	}
	if ap.FailedTripped {
		reasons = append(reasons, fmt.Sprintf("failed_tasks=%d >= max_failed_tasks=%d", eff.Failed, pol.MaxFailedTasks))
	}
	if ap.RatioTripped {
		reasons = append(reasons, fmt.Sprintf("issue_ratio=%.3f (%d/%d) >= max_issue_ratio=%.3f", ap.Ratio, eff.IssueCount, eff.EffectiveTotal, pol.MaxIssueRatio))
	}
	if ap.TamperTripped {
		slices.Sort(tamperedGates)
		reasons = append(reasons, fmt.Sprintf("tampered_rationales=%d on %s", tamperedTotal, strings.Join(tamperedGates, ",")))
	}
	now := time.Now().UTC()
	if m != nil {
		now = m.nowForLineage().UTC()
	}
	ls.aggregate.SetPaused(true)
	ls.aggregate.Touch(now)
	swarmID, reasonText := ls.aggregate.SwarmID(), strings.Join(reasons, "; ")
	entry := m.emitBoardLocked(ls, BoardKindCommitment, "auto_paused", RoleCoordinator, "", "", DefaultChannelHazards, BoardIntentRequestReply, "", "",
		fmt.Sprintf("@coordinator Auto-paused swarm %s (%s). Inspect issues and resume via nex_task_mutate(action=\"resume\", swarm_wide=true).", swarmID, reasonText),
		map[string]string{"paused": "true", "reason": reasonText, "failed_tasks": strconv.Itoa(eff.Failed), "issue_count": strconv.Itoa(eff.IssueCount), "effective_total": strconv.Itoa(eff.EffectiveTotal), "tampered_accords": strconv.Itoa(tamperedTotal)}, RoleCoordinator)
	ls.dirtySet.MarkMeta()
	if !deferPersist {
		m.scheduleDirtyFlushLocked(ls)
	}
	var wakes []wakeRequest
	if wk, ok := newCommitmentWake(swarmID, RoleCoordinator, ls.aggregate.Member(RoleCoordinator), entry.Seq,
		fmt.Sprintf("auto-pause circuit breaker tripped (%s)", reasonText),
		fmt.Sprintf("- [AUTO-PAUSED] Swarm %s auto-paused by AutoPausePolicy (%s). Inspect failed/blocked tasks or tampered Accords, resolve hazards, and resume via `nex_task_mutate(swarm_id=%q, action=\"resume\", swarm_wide=true)`.", swarmID, reasonText, swarmID),
		true, false); ok {
		wakes = append(wakes, wk)
	}
	return wakes, true
}

type dispatchPrefixNode struct {
	children map[byte]*dispatchPrefixNode
	prefix   string
}

func (n *dispatchPrefixNode) insert(prefix string) {
	cur := n
	for i := 0; i < len(prefix); i++ {
		if cur.children == nil {
			cur.children = make(map[byte]*dispatchPrefixNode, 2)
		}
		nxt := cur.children[prefix[i]]
		if nxt == nil {
			nxt = &dispatchPrefixNode{}
			cur.children[prefix[i]] = nxt
		}
		cur = nxt
	}
	cur.prefix = prefix
}

func (n *dispatchPrefixNode) match(taskName string) (out []string) {
	for cur, i := n, 0; cur != nil && i < len(taskName); i++ {
		if cur = cur.children[taskName[i]]; cur != nil && cur.prefix != "" {
			out = append(out, cur.prefix)
		}
	}
	return out
}

type dispatchWorker struct {
	mem                              *MemberRecord
	bucket                           *dispatchPrefixBucket
	capSet                           map[string]struct{}
	rank                             int
	agent, capKey, modelSig          string
	zeroToken, priorRO, bypassesPath bool
}

func (w *dispatchWorker) hasCaps(req []string) bool {
	return !slices.ContainsFunc(req, func(r string) bool { _, ok := w.capSet[r]; return !ok })
}

type dispatchEquivKey struct {
	rank                         int
	agent, modelSig, capKey      string
	priorRO, zeroToken, bypasses bool
}

type dispatchClass struct {
	key     dispatchEquivKey
	ztPfx   string
	members []*dispatchWorker
	head    int
}

func (c *dispatchClass) nextIdle(busy map[string]bool) *dispatchWorker {
	for ; c.head < len(c.members); c.head++ {
		if w := c.members[c.head]; w.mem != nil && w.mem.State == MemberStateWaiting && !busy[w.mem.Name] {
			return w
		}
	}
	return nil
}

type dispatchPrefixBucket struct {
	prefix  string
	byAgent map[string][]*dispatchClass
	agents  []string
	total   int
}

type dispatchIndex struct {
	prefixTrie                    *dispatchPrefixNode
	qualifyClasses, globalClasses []*dispatchClass
	byPrefix                      map[string]*dispatchPrefixBucket
	prefixedBuckets               []*dispatchPrefixBucket
	hasObligations                bool
	totalIdle                     int
}

func normalizeCaps(rawCaps []string) ([]string, map[string]struct{}) {
	if len(rawCaps) == 0 {
		return nil, nil
	}
	seen, caps := make(map[string]struct{}, len(rawCaps)), make([]string, 0, len(rawCaps))
	for _, raw := range rawCaps {
		if norm := strings.ToLower(strings.TrimSpace(raw)); norm != "" {
			if _, dup := seen[norm]; !dup {
				seen[norm], caps = struct{}{}, append(caps, norm)
			}
		}
	}
	return caps, seen
}

func dispatchEligibilityModelSigLocked(ls *liveSwarm, mem *MemberRecord) string {
	policySHA := modelguide.EligibilityPolicySHA()
	opt := ls.computeEligibilityOptionsLocked(mem, nil, false)
	ps := inheritedProtectedScope(opt.Lineage, opt.ParentScope)
	var b strings.Builder
	b.Grow(192)
	for _, s := range []string{
		policySHA, mem.ModelEnum, mem.ModelLabel, mem.ModelRequested,
		mem.ModelFamily, mem.ProviderFamily, mem.Role, mem.Transport, mem.ComlinkPeer,
		mem.Brief, ps.Risk, strings.Join(ps.Domains, ","),
		strconv.Itoa(opt.SwarmDepth),
		strconv.FormatBool(ps.TouchesML), strconv.FormatBool(ps.Classified),
		strconv.FormatBool(ps.ReadOnly), strconv.FormatBool(ps.MLUnknown),
		strconv.FormatBool(opt.UpstreamDeclared), strconv.FormatBool(mem.FallbackFrom3P),
		strconv.FormatBool(mem.ExplicitModelPin), strconv.FormatBool(isExplorerContext(mem, nil, opt)),
	} {
		b.WriteString(s)
		b.WriteByte('\x00')
	}
	return b.String()
}

func buildDispatchWorker(ls *liveSwarm, mem *MemberRecord) *dispatchWorker {
	caps, capSet := normalizeCaps(mem.CapabilityTags)
	slices.Sort(caps)
	return &dispatchWorker{
		mem: mem, rank: memberCostRank(mem), agent: normalizeAgentArchetype(mem.Agent),
		capKey: strings.Join(caps, "\x00"), capSet: capSet, zeroToken: isZeroTokenExecMember(mem),
		priorRO: ls.aggregate.MemberPriorTaskWasReadOnly(mem.Name), bypassesPath: memberBypassesLocalPathIndex(mem),
		modelSig: dispatchEligibilityModelSigLocked(ls, mem),
	}
}

func upsertDispatchClass(cm map[dispatchEquivKey]*dispatchClass, ek dispatchEquivKey, dw *dispatchWorker, onCreate func(*dispatchClass)) {
	cls := cm[ek]
	if cls == nil {
		cls = &dispatchClass{key: ek}
		cm[ek] = cls
		onCreate(cls)
	}
	cls.members = append(cls.members, dw)
}

func buildDispatchIndex(m *Manager, ls *liveSwarm, members map[string]*MemberRecord, busyWorkers map[string]bool) *dispatchIndex {
	idx := &dispatchIndex{prefixTrie: &dispatchPrefixNode{}, byPrefix: make(map[string]*dispatchPrefixBucket), hasObligations: m.hasObligationsLocked(ls)}
	qMap, seenPfx := make(map[dispatchEquivKey]*dispatchClass), make(map[string]struct{})
	var idle []*dispatchWorker
	for _, mem := range members {
		if mem == nil || !IsDispatchableWorkerRole(mem.Role) || mem.State == MemberStateKilled || mem.State == MemberStateMCPDetached {
			continue
		}
		dw := buildDispatchWorker(ls, mem)
		if mem.TaskPrefix != "" {
			if _, ok := seenPfx[mem.TaskPrefix]; !ok {
				seenPfx[mem.TaskPrefix] = struct{}{}
				idx.prefixTrie.insert(mem.TaskPrefix)
			}
		}
		ztPfx := ""
		if dw.zeroToken {
			ztPfx = mem.TaskPrefix
		}
		qk := dispatchEquivKey{rank: dw.rank, agent: dw.agent, modelSig: dw.modelSig, capKey: dw.capKey, zeroToken: dw.zeroToken}
		if qc := qMap[qk]; qc == nil || qc.ztPfx != ztPfx {
			upsertDispatchClass(qMap, dispatchEquivKey{rank: dw.rank, agent: dw.agent, modelSig: dw.modelSig, capKey: dw.capKey + "\x01" + ztPfx, zeroToken: dw.zeroToken}, dw, func(c *dispatchClass) {
				c.ztPfx = ztPfx
				idx.qualifyClasses = append(idx.qualifyClasses, c)
			})
		} else if idx.hasObligations {
			qc.members = append(qc.members, dw)
		}
		if mem.State == MemberStateWaiting && !busyWorkers[mem.Name] {
			idle = append(idle, dw)
		}
	}
	if idx.totalIdle = len(idle); idx.totalIdle == 0 {
		return idx
	}
	slices.SortFunc(idx.qualifyClasses, func(a, b *dispatchClass) int { return b.key.rank - a.key.rank })
	sort.Slice(idle, func(i, j int) bool {
		if idle[i].rank != idle[j].rank {
			return idle[i].rank < idle[j].rank
		}
		if idle[i].mem.KickoffDelivered != idle[j].mem.KickoffDelivered {
			return idle[i].mem.KickoffDelivered
		}
		return idle[i].mem.Name < idle[j].mem.Name
	})
	type pfxAgent struct{ pfx, agent string }
	classMaps, globalMap := make(map[pfxAgent]map[dispatchEquivKey]*dispatchClass), make(map[dispatchEquivKey]*dispatchClass)
	for _, dw := range idle {
		pfx := dw.mem.TaskPrefix
		b := idx.byPrefix[pfx]
		if b == nil {
			b = &dispatchPrefixBucket{prefix: pfx, byAgent: make(map[string][]*dispatchClass)}
			idx.byPrefix[pfx] = b
			if pfx != "" {
				idx.prefixedBuckets = append(idx.prefixedBuckets, b)
			}
		}
		dw.bucket, b.total = b, b.total+1
		ek, pa := dispatchEquivKey{dw.rank, dw.agent, dw.modelSig, dw.capKey, dw.priorRO, dw.zeroToken, dw.bypassesPath}, pfxAgent{pfx, dw.agent}
		if classMaps[pa] == nil {
			classMaps[pa] = make(map[dispatchEquivKey]*dispatchClass)
		}
		upsertDispatchClass(classMaps[pa], ek, dw, func(cls *dispatchClass) {
			if _, exists := b.byAgent[dw.agent]; !exists {
				b.agents = append(b.agents, dw.agent)
			}
			b.byAgent[dw.agent] = append(b.byAgent[dw.agent], cls)
		})
		upsertDispatchClass(globalMap, ek, dw, func(gc *dispatchClass) { idx.globalClasses = append(idx.globalClasses, gc) })
	}
	return idx
}

const dispatchImpactMaxCandidates = 1024

// dispatchShadowComparatorEnabled gates the second selectDispatchWithFari
// counterfactual replay during live dispatch. Disabled by default after A5
// interleaved benchmarks exceeded the 5% dispatch overhead budget at 8 and 64
// candidates; zero-alloc counter and fast-path classifications remain active and
// unmeasured scored contests emit unknown/unavailable.
var dispatchShadowComparatorEnabled atomic.Bool

func isEligibleDispatchCand(c taskflow.F5DispatchWorkerIn, dw *dispatchWorker) bool {
	return dw != nil && dw.mem != nil && c.IsWaitingUnbusy && c.HasCaps && !c.ZeroTokenBlocked &&
		c.GuideAllowed && !c.RoBlocked && !c.RankBlocked && !c.PathBlocked && c.PfxOk && c.ObligationOk
}

func sameDispatchWorkerPtr(a, b *dispatchWorker) bool {
	var ma, mb *MemberRecord
	if a != nil {
		ma = a.mem
	}
	if b != nil {
		mb = b.mem
	}
	if ma == mb {
		return true
	}
	return ma != nil && mb != nil && ma.Name != "" && ma.Name == mb.Name
}

func sameDispatchWorker(aIdx, bIdx int, candDWs []*dispatchWorker) bool {
	var a, b *dispatchWorker
	if aIdx >= 0 && aIdx < len(candDWs) {
		a = candDWs[aIdx]
	}
	if bIdx >= 0 && bIdx < len(candDWs) {
		b = candDWs[bIdx]
	}
	return sameDispatchWorkerPtr(a, b)
}

func resolveDispatchImpactOutcome(prodS1, prodFinal, baseS1 int, stealable, stage2Built bool, candDWs []*dispatchWorker, baseS2 int) (impact.Disposition, impact.Reason, bool) {
	if prodS1 >= 0 {
		if baseS1 < 0 && stealable {
			return impact.DispositionUnknown, impact.ReasonUnavailable, false
		}
		if sameDispatchWorker(prodFinal, baseS1, candDWs) {
			return impact.DispositionSame, impact.ReasonNoEffect, false
		}
		return impact.DispositionChanged, impact.ReasonDifferent, false
	}
	if stealable && stage2Built && baseS1 < 0 {
		if baseS2 == -2 {
			return 0, 0, true // caller must replay stage 2
		}
		baseS1 = baseS2
	}
	if sameDispatchWorker(prodFinal, baseS1, candDWs) {
		return impact.DispositionSame, impact.ReasonNoEffect, false
	}
	return impact.DispositionChanged, impact.ReasonDifferent, false
}

func classifyDispatchImpact(memStatus impact.DispatchStatus, memScores map[string]int, f5Cands []taskflow.F5DispatchWorkerIn, candDWs []*dispatchWorker, preStealLen int, stealable, stage2Built, isLowCostTask bool, prodS1, prodFinal int) (impact.Disposition, impact.Reason, bool) {
	return classifyDispatchImpactWithMode(memStatus, memScores, f5Cands, candDWs, preStealLen, stealable, stage2Built, isLowCostTask, prodS1, prodFinal, true)
}

func classifyDispatchImpactWithMode(memStatus impact.DispatchStatus, memScores map[string]int, f5Cands []taskflow.F5DispatchWorkerIn, candDWs []*dispatchWorker, preStealLen int, stealable, stage2Built, isLowCostTask bool, prodS1, prodFinal int, shadowCompare bool) (impact.Disposition, impact.Reason, bool) {
	if !memStatus.Scored {
		return memStatus.Disposition, memStatus.Reason, false
	}
	evalLen := min(len(f5Cands), len(candDWs))
	if !stage2Built {
		evalLen = min(evalLen, preStealLen)
	}
	preStealLen = min(preStealLen, evalLen)
	if evalLen > dispatchImpactMaxCandidates {
		return impact.DispositionUnknown, impact.ReasonUnavailable, false
	}
	var firstElig *dispatchWorker
	var firstBonus, maxBlockedBonus float64
	var hasSecond, hasBonus, hasBonusDiff, hasBlocked, hasBlockedBonus bool
	for i := range evalLen {
		c, dw := f5Cands[i], candDWs[i]
		if dw == nil || dw.mem == nil {
			continue
		}
		if !isEligibleDispatchCand(c, dw) {
			if c.IsWaitingUnbusy {
				hasBlocked = true
				if c.MemBonus != 0 && (!hasBlockedBonus || c.MemBonus > maxBlockedBonus) {
					maxBlockedBonus, hasBlockedBonus = c.MemBonus, true
				}
			}
			continue
		}
		if c.MemBonus != 0 {
			hasBonus = true
		}
		if firstElig == nil {
			firstElig, firstBonus = dw, c.MemBonus
			continue
		}
		if c.MemBonus != firstBonus {
			hasBonusDiff = true
		}
		if !sameDispatchWorkerPtr(firstElig, dw) {
			hasSecond = true
		}
	}
	if firstElig == nil {
		if hasBlocked {
			return impact.DispositionGuarded, impact.ReasonGuard, false
		}
		return impact.DispositionSkipped, impact.ReasonIneligible, false
	}
	if !hasSecond {
		if hasBlockedBonus && maxBlockedBonus > firstBonus {
			return impact.DispositionGuarded, impact.ReasonGuard, false
		}
		return impact.DispositionSkipped, impact.ReasonIneligible, false
	}
	if len(memScores) == 0 || !hasBonus || !hasBonusDiff {
		return impact.DispositionSame, impact.ReasonNoEffect, false
	}
	if !shadowCompare {
		return impact.DispositionUnknown, impact.ReasonUnavailable, false
	}
	var stackBuf [64]taskflow.F5DispatchWorkerIn
	shadow := stackBuf[:0]
	if evalLen <= len(stackBuf) {
		shadow = stackBuf[:evalLen]
	} else {
		shadow = make([]taskflow.F5DispatchWorkerIn, evalLen)
	}
	copy(shadow, f5Cands[:evalLen])
	for i := range shadow {
		shadow[i].MemBonus = 0
	}
	baseS1, _ := selectDispatchWithFari(shadow[:preStealLen], isLowCostTask)
	disp, reason, needS2 := resolveDispatchImpactOutcome(prodS1, prodFinal, baseS1, stealable, stage2Built, candDWs[:evalLen], -2)
	if needS2 {
		baseS2, _ := selectDispatchWithFari(shadow[:evalLen], isLowCostTask)
		disp, reason, _ = resolveDispatchImpactOutcome(prodS1, prodFinal, baseS1, stealable, stage2Built, candDWs[:evalLen], baseS2)
	}
	return disp, reason, true
}

func selectDispatchWithFari(f5Cands []taskflow.F5DispatchWorkerIn, isLowCostTask bool) (int, int64) {
	if len(f5Cands) == 0 {
		return -1, 8
	}
	var winners []taskflow.F5DispatchWorkerIn
	var bestCode int64 = 8
	for start := 0; start < len(f5Cands); start += 512 {
		end := min(len(f5Cands), start+512)
		chunk := f5Cands[start:end]
		out, err := taskflow.TryAppSelectDispatchWorker(chunk, isLowCostTask)
		if err != nil {
			continue
		}
		if out.PickedIdx >= 0 {
			if p := int(out.PickedIdx); p >= start && p < end && f5Cands[p].OrigIdx == out.PickedIdx {
				winners = append(winners, f5Cands[p])
			} else if idx := slices.IndexFunc(chunk, func(c taskflow.F5DispatchWorkerIn) bool { return c.OrigIdx == out.PickedIdx }); idx >= 0 {
				winners = append(winners, chunk[idx])
			}
		} else if out.MismatchCode > 0 && (bestCode == 8 || out.MismatchCode < bestCode) {
			bestCode = out.MismatchCode
		}
	}
	if len(winners) == 0 {
		return -1, bestCode
	}
	if len(winners) > 1 {
		return selectDispatchWithFari(winners, isLowCostTask)
	}
	return int(winners[0].OrigIdx), 0
}

func (idx *dispatchIndex) hasQualifyingWorker(m *Manager, ls *liveSwarm, t *TaskRecord, reqAgent string, normCaps []string, reqRank int, guideCached func(*MemberRecord, string) modelguide.Advice) bool {
	for _, qc := range idx.qualifyClasses {
		if qc.key.rank < reqRank {
			break
		}
		rep := qc.members[0]
		if (reqAgent != "" && qc.key.agent != reqAgent) || (len(normCaps) > 0 && !rep.hasCaps(normCaps)) ||
			(qc.key.zeroToken && reqAgent == "" && len(normCaps) == 0 && (qc.ztPfx == "" || !strings.HasPrefix(t.Name, qc.ztPfx))) ||
			!guideCached(rep.mem, qc.key.modelSig).Allowed {
			continue
		}
		if !idx.hasObligations || slices.ContainsFunc(qc.members, func(qw *dispatchWorker) bool { return m.checkObligationLocked(ls, qw.mem, t) == nil }) {
			return true
		}
	}
	return false
}

func markDispatchDeferred(m *Manager, family, bucketID string) {
	if m != nil {
		m.quotaCtrl.MarkDeferred(family)
		m.bucketCtrl.MarkDeferredBucket(bucketID)
	}
}

func recordDispatchMismatchCodeLocked(ls *liveSwarm, t *TaskRecord, guideReason string, code int64) {
	msg := nonEmpty(map[int64]string{
		1: "blocked by owned_paths conflict",
		2: "no idle waiting worker matches task_prefix",
		3: fmt.Sprintf("no idle waiting worker meets cost_tier %q", t.CostTier),
		4: "writable task blocked on read-only idle workers",
		5: "no available worker satisfies the pinned obligation policy",
		6: "model guide excluded idle workers: " + guideReason,
		7: "no idle waiting worker matches required_agent/capability_tags",
	}[code], "no eligible idle waiting worker available")
	ls.setReadyDispatchErrLocked(t.Name, msg)
}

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
	busyWorkers := collectBusyWorkersLocked(ls)
	for tn := range ls.readyDispatchErr {
		if t := ls.aggregate.Task(tn); t == nil || t.Status != TaskStatusUnclaimed {
			delete(ls.readyDispatchErr, tn)
		}
	}
	idx := buildDispatchIndex(m, ls, ls.aggregate.Members(), busyWorkers)
	if idx.totalIdle == 0 {
		return nil
	}
	now, wakes, guideCache := dispatchStealNow(m, ls), []wakeRequest(nil), make(map[string]modelguide.Advice, 8)
	for _, tn := range slices.Clone(ls.aggregate.TaskOrder()) {
		t := ls.aggregate.Task(tn)
		if t == nil || !t.PlanRegistered || t.Status != TaskStatusUnclaimed || ls.aggregate.TaskOperationToken(t.Name) != 0 || !ls.taskDepsAndGatesReadyLocked(t) {
			continue
		}
		clear(guideCache)
		if chosenDW, reqRank := m.selectDispatchWorkerForTaskLocked(ls, t, idx, busyWorkers, guideCache, now); chosenDW != nil {
			if wk, claimed := m.claimDispatchedTaskLocked(ls, t, chosenDW, reqRank, busyWorkers, deferPersist); claimed && wk != nil {
				wakes = append(wakes, *wk)
			}
		}
	}
	if !deferPersist && len(wakes) > 0 {
		m.scheduleDirtyFlushLocked(ls)
	}
	return wakes
}

func (m *Manager) isWorkerBlockedByLocalCap(mem *MemberRecord) bool {
	if mem == nil || m == nil || m.localActive == nil {
		return false
	}
	if mem.Transport == TransportComlink || strings.TrimSpace(mem.ComlinkPeer) != "" {
		return false
	}
	if !isLocalActiveConvEligible(mem.ConversationID, mem.Transport) {
		return false
	}
	maxLoc := m.maxLocalActiveLimit()
	return maxLoc > 0 && m.localActive.Count() >= maxLoc
}

func (m *Manager) nextEligibleIdle(cls *dispatchClass, busy map[string]bool) *dispatchWorker {
	if cls == nil {
		return nil
	}
	if first := cls.nextIdle(busy); first != nil && !m.isWorkerBlockedByLocalCap(first.mem) {
		return first
	}
	for i := cls.head; i < len(cls.members); i++ {
		if w := cls.members[i]; w.mem != nil && w.mem.State == MemberStateWaiting && !busy[w.mem.Name] && !m.isWorkerBlockedByLocalCap(w.mem) {
			return w
		}
	}
	return nil
}

func (m *Manager) selectDispatchWorkerForTaskLocked(ls *liveSwarm, t *TaskRecord, idx *dispatchIndex, busyWorkers map[string]bool, guideCache map[string]modelguide.Advice, now time.Time) (*dispatchWorker, int) {
	guideCached := func(mem *MemberRecord, modelSig string) modelguide.Advice {
		if a, ok := guideCache[modelSig]; ok {
			return a
		}
		a := ls.guideForTaskLocked(mem, t)
		guideCache[modelSig] = a
		return a
	}
	reqAgent, matchedPrefixes := normalizeAgentArchetype(t.RequiredAgent), idx.prefixTrie.match(t.Name)
	normCaps, _ := normalizeCaps(t.CapabilityTags)
	hasDedicatedPool, reqRank := len(matchedPrefixes) > 0, CostTierRank(t.CostTier)
	requireQualifying := reqRank > 0 && idx.hasQualifyingWorker(m, ls, t, reqAgent, normCaps, reqRank, guideCached)
	isLowCostTask, stealable := reqRank == 1 || reqRank == 2 || (reqRank == 0 && t.ReadOnly), m.isPrefixTaskStealableLocked(ls, t, now)
	var localPathChecked, localConflict bool
	var idleSamples []*dispatchWorker
	for _, gc := range idx.globalClasses {
		if cur := m.nextEligibleIdle(gc, busyWorkers); cur != nil {
			idleSamples = append(idleSamples, cur)
		}
	}
	rec := m.Impact()
	if rec != nil && (ls == nil || !ls.aggregate.Hydrated()) {
		rec = nil
	}
	memScores, memStatus := m.memroutingDispatchScoresWithStatusLocked(ls, t, idleSamples)
	if rec != nil && !memStatus.Scored {
		if memStatus.Reason == impact.ReasonOff {
			rec = nil
		} else if memStatus.Reason == impact.ReasonIneligible && (isBenchmarkJevEnv() ||
			isBenchmarkSoakTitle(ls.aggregate.Title()) ||
			m.classifySwarmDecisionTrafficLocked(ls) != DecisionTrafficSourceLive) {
			rec = nil
		}
	}
	var f5Cands []taskflow.F5DispatchWorkerIn
	var candDWs []*dispatchWorker
	var guideReason string
	hasAgentMismatch := false
	addEmptyCand := func() {
		// Record agent mismatch explicitly without inserting a synthetic nil candidate into f5Cands.
		hasAgentMismatch = true
	}
	evalClass := func(cls *dispatchClass, prefixMatched bool, pfxLen int, pfxOK bool) {
		first := m.nextEligibleIdle(cls, busyWorkers)
		if first == nil {
			return
		}
		advice := guideCached(first.mem, cls.key.modelSig)
		if !advice.Allowed {
			guideReason = advice.Reason
		}
		pathBlk := false
		if !first.bypassesPath {
			if !localPathChecked {
				localPathChecked = true
				wsMode := first.mem.WorkspaceMode
				if wsMode == "" {
					wsMode = m.ResolveTaskWorkspaceModeLocked(ls, t, first.mem.Role, first.mem.Transport == TransportComlink || strings.TrimSpace(first.mem.ComlinkPeer) != "").Mode
				}
				if c := m.findOwnedPathConflictLocked(ls, t, wsMode); c != nil {
					localConflict = true
					registerWaitingTaskPathsLocked(m, ls, t, c)
				}
			}
			pathBlk = localConflict
		}
		norm := func(cand *dispatchWorker, obOK bool) (taskflow.F5DispatchWorkerIn, error) {
			return taskflow.TryAppNormalizeEvalClassCand(
				int64(len(candDWs)), int64(pfxLen), int64(advice.Score), int64(cls.key.rank),
				f5FiniteOrZero(float64(memScores[memroutingModelToken(cand.mem)])), cand.mem.KickoffDelivered, int64(len(candDWs)),
				len(normCaps) > 0, first.hasCaps(normCaps), cls.key.zeroToken, reqAgent == "", prefixMatched,
				advice.Allowed, t.ReadOnly, cls.key.priorRO, requireQualifying, int64(reqRank), pathBlk, pfxOK, obOK, isLowCostTask,
			)
		}
		nc, err := norm(first, true)
		if err != nil {
			return
		}
		if !idx.hasObligations || !nc.HasCaps || nc.ZeroTokenBlocked || !nc.GuideAllowed || nc.RoBlocked || nc.RankBlocked || nc.PathBlocked || !nc.PfxOk {
			f5Cands, candDWs = append(f5Cands, nc), append(candDWs, first)
			return
		}
		for i := cls.head; i < len(cls.members); i++ {
			if dw := cls.members[i]; dw.mem != nil && dw.mem.State == MemberStateWaiting && !busyWorkers[dw.mem.Name] && !m.isWorkerBlockedByLocalCap(dw.mem) {
				obOK := m.checkObligationLocked(ls, dw.mem, t) == nil
				if c2, err := norm(dw, obOK); err == nil {
					f5Cands, candDWs = append(f5Cands, c2), append(candDWs, dw)
				}
				if obOK {
					break
				}
			}
		}
	}
	evalBucket := func(b *dispatchPrefixBucket, prefixMatched bool, pfxLen int) {
		if b == nil || b.total == 0 {
			return
		}
		if reqAgent != "" {
			classes := b.byAgent[reqAgent]
			if classes == nil || len(b.agents) > 1 {
				addEmptyCand()
			}
			for _, cls := range classes {
				evalClass(cls, prefixMatched, pfxLen, true)
			}
			return
		}
		for _, ak := range b.agents {
			for _, cls := range b.byAgent[ak] {
				evalClass(cls, prefixMatched, pfxLen, true)
			}
		}
	}
	for i := len(matchedPrefixes) - 1; i >= 0; i-- {
		evalBucket(idx.byPrefix[matchedPrefixes[i]], true, len(matchedPrefixes[i]))
	}
	if !hasDedicatedPool || stealable {
		evalBucket(idx.byPrefix[""], false, -1)
	}
	preStealLen := len(f5Cands)
	stage1ChosenIdx, misCode := selectDispatchWithFari(f5Cands, isLowCostTask)
	chosenIdx := stage1ChosenIdx
	stage2Built := false
	if stealable && chosenIdx < 0 {
		stage2Built = true
		for _, b := range idx.prefixedBuckets {
			if !slices.Contains(matchedPrefixes, b.prefix) {
				evalBucket(b, false, -2)
			}
		}
		chosenIdx, misCode = selectDispatchWithFari(f5Cands, isLowCostTask)
	}
	if rec != nil {
		disp, reason, _ := classifyDispatchImpactWithMode(memStatus, memScores, f5Cands, candDWs, preStealLen, stealable, stage2Built, isLowCostTask, stage1ChosenIdx, chosenIdx, dispatchShadowComparatorEnabled.Load())
		rec.Record(impact.SurfaceDispatch, disp, reason)
	}
	if chosenIdx >= 0 && chosenIdx < len(candDWs) && candDWs[chosenIdx] != nil {
		return candDWs[chosenIdx], reqRank
	}
	if !stealable && (hasDedicatedPool || len(idx.prefixedBuckets) > 0) {
		for _, gc := range idx.globalClasses {
			cur := m.nextEligibleIdle(gc, busyWorkers)
			if cur == nil {
				continue
			}
			if reqAgent != "" && gc.key.agent != reqAgent {
				addEmptyCand()
				continue
			}
			if (cur.mem.TaskPrefix == "" && !hasDedicatedPool) || (cur.mem.TaskPrefix != "" && strings.HasPrefix(t.Name, cur.mem.TaskPrefix)) {
				continue
			}
			evalClass(gc, false, 0, false)
		}
		_, misCode = selectDispatchWithFari(f5Cands, isLowCostTask)
	}
	if hasAgentMismatch && misCode == 8 {
		misCode = 7
	}
	recordDispatchMismatchCodeLocked(ls, t, guideReason, misCode)
	return nil, reqRank
}

func (m *Manager) claimDispatchedTaskLocked(ls *liveSwarm, t *TaskRecord, chosenDW *dispatchWorker, reqRank int, busyWorkers map[string]bool, deferPersist bool) (*wakeRequest, bool) {
	chosen := chosenDW.mem
	chosenName := chosen.Name
	if ls.treeTracker != nil && ls.treeTracker.ConcurrentActiveCount() >= ls.treeTracker.ConcurrentActiveLimit() {
		markDispatchDeferred(m, "", "")
		return nil, false
	}
	if m != nil && m.isWorkerBlockedByLocalCap(chosen) {
		markDispatchDeferred(m, chosen.ModelFamily, chosen.BucketID)
		return nil, false
	}
	prevChosenModel := nonEmpty(chosen.ModelEnum, nonEmpty(chosen.ModelRequested, chosen.ModelLabel))
	quotaReservation, switched, blocked := m.acquireStartQuotaForDispatchLocked(ls, chosen, t.Name, reqRank, true)
	if blocked {
		return nil, false
	}
	quotaGeneration := t.Generation + 1
	claimed, wk, err := m.claimTaskLocked(ls, RoleCoordinator, ClaimTaskRequest{SwarmID: ls.aggregate.SwarmID(), TaskName: t.Name, Assignee: chosenName}, deferPersist, fmt.Sprintf("auto-dispatched newly unlocked task %q", t.Name), 0, false)
	if err != nil {
		if errors.Is(err, ErrClaimOutcomeUnknown) {
			m.taskResources.SetQuota(resources.Scope{SwarmID: ls.swarmID, TaskName: t.Name, Generation: quotaGeneration}, quotaReservation)
			busyWorkers[chosenName] = true
			if chosenDW.bucket != nil {
				chosenDW.bucket.total--
			}
		} else {
			quotaReservation.Release(false)
		}
		ls.setReadyDispatchErrLocked(t.Name, "claim failed: "+err.Error())
		return nil, false
	}
	if quotaReservation != nil {
		m.taskResources.SetQuota(resources.Scope{SwarmID: ls.swarmID, TaskName: claimed.Name, Generation: claimed.Generation}, quotaReservation)
	}
	if curChosen := ls.aggregate.Member(chosenName); curChosen != nil {
		if !switched && curChosen.HorizontalSwitches != 0 && memberUsesLocalAIMDQuota(curChosen) {
			if next, rErr := ls.aggregate.ResetMemberHorizontalSwitches(lifecycle.ObserveMemberModel(curChosen)); rErr == nil {
				*curChosen = *next
			}
			ls.dirtySet.MarkMember(chosenName)
		}
		if m.resolveTelemetryStore() != nil {
			m.RecordRouteDecisionSnapshot(m.captureClaimRouteSnapshotLocked(ls, RouteEntryAutoDispatch, claimed, curChosen, prevChosenModel, switched, "", false, "", ""))
		}
	}
	busyWorkers[chosenName] = true
	if chosenDW.bucket != nil {
		chosenDW.bucket.total--
	}
	return wk, true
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

func (m *Manager) acquireStartQuotaForDispatchLocked(ls *liveSwarm, chosen *MemberRecord, taskName string, fallbackMinRank int, requireAnyQuotaCtrl bool) (res *resources.QuotaReservation, switched, blocked bool) {
	if m == nil || ls == nil || chosen == nil || !memberUsesLocalAIMDQuota(chosen) {
		return nil, false, false
	}
	var bid, fam string
	var hasTaper bool
	if m.dynamicModel != nil {
		bid, fam, hasTaper = m.dynamicModel.preparedStartQuotaTargetLocked(ls, chosen.Name, taskName, chosen.Name)
		if hasTaper && m.bucketCtrl == nil && m.quotaCtrl == nil {
			return nil, false, false
		}
	}
	if !hasTaper {
		if !(m.bucketCtrl != nil || (requireAnyQuotaCtrl && m.quotaCtrl != nil)) {
			tk := ls.aggregate.Task(nonEmpty(sanitizeName(taskName), strings.TrimSpace(taskName)))
			pre := cloneMember(chosen)
			if annealed, _ := m.maybeAnnealEligibleWorkerLocked(ls, chosen, taskName, fallbackMinRank); annealed && !memberEligibilityLocked(ls, chosen, tk).Allowed {
				revertMemberModelLocked(ls, chosen, pre)
				return nil, false, true
			}
			return nil, false, false
		}
		if bid, fam, switched, blocked = m.gateWorkerBucketForDispatchLocked(ls, chosen, taskName); blocked {
			return nil, switched, true
		}
	}
	quotaFamily := normalizeQuotaFamily(fam)
	quotaRes, quotaErr := resources.ReserveQuota(bid, quotaFamily, UsesVerifierReserve(chosen.QuotaClass, chosen.Role), m.bucketCtrl.admission(), m.quotaCtrl.admission())
	if quotaErr != nil {
		m.bucketCtrl.MarkDeferredBucket(bid)
		m.quotaCtrl.MarkDeferred(quotaFamily)
		return nil, switched, true
	}
	return quotaRes, switched, false
}

func (m *Manager) runDispatchLockedCycle(ls *liveSwarm, drainPaths, flushAlways, deferPersist bool) ([]wakeRequest, bool) {
	ls.dispatchMu.Lock()
	ls.mu.Lock()
	var wakes []wakeRequest
	changed := false
	if ls.active.Load() && ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive {
		if drainPaths {
			if w1 := m.drainWaitingPathsLocked(ls, deferPersist); len(w1) > 0 {
				wakes, changed = append(wakes, w1...), true
			}
		}
		if ls.aggregate.AutoDispatch() {
			if w2 := m.autoDispatchUnlockedLocked(ls, deferPersist); len(w2) > 0 {
				wakes, changed = append(wakes, w2...), true
			}
		}
		if drainPaths {
			if w3, ch := m.drainReadyPathWatchersLocked(ls); ch || len(w3) > 0 {
				wakes, changed = append(wakes, w3...), true
			}
		}
		if flushAlways && (len(wakes) > 0 || ls.aggregate.Paused()) {
			m.scheduleDirtyFlushLocked(ls)
		}
	}
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	ls.dispatchMu.Unlock()
	m.runPostUnlockEffects(eff)
	return wakes, changed
}

func (m *Manager) runPostSettlementAutoDispatch(ls *liveSwarm) {
	if m == nil || ls == nil || m.closing.Load() || !ls.active.Load() {
		return
	}
	m.refreshChildEligibilitySnapshot(ls)
	if m.dynamicModel != nil {
		m.dynamicModel.preEvaluateReadyTasks(ls)
	}
	dWakes, _ := m.runDispatchLockedCycle(ls, false, true, true)
	m.scheduleDispatchWakes(dWakes, false)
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
	for _, tn := range slices.Clone(ls.aggregate.TaskOrder()) {
		t := ls.aggregate.Task(tn)
		if t == nil || t.Status != TaskStatusWaitingPaths || t.PendingReclaim == nil || ls.aggregate.TaskOperationToken(tn) != 0 {
			continue
		}
		pr, guided := *t.PendingReclaim, guidedReviewEnabledForSwarm(ls)
		if m.reworkAssigneeUnavailableLocked(ls, t, pr.Assignee) {
			idle := m.findIdleReworkWorkerLocked(ls, t, pr.Assignee)
			if idle == nil {
				_ = m.deferRejectedTaskReadyLocked(ls, t, pr.Caller, pr.Reason, time.Now().UTC(), 0)
				continue
			}
			updated, updateErr := ls.aggregate.ReroutePendingReclaim(tn, lifecycle.VersionOf(t), idle.Name, guided)
			if updateErr != nil {
				continue
			}
			t, pr = updated, *updated.PendingReclaim
		}
		am := ls.aggregate.Member(pr.Assignee)
		if am == nil || am.State == MemberStateKilled {
			if _, err := ls.aggregate.AbandonPendingReclaim(tn, lifecycle.VersionOf(t), time.Now().UTC()); err == nil {
				ls.dirtySet.MarkMeta()
				ls.dirtySet.MarkTask(tn)
				_ = m.releaseTaskPathsAndNotifyLocked(ls, tn)
			}
			continue
		}
		leaseHeld := false
		if !memberBypassesLocalPathIndex(am) && m != nil && m.pathIndex != nil && (len(t.OwnedPaths) > 0 || len(t.ReadPaths) > 0) {
			if conflict, pErr := m.pathIndex.TryAcquire(ls.aggregate.WorkspaceURIs(), ls.buildPathLeaseReqLocked(t, pr.Assignee)); pErr != nil || conflict != nil {
				continue
			}
			leaseHeld = true
			m.notifyWorkspaceLeaseChanged(ls.aggregate.SwarmID(), ls.aggregate.WorkspaceURIs())
		}
		if _, err := ls.aggregate.PrepareTaskReclaim(tn, lifecycle.VersionOf(t), 0, guided); err == nil {
			if _, wk, cErr := m.claimTaskLocked(ls, RoleCoordinator, ClaimTaskRequest{SwarmID: ls.aggregate.SwarmID(), TaskName: tn, Assignee: pr.Assignee, Witnesses: pr.Witnesses}, deferPersist, pr.Reason, 0, leaseHeld); cErr == nil && wk != nil {
				wakes = append(wakes, *wk)
			}
		}
	}
	return wakes
}

func (ls *liveSwarm) isEligibleDisjointWitnessLocked(wn, assignee string, am *MemberRecord) bool {
	if wn == assignee || (ls.depth > 0 && wn == RoleCoordinator) {
		return false
	}
	wm := ls.aggregate.Member(wn)
	return wm != nil && wm.State != MemberStateKilled && wm.Role != RolePlanner &&
		!IsAttenuatedSubRole(wm.Role) && ls.isCrossTreeWitnessDisjointLocked(wn, wm.PublicID, wm.ConversationID, am)
}

func normalizedMemberModelFamily(fam, label, enum, req string) string {
	if fam == "" {
		fam = inferModelFamily(label, enum, req)
	}
	if fam = strings.ToLower(strings.TrimSpace(fam)); fam == "" {
		return "other"
	}
	return fam
}

// hasIndependentReworkWitnessRLocked checks whether selectIndependentReworkWitnessesLocked
// can pick at least one disjoint witness without mutating ls.witnessRR or attaching pools.
func (m *Manager) hasIndependentReworkWitnessRLocked(ls *liveSwarm, rec *TaskRecord, assignee string) bool {
	if ls == nil || !ls.aggregate.Hydrated() || assignee == "" {
		return false
	}
	am := ls.aggregate.Member(assignee)
	if am == nil || am.State == MemberStateKilled {
		return false
	}
	if rec != nil && slices.ContainsFunc(rec.RequiredWitnesses, func(wn string) bool {
		return ls.isEligibleDisjointWitnessLocked(wn, assignee, am) && ls.reviewEligibilityLocked(ls.aggregate.Member(wn), rec).Allowed
	}) {
		return true
	}
	var verifiers []*MemberRecord
	for _, mem := range ls.aggregate.Members() {
		if mem != nil && mem.Role == RoleVerifier && mem.State != MemberStateKilled && mem.Name != assignee &&
			ls.isCrossTreeWitnessDisjointLocked(mem.Name, mem.PublicID, mem.ConversationID, am) &&
			ls.reviewEligibilityLocked(mem, rec).Allowed {
			verifiers = append(verifiers, mem)
		}
	}
	strategy := strings.ToLower(strings.TrimSpace(ls.aggregate.DefaultWitnessStrategy()))
	var hasPoolCand, coordElig, hasNonAuto, hasHealthy3P bool
	if len(verifiers) == 0 {
		if lin := ls.aggregate.Lineage(); lin != nil && ls.treeTracker != nil && lin.VerifierPoolSwarmID != "" {
			for _, pv := range ls.treeTracker.ListPoolVerifiers(lin.VerifierPoolSwarmID) {
				pvMem := poolVerifierMemberRecord(pv)
				if pv.Name != "" && !ls.aggregate.EnrollmentReserved(pv.Name) && strings.TrimSpace(pv.ForkRootConvID) == "" &&
					strings.TrimSpace(pv.ForkSourceConvID) == "" && ls.isCrossTreeWitnessDisjointLocked(pv.Name, pv.PublicID, pv.ConvID, am) &&
					ls.reviewEligibilityLocked(&pvMem, rec).Allowed &&
					(strategy != "cross_family" || normalizedMemberModelFamily(pv.ModelFamily, pv.ModelLabel, pv.ModelEnum, pv.ModelRequested) != "auto") {
					hasPoolCand = true
					break
				}
			}
		}
		if ls.depth == 0 {
			coordElig = ls.isEligibleDisjointWitnessLocked(RoleCoordinator, assignee, am) &&
				ls.reviewEligibilityLocked(ls.aggregate.Member(RoleCoordinator), rec).Allowed
		}
	} else {
		for _, vm := range verifiers {
			if fam := memberModelFamily(vm); fam != "auto" {
				hasNonAuto = true
				if Is3PQuotaFamily(fam) && !vm.FallbackFrom3P {
					hasHealthy3P = true
				}
			}
		}
	}
	threePExhausted := m != nil && m.bucketCtrl != nil && m.bucketCtrl.Is3PExhausted()
	ok, err := taskflow.TryAppEvalIndepReworkWitness(
		f5LowUTF8(strategy, 32), len(verifiers) > 0, hasNonAuto, hasHealthy3P,
		ls.aggregate.RequireStrictCrossFamily(), threePExhausted, hasPoolCand, coordElig,
	)
	return err == nil && ok
}

// Reclaim decisions are rechecked after an unlock and when a path wait ends.
// A member's model may have changed since the previous lease.
func (m *Manager) reworkAssigneeUnavailableLocked(ls *liveSwarm, rec *TaskRecord, name string) bool {
	mem := ls.aggregate.Member(name)
	return ls.memberHasActiveTaskLeaseLocked(name, rec.Name) || m.checkObligationLocked(ls, mem, rec) != nil ||
		(mem != nil && !ls.eligibilityForTaskLocked(mem, rec).Allowed)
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
	var members []*MemberRecord
	var scores []int
	hasDedicatedPool, maxQualRank, reqRank := false, 0, CostTierRank(rec.CostTier)
	for _, mem := range ls.aggregate.Members() {
		if mem == nil || !IsDispatchableWorkerRole(mem.Role) || mem.State == MemberStateKilled || mem.State == MemberStateMCPDetached || m.checkObligationLocked(ls, mem, rec) != nil {
			continue
		}
		if mem.TaskPrefix != "" && strings.HasPrefix(rec.Name, mem.TaskPrefix) {
			hasDedicatedPool = true
		}
		score, eligible := taskRouteScoreLocked(ls, mem, rec)
		if !eligible {
			continue
		}
		maxQualRank = max(maxQualRank, memberCostRank(mem))
		if mem.Name == excludeMember || ls.memberHasActiveTaskLeaseLocked(mem.Name, rec.Name) || ls.isReadOnlyWorkerBlockedFromWritableTaskLocked(mem, rec) {
			continue
		}
		members, scores = append(members, mem), append(scores, score)
	}
	if len(members) == 0 {
		return nil
	}
	lexRank, f5Cands := memberLexRanks(members, func(m *MemberRecord) string { return m.Name }), make([]taskflow.F5ReworkWorkerIn, len(members))
	for i, mem := range members {
		poolOK := !hasDedicatedPool && mem.TaskPrefix == ""
		if mem.TaskPrefix != "" {
			poolOK = strings.HasPrefix(rec.Name, mem.TaskPrefix)
		}
		rank := memberCostRank(mem)
		tierOK := reqRank <= 0 || maxQualRank < reqRank || rank >= reqRank
		noConf := poolOK && tierOK && m.findOwnedPathConflictForMemberLocked(ls, rec, mem, mem.WorkspaceMode) == nil
		f5Cands[i] = taskflow.F5ReworkWorkerIn{
			OrigIdx: int64(i), Waiting: mem.State == MemberStateWaiting, Score: int64(scores[i]),
			Rank: int64(rank), Kickoff: mem.KickoffDelivered, LexRank: int64(lexRank[mem.Name]),
			PoolMatch: poolOK, TierOk: tierOK, NoConflict: noConf, CanSign: noConf && canSign(mem.Name),
		}
	}
	if picked := pickChunkedFariWinner(f5Cands, 256, func(c taskflow.F5ReworkWorkerIn) int { return int(c.OrigIdx) }, taskflow.TryAppPickBestReworkWorker); picked >= 0 {
		return members[picked]
	}
	return nil
}

// preEvaluateWaitingPaths pre-evaluates pending TaskStatusWaitingPaths reclaims
// strictly off-lock via prepareClaimTask before drainWaitingPathsLocked acquires ls.mu.
func (m *Manager) preEvaluateWaitingPaths(ls *liveSwarm) {
	if m == nil || m.dynamicModel == nil || ls == nil || m.closing.Load() {
		return
	}
	type waitPair struct{ taskName, assignee string }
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
	swarmID, pairs := ls.aggregate.SwarmID(), []waitPair(nil)
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t == nil || t.Status != TaskStatusWaitingPaths || t.PendingReclaim == nil || ls.aggregate.TaskOperationToken(tn) != 0 {
			continue
		}
		assignee := normalizeMemberName(t.PendingReclaim.Assignee)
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
		if m.dynamicModel.needsStartEvalLocked(ls, t, am) && !m.dynamicModel.hasPreparedStartLocked(swarmID, t.Name, assignee, t.Generation) {
			pairs = append(pairs, waitPair{t.Name, assignee})
		}
	}
	ls.mu.RUnlock()
	for _, p := range pairs {
		if m.closing.Load() {
			return
		}
		m.dynamicModel.prepareClaimTask(ls, RoleCoordinator, ClaimTaskRequest{SwarmID: swarmID, TaskName: p.taskName, Assignee: p.assignee})
	}
}

// DrainWaitingPathsForSwarms drains TaskStatusWaitingPaths reclaims (first) and
// AutoDispatch tasks across swarmIDs without holding any parent/child lock nesting.
// Exported for t6b's PruneChildSwarm and deterministic tests.
func (m *Manager) DrainWaitingPathsForSwarms(swarmIDs []string) {
	if m == nil || len(swarmIDs) == 0 || m.closing.Load() {
		return
	}
	seen, targets := make(map[string]struct{}, len(swarmIDs)), make([]*liveSwarm, 0, len(swarmIDs))
	m.mu.RLock()
	for _, sid := range swarmIDs {
		if _, dup := seen[sid]; sid != "" && !dup {
			seen[sid] = struct{}{}
			if ls := m.swarms[sid]; ls != nil && ls.active.Load() {
				targets = append(targets, ls)
			}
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
		m.refreshChildEligibilitySnapshot(ls)
		if m.dynamicModel != nil {
			m.preEvaluateWaitingPaths(ls)
			m.dynamicModel.preEvaluateReadyTasks(ls)
		}
		if w, ch := m.runDispatchLockedCycle(ls, true, false, false); ch || len(w) > 0 {
			allWakes, anyChanged = append(allWakes, w...), true
		}
	}
	m.scheduleDispatchWakes(allWakes, anyChanged)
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
			if st != nil {
				ls.dirtySet.MarkTask(st.Name)
				if ls.aggregate.AutoDispatch() && st.Status == TaskStatusUnclaimed {
					registerWaitingTaskPathsLocked(m, ls, st, nil)
				}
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
	unlocked = nil
	for _, tn := range ls.aggregate.TaskOrder() {
		other := ls.aggregate.Task(tn)
		if other == nil {
			continue
		}
		if !other.PlanRegistered {
			legacyCandidates = append(legacyCandidates, other)
			continue
		}
		if other.Status != TaskStatusWaitingDeps {
			continue
		}
		if pinned, depsReady, pinErr := ls.resolvePinnedDepsLocked(other); pinErr == nil && depsReady {
			gatesReady, mismatch := ls.evaluateGateDepsLocked(other)
			if next, _, rErr := ls.aggregate.RefreshTaskReadiness(other.Name, lifecycle.VersionOf(other), 0, pinned, true, gatesReady, mismatch, now); rErr == nil {
				if ls.aggregate.AutoDispatch() && next.Status == TaskStatusUnclaimed {
					registerWaitingTaskPathsLocked(m, ls, next, nil)
				}
				unlocked = append(unlocked, next.Name)
			}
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
