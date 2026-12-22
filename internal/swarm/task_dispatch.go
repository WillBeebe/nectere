package swarm

import (
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/resources"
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
	famFrozen := m.quotaCtrl != nil && isTrackedQuotaFamily(fam) && m.quotaCtrl.IsFrozen(fam)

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
		stillFamFrozen := m.quotaCtrl != nil && isTrackedQuotaFamily(fam) && m.quotaCtrl.IsFrozen(fam)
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
							prevEnumRaw, prevLabelRaw, prevReqRaw := chosen.ModelEnum, chosen.ModelLabel, chosen.ModelRequested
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
							m.OnExperimentModelSwitchLocked(ls, ls.aggregate.Task(taskName), chosen, prevEnumRaw, prevLabelRaw, prevReqRaw, now)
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
			if m.quotaCtrl != nil && isTrackedQuotaFamily(fam) {
				m.quotaCtrl.MarkDeferred(fam)
			}
			return bid, fam, switched, true
		}
		if m.quotaCtrl != nil && isTrackedQuotaFamily(fam) && m.quotaCtrl.IsFrozen(fam) {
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
	if ls == nil || !ls.aggregate.Hydrated() || ls.aggregate.Paused() || mem == nil || !IsDispatchableWorkerRole(mem.Role) || mem.State == MemberStateKilled || mem.State == MemberStateMCPDetached {
		return nil
	}
	if ls.memberHasActiveTaskLeaseLocked(mem.Name, "") {
		return nil
	}
	myRank := memberCostRank(mem)
	var allLiveWorkerPrefixes []string
	members := ls.aggregate.Members()
	busyWorkers := collectBusyWorkersLocked(ls)
	for _, other := range members {
		if other != nil && IsDispatchableWorkerRole(other.Role) && other.State != MemberStateKilled && other.TaskPrefix != "" && !slices.Contains(allLiveWorkerPrefixes, other.TaskPrefix) {
			allLiveWorkerPrefixes = append(allLiveWorkerPrefixes, other.TaskPrefix)
		}
	}
	now := dispatchStealNow(m, ls)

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
		if conflict := m.findOwnedPathConflictForMemberLocked(ls, t, mem, mem.WorkspaceMode); conflict != nil {
			if m != nil && m.pathIndex != nil {
				m.pathIndex.RegisterWaitingTask(ls.aggregate.WorkspaceURIs(), ls.buildPathLeaseReqLocked(t, ""))
				m.registerCrossSwarmPathWatcherLocked(ls, t.Name, len(t.OwnedPaths) > 0, conflict)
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
		isStolen := (mem.TaskPrefix != "" && !strings.HasPrefix(t.Name, mem.TaskPrefix)) ||
			(mem.TaskPrefix == "" && slices.ContainsFunc(allLiveWorkerPrefixes, func(pfx string) bool { return strings.HasPrefix(t.Name, pfx) }))
		if isStolen && !m.isPrefixTaskStealableLocked(ls, t, now) {
			continue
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
		if cur.children[prefix[i]] == nil {
			cur.children[prefix[i]] = &dispatchPrefixNode{}
		}
		cur = cur.children[prefix[i]]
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
	for _, r := range req {
		if _, ok := w.capSet[r]; !ok {
			return false
		}
	}
	return true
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
	for c.head < len(c.members) {
		if w := c.members[c.head]; w.mem != nil && w.mem.State == MemberStateWaiting && !busy[w.mem.Name] {
			return w
		}
		c.head++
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

func buildDispatchWorker(ls *liveSwarm, mem *MemberRecord) *dispatchWorker {
	var caps []string
	var capSet map[string]struct{}
	if len(mem.CapabilityTags) > 0 {
		capSet = make(map[string]struct{}, len(mem.CapabilityTags))
		for _, raw := range mem.CapabilityTags {
			if norm := strings.ToLower(strings.TrimSpace(raw)); norm != "" {
				if _, dup := capSet[norm]; !dup {
					capSet[norm] = struct{}{}
					caps = append(caps, norm)
				}
			}
		}
		slices.Sort(caps)
	}
	return &dispatchWorker{
		mem: mem, rank: memberCostRank(mem), agent: normalizeAgentArchetype(mem.Agent),
		capKey: strings.Join(caps, "\x00"), capSet: capSet, zeroToken: isZeroTokenExecMember(mem),
		priorRO: ls.aggregate.MemberPriorTaskWasReadOnly(mem.Name), bypassesPath: memberBypassesLocalPathIndex(mem),
		modelSig: mem.ModelEnum + "\x00" + mem.ModelLabel + "\x00" + mem.ModelRequested,
	}
}

func buildDispatchIndex(m *Manager, ls *liveSwarm, members map[string]*MemberRecord, busyWorkers map[string]bool) *dispatchIndex {
	idx := &dispatchIndex{prefixTrie: &dispatchPrefixNode{}, byPrefix: make(map[string]*dispatchPrefixBucket), hasObligations: m.hasObligationsLocked(ls)}
	type qKey struct {
		rank                        int
		agent, modelSig, capKey, zt string
		zeroToken                   bool
	}
	qMap, seenPfx := make(map[qKey]*dispatchClass), make(map[string]struct{})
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
		qk := qKey{dw.rank, dw.agent, dw.modelSig, dw.capKey, ztPfx, dw.zeroToken}
		qc := qMap[qk]
		if qc == nil {
			qc = &dispatchClass{key: dispatchEquivKey{rank: dw.rank, agent: dw.agent, modelSig: dw.modelSig, capKey: dw.capKey, zeroToken: dw.zeroToken}, ztPfx: ztPfx, members: []*dispatchWorker{dw}}
			qMap[qk] = qc
			idx.qualifyClasses = append(idx.qualifyClasses, qc)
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
	classMaps := make(map[pfxAgent]map[dispatchEquivKey]*dispatchClass)
	globalMap := make(map[dispatchEquivKey]*dispatchClass)
	upsertClass := func(cm map[dispatchEquivKey]*dispatchClass, ek dispatchEquivKey, dw *dispatchWorker, onCreate func(*dispatchClass)) {
		cls := cm[ek]
		if cls == nil {
			cls = &dispatchClass{key: ek}
			cm[ek] = cls
			onCreate(cls)
		}
		cls.members = append(cls.members, dw)
	}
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
		ek := dispatchEquivKey{dw.rank, dw.agent, dw.modelSig, dw.capKey, dw.priorRO, dw.zeroToken, dw.bypassesPath}
		pa := pfxAgent{pfx, dw.agent}
		if classMaps[pa] == nil {
			classMaps[pa] = make(map[dispatchEquivKey]*dispatchClass)
		}
		upsertClass(classMaps[pa], ek, dw, func(cls *dispatchClass) {
			if _, exists := b.byAgent[dw.agent]; !exists {
				b.agents = append(b.agents, dw.agent)
			}
			b.byAgent[dw.agent] = append(b.byAgent[dw.agent], cls)
		})
		upsertClass(globalMap, ek, dw, func(gc *dispatchClass) {
			idx.globalClasses = append(idx.globalClasses, gc)
		})
	}
	return idx
}

type dispatchCandidate struct {
	dw                            *dispatchWorker
	pfxLen, score, rank, memBonus int
}

func updateDispatchBest(best *dispatchCandidate, cand *dispatchWorker, pfxLen, wRank, score, memBonus int) {
	if best.dw == nil || pfxLen > best.pfxLen || (pfxLen == best.pfxLen && (score > best.score ||
		(score == best.score && (wRank < best.rank || (wRank == best.rank && (memBonus > best.memBonus ||
			(memBonus == best.memBonus && ((cand.mem.KickoffDelivered && !best.dw.mem.KickoffDelivered) ||
				(cand.mem.KickoffDelivered == best.dw.mem.KickoffDelivered && cand.mem.Name < best.dw.mem.Name))))))))) {
		*best = dispatchCandidate{dw: cand, pfxLen: pfxLen, score: score, rank: wRank, memBonus: memBonus}
	}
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
	if m == nil {
		return
	}
	if m.quotaCtrl != nil {
		m.quotaCtrl.MarkDeferred(family)
	}
	if m.bucketCtrl != nil {
		m.bucketCtrl.MarkDeferredBucket(bucketID)
	}
}

func recordDispatchMismatchErrLocked(ls *liveSwarm, t *TaskRecord, guideReason string, mPath, mPfx, mRank, mRO, mDuty, mReq int) {
	switch {
	case mPath > 0:
		ls.setReadyDispatchErrLocked(t.Name, "blocked by owned_paths conflict")
	case mPfx > 0:
		ls.setReadyDispatchErrLocked(t.Name, "no idle waiting worker matches task_prefix")
	case mRank > 0:
		ls.setReadyDispatchErrLocked(t.Name, fmt.Sprintf("no idle waiting worker meets cost_tier %q", t.CostTier))
	case mRO > 0:
		ls.setReadyDispatchErrLocked(t.Name, "writable task blocked on read-only idle workers")
	case mDuty > 0:
		ls.setReadyDispatchErrLocked(t.Name, "no available worker satisfies the pinned obligation policy")
	case guideReason != "":
		ls.setReadyDispatchErrLocked(t.Name, "model guide excluded idle workers: "+guideReason)
	case mReq > 0:
		ls.setReadyDispatchErrLocked(t.Name, "no idle waiting worker matches required_agent/capability_tags")
	default:
		ls.setReadyDispatchErrLocked(t.Name, "no eligible idle waiting worker available")
	}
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
	var ut *UsageTracker
	if m != nil {
		ut = m.usageTracker
	}
	if ls.treeTracker != nil {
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

	now := dispatchStealNow(m, ls)
	var wakes []wakeRequest
	guideCache := make(map[string]modelguide.Advice, 8)
	for _, tn := range slices.Clone(ls.aggregate.TaskOrder()) {
		t := ls.aggregate.Task(tn)
		if t == nil || !t.PlanRegistered || t.Status != TaskStatusUnclaimed || ls.aggregate.TaskOperationToken(t.Name) != 0 || !ls.taskDepsAndGatesReadyLocked(t) {
			continue
		}
		clear(guideCache)
		guideCached := func(mem *MemberRecord, modelSig string) modelguide.Advice {
			if a, ok := guideCache[modelSig]; ok {
				return a
			}
			a := guideForTask(mem, t)
			guideCache[modelSig] = a
			return a
		}
		reqAgent := normalizeAgentArchetype(t.RequiredAgent)
		var normCaps []string
		for _, raw := range t.CapabilityTags {
			if c := strings.ToLower(strings.TrimSpace(raw)); c != "" && !slices.Contains(normCaps, c) {
				normCaps = append(normCaps, c)
			}
		}
		matchedPrefixes := idx.prefixTrie.match(t.Name)
		hasDedicatedPool := len(matchedPrefixes) > 0
		reqRank := CostTierRank(t.CostTier)
		requireQualifying := reqRank > 0 && idx.hasQualifyingWorker(m, ls, t, reqAgent, normCaps, reqRank, guideCached)
		isLowCostTask := reqRank == 1 || reqRank == 2 || (reqRank == 0 && t.ReadOnly)
		stealable := m.isPrefixTaskStealableLocked(ls, t, now)
		localPathChecked, localConflict := false, false
		var localConflictObj *pathConflict
		hasPathConflict := func(dw *dispatchWorker) bool {
			if dw.bypassesPath {
				return false
			}
			if !localPathChecked {
				localPathChecked = true
				localConflictObj = m.findOwnedPathConflictLocked(ls, t, dw.mem.WorkspaceMode)
				localConflict = localConflictObj != nil
			}
			return localConflict
		}

		var idleSamples []*dispatchWorker
		for _, gc := range idx.globalClasses {
			if cur := gc.nextIdle(busyWorkers); cur != nil {
				idleSamples = append(idleSamples, cur)
			}
		}
		memScores := m.memroutingDispatchScoresLocked(ls, t, idleSamples)

		var bestLow, bestAny dispatchCandidate
		var guideReason string
		var mismatchReq, mismatchRO, mismatchRank, mismatchPath, mismatchPrefix, mismatchDuty int
		evalClass := func(cls *dispatchClass, prefixMatched bool, pfxLen int, pfxOK bool) {
			first := cls.nextIdle(busyWorkers)
			if first == nil {
				return
			}
			if (len(normCaps) > 0 && !first.hasCaps(normCaps)) || (cls.key.zeroToken && reqAgent == "" && len(normCaps) == 0 && !prefixMatched) {
				mismatchReq++
				return
			}
			advice := guideCached(first.mem, cls.key.modelSig)
			if !advice.Allowed {
				guideReason = advice.Reason
				return
			}
			if !t.ReadOnly && cls.key.priorRO && !prefixMatched {
				mismatchRO++
				return
			}
			if requireQualifying && cls.key.rank < reqRank {
				mismatchRank++
				return
			}
			if hasPathConflict(first) {
				mismatchPath++
				if m != nil && m.pathIndex != nil {
					m.pathIndex.RegisterWaitingTask(ls.aggregate.WorkspaceURIs(), ls.buildPathLeaseReqLocked(t, ""))
					m.registerCrossSwarmPathWatcherLocked(ls, t.Name, len(t.OwnedPaths) > 0, localConflictObj)
				}
				return
			}
			if !pfxOK {
				mismatchPrefix++
				return
			}
			for i := cls.head; i < len(cls.members); i++ {
				dw := cls.members[i]
				if dw.mem == nil || dw.mem.State != MemberStateWaiting || busyWorkers[dw.mem.Name] {
					continue
				}
				if idx.hasObligations && m.checkObligationLocked(ls, dw.mem, t) != nil {
					mismatchDuty++
					continue
				}
				if !isLowCostTask || cls.key.rank <= 2 {
					updateDispatchBest(&bestLow, dw, pfxLen, cls.key.rank, advice.Score, memScores[memroutingModelToken(dw.mem)])
				}
				updateDispatchBest(&bestAny, dw, pfxLen, cls.key.rank, advice.Score, memScores[memroutingModelToken(dw.mem)])
				break
			}
		}
		evalBucket := func(b *dispatchPrefixBucket, prefixMatched bool, pfxLen int, pfxOK bool) {
			if b == nil || b.total == 0 {
				return
			}
			if reqAgent != "" {
				classes := b.byAgent[reqAgent]
				if classes == nil || len(b.agents) > 1 {
					mismatchReq++
				}
				for _, cls := range classes {
					evalClass(cls, prefixMatched, pfxLen, pfxOK)
				}
				return
			}
			for _, ak := range b.agents {
				for _, cls := range b.byAgent[ak] {
					evalClass(cls, prefixMatched, pfxLen, pfxOK)
				}
			}
		}
		for i := len(matchedPrefixes) - 1; i >= 0; i-- {
			evalBucket(idx.byPrefix[matchedPrefixes[i]], true, len(matchedPrefixes[i]), true)
		}
		if !hasDedicatedPool || stealable {
			evalBucket(idx.byPrefix[""], false, -1, true)
		}
		if stealable && bestLow.dw == nil && bestAny.dw == nil {
			for _, b := range idx.prefixedBuckets {
				if !slices.Contains(matchedPrefixes, b.prefix) {
					evalBucket(b, false, -2, true)
				}
			}
		}
		picked := bestAny
		if isLowCostTask && bestLow.dw != nil {
			picked = bestLow
		}
		chosenDW := picked.dw
		if chosenDW == nil {
			if !stealable && (hasDedicatedPool || len(idx.prefixedBuckets) > 0) {
				for _, gc := range idx.globalClasses {
					cur := gc.nextIdle(busyWorkers)
					if cur == nil {
						continue
					}
					if reqAgent != "" && gc.key.agent != reqAgent {
						mismatchReq++
						continue
					}
					if (cur.mem.TaskPrefix == "" && !hasDedicatedPool) || (cur.mem.TaskPrefix != "" && strings.HasPrefix(t.Name, cur.mem.TaskPrefix)) {
						continue
					}
					evalClass(gc, false, 0, false)
				}
			}
			recordDispatchMismatchErrLocked(ls, t, guideReason, mismatchPath, mismatchPrefix, mismatchRank, mismatchRO, mismatchDuty, mismatchReq)
			continue
		}
		chosen := chosenDW.mem
		chosenName := chosen.Name
		// Enforce per-host NECTERE_MAX_LOCAL_ACTIVE and tree-wide MaxConcurrentActive before claiming.
		if ls.treeTracker != nil && ls.treeTracker.ConcurrentActiveCount() >= ls.treeTracker.ConcurrentActiveLimit() {
			markDispatchDeferred(m, "", "")
			continue
		}
		if isLocalActiveConvEligible(chosen.ConversationID, chosen.Transport) && m != nil && m.localActive != nil &&
			m.localActive.Count() >= m.maxLocalActiveLimit() {
			markDispatchDeferred(m, chosen.ModelFamily, chosen.BucketID)
			continue
		}

		// Per-bucket AIMD quota gating (plus legacy FamilyQuotaController lockstep) + horizontal spillover
		// + deferred start-router quota pre-acquisition (zero MemberRecord mutation prior to commit).
		prevChosenModel := nonEmpty(chosen.ModelEnum, nonEmpty(chosen.ModelRequested, chosen.ModelLabel))
		quotaReservation, switched, blocked := m.acquireStartQuotaForDispatchLocked(ls, chosen, t.Name, reqRank, true)
		if blocked {
			continue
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
			continue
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
	quotaFamily := normalizeQuotaFamily(fam)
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
		if t == nil || t.Status != TaskStatusWaitingPaths || t.PendingReclaim == nil || ls.aggregate.TaskOperationToken(tn) != 0 {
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
				t, pr = updated, *updated.PendingReclaim
			} else {
				_ = m.deferRejectedTaskReadyLocked(ls, t, pr.Caller, pr.Reason, time.Now().UTC(), 0)
				continue
			}
		}
		am := ls.aggregate.Member(pr.Assignee)
		if am == nil || am.State == MemberStateKilled {
			if updated, updateErr := ls.aggregate.AbandonPendingReclaim(tn, lifecycle.VersionOf(t), time.Now().UTC()); updateErr == nil {
				_ = updated
				ls.dirtySet.MarkMeta()
				ls.dirtySet.MarkTask(tn)
				if m != nil && m.pathIndex != nil {
					m.pathIndex.ReleaseTask(ls.aggregate.SwarmID(), tn)
					m.notifyWorkspaceLeaseChanged(ls.aggregate.SwarmID(), ls.aggregate.WorkspaceURIs())
				}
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
		if _, updateErr := ls.aggregate.PrepareTaskReclaim(tn, lifecycle.VersionOf(t), 0, guided); updateErr != nil {
			continue
		}
		_, wk, cErr := m.claimTaskLocked(ls, RoleCoordinator, ClaimTaskRequest{SwarmID: ls.aggregate.SwarmID(), TaskName: tn, Assignee: pr.Assignee, Witnesses: pr.Witnesses}, deferPersist, pr.Reason, 0, leaseHeld)
		if cErr == nil && wk != nil {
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
		if fam = strings.ToLower(strings.TrimSpace(fam)); fam == "" {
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
	hasHealthyNonFallback3P := false
	for _, vm := range verifiers {
		fam := normFamily(vm.ModelFamily, vm.ModelLabel, vm.ModelEnum, vm.ModelRequested)
		if fam == "auto" {
			continue
		}
		hasNonAuto = true
		if Is3PQuotaFamily(fam) && !vm.FallbackFrom3P {
			hasHealthyNonFallback3P = true
		}
	}
	if !hasNonAuto {
		return false
	}
	if ls.aggregate.RequireStrictCrossFamily() {
		threePExhausted := m != nil && m.bucketCtrl != nil && m.bucketCtrl.Is3PExhausted()
		if threePExhausted || !hasHealthyNonFallback3P {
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
	hasDedicatedPool, maxQualRank, reqRank := false, 0, CostTierRank(rec.CostTier)
	for _, mem := range ls.aggregate.Members() {
		if mem == nil || !IsDispatchableWorkerRole(mem.Role) || mem.State == MemberStateKilled || mem.State == MemberStateMCPDetached || m.checkObligationLocked(ls, mem, rec) != nil {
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
		if wi, wj := a.member.State == MemberStateWaiting, b.member.State == MemberStateWaiting; wi != wj {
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
	swarmID := ls.aggregate.SwarmID()
	var pairs []waitPair
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t == nil || t.Status != TaskStatusWaitingPaths || t.PendingReclaim == nil || ls.aggregate.TaskOperationToken(tn) != 0 {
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
	seen := make(map[string]struct{}, len(swarmIDs))
	targets := make([]*liveSwarm, 0, len(swarmIDs))
	m.mu.RLock()
	for _, sid := range swarmIDs {
		if _, dup := seen[sid]; sid == "" || dup {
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
			if w1 := m.drainWaitingPathsLocked(ls, false); len(w1) > 0 {
				allWakes, anyChanged = append(allWakes, w1...), true
			}
			if ls.aggregate.AutoDispatch() {
				if w2 := m.autoDispatchUnlockedLocked(ls, false); len(w2) > 0 {
					allWakes, anyChanged = append(allWakes, w2...), true
				}
			}
			if w3, ch := m.drainReadyPathWatchersLocked(ls); ch || len(w3) > 0 {
				allWakes, anyChanged = append(allWakes, w3...), true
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
