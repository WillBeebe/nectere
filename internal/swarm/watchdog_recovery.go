package swarm

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/internal/swarm/model"
)

// --- Internal watchdog & wakeRouter callbacks ---

func (m *Manager) collectWatchedMembers() []watchedMember {
	watched, _, _, _ := m.collectWatchdogState(defaultWitnessStallTimeout, defaultActiveStallTimeout)
	return watched
}

func (m *Manager) collectWatchdogState(stallTimeout, activeTimeout time.Duration) ([]watchedMember, []pendingWakeMember, []stalledReviewTask, []stalledActiveTask) {
	watched, pendingWakes, stalledReviews, stalledActive, _ := m.collectWatchdogSnapshot(stallTimeout, activeTimeout)
	return watched, pendingWakes, stalledReviews, stalledActive
}

func (m *Manager) collectWatchdogSnapshot(stallTimeout, activeTimeout time.Duration) ([]watchedMember, []pendingWakeMember, []stalledReviewTask, []stalledActiveTask, map[string]bool) {
	waitingActiveTimeout := time.Duration(0)
	if activeTimeout > 0 {
		waitingActiveTimeout = max(activeTimeout, defaultWaitingActiveLeaseStallTimeout)
	}
	return m.collectWatchdogSnapshotWithWaitingTimeout(stallTimeout, activeTimeout, waitingActiveTimeout)
}

func (m *Manager) collectWatchdogSnapshotWithWaitingTimeout(stallTimeout, activeTimeout, waitingActiveTimeout time.Duration) ([]watchedMember, []pendingWakeMember, []stalledReviewTask, []stalledActiveTask, map[string]bool) {
	if m.watchdog != nil && m.waker != nil {
		m.watchdog.SetWakeRouter(m.waker.WakeRouter)
	}
	m.mu.RLock()
	list := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		if ls.active.Load() {
			list = append(list, ls)
		}
	}
	m.mu.RUnlock()

	type activeSwarmChildMeta struct {
		taskCount    int
		lastActivity time.Time
	}
	type stalledActiveCandidate struct {
		item             stalledActiveTask
		baseLastActivity time.Time
		threshold        time.Duration
		activeChildIDs   []string
	}

	now := time.Now().UTC()
	var watched []watchedMember
	var pendingWakes []pendingWakeMember
	var stalledReviews []stalledReviewTask
	var stalledActive []stalledActiveTask
	allActiveLeaseKeys := make(map[string]bool)
	var localSwarmMeta map[string]activeSwarmChildMeta
	var activeCandidates []stalledActiveCandidate
	if activeTimeout > 0 {
		localSwarmMeta = make(map[string]activeSwarmChildMeta, len(list))
	}

	type deferredWakeAnneal struct {
		ls         *liveSwarm
		memberName string
		wakeIdx    int
	}
	var annealWakes []deferredWakeAnneal

	// Pass 1: Collect per-swarm watchdog inputs holding at most one ls.mu.RLock() at a time,
	// skipping terminal (non-active) historical swarms lock-free without hydration.
	for _, ls := range list {
		if !ls.active.Load() {
			continue
		}
		ls.mu.RLock()
		if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
			ls.mu.RUnlock()
			continue
		}
		var coordConv, coordModel string
		cm := ls.aggregate.Member(RoleCoordinator)
		if cm != nil && cm.State != MemberStateKilled {
			coordConv = cm.ConversationID
			coordModel = cm.ModelEnum
		}
		if activeTimeout > 0 {
			swarmLastAct := ls.aggregate.UpdatedAt()
			if cm != nil {
				if cm.LastActiveAt.After(swarmLastAct) {
					swarmLastAct = cm.LastActiveAt
				}
				if atomicAct := m.getMemberAtomicLastActiveAt(ls.aggregate.SwarmID(), cm.Name, coordConv); atomicAct.After(swarmLastAct) {
					swarmLastAct = atomicAct
				}
			}
			localSwarmMeta[ls.aggregate.SwarmID()] = activeSwarmChildMeta{
				taskCount:    len(ls.aggregate.TaskOrder()),
				lastActivity: swarmLastAct,
			}
		}
		var (
			activeTaskByMember map[string]string
			taperPol           DynamicModelPolicy
		)
		if b, _ := m.taperBackendLocked(ls); m.dynamicModel != nil && (b.Available() || m.JevRunner() != nil) {
			taperPol = m.dynamicModel.effectivePolicyLocked(ls)
			// The watchdog dispatches both controllers. Compact has its own
			// mode and still needs an active task when taper is disabled.
			if isTaperEnabledMode(taperPol.Mode) || (m.contextCompact != nil && isTaperEnabledMode(m.contextCompact.policy().Mode)) {
				for _, tn := range ls.aggregate.TaskOrder() {
					t := ls.aggregate.Task(tn)
					if t == nil {
						continue
					}
					if t.Status == TaskStatusActive && t.Assignee != "" && t.Assignee != RoleCoordinator {
						if activeTaskByMember == nil {
							activeTaskByMember = make(map[string]string, 4)
						}
						activeTaskByMember[t.Assignee] = t.Name
					} else if isTaperEnabledMode(taperPol.Mode) && taperPol.EscalationAllRoles && (t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) {
						for _, wn := range t.RequiredWitnesses {
							normW := normalizeMemberName(wn)
							if normW == "" || normW == RoleCoordinator || hasMemberReviewedTask(t, normW) {
								continue
							}
							if activeTaskByMember == nil {
								activeTaskByMember = make(map[string]string, 4)
							}
							if _, exists := activeTaskByMember[normW]; !exists {
								activeTaskByMember[normW] = t.Name
							}
						}
					}
				}
			}
		}
		for _, mem := range ls.aggregate.Members() {
			if mem == nil || mem.State == MemberStateKilled || mem.ConversationID == "" {
				continue
			}
			// Missed-wake reconciliation applies to ALL active members including @coordinator.
			if mem.PendingWakeSeq > mem.LastReadSeq && mem.PendingWakeSeq > mem.LastWokenSeq {
				wakeIdx := len(pendingWakes)
				pendingWakes = append(pendingWakes, pendingWakeMember{
					swarmID:        ls.aggregate.SwarmID(),
					memberName:     mem.Name,
					convID:         mem.ConversationID,
					modelEnum:      mem.ModelEnum,
					pendingWakeSeq: mem.PendingWakeSeq,
					lastReadSeq:    mem.LastReadSeq,
				})
				if mem.Name != RoleCoordinator && IsDispatchableWorkerRole(mem.Role) {
					annealWakes = append(annealWakes, deferredWakeAnneal{
						ls:         ls,
						memberName: mem.Name,
						wakeIdx:    wakeIdx,
					})
				}
			}
			// Never hijack the user's own @coordinator conversation; supervise spawned workers/verifiers.
			if mem.Name == RoleCoordinator {
				continue
			}
			stepCand, annealThresh := m.memberStepAnnealingPolicyLocked(ls, mem)
			stepCand = stepCand && !mem.StepAnnealEligible
			if stepCand && mem.AnnealBlockedGen > 0 {
				if activeGen := ls.activeMemberTaskGenLocked(mem.Name, ""); activeGen > 0 && activeGen <= mem.AnnealBlockedGen {
					stepCand = false
				}
			}
			if !stepCand {
				annealThresh = 0
			}
			var wmActiveTask, wmPolMode string
			var wmMinSteps, wmIntervalSteps int
			var wmTaperEligible bool
			if activeTaskByMember != nil && !mem.WaitingExplicit && !isMemberProtectedFromTaper(mem, taperPol) &&
				!activeconv.IsExecConvID(mem.ConversationID) {
				comlinkOK := !isComlinkMember(mem) ||
					(taperPol.ParentMidTaskComlinkEnabled && m.dynamicModel != nil &&
						m.dynamicModel.hasFreshRemoteProgress(ls.aggregate.SwarmID(), mem.Name))
				if comlinkOK {
					if at := activeTaskByMember[mem.Name]; at != "" {
						wmTaperEligible = true
						wmActiveTask = at
						wmPolMode = taperPol.Mode
						wmMinSteps = taperPol.MinStepsBeforeTaper
						wmIntervalSteps = taperPol.CheckIntervalSteps
					}
				}
			}
			watched = append(watched, watchedMember{
				swarmID:                 ls.aggregate.SwarmID(),
				swarmGoal:               ls.aggregate.GoalPurpose(),
				memberName:              mem.Name,
				convID:                  mem.ConversationID,
				permissionPolicy:        normalizePolicy(nonEmpty(mem.PermissionPolicy, ls.aggregate.PermissionPolicy())),
				activeTaskName:          wmActiveTask,
				swarmPolicyMode:         wmPolMode,
				workspaceURIs:           slices.Clone(ls.aggregate.WorkspaceURIs()),
				annealStepThreshold:     annealThresh,
				taperMinSteps:           wmMinSteps,
				taperCheckIntervalSteps: wmIntervalSteps,
				stepAnnealCandidate:     stepCand,
				taperEligible:           wmTaperEligible,
			})
		}

		// Collect reported tasks exceeding witness stallTimeout for 90s witness liveness fallback.
		// Paused swarms (swarm-wide hold) must stay silent: no witness re-wakes, escalations,
		// or remote cancels. Reports whose witnesses were intentionally never woken
		// (WitnessWakeSkipped) are awaiting a coordinator decision, not a stalled witness.
		if stallTimeout > 0 && !ls.aggregate.Paused() {
			for _, tn := range ls.aggregate.TaskOrder() {
				t := ls.aggregate.Task(tn)
				if t == nil || t.Status != TaskStatusReported || len(t.RequiredWitnesses) == 0 || t.WitnessWakeSkipped {
					continue
				}
				repAt := t.UpdatedAt
				if t.ReportedAt != nil && !t.ReportedAt.IsZero() {
					repAt = *t.ReportedAt
				}
				if now.Sub(repAt) < stallTimeout {
					continue
				}
				swarmID := ls.aggregate.SwarmID()
				var unreviewed []stalledWitnessInfo
				for _, wn := range t.RequiredWitnesses {
					if slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == wn }) {
						continue
					}
					if m.IsPrecheckWitnessDeferred(swarmID, t.Name, t.Generation, wn, now) {
						continue
					}
					wm := ls.aggregate.Member(wn)
					if wm == nil || wm.State == MemberStateKilled {
						unreviewed = append(unreviewed, stalledWitnessInfo{name: wn, killed: true})
					} else {
						unreviewed = append(unreviewed, stalledWitnessInfo{
							name:      wn,
							convID:    wm.ConversationID,
							modelEnum: wm.ModelEnum,
							killed:    false,
						})
					}
				}
				if len(unreviewed) > 0 {
					dig, _, _ := primaryTaskArtifact(t)
					stalledReviews = append(stalledReviews, stalledReviewTask{
						swarmID:             ls.aggregate.SwarmID(),
						taskName:            t.Name,
						generation:          t.Generation,
						assignee:            t.Assignee,
						digest:              dig,
						summary:             t.ReportSummary,
						criteria:            t.AcceptanceCriteria,
						boardSeq:            ls.aggregate.BoardSeq(),
						reportedAt:          repAt,
						coordConvID:         coordConv,
						coordModel:          coordModel,
						unreviewedWitnesses: unreviewed,
					})
				}
			}
		}
		// Collect active task candidates for Pass 2 evaluation (zero nested ls.mu locks).
		// Always skip MemberStateMCPDetached and delegated WaitingExplicit workers (those with an active
		// child swarm) or workers with a pending unread wake awaiting reconciliation. Non-delegated
		// WaitingExplicit workers remain bounded by waitingActiveTimeout so an explicitly parked lease
		// holder cannot deadlock a swarm indefinitely. Record allActiveLeaseKeys so
		// activeEscalated/activeRecovered only prune on status/gen/assignee change.
		if activeTimeout > 0 {
			for _, tn := range ls.aggregate.TaskOrder() {
				t := ls.aggregate.Task(tn)
				if t == nil || t.Status != TaskStatusActive || t.Assignee == "" || t.Assignee == RoleCoordinator {
					continue
				}
				allActiveLeaseKeys[watchdogActiveTaskKey(ls.aggregate.SwarmID(), t.Name, t.Generation, t.Assignee)] = true
				if ls.aggregate.Paused() {
					continue
				}
				am := ls.aggregate.Member(t.Assignee)
				if am != nil && am.State == MemberStateMCPDetached {
					continue
				}
				activeChildIDs := ls.activeChildSwarmIDsLocked(t)
				isWaitingExplicit := am != nil && am.WaitingExplicit
				threshold := activeTimeout
				if isWaitingExplicit {
					if len(activeChildIDs) > 0 || am.PendingWakeSeq > am.LastReadSeq || waitingActiveTimeout <= 0 {
						continue
					}
					threshold = waitingActiveTimeout
					if am.MaxWaitSec > 0 && (am.MaxWaitSec != model.DefaultMaxWaitActiveLeaseSec || waitingActiveTimeout >= defaultWaitingActiveLeaseStallTimeout) {
						threshold = time.Duration(am.MaxWaitSec) * time.Second
					}
				}
				lastActivity := t.UpdatedAt
				if am != nil {
					if am.LastActiveAt.After(lastActivity) {
						lastActivity = am.LastActiveAt
					}
					if atomicAct := m.getMemberAtomicLastActiveAt(ls.aggregate.SwarmID(), t.Assignee, am.ConversationID); atomicAct.After(lastActivity) {
						lastActivity = atomicAct
					}
				}
				if len(activeChildIDs) == 0 && now.Sub(lastActivity) < threshold {
					continue
				}
				item := stalledActiveTask{
					swarmID:         ls.aggregate.SwarmID(),
					taskName:        t.Name,
					generation:      t.Generation,
					assignee:        t.Assignee,
					purpose:         t.Purpose,
					criteria:        t.AcceptanceCriteria,
					boardSeq:        ls.aggregate.BoardSeq(),
					coordConvID:     coordConv,
					coordModel:      coordModel,
					waitingExplicit: isWaitingExplicit,
				}
				if am == nil || am.State == MemberStateKilled {
					item.assigneeKilled = true
				} else {
					item.assigneeConvID = am.ConversationID
					item.assigneeModel = am.ModelEnum
					item.assigneeLabel = am.ModelLabel
				}
				activeCandidates = append(activeCandidates, stalledActiveCandidate{
					item:             item,
					baseLastActivity: lastActivity,
					threshold:        threshold,
					activeChildIDs:   activeChildIDs,
				})
			}
		}
		ls.mu.RUnlock()
	}

	// Process any rare missed-wake annealing candidates outside Pass 1 RLock loop.
	if len(annealWakes) > 0 {
		m.refreshCodexRouting()
	}
	for _, cand := range annealWakes {
		cand.ls.mu.Lock()
		if cand.ls.active.Load() && cand.ls.aggregate.Hydrated() && cand.ls.aggregate.Status() == SwarmStatusActive {
			if mem := cand.ls.aggregate.Member(cand.memberName); mem != nil && mem.State != MemberStateKilled && mem.ConversationID == pendingWakes[cand.wakeIdx].convID {
				if switched, _ := m.maybeAnnealEligibleWorkerLocked(cand.ls, mem, "", 0); switched {
					pendingWakes[cand.wakeIdx].modelEnum = mem.ModelEnum
				}
			}
		}
		cand.ls.mu.Unlock()
	}

	// Filter pendingWakes against WakeRouter shared backoff/active retry state off ls.mu.
	if m.waker != nil && len(pendingWakes) > 0 {
		filtered := pendingWakes[:0]
		for _, pw := range pendingWakes {
			if m.waker.ShouldDeferReconcile(pw.swarmID, pw.memberName, pw.convID, pw.pendingWakeSeq) {
				continue
			}
			filtered = append(filtered, pw)
		}
		pendingWakes = filtered
	}

	// Pass 2 (zero locks held): suppress parent stall recovery if any active child is
	// remote (absent from localSwarmMeta) or has taskCount > 0; otherwise recover empty
	// 0-task local child swarms once effective lastActivity exceeds activeTimeout.
	if activeTimeout > 0 {
		for _, cand := range activeCandidates {
			if len(cand.activeChildIDs) == 0 {
				if now.Sub(cand.baseLastActivity) >= cand.threshold {
					stalledActive = append(stalledActive, cand.item)
				}
				continue
			}
			suppress := false
			eff := cand.baseLastActivity
			for _, cid := range cand.activeChildIDs {
				meta, ok := localSwarmMeta[cid]
				if !ok || meta.taskCount > 0 {
					suppress = true
					break
				}
				if meta.lastActivity.After(eff) {
					eff = meta.lastActivity
				}
			}
			if suppress {
				continue
			}
			if now.Sub(eff) >= activeTimeout {
				cand.item.emptyChildSwarmIDs = cand.activeChildIDs
				stalledActive = append(stalledActive, cand.item)
			}
		}
	}
	return watched, pendingWakes, stalledReviews, stalledActive, allActiveLeaseKeys
}

func (m *Manager) recoverStalledActiveTask(sa stalledActiveTask) {
	if sa.waitingExplicit && m.runWaitingPkgProbeDecision(sa, false) {
		return
	}
	// One detached observation fences every routing branch across catalog I/O,
	// including healthy-quota fallback to capability escalation.
	ls, err := m.getLiveShallow(sa.swarmID)
	if err != nil || m.rlockHydrated(ls) != nil {
		return
	}
	memSnap := ls.aggregate.Member(sa.assignee)
	strictCF := ls.aggregate.RequireStrictCrossFamily()
	maxRank := ls.maxCostTierRankLocked()
	ls.mu.RUnlock()
	if memSnap == nil || memSnap.ConversationID != sa.assigneeConvID || memSnap.State == MemberStateKilled || memSnap.State == MemberStateMCPDetached || (memSnap.WaitingExplicit && !sa.waitingExplicit) ||
		(sa.assigneeModel != "" && memSnap.ModelEnum != sa.assigneeModel) || (sa.assigneeLabel != "" && memSnap.ModelLabel != sa.assigneeLabel) {
		return
	}
	cascadedExpected := lifecycle.ObserveMemberModel(memSnap)
	modelEnum := memSnap.ModelEnum
	codex := m.isCodexMember(memSnap)
	escNote := ""
	applied := false

	// Check horizontal quota/congestion/429 spillover BEFORE acquiring ls.mu.Lock() so no
	// Language Server RPC is ever executed while holding swarm state locks.
	var cascadedRes lsclient.ResolvedModel
	var cascadedAlias, cascadeNote, cascadedBucket string
	var cascadedFallbackFrom3P bool
	var liveModels []lsclient.ModelInfo
	if m.ls != nil && !(codex && memSnap.ExplicitModelPin && !memSnap.AllowSpillover) {
		cctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if !codex && InferModelCostRank(sa.assigneeLabel, sa.assigneeModel, "") == 1 {
			res, rAlias, cNote, cErr := ResolveLiteWithCascade(cctx, m.ls, "flash-lite")
			if cErr == nil && cNote != "" && res.Enum != "" {
				cascadedRes = res
				cascadedAlias = rAlias
				cascadeNote = cNote
			}
		}
		if cascadeNote == "" {
			if liveModels = m.refreshRecoveryModels(cctx, codex); len(liveModels) > 0 {
				bid := ""
				if m.bucketCtrl != nil {
					bid = m.bucketCtrl.BucketForModel(memSnap.ModelEnum, memSnap.ModelLabel)
				}
				needHorizontal := false
				if m.bucketCtrl != nil && bid != "" {
					needHorizontal = m.bucketCtrl.IsBucketFrozen(bid) ||
						m.bucketCtrl.Recent429Count(bid) >= 2 ||
						m.bucketCtrl.IsVerifierReserveActive(bid) ||
						m.bucketCtrl.IsBucketDegradedQuota(bid)
				}
				if !needHorizontal && m.CongestionSnapshot().IsDegraded(memSnap.ModelEnum, memSnap.ModelLabel) {
					needHorizontal = true
				}
				if codex && !needHorizontal {
					needHorizontal = !codexCatalogSupportsRoute(liveModels, memSnap.ModelEnum)
				}
				if needHorizontal {
					reqModel := nonEmpty(memSnap.ModelRequested, nonEmpty(memSnap.ModelEnum, memSnap.ModelLabel))
					if dec, dErr := m.resolveMemberQuotaRecovery(memSnap, liveModels, maxRank, CascadeRequest{
						Requested: reqModel, Role: memSnap.Role, CostTier: memSnap.CostTier,
						AllowSpillover: true, RequireStrictCrossFamily: strictCF,
						WarmLease: memSnap.KickoffDelivered, CurrentEnum: memSnap.ModelEnum, CurrentLabel: memSnap.ModelLabel,
						LastSwitchAt: memSnap.LastModelSwitchAt, HorizontalSwitches: memSnap.HorizontalSwitches,
						Buckets: m.bucketCtrl, ModelProfile: driverModelProfile(m.ls), Congestion: m.CongestionSnapshot(),
					}); dErr == nil && dec.Resolved.Enum != "" && !strings.EqualFold(dec.Resolved.Enum, memSnap.ModelEnum) {
						cascadedRes = dec.Resolved
						cascadedAlias = nonEmpty(dec.Alias, dec.Resolved.Enum)
						cascadeNote = nonEmpty(dec.Note, fmt.Sprintf("horizontal cascade (%s)", nonEmpty(dec.Operator, "op_a")))
						cascadedBucket = dec.BucketID
						cascadedFallbackFrom3P = dec.FallbackFrom3P
					}
				}
			}
		}
		cancel()
	}

	if ls, err := m.getLiveShallow(sa.swarmID); err == nil && m.lockHydrated(ls) == nil {
		task := ls.aggregate.Task(sa.taskName)
		if task == nil || task.Status != TaskStatusActive || task.Generation != sa.generation || task.Assignee != sa.assignee {
			ls.mu.Unlock()
			return
		}
		if am := ls.aggregate.Member(sa.assignee); !cascadedExpected.Matches(am) || am.State == MemberStateKilled || am.State == MemberStateMCPDetached || (am.WaitingExplicit && (!sa.waitingExplicit || ls.hasActiveChildSwarmLocked(task))) {
			ls.mu.Unlock()
			return
		}
		applied = true
		if cascadeNote != "" && checkMemberModelGuideLocked(ls, ls.aggregate.Member(sa.assignee), sa.taskName, cascadedRes.Enum, cascadedRes.Label, cascadedAlias) == nil {
			if am := ls.aggregate.Member(sa.assignee); am != nil && am.State != MemberStateKilled {
				prevLabel := nonEmpty(am.ModelLabel, nonEmpty(am.ModelRequested, "default"))
				prevReq := nonEmpty(am.ModelRequested, prevLabel)
				nextFam := inferModelFamily(cascadedRes.Label, cascadedRes.Enum, cascadedAlias)
				bucket := am.BucketID
				if cascadedBucket != "" {
					bucket = cascadedBucket
				} else if m.bucketCtrl != nil {
					bucket = m.bucketCtrl.BucketForModel(cascadedRes.Enum, cascadedRes.Label)
				}
				now := m.nowForLineage().UTC()
				next, err := ls.aggregate.AdaptMemberModel(lifecycle.AutomaticModelChange{
					Expected: cascadedExpected, Kind: lifecycle.ModelCascade,
					Requested: cascadedAlias, Enum: cascadedRes.Enum, Label: cascadedRes.Label, Family: nextFam,
					CostTier: CostTierFromRank(InferModelCostRank(cascadedRes.Label, cascadedRes.Enum, cascadedAlias)),
					BucketID: bucket, UpdateBucket: true, FallbackFrom3P: cascadedFallbackFrom3P, PreviousModel: prevReq, Now: now,
				})
				if err != nil {
					ls.mu.Unlock()
					return
				}
				*am = *next
				ls.aggregate.Touch(now)
				meta := map[string]string{
					"from_model": prevLabel,
					"to_model":   cascadedRes.Label,
					"to_enum":    cascadedRes.Enum,
					"to_alias":   cascadedAlias,
				}
				if am.BucketID != "" {
					meta["bucket_id"] = am.BucketID
				}
				if cascadedFallbackFrom3P {
					meta["fallback_from_3p"] = "true"
					meta["original_model"] = am.OriginalModel
				}
				_, _ = m.appendBoardLocked(ls, BoardEntry{
					Kind:     BoardKindSystem,
					Action:   "model_cascaded",
					Author:   RoleCoordinator,
					Mentions: []string{sa.assignee},
					TaskName: sa.taskName,
					Text:     fmt.Sprintf("Quota-cascaded @%s from %s -> %s (%s): %s", sa.assignee, prevLabel, cascadedRes.Label, cascadedRes.Enum, cascadeNote),
					Meta:     meta,
				})
				ls.aggregate.AppendAttention(AttentionEvent{
					ID:         fmt.Sprintf("cascade-%s-%d", sa.assignee, ls.aggregate.BoardSeq()),
					Timestamp:  now,
					MemberName: sa.assignee,
					Kind:       "model_cascaded",
					Summary:    fmt.Sprintf("Quota-cascaded @%s: %s -> %s", sa.assignee, prevLabel, cascadedRes.Label),
					Detail:     cascadeNote,
				})

				modelEnum = am.ModelEnum
				escNote = fmt.Sprintf(" (quota-cascaded to %s)", cascadedRes.Label)
				m.markDirtyLocked(ls)
			}
		} else if !sa.waitingExplicit && ls.aggregate.AutoEscalate() {
			escReason := fmt.Sprintf("active lease %q stayed IDLE past recovery threshold", sa.taskName)
			if len(sa.emptyChildSwarmIDs) > 0 {
				escReason = fmt.Sprintf("active lease %q stayed IDLE/ERROR with empty child swarm(s) [%s] past recovery threshold", sa.taskName, strings.Join(sa.emptyChildSwarmIDs, ", "))
			}
			if newLabel, ok := m.escalateMemberLocked(ls, sa.assignee, escReason, liveModels); ok {
				escNote = fmt.Sprintf(" (auto-escalated to %s)", newLabel)
				if am := ls.aggregate.Member(sa.assignee); am != nil {
					modelEnum = am.ModelEnum
				}
				m.markDirtyLocked(ls)
			}
		}
		ls.mu.Unlock()
	}
	if !applied {
		return
	}
	var actionHint string
	reason := fmt.Sprintf("active lease recovery on task %q%s", sa.taskName, escNote)
	if len(sa.emptyChildSwarmIDs) > 0 {
		childList := strings.Join(sa.emptyChildSwarmIDs, ", ")
		firstChild := sa.emptyChildSwarmIDs[0]
		reason = fmt.Sprintf("active lease recovery on task %q (empty_children=[%s])%s", sa.taskName, childList, escNote)
		actionHint = fmt.Sprintf("- [ACTIVE LEASE RECOVERY%s] Task %q (gen=%d) is still ACTIVE and leased to you (Purpose: %s | Criteria: %s), and your active child swarm(s) [%s] have 0 declared tasks (empty_children=[%s]). Either declare tasks via `nex_task_create(swarm_id=%q, ...)` + spawn workers inside `swarm_id=%s` and call `nex_wait(swarm_id=\"all\")` until witness auto-settle completes, OR cancel/prune the empty child via `nex_worker_manage(action=\"prune\", child_swarm_id=%q, reason=\"...\")` and submit your deliverable via `nex_work_report(swarm_id=%q, task_name=%q, content=\"...\", summary=\"...\", park=true)`.",
			escNote, sa.taskName, sa.generation, truncateWakeTaskText(sa.purpose, maxWakeTaskTextLen), truncateWakeTaskText(sa.criteria, maxWakeTaskTextLen), childList, childList, firstChild, firstChild, firstChild, sa.swarmID, sa.taskName)
	} else if sa.waitingExplicit {
		actionHint = fmt.Sprintf("- [ACTIVE LEASE RECOVERY%s] You are parked while still holding non-delegated ACTIVE task %q (gen=%d) (Purpose: %s | Criteria: %s). Resume and submit your deliverable via `nex_work_report(task_name=%q, content=\"...\", summary=\"...\", park=true)`, delegate it to a child swarm, or post a blocker to @coordinator.",
			escNote, sa.taskName, sa.generation, truncateWakeTaskText(sa.purpose, maxWakeTaskTextLen), truncateWakeTaskText(sa.criteria, maxWakeTaskTextLen), sa.taskName)
	} else {
		actionHint = fmt.Sprintf("- [ACTIVE LEASE RECOVERY%s] Task %q (gen=%d) is still ACTIVE and leased to you (Purpose: %s | Criteria: %s). Submit your deliverable via `nex_work_report(task_name=%q, content=\"...\", summary=\"...\", park=true)` using exact lowercase snake_case keys, or call `nex_wait(swarm_id=%q)` if blocked on a peer.",
			escNote, sa.taskName, sa.generation, truncateWakeTaskText(sa.purpose, maxWakeTaskTextLen), truncateWakeTaskText(sa.criteria, maxWakeTaskTextLen), sa.taskName, sa.swarmID)
	}
	m.waker.ScheduleEvent(wakeRequest{
		swarmID:      sa.swarmID,
		memberName:   sa.assignee,
		convID:       sa.assigneeConvID,
		modelEnum:    modelEnum,
		seq:          sa.boardSeq,
		reason:       reason,
		actionPrompt: actionHint,
		urgent:       true,
		commitment:   true,
	})
}

func (m *Manager) escalateStalledActiveTask(sa stalledActiveTask, cause string) {
	if sa.waitingExplicit && m.runWaitingPkgProbeDecision(sa, true) {
		return
	}
	emptySuffix := ""
	emptyInstruction := ""
	if len(sa.emptyChildSwarmIDs) > 0 {
		childList := strings.Join(sa.emptyChildSwarmIDs, ", ")
		emptySuffix = fmt.Sprintf(" empty_children=[%s]", childList)
		emptyInstruction = fmt.Sprintf(" Empty 0-task child swarm(s) [%s]: prune via `nex_worker_manage(action=\"prune\", child_swarm_id=%q, reason=\"...\")` or recover @%s to populate tasks inside `swarm_id=%s`.",
			childList, sa.emptyChildSwarmIDs[0], sa.assignee, sa.emptyChildSwarmIDs[0])
	}
	m.recordAttention(sa.swarmID, AttentionEvent{
		ID:         fmt.Sprintf("active-stall-%s-%d-%s", sa.taskName, sa.generation, sa.assignee),
		MemberName: sa.assignee,
		Kind:       "system",
		Summary:    fmt.Sprintf("Worker @%s stalled on active task %q (%s)%s", sa.assignee, sa.taskName, cause, emptySuffix),
		Detail:     fmt.Sprintf("Escalated to @coordinator for active task %q (gen=%d)%s", sa.taskName, sa.generation, emptySuffix),
	})
	if sa.coordConvID == "" {
		return
	}
	actionHint := fmt.Sprintf("- [ACTIVE LEASE ESCALATION] Task %q (gen=%d) has stalled because assignee @%s is %s.%s Re-assign via `nex_task_resolve(task_name=%q, outcome=\"incomplete\", reason=\"...\")` or switch @%s's model via `nex_worker_manage(action=\"switch_model\", name=%q, model=\"pro-next\")`.",
		sa.taskName, sa.generation, sa.assignee, cause, emptyInstruction, sa.taskName, sa.assignee, sa.assignee)
	m.waker.ScheduleEvent(wakeRequest{
		swarmID:      sa.swarmID,
		memberName:   RoleCoordinator,
		convID:       sa.coordConvID,
		modelEnum:    sa.coordModel,
		seq:          sa.boardSeq,
		reason:       fmt.Sprintf("worker @%s stalled on active task %q (%s)%s", sa.assignee, sa.taskName, cause, emptySuffix),
		actionPrompt: actionHint,
		urgent:       true,
		commitment:   true,
	})
}

func (m *Manager) reconcilePendingWake(pw pendingWakeMember) {
	ls, err := m.getLiveShallow(pw.swarmID)
	waker := m.waker
	if err != nil || waker == nil {
		return
	}
	if waker.ShouldDeferReconcile(pw.swarmID, pw.memberName, pw.convID, pw.pendingWakeSeq) {
		return
	}
	ls.mu.RLock()
	if !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
		ls.mu.RUnlock()
		return
	}
	mem := ls.aggregate.Member(pw.memberName)
	if mem == nil || mem.State == MemberStateKilled || mem.ConversationID != pw.convID || mem.PendingWakeSeq < pw.pendingWakeSeq || mem.PendingWakeSeq <= mem.LastReadSeq || mem.PendingWakeSeq <= mem.LastWokenSeq {
		ls.mu.RUnlock()
		return
	}
	req := wakeRequest{
		swarmID:    pw.swarmID,
		memberName: pw.memberName,
		convID:     pw.convID,
		modelEnum:  mem.ModelEnum,
		seq:        mem.PendingWakeSeq,
		reason:     fmt.Sprintf("reconciled missed wake through #%d while IDLE", mem.PendingWakeSeq),
		urgent:     true,
		commitment: true,
	}
	ls.mu.RUnlock()

	// Release ls.mu before scheduling: wakeRouter.ScheduleEvent may invoke
	// onExternalWake (dispatchExternalWakeRequest), which acquires ls.mu.RLock()
	// and deadlocks if a concurrent writer waits on ls.mu.Lock().
	waker.ScheduleEvent(req)
}

func (m *Manager) rewakeStalledWitness(sr stalledReviewTask, uw stalledWitnessInfo) {
	actionHint := fmt.Sprintf("- [LIVENESS RE-WAKE] Task %q (assignee=@%s, sha256=%s) has been awaiting your independent WitnessReview -> call `nex_artifact_read(swarm_id=%q, task_name=%q)` then `nex_witness_review(swarm_id=%q, task_name=%q, dissent=false|true, assessment=\"...\")`.",
		sr.taskName, sr.assignee, sr.digest, sr.swarmID, sr.taskName, sr.swarmID, sr.taskName)
	m.waker.ScheduleEvent(wakeRequest{
		swarmID:      sr.swarmID,
		memberName:   uw.name,
		convID:       uw.convID,
		modelEnum:    uw.modelEnum,
		seq:          sr.boardSeq,
		reason:       fmt.Sprintf("liveness re-wake: pending witness review on task %q", sr.taskName),
		actionPrompt: actionHint,
		urgent:       true,
		commitment:   true,
	})
}

func (m *Manager) escalateStalledWitness(sr stalledReviewTask, witnessName, cause string) {
	evID := fmt.Sprintf("witness-stall-%s-%d-%s", sr.taskName, sr.generation, witnessName)
	// The watchdog's in-memory dedup resets on restart; the persisted attention log does
	// not, so never re-wake @coordinator for a (task, gen, witness) already escalated.
	if m.hasAttentionEvent(sr.swarmID, evID) {
		return
	}
	guided := guidedReviewEnabled()
	coordConvID := sr.coordConvID
	if ls, err := m.getLiveShallow(sr.swarmID); err == nil && ls != nil {
		ls.mu.RLock()
		if ls.aggregate.Hydrated() {
			guided = guidedReviewEnabledForSwarm(ls)
			if coordConvID == "" {
				if cm := ls.aggregate.Member(RoleCoordinator); cm != nil && cm.State != MemberStateKilled {
					coordConvID = cm.ConversationID
				}
			}
		}
		ls.mu.RUnlock()
	}
	if !guided && coordConvID != "" {
		if res, err := m.SwapStalledWitness(context.Background(), SwapStalledWitnessRequest{
			SwarmID:        sr.swarmID,
			CallerConvID:   coordConvID,
			TaskName:       sr.taskName,
			StalledWitness: witnessName,
			Reason:         fmt.Sprintf("watchdog auto-swap stalled witness (%s)", cause),
		}); err == nil && res != nil {
			m.recordAttention(sr.swarmID, AttentionEvent{
				ID:         evID,
				MemberName: witnessName,
				Kind:       "system",
				Summary:    fmt.Sprintf("Auto-swapped stalled witness @%s -> @%s on task %q (%s)", witnessName, res.ReplacementWitness, sr.taskName, cause),
				Detail:     fmt.Sprintf("Rolled task %q gen %d -> %d via verifier auto-swap (receipt=%s)", sr.taskName, res.PriorGeneration, res.NewGeneration, res.Receipt.ReceiptHash),
			})
			return
		}
	}
	guidedNote := ""
	if guided {
		guidedNote = " (guided_review=true keeps named witness pins immutable; auto-swap disabled)"
	}
	m.recordAttention(sr.swarmID, AttentionEvent{
		ID:         evID,
		MemberName: witnessName,
		Kind:       "system",
		Summary:    fmt.Sprintf("Witness @%s stalled on task %q (%s)", witnessName, sr.taskName, cause),
		Detail:     fmt.Sprintf("Escalated to @coordinator for task %q (gen=%d)%s", sr.taskName, sr.generation, guidedNote),
	})
	if coordConvID == "" {
		return
	}
	actionHint := fmt.Sprintf("- [WITNESS LIVENESS ESCALATION] Task %q (gen=%d, assignee=@%s) has waited past liveness grace because required witness @%s is %s.%s Re-assign or resolve via `nex_task_resolve` / spawn replacement verifier.",
		sr.taskName, sr.generation, sr.assignee, witnessName, cause, guidedNote)
	m.waker.ScheduleEvent(wakeRequest{
		swarmID:      sr.swarmID,
		memberName:   RoleCoordinator,
		convID:       coordConvID,
		modelEnum:    sr.coordModel,
		seq:          sr.boardSeq,
		reason:       fmt.Sprintf("witness @%s unavailable on reported task %q (%s)", witnessName, sr.taskName, cause),
		actionPrompt: actionHint,
		urgent:       true,
		commitment:   true,
	})
}

func (m *Manager) isMemberWaitingExplicit(swarmID, memberName string) bool {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil || m.lockHydrated(ls) != nil {
		return false
	}
	defer ls.mu.Unlock()
	if mem := ls.aggregate.Member(memberName); mem != nil {
		return mem.WaitingExplicit
	}
	return false
}

func (m *Manager) onWakeDeferredForConversation(swarmID, memberName, expectedConversation string, seq uint64, reason string) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil || m.lockHydrated(ls) != nil {
		return
	}
	if ls.aggregate.ApplyWakeDeferred(lifecycle.WakeDeferredCommand{Member: lifecycle.MemberIdentity{Name: memberName, ConversationID: expectedConversation}, Seq: seq}) {
		m.markDirtyLocked(ls)
	}
	ls.mu.Unlock()
}

func (m *Manager) hasAttentionEvent(swarmID, eventID string) bool {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return false
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	return ls.aggregate.Hydrated() && ls.aggregate.HasAttentionID(eventID)
}
