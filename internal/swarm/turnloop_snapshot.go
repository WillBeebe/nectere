package swarm

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/revision"
	turnloopruntime "github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Compile-time checks that *TurnLoopController satisfies i_loop's narrow wiring interfaces.
var (
	_ turnloopruntime.StateProvider    = (*TurnLoopController)(nil)
	_ turnloopruntime.SwarmLister      = (*TurnLoopController)(nil)
	_ turnloopruntime.Actuator         = (*TurnLoopController)(nil)
	_ turnloopruntime.ActionAuthorizer = (*TurnLoopController)(nil)
)

// ReadSwarmState implements turnloopruntime.StateProvider against live Manager
// and liveSwarm aggregate state. Never holds ls.mu across PoolOwner I/O.
func (c *TurnLoopController) ReadSwarmState(ctx context.Context, swarmID string) (turnloopruntime.LiveSwarmState, error) {
	if c == nil || c.mgr == nil {
		return turnloopruntime.LiveSwarmState{}, ErrTurnLoopDisabled
	}
	ls, err := c.mgr.getLive(swarmID)
	if err != nil {
		return turnloopruntime.LiveSwarmState{}, err
	}
	if err := c.mgr.lockHydrated(ls); err != nil {
		return turnloopruntime.LiveSwarmState{}, err
	}

	if !ls.active.Load() || ls.aggregate.Status() != SwarmStatusActive {
		st := ls.aggregate.Status()
		ls.mu.Unlock()
		return turnloopruntime.LiveSwarmState{}, fmt.Errorf("%w: swarm %q status=%s", ErrTurnLoopSwarmInactive, swarmID, st)
	}

	nowUTC := c.clk.NowUTC()
	nowBoot := c.clk.BootElapsed()

	planHead := strings.TrimSpace(ls.aggregate.NexumPlanHead())
	if planHead == "" {
		planHead = strings.TrimSpace(ls.aggregate.NexumGoalID())
	}
	if planHead == "" {
		planHead = "goal-" + redactedSwarmTag(swarmID)
	}
	rootID := ls.rootSwarmID
	if rootID == "" {
		rootID = ls.swarmID
	}

	// Capture controller-owned per-swarm tracking fields before scanning aggregate.
	c.mu.Lock()
	swSt := c.ensureSwarmStateLocked(swarmID)
	starting := swSt.starting
	drainingCopy := make(map[string]bool, len(swSt.drainingMembers))
	for k, v := range swSt.drainingMembers {
		if v {
			drainingCopy[k] = true
		}
	}
	var desiredOverride *int
	if swSt.desiredTarget != nil {
		v := *swSt.desiredTarget
		desiredOverride = &v
	}
	dispatchedRevCopy := make(map[string]int, len(swSt.dispatchedReview))
	for k, v := range swSt.dispatchedReview {
		dispatchedRevCopy[k] = v
	}
	dispatchedWitnessCopy := make(map[string]bool, len(swSt.dispatchedWitness))
	for k, v := range swSt.dispatchedWitness {
		if v {
			dispatchedWitnessCopy[k] = true
		}
	}
	deferredWitnessCopy := make(map[string]bool, len(swSt.deferredWitness))
	for k, v := range swSt.deferredWitness {
		if v {
			deferredWitnessCopy[k] = true
		}
	}
	withinScope := swSt.withinScope
	var quotaOverride *contract.QuotaSnapshot
	if swSt.quotaOverride != nil {
		cp := *swSt.quotaOverride
		cp.PinnedMembers = slices.Clone(swSt.quotaOverride.PinnedMembers)
		cp.AvailableHelpers = slices.Clone(swSt.quotaOverride.AvailableHelpers)
		quotaOverride = &cp
	}
	var memoryPin *contract.MemoriaPin
	if swSt.memoryPin != nil {
		cp := *swSt.memoryPin
		memoryPin = &cp
	}
	candSplits := slices.Clone(swSt.candidateSplits)
	candMerges := slices.Clone(swSt.candidateMerges)
	var profCtx *cogito.StreamProfileContext
	if swSt.profileContext != nil {
		cp := *swSt.profileContext
		cp.ActiveVector = swSt.profileContext.ActiveVector.Clone()
		cp.AvailableProfiles = slices.Clone(swSt.profileContext.AvailableProfiles)
		if swSt.profileContext.ObservedPeakUsage != nil {
			u := *swSt.profileContext.ObservedPeakUsage
			cp.ObservedPeakUsage = &u
		}
		profCtx = &cp
	}
	c.mu.Unlock()

	members := ls.aggregate.Members()
	taskOrder := slices.Clone(ls.aggregate.TaskOrder())
	busyWorkers := collectBusyWorkersLocked(ls)

	// Build downstream dependent map to identify dependency-unlocking tasks & critical-path weight.
	downstream := make(map[string][]string, len(taskOrder))
	nonTerminalTasks := make(map[string]*TaskRecord, len(taskOrder))
	for _, tn := range taskOrder {
		t := ls.aggregate.Task(tn)
		if t == nil {
			continue
		}
		if !IsTaskTerminalStatus(t.Status) {
			nonTerminalTasks[tn] = t
			for _, dep := range t.PendingDeps {
				if dep.TaskName != "" {
					downstream[dep.TaskName] = append(downstream[dep.TaskName], tn)
				}
			}
		}
	}

	// Count live member occupancy & pinned members.
	activeCount := 0
	parkedWorkers := 0
	drainingCount := 0
	var pinnedMembers []string
	var activeWorkerModels []struct{ bid, fam string }
	var wfFingerprintParts []string

	memberNames := make([]string, 0, len(members))
	for name := range members {
		memberNames = append(memberNames, name)
	}
	slices.Sort(memberNames)

	for _, name := range memberNames {
		mem := members[name]
		if mem == nil || mem.State == MemberStateKilled {
			continue
		}
		wfFingerprintParts = append(wfFingerprintParts, fmt.Sprintf("m:%s:%s:%s:%s:%t", mem.Name, mem.Role, mem.State, mem.ModelEnum, mem.HasLeasedTask))
		if mem.Role != RoleCoordinator && isMemberHardPinnedFromTaper(mem) {
			pinnedMembers = append(pinnedMembers, mem.Name)
		}
		if mem.Role == RoleCoordinator {
			continue
		}
		if drainingCopy[mem.Name] {
			if mem.State == MemberStateWorking || busyWorkers[mem.Name] {
				drainingCount++
				activeCount++
			}
			continue
		}
		if mem.State == MemberStateWorking || busyWorkers[mem.Name] {
			activeCount++
			if mem.BucketID != "" || mem.ModelFamily != "" {
				activeWorkerModels = append(activeWorkerModels, struct{ bid, fam string }{bid: mem.BucketID, fam: mem.ModelFamily})
			}
		} else if IsDispatchableWorkerRole(mem.Role) && mem.State == MemberStateWaiting {
			parkedWorkers++
		}
	}

	// Build FrontierSummary, TaskGenerations, and live revision.GraphState.
	var (
		readyTasks      []contract.ReadyTaskView
		eligibleReviews []contract.EligibleReviewView
		blockedTasks    []contract.BlockedTaskView
		activeLeases    []contract.ActiveLeaseView
		waitingDepCount int
		activeLeaseCnt  int
	)
	taskGens := make(map[string]uint64, len(taskOrder))
	waitingReadyNames := make(map[string]bool)
	claimedWorkingWitness := make(map[string]bool)

	for _, tn := range taskOrder {
		t := ls.aggregate.Task(tn)
		if t == nil {
			continue
		}
		if t.Generation > 0 {
			taskGens[tn] = t.Generation
		}
		wfFingerprintParts = append(wfFingerprintParts, fmt.Sprintf("t:%s:%s:%d:%s:%d", tn, t.Status, t.Generation, t.Assignee, len(t.Reviews)))

		switch t.Status {
		case TaskStatusActive:
			activeLeaseCnt++
			mem := ls.aggregate.Member(t.Assignee)
			var elapsed time.Duration
			if t.ClaimedAt != nil && !t.ClaimedAt.IsZero() {
				if d := nowUTC.Sub(*t.ClaimedAt); d > 0 {
					elapsed = d
				}
			}
			role := contract.RoleWorker
			pinned := false
			safeYield := false
			if mem != nil {
				role = mapSwarmRoleToContract(mem.Role, mem.Transport)
				pinned = isMemberHardPinnedFromTaper(mem)
				safeYield = mem.WaitingExplicit
			}
			gen := t.Generation
			if gen == 0 {
				gen = 1
			}
			activeLeases = append(activeLeases, contract.ActiveLeaseView{
				TaskName:       tn,
				Generation:     gen,
				MemberName:     t.Assignee,
				MemberRole:     role,
				ModelPinned:    pinned,
				SafeYieldPoint: safeYield,
				Elapsed:        elapsed,
			})

		case TaskStatusUnclaimed:
			if !t.PlanRegistered || ls.aggregate.TaskOperationToken(tn) != 0 {
				continue
			}
			if !ls.taskDepsAndGatesReadyLocked(t) {
				waitingDepCount++
				blockedTasks = append(blockedTasks, contract.BlockedTaskView{
					TaskName: tn,
					Blocker:  contract.BlockerDependency,
					Reason:   contract.ReasonWaitingDependency,
				})
				continue
			}
			// Check OwnedPaths conflict against active leases on shared filesystem.
			if len(t.OwnedPaths) > 0 && c.mgr.findOwnedPathConflictLocked(ls, t, WorkspaceInherit) != nil {
				blockedTasks = append(blockedTasks, contract.BlockedTaskView{
					TaskName: tn,
					Blocker:  contract.BlockerWorkspaceConflict,
					Reason:   contract.ReasonWorkspaceConflict,
				})
				continue
			}
			gen := t.Generation
			if gen == 0 {
				gen = 1
			}
			reqRole := contract.RoleWorker
			if t.RequiredAgent != "" {
				if reg := c.mgr.AgentRegistry(); reg != nil {
					if desc, ok := reg.Get(t.RequiredAgent); ok && desc.CommandSpec != nil {
						reqRole = contract.RoleExec
					}
				}
			}
			cpWeight := criticalPathDepth(tn, downstream, make(map[string]bool))
			var pathDigest string
			if len(t.OwnedPaths) > 0 {
				sortedPaths := slices.Clone(t.OwnedPaths)
				slices.Sort(sortedPaths)
				pathDigest = shortSHA256Hex(sortedPaths...)
			}
			readyTasks = append(readyTasks, contract.ReadyTaskView{
				TaskName:            tn,
				Generation:          gen,
				RequiredRole:        reqRole,
				ProfileID:           c.cfg.DefaultProfileID,
				Vector:              c.cfg.DefaultTaskVector.Clone(),
				CostTier:            nonEmpty(t.CostTier, "standard"),
				DependencyUnlocking: len(downstream[tn]) > 0,
				CriticalPathWeight:  cpWeight,
				OwnedPathsDigest:    pathDigest,
			})
			waitingReadyNames[tn] = true

		case TaskStatusReported:
			gen := t.Generation
			if gen == 0 {
				gen = 1
			}
			if len(t.RequiredWitnesses) > 0 {
				activeW := len(t.Reviews)
				wakeableMissing := 0
				deadMissing := 0
				for _, wn := range t.RequiredWitnesses {
					if wn == t.Assignee || slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == wn }) {
						continue
					}
					wKey := fmt.Sprintf("%s:%d:%s", tn, t.Generation, wn)
					if dispatchedWitnessCopy[wKey] {
						activeW++
						continue
					}
					wm := ls.aggregate.Member(wn)
					if wm == nil || wm.State == MemberStateKilled {
						deadMissing++
						continue
					}
					if !isTurnLoopManagedLocalVerifier(wm) {
						// ReportWork directly wakes non-verifier, Comlink, and exec witnesses.
						activeW++
						continue
					}
					if deferredWitnessCopy[wKey] {
						// ReportWork deferred waking this local verifier to TurnLoop, so it
						// has not been notified for task@gen even if currently Working.
						wakeableMissing++
						continue
					}
					if wm.State == MemberStateWorking && !claimedWorkingWitness[wn] {
						claimedWorkingWitness[wn] = true
						activeW++
					} else {
						wakeableMissing++
					}
				}
				if wakeableMissing > 0 {
					eligibleReviews = append(eligibleReviews, contract.EligibleReviewView{
						ReviewID:        fmt.Sprintf("rev-%s-g%d", sanitizeTurnLoopToken(tn, 32), gen),
						TaskName:        tn,
						Generation:      gen,
						AuthorMember:    t.Assignee,
						ProfileID:       c.cfg.DefaultReviewProfileID,
						Vector:          c.cfg.DefaultReviewVector.Clone(),
						RequiredWitness: activeW + wakeableMissing,
						ActiveWitness:   activeW,
					})
				} else if deadMissing > 0 {
					blockedTasks = append(blockedTasks, contract.BlockedTaskView{
						TaskName: tn,
						Blocker:  contract.BlockerEvidence,
						Reason:   contract.ReasonMissingEvidence,
					})
				}
			} else {
				reqW := max(1, ls.aggregate.DefaultWitnessCount())
				revKey := fmt.Sprintf("%s:%d", tn, t.Generation)
				activeW := len(t.Reviews) + dispatchedRevCopy[revKey]
				if activeW < reqW {
					eligibleReviews = append(eligibleReviews, contract.EligibleReviewView{
						ReviewID:        fmt.Sprintf("rev-%s-g%d", sanitizeTurnLoopToken(tn, 32), gen),
						TaskName:        tn,
						Generation:      gen,
						AuthorMember:    t.Assignee,
						ProfileID:       c.cfg.DefaultReviewProfileID,
						Vector:          c.cfg.DefaultReviewVector.Clone(),
						RequiredWitness: reqW,
						ActiveWitness:   activeW,
					})
				}
			}

		case TaskStatusWaitingDeps:
			waitingDepCount++
			blockedTasks = append(blockedTasks, contract.BlockedTaskView{
				TaskName: tn,
				Blocker:  contract.BlockerDependency,
				Reason:   contract.ReasonWaitingDependency,
			})
		case TaskStatusWaitingGate:
			blockedTasks = append(blockedTasks, contract.BlockedTaskView{
				TaskName: tn,
				Blocker:  contract.BlockerPermission,
				Reason:   contract.ReasonWaitingInput,
			})
		case TaskStatusWaitingPaths:
			blockedTasks = append(blockedTasks, contract.BlockedTaskView{
				TaskName: tn,
				Blocker:  contract.BlockerWorkspaceConflict,
				Reason:   contract.ReasonWorkspaceConflict,
			})
		case TaskStatusWaitingHold:
			blockedTasks = append(blockedTasks, contract.BlockedTaskView{
				TaskName: tn,
				Blocker:  contract.BlockerInput,
				Reason:   contract.ReasonWaitingInput,
			})
		case TaskStatusBlocked:
			blockedTasks = append(blockedTasks, contract.BlockedTaskView{
				TaskName: tn,
				Blocker:  contract.BlockerStrategy,
				Reason:   contract.ReasonMissingEvidence,
			})
		}
	}

	// Ensure active worker count aligns at least with active leases so
	// WorkforceCounts never under-reports active running work.
	if activeLeaseCnt > activeCount {
		activeCount = activeLeaseCnt
	}

	// Determine effective member slot ceiling (respecting tree limit, Manager
	// maxLocalActive, and explicit TurnLoopConfig.MaxMemberSlots).
	maxSlots := c.effectiveMaxMemberSlotsLocked(ls)
	if activeCount+starting > maxSlots {
		maxSlots = activeCount + starting
	}
	additionalOpenings := max(0, maxSlots-(activeCount+starting))
	desired := activeCount + starting
	if desiredOverride != nil {
		desired = *desiredOverride
	}

	// Serial frontier detection: no independent ready tasks or eligible reviews
	// while active work runs ahead of strictly chained waiting tasks (Revision 5 §1.1 row 3).
	serialFrontier := len(readyTasks) == 0 && len(eligibleReviews) == 0 && activeLeaseCnt > 0 && waitingDepCount > 0

	// Compute live budget/quota snapshot from TreeTracker & Bucket/Family controllers.
	quotaSnap := c.computeLiveQuotaLocked(ls, pinnedMembers, activeWorkerModels)
	if quotaOverride != nil {
		quotaSnap = *quotaOverride
		if len(quotaSnap.PinnedMembers) == 0 && len(pinnedMembers) > 0 {
			quotaSnap.PinnedMembers = slices.Clone(pinnedMembers)
		}
	}

	// Build live revision.GraphState before unlocking ls.mu.
	graphState := c.buildLiveGraphStateLocked(ls, planHead, rootID, desired, activeCount)

	ls.mu.Unlock()

	// Update per-swarm monotonic revisions & wait-aging timers under c.mu.
	wfFP := shortSHA256Hex(append(wfFingerprintParts, fmt.Sprintf("start:%d:drain:%d:max:%d", starting, drainingCount, maxSlots))...)
	qFP := shortSHA256Hex(
		fmt.Sprintf("b:%d:q:%d", quotaSnap.BudgetRemainingPct, quotaSnap.QuotaRemainingPct),
		strings.Join(quotaSnap.PinnedMembers, ","),
		strings.Join(quotaSnap.AvailableHelpers, ","),
	)

	// Read authoritative PoolCapacitySnapshot strictly off-lock.
	poolSnap, poolRev, err := c.readLivePoolCapacity(ctx, swarmID, maxSlots, activeCount, len(readyTasks)+len(eligibleReviews), nowBoot)
	if err != nil {
		return turnloopruntime.LiveSwarmState{}, err
	}

	c.mu.Lock()
	swSt = c.ensureSwarmStateLocked(swarmID)
	if swSt.workforceFP != "" && swSt.workforceFP != wfFP {
		swSt.workforceRev++
	}
	swSt.workforceFP = wfFP
	if swSt.quotaFP != "" && swSt.quotaFP != qFP {
		swSt.quotaRev++
	}
	swSt.quotaFP = qFP
	quotaSnap.QuotaRev = swSt.quotaRev

	// Prune completed tasks from wait-aging tracker and record start times for new ready tasks.
	for tn := range swSt.waitSinceBoot {
		if !waitingReadyNames[tn] {
			delete(swSt.waitSinceBoot, tn)
		}
	}
	for tn := range waitingReadyNames {
		if _, exists := swSt.waitSinceBoot[tn]; !exists {
			swSt.waitSinceBoot[tn] = nowBoot
		}
	}

	wfRev := swSt.workforceRev
	demandRev := swSt.demandRev
	qRev := swSt.quotaRev
	c.mu.Unlock()

	graphState.WorkforceRev = wfRev
	graphState.DemandRev = demandRev
	graphState.PoolRev = poolRev

	return turnloopruntime.LiveSwarmState{
		SwarmID:       swarmID,
		RootSwarmID:   rootID,
		PlanHead:      planHead,
		WorkforceRev:  wfRev,
		DemandRev:     demandRev,
		PoolRev:       poolRev,
		CapabilityRev: 1,
		QuotaRev:      qRev,
		Workforce: contract.WorkforceCounts{
			Desired:            desired,
			Admitted:           activeCount,
			Starting:           starting,
			Active:             activeCount,
			Parked:             parkedWorkers,
			Draining:           drainingCount,
			AdditionalOpenings: additionalOpenings,
			MaxMemberSlots:     maxSlots,
		},
		Frontier: &contract.FrontierSummary{
			ReadyTasks:      readyTasks,
			EligibleReviews: eligibleReviews,
			BlockedTasks:    blockedTasks,
			ActiveLeases:    activeLeases,
			PendingLaunches: starting,
			SerialFrontier:  serialFrontier,
		},
		TaskGenerations: taskGens,
		Pool:            poolSnap,
		Quota:           quotaSnap,
		MemoryPin:       memoryPin,
		CandidateSplits: candSplits,
		CandidateMerges: candMerges,
		GraphState:      &graphState,
		ProfileContext:  profCtx,
		WithinScope:     withinScope,
	}, nil
}

// ReadLiveRevisions implements turnloopruntime.StateProvider for optimistic
// concurrency checks before commit and right before each action dispatch.
func (c *TurnLoopController) ReadLiveRevisions(ctx context.Context, swarmID string) (contract.LiveRevisionState, error) {
	live, err := c.ReadSwarmState(ctx, swarmID)
	if err != nil {
		return contract.LiveRevisionState{}, err
	}
	active := make(map[string]bool)
	if live.Frontier != nil {
		for _, al := range live.Frontier.ActiveLeases {
			active[al.TaskName] = true
		}
	}
	return contract.LiveRevisionState{
		PlanHead:        live.PlanHead,
		TaskGenerations: live.TaskGenerations,
		ActiveLeases:    active,
		DemandRev:       live.DemandRev,
		WorkforceRev:    live.WorkforceRev,
		PoolRev:         live.PoolRev,
	}, nil
}

// ListSwarmsForPool implements turnloopruntime.SwarmLister so pool-wide
// non-turn capacity release events can wake parked swarms without polling.
func (c *TurnLoopController) ListSwarmsForPool(_ context.Context, poolID string) ([]turnloopruntime.SwarmTarget, error) {
	if c == nil || c.mgr == nil {
		return nil, ErrTurnLoopDisabled
	}
	if poolID != "" && poolID != c.poolID {
		return nil, nil
	}
	c.mgr.mu.RLock()
	targets := make([]turnloopruntime.SwarmTarget, 0, len(c.mgr.swarms))
	for sid, ls := range c.mgr.swarms {
		if ls == nil || !ls.active.Load() {
			continue
		}
		root := ls.rootSwarmID
		if root == "" {
			root = sid
		}
		targets = append(targets, turnloopruntime.SwarmTarget{
			SwarmID:     sid,
			RootSwarmID: root,
		})
	}
	c.mgr.mu.RUnlock()
	slices.SortFunc(targets, func(a, b turnloopruntime.SwarmTarget) int {
		return strings.Compare(a.SwarmID, b.SwarmID)
	})
	return targets, nil
}

func (c *TurnLoopController) effectiveMaxMemberSlotsLocked(ls *liveSwarm) int {
	if c.cfg.MaxMemberSlots > 0 {
		return c.cfg.MaxMemberSlots
	}
	limit := c.mgr.maxLocalActiveLimit()
	if limit <= 0 {
		limit = DefaultMaxLocalActive
	}
	if ls != nil && ls.treeTracker != nil {
		if treeLim := ls.treeTracker.ConcurrentActiveLimit(); treeLim > 0 && treeLim < limit {
			limit = treeLim
		}
	}
	return limit
}

func (c *TurnLoopController) computeLiveQuotaLocked(
	ls *liveSwarm,
	pinnedMembers []string,
	activeModels []struct{ bid, fam string },
) contract.QuotaSnapshot {
	budgetPct := 100
	if ls != nil && ls.treeTracker != nil {
		if exceeded, _ := ls.treeTracker.IsBudgetExceeded(ls.swarmID, c.mgr.usageTracker); exceeded {
			budgetPct = 0
		} else {
			b := ls.treeTracker.BudgetSnapshot()
			if b.MaxTokens > 0 {
				used := ls.treeTracker.LiveUsedTokens(c.mgr.usageTracker)
				if used < b.UsedTokens {
					used = b.UsedTokens
				}
				if used >= b.MaxTokens {
					budgetPct = 0
				} else {
					pct := int(((b.MaxTokens - used) * 100) / b.MaxTokens)
					if pct == 0 {
						pct = 1
					}
					if pct < budgetPct {
						budgetPct = pct
					}
				}
			}
			if b.MaxWeightedUnits > 0 {
				if b.UsedWeightedUnits >= b.MaxWeightedUnits {
					budgetPct = 0
				} else {
					pct := int(((b.MaxWeightedUnits - b.UsedWeightedUnits) * 100) / b.MaxWeightedUnits)
					if pct == 0 {
						pct = 1
					}
					if pct < budgetPct {
						budgetPct = pct
					}
				}
			}
		}
	}

	quotaPct := 100
	if len(activeModels) > 0 && (c.mgr.bucketCtrl != nil || c.mgr.quotaCtrl != nil) {
		frozenCount := 0
		degradedCount := 0
		for _, am := range activeModels {
			frozen := (c.mgr.bucketCtrl != nil && am.bid != "" && c.mgr.bucketCtrl.IsBucketFrozen(am.bid)) ||
				(c.mgr.quotaCtrl != nil && normalizeQuotaFamily(am.fam) != "" && c.mgr.quotaCtrl.IsFrozen(am.fam))
			degraded := c.mgr.bucketCtrl != nil && am.bid != "" &&
				(c.mgr.bucketCtrl.IsBucketDegradedQuota(am.bid) || c.mgr.bucketCtrl.IsVerifierReserveActive(am.bid))
			if frozen {
				frozenCount++
			} else if degraded {
				degradedCount++
			}
		}
		if frozenCount == len(activeModels) {
			quotaPct = 0
		} else if frozenCount > 0 || degradedCount > 0 {
			quotaPct = 15
		}
	}

	var helpers []string
	if ls != nil {
		for _, mem := range ls.aggregate.Members() {
			if mem != nil && mem.State != MemberStateKilled && mem.Transport == TransportExec && mem.Agent != "" {
				if !slices.Contains(helpers, mem.Agent) {
					helpers = append(helpers, mem.Agent)
				}
			}
		}
	}
	slices.Sort(helpers)
	slices.Sort(pinnedMembers)

	return contract.QuotaSnapshot{
		BudgetRemainingPct: budgetPct,
		QuotaRemainingPct:  quotaPct,
		PinnedMembers:      pinnedMembers,
		AvailableHelpers:   helpers,
	}
}

func (c *TurnLoopController) readLivePoolCapacity(
	ctx context.Context,
	currentSwarmID string,
	maxSlots int,
	activeCount int,
	_ int,
	nowBoot time.Duration,
) (contract.PoolCapacitySnapshot, uint64, error) {
	// Authoritative external PoolOwner (Package F commons.Service or i_admit Coordinator).
	if c.cfg.PoolOwner != nil {
		st, err := c.cfg.PoolOwner.Status(ctx)
		if err != nil {
			return contract.PoolCapacitySnapshot{}, 0, fmt.Errorf("read pool owner status: %w", err)
		}
		capSnap := st.Capacity
		if capSnap.PoolID == "" {
			capSnap.PoolID = c.poolID
		}
		if capSnap.PoolIncarnation == "" {
			capSnap.PoolIncarnation = c.incID
		}
		if capSnap.OwnerEpoch == 0 {
			capSnap.OwnerEpoch = 1
		}
		rev := st.PoolRev
		if rev == 0 {
			rev = 1
		}
		return capSnap, rev, nil
	}

	// Check explicit operator/test PoolCapacitySnapshot override.
	c.mu.Lock()
	if c.poolOverride != nil {
		cp := *c.poolOverride
		cp.Envelope = c.poolOverride.Envelope.Clone()
		cp.Used = c.poolOverride.Used.Clone()
		cp.HeldUnsettled = c.poolOverride.HeldUnsettled.Clone()
		cp.Free = c.poolOverride.Free.Clone()
		rev := max(uint64(1), c.poolOverRev)
		c.mu.Unlock()
		return cp, rev, nil
	}
	// Gather anonymized sibling contention stats without exposing any sibling text.
	waitingSiblings := 0
	var oldestWait time.Duration
	for sid, st := range c.swarms {
		if sid == currentSwarmID {
			continue
		}
		if len(st.waitSinceBoot) > 0 {
			waitingSiblings++
			for _, since := range st.waitSinceBoot {
				if d := nowBoot - since; d > oldestWait {
					oldestWait = d
				}
			}
		}
	}
	c.mu.Unlock()

	// Derive explicit finite local envelope from configured caps (never from free-RAM samples).
	var env contract.ResourceVector
	if c.cfg.DefaultPoolEnvelope != nil {
		env = c.cfg.DefaultPoolEnvelope.Clone()
	} else {
		slots := int64(max(1, maxSlots))
		env = contract.ResourceVector{
			CPUMilli:  slots * c.cfg.DefaultTaskVector.CPUMilli,
			MemoryMiB: slots * c.cfg.DefaultTaskVector.MemoryMiB,
		}
	}
	used := contract.ResourceVector{
		CPUMilli:  min(env.CPUMilli, int64(activeCount)*c.cfg.DefaultTaskVector.CPUMilli),
		MemoryMiB: min(env.MemoryMiB, int64(activeCount)*c.cfg.DefaultTaskVector.MemoryMiB),
	}
	free := contract.ResourceVector{
		CPUMilli:  max(int64(0), env.CPUMilli-used.CPUMilli),
		MemoryMiB: max(int64(0), env.MemoryMiB-used.MemoryMiB),
	}
	snap := contract.PoolCapacitySnapshot{
		PoolID:          c.poolID,
		PoolIncarnation: c.incID,
		OwnerEpoch:      1,
		Envelope:        env,
		Used:            used,
		Free:            free,
		Contention: contract.DemandPressureSummary{
			WaitingSwarmCount:  waitingSiblings,
			OldestEligibleWait: oldestWait,
		},
	}
	fp := shortSHA256Hex(
		fmt.Sprintf("e:%d:%d:u:%d:%d:f:%d:%d:w:%d", env.CPUMilli, env.MemoryMiB, used.CPUMilli, used.MemoryMiB, free.CPUMilli, free.MemoryMiB, waitingSiblings),
	)
	c.mu.Lock()
	swSt := c.ensureSwarmStateLocked(currentSwarmID)
	if swSt.poolFP != "" && swSt.poolFP != fp {
		swSt.poolRev++
	}
	swSt.poolFP = fp
	rev := swSt.poolRev
	c.mu.Unlock()
	return snap, rev, nil
}

func (c *TurnLoopController) buildLiveGraphStateLocked(
	ls *liveSwarm,
	planHead, rootID string,
	desiredTarget, activeCount int,
) revision.GraphState {
	var envelope []string
	if lin := ls.aggregate.Lineage(); lin != nil {
		envelope = slices.Clone(lin.PathEnvelope)
	}
	var plannerPub nex.Public
	if ls.vault != nil {
		if _, pub, ok, err := ls.vault.Identity(RoleCoordinator); err == nil && ok {
			plannerPub = pub
		}
	}

	taskOrder := slices.Clone(ls.aggregate.TaskOrder())
	tasks := make(map[string]*revision.TaskNode, len(taskOrder))
	for _, tn := range taskOrder {
		t := ls.aggregate.Task(tn)
		if t == nil {
			continue
		}
		deps := make([]revision.TaskEdge, 0, len(t.PendingDeps))
		for _, d := range t.PendingDeps {
			deps = append(deps, revision.TaskEdge{
				TaskName:  d.TaskName,
				Slot:      d.Slot,
				InputName: d.Input,
				Outcome:   d.Outcome,
				OnSkip:    d.OnSkip,
				Required:  d.OnSkip != "continue",
			})
		}
		var activeLease *revision.ActiveLeaseInfo
		if t.Status == TaskStatusActive && t.Assignee != "" {
			role := contract.RoleWorker
			if mem := ls.aggregate.Member(t.Assignee); mem != nil {
				role = mapSwarmRoleToContract(mem.Role, mem.Transport)
			}
			leaseID := t.ProtocolID
			if leaseID == "" {
				leaseID = fmt.Sprintf("lease-%s-g%d", tn, t.Generation)
			}
			activeLease = &revision.ActiveLeaseInfo{
				LeaseID:    leaseID,
				MemberName: t.Assignee,
				MemberRole: role,
				Generation: max(uint64(1), t.Generation),
			}
		}
		minW := len(t.RequiredWitnesses)
		if d := ls.aggregate.DefaultWitnessCount(); d > minW {
			minW = d
		}
		var ac []string
		if strings.TrimSpace(t.AcceptanceCriteria) != "" {
			ac = []string{t.AcceptanceCriteria}
		}
		tasks[tn] = &revision.TaskNode{
			Name:                 tn,
			TaskID:               t.TaskID,
			PlanRegistered:       t.PlanRegistered,
			Kind:                 revision.TaskKindImplementation,
			Status:               mapSwarmTaskStatusToRevision(t.Status),
			Purpose:              t.Purpose,
			Scope:                t.Scope,
			AcceptanceCriteria:   ac,
			OwnedPaths:           slices.Clone(t.OwnedPaths),
			ReadPaths:            slices.Clone(t.ReadPaths),
			ReadOnly:             t.ReadOnly,
			Outputs:              slices.Clone(t.Outputs),
			FailureOutputs:       slices.Clone(t.FailureOutputs),
			Deps:                 deps,
			Generation:           t.Generation,
			ActiveLease:          activeLease,
			ActiveOperationToken: ls.aggregate.TaskOperationToken(tn),
			AuthorMember:         t.Assignee,
			AssignedMember:       t.Assignee,
			CostTier:             t.CostTier,
			SpeculativeGroup:     t.SpeculativeGroup,
			SupersededBy:         slices.Clone(t.SupersededBy),
			Verification: revision.VerificationPolicy{
				MinWitnessCount:          minW,
				RequiredWitnesses:        slices.Clone(t.RequiredWitnesses),
				DissentPolicy:            mapDissentPolicyToRevision(t.DissentPolicy),
				RequireReproduction:      t.ReproductionSHA256 != "",
				ReproductionMethodHash:   t.ReproductionSHA256,
				RequireAggregation:       t.AggregationSHA256 != "",
				AggregationMethodHash:    t.AggregationSHA256,
				RequireCounterexample:    t.CounterexampleSHA256 != "",
				CounterexampleMethodHash: t.CounterexampleSHA256,
			},
		}
	}

	members := make(map[string]*revision.MemberDescriptor)
	for name, mem := range ls.aggregate.Members() {
		if mem == nil || mem.State == MemberStateKilled {
			continue
		}
		subRole := ""
		if mem.Role == RolePlanner {
			subRole = "planner"
		} else if IsAttenuatedSubRole(mem.Role) {
			subRole = "attenuated_" + mem.Role
		}
		state := "idle"
		if mem.State == MemberStateWorking {
			state = "active"
		} else if mem.State == MemberStateWaiting {
			state = "parked"
		}
		members[name] = &revision.MemberDescriptor{
			Name:               name,
			Role:               mapSwarmRoleToContract(mem.Role, mem.Transport),
			SubRole:            subRole,
			State:              state,
			CanAssignWitnesses: MemberCanAssignWitnesses(mem),
			StrictPinned:       isMemberHardPinnedFromTaper(mem),
			ModelFamily:        mem.ModelFamily,
		}
	}

	var budgetState revision.BudgetState
	if ls.treeTracker != nil {
		b := ls.treeTracker.BudgetSnapshot()
		if b.MaxWeightedUnits > 0 {
			budgetState.TotalUnits = b.MaxWeightedUnits
			budgetState.SpentUnits = b.UsedWeightedUnits
		} else if b.MaxTokens > 0 {
			budgetState.TotalUnits = b.MaxTokens
			budgetState.SpentUnits = max(b.UsedTokens, ls.treeTracker.LiveUsedTokens(c.mgr.usageTracker))
		} else {
			budgetState.TotalUnits = 1000000
		}
	} else {
		budgetState.TotalUnits = 1000000
	}

	_ = activeCount
	return revision.GraphState{
		SwarmID:           ls.swarmID,
		RootSwarmID:       rootID,
		GoalID:            ls.aggregate.NexumGoalID(),
		Depth:             ls.depth,
		PlanHead:          planHead,
		TargetSlots:       desiredTarget,
		SwarmPathEnvelope: envelope,
		PlannerAuthority:  plannerPub,
		Tasks:             tasks,
		TaskOrder:         taskOrder,
		Members:           members,
		Budget:            budgetState,
	}
}

func criticalPathDepth(taskName string, downstream map[string][]string, visiting map[string]bool) int {
	if visiting[taskName] {
		return 1
	}
	visiting[taskName] = true
	defer delete(visiting, taskName)
	best := 1
	for _, child := range downstream[taskName] {
		d := 1 + criticalPathDepth(child, downstream, visiting)
		if d > best {
			best = d
		}
	}
	return best
}

func mapSwarmRoleToContract(role, transport string) contract.MemberRole {
	if transport == TransportExec {
		return contract.RoleExec
	}
	switch strings.ToLower(strings.TrimSpace(role)) {
	case RoleCoordinator:
		return contract.RoleCoordinator
	case RoleVerifier:
		return contract.RoleVerifier
	default:
		return contract.RoleWorker
	}
}

func mapSwarmTaskStatusToRevision(status string) revision.TaskStatus {
	switch status {
	case TaskStatusUnclaimed:
		return revision.StatusUnclaimed
	case TaskStatusWaitingDeps:
		return revision.StatusWaitingDeps
	case TaskStatusWaitingGate:
		return revision.StatusWaitingGate
	case TaskStatusWaitingPaths:
		return revision.StatusWaitingPaths
	case TaskStatusWaitingHold, TaskStatusBlocked:
		return revision.StatusWaitingHold
	case TaskStatusActive:
		return revision.StatusLeased
	case TaskStatusReported:
		return revision.StatusSubmitted
	case TaskStatusReviewed:
		return revision.StatusUnderReview
	case TaskStatusAccepted:
		return revision.StatusAccepted
	case TaskStatusRejected, TaskStatusIncomplete:
		return revision.StatusFailed
	case TaskStatusCancelled:
		return revision.StatusCancelled
	case TaskStatusSkipped:
		return revision.StatusSkipped
	case TaskStatusSuperseded:
		return revision.StatusSuperseded
	case TaskStatusBypassed:
		return revision.StatusBypassed
	default:
		return revision.StatusUnclaimed
	}
}

func (c *TurnLoopController) buildValidationSnapshot(swarmID string, live turnloopruntime.LiveSwarmState) contract.DecisionSnapshot {
	bootID := strings.TrimSpace(c.clk.BootID())
	if bootID == "" {
		bootID = "local-turnloop-mgr"
	}
	bootElapsed := c.clk.BootElapsed()
	if bootElapsed < 0 {
		bootElapsed = 0
	}
	policyVer := strings.TrimSpace(c.cfg.PolicyVersion)
	if policyVer == "" {
		policyVer = collective.DefaultCogitamusPolicyVersion
	}
	snap := contract.DecisionSnapshot{
		SchemaVersion:     contract.SchemaVersion,
		VocabularyVersion: contract.VocabularyVersion,
		VocabularyDigest:  contract.VocabularyDigest(),
		SnapshotID:        "val-" + redactedSwarmTag(swarmID) + "-" + shortSHA256Hex(live.PlanHead, fmt.Sprintf("%d:%d", live.WorkforceRev, live.PoolRev))[:10],
		TriggerEventID:    "val-" + shortSHA256Hex(swarmID, live.PlanHead)[:12],
		SwarmID:           swarmID,
		RootSwarmID:       nonEmpty(live.RootSwarmID, swarmID),
		ObservedAt:        c.clk.NowUTC(),
		BootID:            bootID,
		BootElapsed:       bootElapsed,
		TriggerPhase:      contract.PhasePostTurn,
		PlanHead:          live.PlanHead,
		WorkforceRev:      live.WorkforceRev,
		DemandRev:         live.DemandRev,
		PolicyVersion:     policyVer,
		PoolRev:           live.PoolRev,
		CapabilityRev:     max(uint64(1), live.CapabilityRev),
		QuotaRev:          live.QuotaRev,
		Workforce:         live.Workforce,
		TaskGenerations:   live.TaskGenerations,
		Pool:              live.Pool,
		Quota:             live.Quota,
		MemoryPin:         live.MemoryPin,
		TrustedSource:     true,
	}
	if live.Frontier != nil {
		snap.Frontier = *live.Frontier
	}
	return snap
}

func mapDissentPolicyToRevision(raw string) revision.DissentPolicy {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "block_fast", "block":
		return revision.DissentPolicyBlockFast
	case "majority":
		return revision.DissentPolicyMajority
	default:
		return revision.DissentPolicyRecord
	}
}
