package swarm

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm/placement"
)

func isTaskRecordMultiFileConcurrency(swarmID string, t *TaskRecord) bool {
	if t == nil || t.ReadOnly {
		return false
	}
	if !HasMultiFileOwnedScope(t.OwnedPaths) && !hasSwarmDirGlobTask(swarmID, t.Name) {
		return false
	}
	return HasConcurrencySignal(t.Name, t.Purpose, "", t.CapabilityTags, t.OwnedPaths)
}

func (ls *liveSwarm) isTaskNameMultiFileConcurrencyLocked(taskName string) bool {
	if ls == nil || !ls.aggregate.Hydrated() {
		return false
	}
	rawTask := strings.TrimSpace(taskName)
	if rawTask == "" {
		return false
	}
	t := ls.aggregate.Task(sanitizeName(rawTask))
	if t == nil {
		t = ls.aggregate.Task(rawTask)
	}
	return isTaskRecordMultiFileConcurrency(ls.swarmID, t)
}

func inferPrefixTaskRoutingLocked(swarmID string, tasks map[string]*TaskRecord, taskPrefix string) (tier string, readOnly bool, multiFileConc bool) {
	pfx := sanitizeName(taskPrefix)
	if pfx == "" {
		return "", false, false
	}
	unanimous := ""
	mixedTier := false
	hasEmptyTier := false
	allReadOnly := true
	anyNonTrivial := false
	allMultiConc := true
	matched := 0
	for _, t := range tasks {
		if t == nil || t.Assignee != "" || !strings.HasPrefix(t.Name, pfx) {
			continue
		}
		switch t.Status {
		case TaskStatusUnclaimed, TaskStatusWaitingDeps, TaskStatusWaitingGate, TaskStatusWaitingPaths:
		default:
			continue
		}
		matched++
		if !t.ReadOnly {
			allReadOnly = false
		}
		if !isTaskRecordMultiFileConcurrency(swarmID, t) {
			allMultiConc = false
		}
		tTier := NormalizeCostTier(t.CostTier)
		if tTier == "" {
			hasEmptyTier = true
			continue
		}
		if tTier != CostTierTrivial {
			anyNonTrivial = true
		}
		if unanimous == "" {
			unanimous = tTier
		} else if unanimous != tTier {
			mixedTier = true
		}
	}
	if matched == 0 {
		return "", false, false
	}
	outTier := unanimous
	if mixedTier || hasEmptyTier {
		outTier = ""
	}
	readOnly = allReadOnly && !anyNonTrivial
	if allMultiConc && !readOnly {
		multiFileConc = true
		if outTier == "" {
			outTier = CostTierComplex
		}
	}
	return outTier, readOnly, multiFileConc
}

// inferPrefixTaskContextLocked infers unanimous non-empty CostTier and whether all
// matching unclaimed/waiting tasks under taskPrefix are ReadOnly without non-trivial tiers.
func inferPrefixTaskContextLocked(tasks map[string]*TaskRecord, taskPrefix string) (string, bool) {
	tier, readOnly, _ := inferPrefixTaskRoutingLocked("", tasks, taskPrefix)
	return tier, readOnly
}

// inferSpawnTaskContextLocked infers unanimous task CostTier and whether the target
// task(s) are ReadOnly with empty/trivial tier. Caller MUST hold ls.mu; performs no RPCs.
func (ls *liveSwarm) inferSpawnTaskContextLocked(taskName, taskPrefix string) (string, bool) {
	tier, readOnly, _ := ls.inferSpawnTaskRoutingLocked(taskName, taskPrefix, "", "", nil, nil)
	return tier, readOnly
}

// inferSpawnTaskRoutingLocked infers task CostTier, ReadOnly, and whether the target
// task(s) (or fallback scoped paths + brief/tags) classify as multi-file concurrency work.
// Caller MUST hold ls.mu; performs no RPCs.
func (ls *liveSwarm) inferSpawnTaskRoutingLocked(taskName, taskPrefix, memberName, brief string, tags, scopedPaths []string) (tier string, readOnly bool, multiFileConc bool) {
	if ls != nil && ls.aggregate.Hydrated() {
		if rawTask := strings.TrimSpace(taskName); rawTask != "" {
			t := ls.aggregate.Task(sanitizeName(rawTask))
			if t == nil {
				t = ls.aggregate.Task(rawTask)
			}
			if t != nil {
				tTier := NormalizeCostTier(t.CostTier)
				if isTaskRecordMultiFileConcurrency(ls.swarmID, t) {
					if tTier == "" {
						tTier = CostTierComplex
					}
					return tTier, t.ReadOnly, true
				}
				return tTier, t.ReadOnly, false
			}
		} else if strings.TrimSpace(taskPrefix) != "" {
			tTier, ro, conc := inferPrefixTaskRoutingLocked(ls.swarmID, ls.aggregate.Tasks(), taskPrefix)
			if tTier != "" || ro || conc {
				return tTier, ro, conc
			}
		} else {
			// When a pool worker spawns without TaskName/TaskPrefix, elevate only if all
			// currently unclaimed/waiting tasks in the swarm classify as multi-file concurrency.
			matched, allConc, allCritical := 0, true, true
			for _, t := range ls.aggregate.Tasks() {
				if t == nil || t.Assignee != "" {
					continue
				}
				switch t.Status {
				case TaskStatusUnclaimed, TaskStatusWaitingDeps, TaskStatusWaitingGate, TaskStatusWaitingPaths:
				default:
					continue
				}
				matched++
				if !isTaskRecordMultiFileConcurrency(ls.swarmID, t) {
					allConc = false
					break
				}
				if NormalizeCostTier(t.CostTier) != CostTierCritical {
					allCritical = false
				}
			}
			if matched > 0 && allConc {
				if allCritical {
					return CostTierCritical, false, true
				}
				return CostTierComplex, false, true
			}
		}
	}
	if IsMultiFileConcurrencyTask(memberName, brief, "", scopedPaths, tags) {
		return CostTierComplex, false, true
	}
	return "", false, false
}

// inferSpawnHeavyComputeLocked resolves whether the target task(s) or member brief
// represent heavy compute/build/test work. explicitLightOverride is true when an
// existing TaskRecord explicitly suppressed keyword-inferred heavy compute to false.
// Caller MUST hold ls.mu.
func (ls *liveSwarm) inferSpawnHeavyComputeLocked(taskName, taskPrefix, memberName, brief string, tags []string) (heavy bool, explicitLightOverride bool) {
	if ls != nil && ls.aggregate.Hydrated() {
		if rawTask := strings.TrimSpace(taskName); rawTask != "" {
			t := ls.aggregate.Task(sanitizeName(rawTask))
			if t == nil {
				t = ls.aggregate.Task(rawTask)
			}
			if t != nil {
				if !t.HeavyCompute && InferHeavyCompute(t.Name, t.Purpose, t.CapabilityTags) {
					return false, true
				}
				return t.HeavyCompute, false
			}
			return InferHeavyCompute(rawTask, brief, tags), false
		}
		if prefix := strings.TrimSpace(taskPrefix); prefix != "" {
			matched := false
			for _, t := range ls.aggregate.Tasks() {
				if t == nil || t.Status == TaskStatusAccepted || t.Status == TaskStatusRejected {
					continue
				}
				if strings.HasPrefix(t.Name, prefix) {
					matched = true
					if t.HeavyCompute {
						return true, false
					}
				}
			}
			if matched {
				return false, false
			}
			return InferHeavyCompute(prefix, brief, tags), false
		}
	}
	return InferHeavyCompute(memberName, brief, tags), false
}

func (m *Manager) resolveEffectivePlacementPolicy(reqPolicy, swarmPolicy string) string {
	fallback := strings.TrimSpace(os.Getenv(EnvMeshPlacementPolicy))
	if m != nil {
		fallback = m.DefaultPlacementPolicy()
	}
	return placement.ResolvePolicy(reqPolicy, swarmPolicy, fallback)
}

func (m *Manager) isLocalUnderPressure(modelFamily, bucketID, role string, tracker *rootTreeTracker) bool {
	if m == nil {
		return false
	}
	facts := placement.PressureFacts{LocalLimit: m.maxLocalActiveLimit()}
	if m.localActive != nil {
		facts.LocalActive = m.localActive.Count()
	}
	if tracker != nil {
		facts.TreeActive = tracker.ConcurrentActiveCount()
		facts.TreeLimit = tracker.ConcurrentActiveLimit()
	}
	if m.quotaCtrl != nil {
		facts.FamilyFrozen = modelFamily != "" && m.quotaCtrl.IsFrozen(modelFamily)
		facts.FamilyWaiters = m.quotaCtrl.HasWaiters()
	}
	if m.bucketCtrl != nil {
		facts.BucketFamilyExhausted = modelFamily != "" && m.bucketCtrl.IsFamilyExhausted(modelFamily)
		facts.BucketFamilyFrozen = modelFamily != "" && role != "" && m.bucketCtrl.IsFamilyFrozenForRole(modelFamily, role)
		facts.BucketFrozen = bucketID != "" && m.bucketCtrl.IsBucketFrozen(bucketID)
		facts.BucketDegraded = bucketID != "" && m.bucketCtrl.IsBucketDegradedQuota(bucketID)
		facts.BucketWaiters = m.bucketCtrl.HasWaiters()
	}
	return placement.LocalUnderPressure(facts)
}

// selectSpawnHostForProfile delegates spawn placement to m.selectHostForTaskProfile,
// except when an existing TaskRecord explicitly overrode InferHeavyCompute to false:
// comlink_hooks.go:selectHostForTaskProfile re-runs InferHeavyCompute whenever
// !req.HeavyCompute && req.TaskName != "", which would otherwise flip HeavyCompute
// back to true before scoring.
func (m *Manager) selectSpawnHostForProfile(disp FederationDispatcher, req RemoteHostProfileRequest, explicitLightOverride bool) (RemoteHostProfileSelection, error) {
	if m == nil {
		return RemoteHostProfileSelection{Local: true, Peer: "local", Reason: "swarm_manager_nil"}, errors.New("swarm manager unavailable")
	}
	if !explicitLightOverride {
		return m.selectHostForTaskProfile(req)
	}
	policy := NormalizePlacementPolicy(req.PlacementPolicy)
	req.PlacementPolicy = policy
	if req.MinFreeSlots <= 0 {
		req.MinFreeSlots = 1
	}
	finishSelector := func(res RemoteHostProfileSelection) (RemoteHostProfileSelection, error) {
		if res.FailClosedError != "" {
			return res, errors.New(res.FailClosedError)
		}
		if !res.Local && strings.TrimSpace(res.Peer) == "" {
			if policy == PlacementPolicyMeshOnly {
				res.FailClosedError = "mesh_only placement failed: profile selector returned empty peer"
				return res, errors.New(res.FailClosedError)
			}
			return RemoteHostProfileSelection{
				Local:  true,
				Peer:   "local",
				Score:  res.Score,
				Reason: nonEmpty(strings.TrimSpace(res.Reason), "selector_empty_peer_fallback_local"),
			}, nil
		}
		if res.Local && strings.TrimSpace(res.Peer) == "" {
			res.Peer = "local"
		}
		return res, nil
	}
	if sel, ok := disp.(RemoteHostProfileSelector); ok {
		return finishSelector(sel.SelectHostForProfile(req))
	}
	if sel, ok := disp.(RemoteHostTaskProfileSelector); ok {
		return finishSelector(sel.SelectHostForTaskProfile(req))
	}
	// Legacy fallbacks (RemotePeerSelector / RemoteHostPicker / nil) do not read req.TaskName;
	// clearing TaskName prevents comlink_hooks re-inference while reusing its fallback/mesh_only checks.
	req.TaskName = ""
	return m.selectHostForTaskProfile(req)
}

func isFlashTrustModelQuery(query string, models []lsclient.ModelInfo, bc *BucketQuotaController) bool {
	q := strings.TrimSpace(query)
	if q == "" {
		return false
	}
	prof := currentCompiledProfile()
	if e, ok := prof.lookup(q); ok {
		if e.bucketID != "" && prof.isFlashTrustBucket(e.bucketID) {
			return true
		}
		if bc != nil && prof.isFlashTrustBucket(bc.BucketForModel(e.enum, "")) {
			return true
		}
	}
	checkModel := func(mdl lsclient.ModelInfo) bool {
		bid := mdl.BucketID
		if bid == "" {
			if hbid := prof.bucketIDForModelInfo(mdl); hbid != "" {
				bid = hbid
			} else if bc != nil {
				bid = bc.BucketForModel(mdl.ModelEnum, mdl.Label)
			}
		}
		return prof.isFlashTrustBucket(bid)
	}
	for _, mdl := range models {
		if strings.EqualFold(strings.TrimSpace(mdl.ModelEnum), q) || strings.EqualFold(strings.TrimSpace(mdl.Label), q) {
			return checkModel(mdl)
		}
	}
	qLow := strings.ToLower(q)
	for _, mdl := range models {
		for _, h := range mdl.AliasHints {
			if strings.EqualFold(strings.TrimSpace(h), qLow) {
				return checkModel(mdl)
			}
		}
	}
	if bc != nil && isFlashTrustBucket(bc.BucketForModel(q, q)) {
		return true
	}
	return false
}

type hoistedForkTarget struct {
	convID        string
	rootConvID    string
	stepIndex     int32
	workspaceMode string
}

// resolveForkTarget resolves forkFromName ONCE outside batch spawn goroutines,
// enforcing RoleVerifier fork_from prohibition (bb-21), worktree-mismatch rejection,
// and mid-RUNNING fork rejection while reusing fresh IDLE trajectory summary step counts.
func (m *Manager) resolveForkTarget(ctx context.Context, ls *liveSwarm, forkFromName, targetWSMode, targetRole string) (*hoistedForkTarget, error) {
	normFrom := normalizeMemberName(forkFromName)
	if normFrom == "" {
		return nil, nil
	}
	if strings.EqualFold(strings.TrimSpace(targetRole), RoleVerifier) {
		return nil, fmt.Errorf("nexum witness independence violation: RoleVerifier cannot use fork_from=%q (verifiers must start with an independent context window)", forkFromName)
	}
	if targetWSMode == "" {
		targetWSMode = WorkspaceInherit
	}

	ls.mu.RLock()
	fm := ls.aggregate.Member(normFrom)
	if fm == nil {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("fork_from member %q not found", forkFromName)
	}
	forkConvID := fm.ConversationID
	forkRootConvID := strings.TrimSpace(fm.ForkRootConvID)
	if forkRootConvID == "" {
		forkRootConvID = forkConvID
	}
	srcWSMode := fm.WorkspaceMode
	if srcWSMode == "" {
		srcWSMode = WorkspaceInherit
	}
	ls.mu.RUnlock()

	// Reject cross-worktree forks (a newly spawned worktree or a worktree source
	// operates on a distinct working tree whose relative file paths/HEAD diverge).
	if srcWSMode == WorkspaceWorktree || targetWSMode == WorkspaceWorktree {
		return nil, fmt.Errorf("fork_from @%s (workspace=%s) cannot fork into different worktree workspace (workspace=%s)", normFrom, srcWSMode, targetWSMode)
	}

	var stepIdx int32
	if forkConvID != "" && m.ls != nil {
		usedSummary := false
		var summaries map[string]lsclient.TrajectorySummary
		var sumErr error
		if m.waker != nil {
			summaries, sumErr = m.waker.cachedSummaries(ctx, false)
		} else {
			summaries, sumErr = m.ls.GetAllCascadeTrajectories(ctx)
		}
		if sumErr == nil {
			if sum, ok := summaries[forkConvID]; ok {
				upper := strings.ToUpper(sum.Status)
				if strings.Contains(upper, "RUNNING") {
					// Confirm against fresh trajectories so a stale 50ms cache entry never spuriously rejects an already-IDLE parent.
					if m.waker != nil {
						if fresh, fErr := m.waker.cachedSummaries(ctx, true); fErr == nil {
							if fSum, fOK := fresh[forkConvID]; fOK {
								sum = fSum
								upper = strings.ToUpper(sum.Status)
							}
						}
					}
				}
				if strings.Contains(upper, "RUNNING") {
					return nil, fmt.Errorf("cannot fork_from @%s (%s) while conversation is RUNNING; wait until IDLE", normFrom, forkConvID)
				}
				if !sum.NotFullyIdle && strings.Contains(upper, "IDLE") && sum.StepCount > 0 {
					stepIdx = int32(sum.StepCount - 1)
					usedSummary = true
				}
			}
		}
		if !usedSummary {
			snap, err := m.ls.GetCascadeTrajectory(ctx, forkConvID)
			if err == nil && snap != nil {
				if strings.Contains(strings.ToUpper(snap.Status), "RUNNING") {
					return nil, fmt.Errorf("cannot fork_from @%s (%s) while conversation is RUNNING; wait until IDLE", normFrom, forkConvID)
				}
				if snap.StepCount > 0 {
					stepIdx = snap.StepCount - 1
				}
			}
		}
	}
	return &hoistedForkTarget{
		convID:        forkConvID,
		rootConvID:    forkRootConvID,
		stepIndex:     stepIdx,
		workspaceMode: srcWSMode,
	}, nil
}
