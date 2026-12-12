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

// inferPrefixTaskContextLocked infers unanimous non-empty CostTier and whether all
// matching unclaimed/waiting tasks under taskPrefix are ReadOnly without non-trivial tiers.
func inferPrefixTaskContextLocked(tasks map[string]*TaskRecord, taskPrefix string) (string, bool) {
	pfx := sanitizeName(taskPrefix)
	if pfx == "" {
		return "", false
	}
	unanimous := ""
	mixedTier := false
	hasEmptyTier := false
	allReadOnly := true
	anyNonTrivial := false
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
		tier := NormalizeCostTier(t.CostTier)
		if tier == "" {
			hasEmptyTier = true
			continue
		}
		if tier != CostTierTrivial {
			anyNonTrivial = true
		}
		if unanimous == "" {
			unanimous = tier
		} else if unanimous != tier {
			mixedTier = true
		}
	}
	if matched == 0 {
		return "", false
	}
	outTier := unanimous
	if mixedTier || hasEmptyTier {
		outTier = ""
	}
	return outTier, allReadOnly && !anyNonTrivial
}

// inferSpawnTaskContextLocked infers unanimous task CostTier and whether the target
// task(s) are ReadOnly with empty/trivial tier. Caller MUST hold ls.mu; performs no RPCs.
func (ls *liveSwarm) inferSpawnTaskContextLocked(taskName, taskPrefix string) (string, bool) {
	if ls == nil || !ls.aggregate.Hydrated() {
		return "", false
	}
	if rawTask := strings.TrimSpace(taskName); rawTask != "" {
		t := ls.aggregate.Task(sanitizeName(rawTask))
		if t == nil {
			t = ls.aggregate.Task(rawTask)
		}
		if t != nil {
			return NormalizeCostTier(t.CostTier), t.ReadOnly
		}
		return "", false
	}
	return inferPrefixTaskContextLocked(ls.aggregate.Tasks(), taskPrefix)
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
	if enum, _, _, _, ok := CanonicalModelSpec(q); ok {
		if bid, ok := staticEnumBucketHints[strings.ToUpper(enum)]; ok && isFlashTrustBucket(bid) {
			return true
		}
		if bc != nil && isFlashTrustBucket(bc.BucketForModel(enum, "")) {
			return true
		}
	}
	checkModel := func(mdl lsclient.ModelInfo) bool {
		bid := mdl.BucketID
		if bid == "" {
			if hbid, ok := staticEnumBucketHints[strings.ToUpper(strings.TrimSpace(mdl.ModelEnum))]; ok {
				bid = hbid
			} else if bc != nil {
				bid = bc.BucketForModel(mdl.ModelEnum, mdl.Label)
			}
		}
		return isFlashTrustBucket(bid)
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
