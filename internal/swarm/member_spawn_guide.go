package swarm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
)

type spawnModelGuide struct {
	work    modelguide.Work
	family  string
	maxRank int
}

var errNoGuideModel = errors.New("model guide excludes every enabled catalog model for this assignment")

// Capture the task facts while the swarm is locked. Never pass a task pointer
// to the catalog resolver, which runs outside that lock.
func (ls *liveSwarm) spawnModelGuideLocked(req SpawnMemberRequest, role, quota, family, tier string, readOnly bool, maxRank int) spawnModelGuide {
	if specified, ok := strings.CutPrefix(strings.ToLower(strings.TrimSpace(req.Model)), "auto:"); ok {
		tier = nonEmpty(NormalizeCostTier(specified), tier)
	}
	tier = nonEmpty(tier, placement.QuotaClassDefaultTier(quota))
	if rank := CostTierRank(tier); rank > 0 && (maxRank == 0 || rank < maxRank) {
		maxRank = rank
	}
	if name := sanitizeName(req.TaskName); name != "" {
		// TaskName asks spawn to claim the task as its assignee.
		role = RoleWorker
		if rec := ls.aggregate.Task(name); rec != nil {
			work := modelGuideWork(RoleWorker, rec.CostTier, rec.ReadOnly, rec.RequiredAgent, rec.Name, rec.Purpose)
			return spawnModelGuide{work: work, family: family, maxRank: maxRank}
		}
	}
	work := modelGuideWork(role, tier, readOnly, req.Brief, req.TaskName, req.TaskPrefix, req.Agent)
	return spawnModelGuide{work: work, family: family, maxRank: maxRank}
}

func checkModelGuide(work modelguide.Work, names ...string) error {
	advice := modelGuideAdvice(work, names...)
	if !advice.Allowed {
		return fmt.Errorf("model guide declined %s work: %s", work.Role, advice.Reason)
	}
	return nil
}

// Check the proposed model again at commit time. A manual switch, recovery
// or taper can happen long after enrollment, on a different assignment.
func checkMemberModelGuideLocked(ls *liveSwarm, mem *MemberRecord, taskName string, names ...string) error {
	if mem == nil {
		return nil
	}
	active := ls.aggregate.ActiveAssignments(mem.Name)
	for _, task := range active {
		work := modelGuideWork(RoleWorker, task.CostTier, task.ReadOnly, task.RequiredAgent, task.Name, task.Purpose)
		if err := checkModelGuide(work, names...); err != nil {
			return fmt.Errorf("task %q: %w", task.Name, err)
		}
	}
	// Start routing and claims may propose a switch before taking a lease.
	if taskName != "" && IsWorkerLikeRole(mem.Role) {
		if task := ls.aggregate.Task(sanitizeName(taskName)); task != nil &&
			task.Status != TaskStatusActive && task.Status != TaskStatusReported &&
			task.Status != TaskStatusReviewed && !IsTaskTerminalStatus(task.Status) {
			return checkModelGuide(modelGuideWork(RoleWorker, task.CostTier, task.ReadOnly, task.RequiredAgent, task.Name, task.Purpose), names...)
		}
	}
	if len(active) > 0 {
		return nil
	}
	return checkModelGuide(modelGuideWork(mem.Role, mem.CostTier, false, mem.Agent, mem.Brief), names...)
}

// Check both before calling the host and when committing its answer. The
// member's enrollment or active assignment can change during resolution.
func (ls *liveSwarm) switchTargetLocked(caller, target, query string) (*MemberRecord, error) {
	if caller != target {
		if rec := ls.aggregate.Member(caller); rec == nil || rec.Role != RoleCoordinator {
			return nil, fmt.Errorf("only @coordinator or @%s itself can switch @%s's model", target, target)
		}
	}
	mem, ok := ls.aggregate.LookupMember(target)
	if !ok {
		return nil, fmt.Errorf("member @%s not found", target)
	}
	if mem.State == MemberStateKilled {
		return nil, fmt.Errorf("member @%s is killed and cannot switch models", target)
	}
	return mem, checkMemberModelGuideLocked(ls, mem, "", query)
}

func (m *Manager) resolveSwitchModel(ctx context.Context, ls *liveSwarm, caller, target, query string) (string, string, error) {
	if m.ls == nil {
		return query, query, nil
	}
	ls.mu.RLock()
	_, err := ls.switchTargetLocked(caller, target, query)
	ls.mu.RUnlock()
	if err != nil {
		return "", "", err
	}
	resolved, err := m.ls.ResolveModel(ctx, query)
	return resolved.Enum, resolved.Label, err
}

// Retain provider and bucket facts for the ordinary cascade. Disable denied
// rows on a private copy, and only score each guide once for this assignment.
func guidedCatalog(models []lsclient.ModelInfo, work modelguide.Work) ([]lsclient.ModelInfo, []uint8, error) {
	eligible := models
	cloned := false
	scores := make([]uint8, len(models))
	seen := make(map[string]modelguide.Advice)
	hasAllowed := false
	for i, candidate := range models {
		if candidate.Disabled {
			continue
		}
		id := modelguide.Match(candidate.ModelEnum, candidate.Label)
		advice, ok := seen[id]
		if !ok {
			advice = modelguide.Evaluate(id, work)
			seen[id] = advice
		}
		if advice.Allowed {
			hasAllowed = true
			scores[i] = uint8(advice.Score)
			continue
		}
		if !cloned {
			eligible = slices.Clone(models)
			cloned = true
		}
		eligible[i].Disabled = true
	}
	if cloned && !hasAllowed {
		return nil, nil, errNoGuideModel
	}
	return eligible, scores, nil
}

// The ordinary resolver owns pins, spillover and tie-breaking. Only a strictly
// better guide score can replace its pick, using the same live catalog and quota
// snapshot. In particular, a guide identifier is never sent as a model name.
func (m *Manager) resolveSpawnCascade(models []lsclient.ModelInfo, req CascadeRequest, guide spawnModelGuide, automatic bool) (CascadeDecision, error) {
	eligible, scores, err := guidedCatalog(models, guide.work)
	if err != nil {
		return CascadeDecision{}, err
	}
	base, err := ResolveModelWithCascadeFromModels(eligible, req)
	if err != nil || !automatic || req.ExplicitConcreteModel || req.StrictPin || base.FallbackFrom3P {
		return base, err
	}
	bestScore := modelGuideAdvice(guide.work, base.Resolved.Enum, base.Resolved.Label, base.Alias).Score
	best := base
	var eval *cascadeEvalContext
	var avoid map[string]bool
	for i, candidate := range eligible {
		enum, label := candidate.ModelEnum, candidate.Label
		if candidate.Disabled || enum == "" || int(scores[i]) <= bestScore || strings.EqualFold(enum, base.Resolved.Enum) {
			continue
		}
		rank := InferModelCostRank(label, enum, "")
		if !guide.permitsRank(rank, req) {
			continue
		}
		if eval == nil {
			eval = buildCascadeEvalContextWithProfile(models, req.Buckets, req.Congestion, req.Now, req.ModelProfile)
			avoid = makeAvoidCheckpointSet(req.AvoidCheckpoints)
		}
		fam := inferModelFamily(label, enum, "")
		// Never silently promote an unpinned non-verifier 1P worker (e.g. Google)
		// into a 3P provider family solely on model-guide score while 1P quota is
		// healthy; keep 3P WTU reserved for cross-family verifiers and explicit
		// 3P requests.
		if !UsesVerifierReserve(req.QuotaClass, req.Role) && !Is3PQuotaFamily(base.Family) && Is3PQuotaFamily(fam) {
			continue
		}
		// Under RequireStrictCrossFamily, preserve 1P vs 3P family boundaries,
		// while still letting 3P verifiers pick the highest-scoring 3P family
		// (e.g. preferring a healthy 3P provider over a denied/2x 3P provider).
		crossFamilyBlocked := req.RequireStrictCrossFamily && base.Family != fam &&
			!(UsesVerifierReserve(req.QuotaClass, req.Role) && Is3PQuotaFamily(base.Family) && Is3PQuotaFamily(fam))
		if guide.family != "" && guide.family != fam ||
			crossFamilyBlocked ||
			avoid[InferModelCheckpoint(label, enum, "")] ||
			!eval.isModelAvailableForQuotaClass(candidate, req.QuotaClass, req.Role, eval.hardFloorForModel(candidate), true, false) ||
			req.Congestion.IsDegraded(enum, label) ||
			m.quotaCtrl != nil && m.quotaCtrl.IsFrozen(fam) {
			continue
		}
		chosen := decisionFromModel(eval, candidate, enum, "model_guide", true, false, "", "")
		if req.Buckets != nil && (req.Buckets.IsBucketFrozen(chosen.BucketID) ||
			!UsesVerifierReserve(req.QuotaClass, req.Role) && req.Buckets.IsVerifierReserveActive(chosen.BucketID)) {
			continue
		}
		if base.Operator == "codex_host_tier" {
			chosen.Resolved.Enum = codexEnumWithTierEffort(candidate, inferCodexTargetTier(req.Requested, req))
		}
		best = chosen
		bestScore = int(scores[i])
	}
	return best, nil
}

func (g spawnModelGuide) permitsRank(rank int, req CascadeRequest) bool {
	if g.maxRank > 0 && rank > g.maxRank {
		return false
	}
	tier := g.work.Tier
	if tier == CostTierComplex && req.Role == RoleWorker && req.WorkerWidth >= 6 && !req.NoWidthDowngrade {
		tier = CostTierStandard
	}
	ceiling := CostTierRank(tier)
	return (ceiling == 0 || rank <= ceiling) && rank >= annealMinRank(tier) && rank >= annealMinRank(req.CostTier)
}
