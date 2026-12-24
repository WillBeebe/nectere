package swarm

import (
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
)

// Read the environment at the routing boundary so placement stays pure.
func loadPhase2WindowPolicyConfig() placement.Phase2WindowPolicyConfig {
	return placement.LoadPhase2WindowPolicyConfigWithLookup(os.Getenv)
}

// Phase2WindowExposure captures the resolved Phase 2 E0/E1 policy and sticky arm
// at a routing boundary. Pointer-containing fields precede scalar fields for GC efficiency.
type Phase2WindowExposure struct {
	Config             placement.Phase2WindowPolicyConfig
	Mode               string
	ExperimentID       string
	Arm                string
	StickyKey          string
	Bucket             uint64
	EffectivePct       int
	Provisional        bool
	Active             bool
	FlagActuallyRead   bool
	ShadowWindowPolicy bool
}

type phase2StickyKey struct {
	expID     string
	stickyKey string
}

type phase2PreparedKey struct {
	swarmID    string
	taskName   string
	memberName string
}

type phase2PreparedState struct {
	taskGen   uint64
	e1Granted bool
}

type phase2RoutingRuntime struct {
	mu         sync.RWMutex
	stickyArms map[phase2StickyKey]placement.Phase2WindowArmAssignment
	preparedE1 map[phase2PreparedKey]phase2PreparedState
}

var phase2RuntimeByManager sync.Map // map[*Manager]*phase2RoutingRuntime

func (m *Manager) phase2Runtime() *phase2RoutingRuntime {
	if m == nil {
		return nil
	}
	if raw, ok := phase2RuntimeByManager.Load(m); ok {
		return raw.(*phase2RoutingRuntime)
	}
	rt := &phase2RoutingRuntime{
		stickyArms: make(map[phase2StickyKey]placement.Phase2WindowArmAssignment),
		preparedE1: make(map[phase2PreparedKey]phase2PreparedState),
	}
	actual, _ := phase2RuntimeByManager.LoadOrStore(m, rt)
	return actual.(*phase2RoutingRuntime)
}

// EffectiveShadowWindowPolicy reports whether off-lock shadow window evaluation
// is active under either NECTERE_SHADOW_WINDOW_POLICY or an active Phase 2 mode.
func EffectiveShadowWindowPolicy(cfg placement.Phase2WindowPolicyConfig, shadowEnv bool) bool {
	if shadowEnv {
		return true
	}
	switch strings.ToLower(strings.TrimSpace(cfg.Mode)) {
	case placement.Phase2WindowModeShadow, placement.Phase2WindowModeAA, placement.Phase2WindowModeCanary:
		return true
	default:
		return false
	}
}

// ResolvePhase2Exposure resolves live Phase 2 E0/E1 configuration from env on every
// boundary call (supporting instant rollback when NECTERE_PHASE2_WINDOW_POLICY_MODE=off)
// and persists sticky rootSwarmID:taskName arm assignments across retries and rework.
func (m *Manager) ResolvePhase2Exposure(rootSwarmID, taskName string) Phase2WindowExposure {
	cfg := loadPhase2WindowPolicyConfig()
	return m.resolvePhase2ExposureWithConfig(cfg, ShadowWindowPolicyEnabled(), rootSwarmID, taskName)
}

func (m *Manager) resolvePhase2ExposureWithConfig(
	cfg placement.Phase2WindowPolicyConfig,
	shadowEnv bool,
	rootSwarmID, taskName string,
) Phase2WindowExposure {
	shadowOn := EffectiveShadowWindowPolicy(cfg, shadowEnv)
	mode := strings.ToLower(strings.TrimSpace(cfg.Mode))
	if mode == "" {
		mode = placement.Phase2WindowModeOff
	}
	if mode == placement.Phase2WindowModeOff {
		return Phase2WindowExposure{
			Config:             cfg,
			Mode:               placement.Phase2WindowModeOff,
			ShadowWindowPolicy: shadowOn,
		}
	}

	assign := cfg.AssignArm(rootSwarmID, taskName)
	persistEligible := (mode == placement.Phase2WindowModeAA || mode == placement.Phase2WindowModeCanary) &&
		cfg.CanaryPct > 0 && assign.StickyKey != ""

	if persistEligible && m != nil {
		if rt := m.phase2Runtime(); rt != nil {
			key := phase2StickyKey{expID: assign.ExperimentID, stickyKey: assign.StickyKey}
			rt.mu.RLock()
			prev, found := rt.stickyArms[key]
			rt.mu.RUnlock()
			if found {
				assign = prev
			} else {
				rt.mu.Lock()
				if prev2, exists := rt.stickyArms[key]; exists {
					assign = prev2
				} else {
					rt.stickyArms[key] = assign
				}
				rt.mu.Unlock()
			}
		}
	}

	return Phase2WindowExposure{
		Config:             cfg,
		Mode:               mode,
		ExperimentID:       assign.ExperimentID,
		Arm:                assign.Arm,
		StickyKey:          assign.StickyKey,
		Bucket:             assign.Bucket,
		EffectivePct:       assign.EffectivePct,
		Provisional:        assign.Provisional,
		Active:             true,
		FlagActuallyRead:   true,
		ShadowWindowPolicy: shadowOn,
	}
}

func resolveRootSwarmIDLocked(ls *liveSwarm) string {
	if ls == nil || !ls.aggregate.Hydrated() {
		return ""
	}
	if lin := ls.aggregate.Lineage(); lin != nil && strings.TrimSpace(lin.RootSwarmID) != "" {
		return strings.TrimSpace(lin.RootSwarmID)
	}
	return strings.TrimSpace(ls.aggregate.SwarmID())
}

func activeTaskNameForMemberLocked(ls *liveSwarm, mem *MemberRecord) string {
	if ls == nil || !ls.aggregate.Hydrated() || mem == nil {
		return ""
	}
	for _, tn := range ls.aggregate.TaskOrder() {
		if t := ls.aggregate.Task(tn); t != nil && t.Status == TaskStatusActive && t.Assignee == mem.Name {
			return t.Name
		}
	}
	return ""
}

// ApplyPhase2ExposureToSnapshot attaches allowlisted Phase 2 exposure metadata to snap.
// When exp.Active is false (mode=off), baseline ExperimentID/AssignedArm/FlagActuallyRead
// and Provisional values remain untouched.
func ApplyPhase2ExposureToSnapshot(snap *RouteDecisionSnapshot, exp Phase2WindowExposure, e1Granted bool) {
	if snap == nil {
		return
	}
	snap.ResolvedFlags.Phase2WindowMode = nonEmpty(strings.TrimSpace(exp.Mode), placement.Phase2WindowModeOff)
	snap.ResolvedFlags.Phase2CanaryPct = exp.Config.CanaryPct
	snap.ResolvedFlags.ShadowWindowPolicy = snap.ResolvedFlags.ShadowWindowPolicy || exp.ShadowWindowPolicy
	if !exp.Active {
		snap.ResolvedFlags.Phase2ExperimentID = ""
		snap.ResolvedFlags.Phase2AssignedArm = ""
		snap.ResolvedFlags.Phase2E1ReliefGranted = false
		return
	}
	snap.ExperimentID = exp.ExperimentID
	snap.AssignedArm = exp.Arm
	snap.FlagActuallyRead = true
	if strings.TrimSpace(snap.TaskName) == "" {
		snap.Provisional = true
	}
	snap.ResolvedFlags.Phase2ExperimentID = exp.ExperimentID
	snap.ResolvedFlags.Phase2AssignedArm = exp.Arm
	snap.ResolvedFlags.Phase2E1ReliefGranted = e1Granted
}

func (m *Manager) recordPhase2PreparedE1(swarmID, taskName, memberName string, taskGen uint64, e1Granted bool) {
	if m == nil {
		return
	}
	rt := m.phase2Runtime()
	if rt == nil {
		return
	}
	k := phase2PreparedKey{
		swarmID:    strings.TrimSpace(swarmID),
		taskName:   sanitizeName(taskName),
		memberName: normalizeMemberName(memberName),
	}
	if k.swarmID == "" || k.taskName == "" || k.memberName == "" {
		return
	}
	rt.mu.Lock()
	if e1Granted {
		rt.preparedE1[k] = phase2PreparedState{taskGen: taskGen, e1Granted: true}
	} else {
		delete(rt.preparedE1, k)
	}
	rt.mu.Unlock()
}

func (m *Manager) isPhase2PreparedE1Locked(swarmID, taskName, memberName string, taskGen uint64) bool {
	if m == nil {
		return false
	}
	rt := m.phase2Runtime()
	if rt == nil {
		return false
	}
	k := phase2PreparedKey{
		swarmID:    strings.TrimSpace(swarmID),
		taskName:   sanitizeName(taskName),
		memberName: normalizeMemberName(memberName),
	}
	rt.mu.RLock()
	st, ok := rt.preparedE1[k]
	rt.mu.RUnlock()
	return ok && st.e1Granted && st.taskGen == taskGen
}

func isTaskCriticalCutVertexLocked(st *SwarmSnapshot, taskName string, critRemain int, onCritPath bool, fanOut, transFanOut int) bool {
	_ = critRemain
	if onCritPath && (fanOut >= DefaultPlanLintCutVertexMinDownstream || transFanOut >= DefaultPlanLintCutVertexMinDownstream) {
		return true
	}
	if st == nil || len(st.Tasks) == 0 || strings.TrimSpace(taskName) == "" {
		return false
	}
	canonTarget := sanitizeName(taskName)
	bctx := jevBatchContext{
		swarmID: st.SwarmID,
		allDeps: make(map[string][]string, len(st.TaskOrder)),
	}
	items := make([]jevTaskCreateItem, 0, len(st.TaskOrder))
	for _, tn := range st.TaskOrder {
		t := st.Tasks[tn]
		if t == nil {
			continue
		}
		var deps []string
		for _, dep := range t.PendingDeps {
			up := sanitizeName(nonEmpty(dep.TaskName, dep.Input))
			if up != "" {
				deps = append(deps, up)
			}
		}
		if len(deps) > 0 {
			bctx.allDeps[t.Name] = deps
		}
		items = append(items, jevTaskCreateItem{
			name:             t.Name,
			purpose:          t.Purpose,
			acceptance:       t.AcceptanceCriteria,
			explicitCostTier: t.CostTier,
			ownedPaths:       t.OwnedPaths,
			readOnly:         t.ReadOnly,
			depCount:         len(deps),
		})
	}
	lint := AnalyzeDAGWidthAndBottlenecks(bctx, items)
	for _, bn := range lint.Bottlenecks {
		if strings.EqualFold(bn.TaskName, taskName) || strings.EqualFold(sanitizeName(bn.TaskName), canonTarget) {
			return true
		}
	}
	return false
}

// BuildShadowWindowInputFromTrace converts route trace bucket/candidate slices into
// a detached placement.ShadowWindowInput evaluated identically offline and online.
func BuildShadowWindowInputFromTrace(
	now time.Time,
	baseModel, baseBucket string,
	buckets []RouteBucketTrace,
	eligible, rejected []RouteCandidateTrace,
	queueReady int,
	workClassStats []placement.WorkClassStats,
	hardPinned bool,
) placement.ShadowWindowInput {
	shadowBuckets := make(map[string]placement.ShadowBucketState, len(buckets))
	forecastByBucket := make(map[string]placement.DemandForecast, len(buckets))
	for _, b := range buckets {
		if b.BucketID == "" {
			continue
		}
		shadowBuckets[b.BucketID] = placement.ShadowBucketState{
			ResetAt:                b.ResetAt,
			BucketID:               b.BucketID,
			Unit:                   b.Unit,
			Capacity:               b.Capacity,
			RemainingUnits:         b.RemainingUnits,
			TargetReserveUnits:     b.TargetReserveUnits,
			OutstandingCommitUnits: b.OutstandingCommitUnits,
			WindowHours:            b.WindowHours,
			Fresh:                  b.Fresh,
			KnownDeadline:          b.KnownDeadline,
			Frozen:                 b.Frozen,
			Degraded:               b.Degraded,
		}
		if strings.EqualFold(strings.TrimSpace(b.Unit), "calls") {
			hoursLeft := b.WindowHours
			if b.KnownDeadline && !b.ResetAt.IsZero() {
				hoursLeft = max(0.0, b.ResetAt.Sub(now).Hours())
			}
			forecastByBucket[b.BucketID] = placement.EstimateDemandForecast(
				hoursLeft,
				queueReady,
				workClassStats,
				DefaultEstCallsPerTask,
				DefaultEstCallsPerTask*2.0,
			)
		}
	}

	allCands := make([]placement.ShadowCandidate, 0, len(eligible)+len(rejected))
	appendCand := func(c RouteCandidateTrace) {
		allCands = append(allCands, placement.ShadowCandidate{
			ModelEnum:           c.ModelEnum,
			ModelLabel:          c.ModelLabel,
			Alias:               c.Alias,
			BucketID:            c.BucketID,
			Family:              c.Family,
			Rank:                c.Rank,
			QualityEligible:     c.QualityEligible,
			SameWindow:          c.SameWindow,
			HardPinned:          hardPinned,
			StrictFamilyBlocked: c.StrictFamilyBlocked,
			RankFloorBlocked:    c.RankFloorBlocked,
			ReworkBlocked:       c.ReworkBlocked,
		})
	}
	for _, c := range eligible {
		appendCand(c)
	}
	for _, c := range rejected {
		appendCand(c)
	}

	return placement.ShadowWindowInput{
		Now:              now,
		BaselineModel:    strings.TrimSpace(baseModel),
		BaselineBucket:   strings.TrimSpace(baseBucket),
		Buckets:          shadowBuckets,
		Candidates:       allCands,
		ForecastByBucket: forecastByBucket,
	}
}

type phase2BucketTargets struct {
	ProResetAt         time.Time
	ProModel           string
	ProBucket          string
	FlashModel         string
	FlashBucket        string
	ProQuotaPct        float64
	ProHardFloorPct    float64
	FlashQuotaPct      float64
	FlashHardFloorPct  float64
	ProDegraded        bool
	ProQuotaKnown      bool
	FlashDegraded      bool
	FlashQuotaKnown    bool
	FlashStrictBlocked bool
}

func resolvePhase2BucketTargets(
	eval *cascadeEvalContext,
	elig, rej []RouteCandidateTrace,
) phase2BucketTargets {
	var out phase2BucketTargets
	if eval == nil || eval.prof == nil {
		return out
	}
	prof := eval.prof

	findModelBucket := func(c RouteCandidateTrace) (bool, string) {
		if c.BucketID != "" {
			return true, c.BucketID
		}
		if e, ok := prof.lookup(c.ModelEnum); ok && e.bucketID != "" {
			return true, e.bucketID
		}
		return false, ""
	}

	considerCand := func(c RouteCandidateTrace) {
		okBid, bid := findModelBucket(c)
		if !okBid || bid == "" {
			return
		}
		bv := eval.buckets[bid]
		if prof.isProNextBucket(bid) && out.ProModel == "" {
			out.ProModel = c.ModelEnum
			out.ProBucket = bid
			out.ProHardFloorPct = HardQuotaFloorPctForFamily(nonEmpty(c.Family, "google"))
			if bv != nil {
				out.ProResetAt = bv.resetAt
				out.ProQuotaKnown = bv.quotaKnown
				out.ProQuotaPct = bv.quotaPct
				out.ProDegraded = isBucketRateLimited429(bv) || eval.cong.IsDegraded(c.ModelEnum, c.ModelLabel)
			}
		}
		if prof.isFlashNextBucket(bid) && out.FlashModel == "" {
			out.FlashModel = c.ModelEnum
			out.FlashBucket = bid
			out.FlashHardFloorPct = HardQuotaFloorPctForFamily(nonEmpty(c.Family, "google"))
			out.FlashStrictBlocked = c.StrictFamilyBlocked
			if bv != nil {
				out.FlashQuotaKnown = bv.quotaKnown
				out.FlashQuotaPct = bv.quotaPct
				out.FlashDegraded = isBucketRateLimited429(bv) || eval.cong.IsDegraded(c.ModelEnum, c.ModelLabel)
			}
		}
	}

	// Prefer eligible candidates first so disabled aliases in the same bucket never shadow Flash Next.
	for _, c := range elig {
		considerCand(c)
	}
	for _, c := range rej {
		considerCand(c)
	}
	// If no candidate explicitly mapped Pro Next, still inspect raw Pro Next bucket for near-reset protection.
	if out.ProBucket == "" {
		for bid, bv := range eval.buckets {
			if bv != nil && prof.isProNextBucket(bid) {
				out.ProBucket = bid
				out.ProResetAt = bv.resetAt
				out.ProQuotaKnown = bv.quotaKnown
				out.ProQuotaPct = bv.quotaPct
				out.ProHardFloorPct = HardQuotaFloorPctForFamily(nonEmpty(bv.meta.Family, "google"))
				out.ProDegraded = isBucketRateLimited429(bv)
				break
			}
		}
	}
	return out
}

func evaluatePhase2E1StartRelief(
	exp Phase2WindowExposure,
	models []lsclient.ModelInfo,
	bc *BucketQuotaController,
	cong CongestionSnapshot,
	modelProfile string,
	now time.Time,
	queueReady int,
	declaredTier string,
	taskGen uint64,
	isRework bool,
	hardPinned bool,
	strictCF bool,
	noWidthDowngrade bool,
	ddpPrior int,
	complexity TaskStartComplexity,
	onCriticalCutVertex bool,
	ownedCount, distinctPkgs int,
	startV2Profile string,
	curFamily string,
	quotaClass, role string,
) placement.E1ReliefDecision {
	if !exp.Active || exp.Config.Mode != placement.Phase2WindowModeCanary || exp.Arm != placement.Phase2WindowArmTreatment {
		return placement.E1ReliefDecision{Reason: "mode_or_arm_inactive"}
	}
	if len(models) == 0 {
		return placement.E1ReliefDecision{Reason: "no_models"}
	}
	effProfile := nonEmpty(strings.TrimSpace(modelProfile), bucketsModelProfile(bc))
	eval := buildCascadeEvalContextWithProfile(models, bc, cong, now, effProfile)
	// Evaluate against the Rank-2 standard floor (2) to determine whether Flash Next
	// is rank-eligible and holds usable-call surplus relative to Pro Next.
	stdFloor := annealMinRank(CostTierStandard)
	cascReq := CascadeRequest{
		CostTier:                 CostTierStandard,
		Role:                     role,
		QuotaClass:               quotaClass,
		StrictPin:                hardPinned,
		AllowSpillover:           !hardPinned,
		RequireStrictCrossFamily: strictCF,
		Buckets:                  bc,
		ModelProfile:             effProfile,
		Congestion:               cong,
		Now:                      now,
	}
	elig, rej, buckets := BuildRouteCandidatesAndBuckets(models, bc, cong, cascReq, nil, stdFloor, isRework, stdFloor, now)
	targets := resolvePhase2BucketTargets(eval, elig, rej)
	if targets.FlashModel == "" || targets.FlashBucket == "" {
		return placement.E1ReliefDecision{Reason: "flash_next_unavailable"}
	}
	// Evaluate Flash Next surplus against the counterfactual Rank-3/4 Pro Next baseline
	// so workers currently on Flash Next do not get excluded by same-model matching.
	baseModel := nonEmpty(targets.ProModel, "pro-next")
	baseBucket := nonEmpty(targets.ProBucket, "google-pro")
	shadowIn := BuildShadowWindowInputFromTrace(now, baseModel, baseBucket, buckets, elig, rej, queueReady, nil, hardPinned)

	strictBlocked := targets.FlashStrictBlocked || (strictCF && curFamily != "" && !strings.EqualFold(curFamily, "google"))
	return placement.EvaluateE1FlashNextRelief(placement.E1ReliefInput{
		Shadow:                shadowIn,
		Config:                exp.Config,
		ProNextResetAt:        targets.ProResetAt,
		Now:                   now,
		Arm:                   exp.Arm,
		DeclaredCostTier:      declaredTier,
		StartV2Profile:        startV2Profile,
		ProNextModel:          baseModel,
		FlashNextModel:        targets.FlashModel,
		FlashNextBucket:       targets.FlashBucket,
		ProNextQuotaPct:       targets.ProQuotaPct,
		ProNextHardFloorPct:   targets.ProHardFloorPct,
		FlashNextQuotaPct:     targets.FlashQuotaPct,
		FlashNextHardFloorPct: targets.FlashHardFloorPct,
		Generation:            int(taskGen),
		GraphDifficultyPrior:  ddpPrior,
		TechSignalMatches:     complexity.TechSignalMatches,
		OwnedPathCount:        ownedCount,
		DistinctPkgCount:      distinctPkgs,
		Rework:                isRework,
		HardPinned:            hardPinned,
		StrictFamilyBlocked:   strictBlocked,
		NoWidthDowngrade:      noWidthDowngrade,
		OnCriticalCutVertex:   onCriticalCutVertex,
		ProNextDegraded:       targets.ProDegraded,
		ProNextQuotaKnown:     targets.ProQuotaKnown,
		FlashNextDegraded:     targets.FlashDegraded,
		FlashNextQuotaKnown:   targets.FlashQuotaKnown,
	})
}

func evaluatePhase2E1CascadeGrant(
	eval *cascadeEvalContext,
	req CascadeRequest,
	cfg placement.Phase2WindowPolicyConfig,
	arm string,
	origDeclaredTier string,
	origNoWidthDowngrade bool,
	origHardPinned bool,
	startComp TaskStartComplexity,
	primModel lsclient.ModelInfo,
	primBV *cascadeBucketView,
	cand lsclient.ModelInfo,
	candBV *cascadeBucketView,
	primRank int,
) placement.E1ReliefDecision {
	if eval == nil || primBV == nil || candBV == nil || req.MidTaskTaper {
		return placement.E1ReliefDecision{Reason: "invalid_cascade_context"}
	}
	if cfg.Mode != placement.Phase2WindowModeCanary || cfg.CanaryPct <= 0 || arm != placement.Phase2WindowArmTreatment {
		return placement.E1ReliefDecision{Reason: "mode_or_arm_inactive"}
	}
	if !eval.prof.isProNextBucket(primBV.meta.BucketID) || !eval.prof.isFlashNextBucket(candBV.meta.BucketID) {
		return placement.E1ReliefDecision{Reason: "not_pro_to_flash_pair"}
	}

	gen := req.Generation
	if gen == 0 {
		gen = 1
	}
	distinctPkgs := max(req.DistinctPkgs, countDistinctPathDirs(req.OwnedPaths))
	onCutVertex := req.OnCriticalCutVertex || req.DownstreamCount >= DefaultPlanLintCutVertexMinDownstream
	startProfile := strings.TrimSpace(req.StartV2Profile)
	if startProfile == "" && strings.EqualFold(origDeclaredTier, CostTierStandard) {
		startProfile = "fast_standard"
	}

	// Build immutable candidate/bucket snapshot at standard floor (rank 2) for EvaluateShadowWindowPolicy.
	shadowReq := req
	shadowReq.CostTier = CostTierStandard
	shadowReq.CurrentEnum = primModel.ModelEnum
	shadowReq.CurrentLabel = primModel.Label
	elig, rej, buckets := BuildRouteCandidatesAndBuckets(eval.models, req.Buckets, eval.cong, shadowReq, nil, annealMinRank(CostTierStandard), req.IsRework || gen > 1, primRank, eval.now)
	shadowIn := BuildShadowWindowInputFromTrace(eval.now, primModel.ModelEnum, primBV.meta.BucketID, buckets, elig, rej, req.QueueReady, req.WorkClassStats, origHardPinned)

	strictBlocked := false
	for _, rc := range rej {
		if strings.EqualFold(rc.ModelEnum, cand.ModelEnum) && rc.StrictFamilyBlocked {
			strictBlocked = true
			break
		}
	}
	curFam := inferModelFamily(req.CurrentLabel, req.CurrentEnum, "")
	if !strictBlocked && req.RequireStrictCrossFamily {
		if curFam != "" && !strings.EqualFold(curFam, eval.familyOfModel(cand)) {
			strictBlocked = true
		} else if !strings.EqualFold(eval.familyOfModel(primModel), eval.familyOfModel(cand)) {
			strictBlocked = true
		}
	}

	return placement.EvaluateE1FlashNextRelief(placement.E1ReliefInput{
		Shadow:                shadowIn,
		Config:                cfg,
		ProNextResetAt:        primBV.resetAt,
		Now:                   eval.now,
		Arm:                   arm,
		DeclaredCostTier:      origDeclaredTier,
		StartV2Profile:        startProfile,
		ProNextModel:          primModel.ModelEnum,
		FlashNextModel:        cand.ModelEnum,
		FlashNextBucket:       candBV.meta.BucketID,
		ProNextQuotaPct:       primBV.quotaPct,
		ProNextHardFloorPct:   HardQuotaFloorPctForFamily(primBV.meta.Family),
		FlashNextQuotaPct:     candBV.quotaPct,
		FlashNextHardFloorPct: HardQuotaFloorPctForFamily(candBV.meta.Family),
		Generation:            gen,
		GraphDifficultyPrior:  req.GraphDifficultyPrior,
		TechSignalMatches:     startComp.TechSignalMatches,
		OwnedPathCount:        len(req.OwnedPaths),
		DistinctPkgCount:      distinctPkgs,
		Rework:                req.IsRework,
		HardPinned:            origHardPinned,
		StrictFamilyBlocked:   strictBlocked,
		NoWidthDowngrade:      origNoWidthDowngrade,
		OnCriticalCutVertex:   onCutVertex,
		ProNextDegraded:       eval.cong.IsDegraded(primModel.ModelEnum, primModel.Label) || eval.cong.Penalty(primModel.ModelEnum, primModel.Label) > 0 || primBV.recent429s > 0,
		ProNextQuotaKnown:     primBV.quotaKnown,
		FlashNextDegraded:     eval.cong.IsDegraded(cand.ModelEnum, cand.Label) || eval.cong.Penalty(cand.ModelEnum, cand.Label) > 0 || candBV.recent429s > 0,
		FlashNextQuotaKnown:   candBV.quotaKnown,
	})
}

// phase2CascadeTaskContext captures pointer-before-scalar task metadata under ls.mu
// for spawn and recovery CascadeRequest construction.
type phase2CascadeTaskContext struct {
	RootSwarmID         string
	TaskName            string
	DeclaredCostTier    string
	Purpose             string
	Acceptance          string
	OwnedPaths          []string
	ReadPaths           []string
	GraphDifficultyPrio int
	DownstreamCount     int
	Generation          int
	DistinctPkgs        int
	OnCriticalCutVertex bool
	IsRework            bool
	ReadOnly            bool
}

func captureCascadeTaskContextLocked(ls *liveSwarm, taskName string, mem *MemberRecord) phase2CascadeTaskContext {
	var out phase2CascadeTaskContext
	if ls == nil || !ls.aggregate.Hydrated() {
		return out
	}
	out.RootSwarmID = resolveRootSwarmIDLocked(ls)
	raw := strings.TrimSpace(taskName)
	tn := sanitizeName(raw)
	if tn == "" && mem != nil {
		raw = activeTaskNameForMemberLocked(ls, mem)
		tn = sanitizeName(raw)
	}
	out.TaskName = nonEmpty(tn, raw)
	var tr *TaskRecord
	if tn != "" {
		tr = ls.aggregate.Task(tn)
	}
	if tr == nil && raw != "" {
		tr = ls.aggregate.Task(raw)
	}
	if tr == nil {
		return out
	}
	out.TaskName = tr.Name
	out.DeclaredCostTier = tr.CostTier
	out.Purpose = tr.Purpose
	out.Acceptance = tr.AcceptanceCriteria
	out.OwnedPaths = slices.Clone(tr.OwnedPaths)
	out.ReadPaths = slices.Clone(tr.ReadPaths)
	out.GraphDifficultyPrio = tr.GraphDifficultyPrior
	out.Generation = int(tr.Generation)
	out.DistinctPkgs = countDistinctPathDirs(tr.OwnedPaths)
	out.ReadOnly = tr.ReadOnly
	out.IsRework = tr.Generation > 1 || (mem != nil && mem.AnnealBlockedGen > 0 && tr.Generation <= mem.AnnealBlockedGen)
	dagSnap := &SwarmSnapshot{Tasks: ls.aggregate.Tasks(), TaskOrder: ls.aggregate.TaskOrder()}
	_, _, critRem, onCrit, fanOut, transFan := computeTaskStartDAGMetricsLocked(dagSnap, tr.Name)
	out.DownstreamCount = fanOut
	out.OnCriticalCutVertex = isTaskCriticalCutVertexLocked(dagSnap, tr.Name, critRem, onCrit, fanOut, transFan)
	return out
}

func populateCascadePhase2Fields(req *CascadeRequest, m *Manager, fallbackSwarmID, fallbackTier string, tc phase2CascadeTaskContext) {
	if req == nil {
		return
	}
	rootID := nonEmpty(tc.RootSwarmID, strings.TrimSpace(fallbackSwarmID))
	p2Exp := m.ResolvePhase2Exposure(rootID, tc.TaskName)
	req.SwarmID = rootID
	req.TaskName = tc.TaskName
	req.DeclaredCostTier = nonEmpty(tc.DeclaredCostTier, fallbackTier)
	req.OwnedPaths = tc.OwnedPaths
	req.ReadPaths = tc.ReadPaths
	req.TaskPurpose = tc.Purpose
	req.TaskAcceptance = tc.Acceptance
	req.GraphDifficultyPrior = tc.GraphDifficultyPrio
	req.DownstreamCount = tc.DownstreamCount
	req.Generation = tc.Generation
	req.DistinctPkgs = tc.DistinctPkgs
	req.OnCriticalCutVertex = tc.OnCriticalCutVertex
	req.IsRework = tc.IsRework
	req.ReadOnly = tc.ReadOnly
	req.Phase2Mode = p2Exp.Mode
	req.Phase2ExperimentID = p2Exp.ExperimentID
	req.Phase2Arm = p2Exp.Arm
}
