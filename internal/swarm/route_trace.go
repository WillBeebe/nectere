package swarm

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"runtime/debug"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/telemetry"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
	"github.com/WillBeebe/nectere/v2/internal/swarm/resources"
)

const (
	// EnvShadowWindowPolicy enables off-lock shadow evaluation via
	// placement.EvaluateShadowWindowPolicy. Strictly disabled by default;
	// live routing behavior is never mutated regardless of this flag.
	EnvShadowWindowPolicy = "NECTERE_SHADOW_WINDOW_POLICY"

	RouteEntrySpawn         = "spawn"
	RouteEntryPreparedStart = "prepared_start"
	RouteEntryExplicitClaim = "explicit_claim"
	RouteEntryNextReady     = "next_ready"
	RouteEntryAutoDispatch  = "auto_dispatch"
	RouteEntryRecovery      = "recovery"
	RouteEntryDAGNode       = "dag_node"

	routeTraceStaleThreshold = 15 * time.Minute
	routeTraceOpTimeout      = 5 * time.Second
)

// ShadowWindowPolicyEnabled reports whether off-lock shadow window evaluation
// is explicitly enabled via NECTERE_SHADOW_WINDOW_POLICY. Defaults to false.
func ShadowWindowPolicyEnabled() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(EnvShadowWindowPolicy))) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

// RouteQueueBreakdown captures unclaimed/waiting task queue counts at decision time.
type RouteQueueBreakdown struct {
	Ready      int `json:"ready"`
	Blocked    int `json:"blocked"`
	Stalled    int `json:"stalled"`
	Ineligible int `json:"ineligible"`
}

// RouteResolvedFlags holds strictly allowlisted non-secret routing flags and thresholds.
// Pointer-containing fields precede scalar fields for GC efficiency.
type RouteResolvedFlags struct {
	TaperMode             string  `json:"taper_mode,omitempty"`
	AnnealingMode         string  `json:"annealing_mode,omitempty"`
	Phase2WindowMode      string  `json:"phase2_window_mode,omitempty"`
	Phase2ExperimentID    string  `json:"phase2_experiment_id,omitempty"`
	Phase2AssignedArm     string  `json:"phase2_assigned_arm,omitempty"`
	ComplexDemoteFloorPct float64 `json:"complex_demote_floor_pct"`
	HardFloor3PPct        float64 `json:"hard_floor_3p_pct"`
	HardFloorNon3PPct     float64 `json:"hard_floor_non3p_pct"`
	SoftFloorGooglePct    float64 `json:"soft_floor_google_pct"`
	SoftFloor3PPct        float64 `json:"soft_floor_3p_pct"`
	VerifierReservePct    float64 `json:"verifier_reserve_pct"`
	CriticalOffloadPct    float64 `json:"critical_offload_pct"`
	WTUSoftOffloadPct     float64 `json:"wtu_soft_offload_pct"`
	WTUOpBFloorPct        float64 `json:"wtu_op_b_floor_pct"`
	LiteQuotaFloorPct     float64 `json:"lite_quota_floor_pct"`
	Phase2CanaryPct       int     `json:"phase2_canary_pct,omitempty"`
	ShadowWindowPolicy    bool    `json:"shadow_window_policy"`
	PaceEnvelopeEnabled   bool    `json:"pace_envelope_enabled"`
	CallBalanceEnabled    bool    `json:"call_balance_enabled"`
	StrictCrossFamily     bool    `json:"strict_cross_family"`
	StartRoutingEnabled   bool    `json:"start_routing_enabled"`
	Phase2E1ReliefGranted bool    `json:"phase2_e1_relief_granted,omitempty"`
}

// RouteCandidateTrace captures an eligible or rejected routing candidate
// without prompts, raw file paths, credentials, or work products.
// Pointer-containing fields precede scalar fields for GC efficiency.
type RouteCandidateTrace struct {
	ModelEnum           string  `json:"model_enum"`
	ModelLabel          string  `json:"model_label,omitempty"`
	Alias               string  `json:"alias,omitempty"`
	BucketID            string  `json:"bucket_id,omitempty"`
	Family              string  `json:"family,omitempty"`
	RejectReason        string  `json:"reject_reason,omitempty"`
	Score               float64 `json:"score,omitempty"`
	QuotaPct            float64 `json:"quota_pct"`
	Rank                int     `json:"rank"`
	QualityEligible     bool    `json:"quality_eligible"`
	StrictFamilyBlocked bool    `json:"strict_family_blocked,omitempty"`
	RankFloorBlocked    bool    `json:"rank_floor_blocked,omitempty"`
	ReworkBlocked       bool    `json:"rework_blocked,omitempty"`
	SameWindow          bool    `json:"same_window,omitempty"`
}

// RouteBucketTrace captures an immutable per-bucket native-unit quota snapshot
// at decision time for deterministic offline replay and shadow evaluation.
// Pointer-containing fields precede scalar fields for GC efficiency.
type RouteBucketTrace struct {
	ResetAt                time.Time `json:"reset_at,omitempty"`
	BucketID               string    `json:"bucket_id"`
	Family                 string    `json:"family,omitempty"`
	Unit                   string    `json:"unit,omitempty"`
	Window                 string    `json:"window,omitempty"`
	Capacity               float64   `json:"capacity,omitempty"`
	QuotaPct               float64   `json:"quota_pct"`
	RemainingUnits         float64   `json:"remaining_units,omitempty"`
	TargetReserveUnits     float64   `json:"target_reserve_units,omitempty"`
	OutstandingCommitUnits float64   `json:"outstanding_commit_units,omitempty"`
	WindowHours            float64   `json:"window_hours"`
	FreezeFloorPct         float64   `json:"freeze_floor_pct"`
	SoftFloorPct           float64   `json:"soft_floor_pct"`
	VerifierReservePct     float64   `json:"verifier_reserve_pct,omitempty"`
	Recent429s             int       `json:"recent_429s,omitempty"`
	QuotaKnown             bool      `json:"quota_known"`
	Fresh                  bool      `json:"fresh"`
	KnownDeadline          bool      `json:"known_deadline"`
	Expired                bool      `json:"expired,omitempty"`
	Frozen                 bool      `json:"frozen,omitempty"`
	Degraded               bool      `json:"degraded,omitempty"`
	VerifierReserveActive  bool      `json:"verifier_reserve_active,omitempty"`
}

// RouteDecisionSnapshot is the immutable, lock-free snapshot of a routing decision
// captured across all 7 entry points before off-lock shadow evaluation and persistence.
// Pointer-containing fields precede scalar fields for GC efficiency.
type RouteDecisionSnapshot struct {
	CreatedAt            time.Time
	EligibleCandidates   []RouteCandidateTrace
	RejectedCandidates   []RouteCandidateTrace
	Buckets              []RouteBucketTrace
	WorkClassStats       []placement.WorkClassStats
	DecisionID           string
	SwarmID              string
	TaskName             string
	MemberName           string
	EntryPoint           string
	Role                 string
	DeclaredCostTier     string
	EffectiveCostTier    string
	PreArbiterProfile    string
	PostArbiterProfile   string
	PostRuleProfile      string
	RankFloorReason      string
	CurrentModel         string
	BaselineModel        string
	BaselineBucket       string
	BaselineOperator     string
	ExperimentID         string
	AssignedArm          string
	RuntimeRev           string
	ProfileSHA256        string
	ScheduleSHA256       string
	SpecialistIDs        string
	FirstCallModel       string
	FirstCallBucket      string
	OutcomeStatus        string
	ResolvedFlags        RouteResolvedFlags
	Queue                RouteQueueBreakdown
	Generation           uint64
	OptimizerSeq         uint64
	MemberRank           int
	OwnedPathsCount      int
	DistinctPkgs         int
	WorkerWidth          int
	GraphDifficultyPrior int
	EffectiveRankFloor   int
	Provisional          bool
	ReadOnly             bool
	HardPinned           bool
	IsRework             bool
	FlagActuallyRead     bool
}

var (
	routeTraceSeq atomic.Uint64

	routeRuntimeRevOnce sync.Once
	routeRuntimeRevVal  string

	routeProfileDigestMu  sync.Mutex
	routeProfileDigestRef *compiledProfile
	routeProfileDigestHex string

	routeTraceMu             sync.Mutex
	routeTraceInFlight       = make(map[*Manager]*routeTraceWaiter)
	routeTraceQueues         = make(map[routeTraceDecisionKey]*routeTraceDecisionQueue)
	routeTraceBeforeInsertFn func(decisionID string) // test-only hook guarded by routeTraceMu
)

type routeTraceWaiter struct {
	done chan struct{}
	n    int
}

type routeTraceDecisionKey struct {
	mgr        *Manager
	decisionID string
}

type routeTraceDecisionQueue struct {
	ops []func()
}

func newRouteDecisionID(entryPoint string, now time.Time) string {
	ep := strings.TrimSpace(entryPoint)
	if ep == "" {
		ep = "route"
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	return fmt.Sprintf("rt-%s-%d-%d", ep, now.UnixNano(), routeTraceSeq.Add(1))
}

func routeRuntimeRev() string {
	routeRuntimeRevOnce.Do(func() {
		rev := "dev"
		if bi, ok := debug.ReadBuildInfo(); ok && bi != nil {
			for _, s := range bi.Settings {
				if s.Key == "vcs.revision" && strings.TrimSpace(s.Value) != "" {
					rev = strings.TrimSpace(s.Value)
					if len(rev) > 12 {
						rev = rev[:12]
					}
					break
				}
			}
			if rev == "dev" && strings.TrimSpace(bi.Main.Version) != "" && bi.Main.Version != "(devel)" {
				rev = strings.TrimSpace(bi.Main.Version)
			}
		}
		routeRuntimeRevVal = rev
	})
	return routeRuntimeRevVal
}

func routeProfileSHA256() string {
	prof := currentCompiledProfile()
	routeProfileDigestMu.Lock()
	if routeProfileDigestRef == prof && routeProfileDigestHex != "" {
		hexVal := routeProfileDigestHex
		routeProfileDigestMu.Unlock()
		return hexVal
	}
	routeProfileDigestMu.Unlock()

	raw, err := json.Marshal(modelprofile.Active())
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(raw)
	hexVal := hex.EncodeToString(sum[:])

	routeProfileDigestMu.Lock()
	routeProfileDigestRef = prof
	routeProfileDigestHex = hexVal
	routeProfileDigestMu.Unlock()
	return hexVal
}

// CollectAllowlistedRouteFlags snapshots strictly allowlisted non-secret routing flags.
func CollectAllowlistedRouteFlags(taperMode, annealMode string, shadowOn, paceOn, callBalOn, strictCF, startRoutingOn bool) RouteResolvedFlags {
	p2Cfg := loadPhase2WindowPolicyConfig()
	return RouteResolvedFlags{
		TaperMode: strings.TrimSpace(taperMode), AnnealingMode: strings.TrimSpace(annealMode),
		Phase2WindowMode:      nonEmpty(strings.TrimSpace(p2Cfg.Mode), placement.Phase2WindowModeOff),
		ComplexDemoteFloorPct: ComplexDemoteFloorPct(), HardFloor3PPct: HardQuotaFloorPctForFamily("anthropic"),
		HardFloorNon3PPct: HardQuotaFloorPctForFamily("google"), SoftFloorGooglePct: resources.SoftQuotaFloorPctForFamily("google"),
		SoftFloor3PPct: resources.SoftQuotaFloorPctForFamily("anthropic"), VerifierReservePct: VerifierReservePct(),
		CriticalOffloadPct: CriticalOffloadPct(), WTUSoftOffloadPct: WTUSoftOffloadPct(), WTUOpBFloorPct: WTUOpBFloorPct(),
		LiteQuotaFloorPct: LiteQuotaFloorPct(), Phase2CanaryPct: p2Cfg.CanaryPct,
		ShadowWindowPolicy:  shadowOn || EffectiveShadowWindowPolicy(p2Cfg, false),
		PaceEnvelopeEnabled: paceOn, CallBalanceEnabled: callBalOn, StrictCrossFamily: strictCF, StartRoutingEnabled: startRoutingOn,
	}
}

func formatRouteSpecialistIDs(ids ...string) string {
	seen := make(map[string]struct{}, len(ids))
	out := make([]string, 0, len(ids))
	for _, raw := range ids {
		tok := strings.TrimSpace(raw)
		if tok == "" || strings.ContainsAny(tok, "/\\ \t\r\n") {
			continue
		}
		low := strings.ToLower(tok)
		if _, dup := seen[low]; dup {
			continue
		}
		seen[low] = struct{}{}
		out = append(out, tok)
	}
	sort.Strings(out)
	return strings.Join(out, ",")
}

// AnnealMinRank returns the minimum capability rank allowed for costTier.
func AnnealMinRank(costTier string) int {
	return annealMinRank(costTier)
}

// ResolveRouteCascadeProfileName returns the deterministic cascade profile name
// resolved for req against models without mutating any live state.
func ResolveRouteCascadeProfileName(models []lsclient.ModelInfo, req CascadeRequest) string {
	effProfile := nonEmpty(strings.TrimSpace(req.ModelProfile), bucketsModelProfile(req.Buckets))
	eval := buildCascadeEvalContextWithProfile(models, req.Buckets, req.Congestion, req.Now, effProfile)
	isAuto, effectiveTier := placement.ParseAutoRequest(strings.TrimSpace(req.Requested), req.CostTier, req.IsAuto)
	quota := resolveMemberQuota(req.QuotaClass, req.Role)
	if quota.ZeroTokenExec && isAuto {
		return "zero_token"
	}
	return resolveCascadeProfile(req, eval, isAuto, effectiveTier).name
}

func buildRouteBucketTrace(bid string, bv *cascadeBucketView, allCtrl map[string]BucketStatus, bc *BucketQuotaController, usesReserve bool, now time.Time) RouteBucketTrace {
	tr, in := RouteBucketTrace{BucketID: bid}, telemetry.F5RouteBucketIn{UsesReserve: usesReserve, EstCallsPerTask: DefaultEstCallsPerTask}
	if bv != nil {
		tr.Family, tr.Unit, tr.Window, tr.Capacity = bv.meta.Family, bv.meta.Unit, bv.meta.Window, bv.meta.Capacity
		tr.WindowHours, tr.FreezeFloorPct, tr.SoftFloorPct = placement.ResolveWindowHours(bv.meta.Window), bv.freezeFloorPct, resources.SoftQuotaFloorPctForFamily(bv.meta.Family)
		tr.VerifierReservePct, tr.VerifierReserveActive = bv.verifierReservePct, bv.verifierReserveActive
		tr.Recent429s, tr.QuotaKnown, tr.ResetAt, tr.KnownDeadline, tr.Expired = bv.recent429s, bv.quotaKnown, bv.resetAt, !bv.resetAt.IsZero(), bv.expired
		stale := !bv.expired && bv.quotaKnown && bc != nil && bc.LastQuotaPollAge(bid, now) > routeTraceStaleThreshold
		in.FromBv, in.QuotaKnown, in.QuotaPct, in.Capacity = true, bv.quotaKnown, bv.quotaPct, bv.meta.Capacity
		in.Expired, in.Frozen, in.DisabledAll, in.RateLimited429 = bv.expired, bv.frozen, bv.disabledAll, isBucketRateLimited429(bv)
		in.DegradedQuota, in.FreezeFloorPct, in.VerifierReservePct, in.StaleAgeExceeded = bc != nil && bc.IsBucketDegradedQuota(bid), bv.freezeFloorPct, bv.verifierReservePct, stale
	} else if st, ok := allCtrl[bid]; ok {
		tr.Family, tr.Unit, tr.Capacity = st.Family, st.Unit, st.Capacity
		tr.WindowHours, tr.SoftFloorPct = placement.DefaultUrgencyHorizonHours, resources.SoftQuotaFloorPctForFamily(st.Family)
		tr.QuotaKnown, tr.ResetAt, tr.KnownDeadline = st.QuotaKnown, st.ResetAt, !st.ResetAt.IsZero()
		r429 := bc.Recent429Count(bid)
		tr.Recent429s, tr.VerifierReservePct, tr.VerifierReserveActive = r429, st.VerifierReservePct, st.VerifierReserveActive
		stale := st.QuotaKnown && (!tr.KnownDeadline || st.ResetAt.After(now)) && bc != nil && bc.LastQuotaPollAge(bid, now) > routeTraceStaleThreshold
		in.FromCtrl, in.QuotaKnown, in.QuotaPct, in.Capacity = true, st.QuotaKnown, st.QuotaPct, st.Capacity
		in.KnownDeadline, in.ResetAfterNow, in.Frozen, in.DisabledAll = tr.KnownDeadline, st.ResetAt.After(now), st.Frozen, st.DisabledAll
		in.DegradedQuota, in.Recent429s, in.StaleAgeExceeded = bc.IsBucketDegradedQuota(bid), int64(r429), stale
	}
	if st, ok := allCtrl[bid]; ok && st.InFlight > 0 {
		in.InFlight, in.IsCallsUnit = int64(st.InFlight), strings.EqualFold(strings.TrimSpace(tr.Unit), "calls")
	}
	if bo, err := telemetry.TryAppEvalRouteBucketTrace(in); err == nil {
		tr.QuotaPct, tr.Frozen, tr.Degraded, tr.Fresh = bo.QuotaPct, bo.Frozen, bo.Degraded, bo.Fresh
		tr.RemainingUnits, tr.TargetReserveUnits, tr.OutstandingCommitUnits = bo.RemainingUnits, bo.TargetReserveUnits, bo.OutstandingCommitUnits
	}
	return tr
}

// BuildRouteCandidatesAndBuckets builds deterministic, prompt/path/secret-free
// eligible candidates, rejected candidates, and native-unit bucket snapshots
// from the live model catalog and quota controller state.
func BuildRouteCandidatesAndBuckets(models []lsclient.ModelInfo, bc *BucketQuotaController, cong CongestionSnapshot, req CascadeRequest, guide *modelguide.Work, effectiveRankFloor int, isRework bool, curRank int, now time.Time) (eligible, rejected []RouteCandidateTrace, buckets []RouteBucketTrace) {
	return BuildRouteCandidatesAndBucketsWithEligibility(models, bc, cong, req, guide, nil, nil, effectiveRankFloor, isRework, curRank, now)
}

func BuildRouteCandidatesAndBucketsWithEligibility(models []lsclient.ModelInfo, bc *BucketQuotaController, cong CongestionSnapshot, req CascadeRequest, guide *modelguide.Work, eligOpts *eligibilityOptions, task *TaskRecord, effectiveRankFloor int, isRework bool, curRank int, now time.Time) (eligible, rejected []RouteCandidateTrace, buckets []RouteBucketTrace) {
	if now.IsZero() {
		now = bc.now().UTC()
	}
	effProfile := nonEmpty(strings.TrimSpace(req.ModelProfile), bucketsModelProfile(bc))
	eval := buildCascadeEvalContextWithProfile(models, bc, cong, now, effProfile)
	prof, usesReserve := eval.prof, UsesVerifierReserve(req.QuotaClass, req.Role)

	seenBuckets, bucketIDs := make(map[string]struct{}, len(eval.buckets)), make([]string, 0, len(eval.buckets))
	addBucket := func(bid string) {
		if _, ok := seenBuckets[bid]; !ok && strings.TrimSpace(bid) != "" {
			seenBuckets[bid], bucketIDs = struct{}{}, append(bucketIDs, bid)
		}
	}
	for bid := range eval.buckets {
		addBucket(bid)
	}
	var allCtrl map[string]BucketStatus
	if bc != nil {
		allCtrl = bc.AllStatuses()
		for bid := range allCtrl {
			addBucket(bid)
		}
	}
	sort.Strings(bucketIDs)
	buckets = make([]RouteBucketTrace, len(bucketIDs))
	for i, bid := range bucketIDs {
		buckets[i] = buildRouteBucketTrace(bid, eval.buckets[bid], allCtrl, bc, usesReserve, now)
	}

	var baseResetAt time.Time
	var baseBid, baseFam string
	if curRef := nonEmpty(req.CurrentEnum, nonEmpty(req.CurrentLabel, req.Requested)); curRef != "" {
		if m, _, ok := matchModelInCatalogWithProfile(models, curRef, prof); ok {
			baseFam = eval.familyOfModel(m)
			if bv := eval.bucketOfModel(m); bv != nil {
				baseBid, baseResetAt = bv.meta.BucketID, bv.resetAt
			}
		}
	}
	avoidCPs, sortedModels := makeAvoidCheckpointSet(req.AvoidCheckpoints), slices.Clone(models)
	sort.Slice(sortedModels, func(i, j int) bool {
		return sortedModels[i].ModelEnum < sortedModels[j].ModelEnum || (sortedModels[i].ModelEnum == sortedModels[j].ModelEnum && sortedModels[i].Label < sortedModels[j].Label)
	})
	eligible, rejected, cands := make([]RouteCandidateTrace, 0, len(sortedModels)), make([]RouteCandidateTrace, 0, len(sortedModels)), make([]RouteCandidateTrace, len(sortedModels))
	candIns := make([]telemetry.F5RouteCandidateIn, len(sortedModels))

	for i, m := range sortedModels {
		alias, fam := prof.canonicalAliasForModel(m), eval.familyOfModel(m)
		rank, bv := prof.inferCostRank(m.Label, m.ModelEnum, alias), eval.bucketOfModel(m)
		bid, quotaPct := "", -1.0
		var candReset time.Time
		if bv != nil {
			bid, candReset = bv.meta.BucketID, bv.resetAt
			if bv.quotaKnown {
				quotaPct = bv.quotaPct
			}
		} else if m.QuotaKnown {
			quotaPct = m.QuotaPct
		}
		cands[i] = RouteCandidateTrace{
			ModelEnum: strings.TrimSpace(m.ModelEnum), ModelLabel: strings.TrimSpace(m.Label), Alias: alias,
			BucketID: bid, Family: fam, QuotaPct: quotaPct, Rank: rank,
			SameWindow: !baseResetAt.IsZero() && !candReset.IsZero() && math.Abs(candReset.Sub(baseResetAt).Hours()) <= 1.0,
		}
		if bv != nil {
			cands[i].Score = scoreCascadeCandidate(eval, m, 0, req, 0, baseBid)
		}
		entry, known := prof.lookupModelInfo(m)
		var gDis, bvFrz, bv429, bvRes bool
		var gReason string
		if guide != nil || eligOpts != nil || task != nil {
			var w modelguide.Work
			if guide != nil {
				w = *guide
			} else if task != nil {
				var hints []string
				hints = append(hints, task.RequiredAgent, task.Name, task.Purpose)
				if req.Role == RoleVerifier {
					hints = append(hints, task.OwnedPaths...)
				}
				w = modelGuideWork(nonEmpty(req.Role, RoleWorker), nonEmpty(task.CostTier, req.CostTier), task.ReadOnly, hints...)
			} else {
				w = modelGuideWork(nonEmpty(req.Role, RoleWorker), req.CostTier, false)
			}
			var opt eligibilityOptions
			if eligOpts != nil {
				opt = *eligOpts
			} else if task != nil {
				opt = lookupCompatEligibilityOptions(nil, task)
			}
			if req.StrictPin {
				opt.StrictPin = true
			}
			if opt.Capacity == nil {
				opt.Capacity = &modelguide.CapacityFacts{Healthy: true, BudgetOK: true, Reserved: true}
			}
			modelFam := inferModelFamily(m.Label, m.ModelEnum, alias)
			candMem := &MemberRecord{
				Role:           req.Role,
				ModelEnum:      m.ModelEnum,
				ModelLabel:     m.Label,
				ModelFamily:    modelFam,
				ProviderFamily: modelFam,
			}
			if strings.TrimSpace(m.ModelEnum) == "" && strings.TrimSpace(alias) != "" {
				candMem.ModelRequested = alias
			}
			dec := evaluateEligibilityDecision(w, candMem, task, opt, m.ModelEnum, m.Label, alias)
			if !dec.Allowed {
				reason := dec.Code
				if dec.Code == modelguide.OutcomeDenyExistingPolicy && strings.TrimSpace(dec.Advice.Reason) != "" {
					reason = dec.Advice.Reason
				}
				gDis, gReason = true, f5ClampUTF8(reason, 64)
			}
		}
		if bv != nil {
			bvFrz, bv429, bvRes = eval.isBucketFrozenForFloor(bv, eval.hardFloorForModel(m)), isBucketRateLimited429(bv), bv.verifierReserveActive
		}
		candIns[i] = telemetry.F5RouteCandidateIn{
			OrigIdx: int64(i), HasBv: bv != nil, Disabled: m.Disabled, RoleIneligible: known && !entry.allowsRole(req.Role),
			GuideDisallowed: gDis, GuideReason: gReason, StrictPin: req.StrictPin, UsesReserve: usesReserve, RequireStrictCf: req.RequireStrictCrossFamily,
			SameFamilyDiff:     usesReserve && baseFam != "" && fam != "" && !strings.EqualFold(baseFam, fam),
			AvoidCheckpoint:    len(avoidCPs) > 0 && avoidCPs[prof.inferCheckpoint(m.Label, m.ModelEnum, alias)],
			EffectiveRankFloor: int64(effectiveRankFloor), Rank: int64(rank), IsRework: isRework, CurRank: int64(curRank),
			BvFrozenForFloor: bvFrz, BvRateLimited429: bv429, BvVerifierReserveActive: bvRes, CongDegraded: cong.IsDegraded(m.ModelEnum, m.Label),
		}
	}
	for start := 0; start < len(candIns); start += 256 {
		end := min(len(candIns), start+256)
		outs, err := telemetry.TryAppFilterRouteCandidates(candIns[start:end])
		if err != nil {
			for _, in := range candIns[start:end] {
				c := cands[in.OrigIdx]
				c.QualityEligible = false
				if in.GuideDisallowed && in.GuideReason != "" {
					c.RejectReason = in.GuideReason
				} else {
					c.RejectReason = modelguide.OutcomeHoldUnresolvedFacts
				}
				rejected = append(rejected, c)
			}
			continue
		}
		for _, o := range outs {
			c := cands[o.OrigIdx]
			c.StrictFamilyBlocked, c.RankFloorBlocked, c.ReworkBlocked = o.StrictFamilyBlocked, o.RankFloorBlocked, o.ReworkBlocked
			c.QualityEligible, c.RejectReason = o.QualityEligible, o.RejectReason
			if c.QualityEligible {
				eligible = append(eligible, c)
			} else {
				rejected = append(rejected, c)
			}
		}
	}
	return eligible, rejected, buckets
}

func marshalJSONOrEmptySlice[T any](xs []T) string {
	if len(xs) == 0 {
		return "[]"
	}
	b, _ := json.Marshal(xs)
	return string(b)
}

// EvaluateRouteDecisionTrace materializes a decisions.RouteTrace from snap and,
// ONLY when shadowEnabled is true, runs placement.EvaluateShadowWindowPolicy
// off-lock against the immutable snapshot.
func EvaluateRouteDecisionTrace(snap RouteDecisionSnapshot, shadowEnabled bool) (decisions.RouteTrace, placement.ShadowWindowDecision) {
	now := snap.CreatedAt
	if now.IsZero() {
		now = time.Now().UTC()
	}
	flags := snap.ResolvedFlags
	flags.ShadowWindowPolicy = shadowEnabled
	flagsJSON, _ := json.Marshal(flags)
	tr := decisions.RouteTrace{
		DecisionID: nonEmpty(strings.TrimSpace(snap.DecisionID), newRouteDecisionID(snap.EntryPoint, now)),
		SwarmID:    strings.TrimSpace(snap.SwarmID), TaskName: strings.TrimSpace(snap.TaskName), MemberName: strings.TrimSpace(snap.MemberName), EntryPoint: strings.TrimSpace(snap.EntryPoint),
		Provisional: snap.Provisional, Role: strings.TrimSpace(snap.Role), DeclaredCostTier: strings.TrimSpace(snap.DeclaredCostTier), EffectiveCostTier: strings.TrimSpace(snap.EffectiveCostTier),
		MemberRank: snap.MemberRank, ReadOnly: snap.ReadOnly, OwnedPathsCount: snap.OwnedPathsCount, DistinctPkgs: snap.DistinctPkgs, Generation: snap.Generation, WorkerWidth: snap.WorkerWidth,
		GraphDifficultyPrior: snap.GraphDifficultyPrior, PreArbiterProfile: strings.TrimSpace(snap.PreArbiterProfile), PostArbiterProfile: strings.TrimSpace(snap.PostArbiterProfile), PostRuleProfile: strings.TrimSpace(snap.PostRuleProfile),
		EffectiveRankFloor: snap.EffectiveRankFloor, RankFloorReason: strings.TrimSpace(snap.RankFloorReason), CurrentModel: strings.TrimSpace(snap.CurrentModel), BaselineModel: strings.TrimSpace(snap.BaselineModel),
		BaselineBucket: strings.TrimSpace(snap.BaselineBucket), BaselineOperator: strings.TrimSpace(snap.BaselineOperator),
		EligibleCandidatesJSON: marshalJSONOrEmptySlice(snap.EligibleCandidates), RejectedCandidatesJSON: marshalJSONOrEmptySlice(snap.RejectedCandidates), BucketsJSON: marshalJSONOrEmptySlice(snap.Buckets),
		QueueReady: snap.Queue.Ready, QueueBlocked: snap.Queue.Blocked, QueueStalled: snap.Queue.Stalled, QueueIneligible: snap.Queue.Ineligible, ExperimentID: strings.TrimSpace(snap.ExperimentID), AssignedArm: strings.TrimSpace(snap.AssignedArm),
		FlagActuallyRead: snap.FlagActuallyRead, RuntimeRev: nonEmpty(strings.TrimSpace(snap.RuntimeRev), routeRuntimeRev()), ProfileSHA256: nonEmpty(strings.TrimSpace(snap.ProfileSHA256), routeProfileSHA256()),
		ScheduleSHA256: nonEmpty(strings.TrimSpace(snap.ScheduleSHA256), decisions.ExperimentScheduleSHA256()), SpecialistIDs: strings.TrimSpace(snap.SpecialistIDs), OptimizerSeq: snap.OptimizerSeq, ResolvedFlagsJSON: string(flagsJSON),
		FirstCallModel: strings.TrimSpace(snap.FirstCallModel), FirstCallBucket: strings.TrimSpace(snap.FirstCallBucket), OutcomeStatus: strings.TrimSpace(snap.OutcomeStatus), CreatedAtNs: now.UTC().UnixNano(),
	}
	if !shadowEnabled {
		return tr, placement.ShadowWindowDecision{}
	}
	shadowDec := placement.EvaluateShadowWindowPolicy(BuildShadowWindowInputFromTrace(now, tr.BaselineModel, tr.BaselineBucket, snap.Buckets, snap.EligibleCandidates, snap.RejectedCandidates, snap.Queue.Ready, snap.WorkClassStats, snap.HardPinned))
	tr.ShadowModel, tr.ShadowBucket = strings.TrimSpace(shadowDec.RecommendedModel), strings.TrimSpace(shadowDec.RecommendedBucket)
	tr.ShadowReason, tr.ShadowDiffers = nonEmpty(strings.TrimSpace(shadowDec.Reason), strings.TrimSpace(shadowDec.GuardRuling)), shadowDec.Differs
	return tr, shadowDec
}

func beginRouteTraceAsyncLocked(m *Manager) {
	w := routeTraceInFlight[m]
	if w == nil {
		w = &routeTraceWaiter{done: make(chan struct{})}
		routeTraceInFlight[m] = w
	}
	w.n++
}

func endRouteTraceAsyncByLocked(m *Manager, count int) {
	if count <= 0 {
		return
	}
	if w := routeTraceInFlight[m]; w != nil {
		w.n -= count
		if w.n <= 0 {
			close(w.done)
			delete(routeTraceInFlight, m)
		}
	}
}

// enqueueRouteTraceOp serializes asynchronous insert and outcome-update operations
// for the same (Manager, decisionID) in strict FIFO order off-lock, while allowing
// distinct decision IDs to proceed concurrently.
func (m *Manager) enqueueRouteTraceOp(decisionID string, op func()) bool {
	if m == nil || op == nil || m.closing.Load() {
		return false
	}
	key := routeTraceDecisionKey{mgr: m, decisionID: strings.TrimSpace(decisionID)}
	if key.decisionID == "" {
		return false
	}

	routeTraceMu.Lock()
	if q := routeTraceQueues[key]; q != nil {
		q.ops = append(q.ops, op)
		beginRouteTraceAsyncLocked(m)
		routeTraceMu.Unlock()
		return true
	}
	q := &routeTraceDecisionQueue{ops: []func(){op}}
	routeTraceQueues[key] = q
	beginRouteTraceAsyncLocked(m)
	routeTraceMu.Unlock()

	started := m.launchAsync(func() {
		m.drainRouteTraceQueue(key, q)
	})
	if !started {
		routeTraceMu.Lock()
		if routeTraceQueues[key] == q {
			dropped := len(q.ops)
			q.ops = nil
			delete(routeTraceQueues, key)
			endRouteTraceAsyncByLocked(m, dropped)
		}
		routeTraceMu.Unlock()
		return false
	}
	return true
}

func (m *Manager) drainRouteTraceQueue(key routeTraceDecisionKey, q *routeTraceDecisionQueue) {
	inOp := false
	cleanExit := false
	defer func() {
		if cleanExit {
			return
		}
		routeTraceMu.Lock()
		rem := len(q.ops)
		if inOp {
			rem++
		}
		q.ops = nil
		if routeTraceQueues[key] == q {
			delete(routeTraceQueues, key)
		}
		endRouteTraceAsyncByLocked(m, rem)
		routeTraceMu.Unlock()
	}()
	for {
		routeTraceMu.Lock()
		if inOp {
			endRouteTraceAsyncByLocked(m, 1)
			inOp = false
		}
		if len(q.ops) == 0 {
			if routeTraceQueues[key] == q {
				delete(routeTraceQueues, key)
			}
			cleanExit = true
			routeTraceMu.Unlock()
			return
		}
		op := q.ops[0]
		q.ops[0], q.ops, inOp = nil, q.ops[1:], true
		routeTraceMu.Unlock()
		op()
	}
}

// FlushRouteTraces waits until all asynchronous route traces scheduled for m
// have finished shadow evaluation and SQLite persistence, or ctx is canceled.
func (m *Manager) FlushRouteTraces(ctx context.Context) error {
	if m == nil {
		return nil
	}
	ctx = cmp.Or(ctx, context.Background())
	for {
		routeTraceMu.Lock()
		w, ch := routeTraceInFlight[m], chan struct{}(nil)
		if w != nil {
			ch = w.done
		}
		routeTraceMu.Unlock()
		if ch == nil {
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func prepareRouteSnapshot(m *Manager, snap *RouteDecisionSnapshot) (bool, string) {
	if snap.CreatedAt.IsZero() {
		snap.CreatedAt = m.routeClock(time.Time{})
	}
	decisionID := nonEmpty(strings.TrimSpace(snap.DecisionID), newRouteDecisionID(snap.EntryPoint, snap.CreatedAt))
	snap.DecisionID = decisionID
	p2Cfg := loadPhase2WindowPolicyConfig()
	shadowOn := EffectiveShadowWindowPolicy(p2Cfg, ShadowWindowPolicyEnabled())
	if p2Cfg.Mode != placement.Phase2WindowModeOff && strings.TrimSpace(snap.ResolvedFlags.Phase2ExperimentID) == "" {
		p2Exp := m.resolvePhase2ExposureWithConfig(p2Cfg, ShadowWindowPolicyEnabled(), snap.SwarmID, snap.TaskName)
		ApplyPhase2ExposureToSnapshot(snap, p2Exp, snap.ResolvedFlags.Phase2E1ReliefGranted)
		shadowOn = shadowOn || p2Exp.ShadowWindowPolicy
	}
	return shadowOn, decisionID
}

// RecordRouteDecisionSnapshot asynchronously evaluates optional shadow window
// policy and persists an immutable RouteTrace off-lock via a per-decision-ID
// serialized queue. Returns the assigned DecisionID (or "" when no telemetry
// store is attached or the manager is closing).
func (m *Manager) RecordRouteDecisionSnapshot(snap RouteDecisionSnapshot) string {
	if m == nil || m.closing.Load() {
		return ""
	}
	st := m.resolveTelemetryStore()
	if st == nil {
		return ""
	}
	shadowOn, decisionID := prepareRouteSnapshot(m, &snap)
	snap.EligibleCandidates = slices.Clone(snap.EligibleCandidates)
	snap.RejectedCandidates = slices.Clone(snap.RejectedCandidates)
	snap.Buckets = slices.Clone(snap.Buckets)
	snap.WorkClassStats = slices.Clone(snap.WorkClassStats)

	if !m.enqueueRouteTraceOp(decisionID, func() {
		routeTraceMu.Lock()
		beforeInsert := routeTraceBeforeInsertFn
		routeTraceMu.Unlock()
		if beforeInsert != nil {
			beforeInsert(decisionID)
		}
		tr, _ := EvaluateRouteDecisionTrace(snap, shadowOn)
		ctx, cancel := context.WithTimeout(context.Background(), routeTraceOpTimeout)
		defer cancel()
		_ = st.RecordRouteTrace(ctx, tr)
	}) {
		return ""
	}
	return decisionID
}

// RecordRouteDecisionSnapshotToStore evaluates optional shadow window policy
// and writes an immutable RouteTrace directly to st (used by standalone engine runs).
func RecordRouteDecisionSnapshotToStore(ctx context.Context, st *decisions.Store, snap RouteDecisionSnapshot) string {
	if st == nil {
		return ""
	}
	shadowOn, decisionID := prepareRouteSnapshot(nil, &snap)
	tr, _ := EvaluateRouteDecisionTrace(snap, shadowOn)
	if ctx == nil {
		ctx = context.Background()
	}
	opCtx, cancel := context.WithTimeout(ctx, routeTraceOpTimeout)
	defer cancel()
	_ = st.RecordRouteTrace(opCtx, tr)
	return decisionID
}

// UpdateRouteTraceOutcomeAsync records late-arriving first-call/outcome fields
// on an existing route trace off-lock, serialized strictly after any in-flight
// insert or prior update for the same decisionID.
func (m *Manager) UpdateRouteTraceOutcomeAsync(decisionID, firstCallModel, firstCallBucket, outcomeStatus string) {
	decisionID = strings.TrimSpace(decisionID)
	if m == nil || m.closing.Load() || decisionID == "" {
		return
	}
	st := m.resolveTelemetryStore()
	if st == nil {
		return
	}
	m.enqueueRouteTraceOp(decisionID, func() {
		ctx, cancel := context.WithTimeout(context.Background(), routeTraceOpTimeout)
		defer cancel()
		_ = st.UpdateRouteTraceOutcome(ctx, decisionID, firstCallModel, firstCallBucket, outcomeStatus)
	})
}

func routeQueueTaskInput(m *Manager, ls *liveSwarm, mem *MemberRecord, t *TaskRecord, unclaimedReady bool) telemetry.F5RouteQueueTaskIn {
	isActRev := t.Status == TaskStatusActive || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed
	isWaitSt := t.Status == TaskStatusWaitingDeps || t.Status == TaskStatusWaitingGate || t.Status == TaskStatusWaitingHold || t.Status == TaskStatusBlocked
	mm, roBlk, pfxMis, obBlk := true, false, false, false
	if mem != nil && (unclaimedReady || (t.Status == TaskStatusUnclaimed && t.PlanRegistered && ls.taskDepsAndGatesReadyLocked(t))) {
		if ls != nil {
			mm = memberMatchesTaskSpecialty(mem, t) && ls.eligibilityForTaskLocked(mem, t).Allowed
		} else {
			mm = memberMatchesTaskRequirements(mem, t)
		}
		roBlk = ls.isReadOnlyWorkerBlockedFromWritableTaskLocked(mem, t)
		pfxMis = mem.TaskPrefix != "" && !strings.HasPrefix(t.Name, mem.TaskPrefix)
		obBlk = m != nil && m.checkObligationLocked(ls, mem, t) != nil
	}
	return telemetry.F5RouteQueueTaskIn{
		IsTerminal: IsTaskTerminalStatus(t.Status), IsActiveOrReview: isActRev, IsWaitingState: isWaitSt,
		IsWaitingPaths: t.Status == TaskStatusWaitingPaths, IsUnclaimed: unclaimedReady || t.Status == TaskStatusUnclaimed,
		PlanRegistered: unclaimedReady || t.PlanRegistered, DepsAndGatesReady: unclaimedReady || ls.taskDepsAndGatesReadyLocked(t),
		HasDispatchErr:   ls.readyDispatchErr != nil && ls.readyDispatchErr[t.Name] != "",
		MemberMatchesReq: mm, RoBlocked: roBlk, PrefixMismatch: pfxMis, ReqRank: int64(CostTierRank(t.CostTier)), ObligationBlocked: obBlk,
	}
}

func (m *Manager) computeRouteQueueBreakdownLocked(ls *liveSwarm, mem *MemberRecord) RouteQueueBreakdown {
	var q RouteQueueBreakdown
	if ls == nil || !ls.aggregate.Hydrated() {
		return q
	}
	memRank := 0
	if mem != nil {
		memRank = memberCostRank(mem)
	}
	tasks := ls.aggregate.Tasks()
	in := make([]telemetry.F5RouteQueueTaskIn, 0, len(tasks))
	for _, t := range tasks {
		if t != nil {
			in = append(in, routeQueueTaskInput(m, ls, mem, t, false))
		}
	}
	for start := 0; start < len(in); start += 512 {
		if out, err := telemetry.TryAppComputeQueueBreakdown(in[start:min(len(in), start+512)], mem != nil, int64(memRank)); err == nil {
			q.Ready, q.Blocked, q.Stalled, q.Ineligible = q.Ready+int(out.Ready), q.Blocked+int(out.Blocked), q.Stalled+int(out.Stalled), q.Ineligible+int(out.Ineligible)
		}
	}
	return q
}

func (m *Manager) swarmTaperFlagsLocked(ls *liveSwarm) (taperMode, annealMode string, strictCF, startRouting bool) {
	if ls != nil && ls.aggregate.Hydrated() {
		annealMode = ls.aggregate.AnnealingMode()
		strictCF = ls.aggregate.RequireStrictCrossFamily()
	}
	if m != nil && m.dynamicModel != nil && ls != nil {
		pol := m.dynamicModel.effectivePolicyLocked(ls)
		taperMode = pol.Mode
		startRouting = pol.StartRoutingEnabled
	}
	return taperMode, annealMode, strictCF, startRouting
}

func baselineProfileForTier(tier string, readOnly bool) string {
	out, err := telemetry.TryAppBaselineProfileForTier(f5LowUTF8(NormalizeCostTier(tier), 32), readOnly)
	if err != nil {
		if readOnly {
			return "lite_mechanical"
		}
		return "fast_standard"
	}
	return out
}

func taskRouteSnapMetaLocked(ls *liveSwarm, rawName, defTier string, defRO bool) (name, declaredTier, reqAgent string, readOnly bool, ownedCount, distinctPk, ddpPrior int, taskGen uint64, rec *TaskRecord) {
	name, declaredTier, readOnly = rawName, defTier, defRO
	if rawName != "" && ls != nil {
		if rec = ls.aggregate.Task(rawName); rec != nil {
			name, declaredTier, readOnly = rec.Name, nonEmpty(rec.CostTier, defTier), rec.ReadOnly
			ownedCount, distinctPk, taskGen, ddpPrior, reqAgent = len(rec.OwnedPaths), countDistinctPathDirs(rec.OwnedPaths), rec.Generation, rec.GraphDifficultyPrior, rec.RequiredAgent
		}
	}
	return
}

type routeSnapTaskMeta struct {
	swarmID, taskName, declaredTier, effectiveTier string
	role, currentModel, baselineModel              string
	baselineBucket, expID, arm                     string
	reqAgent, modelProfName                        string
	generation                                     uint64
	memRank, ownedCount, distinctPk, workerWidth   int
	ddpPrior                                       int
	readOnly, hardPinned, isRework, provisional    bool
	paceOn, balOn                                  bool
	models                                         []lsclient.ModelInfo
	cascReq                                        CascadeRequest
	work                                           *modelguide.Work
	eligOpts                                       *eligibilityOptions
	eligTask                                       *TaskRecord
	now                                            time.Time
	pOut                                           telemetry.F5RouteSnapPolicyOut
}

func (m *Manager) assembleRouteSnapshotLocked(ls *liveSwarm, mem *MemberRecord, entryPoint string, sm routeSnapTaskMeta) RouteDecisionSnapshot {
	taperMode, annealMode, strictCF, startRouting := m.swarmTaperFlagsLocked(ls)
	elig, rej, buckets := BuildRouteCandidatesAndBucketsWithEligibility(sm.models, m.bucketCtrl, sm.cascReq.Congestion, sm.cascReq, sm.work, sm.eligOpts, sm.eligTask, int(sm.pOut.FloorRank), sm.isRework, sm.memRank, sm.now)
	snap := RouteDecisionSnapshot{
		CreatedAt: sm.now, EligibleCandidates: elig, RejectedCandidates: rej, Buckets: buckets,
		SwarmID: sm.swarmID, TaskName: sm.taskName, MemberName: mem.Name, EntryPoint: entryPoint, Role: sm.role,
		DeclaredCostTier: sm.declaredTier, EffectiveCostTier: sm.effectiveTier,
		PreArbiterProfile: sm.pOut.PreProf, PostArbiterProfile: sm.pOut.PostArbProf, PostRuleProfile: sm.pOut.PostRuleProf,
		RankFloorReason: sm.pOut.FloorReason, CurrentModel: sm.currentModel, BaselineModel: sm.baselineModel,
		BaselineBucket: sm.baselineBucket, BaselineOperator: sm.pOut.BaselineOp,
		ExperimentID: sm.pOut.ExpId, AssignedArm: sm.pOut.Arm,
		SpecialistIDs: formatRouteSpecialistIDs(mem.Agent, sm.reqAgent),
		ResolvedFlags: CollectAllowlistedRouteFlags(taperMode, annealMode, ShadowWindowPolicyEnabled(), sm.paceOn, sm.balOn, strictCF, startRouting),
		Queue:         m.computeRouteQueueBreakdownLocked(ls, mem), Generation: sm.generation, MemberRank: sm.memRank,
		OwnedPathsCount: sm.ownedCount, DistinctPkgs: sm.distinctPk, WorkerWidth: sm.workerWidth,
		GraphDifficultyPrior: sm.ddpPrior, EffectiveRankFloor: int(sm.pOut.FloorRank),
		Provisional: sm.provisional, ReadOnly: sm.readOnly, HardPinned: sm.hardPinned, IsRework: sm.isRework,
		FlagActuallyRead: sm.pOut.FlagRead,
	}
	effTask := nonEmpty(sanitizeName(sm.taskName), activeTaskNameForMemberLocked(ls, mem))
	p2Exp := m.ResolvePhase2Exposure(resolveRootSwarmIDLocked(ls), effTask)
	ApplyPhase2ExposureToSnapshot(&snap, p2Exp, sm.pOut.E1Granted)
	return snap
}

func (m *Manager) routeClock(hint time.Time) time.Time {
	if !hint.IsZero() {
		return hint
	}
	if m != nil && m.bucketCtrl != nil {
		return m.bucketCtrl.now().UTC()
	}
	if m != nil {
		return m.nowForLineage().UTC()
	}
	return time.Now().UTC()
}

func (m *Manager) buildBaseRouteSnapMeta(ls *liveSwarm, mem *MemberRecord, taskName, declaredTier, effectiveTier, curModel, baseModel, baseBucket, reqAgent string, taskGen uint64, memRank, ownedCount, distinctPk, workerWidth, ddpPrior int, readOnly, hardPinned, isRework, provisional, paceOn, balOn bool, models []lsclient.ModelInfo, cascReq CascadeRequest, work *modelguide.Work, now time.Time, pOut telemetry.F5RouteSnapPolicyOut) routeSnapTaskMeta {
	return routeSnapTaskMeta{
		swarmID: ls.aggregate.SwarmID(), taskName: taskName, declaredTier: declaredTier, effectiveTier: effectiveTier,
		role: mem.Role, currentModel: curModel, baselineModel: baseModel, baselineBucket: baseBucket,
		reqAgent: reqAgent, generation: taskGen, memRank: memRank, ownedCount: ownedCount, distinctPk: distinctPk,
		workerWidth: workerWidth, ddpPrior: ddpPrior, readOnly: readOnly, hardPinned: hardPinned, isRework: isRework,
		provisional: provisional, paceOn: paceOn, balOn: balOn, models: models, cascReq: cascReq, work: work, now: now, pOut: pOut,
	}
}

func (m *Manager) captureClaimRouteSnapshotLocked(ls *liveSwarm, entryPoint string, rec *TaskRecord, mem *MemberRecord, prevModel string, switched bool, operator string, flagRead bool, expID, arm string) RouteDecisionSnapshot {
	if m == nil || ls == nil || !ls.aggregate.Hydrated() || rec == nil || mem == nil {
		return RouteDecisionSnapshot{}
	}
	now, swarmID := m.routeClock(time.Time{}), ls.aggregate.SwarmID()
	liveWorkers, _ := ls.aggregate.LiveRoleCounts(IsWorkerLikeRole)
	curRank := InferModelCostRank(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
	comp := AssessTaskStartComplexity(TaskStartComplexityInput{
		CostTier: rec.CostTier, Role: mem.Role, Purpose: rec.Purpose, AcceptanceCriteria: rec.AcceptanceCriteria,
		OwnedPaths: rec.OwnedPaths, ReadPaths: rec.ReadPaths, GraphDifficultyPrior: rec.GraphDifficultyPrior, ReadOnly: rec.ReadOnly,
	})
	effectiveTier := nonEmpty(comp.EffectiveCostTier, nonEmpty(rec.CostTier, mem.CostTier))
	hardPinned, isRework := mem.ExplicitModelPin && !mem.AllowSpillover, rec.Generation > 1 || (mem.AnnealBlockedGen > 0 && rec.Generation <= mem.AnnealBlockedGen)
	preProf := baselineProfileForTier(rec.CostTier, rec.ReadOnly)
	var pActive, pApplied bool
	var pBase, pStart, pExpID, pArm, pPrev string
	if m.dynamicModel != nil {
		m.dynamicModel.mu.Lock()
		if prep := m.dynamicModel.preparedStarts[taperStartKey{swarmID: swarmID, taskName: rec.Name, memberName: mem.Name}]; prep != nil && prep.TaskGen == rec.Generation-1 {
			pActive, pBase, pStart, pExpID, pArm, pApplied, pPrev = true, prep.BaselineProfile, prep.StartProfile, prep.ExperimentID, prep.Arm, prep.Applied, prep.AppliedFromModel
		}
		m.dynamicModel.mu.Unlock()
	}
	p2Exp := m.ResolvePhase2Exposure(resolveRootSwarmIDLocked(ls), rec.Name)
	e1Canary := !isRework && p2Exp.Config.Mode == placement.Phase2WindowModeCanary && p2Exp.Config.CanaryPct > 0 &&
		p2Exp.Arm == placement.Phase2WindowArmTreatment && m.isPhase2PreparedE1Locked(swarmID, rec.Name, mem.Name, rec.Generation-1)
	pOut, _ := telemetry.TryAppResolveRouteSnapshotPolicy(telemetry.F5RouteSnapPolicyIn{
		Mode: 0, EntryPoint: f5ClampUTF8(entryPoint, 64), HardPinned: hardPinned, IsRework: isRework,
		HasStrongComp: comp.HasStrongComplexitySignals, CompMinRank: int64(comp.MinRank), CompProfile: f5ClampUTF8(comp.Profile, 64),
		MemRank: int64(curRank), DeclaredRank: int64(annealMinRank(rec.CostTier)),
		TierForReason: f5ClampUTF8(nonEmpty(rec.CostTier, effectiveTier), 64), BaselineTierProfile: f5ClampUTF8(preProf, 64),
		Operator: f5ClampUTF8(operator, 64), Switched: switched, PrepActive: pActive, PrepBaseProf: f5ClampUTF8(pBase, 64),
		PrepStartProf: f5ClampUTF8(pStart, 64), PrepExpId: f5ClampUTF8(pExpID, 128), PrepArm: f5ClampUTF8(pArm, 64), PrepApplied: pApplied,
		E1CanaryEligible: e1Canary, Phase2E1Reason: f5ClampUTF8(placement.Phase2E1RankFloorReason, 64),
		CurExpId: f5ClampUTF8(expID, 128), CurArm: f5ClampUTF8(arm, 64), CurFlagRead: flagRead,
	})
	if pOut.UsePrepPrevModel && prevModel == "" {
		prevModel = pPrev
	}
	chosenModel, chosenBucket := cmp.Or(mem.ModelEnum, mem.ModelRequested, mem.ModelLabel), mem.BucketID
	if chosenBucket == "" && m.bucketCtrl != nil && chosenModel != "" {
		chosenBucket = m.bucketCtrl.BucketForModel(chosenModel, mem.ModelLabel)
	}
	work := modelGuideWork(RoleWorker, rec.CostTier, rec.ReadOnly, rec.RequiredAgent, rec.Name, rec.Purpose)
	eligOpt := ls.eligibilityOptionsForTaskLocked(mem, rec)
	cascReq := CascadeRequest{
		Requested: nonEmpty(mem.ModelRequested, mem.ModelEnum), Role: mem.Role, QuotaClass: mem.QuotaClass,
		CostTier: effectiveTier, DeclaredCostTier: rec.CostTier, CurrentEnum: mem.ModelEnum, CurrentLabel: mem.ModelLabel,
		SwarmID: resolveRootSwarmIDLocked(ls), TaskName: rec.Name, WorkerWidth: liveWorkers,
		GraphDifficultyPrior: rec.GraphDifficultyPrior, StrictPin: hardPinned, AllowSpillover: mem.AllowSpillover,
		RequireStrictCrossFamily: ls.aggregate.RequireStrictCrossFamily(), Buckets: m.bucketCtrl,
		ModelProfile: driverModelProfile(m.ls), Congestion: m.CongestionSnapshot(), Now: now,
	}
	sm := m.buildBaseRouteSnapMeta(
		ls, mem, rec.Name, rec.CostTier, effectiveTier, nonEmpty(prevModel, chosenModel), chosenModel, chosenBucket,
		rec.RequiredAgent, rec.Generation, curRank, len(rec.OwnedPaths), countDistinctPathDirs(rec.OwnedPaths),
		liveWorkers, rec.GraphDifficultyPrior, rec.ReadOnly, hardPinned, isRework, false, false, false,
		m.recoveryModelsSnapshot(), cascReq, &work, now, pOut,
	)
	sm.eligOpts = &eligOpt
	sm.eligTask = cloneTaskSnapshotForEligibility(rec)
	return m.assembleRouteSnapshotLocked(ls, mem, entryPoint, sm)
}

func (m *Manager) captureSpawnRouteSnapshotLocked(ls *liveSwarm, req SpawnMemberRequest, mem *MemberRecord, guide spawnModelGuide, cascReq CascadeRequest, dec CascadeDecision, hasDec bool, models []lsclient.ModelInfo, declaredTier, effectiveTier string, readOnly, multiFileConc bool, workerWidth int, hardPinned bool) RouteDecisionSnapshot {
	if m == nil || ls == nil || !ls.aggregate.Hydrated() || mem == nil {
		return RouteDecisionSnapshot{}
	}
	now := m.routeClock(time.Time{})
	taskName, declaredTier, reqAgent, readOnly, ownedCount, distinctPk, ddpPrior, taskGen, _ := taskRouteSnapMetaLocked(ls, req.TaskName, declaredTier, readOnly)
	memRank, decOp := memberCostRank(mem), ""
	if hasDec {
		decOp = dec.Operator
	}
	pOut, _ := telemetry.TryAppResolveRouteSnapshotPolicy(telemetry.F5RouteSnapPolicyIn{
		Mode: 1, EntryPoint: RouteEntrySpawn, HardPinned: hardPinned, MultiFileConc: multiFileConc, ReadOnly: readOnly,
		MemRank: int64(memRank), DeclaredRank: int64(annealMinRank(nonEmpty(declaredTier, effectiveTier))),
		TierForReason: f5ClampUTF8(nonEmpty(declaredTier, effectiveTier), 64),
		BaseProfName:  f5ClampUTF8(ResolveRouteCascadeProfileName(models, cascReq), 64),
		IsZeroToken:   mem.Transport == TransportExec || mem.QuotaClass == QuotaClassZeroToken,
		DecOperator:   f5ClampUTF8(decOp, 64), HasDec: hasDec, ModelEmpty: mem.ModelEnum == "",
		Phase2E1Reason: f5ClampUTF8(placement.Phase2E1RankFloorReason, 64),
	})
	chosenBucket := mem.BucketID
	if chosenBucket == "" && hasDec {
		chosenBucket = dec.BucketID
	}
	cascReq.Congestion = m.CongestionSnapshot()
	work := guide.work
	eligOpt := guide.withHints()
	sm := m.buildBaseRouteSnapMeta(
		ls, mem, taskName, declaredTier, nonEmpty(effectiveTier, mem.CostTier), strings.TrimSpace(req.Model),
		cmp.Or(mem.ModelEnum, mem.ModelRequested, mem.ModelLabel), chosenBucket, reqAgent, taskGen, memRank,
		ownedCount, distinctPk, workerWidth, ddpPrior, readOnly, hardPinned, false, sanitizeName(req.TaskName) == "",
		false, false, models, cascReq, &work, now, pOut,
	)
	sm.eligOpts = &eligOpt
	sm.eligTask = cloneTaskSnapshotForEligibility(guide.task)
	return m.assembleRouteSnapshotLocked(ls, mem, RouteEntrySpawn, sm)
}

func (m *Manager) captureRecoveryRouteSnapshotLocked(ls *liveSwarm, mem *MemberRecord, taskName string, models []lsclient.ModelInfo, cascReq CascadeRequest, dec CascadeDecision, prevModel, curBid string, paceOn, balOn bool, expID, arm string) RouteDecisionSnapshot {
	if m == nil || ls == nil || !ls.aggregate.Hydrated() || mem == nil {
		return RouteDecisionSnapshot{}
	}
	now := m.routeClock(cascReq.Now)
	liveWorkers, _ := ls.aggregate.LiveRoleCounts(IsWorkerLikeRole)
	var workPtr *modelguide.Work
	var eligOptPtr *eligibilityOptions
	taskName, declaredTier, reqAgent, readOnly, ownedCount, distinctPk, ddpPrior, taskGen, tRec := taskRouteSnapMetaLocked(ls, sanitizeName(taskName), "", false)
	if tRec != nil {
		w := modelGuideWork(RoleWorker, tRec.CostTier, tRec.ReadOnly, tRec.RequiredAgent, tRec.Name, tRec.Purpose)
		workPtr = &w
		eo := ls.eligibilityOptionsForTaskLocked(mem, tRec)
		eligOptPtr = &eo
	} else {
		eo := ls.eligibilityOptionsForTaskLocked(mem, nil)
		eligOptPtr = &eo
	}
	curRank := InferModelCostRank(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
	hardPinned := mem.ExplicitModelPin && !mem.AllowSpillover
	isRework := taskGen > 1 || (mem.AnnealBlockedGen > 0 && taskGen > 0 && taskGen <= mem.AnnealBlockedGen)
	pOut, _ := telemetry.TryAppResolveRouteSnapshotPolicy(telemetry.F5RouteSnapPolicyIn{
		Mode: 2, EntryPoint: RouteEntryRecovery, HardPinned: hardPinned, IsRework: isRework, MemRank: int64(curRank),
		DeclaredRank:  int64(annealMinRank(nonEmpty(declaredTier, cascReq.CostTier))),
		TierForReason: f5ClampUTF8(nonEmpty(declaredTier, cascReq.CostTier), 64),
		BaseProfName:  f5ClampUTF8(ResolveRouteCascadeProfileName(models, cascReq), 64),
		DecOperator:   f5ClampUTF8(dec.Operator, 64), HasDec: dec.Operator != "",
		Phase2E1Reason: f5ClampUTF8(placement.Phase2E1RankFloorReason, 64),
		CurExpId:       f5ClampUTF8(expID, 128), CurArm: f5ClampUTF8(arm, 64), CurFlagRead: true,
	})
	sm := m.buildBaseRouteSnapMeta(
		ls, mem, taskName, declaredTier, nonEmpty(cascReq.CostTier, mem.CostTier), prevModel,
		cmp.Or(dec.Resolved.Enum, dec.Alias, prevModel), nonEmpty(dec.BucketID, curBid), reqAgent, taskGen,
		curRank, ownedCount, distinctPk, liveWorkers, ddpPrior, readOnly, hardPinned, isRework, false,
		paceOn, balOn, models, cascReq, workPtr, now, pOut,
	)
	sm.eligOpts = eligOptPtr
	sm.eligTask = cloneTaskSnapshotForEligibility(tRec)
	return m.assembleRouteSnapshotLocked(ls, mem, RouteEntryRecovery, sm)
}
