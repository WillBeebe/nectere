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
func CollectAllowlistedRouteFlags(
	taperMode, annealMode string,
	shadowOn, paceOn, callBalOn, strictCF, startRoutingOn bool,
) RouteResolvedFlags {
	p2Cfg := placement.LoadPhase2WindowPolicyConfig()
	return RouteResolvedFlags{
		TaperMode:             strings.TrimSpace(taperMode),
		AnnealingMode:         strings.TrimSpace(annealMode),
		Phase2WindowMode:      nonEmpty(strings.TrimSpace(p2Cfg.Mode), placement.Phase2WindowModeOff),
		ComplexDemoteFloorPct: ComplexDemoteFloorPct(),
		HardFloor3PPct:        HardQuotaFloorPctForFamily("anthropic"),
		HardFloorNon3PPct:     HardQuotaFloorPctForFamily("google"),
		SoftFloorGooglePct:    resources.SoftQuotaFloorPctForFamily("google"),
		SoftFloor3PPct:        resources.SoftQuotaFloorPctForFamily("anthropic"),
		VerifierReservePct:    VerifierReservePct(),
		CriticalOffloadPct:    CriticalOffloadPct(),
		WTUSoftOffloadPct:     WTUSoftOffloadPct(),
		WTUOpBFloorPct:        WTUOpBFloorPct(),
		LiteQuotaFloorPct:     LiteQuotaFloorPct(),
		Phase2CanaryPct:       p2Cfg.CanaryPct,
		ShadowWindowPolicy:    shadowOn || EffectiveShadowWindowPolicy(p2Cfg, false),
		PaceEnvelopeEnabled:   paceOn,
		CallBalanceEnabled:    callBalOn,
		StrictCrossFamily:     strictCF,
		StartRoutingEnabled:   startRoutingOn,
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

// BuildRouteCandidatesAndBuckets builds deterministic, prompt/path/secret-free
// eligible candidates, rejected candidates, and native-unit bucket snapshots
// from the live model catalog and quota controller state.
func BuildRouteCandidatesAndBuckets(
	models []lsclient.ModelInfo,
	bc *BucketQuotaController,
	cong CongestionSnapshot,
	req CascadeRequest,
	guide *modelguide.Work,
	effectiveRankFloor int,
	isRework bool,
	curRank int,
	now time.Time,
) (eligible, rejected []RouteCandidateTrace, buckets []RouteBucketTrace) {
	if now.IsZero() {
		if bc != nil {
			now = bc.now().UTC()
		} else {
			now = time.Now().UTC()
		}
	}
	effProfile := nonEmpty(strings.TrimSpace(req.ModelProfile), bucketsModelProfile(bc))
	eval := buildCascadeEvalContextWithProfile(models, bc, cong, now, effProfile)
	prof := eval.prof
	usesReserve := UsesVerifierReserve(req.QuotaClass, req.Role)

	// Build sorted native-unit bucket snapshots.
	bucketIDs := make([]string, 0, len(eval.buckets))
	seenBuckets := make(map[string]struct{}, len(eval.buckets))
	for bid := range eval.buckets {
		bucketIDs = append(bucketIDs, bid)
		seenBuckets[bid] = struct{}{}
	}
	var allCtrl map[string]BucketStatus
	if bc != nil {
		allCtrl = bc.AllStatuses()
		for bid := range allCtrl {
			if _, ok := seenBuckets[bid]; !ok && strings.TrimSpace(bid) != "" {
				bucketIDs = append(bucketIDs, bid)
				seenBuckets[bid] = struct{}{}
			}
		}
	}
	sort.Strings(bucketIDs)

	buckets = make([]RouteBucketTrace, 0, len(bucketIDs))
	for _, bid := range bucketIDs {
		bv := eval.buckets[bid]
		var tr RouteBucketTrace
		tr.BucketID = bid
		if bv != nil {
			tr.Family = bv.meta.Family
			tr.Unit = bv.meta.Unit
			tr.Window = bv.meta.Window
			tr.Capacity = bv.meta.Capacity
			tr.WindowHours = placement.ResolveWindowHours(bv.meta.Window)
			tr.FreezeFloorPct = bv.freezeFloorPct
			tr.SoftFloorPct = resources.SoftQuotaFloorPctForFamily(bv.meta.Family)
			tr.VerifierReservePct = bv.verifierReservePct
			tr.VerifierReserveActive = bv.verifierReserveActive
			tr.Recent429s = bv.recent429s
			tr.QuotaKnown = bv.quotaKnown
			tr.QuotaPct = -1
			if bv.quotaKnown {
				tr.QuotaPct = bv.quotaPct
			}
			tr.ResetAt = bv.resetAt
			tr.KnownDeadline = !bv.resetAt.IsZero()
			tr.Expired = bv.expired
			tr.Frozen = bv.frozen || bv.disabledAll
			tr.Degraded = isBucketRateLimited429(bv) || (bc != nil && bc.IsBucketDegradedQuota(bid))
			fresh := !bv.expired && bv.quotaKnown
			if fresh && bc != nil {
				if age := bc.LastQuotaPollAge(bid, now); age > routeTraceStaleThreshold {
					fresh = false
				}
			}
			tr.Fresh = fresh
			if bv.quotaKnown && bv.meta.Capacity > 0 {
				tr.RemainingUnits = bv.meta.Capacity * max(0.0, bv.quotaPct) / 100.0
			}
			reservePct := bv.freezeFloorPct
			if !usesReserve && bv.verifierReservePct > reservePct {
				reservePct = bv.verifierReservePct
			}
			if bv.meta.Capacity > 0 && reservePct > 0 {
				tr.TargetReserveUnits = bv.meta.Capacity * reservePct / 100.0
			}
		} else if st, ok := allCtrl[bid]; ok {
			tr.Family = st.Family
			tr.Unit = st.Unit
			tr.Capacity = st.Capacity
			tr.WindowHours = placement.DefaultUrgencyHorizonHours
			tr.SoftFloorPct = resources.SoftQuotaFloorPctForFamily(st.Family)
			tr.QuotaKnown = st.QuotaKnown
			tr.QuotaPct = -1
			if st.QuotaKnown {
				tr.QuotaPct = st.QuotaPct
			}
			tr.ResetAt = st.ResetAt
			tr.KnownDeadline = !st.ResetAt.IsZero()
			tr.Frozen = st.Frozen || st.DisabledAll
			recent429s := bc.Recent429Count(bid)
			tr.Recent429s = recent429s
			tr.Degraded = bc.IsBucketDegradedQuota(bid) || recent429s >= 2
			tr.VerifierReservePct = st.VerifierReservePct
			tr.VerifierReserveActive = st.VerifierReserveActive
			fresh := st.QuotaKnown && (!tr.KnownDeadline || st.ResetAt.After(now))
			if fresh && bc != nil {
				if age := bc.LastQuotaPollAge(bid, now); age > routeTraceStaleThreshold {
					fresh = false
				}
			}
			tr.Fresh = fresh
			if st.QuotaKnown && st.Capacity > 0 {
				tr.RemainingUnits = st.Capacity * max(0.0, st.QuotaPct) / 100.0
			}
		}
		if st, ok := allCtrl[bid]; ok && st.InFlight > 0 && strings.EqualFold(strings.TrimSpace(tr.Unit), "calls") {
			tr.OutstandingCommitUnits = float64(st.InFlight) * DefaultEstCallsPerTask
		}
		buckets = append(buckets, tr)
	}

	// Determine baseline bucket and family for SameWindow and strict cross-family checks.
	var baseResetAt time.Time
	var baseBid, baseFam string
	if curRef := nonEmpty(req.CurrentEnum, nonEmpty(req.CurrentLabel, req.Requested)); curRef != "" {
		if m, _, ok := matchModelInCatalogWithProfile(models, curRef, prof); ok {
			baseFam = eval.familyOfModel(m)
			if bv := eval.bucketOfModel(m); bv != nil {
				baseBid = bv.meta.BucketID
				baseResetAt = bv.resetAt
			}
		}
	}
	avoidCPs := makeAvoidCheckpointSet(req.AvoidCheckpoints)

	sortedModels := slices.Clone(models)
	sort.Slice(sortedModels, func(i, j int) bool {
		if sortedModels[i].ModelEnum != sortedModels[j].ModelEnum {
			return sortedModels[i].ModelEnum < sortedModels[j].ModelEnum
		}
		return sortedModels[i].Label < sortedModels[j].Label
	})

	eligible = make([]RouteCandidateTrace, 0, len(sortedModels))
	rejected = make([]RouteCandidateTrace, 0, len(sortedModels))

	for _, m := range sortedModels {
		alias := prof.canonicalAliasForModel(m)
		fam := eval.familyOfModel(m)
		rank := prof.inferCostRank(m.Label, m.ModelEnum, alias)
		bv := eval.bucketOfModel(m)
		bid := ""
		quotaPct := -1.0
		var candReset time.Time
		if bv != nil {
			bid = bv.meta.BucketID
			if bv.quotaKnown {
				quotaPct = bv.quotaPct
			}
			candReset = bv.resetAt
		} else if m.QuotaKnown {
			quotaPct = m.QuotaPct
		}
		sameWindow := false
		if !baseResetAt.IsZero() && !candReset.IsZero() {
			sameWindow = math.Abs(candReset.Sub(baseResetAt).Hours()) <= 1.0
		}

		cand := RouteCandidateTrace{
			ModelEnum:  strings.TrimSpace(m.ModelEnum),
			ModelLabel: strings.TrimSpace(m.Label),
			Alias:      alias,
			BucketID:   bid,
			Family:     fam,
			QuotaPct:   quotaPct,
			Rank:       rank,
			SameWindow: sameWindow,
		}
		if bv != nil {
			cand.Score = scoreCascadeCandidate(eval, m, 0, req, 0, baseBid)
		}

		var rejectReason string
		if m.Disabled {
			rejectReason = "model_disabled"
		}
		if rejectReason == "" && !req.StrictPin {
			if entry, known := prof.lookupModelInfo(m); known && !entry.allowsRole(req.Role) {
				rejectReason = "role_ineligible"
			}
		}
		if guide != nil {
			if adv := modelGuideAdvice(*guide, m.ModelEnum, m.Label, alias); !adv.Allowed {
				if rejectReason == "" {
					rejectReason = "model_guide:" + nonEmpty(adv.Reason, "disallowed")
				}
			}
		}
		if req.RequireStrictCrossFamily {
			if usesReserve && baseFam != "" && fam != "" && !strings.EqualFold(baseFam, fam) {
				cand.StrictFamilyBlocked = true
				if rejectReason == "" {
					rejectReason = "strict_family_blocked"
				}
			} else if len(avoidCPs) > 0 && avoidCPs[prof.inferCheckpoint(m.Label, m.ModelEnum, alias)] {
				cand.StrictFamilyBlocked = true
				if rejectReason == "" {
					rejectReason = "strict_family_blocked"
				}
			}
		}
		if effectiveRankFloor > 0 && rank > 0 && rank < effectiveRankFloor {
			cand.RankFloorBlocked = true
			if rejectReason == "" {
				rejectReason = "rank_floor_blocked"
			}
		}
		if isRework && curRank > 0 && rank > 0 && rank < curRank {
			cand.ReworkBlocked = true
			if rejectReason == "" {
				rejectReason = "rework_blocked"
			}
		}
		if rejectReason == "" && bv != nil {
			hardFloor := eval.hardFloorForModel(m)
			if eval.isBucketFrozenForFloor(bv, hardFloor) {
				rejectReason = "bucket_frozen"
			} else if isBucketRateLimited429(bv) {
				rejectReason = "rate_limited_429"
			} else if !usesReserve && bv.verifierReserveActive {
				rejectReason = "verifier_reserve_active"
			}
		}
		if rejectReason == "" && cong.IsDegraded(m.ModelEnum, m.Label) {
			rejectReason = "congestion_degraded"
		}

		if rejectReason == "" {
			cand.QualityEligible = true
			eligible = append(eligible, cand)
		} else {
			cand.QualityEligible = false
			cand.RejectReason = rejectReason
			rejected = append(rejected, cand)
		}
	}
	return eligible, rejected, buckets
}

// EvaluateRouteDecisionTrace materializes a decisions.RouteTrace from snap and,
// ONLY when shadowEnabled is true, runs placement.EvaluateShadowWindowPolicy
// off-lock against the immutable snapshot.
func EvaluateRouteDecisionTrace(snap RouteDecisionSnapshot, shadowEnabled bool) (decisions.RouteTrace, placement.ShadowWindowDecision) {
	now := snap.CreatedAt
	if now.IsZero() {
		now = time.Now().UTC()
	}
	decID := strings.TrimSpace(snap.DecisionID)
	if decID == "" {
		decID = newRouteDecisionID(snap.EntryPoint, now)
	}
	flags := snap.ResolvedFlags
	flags.ShadowWindowPolicy = shadowEnabled

	eligible := snap.EligibleCandidates
	if eligible == nil {
		eligible = []RouteCandidateTrace{}
	}
	rejected := snap.RejectedCandidates
	if rejected == nil {
		rejected = []RouteCandidateTrace{}
	}
	buckets := snap.Buckets
	if buckets == nil {
		buckets = []RouteBucketTrace{}
	}

	eligJSON, _ := json.Marshal(eligible)
	rejJSON, _ := json.Marshal(rejected)
	bucketsJSON, _ := json.Marshal(buckets)
	flagsJSON, _ := json.Marshal(flags)

	tr := decisions.RouteTrace{
		DecisionID:             decID,
		SwarmID:                strings.TrimSpace(snap.SwarmID),
		TaskName:               strings.TrimSpace(snap.TaskName),
		MemberName:             strings.TrimSpace(snap.MemberName),
		EntryPoint:             strings.TrimSpace(snap.EntryPoint),
		Provisional:            snap.Provisional,
		Role:                   strings.TrimSpace(snap.Role),
		DeclaredCostTier:       strings.TrimSpace(snap.DeclaredCostTier),
		EffectiveCostTier:      strings.TrimSpace(snap.EffectiveCostTier),
		MemberRank:             snap.MemberRank,
		ReadOnly:               snap.ReadOnly,
		OwnedPathsCount:        snap.OwnedPathsCount,
		DistinctPkgs:           snap.DistinctPkgs,
		Generation:             snap.Generation,
		WorkerWidth:            snap.WorkerWidth,
		GraphDifficultyPrior:   snap.GraphDifficultyPrior,
		PreArbiterProfile:      strings.TrimSpace(snap.PreArbiterProfile),
		PostArbiterProfile:     strings.TrimSpace(snap.PostArbiterProfile),
		PostRuleProfile:        strings.TrimSpace(snap.PostRuleProfile),
		EffectiveRankFloor:     snap.EffectiveRankFloor,
		RankFloorReason:        strings.TrimSpace(snap.RankFloorReason),
		CurrentModel:           strings.TrimSpace(snap.CurrentModel),
		BaselineModel:          strings.TrimSpace(snap.BaselineModel),
		BaselineBucket:         strings.TrimSpace(snap.BaselineBucket),
		BaselineOperator:       strings.TrimSpace(snap.BaselineOperator),
		EligibleCandidatesJSON: string(eligJSON),
		RejectedCandidatesJSON: string(rejJSON),
		BucketsJSON:            string(bucketsJSON),
		QueueReady:             snap.Queue.Ready,
		QueueBlocked:           snap.Queue.Blocked,
		QueueStalled:           snap.Queue.Stalled,
		QueueIneligible:        snap.Queue.Ineligible,
		ExperimentID:           strings.TrimSpace(snap.ExperimentID),
		AssignedArm:            strings.TrimSpace(snap.AssignedArm),
		FlagActuallyRead:       snap.FlagActuallyRead,
		RuntimeRev:             nonEmpty(strings.TrimSpace(snap.RuntimeRev), routeRuntimeRev()),
		ProfileSHA256:          nonEmpty(strings.TrimSpace(snap.ProfileSHA256), routeProfileSHA256()),
		ScheduleSHA256:         nonEmpty(strings.TrimSpace(snap.ScheduleSHA256), decisions.ExperimentScheduleSHA256()),
		SpecialistIDs:          strings.TrimSpace(snap.SpecialistIDs),
		OptimizerSeq:           snap.OptimizerSeq,
		ResolvedFlagsJSON:      string(flagsJSON),
		FirstCallModel:         strings.TrimSpace(snap.FirstCallModel),
		FirstCallBucket:        strings.TrimSpace(snap.FirstCallBucket),
		OutcomeStatus:          strings.TrimSpace(snap.OutcomeStatus),
		CreatedAtNs:            now.UTC().UnixNano(),
	}

	if !shadowEnabled {
		return tr, placement.ShadowWindowDecision{}
	}

	shadowDec := placement.EvaluateShadowWindowPolicy(BuildShadowWindowInputFromTrace(
		now,
		tr.BaselineModel,
		tr.BaselineBucket,
		buckets,
		eligible,
		rejected,
		snap.Queue.Ready,
		snap.WorkClassStats,
		snap.HardPinned,
	))
	tr.ShadowModel = strings.TrimSpace(shadowDec.RecommendedModel)
	tr.ShadowBucket = strings.TrimSpace(shadowDec.RecommendedBucket)
	tr.ShadowReason = nonEmpty(strings.TrimSpace(shadowDec.Reason), strings.TrimSpace(shadowDec.GuardRuling))
	tr.ShadowDiffers = shadowDec.Differs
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
		q.ops[0] = nil
		q.ops = q.ops[1:]
		inOp = true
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
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		routeTraceMu.Lock()
		w := routeTraceInFlight[m]
		var ch chan struct{}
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
	if snap.CreatedAt.IsZero() {
		if m.bucketCtrl != nil {
			snap.CreatedAt = m.bucketCtrl.now().UTC()
		} else {
			snap.CreatedAt = m.nowForLineage().UTC()
		}
	}
	decisionID := strings.TrimSpace(snap.DecisionID)
	if decisionID == "" {
		decisionID = newRouteDecisionID(snap.EntryPoint, snap.CreatedAt)
	}
	snap.DecisionID = decisionID
	p2Cfg := placement.LoadPhase2WindowPolicyConfig()
	shadowOn := EffectiveShadowWindowPolicy(p2Cfg, ShadowWindowPolicyEnabled())
	if p2Cfg.Mode != placement.Phase2WindowModeOff && strings.TrimSpace(snap.ResolvedFlags.Phase2ExperimentID) == "" {
		p2Exp := m.resolvePhase2ExposureWithConfig(p2Cfg, ShadowWindowPolicyEnabled(), snap.SwarmID, snap.TaskName)
		ApplyPhase2ExposureToSnapshot(&snap, p2Exp, snap.ResolvedFlags.Phase2E1ReliefGranted)
		shadowOn = shadowOn || p2Exp.ShadowWindowPolicy
	}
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
	if snap.CreatedAt.IsZero() {
		snap.CreatedAt = time.Now().UTC()
	}
	decisionID := strings.TrimSpace(snap.DecisionID)
	if decisionID == "" {
		decisionID = newRouteDecisionID(snap.EntryPoint, snap.CreatedAt)
	}
	snap.DecisionID = decisionID
	p2Cfg := placement.LoadPhase2WindowPolicyConfig()
	shadowOn := EffectiveShadowWindowPolicy(p2Cfg, ShadowWindowPolicyEnabled())
	if p2Cfg.Mode != placement.Phase2WindowModeOff && strings.TrimSpace(snap.ResolvedFlags.Phase2ExperimentID) == "" {
		var mNil *Manager
		p2Exp := mNil.resolvePhase2ExposureWithConfig(p2Cfg, ShadowWindowPolicyEnabled(), snap.SwarmID, snap.TaskName)
		ApplyPhase2ExposureToSnapshot(&snap, p2Exp, snap.ResolvedFlags.Phase2E1ReliefGranted)
		shadowOn = shadowOn || p2Exp.ShadowWindowPolicy
	}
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

func (m *Manager) computeRouteQueueBreakdownLocked(ls *liveSwarm, mem *MemberRecord) RouteQueueBreakdown {
	var q RouteQueueBreakdown
	if ls == nil || !ls.aggregate.Hydrated() {
		return q
	}
	memRank := 0
	if mem != nil {
		memRank = memberCostRank(mem)
	}
	for _, t := range ls.aggregate.Tasks() {
		if t == nil || IsTaskTerminalStatus(t.Status) ||
			t.Status == TaskStatusActive || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed {
			continue
		}
		switch t.Status {
		case TaskStatusWaitingDeps, TaskStatusWaitingGate, TaskStatusWaitingHold, TaskStatusBlocked:
			q.Blocked++
		case TaskStatusWaitingPaths:
			q.Stalled++
		case TaskStatusUnclaimed:
			if !t.PlanRegistered || !ls.taskDepsAndGatesReadyLocked(t) {
				q.Blocked++
				continue
			}
			if mem != nil && m.isTaskIneligibleForMemberLocked(ls, mem, t, memRank) {
				q.Ineligible++
				continue
			}
			if ls.readyDispatchErr != nil && ls.readyDispatchErr[t.Name] != "" {
				q.Stalled++
				continue
			}
			q.Ready++
		}
	}
	return q
}

func (m *Manager) isTaskIneligibleForMemberLocked(ls *liveSwarm, mem *MemberRecord, t *TaskRecord, memRank int) bool {
	if mem == nil || t == nil {
		return false
	}
	if !memberMatchesTaskRequirements(mem, t) {
		return true
	}
	if ls.isReadOnlyWorkerBlockedFromWritableTaskLocked(mem, t) {
		return true
	}
	if mem.TaskPrefix != "" && !strings.HasPrefix(t.Name, mem.TaskPrefix) {
		return true
	}
	if reqRank := CostTierRank(t.CostTier); reqRank > 0 && memRank > 0 && memRank < reqRank {
		return true
	}
	if m != nil && m.checkObligationLocked(ls, mem, t) != nil {
		return true
	}
	return false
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
	switch NormalizeCostTier(tier) {
	case CostTierCritical:
		return "frontier_heavy"
	case CostTierComplex:
		return "reasoning_high"
	case CostTierTrivial:
		return "lite_mechanical"
	case CostTierStandard:
		return "fast_standard"
	default:
		if readOnly {
			return "lite_mechanical"
		}
		return "fast_standard"
	}
}

func (m *Manager) captureClaimRouteSnapshotLocked(
	ls *liveSwarm,
	entryPoint string,
	rec *TaskRecord,
	mem *MemberRecord,
	prevModel string,
	switched bool,
	operator string,
	flagRead bool,
	expID, arm string,
) RouteDecisionSnapshot {
	if m == nil || ls == nil || !ls.aggregate.Hydrated() || rec == nil || mem == nil {
		return RouteDecisionSnapshot{}
	}
	now := m.nowForLineage().UTC()
	if m.bucketCtrl != nil {
		now = m.bucketCtrl.now().UTC()
	}
	swarmID := ls.aggregate.SwarmID()
	taperMode, annealMode, strictCF, startRouting := m.swarmTaperFlagsLocked(ls)
	liveWorkers, _ := ls.aggregate.LiveRoleCounts(IsWorkerLikeRole)

	curRank := InferModelCostRank(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
	declaredTier := rec.CostTier
	comp := AssessTaskStartComplexity(TaskStartComplexityInput{
		CostTier:             declaredTier,
		Role:                 mem.Role,
		Purpose:              rec.Purpose,
		AcceptanceCriteria:   rec.AcceptanceCriteria,
		OwnedPaths:           rec.OwnedPaths,
		ReadPaths:            rec.ReadPaths,
		GraphDifficultyPrior: rec.GraphDifficultyPrior,
		ReadOnly:             rec.ReadOnly,
	})
	effectiveTier := nonEmpty(comp.EffectiveCostTier, nonEmpty(declaredTier, mem.CostTier))

	hardPinned := mem.ExplicitModelPin && !mem.AllowSpillover
	isRework := rec.Generation > 1 || (mem.AnnealBlockedGen > 0 && rec.Generation <= mem.AnnealBlockedGen)
	floorRank := annealMinRank(declaredTier)
	floorReason := "none"
	switch {
	case hardPinned:
		floorRank = curRank
		floorReason = "hard_pinned"
	case isRework && curRank > floorRank:
		floorRank = curRank
		floorReason = "rework_no_stepdown"
	case comp.HasStrongComplexitySignals && comp.MinRank > floorRank:
		floorRank = comp.MinRank
		floorReason = "complexity_signals"
	case floorRank > 0:
		floorReason = "cost_tier:" + nonEmpty(declaredTier, effectiveTier)
	}

	preProf := baselineProfileForTier(declaredTier, rec.ReadOnly)
	postArbProf := preProf
	postRuleProf := nonEmpty(comp.Profile, preProf)
	baselineOp := operator
	if baselineOp == "" {
		if switched {
			baselineOp = entryPoint + "_switched"
		} else {
			baselineOp = entryPoint
		}
	}

	e1Granted := false
	p2Exp := m.ResolvePhase2Exposure(resolveRootSwarmIDLocked(ls), rec.Name)
	if m.dynamicModel != nil {
		m.dynamicModel.mu.Lock()
		prep := m.dynamicModel.preparedStarts[taperStartKey{swarmID: swarmID, taskName: rec.Name, memberName: mem.Name}]
		if prep != nil && prep.TaskGen == rec.Generation-1 {
			preProf = nonEmpty(prep.BaselineProfile, preProf)
			postArbProf = nonEmpty(prep.StartProfile, postArbProf)
			postRuleProf = nonEmpty(prep.StartProfile, postRuleProf)
			if expID == "" && prep.ExperimentID != "" {
				expID = prep.ExperimentID
				arm = prep.Arm
			}
			if prep.Applied {
				if prevModel == "" {
					prevModel = prep.AppliedFromModel
				}
				baselineOp = "prepared_start_applied"
				flagRead = true
			}
		}
		m.dynamicModel.mu.Unlock()
	}
	if operator == "phase2_e1_flash_surplus" || (!isRework && p2Exp.Config.Mode == placement.Phase2WindowModeCanary &&
		p2Exp.Config.CanaryPct > 0 && p2Exp.Arm == placement.Phase2WindowArmTreatment &&
		m.isPhase2PreparedE1Locked(swarmID, rec.Name, mem.Name, rec.Generation-1)) {
		e1Granted = true
		floorRank = annealMinRank(declaredTier)
		floorReason = placement.Phase2E1RankFloorReason
		postRuleProf = preProf
	}

	models := m.recoveryModelsSnapshot()
	cascReq := CascadeRequest{
		Requested:                nonEmpty(mem.ModelRequested, mem.ModelEnum),
		Role:                     mem.Role,
		QuotaClass:               mem.QuotaClass,
		CostTier:                 effectiveTier,
		DeclaredCostTier:         declaredTier,
		CurrentEnum:              mem.ModelEnum,
		CurrentLabel:             mem.ModelLabel,
		SwarmID:                  resolveRootSwarmIDLocked(ls),
		TaskName:                 rec.Name,
		WorkerWidth:              liveWorkers,
		GraphDifficultyPrior:     rec.GraphDifficultyPrior,
		StrictPin:                hardPinned,
		AllowSpillover:           mem.AllowSpillover,
		RequireStrictCrossFamily: strictCF,
		Buckets:                  m.bucketCtrl,
		ModelProfile:             driverModelProfile(m.ls),
		Congestion:               m.CongestionSnapshot(),
		Now:                      now,
	}
	work := modelGuideWork(RoleWorker, rec.CostTier, rec.ReadOnly, rec.RequiredAgent, rec.Name, rec.Purpose)
	elig, rej, buckets := BuildRouteCandidatesAndBuckets(models, m.bucketCtrl, cascReq.Congestion, cascReq, &work, floorRank, isRework, curRank, now)
	chosenModel := cmp.Or(mem.ModelEnum, mem.ModelRequested, mem.ModelLabel)
	chosenBucket := mem.BucketID
	if chosenBucket == "" && m.bucketCtrl != nil && chosenModel != "" {
		chosenBucket = m.bucketCtrl.BucketForModel(chosenModel, mem.ModelLabel)
	}
	snap := RouteDecisionSnapshot{
		CreatedAt:            now,
		EligibleCandidates:   elig,
		RejectedCandidates:   rej,
		Buckets:              buckets,
		SwarmID:              swarmID,
		TaskName:             rec.Name,
		MemberName:           mem.Name,
		EntryPoint:           entryPoint,
		Role:                 mem.Role,
		DeclaredCostTier:     declaredTier,
		EffectiveCostTier:    effectiveTier,
		PreArbiterProfile:    preProf,
		PostArbiterProfile:   postArbProf,
		PostRuleProfile:      postRuleProf,
		RankFloorReason:      floorReason,
		CurrentModel:         nonEmpty(prevModel, chosenModel),
		BaselineModel:        chosenModel,
		BaselineBucket:       chosenBucket,
		BaselineOperator:     baselineOp,
		ExperimentID:         expID,
		AssignedArm:          arm,
		SpecialistIDs:        formatRouteSpecialistIDs(mem.Agent, rec.RequiredAgent),
		ResolvedFlags:        CollectAllowlistedRouteFlags(taperMode, annealMode, ShadowWindowPolicyEnabled(), false, false, strictCF, startRouting),
		Queue:                m.computeRouteQueueBreakdownLocked(ls, mem),
		Generation:           rec.Generation,
		MemberRank:           curRank,
		OwnedPathsCount:      len(rec.OwnedPaths),
		DistinctPkgs:         countDistinctPathDirs(rec.OwnedPaths),
		WorkerWidth:          liveWorkers,
		GraphDifficultyPrior: rec.GraphDifficultyPrior,
		EffectiveRankFloor:   floorRank,
		ReadOnly:             rec.ReadOnly,
		HardPinned:           hardPinned,
		IsRework:             isRework,
		FlagActuallyRead:     flagRead,
	}
	ApplyPhase2ExposureToSnapshot(&snap, p2Exp, e1Granted)
	return snap
}

func (m *Manager) captureSpawnRouteSnapshotLocked(
	ls *liveSwarm,
	req SpawnMemberRequest,
	mem *MemberRecord,
	guide spawnModelGuide,
	cascReq CascadeRequest,
	dec CascadeDecision,
	hasDec bool,
	models []lsclient.ModelInfo,
	declaredTier, effectiveTier string,
	readOnly bool,
	multiFileConc bool,
	workerWidth int,
	hardPinned bool,
) RouteDecisionSnapshot {
	if m == nil || ls == nil || !ls.aggregate.Hydrated() || mem == nil {
		return RouteDecisionSnapshot{}
	}
	now := m.nowForLineage().UTC()
	if m.bucketCtrl != nil {
		now = m.bucketCtrl.now().UTC()
	}
	taperMode, annealMode, strictCF, startRouting := m.swarmTaperFlagsLocked(ls)
	taskName := sanitizeName(req.TaskName)
	provisional := taskName == ""

	var (
		ownedCount int
		distinctPk int
		taskGen    uint64
		ddpPrior   int
		reqAgent   string
	)
	if taskName != "" {
		if t := ls.aggregate.Task(taskName); t != nil {
			taskName = t.Name
			declaredTier = nonEmpty(t.CostTier, declaredTier)
			readOnly = t.ReadOnly
			ownedCount = len(t.OwnedPaths)
			distinctPk = countDistinctPathDirs(t.OwnedPaths)
			taskGen = t.Generation
			ddpPrior = t.GraphDifficultyPrior
			reqAgent = t.RequiredAgent
		}
	}

	memRank := memberCostRank(mem)
	floorRank := annealMinRank(nonEmpty(declaredTier, effectiveTier))
	floorReason := "none"
	switch {
	case hardPinned:
		floorRank = memRank
		floorReason = "hard_pinned"
	case multiFileConc && !readOnly:
		if floorRank < 3 {
			floorRank = 3
		}
		floorReason = "multi_file_concurrency"
	case readOnly:
		floorRank = 1
		floorReason = "read_only"
	case floorRank > 0:
		floorReason = "cost_tier:" + nonEmpty(declaredTier, effectiveTier)
	}

	e1Granted := hasDec && dec.Operator == "phase2_e1_flash_surplus"
	if e1Granted {
		floorRank = annealMinRank(nonEmpty(declaredTier, effectiveTier))
		floorReason = placement.Phase2E1RankFloorReason
	}
	preProf := ResolveRouteCascadeProfileName(models, cascReq)
	postRuleProf := preProf
	if mem.Transport == TransportExec || mem.QuotaClass == QuotaClassZeroToken {
		preProf = "zero_token"
		postRuleProf = "zero_token"
	} else if dec.Operator == "model_guide" {
		postRuleProf = "model_guide"
	}

	baselineOp := "spawn"
	if hasDec && dec.Operator != "" {
		baselineOp = dec.Operator
	} else if mem.Transport == TransportExec || mem.QuotaClass == QuotaClassZeroToken {
		baselineOp = "zero_token"
	} else if mem.ModelEnum == "" {
		baselineOp = "deferred"
	}

	work := guide.work
	elig, rej, buckets := BuildRouteCandidatesAndBuckets(models, m.bucketCtrl, m.CongestionSnapshot(), cascReq, &work, floorRank, false, memRank, now)
	chosenModel := cmp.Or(mem.ModelEnum, mem.ModelRequested, mem.ModelLabel)
	chosenBucket := mem.BucketID
	if chosenBucket == "" && hasDec {
		chosenBucket = dec.BucketID
	}

	snap := RouteDecisionSnapshot{
		CreatedAt:            now,
		EligibleCandidates:   elig,
		RejectedCandidates:   rej,
		Buckets:              buckets,
		SwarmID:              ls.aggregate.SwarmID(),
		TaskName:             taskName,
		MemberName:           mem.Name,
		EntryPoint:           RouteEntrySpawn,
		Role:                 mem.Role,
		DeclaredCostTier:     declaredTier,
		EffectiveCostTier:    nonEmpty(effectiveTier, mem.CostTier),
		PreArbiterProfile:    preProf,
		PostArbiterProfile:   preProf,
		PostRuleProfile:      postRuleProf,
		RankFloorReason:      floorReason,
		CurrentModel:         strings.TrimSpace(req.Model),
		BaselineModel:        chosenModel,
		BaselineBucket:       chosenBucket,
		BaselineOperator:     baselineOp,
		SpecialistIDs:        formatRouteSpecialistIDs(mem.Agent, reqAgent),
		ResolvedFlags:        CollectAllowlistedRouteFlags(taperMode, annealMode, ShadowWindowPolicyEnabled(), false, false, strictCF, startRouting),
		Queue:                m.computeRouteQueueBreakdownLocked(ls, mem),
		Generation:           taskGen,
		MemberRank:           memRank,
		OwnedPathsCount:      ownedCount,
		DistinctPkgs:         distinctPk,
		WorkerWidth:          workerWidth,
		GraphDifficultyPrior: ddpPrior,
		EffectiveRankFloor:   floorRank,
		Provisional:          provisional,
		ReadOnly:             readOnly,
		HardPinned:           hardPinned,
		FlagActuallyRead:     false,
	}
	p2Exp := m.ResolvePhase2Exposure(resolveRootSwarmIDLocked(ls), taskName)
	ApplyPhase2ExposureToSnapshot(&snap, p2Exp, e1Granted)
	return snap
}

func (m *Manager) captureRecoveryRouteSnapshotLocked(
	ls *liveSwarm,
	mem *MemberRecord,
	taskName string,
	models []lsclient.ModelInfo,
	cascReq CascadeRequest,
	dec CascadeDecision,
	prevModel, curBid string,
	paceOn, balOn bool,
	expID, arm string,
) RouteDecisionSnapshot {
	if m == nil || ls == nil || !ls.aggregate.Hydrated() || mem == nil {
		return RouteDecisionSnapshot{}
	}
	now := cascReq.Now
	if now.IsZero() {
		now = m.nowForLineage().UTC()
	}
	taperMode, annealMode, strictCF, startRouting := m.swarmTaperFlagsLocked(ls)
	liveWorkers, _ := ls.aggregate.LiveRoleCounts(IsWorkerLikeRole)

	var (
		declaredTier string
		readOnly     bool
		ownedCount   int
		distinctPk   int
		taskGen      uint64
		ddpPrior     int
		reqAgent     string
		workPtr      *modelguide.Work
	)
	if tn := sanitizeName(taskName); tn != "" {
		if t := ls.aggregate.Task(tn); t != nil {
			taskName = t.Name
			declaredTier = t.CostTier
			readOnly = t.ReadOnly
			ownedCount = len(t.OwnedPaths)
			distinctPk = countDistinctPathDirs(t.OwnedPaths)
			taskGen = t.Generation
			ddpPrior = t.GraphDifficultyPrior
			reqAgent = t.RequiredAgent
			w := modelGuideWork(RoleWorker, t.CostTier, t.ReadOnly, t.RequiredAgent, t.Name, t.Purpose)
			workPtr = &w
		}
	}
	curRank := InferModelCostRank(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
	hardPinned := mem.ExplicitModelPin && !mem.AllowSpillover
	isRework := taskGen > 1 || (mem.AnnealBlockedGen > 0 && taskGen > 0 && taskGen <= mem.AnnealBlockedGen)
	floorRank := annealMinRank(nonEmpty(declaredTier, cascReq.CostTier))
	floorReason := "none"
	switch {
	case hardPinned:
		floorRank = curRank
		floorReason = "hard_pinned"
	case isRework && curRank > floorRank:
		floorRank = curRank
		floorReason = "rework_no_stepdown"
	case floorRank > 0:
		floorReason = "cost_tier:" + nonEmpty(declaredTier, cascReq.CostTier)
	}

	e1Granted := dec.Operator == "phase2_e1_flash_surplus"
	if e1Granted {
		floorRank = annealMinRank(nonEmpty(declaredTier, cascReq.CostTier))
		floorReason = placement.Phase2E1RankFloorReason
	}
	profName := ResolveRouteCascadeProfileName(models, cascReq)
	elig, rej, buckets := BuildRouteCandidatesAndBuckets(models, m.bucketCtrl, cascReq.Congestion, cascReq, workPtr, floorRank, isRework, curRank, now)
	chosenModel := cmp.Or(dec.Resolved.Enum, dec.Alias, prevModel)
	chosenBucket := nonEmpty(dec.BucketID, curBid)

	snap := RouteDecisionSnapshot{
		CreatedAt:            now,
		EligibleCandidates:   elig,
		RejectedCandidates:   rej,
		Buckets:              buckets,
		SwarmID:              ls.aggregate.SwarmID(),
		TaskName:             taskName,
		MemberName:           mem.Name,
		EntryPoint:           RouteEntryRecovery,
		Role:                 mem.Role,
		DeclaredCostTier:     declaredTier,
		EffectiveCostTier:    nonEmpty(cascReq.CostTier, mem.CostTier),
		PreArbiterProfile:    profName,
		PostArbiterProfile:   profName,
		PostRuleProfile:      profName,
		RankFloorReason:      floorReason,
		CurrentModel:         prevModel,
		BaselineModel:        chosenModel,
		BaselineBucket:       chosenBucket,
		BaselineOperator:     nonEmpty(dec.Operator, "recovery_keep"),
		ExperimentID:         expID,
		AssignedArm:          arm,
		SpecialistIDs:        formatRouteSpecialistIDs(mem.Agent, reqAgent),
		ResolvedFlags:        CollectAllowlistedRouteFlags(taperMode, annealMode, ShadowWindowPolicyEnabled(), paceOn, balOn, strictCF, startRouting),
		Queue:                m.computeRouteQueueBreakdownLocked(ls, mem),
		Generation:           taskGen,
		MemberRank:           curRank,
		OwnedPathsCount:      ownedCount,
		DistinctPkgs:         distinctPk,
		WorkerWidth:          liveWorkers,
		GraphDifficultyPrior: ddpPrior,
		EffectiveRankFloor:   floorRank,
		ReadOnly:             readOnly,
		HardPinned:           hardPinned,
		IsRework:             isRework,
		FlagActuallyRead:     true,
	}
	effTask := nonEmpty(sanitizeName(taskName), activeTaskNameForMemberLocked(ls, mem))
	p2Exp := m.ResolvePhase2Exposure(resolveRootSwarmIDLocked(ls), effTask)
	ApplyPhase2ExposureToSnapshot(&snap, p2Exp, e1Granted)
	return snap
}
