package contextelastic

import (
	"fmt"
	"math"
	"slices"
	"sort"
	"time"
)

const (
	// MaxFeatureTokens saturates block size and reconstruction cost features.
	MaxFeatureTokens = int64(1_000_000)
	// MaxFeatureAgeTurns saturates turn age counters.
	MaxFeatureAgeTurns = uint64(10_000)
	// MaxFeatureRepeat saturates repeated reference counts.
	MaxFeatureRepeat = 1_000
	// MaxDependencyDistance saturates DAG dependency hop distance.
	MaxDependencyDistance = 32
)

// ContextBlockFeatures holds strictly bounded, non-raw features for deterministic
// baselines and resident specialist scoring. Zero raw text, paths, or external
// embeddings are permitted.
type ContextBlockFeatures struct {
	BlockID                  string     `json:"block_id"`
	SourceKind               string     `json:"source_kind"`
	SourceVersion            uint64     `json:"source_version"`
	Tier                     Tier       `json:"tier"`
	Liveness                 Liveness   `json:"liveness"`
	Trust                    TrustClass `json:"trust"`
	SizeTokens               int64      `json:"size_tokens"`
	LogSizeBucket            int        `json:"log_size_bucket"`
	AgeTurns                 uint64     `json:"age_turns"`
	TurnsSinceExplicitUse    uint64     `json:"turns_since_explicit_use"`
	RepeatedAddressCount     int        `json:"repeated_address_count"`
	VersionChanges           int        `json:"version_changes"`
	PhaseRank                int        `json:"phase_rank"`
	DependencyDistance       int        `json:"dependency_distance"`
	LiveConsumerCount        int        `json:"live_consumer_count"`
	RecentEditNearby         bool       `json:"recent_edit_nearby"`
	RecentErrorNearby        bool       `json:"recent_error_nearby"`
	Superseded               bool       `json:"superseded"`
	Pinned                   bool       `json:"pinned"`
	RestoreAvailable         bool       `json:"restore_available"`
	ReconstructionCostTokens int64      `json:"reconstruction_cost_tokens"`
	CachePositionRatio       float64    `json:"cache_position_ratio"`
	StructuralOverlapScore   float64    `json:"structural_overlap_score"`
	Certainty                float64    `json:"certainty"`
	InventoryComplete        bool       `json:"inventory_complete"`
	HasUnknown               bool       `json:"has_unknown"`
}

// Validate enforces opaque IDs, closed enums, saturated bounds, and finiteness.
func (f ContextBlockFeatures) Validate() error {
	if err := ValidateOpaqueToken("features.block_id", f.BlockID, true); err != nil {
		return err
	}
	if err := ValidateOpaqueToken("features.source_kind", f.SourceKind, true); err != nil {
		return err
	}
	if f.SourceVersion == 0 {
		return fmt.Errorf("%w: features.source_version must be >= 1", ErrInvalidRecord)
	}
	if !f.Tier.Valid() || !f.Liveness.Valid() || !f.Trust.Valid() {
		return fmt.Errorf("%w: features contain invalid tier/liveness/trust", ErrInvalidRecord)
	}
	if f.SizeTokens < 0 || f.SizeTokens > MaxFeatureTokens || f.ReconstructionCostTokens < 0 || f.ReconstructionCostTokens > MaxFeatureTokens {
		return fmt.Errorf("%w: features token counts out of bounds", ErrInvalidRecord)
	}
	if f.LogSizeBucket < 0 || f.LogSizeBucket > 6 || f.PhaseRank < 0 || f.PhaseRank > 5 ||
		f.DependencyDistance < -1 || f.DependencyDistance > MaxDependencyDistance ||
		f.LiveConsumerCount < 0 || f.RepeatedAddressCount < 0 || f.RepeatedAddressCount > MaxFeatureRepeat ||
		f.VersionChanges < 0 {
		return fmt.Errorf("%w: features scalar bounds violated", ErrInvalidRecord)
	}
	for name, v := range map[string]float64{
		"cache_position_ratio":     f.CachePositionRatio,
		"structural_overlap_score": f.StructuralOverlapScore,
		"certainty":                f.Certainty,
	} {
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > 1 {
			return fmt.Errorf("%w: features.%s must be finite in [0,1]", ErrInvalidRecord, name)
		}
	}
	return nil
}

// FeatureContext supplies bounded current-turn context for feature extraction.
type FeatureContext struct {
	CurrentTurn        uint64
	TotalHistoryTokens int64
	PhaseRank          int
	ActiveReferenceIDs []string
	RecentEditRefs     []string
	RecentErrorRefs    []string
	RepeatedAddress    int
	VersionChanges     int
	DependencyDistance int
	InventoryComplete  bool
}

// ExtractBlockFeatures builds saturated, privacy-safe ContextBlockFeatures from
// BlockMeta, optional DAG LivenessEntry, and FeatureContext.
func ExtractBlockFeatures(meta BlockMeta, live *LivenessEntry, ctx FeatureContext) ContextBlockFeatures {
	size := saturateInt64(meta.TokenEstimate, MaxFeatureTokens)
	recon := size
	if meta.OriginalTokens > 0 {
		recon = saturateInt64(meta.OriginalTokens, MaxFeatureTokens)
	}

	var ageTurns, sinceUse uint64
	if ctx.CurrentTurn >= meta.FirstSeenTurn && meta.FirstSeenTurn > 0 {
		ageTurns = saturateUint64(ctx.CurrentTurn-meta.FirstSeenTurn, MaxFeatureAgeTurns)
	}
	lastUse := max(meta.LastExplicitUse, meta.LastSeenTurn)
	if ctx.CurrentTurn >= lastUse && lastUse > 0 {
		sinceUse = saturateUint64(ctx.CurrentTurn-lastUse, MaxFeatureAgeTurns)
	}

	cachePos := 0.5
	if ctx.TotalHistoryTokens > 0 && meta.OriginalPosition >= 0 {
		// Approximate normalized position safely in [0,1].
		estOffset := float64(meta.OriginalPosition) * float64(max(int64(1), size))
		cachePos = clamp01(estOffset / float64(ctx.TotalHistoryTokens))
	}

	overlap := structuralOverlap(meta.ReferenceIDs, ctx.ActiveReferenceIDs)
	recentEdit := hasAnyOverlap(meta.ReferenceIDs, ctx.RecentEditRefs)
	recentErr := hasAnyOverlap(meta.ReferenceIDs, ctx.RecentErrorRefs)

	liveness := meta.Liveness
	liveConsumers := 0
	if live != nil {
		liveness = live.Liveness
		liveConsumers = max(0, live.LiveConsumerCount+live.OutstandingChallenges)
	}

	pinned := meta.Tier == TierL0 || liveness == LivenessPinned || len(meta.PinReasons) > 0
	superseded := liveness == LivenessSuperseded

	depDist := ctx.DependencyDistance
	if depDist < -1 {
		depDist = -1
	} else if depDist > MaxDependencyDistance {
		depDist = MaxDependencyDistance
	}

	hasUnknown := !ctx.InventoryComplete || liveness == LivenessUnknown ||
		meta.TokenProvenance == TokenProvUnknown || depDist < 0
	certainty := 0.90
	if !ctx.InventoryComplete || liveness == LivenessUnknown {
		certainty = 0.25
	} else if meta.TokenProvenance == TokenProvUnknown || depDist < 0 {
		certainty = 0.55
	}

	phaseRank := ctx.PhaseRank
	if phaseRank < 0 {
		phaseRank = 0
	} else if phaseRank > 5 {
		phaseRank = 5
	}

	return ContextBlockFeatures{
		BlockID:                  meta.BlockID,
		SourceKind:               meta.SourceKind,
		SourceVersion:            meta.SourceVersion,
		Tier:                     meta.Tier,
		Liveness:                 liveness,
		Trust:                    meta.Trust,
		SizeTokens:               size,
		LogSizeBucket:            logSizeBucket(size),
		AgeTurns:                 ageTurns,
		TurnsSinceExplicitUse:    sinceUse,
		RepeatedAddressCount:     min(max(0, ctx.RepeatedAddress), MaxFeatureRepeat),
		VersionChanges:           max(0, ctx.VersionChanges),
		PhaseRank:                phaseRank,
		DependencyDistance:       depDist,
		LiveConsumerCount:        liveConsumers,
		RecentEditNearby:         recentEdit,
		RecentErrorNearby:        recentErr,
		Superseded:               superseded,
		Pinned:                   pinned,
		RestoreAvailable:         meta.RestoreAvailable,
		ReconstructionCostTokens: recon,
		CachePositionRatio:       cachePos,
		StructuralOverlapScore:   overlap,
		Certainty:                certainty,
		InventoryComplete:        ctx.InventoryComplete,
		HasUnknown:               hasUnknown,
	}
}

// BaselineKind identifies one of the six deterministic block-value baselines.
type BaselineKind string

const (
	BaselineLRU   BaselineKind = "lru"
	BaselineLFU   BaselineKind = "lfu"
	BaselineTTL   BaselineKind = "ttl"
	BaselineSize  BaselineKind = "size"
	BaselinePhase BaselineKind = "phase"
	BaselineDAG   BaselineKind = "dag"
)

// AllBaselineKinds returns all six deterministic baseline algorithms.
func AllBaselineKinds() []BaselineKind {
	return []BaselineKind{
		BaselineLRU, BaselineLFU, BaselineTTL, BaselineSize, BaselinePhase, BaselineDAG,
	}
}

// BlockValueScore represents multi-horizon reuse predictions and demotion priority.
type BlockValueScore struct {
	BlockID             string     `json:"block_id"`
	ReuseProb1          float64    `json:"reuse_prob_1"`
	ReuseProb4          float64    `json:"reuse_prob_4"`
	ReuseProb16         float64    `json:"reuse_prob_16"`
	ReuseProbClose      float64    `json:"reuse_prob_close"`
	ExpectedRestoreCost float64    `json:"expected_restore_cost"`
	MissRisk            float64    `json:"miss_risk"`
	EvictionPriority    float64    `json:"eviction_priority"`
	KeepRecommended     bool       `json:"keep_recommended"`
	Reason              ReasonCode `json:"reason"`
}

// BlockValueScorer scores bounded block features for reuse and eviction risk.
type BlockValueScorer interface {
	ScoreBlock(feats ContextBlockFeatures) BlockValueScore
}

// DeterministicValueScorer implements the conservative rule-based reference
// scorer using recency, frequency, structural overlap, DAG liveness, and certainty.
type DeterministicValueScorer struct {
	MinCertainty float64
}

// ScoreBlock computes calibrated multi-horizon reuse and eviction priority,
// defaulting to KeepRecommended on pins, missing restore paths, or incomplete inventory.
func (s DeterministicValueScorer) ScoreBlock(f ContextBlockFeatures) BlockValueScore {
	minCert := s.MinCertainty
	if minCert <= 0 {
		minCert = 0.5
	}
	if f.Pinned {
		return BlockValueScore{
			BlockID: f.BlockID, ReuseProb1: 1, ReuseProb4: 1, ReuseProb16: 1, ReuseProbClose: 1,
			MissRisk: 1, KeepRecommended: true, Reason: ReasonPinProtected,
		}
	}
	if !f.InventoryComplete || f.Liveness == LivenessUnknown {
		return BlockValueScore{
			BlockID: f.BlockID, ReuseProb1: 0.5, ReuseProb4: 0.6, ReuseProb16: 0.7, ReuseProbClose: 0.8,
			MissRisk: 0.8, KeepRecommended: true, Reason: ReasonMissingEvidence,
		}
	}
	if !f.RestoreAvailable {
		return BlockValueScore{
			BlockID: f.BlockID, ReuseProb1: 0.5, ReuseProb4: 0.6, ReuseProb16: 0.75, ReuseProbClose: 0.85,
			MissRisk: 0.9, KeepRecommended: true, Reason: ReasonIrrecoverableSource,
		}
	}
	if f.Certainty < minCert {
		return BlockValueScore{
			BlockID: f.BlockID, ReuseProb1: 0.4, ReuseProb4: 0.5, ReuseProb16: 0.6, ReuseProbClose: 0.7,
			MissRisk: 0.7, KeepRecommended: true, Reason: ReasonUncertainBenefit,
		}
	}

	recency := math.Exp(-float64(f.TurnsSinceExplicitUse) / 6.0)
	freq := clamp01(float64(f.RepeatedAddressCount) / 8.0)
	dagNeed := 0.0
	if f.LiveConsumerCount > 0 || f.Liveness == LivenessLive {
		dagNeed = 0.55
	}
	if f.RecentEditNearby || f.RecentErrorNearby {
		dagNeed = max(dagNeed, 0.75)
	}
	if f.Superseded {
		dagNeed *= 0.25
	}

	p1 := clamp01(0.45*recency + 0.30*f.StructuralOverlapScore + 0.25*dagNeed)
	p4 := clamp01(max(p1, p1+0.15*freq+0.10*dagNeed))
	p16 := clamp01(max(p4, p4+0.15*f.StructuralOverlapScore+0.10*freq))
	pClose := clamp01(max(p16, p16+0.10))

	missRisk := clamp01(0.5*p4 + 0.3*dagNeed + 0.2*f.StructuralOverlapScore)
	expectedRestoreCost := missRisk * float64(f.ReconstructionCostTokens)
	sizeFactor := clamp01(float64(f.SizeTokens) / 32000.0)
	evictPrio := clamp01((1.0-missRisk)*0.75 + sizeFactor*0.25)

	keep := f.LiveConsumerCount > 0 || f.RecentErrorNearby || missRisk >= 0.45
	reason := ReasonOK
	if keep {
		reason = ReasonActiveGroupProtected
	}
	return BlockValueScore{
		BlockID:             f.BlockID,
		ReuseProb1:          p1,
		ReuseProb4:          p4,
		ReuseProb16:         p16,
		ReuseProbClose:      pClose,
		ExpectedRestoreCost: expectedRestoreCost,
		MissRisk:            missRisk,
		EvictionPriority:    evictPrio,
		KeepRecommended:     keep,
		Reason:              reason,
	}
}

// EvaluateBaseline evaluates one of the 6 deterministic baseline rules (LRU,
// LFU, TTL, Size, Phase, DAG) while preserving L0 pin and recoverability safety.
func EvaluateBaseline(kind BaselineKind, f ContextBlockFeatures) BlockValueScore {
	if f.Pinned {
		return BlockValueScore{BlockID: f.BlockID, KeepRecommended: true, MissRisk: 1, Reason: ReasonPinProtected}
	}
	if !f.InventoryComplete || f.Liveness == LivenessUnknown {
		return BlockValueScore{BlockID: f.BlockID, KeepRecommended: true, MissRisk: 0.8, Reason: ReasonMissingEvidence}
	}
	if !f.RestoreAvailable {
		return BlockValueScore{BlockID: f.BlockID, KeepRecommended: true, MissRisk: 0.9, Reason: ReasonIrrecoverableSource}
	}

	var prio float64
	keep := false
	switch kind {
	case BaselineLRU:
		prio = clamp01(float64(f.TurnsSinceExplicitUse) / 32.0)
		keep = f.TurnsSinceExplicitUse <= 2
	case BaselineLFU:
		prio = clamp01(1.0 - float64(f.RepeatedAddressCount)/10.0)
		keep = f.RepeatedAddressCount >= 4
	case BaselineTTL:
		prio = clamp01(float64(f.AgeTurns) / 24.0)
		keep = f.AgeTurns < 8
	case BaselineSize:
		prio = clamp01(float64(f.SizeTokens) / 32000.0)
		keep = f.SizeTokens < 512
	case BaselinePhase:
		prio = clamp01(float64(max(0, 5-f.PhaseRank)) / 5.0)
		if f.Superseded {
			prio = clamp01(prio + 0.3)
		}
		keep = f.PhaseRank >= 4 && !f.Superseded
	case BaselineDAG:
		if f.LiveConsumerCount > 0 || f.Liveness == LivenessLive {
			return BlockValueScore{BlockID: f.BlockID, KeepRecommended: true, MissRisk: 0.9, Reason: ReasonActiveGroupProtected}
		}
		distFactor := 1.0
		if f.DependencyDistance >= 0 {
			distFactor = clamp01(float64(f.DependencyDistance) / 16.0)
		}
		prio = clamp01(0.6 + 0.4*distFactor)
	default:
		return BlockValueScore{BlockID: f.BlockID, KeepRecommended: true, Reason: ReasonFallbackDeterministic}
	}

	if keep {
		prio = 0
	}
	return BlockValueScore{
		BlockID:             f.BlockID,
		EvictionPriority:    prio,
		MissRisk:            clamp01(1.0 - prio),
		ExpectedRestoreCost: clamp01(1.0-prio) * float64(f.ReconstructionCostTokens),
		KeepRecommended:     keep,
		Reason:              ReasonOK,
	}
}

// MultiHorizonLabel records exact-version future reuse across horizons 1, 4, 16,
// and task_close, explicitly marking unobserved censored horizons.
type MultiHorizonLabel struct {
	Reuse1        bool `json:"reuse_1"`
	Reuse4        bool `json:"reuse_4"`
	Reuse16       bool `json:"reuse_16"`
	ReuseByClose  bool `json:"reuse_by_close"`
	Censored1     bool `json:"censored_1"`
	Censored4     bool `json:"censored_4"`
	Censored16    bool `json:"censored_16"`
	CensoredClose bool `json:"censored_close"`
}

// LabelReuseHorizons computes multi-horizon reuse labels without mistaking
// right-censored observation windows for negative reuse labels.
func LabelReuseHorizons(evictionTurn, observedEndTurn uint64, taskClosed bool, exactAccessTurns []uint64) MultiHorizonLabel {
	var lbl MultiHorizonLabel
	checkHorizon := func(h uint64) (reuse, censored bool) {
		limit := evictionTurn + h
		for _, t := range exactAccessTurns {
			if t > evictionTurn && t <= limit {
				return true, false
			}
		}
		if observedEndTurn < limit {
			return false, true
		}
		return false, false
	}

	lbl.Reuse1, lbl.Censored1 = checkHorizon(1)
	lbl.Reuse4, lbl.Censored4 = checkHorizon(4)
	lbl.Reuse16, lbl.Censored16 = checkHorizon(16)

	for _, t := range exactAccessTurns {
		if t > evictionTurn && t <= observedEndTurn {
			lbl.ReuseByClose = true
			break
		}
	}
	if !lbl.ReuseByClose && !taskClosed {
		lbl.CensoredClose = true
	}
	return lbl
}

// EvictionEvent logs one eligible eviction or shortening event for regret tracking.
type EvictionEvent struct {
	EvictionID    string       `json:"eviction_id"`
	BlockID       string       `json:"block_id"`
	SourceKey     string       `json:"source_key"`
	SourceVersion uint64       `json:"source_version"`
	EvictedTurn   uint64       `json:"evicted_turn"`
	EvictedTokens int64        `json:"evicted_tokens"`
	BaselineUsed  BaselineKind `json:"baseline_used,omitempty"`
}

// RestoreObservation records a subsequent exact-version access, restore, or missing-context failure.
type RestoreObservation struct {
	BlockID                string
	SourceKey              string
	SourceVersion          uint64
	ObservedTurn           uint64
	ExactVersion           bool
	HarmlessRetrieval      bool
	VerifiedMissingContext bool
	AdmissionMiss          bool
	RestoreTokens          int64
	RestoreLatency         time.Duration
}

// RegretSummary aggregates eviction regret separately across observed vs censored events.
type RegretSummary struct {
	TotalEvictions              int           `json:"total_evictions"`
	ObservableCloseCount        int           `json:"observable_close_count"`
	CensoredCloseCount          int           `json:"censored_close_count"`
	Reuse1Count                 int           `json:"reuse_1_count"`
	Reuse4Count                 int           `json:"reuse_4_count"`
	Reuse16Count                int           `json:"reuse_16_count"`
	ReuseCloseCount             int           `json:"reuse_close_count"`
	Censored1Count              int           `json:"censored_1_count"`
	Censored4Count              int           `json:"censored_4_count"`
	Censored16Count             int           `json:"censored_16_count"`
	HarmlessRetrievalCount      int           `json:"harmless_retrieval_count"`
	VerifiedMissingContextCount int           `json:"verified_missing_context_count"`
	AdmissionMissCount          int           `json:"admission_miss_count"`
	RepeatedChurnCount          int           `json:"repeated_churn_count"`
	TotalRestoreTokens          int64         `json:"total_restore_tokens"`
	MaxRestoreLatency           time.Duration `json:"max_restore_latency_ns"`
}

// RegretTracker tracks eligible evictions and subsequent version-specific
// accesses/restores to compute multi-horizon regret and censoring telemetry.
type RegretTracker struct {
	evictions     []EvictionEvent
	evictionsByID map[string]EvictionEvent
	accessTurns   map[string][]uint64
	restoreCounts map[string]int
	harmless      int
	missingCtx    int
	admissionMiss int
	restoreTokens int64
	maxLatency    time.Duration
}

// NewRegretTracker creates an empty RegretTracker.
func NewRegretTracker() *RegretTracker {
	return &RegretTracker{
		evictionsByID: make(map[string]EvictionEvent),
		accessTurns:   make(map[string][]uint64),
		restoreCounts: make(map[string]int),
	}
}

// RecordEviction registers one eligible eviction event.
func (t *RegretTracker) RecordEviction(ev EvictionEvent) error {
	if err := ValidateOpaqueToken("regret.eviction_id", ev.EvictionID, true); err != nil {
		return err
	}
	if err := ValidateOpaqueToken("regret.block_id", ev.BlockID, true); err != nil {
		return err
	}
	if err := ValidateOpaqueToken("regret.source_key", ev.SourceKey, true); err != nil {
		return err
	}
	if ev.SourceVersion == 0 || ev.EvictedTokens < 0 {
		return fmt.Errorf("%w: invalid regret eviction event", ErrInvalidRecord)
	}
	if _, dup := t.evictionsByID[ev.EvictionID]; dup {
		return fmt.Errorf("%w: duplicate eviction_id %s", ErrInvalidRecord, ev.EvictionID)
	}
	t.evictions = append(t.evictions, ev)
	t.evictionsByID[ev.EvictionID] = ev
	return nil
}

// ObserveAccess logs a downstream restore, re-read, admission miss, or missing-context failure.
func (t *RegretTracker) ObserveAccess(obs RestoreObservation) error {
	if err := ValidateOpaqueToken("regret.obs.source_key", obs.SourceKey, true); err != nil {
		return err
	}
	if obs.SourceVersion == 0 || obs.RestoreTokens < 0 || obs.RestoreLatency < 0 {
		return fmt.Errorf("%w: invalid regret observation", ErrInvalidRecord)
	}
	if obs.ExactVersion {
		key := versionKey(obs.SourceKey, obs.SourceVersion)
		t.accessTurns[key] = append(t.accessTurns[key], obs.ObservedTurn)
		t.restoreCounts[key]++
	}
	if obs.HarmlessRetrieval {
		t.harmless++
	}
	if obs.VerifiedMissingContext {
		t.missingCtx++
	}
	if obs.AdmissionMiss {
		t.admissionMiss++
	}
	t.restoreTokens += obs.RestoreTokens
	if obs.RestoreLatency > t.maxLatency {
		t.maxLatency = obs.RestoreLatency
	}
	return nil
}

// LabelFor computes the multi-horizon reuse/censoring label for evictionID.
func (t *RegretTracker) LabelFor(evictionID string, observedEndTurn uint64, taskClosed bool) (MultiHorizonLabel, bool) {
	ev, ok := t.evictionsByID[evictionID]
	if !ok {
		return MultiHorizonLabel{}, false
	}
	turns := t.accessTurns[versionKey(ev.SourceKey, ev.SourceVersion)]
	return LabelReuseHorizons(ev.EvictedTurn, observedEndTurn, taskClosed, turns), true
}

// Summary aggregates observed reuse, censoring, churn, and missing-context counts.
func (t *RegretTracker) Summary(observedEndTurn uint64, taskClosed bool) RegretSummary {
	out := RegretSummary{
		TotalEvictions:              len(t.evictions),
		HarmlessRetrievalCount:      t.harmless,
		VerifiedMissingContextCount: t.missingCtx,
		AdmissionMissCount:          t.admissionMiss,
		TotalRestoreTokens:          t.restoreTokens,
		MaxRestoreLatency:           t.maxLatency,
	}
	for _, cnt := range t.restoreCounts {
		if cnt > 1 {
			out.RepeatedChurnCount += cnt - 1
		}
	}
	for _, ev := range t.evictions {
		lbl := LabelReuseHorizons(ev.EvictedTurn, observedEndTurn, taskClosed, t.accessTurns[versionKey(ev.SourceKey, ev.SourceVersion)])
		if lbl.Censored1 {
			out.Censored1Count++
		} else if lbl.Reuse1 {
			out.Reuse1Count++
		}
		if lbl.Censored4 {
			out.Censored4Count++
		} else if lbl.Reuse4 {
			out.Reuse4Count++
		}
		if lbl.Censored16 {
			out.Censored16Count++
		} else if lbl.Reuse16 {
			out.Reuse16Count++
		}
		if lbl.CensoredClose {
			out.CensoredCloseCount++
		} else {
			out.ObservableCloseCount++
			if lbl.ReuseByClose {
				out.ReuseCloseCount++
			}
		}
	}
	return out
}

func versionKey(sourceKey string, version uint64) string {
	return fmt.Sprintf("%s#%d", sourceKey, version)
}

func structuralOverlap(blockRefs, activeRefs []string) float64 {
	if len(blockRefs) == 0 || len(activeRefs) == 0 {
		return 0
	}
	active := make(map[string]struct{}, len(activeRefs))
	for _, r := range activeRefs {
		active[r] = struct{}{}
	}
	hits := 0
	for _, r := range blockRefs {
		if _, ok := active[r]; ok {
			hits++
		}
	}
	return clamp01(float64(hits) / float64(len(blockRefs)))
}

func hasAnyOverlap(a, b []string) bool {
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	set := make(map[string]struct{}, len(b))
	for _, item := range b {
		set[item] = struct{}{}
	}
	for _, item := range a {
		if _, ok := set[item]; ok {
			return true
		}
	}
	return false
}

func saturateInt64(v, maxVal int64) int64 {
	if v < 0 {
		return 0
	}
	if v > maxVal {
		return maxVal
	}
	return v
}

func saturateUint64(v, maxVal uint64) uint64 {
	if v > maxVal {
		return maxVal
	}
	return v
}

func clamp01(v float64) float64 {
	if math.IsNaN(v) || v <= 0 {
		return 0
	}
	if v >= 1 {
		return 1
	}
	return v
}

func logSizeBucket(tokens int64) int {
	switch {
	case tokens <= 128:
		return 0
	case tokens <= 512:
		return 1
	case tokens <= 2048:
		return 2
	case tokens <= 8192:
		return 3
	case tokens <= 32768:
		return 4
	case tokens <= 131072:
		return 5
	default:
		return 6
	}
}

// ensure slices/sort retained cleanly if extended.
var (
	_ = slices.Contains[[]string, string]
	_ = sort.Strings
)
