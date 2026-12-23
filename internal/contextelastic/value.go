package contextelastic

import (
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

func fariUtf8(s string, maxBytes int) string {
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "\uFFFD")
	}
	if len(s) <= maxBytes {
		return s
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func fariUtf8Slice(xs []string, maxLen, maxBytes int) []string {
	n := min(len(xs), maxLen)
	if n == 0 {
		return nil
	}
	out := make([]string, n)
	for i := range n {
		out[i] = fariUtf8(xs[i], maxBytes)
	}
	return out
}

func toFariBlockFeatures(f ContextBlockFeatures) F5BlockFeaturesData {
	return F5BlockFeaturesData{
		BlockId:                  fariUtf8(f.BlockID, 128),
		SourceKind:               fariUtf8(f.SourceKind, 128),
		SourceVersion:            f.SourceVersion,
		Tier:                     fariUtf8(string(f.Tier), 16),
		Liveness:                 fariUtf8(string(f.Liveness), 32),
		Trust:                    fariUtf8(string(f.Trust), 32),
		SizeTokens:               f.SizeTokens,
		LogSizeBucket:            int64(f.LogSizeBucket),
		AgeTurns:                 f.AgeTurns,
		TurnsSinceExplicitUse:    f.TurnsSinceExplicitUse,
		RepeatedAddressCount:     int64(f.RepeatedAddressCount),
		VersionChanges:           int64(f.VersionChanges),
		PhaseRank:                int64(f.PhaseRank),
		DependencyDistance:       int64(f.DependencyDistance),
		LiveConsumerCount:        int64(f.LiveConsumerCount),
		RecentEditNearby:         f.RecentEditNearby,
		RecentErrorNearby:        f.RecentErrorNearby,
		Superseded:               f.Superseded,
		Pinned:                   f.Pinned,
		RestoreAvailable:         f.RestoreAvailable,
		ReconstructionCostTokens: f.ReconstructionCostTokens,
		CachePositionRatio:       f.CachePositionRatio,
		StructuralOverlapScore:   f.StructuralOverlapScore,
		Certainty:                f.Certainty,
		InventoryComplete:        f.InventoryComplete,
		HasUnknown:               f.HasUnknown,
	}
}

func fromFariBlockScore(o F5BlockScoreOut, blockID string) BlockValueScore {
	return BlockValueScore{
		BlockID: blockID, ReuseProb1: o.ReuseProb1, ReuseProb4: o.ReuseProb4,
		ReuseProb16: o.ReuseProb16, ReuseProbClose: o.ReuseProbClose,
		ExpectedRestoreCost: o.ExpectedRestoreCost, MissRisk: o.MissRisk,
		EvictionPriority: o.EvictionPriority, KeepRecommended: o.KeepRecommended, Reason: ReasonCode(o.Reason),
	}
}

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
	if !f.Tier.Valid() || !f.Liveness.Valid() || !f.Trust.Valid() {
		return fmt.Errorf("%w: features contain invalid tier/liveness/trust", ErrInvalidRecord)
	}
	msg, err := TryF5ValidateBlockFeaturesBounds(toFariBlockFeatures(f))
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if msg != "" {
		return fmt.Errorf("%w: %s", ErrInvalidRecord, msg)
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
	in := F5ExtractFeaturesInput{
		BlockId: fariUtf8(meta.BlockID, 128), SourceKind: fariUtf8(meta.SourceKind, 128),
		SourceVersion: meta.SourceVersion, Tier: fariUtf8(string(meta.Tier), 16),
		MetaLiveness: fariUtf8(string(meta.Liveness), 32), Trust: fariUtf8(string(meta.Trust), 32),
		TokenEstimate: meta.TokenEstimate, OriginalTokens: meta.OriginalTokens,
		OriginalPosition: int64(meta.OriginalPosition), FirstSeenTurn: meta.FirstSeenTurn,
		LastSeenTurn: meta.LastSeenTurn, LastExplicitUse: meta.LastExplicitUse,
		HasPinReasons: len(meta.PinReasons) > 0, RestoreAvailable: meta.RestoreAvailable,
		TokenProvenance: fariUtf8(string(meta.TokenProvenance), 32),
		ReferenceIds:    fariUtf8Slice(meta.ReferenceIDs, 512, 256),
		CurrentTurn:     ctx.CurrentTurn, TotalHistoryTokens: ctx.TotalHistoryTokens,
		PhaseRank: int64(ctx.PhaseRank), ActiveReferenceIds: fariUtf8Slice(ctx.ActiveReferenceIDs, 512, 256),
		RecentEditRefs: fariUtf8Slice(ctx.RecentEditRefs, 512, 256), RecentErrorRefs: fariUtf8Slice(ctx.RecentErrorRefs, 512, 256),
		RepeatedAddress: int64(ctx.RepeatedAddress), VersionChanges: int64(ctx.VersionChanges),
		DependencyDistance: int64(ctx.DependencyDistance), InventoryComplete: ctx.InventoryComplete,
	}
	if live != nil {
		in.HasLive = true
		in.LiveLiveness = fariUtf8(string(live.Liveness), 32)
		in.LiveConsumers = int64(live.LiveConsumerCount)
		in.LiveChallenges = int64(live.OutstandingChallenges)
	}
	o, err := TryF5ExtractBlockFeatures(in)
	if err != nil {
		return ContextBlockFeatures{BlockID: meta.BlockID, SourceKind: meta.SourceKind, SourceVersion: meta.SourceVersion, Tier: meta.Tier, Liveness: meta.Liveness, Trust: meta.Trust}
	}
	return ContextBlockFeatures{
		BlockID: meta.BlockID, SourceKind: meta.SourceKind, SourceVersion: o.SourceVersion,
		Tier: Tier(o.Tier), Liveness: Liveness(o.Liveness), Trust: TrustClass(o.Trust),
		SizeTokens: o.SizeTokens, LogSizeBucket: int(o.LogSizeBucket), AgeTurns: o.AgeTurns,
		TurnsSinceExplicitUse: o.TurnsSinceExplicitUse, RepeatedAddressCount: int(o.RepeatedAddressCount),
		VersionChanges: int(o.VersionChanges), PhaseRank: int(o.PhaseRank),
		DependencyDistance: int(o.DependencyDistance), LiveConsumerCount: int(o.LiveConsumerCount),
		RecentEditNearby: o.RecentEditNearby, RecentErrorNearby: o.RecentErrorNearby,
		Superseded: o.Superseded, Pinned: o.Pinned, RestoreAvailable: o.RestoreAvailable,
		ReconstructionCostTokens: o.ReconstructionCostTokens, CachePositionRatio: o.CachePositionRatio,
		StructuralOverlapScore: o.StructuralOverlapScore, Certainty: o.Certainty,
		InventoryComplete: o.InventoryComplete, HasUnknown: o.HasUnknown,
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
	o, err := TryF5ScoreBlockDeterministic(s.MinCertainty, toFariBlockFeatures(f))
	if err != nil {
		return BlockValueScore{BlockID: f.BlockID, KeepRecommended: true, Reason: ReasonFallbackDeterministic}
	}
	return fromFariBlockScore(o, f.BlockID)
}

// EvaluateBaseline evaluates one of the 6 deterministic baseline rules (LRU,
// LFU, TTL, Size, Phase, DAG) while preserving L0 pin and recoverability safety.
func EvaluateBaseline(kind BaselineKind, f ContextBlockFeatures) BlockValueScore {
	o, err := TryF5EvaluateBaseline(fariUtf8(string(kind), 32), toFariBlockFeatures(f))
	if err != nil {
		return BlockValueScore{BlockID: f.BlockID, KeepRecommended: true, Reason: ReasonFallbackDeterministic}
	}
	return fromFariBlockScore(o, f.BlockID)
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
	if len(exactAccessTurns) <= 2048 {
		o, err := TryF5LabelReuseHorizons(evictionTurn, observedEndTurn, taskClosed, exactAccessTurns)
		if err != nil {
			return MultiHorizonLabel{}
		}
		return MultiHorizonLabel{
			Reuse1: o.Reuse1, Reuse4: o.Reuse4, Reuse16: o.Reuse16, ReuseByClose: o.ReuseByClose,
			Censored1: o.Censored1, Censored4: o.Censored4, Censored16: o.Censored16, CensoredClose: o.CensoredClose,
		}
	}
	var out MultiHorizonLabel
	for off := 0; off < len(exactAccessTurns); off += 2048 {
		end := min(len(exactAccessTurns), off+2048)
		o, err := TryF5LabelReuseHorizons(evictionTurn, observedEndTurn, taskClosed, exactAccessTurns[off:end])
		if err != nil {
			continue
		}
		if off == 0 {
			out = MultiHorizonLabel{
				Reuse1: o.Reuse1, Reuse4: o.Reuse4, Reuse16: o.Reuse16, ReuseByClose: o.ReuseByClose,
				Censored1: o.Censored1, Censored4: o.Censored4, Censored16: o.Censored16, CensoredClose: o.CensoredClose,
			}
		} else {
			out.Reuse1 = out.Reuse1 || o.Reuse1
			out.Reuse4 = out.Reuse4 || o.Reuse4
			out.Reuse16 = out.Reuse16 || o.Reuse16
			out.ReuseByClose = out.ReuseByClose || o.ReuseByClose
			out.Censored1 = out.Censored1 && !out.Reuse1
			out.Censored4 = out.Censored4 && !out.Reuse4
			out.Censored16 = out.Censored16 && !out.Reuse16
			out.CensoredClose = out.CensoredClose && !out.ReuseByClose
		}
	}
	return out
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
	sum := RegretSummary{
		TotalEvictions: len(t.evictions), HarmlessRetrievalCount: t.harmless,
		VerifiedMissingContextCount: t.missingCtx, AdmissionMissCount: t.admissionMiss,
		TotalRestoreTokens: t.restoreTokens, MaxRestoreLatency: t.maxLatency,
	}
	allRC := make([]int64, 0, len(t.restoreCounts))
	for _, cnt := range t.restoreCounts {
		allRC = append(allRC, int64(cnt))
	}
	for off := 0; off < len(t.evictions); off += 2048 {
		end := min(len(t.evictions), off+2048)
		items := make([]F5EvictionTurnsItem, 0, end-off)
		for _, ev := range t.evictions[off:end] {
			turns := t.accessTurns[versionKey(ev.SourceKey, ev.SourceVersion)]
			if len(turns) > 256 {
				var minTurn uint64
				var found bool
				for _, turn := range turns {
					if turn > ev.EvictedTurn && (taskClosed || turn <= observedEndTurn) {
						if !found || turn < minTurn {
							minTurn = turn
							found = true
						}
					}
				}
				if found {
					turns = []uint64{minTurn}
				} else {
					turns = nil
				}
			}
			items = append(items, F5EvictionTurnsItem{EvictedTurn: ev.EvictedTurn, AccessTurns: turns})
		}
		c, _ := TryF5SummarizeRegretCounts(items, nil, observedEndTurn, taskClosed)
		sum.ObservableCloseCount += int(c.ObservableCloseCount)
		sum.CensoredCloseCount += int(c.CensoredCloseCount)
		sum.Reuse1Count += int(c.Reuse1Count)
		sum.Reuse4Count += int(c.Reuse4Count)
		sum.Reuse16Count += int(c.Reuse16Count)
		sum.ReuseCloseCount += int(c.ReuseCloseCount)
		sum.Censored1Count += int(c.Censored1Count)
		sum.Censored4Count += int(c.Censored4Count)
		sum.Censored16Count += int(c.Censored16Count)
	}
	for off := 0; off < len(allRC); off += 2048 {
		end := min(len(allRC), off+2048)
		c, _ := TryF5SummarizeRegretCounts(nil, allRC[off:end], observedEndTurn, taskClosed)
		sum.RepeatedChurnCount += int(c.RepeatedChurnCount)
	}
	return sum
}

func versionKey(sourceKey string, version uint64) string {
	return fmt.Sprintf("%s#%d", sourceKey, version)
}
