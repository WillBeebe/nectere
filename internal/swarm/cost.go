package swarm

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
	"github.com/WillBeebe/nectere/v2/internal/swarm/resources"
)

const (
	CostTierTrivial  = placement.CostTierTrivial
	CostTierStandard = placement.CostTierStandard
	CostTierComplex  = placement.CostTierComplex
	CostTierCritical = placement.CostTierCritical

	DefaultLiteQuotaFloorPct              = 0.0
	EnvLiteQuotaFloorPct                  = "NECTERE_LITE_QUOTA_FLOOR_PCT"
	DefaultSoftQuotaFloorPct              = resources.DefaultSoftQuotaFloorPct
	Default3PSoftQuotaFloorPct            = resources.Default3PSoftQuotaFloorPct
	DefaultNon3PSoftQuotaFloorPct         = resources.DefaultNon3PSoftQuotaFloorPct
	EnvSoftQuotaFloorPct                  = resources.EnvSoftQuotaFloorPct
	DefaultWTUOpBFloorPct                 = 0.0
	EnvWTUOpBFloorPct                     = "NECTERE_WTU_OP_B_FLOOR_PCT"
	DefaultHardQuotaFloorPct              = placement.DefaultHardQuotaFloorPct
	Default3PHardQuotaFloorPct            = placement.Default3PHardQuotaFloorPct
	DefaultNon3PHardQuotaFloorPct         = placement.DefaultNon3PHardQuotaFloorPct
	Env3PHardFloorPct                     = placement.Env3PHardFloorPct
	EnvGeminiHardFloorPct                 = placement.EnvGeminiHardFloorPct
	EnvNon3PHardFloorPct                  = placement.EnvNon3PHardFloorPct
	Default3PVerifierFloorPct             = 15.0
	Env3PVerifierFloorPct                 = "NECTERE_3P_VERIFIER_FLOOR_PCT"
	DefaultVerifierReservePct             = 40.0
	DefaultUpWeight3PFloorPct             = 40.0
	EnvVerifierReservePct                 = "NECTERE_VERIFIER_RESERVE_PCT"
	BucketGeminiFlash                     = "google-flash"
	BucketGeminiFlashNext                 = "google-flash"
	DefaultFlashTrustPeerPenalty          = 0.15
	DefaultNextLeadMarginPct              = placement.DefaultNextLeadMarginPct
	EnvNextLeadMarginPct                  = "NECTERE_NEXT_LEAD_MARGIN_PCT"
	DefaultNextToSecondaryPenalty         = placement.DefaultNextToSecondaryPenalty
	DefaultSecondaryToNextBonus           = placement.DefaultSecondaryToNextBonus
	DefaultProToFlashNextPenalty          = placement.DefaultProToFlashNextPenalty
	DefaultFlashNextToProPenalty          = placement.DefaultFlashNextToProPenalty
	DefaultSecondaryScoreFloorPct         = placement.DefaultSecondaryScoreFloorPct
	DefaultWTUSoftOffloadPct              = 0.0
	EnvWTUSoftOffloadPct                  = "NECTERE_WTU_SOFT_OFFLOAD_PCT"
	DefaultCriticalOrchestratorOffloadPct = 0.0
	EnvCriticalOffloadPct                 = "NECTERE_CRITICAL_OFFLOAD_PCT"

	AnnealingModeOff              = placement.AnnealingModeOff
	AnnealingModeBalanced         = placement.AnnealingModeBalanced
	AnnealingModeAggressive       = placement.AnnealingModeAggressive
	DefaultWTUOffloadCtxTokens    = 80000
	AggressiveWTUOffloadCtxTokens = 48000
	DefaultAnnealStepThreshold    = uint32(12)
	ReadOnlyAnnealStepThreshold   = uint32(6)

	MinSwitchCooldown             = placement.MinSwitchCooldown
	MaxHorizontalSwitchesPerLease = placement.MaxHorizontalSwitchesPerLease
	SameFamilyHysteresisDelta     = placement.SameFamilyHysteresisDelta
	CrossFamilyHysteresisDelta    = placement.CrossFamilyHysteresisDelta
	MidLeaseCacheAffinityBonus    = placement.MidLeaseCacheAffinityBonus

	DefaultEstCallsPerTask             = 12.0
	DefaultMinReserveTasks             = 25.0
	DefaultUrgencyCap                  = placement.DefaultUrgencyCap
	DefaultUrgencyHorizonHours         = placement.DefaultUrgencyHorizonHours
	DefaultExpiringUrgencyHours        = placement.DefaultExpiringUrgencyHours
	DefaultExpiringPrimaryProtectHours = placement.DefaultExpiringPrimaryProtectHours

	bucketRecent429Window           = 60 * time.Second
	aimdMinWindow                   = 2
	aimdMaxInitWindow               = 16
	aimdDecreaseCooldown            = 2 * time.Second
	aimdSuccessThreshold            = 4
	VerifierRotationThreshold       = 10
	WTUVerifierRotationThreshold    = 2
	EnvWTUVerifierRotationThreshold = "NECTERE_WTU_VERIFIER_ROTATION_THRESHOLD"
)

// ErrStrictCrossFamilyExhausted is returned when RequireStrictCrossFamily is set
// for a verifier and 3P quota is exhausted (<=2%) or all 3P variants are disabled.
var ErrStrictCrossFamilyExhausted = errors.New("strict cross-family verification required but 3P quota is exhausted or disabled")

// DefaultEscalationLadder defines the default public cost-optimal progression from
// the cheapest fast model up to the flagship tier.
var DefaultEscalationLadder = modelprofile.PublicDefault().EscalationLadder()

var quotaClassDefaultTier = map[string]string{
	QuotaClassTrivial:  CostTierTrivial,
	QuotaClassStandard: CostTierStandard,
	QuotaClassComplex:  CostTierComplex,
	QuotaClassCritical: CostTierCritical,
}

// ActiveEscalationLadder returns the active ModelProfile's escalation ladder.
func ActiveEscalationLadder() []string {
	return modelprofile.Active().EscalationLadder()
}

func isDefaultEscalationLadder(ladder []string) bool {
	if len(ladder) == 0 {
		return true
	}
	return slices.Equal(ladder, ActiveEscalationLadder()) || slices.Equal(ladder, DefaultEscalationLadder)
}

func parseEnvPct(envKey string, defaultPct float64) float64 {
	raw := strings.TrimSpace(os.Getenv(envKey))
	if raw == "" {
		return defaultPct
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return defaultPct
	}
	return max(0.0, min(100.0, v))
}

func LiteQuotaFloorPct() float64 { return parseEnvPct(EnvLiteQuotaFloorPct, DefaultLiteQuotaFloorPct) }
func SoftQuotaFloorPct() float64 { return resources.SoftQuotaFloorPct() }
func SoftQuotaFloorPctForFamily(family string) float64 {
	return resources.SoftQuotaFloorPctForFamily(family)
}
func HardQuotaFloorPctForFamily(family string) float64 {
	return placement.HardQuotaFloorPctForFamilyWithLookup(family, os.Getenv)
}
func WTUOpBFloorPct() float64 { return parseEnvPct(EnvWTUOpBFloorPct, DefaultWTUOpBFloorPct) }
func Verifier3PFloorPct() float64 {
	return max(HardQuotaFloorPctForFamily("anthropic"), parseEnvPct(Env3PVerifierFloorPct, Default3PVerifierFloorPct))
}
func VerifierReservePct() float64 {
	return parseEnvPct(EnvVerifierReservePct, DefaultVerifierReservePct)
}
func WTUSoftOffloadPct() float64 { return parseEnvPct(EnvWTUSoftOffloadPct, DefaultWTUSoftOffloadPct) }
func CriticalOffloadPct() float64 {
	return parseEnvPct(EnvCriticalOffloadPct, DefaultCriticalOrchestratorOffloadPct)
}
func NextLeadMarginPct() float64 { return parseEnvPct(EnvNextLeadMarginPct, DefaultNextLeadMarginPct) }

func wtuVerifierRotationThreshold() int {
	return parseTaperEnvPositiveInt(WTUVerifierRotationThreshold, EnvWTUVerifierRotationThreshold)
}

func isWTUBucketID(prof *compiledProfile, bid string) bool {
	bid = strings.TrimSpace(bid)
	if bid == "" {
		return false
	}
	if strings.Contains(strings.ToLower(bid), "wtu") {
		return true
	}
	if prof == nil {
		prof = currentCompiledProfile()
	}
	return prof.isWTUOffloadBucket(bid) || prof.isBucketWTU(bid)
}

func isAntigravityModelRef(s string) bool {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return false
	}
	return hasAntigravityModelMarker(trimmed) || strings.HasPrefix(strings.ToUpper(trimmed), "MODEL_")
}

func isWTUModelQuery(label, enum, req string) bool {
	prof := currentCompiledProfile()
	if entry, ok := prof.lookupAny(enum, req, label); ok && entry.bucketID != "" {
		return isWTUBucketID(prof, entry.bucketID)
	}
	if bid := strings.TrimSpace(prof.enumBucketHints[strings.ToUpper(strings.TrimSpace(enum))]); bid != "" {
		return isWTUBucketID(prof, bid)
	}
	if fam := inferModelFamilyWithProfile(label, enum, req, prof); placement.Is3PQuotaFamily(fam) &&
		(isAntigravityModelRef(enum) || isAntigravityModelRef(label) || isAntigravityModelRef(req)) {
		for _, b := range prof.raw.Buckets {
			if (b.HasFamily(fam) || placement.Is3PQuotaFamily(b.Family)) && isWTUBucketID(prof, b.BucketID) {
				return true
			}
		}
		for _, s := range prof.models {
			if (strings.EqualFold(strings.TrimSpace(s.Family), fam) || placement.Is3PQuotaFamily(s.Family)) && isWTUBucketID(prof, s.BucketID) {
				return true
			}
		}
	}
	return false
}

func verifierRotationThresholdForModel(label, enum, req string) int {
	if isWTUModelQuery(label, enum, req) {
		return wtuVerifierRotationThreshold()
	}
	return VerifierRotationThreshold
}

func verifierRotationThresholdForMember(mem *MemberRecord) int {
	if mem == nil {
		return VerifierRotationThreshold
	}
	if isWTUMemberModel(mem) || isWTUModelQuery(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested) {
		return wtuVerifierRotationThreshold()
	}
	return VerifierRotationThreshold
}

// IsFlashTrustBucket reports whether bid carries the "flash_trust" bucket role
// in the active ModelProfile.
func IsFlashTrustBucket(bid string) bool {
	return currentCompiledProfile().isFlashTrustBucket(bid)
}

func isFlashTrustBucket(bid string) bool {
	return currentCompiledProfile().isFlashTrustBucket(bid)
}

// Pure tier, alias, annealing, and task-routing policy delegated to placement.

// NormalizeAnnealingMode maps friendly annealing mode tokens to canonical constants.
func NormalizeAnnealingMode(s string) string { return placement.NormalizeAnnealingMode(s) }

// IsLiteCascadeQuery returns true ONLY for logical Flash Lite aliases that
// participate in dynamic highest-thinking/next-gen lite selection and quota spillover.
func IsLiteCascadeQuery(q string) bool { return placement.IsLiteCascadeQuery(q) }

// NormalizeCostTier maps friendly tier aliases to canonical cost tiers.
func NormalizeCostTier(s string) string { return placement.NormalizeCostTier(s) }

func CostTierRank(tier string) int      { return placement.CostTierRank(tier) }
func CostTierWeight(tier string) uint64 { return placement.CostTierWeight(tier) }
func CostTierFromRank(rank int) string  { return placement.CostTierFromRank(rank) }

// ModelForCostTier returns the active ModelProfile's default model alias for tier.
func ModelForCostTier(tier string) string {
	norm := NormalizeCostTier(tier)
	if norm == "" {
		return ""
	}
	if m := modelprofile.Active().ModelForTier(norm); m != "" {
		return m
	}
	return modelprofile.PublicDefault().ModelForTier(norm)
}

// HasMultiFileOwnedScope reports whether ownedPaths spans >=3 distinct paths
// or includes a recursive directory glob ("/**" or "**", including sanitized ".").
func HasMultiFileOwnedScope(ownedPaths []string) bool {
	return placement.HasMultiFileOwnedScope(ownedPaths)
}

// HasConcurrencySignal reports whether task metadata carries concurrency,
// lock-free, race, mutex, atomic, HA, consensus, replication, comlink, or
// federation signals.
func HasConcurrencySignal(taskName, purpose, brief string, extra ...[]string) bool {
	return placement.HasConcurrencySignal(taskName, purpose, brief, extra...)
}

// IsMultiFileConcurrencyTask reports whether a task combines multi-file owned
// scope (>=3 owned paths or '/**' dir glob) with concurrency/HA/consensus/
// replication/comlink/federation signals.
func IsMultiFileConcurrencyTask(taskName, purpose, brief string, ownedPaths, capabilityTags []string) bool {
	return placement.IsMultiFileConcurrencyTask(taskName, purpose, brief, ownedPaths, capabilityTags)
}

// SuggestLiteCostTier returns true when taskName/purpose signal read-only/recon work
// without mutating or complex/critical signals.
func SuggestLiteCostTier(taskName, purpose string) bool {
	return placement.SuggestLiteCostTier(taskName, purpose)
}

// SuggestAutoTaskCostTier infers an automatic cost tier ("trivial", "standard", or "")
// for untagged tasks without overriding complex/critical or concurrency signals.
func SuggestAutoTaskCostTier(taskName, purpose string, readOnly bool) string {
	return placement.SuggestAutoTaskCostTier(taskName, purpose, readOnly)
}

// ModelRoleTag returns a concise cost/role annotation for live model catalog listings.
func ModelRoleTag(m lsclient.ModelInfo) string {
	return modelRoleTagWithProfile(currentCompiledProfile(), m, nil)
}

func modelRoleTagWithProfile(prof *compiledProfile, m lsclient.ModelInfo, catalog []lsclient.ModelInfo) string {
	if tag, ok := ClaudeModelRoleTag(m); ok {
		return tag
	}
	if tag, ok := OpenCodeModelRoleTag(m); ok {
		return tag
	}
	if tag, ok := CursorModelRoleTag(m); ok {
		return tag
	}
	if tag, ok := CodexModelRoleTag(m); ok {
		return tag
	}
	low := modelSearchText(m, false)
	entry, known := prof.lookupModelInfo(m)
	var rank int
	var enrolledBucket string
	if known && entry.rank > 0 {
		rank = entry.rank
	} else {
		enrolled := prof.autoEnrollModelWithCatalog(m, catalog)
		rank, enrolledBucket = enrolled.rank, enrolled.bucketID
		if rank <= 0 {
			rank = prof.inferCostRank(m.Label, m.ModelEnum, "")
		}
	}
	bid := nonEmpty(strings.TrimSpace(m.BucketID), nonEmpty(entry.bucketID, enrolledBucket))
	switch {
	case prof.isLiteModel(m) || rank == 1:
		return "trivial · primary lite"
	case (known && rank == 4 && prof.isProNextBucket(bid) && !prof.isOrchestratorModel(entry.enum)) ||
		containsAny(low, "pro-next", "pro next", "pro-max", "pro max"):
		return "complex/critical · primary pro next"
	case (known && rank == 2 && prof.isFlashNextBucket(bid)) ||
		containsAny(low, "flash-next", "flash next"):
		return "standard · primary flash"
	case known && rank == 4 && prof.isFlashTrustBucket(bid) && !prof.isNextModelBucket(bid):
		return "complex/critical · call-metered flash trust"
	default:
		return CostTierFromRank(rank)
	}
}

func isTopEffortToken(s string) bool {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "xhigh", "max", "highest":
		return true
	}
	return false
}

func modelLadderBaseStem(raw string) string {
	cleaned := strings.NewReplacer("(", " ", ")", " ", "_", " ", "-", " ", ":", " ", "@", " ", "/", " ").Replace(strings.ToLower(strings.TrimSpace(raw)))
	var out []string
	for _, f := range strings.Fields(cleaned) {
		switch f {
		case "low", "medium", "med", "high", "xhigh", "max", "highest", "minimal", "thinking":
		default:
			out = append(out, f)
		}
	}
	return strings.Join(out, " ")
}

func hasTopEffortInCatalog(m lsclient.ModelInfo, catalog []lsclient.ModelInfo) bool {
	if slices.ContainsFunc(m.SupportedReasoningEfforts, isTopEffortToken) {
		return true
	}
	if len(m.SupportedReasoningEfforts) > 0 || len(catalog) == 0 {
		return false
	}
	lblStem, enumStem := modelLadderBaseStem(m.Label), modelLadderBaseStem(m.ModelEnum)
	for _, sib := range catalog {
		same := (lblStem != "" && modelLadderBaseStem(sib.Label) == lblStem) ||
			(enumStem != "" && modelLadderBaseStem(sib.ModelEnum) == enumStem)
		if !same {
			continue
		}
		if slices.ContainsFunc(sib.SupportedReasoningEfforts, isTopEffortToken) {
			return true
		}
		if sibHas := tokenizeModelText(modelSearchText(sib, true)); sibHas["xhigh"] || sibHas["max"] || sibHas["highest"] {
			return true
		}
	}
	return false
}

// ============================================================================
// Cross-Family Pairing, Spillover & LatencyTracker
// ============================================================================

// CrossFamilyPair returns the preferred opposing family for cross-family pairing,
// spillover, and witness selection. Non-Google families ("anthropic", "xai", "openai")
// pair with "google"; "google" pairs with "anthropic".
func CrossFamilyPair(family string) string {
	if opp := placement.CrossFamilyOpposite(family); opp != "" {
		return opp
	}
	_, _, inferred, _, _ := resolveModelOrInfer(family)
	if inferred == "" || inferred == "other" {
		inferred = inferModelFamily(family, family, family)
	}
	return placement.CrossFamilyOpposite(inferred)
}

// AreCrossFamily reports whether two model IDs or family names belong to distinct
// recognized families suitable for independent cross-family pairing.
func AreCrossFamily(a, b string) bool {
	resolveFam := func(s string) string {
		if fam := placement.NormalizeCrossFamily(s); fam != "" {
			return fam
		}
		_, _, fam, _, _ := resolveModelOrInfer(s)
		if fam == "" || fam == "other" {
			fam = inferModelFamily(s, s, s)
		}
		return placement.NormalizeCrossFamily(fam)
	}
	fa, fb := resolveFam(a), resolveFam(b)
	return fa != "" && fb != "" && fa != fb
}

// SpilloverModel selects an equivalent-tier worker model alias in an unfrozen
// alternate family when the current (or preferred) family is frozen.
func SpilloverModel(currentModel, preferredFamily string, qc *FamilyQuotaController) string {
	_, _, curFam, curRank, _ := resolveModelOrInfer(currentModel)
	if curFam == "" || curFam == "other" {
		if inferred := inferModelFamily(currentModel, currentModel, currentModel); inferred != "" && inferred != "other" {
			curFam = inferred
		}
	}
	pref := normalizeQuotaFamily(preferredFamily)
	if pref == "" && placement.HasExplicitXAIMarker(preferredFamily) {
		pref = "xai"
	}
	var isFrozen func(string) bool
	if qc != nil {
		isFrozen = qc.IsFrozen
	}
	target := placement.SelectSpilloverFamily(placement.SpilloverFamilyInput{
		CurrentFamily:   curFam,
		PreferredFamily: pref,
		IsFrozen:        isFrozen,
	})
	if target == "" {
		return ""
	}
	if placement.Is3PQuotaFamily(target) {
		tier := CostTierFromRank(curRank)
		if curRank <= 2 {
			tier = CostTierStandard
		}
		if al := currentCompiledProfile().threePVerifierAliasForTier(target, tier); al != "" {
			return al
		}
		if m := map[int]string{1: "opus-low", 2: "opus-low", 3: "opus-medium", 4: "opus-high"}[curRank]; m != "" {
			return m
		}
		return "opus-high"
	}
	if target != "google" {
		return ""
	}
	return ModelForCostTier(CostTierFromRank(curRank))
}

// LatencyTracker maintains per-family smoothed latency EMAs using alpha=0.25.
type LatencyTracker struct {
	mu         sync.RWMutex
	alpha      float64
	defaultMs  float64
	familyEMA  map[string]float64
	hasSamples map[string]bool
}

func NewLatencyTracker() *LatencyTracker {
	return &LatencyTracker{alpha: 0.25, defaultMs: 1000.0, familyEMA: make(map[string]float64), hasSamples: make(map[string]bool)}
}

func (lt *LatencyTracker) Record(family string, d time.Duration) {
	if lt == nil || d <= 0 {
		return
	}
	fam, ms := nonEmpty(strings.ToLower(strings.TrimSpace(family)), "other"), max(1.0, float64(d)/float64(time.Millisecond))
	lt.mu.Lock()
	defer lt.mu.Unlock()
	if lt.familyEMA == nil {
		lt.familyEMA, lt.hasSamples = make(map[string]float64), make(map[string]bool)
	}
	if !lt.hasSamples[fam] {
		lt.familyEMA[fam], lt.hasSamples[fam] = ms, true
		return
	}
	lt.familyEMA[fam] = lt.alpha*ms + (1.0-lt.alpha)*lt.familyEMA[fam]
}

func (lt *LatencyTracker) EMAMs(family string) float64 {
	if lt == nil {
		return 1000.0
	}
	fam := strings.ToLower(strings.TrimSpace(family))
	lt.mu.RLock()
	defer lt.mu.RUnlock()
	if lt.hasSamples[fam] {
		return lt.familyEMA[fam]
	}
	return lt.defaultMs
}

func (lt *LatencyTracker) EMA(family string) time.Duration {
	return time.Duration(lt.EMAMs(family) * float64(time.Millisecond))
}
func (lt *LatencyTracker) Score(family string, inFlight, reviewsCompleted int) float64 {
	return float64(max(0, inFlight)+1) * lt.EMAMs(family) * min(1.15, 1.0+0.015*float64(max(0, reviewsCompleted)))
}
func (lt *LatencyTracker) PreferTwoToOneAnthropic(numVerifiers int) bool {
	if lt == nil || numVerifiers < 3 {
		return false
	}
	lt.mu.RLock()
	defer lt.mu.RUnlock()
	return placement.PreferTwoToOneAnthropic(numVerifiers, lt.hasSamples["anthropic"], lt.hasSamples["google"], lt.familyEMA["anthropic"], lt.familyEMA["google"])
}
func (lt *LatencyTracker) VerifierFamilyForSlot(verifierSlot, totalVerifiers int) string {
	return placement.VerifierFamilyForSlot(verifierSlot, totalVerifiers, lt.PreferTwoToOneAnthropic(totalVerifiers))
}

// ============================================================================
// 3-Tier Hybrid Virtual Bucket Resolver & Quota Controllers
// ============================================================================

type BucketMeta = resources.BucketMeta
type BucketStatus = resources.BucketStatus

func parseModelResetTime(raw string) time.Time {
	rs := strings.TrimSpace(raw)
	if rs == "" {
		return time.Time{}
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339} {
		if t, err := time.Parse(layout, rs); err == nil {
			return t.UTC()
		}
	}
	return time.Time{}
}

func inferUnitFromBucketID(bid string) string {
	clean := faritext.Substring(strings.ToLower(strings.TrimSpace(bid)))
	res := "calls"
	for _, text := range faritext.Windows(clean, len("wtu")) {
		if out, err := DecideCostBucketUnit(DecideCostBucketUnitInput{Prior: res, BucketId: text}); err == nil {
			res = out
		}
	}
	return res
}

func applyHintDefaults(meta *BucketMeta, hint BucketMeta) {
	if meta.Unit == "" {
		meta.Unit = hint.Unit
	}
	if meta.Capacity <= 0 {
		meta.Capacity = hint.Capacity
	}
	if meta.Window == "" {
		meta.Window = hint.Window
	}
	if meta.Family == "" || meta.Family == "other" {
		meta.Family = hint.Family
	}
}

func overrideMetaFromModel(meta *BucketMeta, m lsclient.ModelInfo, fam string) {
	if fam != "" && fam != "other" {
		meta.Family = fam
	}
	if u := strings.TrimSpace(m.QuotaUnit); u != "" {
		meta.Unit = u
	}
	if w := strings.TrimSpace(m.QuotaWindow); w != "" {
		meta.Window = w
	}
	if m.QuotaCapacity > 0 {
		meta.Capacity = float64(m.QuotaCapacity)
	}
}

func resolveMetaWithHint(m lsclient.ModelInfo, bid, fam string, hint BucketMeta, isHint bool) BucketMeta {
	meta := hint
	meta.BucketID, meta.IsStaticHint = bid, isHint
	if fam != "" && fam != "other" {
		meta.Family = fam
	}
	if meta.Unit == "" {
		meta.Unit = inferUnitFromBucketID(bid)
	}
	overrideMetaFromModel(&meta, m, fam)
	return meta
}

// ResolveVirtualBuckets resolves every model in models (keyed by ModelEnum)
// through the 3-tier hybrid virtual bucket pipeline using active ModelProfile hints.
func ResolveVirtualBuckets(models []lsclient.ModelInfo) map[string]BucketMeta {
	return resolveVirtualBucketsWithProfile(models, currentCompiledProfile())
}

func resolveVirtualBucketsWithProfile(models []lsclient.ModelInfo, prof *compiledProfile) map[string]BucketMeta {
	out := make(map[string]BucketMeta, len(models))
	type tier2Item struct {
		model      lsclient.ModelInfo
		enum, fam  string
		roundedPct float64
		resetAt    time.Time
	}
	var tier2 []tier2Item
	var tier3 []lsclient.ModelInfo

	for _, m := range models {
		enum := strings.TrimSpace(m.ModelEnum)
		if enum == "" {
			continue
		}
		fam := prof.autoEnrollModelWithCatalog(m, models).family
		if bid := strings.TrimSpace(m.BucketID); bid != "" {
			meta := BucketMeta{BucketID: bid, Family: fam, Unit: strings.TrimSpace(m.QuotaUnit), Window: strings.TrimSpace(m.QuotaWindow), Capacity: float64(m.QuotaCapacity)}
			if hint, ok := prof.bucketMetaForID(bid); ok {
				applyHintDefaults(&meta, hint)
			}
			meta.Unit = nonEmpty(meta.Unit, inferUnitFromBucketID(bid))
			out[enum] = meta
			continue
		}
		if rt := parseModelResetTime(m.ResetTime); m.QuotaKnown && m.QuotaPct < 100.0 && !rt.IsZero() {
			tier2 = append(tier2, tier2Item{m, enum, fam, math.Round(m.QuotaPct*100) / 100, rt})
			continue
		}
		tier3 = append(tier3, m)
	}

	slices.SortFunc(tier2, func(a, b tier2Item) int {
		return cmp.Or(cmp.Compare(a.fam, b.fam), cmp.Compare(a.roundedPct, b.roundedPct), a.resetAt.Compare(b.resetAt), cmp.Compare(a.enum, b.enum))
	})
	for i := 0; i < len(tier2); {
		anchor, j := tier2[i], i+1
		for j < len(tier2) && tier2[j].fam == anchor.fam && tier2[j].roundedPct == anchor.roundedPct && tier2[j].resetAt.Sub(anchor.resetAt) <= time.Second {
			j++
		}
		meta := BucketMeta{BucketID: fmt.Sprintf("cluster:%s:%d:%.2f", anchor.fam, anchor.resetAt.Unix(), anchor.roundedPct)}
		var hintUnit, hintWin string
		var hintCap float64
		var hintConflict bool
		for _, item := range tier2[i:j] {
			overrideMetaFromModel(&meta, item.model, "")
			if hbid := prof.bucketIDForModelInfo(item.model); hbid != "" {
				if h, ok := prof.bucketMetaForID(hbid); ok {
					if hintUnit == "" {
						hintUnit, hintCap, hintWin = h.Unit, h.Capacity, h.Window
					} else if hintUnit != h.Unit {
						hintConflict = true
					}
				}
			}
		}
		if !hintConflict && hintUnit != "" {
			applyHintDefaults(&meta, BucketMeta{Unit: hintUnit, Capacity: hintCap, Window: hintWin})
		}
		meta.Unit = nonEmpty(meta.Unit, "calls")
		for _, item := range tier2[i:j] {
			mc := meta
			mc.Family = item.fam
			out[item.enum] = mc
		}
		i = j
	}

	for _, m := range tier3 {
		enum, fam := strings.TrimSpace(m.ModelEnum), prof.autoEnrollModelWithCatalog(m, models).family
		if hbid := prof.bucketIDForModelInfo(m); hbid != "" {
			hint, ok := prof.bucketMetaForID(hbid)
			if !ok {
				hint = BucketMeta{BucketID: hbid, Family: fam, Unit: inferUnitFromBucketID(hbid), IsStaticHint: true}
			}
			out[enum] = resolveMetaWithHint(m, hint.BucketID, fam, hint, true)
			continue
		}
		out[enum] = resolveMetaWithHint(m, fmt.Sprintf("unmapped:%s:%s", fam, enum), fam, BucketMeta{Unit: "calls"}, false)
	}
	return out
}

type FamilyQuotaController struct {
	*resources.FamilyAdmission
	telemetry   *quotaTelemetryTracker
	telemetryMu sync.Mutex
}

func NewFamilyQuotaController(maxLocal int) *FamilyQuotaController {
	return &FamilyQuotaController{FamilyAdmission: resources.NewFamilyAdmission(maxLocal)}
}

func (c *FamilyQuotaController) ensureTelemetry() *quotaTelemetryTracker {
	if c == nil {
		return nil
	}
	c.telemetryMu.Lock()
	defer c.telemetryMu.Unlock()
	if c.telemetry == nil {
		c.telemetry = newQuotaTelemetryTracker()
	}
	return c.telemetry
}

// SetTelemetryStore attaches or clears the SQLite store used for async family
// 429 telemetry persistence on FamilyQuotaController.
func (c *FamilyQuotaController) SetTelemetryStore(s *decisions.Store) {
	if c == nil {
		return
	}
	c.ensureTelemetry().setStore(s)
}

// FlushTelemetry drains pending async telemetry writes on FamilyQuotaController.
func (c *FamilyQuotaController) FlushTelemetry(ctx context.Context) error {
	if c == nil {
		return nil
	}
	c.telemetryMu.Lock()
	t := c.telemetry
	c.telemetryMu.Unlock()
	if t == nil {
		return nil
	}
	return t.flush(ctx)
}

// CloseTelemetry stops the async telemetry worker on FamilyQuotaController.
func (c *FamilyQuotaController) CloseTelemetry() {
	if c == nil {
		return
	}
	c.telemetryMu.Lock()
	t := c.telemetry
	c.telemetryMu.Unlock()
	if t == nil {
		return
	}
	t.close()
}
func (c *FamilyQuotaController) admission() *resources.FamilyAdmission {
	if c == nil {
		return nil
	}
	return c.FamilyAdmission
}
func (c *FamilyQuotaController) BeginObservation() uint64 { return c.admission().BeginObservation() }
func (c *FamilyQuotaController) UpdateFromModels(models []lsclient.ModelInfo) {
	c.UpdateFromModelsSeq(0, models)
}
func (c *FamilyQuotaController) UpdateFromModelsSeq(seq uint64, models []lsclient.ModelInfo) bool {
	if c == nil || len(models) == 0 {
		return false
	}
	facts := make([]resources.FamilyObservation, len(models))
	for i, m := range models {
		facts[i] = resources.FamilyObservation{Family: inferModelFamily(m.Label, m.ModelEnum, ""), Disabled: m.Disabled, QuotaKnown: m.QuotaKnown, QuotaPct: m.QuotaPct, ResetAt: parseModelResetTime(m.ResetTime)}
	}
	return c.admission().UpdateObservationsSeq(seq, facts, c.admission().Now())
}

type BucketQuotaController struct {
	*resources.BucketAdmission
	telemetry   *quotaTelemetryTracker
	telemetryMu sync.Mutex
}

func NewBucketQuotaController(maxLocal int) *BucketQuotaController {
	prof := currentCompiledProfile()
	return &BucketQuotaController{
		BucketAdmission: resources.NewBucketAdmission(maxLocal, prof.bucketHints, prof.enumBucketHints),
		telemetry:       newQuotaTelemetryTracker(),
	}
}

func (c *BucketQuotaController) ensureTelemetry() *quotaTelemetryTracker {
	if c == nil {
		return nil
	}
	c.telemetryMu.Lock()
	defer c.telemetryMu.Unlock()
	if c.telemetry == nil {
		c.telemetry = newQuotaTelemetryTracker()
	}
	return c.telemetry
}
func (c *BucketQuotaController) admission() *resources.BucketAdmission {
	if c == nil {
		return nil
	}
	return c.BucketAdmission
}
func (c *BucketQuotaController) now() time.Time {
	if c == nil {
		return time.Now()
	}
	return c.Now()
}
func (c *BucketQuotaController) BeginObservation() uint64 { return c.admission().BeginObservation() }
func (c *BucketQuotaController) TryAcquireForRole(id, role string) bool {
	return c.TryAcquireForQuotaClass(id, "", role)
}
func (c *BucketQuotaController) TryAcquireForQuotaClass(id, class, role string) bool {
	if c == nil {
		return true
	}
	return c.TryAcquire(id, UsesVerifierReserve(class, role))
}
func (c *BucketQuotaController) IsFamilyFrozenForRole(family, role string) bool {
	return c.IsFamilyUnavailableForQuotaClass(family, "", role)
}
func (c *BucketQuotaController) IsFamilyUnavailableForQuotaClass(family, class, role string) bool {
	if c == nil {
		return false
	}
	return c.IsFamilyUnavailable(family, UsesVerifierReserve(class, role))
}

func isSingleBucketReserveFamily(family string) bool {
	out, err := DecideCostReserveFamily(DecideCostReserveFamilyInput{
		Family: waveAExactASCII(strings.ToLower(strings.TrimSpace(family))),
	})
	return err == nil && out == "yes"
}

// rawBucketTelemetryObs preserves the pre-expiry raw quota sample for a bucket
// so placement.ClassifyQuotaWindow can distinguish pending/expired snapshots from
// missing anchors without altering BucketAdmission's expired-zeroing contract.
// Pointer-containing fields precede scalar fields for GC efficiency.
type rawBucketTelemetryObs struct {
	resetAt    time.Time
	quotaPct   float64
	quotaKnown bool
	expired    bool
}

type aggregatedBuckets struct {
	metaMap      map[string]BucketMeta
	byBucket     map[string]*cascadeBucketView
	rawObs       map[string]rawBucketTelemetryObs
	modelBuckets map[string]string
	labelBuckets map[string]string
	live3PCount  int
	has3PCatalog bool
}

func aggregateModelBuckets(models []lsclient.ModelInfo, now time.Time, prof *compiledProfile) aggregatedBuckets {
	return aggregateModelBucketsWithProfile(models, now, prof, "")
}

func aggregateModelBucketsWithProfile(models []lsclient.ModelInfo, now time.Time, prof *compiledProfile, profile string) aggregatedBuckets {
	if prof == nil {
		prof = currentCompiledProfile()
	}
	resolved := resolveVirtualBucketsWithProfile(models, prof)
	res := aggregatedBuckets{
		metaMap:      resolved,
		byBucket:     make(map[string]*cascadeBucketView, len(resolved)),
		rawObs:       make(map[string]rawBucketTelemetryObs, len(resolved)),
		modelBuckets: make(map[string]string, len(models)),
		labelBuckets: make(map[string]string, len(models)),
	}
	fallbackResets := make(map[string]time.Time, len(resolved))
	bvHas3PReserve := make(map[string]bool, len(resolved))
	p := strings.TrimSpace(profile)
	codexCatalog := !strings.EqualFold(p, "cursor") && !strings.EqualFold(p, "claude") && !strings.EqualFold(p, "opencode") && isCodexModelCatalogWithProfile(models, prof)

	for _, m := range models {
		enum := strings.TrimSpace(m.ModelEnum)
		meta, ok := resolved[enum]
		if enum == "" || !ok {
			continue
		}
		res.modelBuckets[strings.ToUpper(enum)] = meta.BucketID
		if lbl := strings.ToLower(strings.TrimSpace(m.Label)); lbl != "" {
			res.labelBuckets[lbl] = meta.BucketID
		}
		if placement.Is3PQuotaFamily(meta.Family) && !(codexCatalog && strings.EqualFold(meta.Family, "openai")) {
			res.has3PCatalog = true
			if !m.Disabled {
				res.live3PCount++
			}
		}
		bv := res.byBucket[meta.BucketID]
		if bv == nil {
			bv = &cascadeBucketView{meta: meta}
			res.byBucket[meta.BucketID] = bv
		}
		if mf := strings.ToLower(strings.TrimSpace(meta.Family)); mf != "" && mf != "other" && !bv.meta.MatchesFamily(mf) {
			bv.meta.Families = append(bv.meta.Families, mf)
		}
		if bs, ok := prof.bucketSpec(meta.BucketID); ok {
			for _, sf := range bs.AllFamilies() {
				if sf != "" && !bv.meta.MatchesFamily(sf) {
					bv.meta.Families = append(bv.meta.Families, sf)
				}
			}
		}
		if prof.bucketHasRole(meta.BucketID, "3p_reserve") {
			bvHas3PReserve[meta.BucketID] = true
		} else if _, inProfile := prof.bucketSpec(meta.BucketID); !inProfile {
			if sbid := prof.bucketIDForModelInfo(m); prof.bucketHasRole(sbid, "3p_reserve") {
				bvHas3PReserve[meta.BucketID] = true
			}
		}
		rt := parseModelResetTime(m.ResetTime)
		if !rt.IsZero() && (fallbackResets[meta.BucketID].IsZero() || rt.Before(fallbackResets[meta.BucketID])) {
			fallbackResets[meta.BucketID] = rt
		}
		if m.Disabled {
			continue
		}
		bv.anyEnabled = true
		if m.QuotaKnown && (!bv.quotaKnown || m.QuotaPct < bv.quotaPct) {
			bv.quotaKnown, bv.quotaPct = true, m.QuotaPct
		}
		if !rt.IsZero() && (bv.resetAt.IsZero() || rt.Before(bv.resetAt)) {
			bv.resetAt = rt
		}
	}

	liveEnabledBuckets := 0
	liveEnabledByFamily := make(map[string]int)
	for _, bv := range res.byBucket {
		if !bv.anyEnabled {
			continue
		}
		liveEnabledBuckets++
		for _, fam := range bv.meta.AllFamilies() {
			if fam == "" || strings.EqualFold(fam, "auto") {
				continue
			}
			liveEnabledByFamily[fam]++
		}
	}
	reservePct := VerifierReservePct()
	verifier3PFloor := Verifier3PFloorPct()
	soleClaudeCatalog := IsClaudeModelCatalog(models, p) && liveEnabledBuckets == 1 && liveEnabledByFamily["anthropic"] == 1
	profHasAny3PReserve := false
	for _, b := range prof.bucketSpecByLow {
		if b.HasRole("3p_reserve") {
			profHasAny3PReserve = true
			break
		}
	}
	multiPool := liveEnabledBuckets > 1 && len(liveEnabledByFamily) > 1
	for bid, bv := range res.byBucket {
		bv.disabledAll = !bv.anyEnabled
		if bv.resetAt.IsZero() {
			bv.resetAt = fallbackResets[bid]
		}
		rawObs := rawBucketTelemetryObs{
			resetAt:    bv.resetAt,
			quotaPct:   bv.quotaPct,
			quotaKnown: bv.quotaKnown,
		}
		if !bv.disabledAll && !bv.resetAt.IsZero() && !now.Before(bv.resetAt) {
			rawObs.expired = true
			bv.expired, bv.resetAt, bv.quotaKnown = true, time.Time{}, false
		}
		res.rawObs[bid] = rawObs
		hardFloor := HardQuotaFloorPctForFamily(bv.meta.Family)
		if bv.meta.Has3PFamily() {
			hardFloor = HardQuotaFloorPctForFamily("anthropic")
		}
		freezeFloor := hardFloor
		if bv.meta.Has3PFamily() && multiPool && !soleClaudeCatalog && !codexCatalog {
			freezeFloor = placement.EffectiveExpiringFloorPct(max(freezeFloor, verifier3PFloor), hardFloor, bv.resetAt, now)
		}
		bv.freezeFloorPct = freezeFloor
		bv.frozen = bv.disabledAll || (!bv.expired && bv.quotaKnown && bv.quotaPct <= freezeFloor)
		has3PReserve := prof.bucketHasRole(bid, "3p_reserve") || bvHas3PReserve[bid]
		single3PReserve := bv.meta.Has3PFamily() &&
			isSingleBucketReserveFamily(bv.meta.Family) &&
			liveEnabledByFamily[bv.meta.Family] == 1 &&
			!(codexCatalog && bv.meta.MatchesFamily("openai"))
		_, bidInProfile := prof.bucketSpec(bid)
		noRole3PFallback := bv.meta.Has3PFamily() &&
			(!profHasAny3PReserve || !bidInProfile) &&
			isSingleBucketReserveFamily(bv.meta.Family) &&
			liveEnabledByFamily[bv.meta.Family] == 1
		if (has3PReserve || single3PReserve || noRole3PFallback) &&
			multiPool &&
			bv.anyEnabled &&
			!(soleClaudeCatalog && bv.meta.MatchesFamily("anthropic")) &&
			!(codexCatalog && bv.meta.MatchesFamily("openai")) {
			bv.verifierReservePct = reservePct
			bv.verifierReserveActive = !bv.expired && bv.quotaKnown && bv.quotaPct <= reservePct
		}
	}
	return res
}

func (c *BucketQuotaController) UpdateFromModels(models []lsclient.ModelInfo) {
	c.UpdateFromModelsSeq(0, models)
}

func (c *BucketQuotaController) UpdateFromModelsSeq(seq uint64, models []lsclient.ModelInfo) bool {
	if c == nil || len(models) == 0 {
		return false
	}
	now := c.now()
	agg := aggregateModelBucketsWithProfile(models, now, currentCompiledProfile(), c.ModelProfile())
	facts := resources.BucketObservations{ByBucket: make(map[string]resources.BucketObservation, len(agg.byBucket)), ModelBuckets: agg.modelBuckets, LabelBuckets: agg.labelBuckets}
	for id, b := range agg.byBucket {
		facts.ByBucket[id] = resources.BucketObservation{Meta: b.meta, AnyEnabled: b.anyEnabled, DisabledAll: b.disabledAll, QuotaKnown: b.quotaKnown, Expired: b.expired, Frozen: b.frozen, QuotaPct: b.quotaPct, VerifierReservePct: b.verifierReservePct, ResetAt: b.resetAt}
	}
	updated := c.admission().UpdateObservationsSeq(seq, models, facts, now)
	if updated {
		if t := c.ensureTelemetry(); t != nil {
			t.observe(now, agg)
		}
	}
	return updated
}

func staticOrUnmappedBucketID(prof *compiledProfile, enum, label, fam string) string {
	if prof == nil {
		prof = currentCompiledProfile()
	}
	if bid := prof.bucketIDForModelInfo(lsclient.ModelInfo{ModelEnum: enum, Label: label}); bid != "" {
		return bid
	}
	if key := nonEmpty(enum, label); key != "" {
		if fam == "" {
			fam = prof.autoEnrollModel(lsclient.ModelInfo{ModelEnum: enum, Label: label}).family
		}
		return fmt.Sprintf("unmapped:%s:%s", fam, key)
	}
	return ""
}

func (c *BucketQuotaController) BucketForModel(enumOrAlias, label string) string {
	prof := currentCompiledProfile()
	q, lbl := strings.TrimSpace(enumOrAlias), strings.TrimSpace(label)
	if IsCodexModelID(q) {
		q = stripCodexEffortSuffix(q)
	}
	enum := q
	if e, ok := prof.lookup(q); ok {
		enum = e.enum
	}
	upperEnum, lowLabel := strings.ToUpper(strings.TrimSpace(enum)), strings.ToLower(lbl)
	if c != nil {
		if bid := c.LookupBucket(upperEnum, lowLabel); bid != "" {
			return bid
		}
	}
	if bid, ok := prof.enumBucketHints[upperEnum]; upperEnum != "" && ok && bid != "" {
		return bid
	}
	if e, ok := prof.lookup(lbl); lbl != "" && ok && e.bucketID != "" {
		return e.bucketID
	}
	return staticOrUnmappedBucketID(prof, enum, lbl, "")
}

// CanonicalBucketForModel resolves a cross-host stable bucket identifier suitable for
// remote mesh placement (RemoteHostProfileRequest.ModelBucket). When the local catalog
// fell into Tier-2 virtual clustering ("cluster:<fam>:<resetUnix>:<pct>") or an unmapped
// key, it prefers the canonical static bucket ID from the active ModelProfile (e.g.
// "anthropic-3p", "google-flash") so peers match accurately even when reset timestamps
// or quota percentages differ slightly.
func (c *BucketQuotaController) CanonicalBucketForModel(enumOrAlias, label string) string {
	bid := c.BucketForModel(enumOrAlias, label)
	low := strings.ToLower(strings.TrimSpace(bid))
	if !strings.HasPrefix(low, "cluster:") && !strings.HasPrefix(low, "unmapped:") {
		return bid
	}
	prof := currentCompiledProfile()
	q, lbl := strings.TrimSpace(enumOrAlias), strings.TrimSpace(label)
	enum := q
	if e, ok := prof.lookup(q); ok {
		enum = e.enum
	}
	if hbid, ok := prof.enumBucketHints[strings.ToUpper(strings.TrimSpace(enum))]; hbid != "" && ok {
		return hbid
	}
	if e, ok := prof.lookup(lbl); lbl != "" && ok && e.bucketID != "" {
		return e.bucketID
	}
	return bid
}

// API Enrichment Helper (/api/models)
type EnrichedModelInfo struct {
	lsclient.ModelInfo
	BucketID              string    `json:"bucket_id,omitempty"`
	Unit                  string    `json:"unit,omitempty"`
	Capacity              float64   `json:"capacity,omitempty"`
	ResetAt               time.Time `json:"reset_at,omitempty"`
	Family                string    `json:"family,omitempty"`
	Checkpoint            string    `json:"checkpoint,omitempty"`
	Icon                  string    `json:"icon,omitempty"`
	CostRank              int       `json:"cost_rank,omitempty"`
	RoleTag               string    `json:"role_tag,omitempty"`
	Frozen                bool      `json:"frozen,omitempty"`
	VerifierReserveActive bool      `json:"verifier_reserve_active,omitempty"`
	ServingPool           string    `json:"serving_pool,omitempty"`
	CongestionBucket      string    `json:"congestion_bucket,omitempty"`
	DegradedArmShare      float64   `json:"degraded_arm_share,omitempty"`
	CongestionStale       bool      `json:"congestion_stale,omitempty"`
}

func ModelMetadataForAPI(models []lsclient.ModelInfo, bc *BucketQuotaController, snap CongestionSnapshot) []EnrichedModelInfo {
	if len(models) == 0 {
		return []EnrichedModelInfo{}
	}
	eval := buildCascadeEvalContext(models, bc, snap, time.Time{})
	prof := eval.prof
	out := make([]EnrichedModelInfo, 0, len(models))
	for _, m := range models {
		enrolled, meta := prof.autoEnrollModelWithCatalog(m, models), eval.bucketMeta[strings.TrimSpace(m.ModelEnum)]
		bid, unit, capacity := meta.BucketID, meta.Unit, meta.Capacity
		if bid == "" && bc != nil {
			bid = bc.BucketForModel(m.ModelEnum, m.Label)
		}
		var resetAt time.Time
		var frozen, reserveActive bool
		if st, ok := bc.Status(bid); ok {
			resetAt, frozen, reserveActive, unit = st.ResetAt, st.Frozen, st.VerifierReserveActive, nonEmpty(unit, st.Unit)
			if capacity <= 0 {
				capacity = st.Capacity
			}
		}
		if bv, ok := eval.buckets[bid]; ok {
			if resetAt.IsZero() {
				resetAt = bv.resetAt
			}
			if bc == nil {
				frozen, reserveActive = bv.frozen, bv.verifierReserveActive
			}
		}
		if resetAt.IsZero() {
			resetAt = parseModelResetTime(m.ResetTime)
		}
		p, _ := snap.Lookup(m.ModelEnum, m.Label)
		m.BucketID = bid
		out = append(out, EnrichedModelInfo{
			ModelInfo: m, BucketID: bid, Unit: unit, Capacity: capacity, ResetAt: resetAt,
			Family: enrolled.family, Checkpoint: prof.inferCheckpoint(m.Label, m.ModelEnum, ""),
			Icon:     prof.inferIcon(m.Label, m.ModelEnum, enrolled.icon),
			CostRank: enrolled.rank, RoleTag: modelRoleTagWithProfile(prof, m, models), Frozen: frozen, VerifierReserveActive: reserveActive,
			ServingPool: p.ServingPool, CongestionBucket: p.Bucket, DegradedArmShare: p.DegradedArmShare, CongestionStale: snap.Stale,
		})
	}
	return out
}

// ModelIconAliases returns a copy of the active profile's model-token to
// canonical UI icon-key map (populated by optional overlay profiles).
func ModelIconAliases() map[string]string {
	src := currentCompiledProfile().iconAliases
	if len(src) == 0 {
		return nil
	}
	out := make(map[string]string, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

func normalizeQuotaFamily(family string) string { return resources.NormalizeFamily(family) }
func isTrackedQuotaFamily(family string) bool   { return normalizeQuotaFamily(family) != "" }

// Is3PQuotaFamily reports whether family is treated as a 3P family (Anthropic/OpenAI),
// evaluated from placement's compiled Fari policy (policy_anneal_family.fari).
func Is3PQuotaFamily(family string) bool { return placement.Is3PQuotaFamily(family) }
func (c *FamilyQuotaController) TryAcquire(family string) bool {
	return c.admission().TryAcquire(family)
}
func (c *FamilyQuotaController) Release(family string, was429 bool) {
	c.admission().Release(family, was429)
}
func (c *FamilyQuotaController) Record429(family string) {
	if c == nil {
		return
	}
	c.admission().Record429(family)
	c.telemetryMu.Lock()
	t := c.telemetry
	c.telemetryMu.Unlock()
	if t == nil {
		return
	}
	fam := normalizeQuotaFamily(family)
	if fam == "" {
		fam = strings.ToLower(strings.TrimSpace(family))
	}
	t.enqueue(telemetryAsyncEvent{
		kind: telemetryEv429,
		ev429: &decisions.Quota429Event{
			Family:      fam,
			BucketPct:   -1,
			CreatedAtNs: c.admission().Now().UTC().UnixNano(),
		},
	})
}
func (c *FamilyQuotaController) Window(family string) int    { return c.admission().Window(family) }
func (c *FamilyQuotaController) InFlight(family string) int  { return c.admission().InFlight(family) }
func (c *FamilyQuotaController) IsFrozen(family string) bool { return c.admission().IsFrozen(family) }
func (c *FamilyQuotaController) MarkDeferred(family string)  { c.admission().MarkDeferred(family) }
func (c *FamilyQuotaController) ClearDeferred(family string) { c.admission().ClearDeferred(family) }
func (c *FamilyQuotaController) HasWaiters() bool            { return c.admission().HasWaiters() }
func (c *BucketQuotaController) Status(id string) (BucketStatus, bool) {
	return c.admission().Status(id)
}
func (c *BucketQuotaController) AllStatuses() map[string]BucketStatus {
	return c.admission().AllStatuses()
}
func (c *BucketQuotaController) IsBucketFrozen(id string) bool {
	return c.admission().IsBucketFrozen(id)
}
func (c *BucketQuotaController) IsBucketDegradedQuota(id string) bool {
	return c.admission().IsBucketDegradedQuota(id)
}
func (c *BucketQuotaController) IsVerifierReserveActive(id string) bool {
	return c.admission().IsVerifierReserveActive(id)
}
func (c *BucketQuotaController) ReleaseBucket(id string, was429 bool) {
	c.admission().ReleaseBucket(id, was429)
}
func (c *BucketQuotaController) RecordBucket429(id string) int {
	return c.Record429(id, "", "", "", "", "")
}

// Record429 records an HTTP 429 on bucketID in the AIMD admission controller
// and asynchronously emits an event-level record to jev_quota_429_events.
func (c *BucketQuotaController) Record429(bucketID, family, swarmID, taskName, memberName, modelID string) int {
	if c == nil {
		return 0
	}
	count := c.admission().RecordBucket429(bucketID)
	bid := strings.TrimSpace(bucketID)
	fam := strings.ToLower(strings.TrimSpace(family))
	pct := -1.0
	if st, ok := c.Status(bid); ok {
		if fam == "" {
			fam = strings.ToLower(strings.TrimSpace(st.Family))
		}
		if st.QuotaKnown {
			pct = st.QuotaPct
		}
	}
	c.RecordQuota429Event(decisions.Quota429Event{
		BucketID:    bid,
		Family:      fam,
		BucketPct:   pct,
		SwarmID:     strings.TrimSpace(swarmID),
		TaskName:    strings.TrimSpace(taskName),
		MemberName:  strings.TrimSpace(memberName),
		ModelID:     strings.TrimSpace(modelID),
		CreatedAtNs: c.now().UTC().UnixNano(),
	})
	return count
}
func (c *BucketQuotaController) Recent429Count(id string) int {
	return c.admission().Recent429Count(id)
}
func (c *BucketQuotaController) MarkDeferredBucket(id string)  { c.admission().MarkDeferredBucket(id) }
func (c *BucketQuotaController) ClearDeferredBucket(id string) { c.admission().ClearDeferredBucket(id) }
func (c *BucketQuotaController) IsFamilyExhausted(family string) bool {
	return c.admission().IsFamilyExhausted(family)
}
func (c *BucketQuotaController) Is3PExhausted() bool {
	return c.admission().Is3PExhausted()
}
func (c *BucketQuotaController) Is3PUnavailable(verifier bool) bool {
	return c.admission().Is3PUnavailable(verifier)
}
func (c *BucketQuotaController) ResetAt(id string) time.Time { return c.admission().ResetAt(id) }
func (c *BucketQuotaController) ModelsSnapshot() []lsclient.ModelInfo {
	return c.admission().ModelsSnapshot()
}
func (c *BucketQuotaController) ForgetModelsSnapshotSeq(seq uint64) bool {
	return c.admission().ForgetModelsSnapshotSeq(seq)
}
func (c *BucketQuotaController) AdvertisedBucketQuotas() (map[string]int, map[string]int) {
	return c.admission().AdvertisedBucketQuotas()
}
func (c *BucketQuotaController) HasWaiters() bool { return c.admission().HasWaiters() }
