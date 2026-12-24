package swarm

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/costprof"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
	"github.com/WillBeebe/nectere/v2/internal/swarm/resources"
)

func f5ClampUTF8(s string, maxBytes int) string {
	s = strings.TrimSpace(s)
	if maxBytes <= 0 || len(s) == 0 {
		return ""
	}
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "")
	}
	if len(s) <= maxBytes {
		return s
	}
	end := 0
	for idx := range s {
		if idx > maxBytes {
			break
		}
		end = idx
	}
	return s[:end]
}

func f5FiniteOrZero(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return v
}

func f5LowUTF8(s string, maxBytes int) string {
	return f5ClampUTF8(strings.ToLower(strings.TrimSpace(s)), maxBytes)
}

func f5LowSlice(items []string, maxStrBytes int) []string {
	out := make([]string, 0, len(items))
	for _, item := range items {
		out = append(out, f5LowUTF8(item, maxStrBytes))
	}
	return out
}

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
	if v, err := strconv.ParseFloat(raw, 64); raw != "" && err == nil && !math.IsNaN(v) && !math.IsInf(v, 0) {
		return max(0.0, min(100.0, v))
	}
	return defaultPct
}

func LiteQuotaFloorPct() float64                  { return parseEnvPct(EnvLiteQuotaFloorPct, DefaultLiteQuotaFloorPct) }
func SoftQuotaFloorPct() float64                  { return resources.SoftQuotaFloorPct() }
func SoftQuotaFloorPctForFamily(f string) float64 { return resources.SoftQuotaFloorPctForFamily(f) }
func HardQuotaFloorPctForFamily(f string) float64 {
	return placement.HardQuotaFloorPctForFamilyWithLookup(f, os.Getenv)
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
	if bid = strings.TrimSpace(bid); bid == "" {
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
	return trimmed != "" && (hasAntigravityModelMarker(trimmed) || strings.HasPrefix(strings.ToUpper(trimmed), "MODEL_"))
}

func isWTUModelQuery(label, enum, req string) bool {
	prof := currentCompiledProfile()
	entry, eOK := prof.lookupAny(enum, req, label)
	hintBID := strings.TrimSpace(prof.enumBucketHints[strings.ToUpper(strings.TrimSpace(enum))])
	fam := inferModelFamilyWithProfile(label, enum, req, prof)
	agRef := isAntigravityModelRef(enum) || isAntigravityModelRef(label) || isAntigravityModelRef(req)
	any3PWTU := false
	if !eOK && hintBID == "" && placement.Is3PQuotaFamily(fam) && agRef {
		any3PWTU = slices.ContainsFunc(prof.raw.Buckets, func(b modelprofile.BucketSpec) bool {
			return (b.HasFamily(fam) || placement.Is3PQuotaFamily(b.Family)) && isWTUBucketID(prof, b.BucketID)
		}) || slices.ContainsFunc(prof.models, func(s modelprofile.ModelSpec) bool {
			return (strings.EqualFold(strings.TrimSpace(s.Family), fam) || placement.Is3PQuotaFamily(s.Family)) && isWTUBucketID(prof, s.BucketID)
		})
	}
	res, err := costprof.TryAppEvalWtuModelQuery(eOK && entry.bucketID != "", isWTUBucketID(prof, entry.bucketID), hintBID != "", isWTUBucketID(prof, hintBID), placement.Is3PQuotaFamily(fam), agRef, any3PWTU)
	return err == nil && res
}

func verifierRotationThresholdForModel(label, enum, req string) int {
	v, err := costprof.TryAppRotationThreshold(isWTUModelQuery(label, enum, req), int64(wtuVerifierRotationThreshold()), VerifierRotationThreshold)
	if err != nil {
		return VerifierRotationThreshold
	}
	return int(v)
}

func verifierRotationThresholdForMember(mem *MemberRecord) int {
	isWTU := mem != nil && (isWTUMemberModel(mem) || isWTUModelQuery(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested))
	v, err := costprof.TryAppRotationThreshold(isWTU, int64(wtuVerifierRotationThreshold()), VerifierRotationThreshold)
	if err != nil {
		return VerifierRotationThreshold
	}
	return int(v)
}

// IsFlashTrustBucket reports whether bid carries the "flash_trust" bucket role
// in the active ModelProfile.
func IsFlashTrustBucket(bid string) bool {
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
	for _, fn := range []func(lsclient.ModelInfo) (string, bool){ClaudeModelRoleTag, OpenCodeModelRoleTag, CursorModelRoleTag, CodexModelRoleTag} {
		if tag, ok := fn(m); ok {
			return tag
		}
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
	tag, err := costprof.TryAppModelRoleTag(costprof.F5RoleTagIn{
		LowText: f5ClampUTF8(low, 512), EnumStr: f5ClampUTF8(entry.enum, 128), BucketId: f5ClampUTF8(bid, 128),
		Rank: int64(rank), Known: known, IsLite: prof.isLiteModel(m), IsProNext: prof.isProNextBucket(bid),
		IsOrch: prof.isOrchestratorModel(entry.enum), IsFlashNext: prof.isFlashNextBucket(bid),
		IsFlashTrust: prof.isFlashTrustBucket(bid), IsNext: prof.isNextModelBucket(bid),
	}, f5ClampUTF8(CostTierFromRank(rank), 64))
	if err != nil {
		return ""
	}
	return tag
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
func inferFamilyOrRankForRef(s string) (string, int) {
	_, _, fam, rank, _ := resolveModelOrInfer(s)
	if fam == "" || fam == "other" {
		if inf := inferModelFamily(s, s, s); inf != "" && inf != "other" {
			fam = inf
		}
	}
	return fam, rank
}

func CrossFamilyPair(family string) string {
	if opp := placement.CrossFamilyOpposite(family); opp != "" {
		return opp
	}
	fam, _ := inferFamilyOrRankForRef(family)
	return placement.CrossFamilyOpposite(fam)
}

func AreCrossFamily(a, b string) bool {
	norm := func(s string) string {
		if f := placement.NormalizeCrossFamily(s); f != "" {
			return f
		}
		f, _ := inferFamilyOrRankForRef(s)
		return placement.NormalizeCrossFamily(f)
	}
	fa, fb := norm(a), norm(b)
	return fa != "" && fb != "" && fa != fb
}

func SpilloverModel(currentModel, preferredFamily string, qc *FamilyQuotaController) string {
	curFam, curRank := inferFamilyOrRankForRef(currentModel)
	pref := normalizeQuotaFamily(preferredFamily)
	if pref == "" && placement.HasExplicitXAIMarker(preferredFamily) {
		pref = "xai"
	}
	var isFrozen func(string) bool
	if qc != nil {
		isFrozen = qc.IsFrozen
	}
	target := placement.SelectSpilloverFamily(placement.SpilloverFamilyInput{CurrentFamily: curFam, PreferredFamily: pref, IsFrozen: isFrozen})
	if placement.Is3PQuotaFamily(target) {
		tier := CostTierFromRank(curRank)
		if curRank <= 2 {
			tier = CostTierStandard
		}
		return nonEmpty(currentCompiledProfile().threePVerifierAliasForTier(target, tier), nonEmpty(map[int]string{1: "opus-low", 2: "opus-low", 3: "opus-medium", 4: "opus-high"}[curRank], "opus-high"))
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
	next, err := costprof.TryAppLatencyEma(lt.hasSamples[fam], f5FiniteOrZero(lt.familyEMA[fam]), f5FiniteOrZero(ms), f5FiniteOrZero(lt.alpha))
	if err != nil {
		return
	}
	lt.familyEMA[fam], lt.hasSamples[fam] = next, true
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
	if sc, err := costprof.TryAppLatencyScore(f5FiniteOrZero(lt.EMAMs(family)), int64(inFlight), int64(reviewsCompleted)); err == nil {
		return sc
	}
	return lt.EMAMs(family)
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
	if rs := strings.TrimSpace(raw); rs != "" {
		for _, layout := range []string{time.RFC3339Nano, time.RFC3339} {
			if t, err := time.Parse(layout, rs); err == nil {
				return t.UTC()
			}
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

// ResolveVirtualBuckets resolves every model in models (keyed by ModelEnum)
// through the 3-tier hybrid virtual bucket pipeline using active ModelProfile hints.
func ResolveVirtualBuckets(models []lsclient.ModelInfo) map[string]BucketMeta {
	return resolveVirtualBucketsWithProfile(models, currentCompiledProfile())
}

func resolveVirtualBucketsWithProfile(models []lsclient.ModelInfo, prof *compiledProfile) map[string]BucketMeta {
	out := make(map[string]BucketMeta, len(models))
	type itemMeta struct {
		enum, fam  string
		hintFams   []string
		roundedPct float64
		resetUnix  int64
	}
	inItems, metas := make([]costprof.F5VirtualBucketItemIn, 0, len(models)), make([]itemMeta, 0, len(models))
	for _, m := range models {
		enum := strings.TrimSpace(m.ModelEnum)
		if enum == "" {
			continue
		}
		fam, rt, rawBID := prof.autoEnrollModelWithCatalog(m, models).family, parseModelResetTime(m.ResetTime), strings.TrimSpace(m.BucketID)
		hintBID := nonEmpty(rawBID, prof.bucketIDForModelInfo(m))
		hint, hasHint := prof.bucketMetaForID(hintBID)
		rounded := math.Round(m.QuotaPct*100) / 100
		metas = append(metas, itemMeta{enum: enum, fam: fam, hintFams: hint.Families, roundedPct: rounded, resetUnix: rt.Unix()})
		inItems = append(inItems, costprof.F5VirtualBucketItemIn{
			OrigIdx: int64(len(inItems)), LowFam: f5ClampUTF8(fam, 64), EnumStr: f5ClampUTF8(enum, 128), LowBucketId: f5LowUTF8(rawBID, 128),
			BucketId: f5ClampUTF8(rawBID, 128), HintBucketId: f5ClampUTF8(nonEmpty(hint.BucketID, hintBID), 128),
			HintUnit: f5ClampUTF8(hint.Unit, 64), HintWindow: f5ClampUTF8(hint.Window, 64), HintFamily: f5ClampUTF8(hint.Family, 64),
			HintCapacity: f5FiniteOrZero(hint.Capacity), HasHint: hasHint, QuotaUnit: f5ClampUTF8(m.QuotaUnit, 64),
			QuotaWindow: f5ClampUTF8(m.QuotaWindow, 64), QuotaCapacity: float64(m.QuotaCapacity), QuotaKnown: m.QuotaKnown,
			QuotaPct: f5FiniteOrZero(rounded), ResetUnix: rt.Unix(), HasReset: !rt.IsZero(),
		})
	}
	res, err := costprof.TryAppResolveVirtualBuckets(inItems)
	if err != nil {
		return out
	}
	for _, r := range res {
		it, bid, fams := metas[r.OrigIdx], r.BucketId, []string(nil)
		if r.Tier == 2 {
			anch := metas[r.AnchorIdx]
			bid = fmt.Sprintf("cluster:%s:%d:%.2f", anch.fam, anch.resetUnix, anch.roundedPct)
		} else if bid == "" {
			bid = fmt.Sprintf("unmapped:%s:%s", it.fam, it.enum)
		} else {
			fams = it.hintFams
		}
		out[it.enum] = BucketMeta{BucketID: bid, Family: r.Family, Families: fams, Unit: r.Unit, Window: r.Window, Capacity: r.Capacity, IsStaticHint: r.IsStaticHint}
	}
	return out
}

type quotaTelemetryHost struct {
	telemetry   *quotaTelemetryTracker
	telemetryMu sync.Mutex
}

func (h *quotaTelemetryHost) ensureTelemetry() *quotaTelemetryTracker {
	if h == nil {
		return nil
	}
	h.telemetryMu.Lock()
	defer h.telemetryMu.Unlock()
	if h.telemetry == nil {
		h.telemetry = newQuotaTelemetryTracker()
	}
	return h.telemetry
}

// SetTelemetryStore attaches or clears the SQLite store used for async telemetry persistence.
func (h *quotaTelemetryHost) SetTelemetryStore(s *decisions.Store) {
	if h != nil {
		h.ensureTelemetry().setStore(s)
	}
}

// FlushTelemetry drains pending async telemetry writes.
func (h *quotaTelemetryHost) FlushTelemetry(ctx context.Context) error {
	if t := h.peekTelemetry(); t != nil {
		return t.flush(ctx)
	}
	return nil
}

// CloseTelemetry stops the async telemetry worker.
func (h *quotaTelemetryHost) CloseTelemetry() {
	if t := h.peekTelemetry(); t != nil {
		t.close()
	}
}

func (h *quotaTelemetryHost) peekTelemetry() *quotaTelemetryTracker {
	if h == nil {
		return nil
	}
	h.telemetryMu.Lock()
	defer h.telemetryMu.Unlock()
	return h.telemetry
}

type FamilyQuotaController struct {
	*resources.FamilyAdmission
	quotaTelemetryHost
}

func NewFamilyQuotaController(maxLocal int) *FamilyQuotaController {
	return &FamilyQuotaController{FamilyAdmission: resources.NewFamilyAdmission(maxLocal)}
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
	quotaTelemetryHost
}

func NewBucketQuotaController(maxLocal int) *BucketQuotaController {
	prof := currentCompiledProfile()
	return &BucketQuotaController{
		BucketAdmission:    resources.NewBucketAdmission(maxLocal, prof.bucketHints, prof.enumBucketHints),
		quotaTelemetryHost: quotaTelemetryHost{telemetry: newQuotaTelemetryTracker()},
	}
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
	return c == nil || c.TryAcquire(id, UsesVerifierReserve(class, role))
}
func (c *BucketQuotaController) IsFamilyFrozenForRole(family, role string) bool {
	return c.IsFamilyUnavailableForQuotaClass(family, "", role)
}
func (c *BucketQuotaController) IsFamilyUnavailableForQuotaClass(family, class, role string) bool {
	return c != nil && c.IsFamilyUnavailable(family, UsesVerifierReserve(class, role))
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
		addBVFam := func(f string) {
			if fl := strings.ToLower(strings.TrimSpace(f)); fl != "" && fl != "other" && !bv.meta.MatchesFamily(fl) {
				bv.meta.Families = append(bv.meta.Families, fl)
			}
		}
		addBVFam(meta.Family)
		if bs, ok := prof.bucketSpec(meta.BucketID); ok {
			for _, sf := range bs.AllFamilies() {
				addBVFam(sf)
			}
		} else if prof.bucketHasRole(prof.bucketIDForModelInfo(m), "3p_reserve") {
			bvHas3PReserve[meta.BucketID] = true
		}
		bvHas3PReserve[meta.BucketID] = bvHas3PReserve[meta.BucketID] || prof.bucketHasRole(meta.BucketID, "3p_reserve")
		if rt := parseModelResetTime(m.ResetTime); !rt.IsZero() {
			if fallbackResets[meta.BucketID].IsZero() || rt.Before(fallbackResets[meta.BucketID]) {
				fallbackResets[meta.BucketID] = rt
			}
			if !m.Disabled && (bv.resetAt.IsZero() || rt.Before(bv.resetAt)) {
				bv.resetAt = rt
			}
		}
		if !m.Disabled {
			bv.anyEnabled = true
			if m.QuotaKnown && (!bv.quotaKnown || m.QuotaPct < bv.quotaPct) {
				bv.quotaKnown, bv.quotaPct = true, m.QuotaPct
			}
		}
	}

	liveEnabledBuckets, liveEnabledByFamily := 0, make(map[string]int)
	for _, bv := range res.byBucket {
		if !bv.anyEnabled {
			continue
		}
		liveEnabledBuckets++
		for _, fam := range bv.meta.AllFamilies() {
			if fam != "" && !strings.EqualFold(fam, "auto") {
				liveEnabledByFamily[fam]++
			}
		}
	}
	reservePct, verifier3PFloor := VerifierReservePct(), Verifier3PFloorPct()
	soleClaudeCatalog := IsClaudeModelCatalog(models, p) && liveEnabledBuckets == 1 && liveEnabledByFamily["anthropic"] == 1
	profHasAny3PReserve := slices.ContainsFunc(slices.Collect(maps.Values(prof.bucketSpecByLow)), func(b modelprofile.BucketSpec) bool { return b.HasRole("3p_reserve") })
	multiPool := liveEnabledBuckets > 1 && len(liveEnabledByFamily) > 1
	for bid, bv := range res.byBucket {
		bv.resetAt = cmp.Or(bv.resetAt, fallbackResets[bid])
		rawObs := rawBucketTelemetryObs{resetAt: bv.resetAt, quotaPct: bv.quotaPct, quotaKnown: bv.quotaKnown}
		if bv.anyEnabled && !bv.resetAt.IsZero() && !now.Before(bv.resetAt) {
			rawObs.expired, bv.expired, bv.resetAt, bv.quotaKnown = true, true, time.Time{}, false
		}
		res.rawObs[bid] = rawObs
		hardFloor := HardQuotaFloorPctForFamily(bv.meta.Family)
		if bv.meta.Has3PFamily() {
			hardFloor = HardQuotaFloorPctForFamily("anthropic")
		}
		_, bidInProfile := prof.bucketSpec(bid)
		if ev, err := costprof.TryAppEvalBucketAggregate(costprof.F5BucketEvalIn{
			LowFam: f5ClampUTF8(bv.meta.Family, 64), Has3pFam: bv.meta.Has3PFamily(),
			IsSingle3pResFam: isSingleBucketReserveFamily(bv.meta.Family), MatchesAnthropic: bv.meta.MatchesFamily("anthropic"),
			MatchesOpenai: bv.meta.MatchesFamily("openai"), AnyEnabled: bv.anyEnabled, QuotaKnown: bv.quotaKnown,
			QuotaPct: f5FiniteOrZero(bv.quotaPct), Expired: bv.expired, HardFloorPct: f5FiniteOrZero(hardFloor),
			Verifier3pFloorPct: f5FiniteOrZero(verifier3PFloor), ReservePct: f5FiniteOrZero(reservePct),
			Has3pReserveRole: prof.bucketHasRole(bid, "3p_reserve") || bvHas3PReserve[bid], BidInProfile: bidInProfile,
			ProfHasAny3pReserve: profHasAny3PReserve, LiveEnabledInFam: int64(liveEnabledByFamily[bv.meta.Family]),
			HoursToReset: f5FiniteOrZero(bv.resetAt.Sub(now).Hours()), HasReset: !bv.resetAt.IsZero(),
			MultiPool: multiPool, SoleClaude: soleClaudeCatalog, CodexCatalog: codexCatalog,
		}); err == nil {
			bv.disabledAll, bv.freezeFloorPct, bv.frozen = ev.DisabledAll, ev.FreezeFloorPct, ev.Frozen
			bv.verifierReservePct, bv.verifierReserveActive = ev.VerifierReservePct, ev.VerifierReserveActive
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
	now, agg := c.now(), aggregateModelBucketsWithProfile(models, c.now(), currentCompiledProfile(), c.ModelProfile())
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

func staticProfileBucketID(prof *compiledProfile, enum, label string) string {
	if u := strings.ToUpper(strings.TrimSpace(enum)); u != "" {
		if bid := prof.enumBucketHints[u]; bid != "" {
			return bid
		}
	}
	if lbl := strings.TrimSpace(label); lbl != "" {
		if e, ok := prof.lookup(lbl); ok && e.bucketID != "" {
			return e.bucketID
		}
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
	if c != nil {
		if bid := c.LookupBucket(strings.ToUpper(strings.TrimSpace(enum)), strings.ToLower(lbl)); bid != "" {
			return bid
		}
	}
	if bid := staticProfileBucketID(prof, enum, lbl); bid != "" {
		return bid
	}
	return staticOrUnmappedBucketID(prof, enum, lbl, "")
}

func (c *BucketQuotaController) CanonicalBucketForModel(enumOrAlias, label string) string {
	bid := c.BucketForModel(enumOrAlias, label)
	low := strings.ToLower(strings.TrimSpace(bid))
	if !strings.HasPrefix(low, "cluster:") && !strings.HasPrefix(low, "unmapped:") {
		return bid
	}
	prof, enum := currentCompiledProfile(), strings.TrimSpace(enumOrAlias)
	if e, ok := prof.lookup(enum); ok {
		enum = e.enum
	}
	return nonEmpty(staticProfileBucketID(prof, enum, label), bid)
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
	prof, out := eval.prof, make([]EnrichedModelInfo, 0, len(models))
	for _, m := range models {
		enrolled, meta := prof.autoEnrollModelWithCatalog(m, models), eval.bucketMeta[strings.TrimSpace(m.ModelEnum)]
		unit, capacity, bid := meta.Unit, meta.Capacity, nonEmpty(meta.BucketID, strings.TrimSpace(m.BucketID))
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
			resetAt = cmp.Or(resetAt, bv.resetAt)
			if bc == nil {
				frozen, reserveActive = bv.frozen, bv.verifierReserveActive
			}
		}
		resetAt = cmp.Or(resetAt, parseModelResetTime(m.ResetTime))
		p, _ := snap.Lookup(m.ModelEnum, m.Label)
		m.BucketID = bid
		out = append(out, EnrichedModelInfo{
			ModelInfo: m, BucketID: bid, Unit: unit, Capacity: capacity, ResetAt: resetAt, Family: enrolled.family,
			Checkpoint: prof.inferCheckpoint(m.Label, m.ModelEnum, ""), Icon: prof.inferIcon(m.Label, m.ModelEnum, enrolled.icon),
			CostRank: enrolled.rank, RoleTag: modelRoleTagWithProfile(prof, m, models), Frozen: frozen, VerifierReserveActive: reserveActive,
			ServingPool: p.ServingPool, CongestionBucket: p.Bucket, DegradedArmShare: p.DegradedArmShare, CongestionStale: snap.Stale,
		})
	}
	return out
}

func ModelIconAliases() map[string]string { return maps.Clone(currentCompiledProfile().iconAliases) }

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
	if t := c.peekTelemetry(); t != nil {
		fam := nonEmpty(normalizeQuotaFamily(family), strings.ToLower(strings.TrimSpace(family)))
		t.enqueue(telemetryAsyncEvent{kind: telemetryEv429, ev429: &decisions.Quota429Event{Family: fam, BucketPct: -1, CreatedAtNs: c.admission().Now().UTC().UnixNano()}})
	}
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
	bid, fam, pct := strings.TrimSpace(bucketID), strings.ToLower(strings.TrimSpace(family)), -1.0
	if st, ok := c.Status(bid); ok {
		fam = nonEmpty(fam, strings.ToLower(strings.TrimSpace(st.Family)))
		if st.QuotaKnown {
			pct = st.QuotaPct
		}
	}
	c.RecordQuota429Event(decisions.Quota429Event{
		BucketID: bid, Family: fam, BucketPct: pct, SwarmID: strings.TrimSpace(swarmID),
		TaskName: strings.TrimSpace(taskName), MemberName: strings.TrimSpace(memberName),
		ModelID: strings.TrimSpace(modelID), CreatedAtNs: c.now().UTC().UnixNano(),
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
func (c *BucketQuotaController) Is3PExhausted() bool { return c.admission().Is3PExhausted() }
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
func isFlashTrustBucket(bid string) bool          { return currentCompiledProfile().isFlashTrustBucket(bid) }
func (c *BucketQuotaController) HasWaiters() bool { return c.admission().HasWaiters() }
