package swarm

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm/modelprofile"
	"github.com/WillBeebe/nectere/internal/swarm/resources"
)

const (
	CostTierTrivial  = "trivial"
	CostTierStandard = "standard"
	CostTierComplex  = "complex"
	CostTierCritical = "critical"

	DefaultLiteQuotaFloorPct              = 5.0
	EnvLiteQuotaFloorPct                  = "NECTERE_LITE_QUOTA_FLOOR_PCT"
	DefaultSoftQuotaFloorPct              = resources.DefaultSoftQuotaFloorPct
	EnvSoftQuotaFloorPct                  = resources.EnvSoftQuotaFloorPct
	DefaultWTUOpBFloorPct                 = 15.0
	DefaultHardQuotaFloorPct              = 2.0
	DefaultVerifierReservePct             = 40.0
	DefaultUpWeight3PFloorPct             = 40.0
	EnvVerifierReservePct                 = "NECTERE_VERIFIER_RESERVE_PCT"
	BucketGeminiFlash                     = "google-flash"
	BucketGeminiFlashNext                 = "google-flash"
	DefaultFlashTrustPeerPenalty          = 0.15
	DefaultNextLeadMarginPct              = 2.0
	EnvNextLeadMarginPct                  = "NECTERE_NEXT_LEAD_MARGIN_PCT"
	DefaultNextToSecondaryPenalty         = 0.40
	DefaultSecondaryToNextBonus           = 0.40
	DefaultProToFlashNextPenalty          = 0.55
	DefaultFlashNextToProPenalty          = 0.35
	DefaultSecondaryScoreFloorPct         = 2.0
	DefaultWTUSoftOffloadPct              = 10.0
	EnvWTUSoftOffloadPct                  = "NECTERE_WTU_SOFT_OFFLOAD_PCT"
	DefaultCriticalOrchestratorOffloadPct = 3.0
	EnvCriticalOffloadPct                 = "NECTERE_CRITICAL_OFFLOAD_PCT"

	AnnealingModeOff              = "off"
	AnnealingModeBalanced         = "balanced"
	AnnealingModeAggressive       = "aggressive"
	DefaultWTUOffloadCtxTokens    = 80000
	AggressiveWTUOffloadCtxTokens = 48000
	DefaultAnnealStepThreshold    = uint32(12)
	ReadOnlyAnnealStepThreshold   = uint32(6)

	MinSwitchCooldown             = 90 * time.Second
	MaxHorizontalSwitchesPerLease = 2
	SameFamilyHysteresisDelta     = 0.20
	CrossFamilyHysteresisDelta    = 0.35
	MidLeaseCacheAffinityBonus    = 0.25

	DefaultEstCallsPerTask             = 12.0
	DefaultMinReserveTasks             = 25.0
	DefaultUrgencyCap                  = 6.5
	DefaultUrgencyHorizonHours         = 20.0
	DefaultExpiringUrgencyHours        = 6.0
	DefaultExpiringPrimaryProtectHours = 3.0

	bucketRecent429Window     = 60 * time.Second
	aimdMinWindow             = 2
	aimdMaxInitWindow         = 16
	aimdDecreaseCooldown      = 2 * time.Second
	aimdSuccessThreshold      = 4
	aimdLowQuotaPct           = resources.DefaultSoftQuotaFloorPct
	aimdFreezeQuotaPct        = 2.0
	VerifierRotationThreshold = 10
)

// ErrStrictCrossFamilyExhausted is returned when RequireStrictCrossFamily is set
// for a verifier and 3P quota is exhausted (<=2%) or all 3P variants are disabled.
var ErrStrictCrossFamilyExhausted = errors.New("strict cross-family verification required but 3P quota is exhausted or disabled")

// DefaultEscalationLadder defines the default public cost-optimal progression from
// the cheapest fast model up to the flagship tier.
var DefaultEscalationLadder = modelprofile.PublicDefault().EscalationLadder()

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
func VerifierReservePct() float64 {
	return parseEnvPct(EnvVerifierReservePct, DefaultVerifierReservePct)
}
func WTUSoftOffloadPct() float64 { return parseEnvPct(EnvWTUSoftOffloadPct, DefaultWTUSoftOffloadPct) }
func CriticalOffloadPct() float64 {
	return parseEnvPct(EnvCriticalOffloadPct, DefaultCriticalOrchestratorOffloadPct)
}
func NextLeadMarginPct() float64 { return parseEnvPct(EnvNextLeadMarginPct, DefaultNextLeadMarginPct) }

// IsFlashTrustBucket reports whether bid carries the "flash_trust" bucket role
// in the active ModelProfile.
func IsFlashTrustBucket(bid string) bool {
	return currentCompiledProfile().isFlashTrustBucket(bid)
}

func isFlashTrustBucket(bid string) bool {
	return currentCompiledProfile().isFlashTrustBucket(bid)
}

// NormalizeAnnealingMode maps friendly annealing mode tokens to canonical constants.
func NormalizeAnnealingMode(s string) string {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "off", "disabled", "none", "false", "0":
		return AnnealingModeOff
	case "balanced", "default", "normal", "standard":
		return AnnealingModeBalanced
	case "aggressive", "fast":
		return AnnealingModeAggressive
	default:
		return ""
	}
}

// IsLiteCascadeQuery returns true ONLY for logical Flash Lite aliases that
// participate in dynamic highest-thinking/next-gen lite selection and quota spillover.
func IsLiteCascadeQuery(q string) bool {
	return slices.Contains([]string{"flash-lite", "flash-lite-highest", "flash-lite-high", "lite"}, strings.ToLower(strings.TrimSpace(q)))
}

var (
	costTierAliasMap = map[string]string{}
	costTierOrder    = []string{CostTierTrivial, CostTierStandard, CostTierComplex, CostTierCritical}
	costTierMeta     = map[string]struct {
		rank   int
		weight uint64
	}{
		CostTierTrivial:  {1, 1},
		CostTierStandard: {2, 2},
		CostTierComplex:  {3, 4},
		CostTierCritical: {4, 8},
	}
)

func init() {
	for tier, words := range map[string]string{
		CostTierTrivial:  "trivial cheap low lite mechanical t0 tier1 explore exploratory scout summary summarize extract triage fast simple boilerplate lint",
		CostTierStandard: "standard medium normal med t1 tier2",
		CostTierComplex:  "complex high hard t2 tier3",
		CostTierCritical: "critical big pro max top frontier t3 tier4",
	} {
		for _, w := range strings.Fields(words) {
			costTierAliasMap[w] = tier
		}
	}
}

// NormalizeCostTier maps friendly tier aliases to canonical cost tiers.
func NormalizeCostTier(s string) string {
	low := strings.ToLower(strings.TrimSpace(s))
	if low == "" || low == "auto" {
		return ""
	}
	if canon, ok := costTierAliasMap[low]; ok {
		return canon
	}
	return low
}

func CostTierRank(tier string) int { return costTierMeta[NormalizeCostTier(tier)].rank }

func CostTierWeight(tier string) uint64 {
	if m, ok := costTierMeta[NormalizeCostTier(tier)]; ok {
		return m.weight
	}
	return 1
}

func CostTierFromRank(rank int) string {
	return costTierOrder[max(1, min(4, rank))-1]
}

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

// ============================================================================
// Declarative ModelProfile Compilation (driven dynamically by modelprofile.Active)
// ============================================================================

type modelCatalogEntry struct {
	enum       string
	alias      string
	label      string
	family     string
	checkpoint string
	rank       int
	bucketID   string
	wtuWeight  float64
}

type anthVerifierStep struct {
	enum  string
	alias string
	rank  int
	think int
	order int
}

type compiledProfile struct {
	raw                      modelprofile.Profile
	models                   []modelprofile.ModelSpec
	catalogByQuery           map[string]modelCatalogEntry
	entryByUpperEnum         map[string]modelCatalogEntry
	canonicalAliasByEnum     map[string]string
	enumBucketHints          map[string]string
	bucketHints              map[string]BucketMeta
	bucketSpecByLow          map[string]modelprofile.BucketSpec
	checkpointWTUWeight      map[string]float64
	opAMap                   map[string][]cascadeRung
	opBChainMap              map[string][]string
	opCMap                   map[string][]cascadeRung
	opDSubMap                map[string][]string
	outageFBMap              map[string][]string
	liteMatchers             []string
	nextGenLiteMatchers      []string
	nonGoogleMarkers         []string
	nonOpenAIMarkers         []string
	googleByRank             map[int][]string
	anthPrimaryByRank        map[int][]string
	anthPeerByRank           map[int][]string
	anthVerifierLadder       []anthVerifierStep
	primaryAnthCheckpoint    string
	flashTrustRungs          []cascadeRung
	wtuOffloadRungs          []cascadeRung
	r2FlashTrustRungs        []cascadeRung
	r2SecondaryFallbackRungs []cascadeRung
	liteSpilloverCandidates  []modelCatalogEntry
	orchestratorEnums        map[string]bool
	thinkingEffortLadders    map[string][]string
	thinkingCheckpointByEnum map[string]string
	nextModelTierEnums       []string
	defaultLiteModel         modelprofile.ModelSpec
	hasDefaultLiteModel      bool
}

var ambiguousSubTokens = map[string]bool{
	"pro": true, "max": true, "min": true, "low": true, "med": true, "medium": true,
	"high": true, "xhigh": true, "mini": true, "nano": true, "spark": true, "other": true,
}

func specEnum(s modelprofile.ModelSpec) string {
	if c := strings.TrimSpace(s.Code); c != "" {
		return c
	}
	return strings.TrimSpace(s.Alias)
}

func specAlias(s modelprofile.ModelSpec) string {
	if a := strings.TrimSpace(s.Alias); a != "" {
		return a
	}
	return strings.TrimSpace(s.Code)
}

var (
	compiledProfileMu  sync.RWMutex
	compiledProfileCur *compiledProfile
)

func currentCompiledProfile() *compiledProfile {
	p := modelprofile.Active()
	compiledProfileMu.RLock()
	cached := compiledProfileCur
	compiledProfileMu.RUnlock()
	if cached != nil && profilesEqual(cached.raw, p) {
		return cached
	}
	fresh := compileProfile(p)
	compiledProfileMu.Lock()
	compiledProfileCur = fresh
	compiledProfileMu.Unlock()
	return fresh
}

func profilesEqual(a, b modelprofile.Profile) bool {
	if a.Name != b.Name ||
		a.HostBrand != b.HostBrand ||
		a.CongestionROPath != b.CongestionROPath ||
		a.CongestionRWPath != b.CongestionRWPath ||
		a.CongestionAsyncSWR != b.CongestionAsyncSWR ||
		len(a.Models) != len(b.Models) ||
		len(a.Buckets) != len(b.Buckets) ||
		len(a.CascadeProfiles) != len(b.CascadeProfiles) ||
		!slices.Equal(a.DefaultEscalationLadder, b.DefaultEscalationLadder) ||
		!slices.Equal(a.LiteMatchers, b.LiteMatchers) ||
		!slices.Equal(a.NextGenLiteMatchers, b.NextGenLiteMatchers) ||
		!stringMapsEqual(a.TierDefaults, b.TierDefaults) {
		return false
	}
	for i := range a.Models {
		ma, mb := a.Models[i], b.Models[i]
		if ma.Code != mb.Code || ma.Alias != mb.Alias || ma.Label != mb.Label ||
			ma.Family != mb.Family || ma.Checkpoint != mb.Checkpoint ||
			ma.Rank != mb.Rank || ma.BucketID != mb.BucketID || ma.WTUWeight != mb.WTUWeight ||
			!slices.Equal(ma.Aliases, mb.Aliases) ||
			!slices.Equal(ma.OpA, mb.OpA) || !slices.Equal(ma.OpB, mb.OpB) ||
			!slices.Equal(ma.OpC, mb.OpC) || !slices.Equal(ma.OpD, mb.OpD) ||
			!slices.Equal(ma.OutageFallbacks, mb.OutageFallbacks) {
			return false
		}
	}
	for i := range a.Buckets {
		ba, bb := a.Buckets[i], b.Buckets[i]
		if ba.BucketID != bb.BucketID || ba.Family != bb.Family || ba.Unit != bb.Unit ||
			ba.Window != bb.Window || ba.Capacity != bb.Capacity || ba.Role != bb.Role ||
			!slices.Equal(ba.Roles, bb.Roles) {
			return false
		}
	}
	for k, ca := range a.CascadeProfiles {
		cb, ok := b.CascadeProfiles[k]
		if !ok || ca.DefaultPrimary != cb.DefaultPrimary || ca.IsAnthropic != cb.IsAnthropic ||
			ca.ScoreEligible != cb.ScoreEligible ||
			!slices.Equal(ca.OpA, cb.OpA) || !slices.Equal(ca.OpC, cb.OpC) {
			return false
		}
	}
	return true
}

func stringMapsEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if bv, ok := b[k]; !ok || bv != v {
			return false
		}
	}
	return true
}

func compileProfile(p modelprofile.Profile) *compiledProfile {
	cp := &compiledProfile{
		raw:                      p,
		models:                   p.Models,
		catalogByQuery:           make(map[string]modelCatalogEntry, len(p.Models)*4),
		entryByUpperEnum:         make(map[string]modelCatalogEntry, len(p.Models)),
		canonicalAliasByEnum:     make(map[string]string, len(p.Models)),
		enumBucketHints:          make(map[string]string, len(p.Models)),
		bucketHints:              make(map[string]BucketMeta, len(p.Buckets)),
		bucketSpecByLow:          make(map[string]modelprofile.BucketSpec, len(p.Buckets)),
		checkpointWTUWeight:      make(map[string]float64, len(p.Models)),
		opAMap:                   make(map[string][]cascadeRung, len(p.Models)),
		opBChainMap:              make(map[string][]string, len(p.Models)),
		opCMap:                   make(map[string][]cascadeRung, len(p.Models)),
		opDSubMap:                make(map[string][]string, len(p.Models)),
		outageFBMap:              make(map[string][]string, len(p.Models)),
		googleByRank:             make(map[int][]string),
		anthPrimaryByRank:        make(map[int][]string),
		anthPeerByRank:           make(map[int][]string),
		orchestratorEnums:        make(map[string]bool),
		thinkingEffortLadders:    make(map[string][]string),
		thinkingCheckpointByEnum: make(map[string]string),
	}

	for _, b := range p.Buckets {
		bid := strings.TrimSpace(b.BucketID)
		if bid == "" {
			continue
		}
		cp.bucketSpecByLow[strings.ToLower(bid)] = b
		cp.bucketHints[bid] = BucketMeta{
			BucketID:     bid,
			Family:       strings.ToLower(strings.TrimSpace(b.Family)),
			Unit:         strings.TrimSpace(b.Unit),
			Window:       strings.TrimSpace(b.Window),
			Capacity:     b.Capacity,
			IsStaticHint: true,
		}
	}

	for _, lm := range p.LiteMatchers {
		if low := strings.ToLower(strings.TrimSpace(lm)); low != "" {
			cp.liteMatchers = append(cp.liteMatchers, low)
		}
	}
	if len(cp.liteMatchers) == 0 {
		for _, lm := range modelprofile.PublicDefault().LiteMatchers {
			if low := strings.ToLower(strings.TrimSpace(lm)); low != "" {
				cp.liteMatchers = append(cp.liteMatchers, low)
			}
		}
	}
	for _, ng := range p.NextGenLiteMatchers {
		if low := strings.ToLower(strings.TrimSpace(ng)); low != "" {
			cp.nextGenLiteMatchers = append(cp.nextGenLiteMatchers, low)
		}
	}

	nonGoogleSeen := make(map[string]bool)
	addNonGoogle := func(tok string) {
		low := strings.ToLower(strings.TrimSpace(tok))
		if len(low) >= 4 && !ambiguousSubTokens[low] && !nonGoogleSeen[low] {
			nonGoogleSeen[low] = true
			cp.nonGoogleMarkers = append(cp.nonGoogleMarkers, low)
		}
	}
	nonOpenAISeen := make(map[string]bool)
	addNonOpenAI := func(tok string) {
		low := strings.ToLower(strings.TrimSpace(tok))
		if len(low) >= 4 && !ambiguousSubTokens[low] && !nonOpenAISeen[low] {
			nonOpenAISeen[low] = true
			cp.nonOpenAIMarkers = append(cp.nonOpenAIMarkers, low)
		}
	}
	for _, lm := range cp.liteMatchers {
		addNonOpenAI(lm)
	}
	for _, ng := range cp.nextGenLiteMatchers {
		addNonOpenAI(ng)
	}

	// Pass 1: register model specs and primary indices.
	for _, s := range p.Models {
		enum := specEnum(s)
		if enum == "" {
			continue
		}
		alias := specAlias(s)
		fam := strings.ToLower(strings.TrimSpace(s.Family))
		ckpt := strings.ToLower(strings.TrimSpace(s.Checkpoint))
		label := nonEmpty(strings.TrimSpace(s.Label), alias)
		weight := s.WTUWeight
		if weight <= 0 {
			weight = 1.0
		}
		entry := modelCatalogEntry{
			enum:       enum,
			alias:      alias,
			label:      label,
			family:     fam,
			checkpoint: ckpt,
			rank:       s.Rank,
			bucketID:   strings.TrimSpace(s.BucketID),
			wtuWeight:  weight,
		}
		upperEnum := strings.ToUpper(enum)
		cp.entryByUpperEnum[upperEnum] = entry
		cp.canonicalAliasByEnum[upperEnum] = alias
		if entry.bucketID != "" {
			cp.enumBucketHints[upperEnum] = entry.bucketID
		}
		for _, key := range []string{alias, enum, label} {
			if k := strings.ToLower(strings.TrimSpace(key)); k != "" {
				cp.catalogByQuery[k] = entry
			}
		}
		for _, a := range s.Aliases {
			if k := strings.ToLower(strings.TrimSpace(a)); k != "" {
				cp.catalogByQuery[k] = entry
			}
		}
		if ckpt != "" && s.WTUWeight > 0 {
			if _, exists := cp.checkpointWTUWeight[ckpt]; !exists {
				cp.checkpointWTUWeight[ckpt] = s.WTUWeight
			}
		}
		if strings.Contains(strings.ToLower(alias+" "+label+" "+enum), "orchestrator") {
			cp.orchestratorEnums[upperEnum] = true
		}
		if fam == "google" && (s.Rank == 1 || cp.isLiteBucket(entry.bucketID)) && !cp.hasDefaultLiteModel {
			cp.defaultLiteModel = s
			cp.hasDefaultLiteModel = true
		}
		if fam != "" && fam != "google" {
			addNonGoogle(ckpt)
			addNonGoogle(alias)
		}
		if fam != "" && fam != "openai" {
			addNonOpenAI(ckpt)
		}
	}

	// Pass 2: resolve Op A/B/C/D and outage fallback chains.
	for _, s := range p.Models {
		upperEnum := strings.ToUpper(specEnum(s))
		if upperEnum == "" {
			continue
		}
		if len(s.OpA) > 0 {
			cp.opAMap[upperEnum] = cp.makeRungs(s.OpA)
		}
		if len(s.OpB) > 0 {
			cp.opBChainMap[upperEnum] = cp.resolveRefEnums(s.OpB)
		}
		if len(s.OpC) > 0 {
			cp.opCMap[upperEnum] = cp.makeRungs(s.OpC)
		}
		if len(s.OpD) > 0 {
			cp.opDSubMap[upperEnum] = cp.resolveRefEnums(s.OpD)
		}
		if len(s.OutageFallbacks) > 0 {
			cp.outageFBMap[upperEnum] = cp.resolveRefEnums(s.OutageFallbacks)
		}
	}

	// Determine primary Anthropic checkpoint from cascade profiles or model order.
	for _, profName := range []string{"anthropic-verifier", "3p-worker"} {
		if spec, ok := p.CascadeProfiles[profName]; ok && spec.DefaultPrimary != "" {
			if ms, _, found := p.ResolveModelRef(spec.DefaultPrimary); found && ms.Checkpoint != "" {
				cp.primaryAnthCheckpoint = strings.ToLower(strings.TrimSpace(ms.Checkpoint))
				break
			}
		}
	}
	if cp.primaryAnthCheckpoint == "" {
		for _, s := range p.Models {
			if strings.EqualFold(s.Family, "anthropic") && s.Checkpoint != "" {
				cp.primaryAnthCheckpoint = strings.ToLower(strings.TrimSpace(s.Checkpoint))
				break
			}
		}
	}

	// Build rank-indexed Google and Anthropic pools dynamically.
	type rankedGoogle struct {
		enum      string
		alias     string
		bucketID  string
		classPri  int // 0=next non-WTU, 1=secondary call-metered, 2=WTU
		isOrch    int
		think     int
		order     int
		rank      int
		isWTU     bool
		isNext    bool
		isFT      bool
		isProNext bool
		entry     modelCatalogEntry
	}
	var allGoogle []rankedGoogle
	type rankedPeer struct {
		enum   string
		rank   int
		weight float64
		order  int
	}
	var anthPeers []rankedPeer

	for idx, s := range p.Models {
		enum := specEnum(s)
		if enum == "" {
			continue
		}
		upperEnum := strings.ToUpper(enum)
		entry := cp.entryByUpperEnum[upperEnum]
		switch entry.family {
		case "google":
			isWTU := cp.isBucketWTU(entry.bucketID)
			isNext := cp.isNextModelBucket(entry.bucketID)
			isFT := cp.isFlashTrustBucket(entry.bucketID)
			isProNext := cp.isProNextBucket(entry.bucketID)
			classPri := 1
			switch {
			case isNext && !isWTU:
				classPri = 0
			case isWTU:
				classPri = 2
			}
			isOrch := 0
			if cp.orchestratorEnums[upperEnum] {
				isOrch = 1
			}
			allGoogle = append(allGoogle, rankedGoogle{
				enum: enum, alias: entry.alias, bucketID: entry.bucketID,
				classPri: classPri, isOrch: isOrch, think: liteThinkingScore(entry.label),
				order: idx, rank: entry.rank, isWTU: isWTU, isNext: isNext, isFT: isFT,
				isProNext: isProNext, entry: entry,
			})
		case "anthropic":
			isPrimary := (cp.primaryAnthCheckpoint != "" && strings.EqualFold(entry.checkpoint, cp.primaryAnthCheckpoint)) ||
				(cp.primaryAnthCheckpoint == "" && entry.wtuWeight <= 1.0)
			if isPrimary {
				cp.anthPrimaryByRank[entry.rank] = append(cp.anthPrimaryByRank[entry.rank], enum)
				cp.anthVerifierLadder = append(cp.anthVerifierLadder, anthVerifierStep{
					enum: enum, alias: entry.alias, rank: entry.rank,
					think: liteThinkingScore(entry.label), order: idx,
				})
			} else {
				anthPeers = append(anthPeers, rankedPeer{enum: enum, rank: entry.rank, weight: entry.wtuWeight, order: idx})
			}
		}
	}

	// Sort Google pools per rank: Next non-WTU first (non-orch before orch),
	// then call-metered secondary (higher thinking first), then WTU (higher thinking first).
	slices.SortFunc(allGoogle, func(a, b rankedGoogle) int {
		return cmp.Or(
			cmp.Compare(a.rank, b.rank),
			cmp.Compare(a.classPri, b.classPri),
			cmp.Compare(a.isOrch, b.isOrch),
			cmp.Compare(b.think, a.think),
			cmp.Compare(a.order, b.order),
		)
	})
	for _, g := range allGoogle {
		cp.googleByRank[g.rank] = append(cp.googleByRank[g.rank], g.enum)
	}

	// Sort Anthropic verifier ladder ascending by rank -> thinking score -> order.
	slices.SortFunc(cp.anthVerifierLadder, func(a, b anthVerifierStep) int {
		return cmp.Or(cmp.Compare(a.rank, b.rank), cmp.Compare(a.think, b.think), cmp.Compare(a.order, b.order))
	})
	slices.SortFunc(anthPeers, func(a, b rankedPeer) int {
		return cmp.Or(cmp.Compare(a.rank, b.rank), cmp.Compare(a.weight, b.weight), cmp.Compare(a.order, b.order))
	})
	for _, peer := range anthPeers {
		cp.anthPeerByRank[peer.rank] = append(cp.anthPeerByRank[peer.rank], peer.enum)
	}

	// Build call-metered Flash Trust rungs (best highest-rank model per flash_trust bucket, Next first).
	bestByFTBucket := make(map[string]rankedGoogle)
	bestR2ByFTBucket := make(map[string]rankedGoogle)
	bestByOffloadBucket := make(map[string]rankedGoogle)
	for _, g := range allGoogle {
		if g.isWTU || g.rank <= 1 {
			continue
		}
		bLow := strings.ToLower(g.bucketID)
		if g.isFT {
			prev, ok := bestByFTBucket[bLow]
			if !ok || cmp.Or(cmp.Compare(g.rank, prev.rank), cmp.Compare(g.think, prev.think), cmp.Compare(prev.isOrch, g.isOrch)) > 0 {
				bestByFTBucket[bLow] = g
			}
			if g.rank == 2 {
				prev2, ok2 := bestR2ByFTBucket[bLow]
				if !ok2 || cmp.Or(cmp.Compare(g.think, prev2.think), cmp.Compare(prev2.order, g.order)) > 0 {
					bestR2ByFTBucket[bLow] = g
				}
			}
		}
		if g.isFT || g.isNext {
			prev, ok := bestByOffloadBucket[bLow]
			if !ok || cmp.Or(cmp.Compare(prev.isOrch, g.isOrch), cmp.Compare(g.rank, prev.rank), cmp.Compare(g.think, prev.think)) > 0 {
				bestByOffloadBucket[bLow] = g
			}
		}
	}

	var ftReps []rankedGoogle
	for _, g := range bestByFTBucket {
		ftReps = append(ftReps, g)
	}
	slices.SortFunc(ftReps, func(a, b rankedGoogle) int {
		return cmp.Or(boolInt(b.isNext)-boolInt(a.isNext), cmp.Compare(a.order, b.order))
	})
	for _, g := range ftReps {
		cp.flashTrustRungs = append(cp.flashTrustRungs, cascadeRung{enum: g.enum, alias: g.alias})
	}

	var r2Reps []rankedGoogle
	for _, g := range bestR2ByFTBucket {
		r2Reps = append(r2Reps, g)
	}
	slices.SortFunc(r2Reps, func(a, b rankedGoogle) int {
		return cmp.Or(boolInt(b.isNext)-boolInt(a.isNext), cmp.Compare(a.order, b.order))
	})
	for _, g := range r2Reps {
		r := cascadeRung{enum: g.enum, alias: g.alias}
		cp.r2FlashTrustRungs = append(cp.r2FlashTrustRungs, r)
		if !g.isNext {
			cp.r2SecondaryFallbackRungs = append(cp.r2SecondaryFallbackRungs, r)
		}
	}

	var offloadReps []rankedGoogle
	for _, g := range bestByOffloadBucket {
		offloadReps = append(offloadReps, g)
	}
	offloadClass := func(g rankedGoogle) int {
		switch {
		case g.isNext && g.isFT:
			return 0 // flash-next first
		case g.isNext:
			return 1 // pro-next second
		default:
			return 2 // secondary flash-trust third
		}
	}
	slices.SortFunc(offloadReps, func(a, b rankedGoogle) int {
		return cmp.Or(cmp.Compare(offloadClass(a), offloadClass(b)), cmp.Compare(a.order, b.order))
	})
	for _, g := range offloadReps {
		cp.wtuOffloadRungs = append(cp.wtuOffloadRungs, cascadeRung{enum: g.enum, alias: g.alias})
	}

	// Build lite spillover candidates (call-metered R2 next -> R2 secondary -> lite op_c -> call-metered R3).
	seenSpill := make(map[string]bool)
	addSpill := func(enum string) {
		u := strings.ToUpper(strings.TrimSpace(enum))
		if u == "" || seenSpill[u] {
			return
		}
		if e, ok := cp.entryByUpperEnum[u]; ok && e.rank > 1 && !cp.isBucketWTU(e.bucketID) {
			seenSpill[u] = true
			cp.liteSpilloverCandidates = append(cp.liteSpilloverCandidates, e)
		}
	}
	for _, g := range allGoogle {
		if g.rank == 2 && !g.isWTU {
			addSpill(g.enum)
		}
	}
	if cp.hasDefaultLiteModel {
		for _, r := range cp.opCMap[strings.ToUpper(specEnum(cp.defaultLiteModel))] {
			addSpill(r.enum)
		}
	}
	for _, g := range allGoogle {
		if g.rank == 3 && !g.isWTU {
			addSpill(g.enum)
		}
	}

	// Build profile-driven model_tier ladder (non-orchestrator, non-lite Next-role models, highest rank first).
	var nextTierEntries []rankedGoogle
	nextTierSet := make(map[string]bool)
	for _, g := range allGoogle {
		if g.isNext && g.isOrch == 0 && g.rank > 1 && !cp.isLiteBucket(g.bucketID) {
			nextTierEntries = append(nextTierEntries, g)
		}
	}
	slices.SortFunc(nextTierEntries, func(a, b rankedGoogle) int {
		return cmp.Or(
			cmp.Compare(b.rank, a.rank),
			cmp.Compare(b.think, a.think),
			cmp.Compare(a.order, b.order),
		)
	})
	for _, g := range nextTierEntries {
		u := strings.ToUpper(g.enum)
		if !nextTierSet[u] {
			nextTierSet[u] = true
			cp.nextModelTierEnums = append(cp.nextModelTierEnums, g.enum)
		}
	}

	// Build strictly intra-checkpoint thinking_effort ladders (highest -> lowest effort)
	// for all non-next, non-orchestrator, non-lite checkpoints with >= 2 effort variants.
	type effortEntry struct {
		enum   string
		effort int
		rank   int
		order  int
	}
	byCkpt := make(map[string][]effortEntry)
	for idx, s := range p.Models {
		enum := specEnum(s)
		if enum == "" {
			continue
		}
		upper := strings.ToUpper(enum)
		entry := cp.entryByUpperEnum[upper]
		if nextTierSet[upper] || cp.orchestratorEnums[upper] || entry.rank <= 1 || cp.isLiteBucket(entry.bucketID) {
			continue
		}
		ckpt := strings.ToLower(strings.TrimSpace(entry.checkpoint))
		if ckpt == "" {
			continue
		}
		eff := effortLevelScore(s.Alias + " " + s.Label + " " + s.Code)
		if eff == 0 {
			continue
		}
		byCkpt[ckpt] = append(byCkpt[ckpt], effortEntry{enum: enum, effort: eff, rank: entry.rank, order: idx})
	}
	for ckpt, list := range byCkpt {
		if len(list) < 2 {
			continue
		}
		slices.SortFunc(list, func(a, b effortEntry) int {
			return cmp.Or(
				cmp.Compare(b.effort, a.effort),
				cmp.Compare(b.rank, a.rank),
				cmp.Compare(a.order, b.order),
			)
		})
		rungs := make([]string, 0, len(list))
		seenRung := make(map[string]bool, len(list))
		for _, it := range list {
			u := strings.ToUpper(it.enum)
			if seenRung[u] {
				continue
			}
			seenRung[u] = true
			rungs = append(rungs, it.enum)
			cp.thinkingCheckpointByEnum[u] = ckpt
		}
		if len(rungs) >= 2 {
			cp.thinkingEffortLadders[ckpt] = rungs
		} else {
			for _, en := range rungs {
				delete(cp.thinkingCheckpointByEnum, strings.ToUpper(en))
			}
		}
	}

	return cp
}

func effortLevelScore(s string) int {
	has := tokenizeModelText(s)
	switch {
	case has["max"]:
		return 5
	case has["xhigh"]:
		return 4
	case has["high"]:
		return 3
	case has["medium"] || has["med"]:
		return 2
	case has["low"]:
		return 1
	default:
		return 0
	}
}

func (cp *compiledProfile) bucketSpec(bid string) (modelprofile.BucketSpec, bool) {
	b, ok := cp.bucketSpecByLow[strings.ToLower(strings.TrimSpace(bid))]
	return b, ok
}

func (cp *compiledProfile) bucketMetaForID(bid string) (BucketMeta, bool) {
	if b, ok := cp.bucketSpec(bid); ok {
		return BucketMeta{
			BucketID:     b.BucketID,
			Family:       strings.ToLower(strings.TrimSpace(b.Family)),
			Unit:         strings.TrimSpace(b.Unit),
			Window:       strings.TrimSpace(b.Window),
			Capacity:     b.Capacity,
			IsStaticHint: true,
		}, true
	}
	return BucketMeta{}, false
}

func (cp *compiledProfile) isBucketWTU(bid string) bool {
	if b, ok := cp.bucketSpec(bid); ok && b.Unit != "" {
		return strings.EqualFold(b.Unit, "WTU")
	}
	return strings.Contains(strings.ToLower(strings.TrimSpace(bid)), "wtu")
}

func (cp *compiledProfile) isFlashTrustBucket(bid string) bool {
	b, ok := cp.bucketSpec(bid)
	return ok && b.HasRole("flash_trust")
}

func (cp *compiledProfile) isNextModelBucket(bid string) bool {
	b, ok := cp.bucketSpec(bid)
	return ok && b.HasRole("next")
}

func (cp *compiledProfile) isSecondaryGoogleBucket(bid string) bool {
	b, ok := cp.bucketSpec(bid)
	return ok && b.HasRole("secondary")
}

func (cp *compiledProfile) isWTUOffloadBucket(bid string) bool {
	b, ok := cp.bucketSpec(bid)
	return ok && b.HasRole("wtu_offload")
}

func (cp *compiledProfile) isLiteBucket(bid string) bool {
	b, ok := cp.bucketSpec(bid)
	return ok && b.HasRole("lite")
}

func (cp *compiledProfile) isProNextBucket(bid string) bool {
	b, ok := cp.bucketSpec(bid)
	return ok && b.HasRole("next") && !b.HasRole("flash_trust")
}

func (cp *compiledProfile) isFlashNextBucket(bid string) bool {
	b, ok := cp.bucketSpec(bid)
	return ok && b.HasRole("next") && b.HasRole("flash_trust")
}

func (cp *compiledProfile) isOrchestratorModel(enum string) bool {
	return cp.orchestratorEnums[strings.ToUpper(strings.TrimSpace(enum))]
}

func (cp *compiledProfile) findOrchestratorEnum() string {
	for _, s := range cp.models {
		enum := specEnum(s)
		if cp.orchestratorEnums[strings.ToUpper(enum)] {
			return enum
		}
	}
	return ""
}

func (cp *compiledProfile) defaultLiteSpec() (enum, label, alias string) {
	if cp.hasDefaultLiteModel {
		s := cp.defaultLiteModel
		return specEnum(s), nonEmpty(s.Label, "Gemini Flash Lite"), nonEmpty(specAlias(s), "flash-lite")
	}
	return "flash-lite", "Gemini Flash Lite", "flash-lite"
}

func (cp *compiledProfile) modelForTier(tier string) string {
	if m := cp.raw.ModelForTier(tier); m != "" {
		return m
	}
	return modelprofile.PublicDefault().ModelForTier(tier)
}

func (cp *compiledProfile) cascadeProfileSpec(name string) modelprofile.CascadeProfileSpec {
	if spec, ok := cp.raw.CascadeProfiles[name]; ok {
		return spec
	}
	if spec, ok := modelprofile.PublicDefault().CascadeProfiles[name]; ok {
		return spec
	}
	return modelprofile.CascadeProfileSpec{}
}

func (cp *compiledProfile) cascadePrimaryAlias(profileName string) string {
	spec := cp.cascadeProfileSpec(profileName)
	if spec.DefaultPrimary == "" {
		return ""
	}
	if ms, _, ok := cp.raw.ResolveModelRef(spec.DefaultPrimary); ok {
		return specAlias(ms)
	}
	return strings.TrimSpace(spec.DefaultPrimary)
}

func (cp *compiledProfile) resolveRefEnum(ref string) string {
	trimmed := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(ref), "!"))
	if trimmed == "" {
		return ""
	}
	if ms, _, ok := cp.raw.ResolveModelRef(trimmed); ok {
		return specEnum(ms)
	}
	return trimmed
}

func (cp *compiledProfile) resolveRefEnums(refs []string) []string {
	if len(refs) == 0 {
		return nil
	}
	out := make([]string, 0, len(refs))
	for _, r := range refs {
		if en := cp.resolveRefEnum(r); en != "" {
			out = append(out, en)
		}
	}
	return out
}

func (cp *compiledProfile) makeRungs(refs []string) []cascadeRung {
	if len(refs) == 0 {
		return nil
	}
	out := make([]cascadeRung, 0, len(refs))
	for _, ref := range refs {
		trimmed := strings.TrimSpace(ref)
		if trimmed == "" {
			continue
		}
		ms, ov, ok := cp.raw.ResolveModelRef(trimmed)
		if ok {
			en := specEnum(ms)
			out = append(out, cascadeRung{enum: en, alias: specAlias(ms), overflowOnly: ov})
			continue
		}
		rawEn := strings.TrimSpace(strings.TrimPrefix(trimmed, "!"))
		if rawEn != "" {
			out = append(out, cascadeRung{enum: rawEn, alias: cp.canonicalAliasForEnum(rawEn), overflowOnly: strings.HasPrefix(trimmed, "!")})
		}
	}
	return out
}

func (cp *compiledProfile) lookup(q string) (modelCatalogEntry, bool) {
	e, ok := cp.catalogByQuery[strings.ToLower(strings.TrimSpace(q))]
	return e, ok
}

func (cp *compiledProfile) lookupAny(queries ...string) (modelCatalogEntry, bool) {
	for _, q := range queries {
		if e, ok := cp.lookup(q); ok {
			return e, true
		}
	}
	return modelCatalogEntry{}, false
}

func (cp *compiledProfile) lookupModelInfo(m lsclient.ModelInfo) (modelCatalogEntry, bool) {
	if e, ok := cp.lookupAny(m.ModelEnum, m.Label); ok {
		return e, true
	}
	for _, h := range m.AliasHints {
		if e, ok := cp.lookup(h); ok {
			return e, true
		}
	}
	return modelCatalogEntry{}, false
}

func (cp *compiledProfile) bucketIDForModelInfo(m lsclient.ModelInfo) string {
	if bid, ok := cp.enumBucketHints[strings.ToUpper(strings.TrimSpace(m.ModelEnum))]; ok && bid != "" {
		return bid
	}
	if e, ok := cp.lookupModelInfo(m); ok && e.bucketID != "" {
		return e.bucketID
	}
	return ""
}

func (cp *compiledProfile) canonicalAliasForEnum(enum string) string {
	if a, ok := cp.canonicalAliasByEnum[strings.ToUpper(strings.TrimSpace(enum))]; ok && a != "" {
		return a
	}
	if e, ok := cp.lookup(enum); ok && e.alias != "" {
		return e.alias
	}
	return strings.TrimSpace(enum)
}

func (cp *compiledProfile) canonicalAliasForModel(m lsclient.ModelInfo) string {
	if a, ok := cp.canonicalAliasByEnum[strings.ToUpper(strings.TrimSpace(m.ModelEnum))]; ok && a != "" {
		return a
	}
	if e, ok := cp.lookupModelInfo(m); ok && e.alias != "" {
		return e.alias
	}
	return strings.TrimSpace(m.ModelEnum)
}

// hasExplicitXAIMarker reports whether normalized model text explicitly references xAI or Grok.
// Note: "vertexai" ends in "xai", so "xai" is matched only on tokenized boundaries while "grok" matches substrings.
func hasExplicitXAIMarker(joined string) bool {
	low := strings.ToLower(strings.TrimSpace(joined))
	if low == "" {
		return false
	}
	if strings.Contains(low, "grok") {
		return true
	}
	return tokenizeModelText(low)["xai"]
}

func (cp *compiledProfile) hasExplicitNonGoogleMarker(joined string) bool {
	if containsAny(joined, "anthropic", "claude", "opus", "sonnet", "haiku", "openai", "gpt", "codex", "o1-", "o3-", "o4-") || hasExplicitXAIMarker(joined) {
		return true
	}
	return len(cp.nonGoogleMarkers) > 0 && containsAny(joined, cp.nonGoogleMarkers...)
}

func (cp *compiledProfile) hasNonOpenAIMarker(low string) bool {
	if hasExplicitXAIMarker(low) {
		return true
	}
	if e, ok := cp.lookup(low); ok && e.family != "" && e.family != "openai" {
		return true
	}
	return len(cp.nonOpenAIMarkers) > 0 && containsAny(low, cp.nonOpenAIMarkers...)
}

func (cp *compiledProfile) inferFamily(label, enum, requested string) string {
	if e, ok := cp.lookupAny(enum, requested, label); ok && e.family != "" {
		return e.family
	}
	joined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	if joined == "" {
		return ""
	}
	if !cp.hasExplicitNonGoogleMarker(joined) && (containsAny(joined, cp.liteMatchers...) || containsAny(joined, cp.nextGenLiteMatchers...)) {
		return "google"
	}
	if hasExplicitXAIMarker(joined) {
		return "xai"
	}
	bestLen, bestFam := 0, ""
	for _, s := range cp.models {
		fam := strings.ToLower(strings.TrimSpace(s.Family))
		if fam == "" {
			continue
		}
		for _, tok := range []string{s.Code, s.Alias, s.Checkpoint} {
			low := strings.ToLower(strings.TrimSpace(tok))
			if len(low) >= 4 && !ambiguousSubTokens[low] && strings.Contains(joined, low) && len(low) > bestLen {
				bestLen, bestFam = len(low), fam
			}
		}
	}
	return bestFam
}

func (cp *compiledProfile) isNextGenLiteModel(m lsclient.ModelInfo) bool {
	joined := modelSearchText(m, true)
	return joined != "" && !cp.hasExplicitNonGoogleMarker(joined) &&
		len(cp.nextGenLiteMatchers) > 0 && containsAny(joined, cp.nextGenLiteMatchers...)
}

func (cp *compiledProfile) isLiteModel(m lsclient.ModelInfo) bool {
	if cp.isNextGenLiteModel(m) {
		return true
	}
	joined := modelSearchText(m, false)
	if cp.hasExplicitNonGoogleMarker(joined) {
		return false
	}
	if len(cp.liteMatchers) > 0 && (containsAny(strings.ToLower(strings.TrimSpace(m.Label)), cp.liteMatchers...) || containsAny(joined, cp.liteMatchers...)) {
		return true
	}
	if e, ok := cp.lookupModelInfo(m); ok && e.family == "google" && (e.rank == 1 || cp.isLiteBucket(e.bucketID)) {
		return true
	}
	return false
}

func (cp *compiledProfile) liteFamilyGen(m lsclient.ModelInfo) int {
	low := modelSearchText(m, true)
	for _, ng := range cp.nextGenLiteMatchers {
		if !containsAny(ng, "flash-lite", "flash lite") && strings.Contains(low, ng) {
			return 1000
		}
	}
	if match := geminiVersionRe.FindStringSubmatch(strings.ToLower(strings.TrimSpace(m.Label))); len(match) >= 2 {
		if major, err := strconv.Atoi(match[1]); err == nil {
			minor := 0
			if len(match) >= 3 && match[2] != "" {
				minor, _ = strconv.Atoi(match[2])
			}
			return major*100 + minor*10
		}
	}
	if len(cp.nextGenLiteMatchers) > 0 && containsAny(low, cp.nextGenLiteMatchers...) {
		return 400
	}
	return 300
}

func (cp *compiledProfile) inferCostRank(label, enum, requested string) int {
	combined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	if combined == "" {
		return 3
	}
	if isLiteralLiteToken(label, enum, requested) {
		return 1
	}
	if rank, ok := InferClaudeModelRank(label, enum, requested); ok {
		return rank
	}
	if rank, ok := InferOpenCodeModelRank(label, enum, requested); ok {
		return rank
	}
	if e, ok := cp.lookupAny(enum, requested, label); ok && e.rank > 0 {
		return e.rank
	}
	if rank, ok := InferCodexModelRank(label, enum, requested); ok {
		return rank
	}
	if rank, ok := InferCursorModelRank(label, enum, requested); ok {
		return rank
	}
	if !cp.hasExplicitNonGoogleMarker(combined) &&
		(containsAny(combined, cp.liteMatchers...) || containsAny(combined, cp.nextGenLiteMatchers...)) {
		return 1
	}
	// Check longer profile aliases/labels/codes embedded in combined text.
	bestLen, bestRank := 0, 0
	for _, s := range cp.models {
		if s.Rank <= 0 || strings.EqualFold(s.Family, "openai") {
			continue
		}
		for _, tok := range []string{s.Code, s.Label, s.Alias} {
			low := strings.ToLower(strings.TrimSpace(tok))
			if len(low) >= 4 && !ambiguousSubTokens[low] && strings.Contains(combined, low) && len(low) > bestLen {
				bestLen, bestRank = len(low), s.Rank
			}
		}
	}
	if bestRank > 0 {
		return bestRank
	}
	for _, r := range publicRankRules {
		if containsAny(combined, r.subs...) {
			return r.rank
		}
	}
	has := tokenizeModelText(combined)
	switch {
	case has["max"] || has["xhigh"]:
		return 4
	case has["low"]:
		return 2
	case has["flash"] && !has["pro"] && !has["high"]:
		return 2
	}
	return 3
}

func (cp *compiledProfile) inferCheckpoint(label, enum, requested string) string {
	joined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	if joined == "" {
		return "other"
	}
	if isLiteralLiteToken(label, enum, requested) {
		return "flash-lite"
	}
	if ckpt := InferClaudeCheckpoint(label, enum, requested); ckpt != "" {
		return ckpt
	}
	if ckpt := InferOpenCodeCheckpoint(label, enum, requested); ckpt != "" {
		return ckpt
	}
	if e, ok := cp.lookupAny(enum, requested, label); ok && e.checkpoint != "" {
		return e.checkpoint
	}
	if ckpt := InferCodexCheckpoint(label, enum, requested); ckpt != "" {
		return ckpt
	}
	if ckpt := InferCursorCheckpoint(label, enum, requested); ckpt != "" {
		return ckpt
	}
	if !cp.hasExplicitNonGoogleMarker(joined) &&
		(containsAny(joined, cp.liteMatchers...) || containsAny(joined, cp.nextGenLiteMatchers...)) {
		return "flash-lite"
	}
	bestLen, bestCP := 0, ""
	for _, s := range cp.models {
		ckpt := strings.ToLower(strings.TrimSpace(s.Checkpoint))
		if ckpt == "" || strings.EqualFold(s.Family, "openai") {
			continue
		}
		for _, tok := range []string{s.Code, s.Label, s.Alias, ckpt} {
			low := strings.ToLower(strings.TrimSpace(tok))
			if len(low) >= 4 && !ambiguousSubTokens[low] && strings.Contains(joined, low) && len(low) > bestLen {
				bestLen, bestCP = len(low), ckpt
			}
		}
	}
	if bestCP != "" {
		return bestCP
	}
	for _, r := range publicCheckpointRules {
		if containsAny(joined, r.subs...) {
			return r.name
		}
	}
	return "other"
}

func (cp *compiledProfile) modelWTUWeight(label, enum, requested string) float64 {
	if e, ok := cp.lookupAny(enum, requested, label); ok && e.wtuWeight > 0 {
		return e.wtuWeight
	}
	if ckpt := cp.inferCheckpoint(label, enum, requested); ckpt != "" && ckpt != "other" {
		if w, ok := cp.checkpointWTUWeight[ckpt]; ok && w > 0 {
			return w
		}
	}
	return 1.0
}

func wordSet(words string) map[string]bool {
	fields := strings.Fields(words)
	m := make(map[string]bool, len(fields))
	for _, w := range fields {
		m[w] = true
	}
	return m
}

func tokenizeModelText(s string) map[string]bool {
	low := strings.ToLower(strings.TrimSpace(s))
	if low == "" {
		return nil
	}
	tokens := strings.FieldsFunc(low, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
	has := make(map[string]bool, len(tokens))
	for i, tok := range tokens {
		has[tok] = true
		if tok == "x" && i+1 < len(tokens) && tokens[i+1] == "high" {
			has["xhigh"] = true
		}
	}
	return has
}

func containsAny(s string, subs ...string) bool {
	return slices.ContainsFunc(subs, func(sub string) bool { return strings.Contains(s, sub) })
}

func modelSearchText(m lsclient.ModelInfo, includeAliases bool) string {
	base := m.Label + " " + m.ModelEnum
	if includeAliases && len(m.AliasHints) > 0 {
		base += " " + strings.Join(m.AliasHints, " ")
	}
	return strings.ToLower(strings.TrimSpace(base))
}

func isLiteralLiteToken(label, enum, requested string) bool {
	for _, s := range []string{requested, label, enum} {
		if strings.EqualFold(strings.TrimSpace(s), "lite") {
			return true
		}
	}
	return false
}

func resolveModelOrInfer(q string) (enum, label, fam string, rank int, known bool) {
	r := strings.TrimSpace(q)
	if r == "" {
		return "", "", "", 0, false
	}
	if e, l, f, rk, k := CanonicalModelSpec(r); k {
		return e, l, f, rk, true
	}
	return r, r, inferModelFamily(r, r, r), InferModelCostRank(r, r, r), false
}

var publicRankRules = []struct {
	rank int
	subs []string
}{
	{1, []string{"flash-lite", "flash lite", "flash_lite", "4.0-flash-lite", "4-flash-lite", "4.0 flash lite", "4 flash lite"}},
	{4, []string{"pro-max", "pro max", "pro-next", "pro next", "pro-orchestrator", "pro orchestrator", "opus-high", "opus-max", "opus (high)", "opus (max)"}},
	{2, []string{"flash-next", "flash next", "opus-low", "opus (low)"}},
}

// InferModelCostRank maps a member's model enum, label, or alias to a 1..4 cost rank.
// Unspecified models default to rank 3.
func InferModelCostRank(label, enum, requested string) int {
	return currentCompiledProfile().inferCostRank(label, enum, requested)
}

// AutoEnrollModel infers catalog metadata (family and cost rank) for any live model.
func AutoEnrollModel(m lsclient.ModelInfo) modelCatalogEntry {
	return currentCompiledProfile().autoEnrollModel(m)
}

func (cp *compiledProfile) autoEnrollModel(m lsclient.ModelInfo) modelCatalogEntry {
	enum, label := strings.TrimSpace(m.ModelEnum), strings.TrimSpace(m.Label)
	isHostSpecific := isCodexModelIDWithProfile(enum, cp) || isCodexModelIDWithProfile(label, cp) ||
		IsClaudeModelID(enum) || IsClaudeModelID(label) ||
		IsOpenCodeModelID(enum) || IsOpenCodeModelID(label) ||
		IsCursorModelID(enum) || IsCursorModelID(label)
	if !isHostSpecific {
		if e, ok := cp.lookupModelInfo(m); ok {
			return modelCatalogEntry{
				enum:       nonEmpty(enum, e.enum),
				alias:      e.alias,
				label:      nonEmpty(label, e.label),
				family:     e.family,
				checkpoint: e.checkpoint,
				rank:       e.rank,
				bucketID:   e.bucketID,
				wtuWeight:  e.wtuWeight,
			}
		}
	}
	joined := modelSearchText(m, true)
	family := inferModelFamilyWithProfile(label, enum, "", cp)
	if family == "other" && hasExplicitXAIMarker(joined) {
		family = "xai"
	}
	if (IsOpenCodeModelID(enum) || IsOpenCodeModelID(label)) && family == "other" {
		if ocFam := openCodeModelFamily(label, enum, ""); ocFam != "" {
			family = ocFam
		}
	}
	if (IsClaudeModelID(enum) || IsClaudeModelID(label)) && family == "other" {
		family = "anthropic"
	}
	if (isCodexModelIDWithProfile(enum, cp) || isCodexModelIDWithProfile(label, cp) || containsAny(joined, "gpt", "o1-", "o3-", "o4-", "codex", "openai")) && family == "other" {
		family = "openai"
	}
	rank := 3
	if rk, ok := InferOpenCodeModelRank(label, enum, ""); ok {
		rank = rk
	} else if rk, ok := InferClaudeModelRank(label, enum, ""); ok {
		rank = rk
	} else if rk, ok := InferCodexModelRank(label, enum, ""); ok && family == "openai" {
		rank = rk
	} else if rk, ok := InferCursorModelRank(label, enum, ""); ok {
		rank = rk
	} else {
		has := tokenizeModelText(joined)
		switch {
		case cp.isLiteModel(m) || containsAny(joined, "lite"):
			rank = 1
		case has["max"] || has["xhigh"]:
			rank = 4
		case has["low"]:
			rank = 2
		case !has["medium"] && !has["med"] && !has["high"]:
			rank = cp.inferCostRank(label, enum, "")
		}
	}
	return modelCatalogEntry{enum: enum, label: label, family: family, rank: rank}
}

var publicCheckpointRules = []struct {
	name string
	subs []string
}{
	{"flash-lite", []string{"flash-lite", "flash lite"}},
	{"pro", []string{"pro-max", "pro max", "pro-next", "pro next", "pro-high", "pro high", "pro-orchestrator", "pro orchestrator"}},
	{"flash", []string{"flash-next", "flash next", "flash"}},
	{"opus", []string{"opus"}},
	{"sonnet", []string{"sonnet"}},
	{"haiku", []string{"haiku"}},
}

// InferModelCheckpoint returns the canonical underlying model checkpoint name.
func InferModelCheckpoint(label, enum, requested string) string {
	return currentCompiledProfile().inferCheckpoint(label, enum, requested)
}

// ModelWTUWeight returns the per-token WTU burn multiplier declared by the
// active ModelProfile (default 1.0).
func ModelWTUWeight(label, enum, requested string) float64 {
	return currentCompiledProfile().modelWTUWeight(label, enum, requested)
}

// CanonicalModelSpec resolves a known ladder alias, enum, or label offline from
// the active ModelProfile.
func CanonicalModelSpec(query string) (enum, label, family string, rank int, ok bool) {
	if e, found := currentCompiledProfile().lookup(query); found {
		return e.enum, e.label, e.family, e.rank, true
	}
	return "", "", "", 0, false
}

func canonicalAliasForEnum(enum string) string {
	return currentCompiledProfile().canonicalAliasForEnum(enum)
}

// NextEscalationTarget returns the next higher model rung on ladder above the
// member's current model, up to the top rung.
func NextEscalationTarget(currentEnum, currentLabel, currentRequested string, ladder []string) (alias, enum, label, family string, ok bool) {
	idSeed := nonEmpty(currentEnum, nonEmpty(currentLabel, currentRequested))
	if len(ladder) > 0 && slices.Equal(ladder, DefaultCursorEscalationLadder) {
		return nextCursorOfflineLadderTarget(currentEnum, currentLabel, currentRequested, ladder)
	}
	if (IsClaudeModelID(idSeed) && (len(ladder) == 0 || isDefaultEscalationLadder(ladder) || slices.Equal(ladder, DefaultClaudeEscalationLadder) ||
		(slices.ContainsFunc(ladder, IsClaudeModelID) && !slices.ContainsFunc(ladder, hasNonClaudeModelMarker)))) ||
		(len(ladder) > 0 && slices.Equal(ladder, DefaultClaudeEscalationLadder)) {
		return nextClaudeOfflineLadderTarget(currentEnum, currentLabel, currentRequested, ladder)
	}
	if (IsOpenCodeModelID(idSeed) && (len(ladder) == 0 || isDefaultEscalationLadder(ladder) || slices.Equal(ladder, DefaultOpenCodeEscalationLadder) ||
		slices.ContainsFunc(ladder, IsOpenCodeModelID))) ||
		(len(ladder) > 0 && slices.Equal(ladder, DefaultOpenCodeEscalationLadder)) {
		return nextOpenCodeOfflineLadderTarget(currentEnum, currentLabel, currentRequested, ladder)
	}
	if IsCursorModelID(idSeed) && (len(ladder) == 0 || isDefaultEscalationLadder(ladder) || slices.Equal(ladder, DefaultCursorEscalationLadder)) {
		return nextCursorOfflineLadderTarget(currentEnum, currentLabel, currentRequested, ladder)
	}
	if isCodexModelRef(currentEnum, currentLabel, currentRequested) {
		return "", "", "", "", false
	}
	if len(ladder) == 0 {
		ladder = ActiveEscalationLadder()
	}
	curRank, curEnum := InferModelCostRank(currentLabel, currentEnum, currentRequested), strings.TrimSpace(currentEnum)
	for i, rung := range ladder {
		rEnum, rLabel, _, _, known := CanonicalModelSpec(rung)
		if !strings.EqualFold(strings.TrimSpace(rung), strings.TrimSpace(currentRequested)) &&
			!(known && ((curEnum != "" && strings.EqualFold(rEnum, curEnum)) || (currentLabel != "" && strings.EqualFold(rLabel, currentLabel)))) {
			continue
		}
		for _, nr := range ladder[i+1:] {
			nEnum, nLabel, nFam, _, nKnown := resolveModelOrInfer(nr)
			if r := strings.TrimSpace(nr); r != "" && (!nKnown || curEnum == "" || !strings.EqualFold(nEnum, curEnum)) {
				return r, nEnum, nLabel, nFam, true
			}
		}
		return "", "", "", "", false
	}
	for _, nr := range ladder {
		nEnum, nLabel, nFam, nRank, nKnown := resolveModelOrInfer(nr)
		if nKnown && nRank > curRank && !strings.EqualFold(nEnum, curEnum) {
			return strings.TrimSpace(nr), nEnum, nLabel, nFam, true
		}
	}
	return "", "", "", "", false
}

var geminiVersionRe = regexp.MustCompile(`(?i)\bgemini[\s-]+(\d+)(?:\.(\d+))?\b`)

// IsNextGenLiteModel reports whether m represents a next-generation Google lite
// model declared in the active ModelProfile's NextGenLiteMatchers.
func IsNextGenLiteModel(m lsclient.ModelInfo) bool {
	return currentCompiledProfile().isNextGenLiteModel(m)
}

func isLiteModel(m lsclient.ModelInfo) bool {
	return currentCompiledProfile().isLiteModel(m)
}

var liteThinkRanks = []struct {
	tok   string
	score int
}{{"highest", 6}, {"max", 5}, {"xhigh", 4}, {"high", 3}, {"medium", 1}, {"med", 1}, {"low", 0}}

func liteThinkingScore(label string) int {
	has := tokenizeModelText(label)
	for _, r := range liteThinkRanks {
		if has[r.tok] {
			return r.score
		}
	}
	return 2
}

// SelectHighestLiteModel picks the highest-ranked enabled Gemini Flash Lite or
// next-gen lite model with headroom (!QuotaKnown || QuotaPct > floorPct).
func SelectHighestLiteModel(models []lsclient.ModelInfo, floorPct float64) (lsclient.ModelInfo, bool) {
	prof := currentCompiledProfile()
	var best lsclient.ModelInfo
	var bestNG, found bool
	var bestGen, bestThink int
	var bestQ float64
	for _, m := range models {
		if m.Disabled || !prof.isLiteModel(m) || (m.QuotaKnown && m.QuotaPct <= floorPct) {
			continue
		}
		ng, gen, think, q := prof.isNextGenLiteModel(m), prof.liteFamilyGen(m), liteThinkingScore(m.Label), m.QuotaPct
		c := cmp.Or(boolInt(ng)-boolInt(bestNG), cmp.Compare(gen, bestGen), cmp.Compare(think, bestThink), cmp.Compare(q, bestQ))
		if !found || c > 0 {
			best, bestNG, bestGen, bestThink, bestQ, found = m, ng, gen, think, q, true
		}
	}
	return best, found
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// ResolveLiteWithCascade resolves a logical Flash Lite request against the live
// Language Server model catalog, auto-promoting next-gen lite or cascading horizontally.
func ResolveLiteWithCascade(ctx context.Context, ls lsclient.API, requested string) (lsclient.ResolvedModel, string, string, error) {
	prof := currentCompiledProfile()
	liteEnum, liteLabel, liteAlias := prof.defaultLiteSpec()
	if ls == nil {
		return lsclient.ResolvedModel{Enum: liteEnum, Label: liteLabel}, liteAlias, "", nil
	}
	models, err := ls.GetModels(ctx)
	profile := driverModelProfile(ls)
	if err == nil && IsClaudeModelCatalog(models, profile) {
		dec, cErr := resolveClaudeCascade(models, CascadeRequest{Requested: requested, Role: RoleWorker, CostTier: CostTierTrivial, AllowSpillover: true, ModelProfile: profile})
		if cErr != nil {
			return lsclient.ResolvedModel{}, "", "", cErr
		}
		note := ""
		if InferModelCostRank(dec.Resolved.Label, dec.Resolved.Enum, "") > 1 {
			note = fmt.Sprintf("Claude haiku spillover -> %s", dec.Resolved.Enum)
		}
		return dec.Resolved, dec.Resolved.Enum, note, nil
	}
	if err == nil && IsOpenCodeModelCatalog(models, profile) {
		dec, cErr := resolveOpenCodeCascade(models, CascadeRequest{Requested: requested, Role: RoleWorker, CostTier: CostTierTrivial, AllowSpillover: true, ModelProfile: profile})
		if cErr != nil {
			return lsclient.ResolvedModel{}, "", "", cErr
		}
		note := ""
		if InferModelCostRank(dec.Resolved.Label, dec.Resolved.Enum, "") > 1 {
			note = fmt.Sprintf("OpenCode lite spillover -> %s", dec.Resolved.Enum)
		}
		return dec.Resolved, dec.Resolved.Enum, note, nil
	}
	if err == nil && IsCursorModelCatalog(models, profile) {
		if dec, cErr := resolveCursorCascade(models, CascadeRequest{Requested: requested, Role: RoleWorker, CostTier: CostTierTrivial, AllowSpillover: true, ModelProfile: profile}); cErr == nil {
			note := ""
			if inferCursorModelRankForRef(dec.Resolved.Label, dec.Resolved.Enum, "") > 1 {
				note = fmt.Sprintf("Cursor lite spillover -> %s", dec.Resolved.Enum)
			}
			return dec.Resolved, dec.Resolved.Enum, note, nil
		}
	}
	if err == nil && !strings.EqualFold(profile, "cursor") && !strings.EqualFold(profile, "claude") && !strings.EqualFold(profile, "opencode") && IsCodexModelCatalog(models) {
		if dec, cErr := resolveCodexCascade(models, CascadeRequest{Requested: requested, Role: RoleWorker, CostTier: CostTierTrivial, AllowSpillover: true}); cErr == nil {
			note := ""
			if InferModelCostRank(dec.Resolved.Label, dec.Resolved.Enum, "") > 1 {
				note = fmt.Sprintf("Codex mini/nano spillover -> %s", dec.Resolved.Enum)
			}
			return dec.Resolved, dec.Resolved.Enum, note, nil
		}
	}
	var hasLiteCatalog, anyLiteEnabled, anyLiteQuotaKnown bool
	maxLiteQuota := -1.0
	if err == nil {
		for _, m := range models {
			if !prof.isLiteModel(m) {
				continue
			}
			hasLiteCatalog = true
			if !m.Disabled {
				anyLiteEnabled = true
				if m.QuotaKnown && (!anyLiteQuotaKnown || m.QuotaPct > maxLiteQuota) {
					anyLiteQuotaKnown, maxLiteQuota = true, m.QuotaPct
				}
			}
		}
	}
	if err != nil || !hasLiteCatalog {
		res, rErr := ls.ResolveModel(ctx, liteAlias)
		return res, liteAlias, "", rErr
	}
	floorPct := LiteQuotaFloorPct()
	if best, ok := SelectHighestLiteModel(models, floorPct); ok {
		return lsclient.ResolvedModel{Enum: best.ModelEnum, Label: best.Label}, liteAlias, "", nil
	}
	liteReason := "no eligible Flash Lite model with quota headroom"
	if !anyLiteEnabled {
		liteReason = "Flash Lite disabled in live model catalog"
	} else if anyLiteQuotaKnown {
		liteReason = fmt.Sprintf("Flash Lite quota %.0f%% <= %.0f%% floor", maxLiteQuota, floorPct)
	}
	for _, cand := range prof.liteSpilloverCandidates {
		var picked lsclient.ModelInfo
		var ok bool
		labelLow := strings.ToLower(strings.TrimSpace(cand.label))
		for _, m := range models {
			if !m.Disabled && (!m.QuotaKnown || m.QuotaPct > floorPct) &&
				(strings.EqualFold(strings.TrimSpace(m.ModelEnum), cand.enum) ||
					(labelLow != "" && strings.Contains(strings.ToLower(m.Label), labelLow))) &&
				(!ok || m.QuotaPct > picked.QuotaPct) {
				picked, ok = m, true
			}
		}
		if ok {
			return lsclient.ResolvedModel{Enum: picked.ModelEnum, Label: picked.Label}, cand.alias,
				fmt.Sprintf("Flash Lite quota spillover (%s) -> %s (%s)", liteReason, picked.Label, cand.alias), nil
		}
	}
	fallbackAlias := nonEmpty(prof.modelForTier(CostTierComplex), prof.modelForTier(CostTierStandard))
	res, rErr := ls.ResolveModel(ctx, fallbackAlias)
	if rErr != nil {
		return res, fallbackAlias, "", rErr
	}
	return res, fallbackAlias, fmt.Sprintf("Flash Lite quota spillover (%s; standard tier unavailable) -> %s (%s)", liteReason, res.Label, fallbackAlias), nil
}

// ============================================================================
// Task Tier Suggestion & Role Tags (compacted via wordSet)
// ============================================================================

var (
	liteTaskPrefixes              = strings.Fields("scout_ explore_ inv_ inventory_ sum_ summary_ extract_ lint_ index_ map_ triage_ catalog_ t0_ r0_ recon_ audit_ read_ check_ inspect_ scan_ search_ leaf_ probe_")
	standardTaskPrefixes          = strings.Fields("test_ tests_ unit_ doc_ docs_ readme_ fmt_ format_ gofmt_ chore_ clean_ cleanup_ config_ cfg_ yaml_ json_ schema_ typo_ rename_ helper_ util_ stub_ mock_ fixture_ validate_ verify_")
	litePurposeKeywords           = wordSet("scout scouting explore exploratory inventory inv summarize summary extract extraction lint linting index indexing map mapping triage catalog recon reconnaissance audit auditing read check checking inspect inspecting inspection scan scanning search searching grep probe probing leaf boilerplate trivial mechanical lookup list")
	standardPurposeKeywords       = wordSet("test tests testing unit doc docs documentation docstring comment comments markdown readme changelog typo typos format formatting gofmt cleanup chore rename renaming config configs yaml json schema fixture fixtures mock mocks stub stubs helper helpers validate validation verify verification standard routine straightforward minor")
	mutatingTaskKeywords          = wordSet("implement implements implemented implementing impl fix fixes fixed fixing hotfix patch patches patched patching edit edits edited editing modify modifies modified modifying write writes writing update updates updating upgrade upgrades upgrading integrate integrates integrating integration deploy deploys deployed deploying debug debugging add adds adding create creates creating remove delete build builds building")
	complexOrCriticalTaskKeywords = wordSet("architect architecture architectural design redesign refactor refactors refactored refactoring migrate migrates migrated migration rewrite rewrites rewriting security vulnerability auth oauth cryptographic crypto consensus accord concurrency concurrent race deadlock mutex distributed protocol compiler scheduler engine core kernel critical complex deep synthesize synthesis")
	concurrencySignalKeywords     = wordSet("concurrency concurrent concurrently lockfree waitfree race races racing racy mutex mutexes rwmutex rwlock spinlock deadlock deadlocks livelock semaphore semaphores waitgroup atomic atomics atomically ha failover quorum consensus replication replicate replicated federation federated federate comlink comlinkbridge comlinkd")
)

// HasMultiFileOwnedScope reports whether ownedPaths spans >=3 distinct paths
// or includes a recursive directory glob ("/**" or "**", including sanitized ".").
func HasMultiFileOwnedScope(ownedPaths []string) bool {
	if len(ownedPaths) == 0 {
		return false
	}
	seen := make(map[string]struct{}, len(ownedPaths))
	for _, raw := range ownedPaths {
		p := filepath.ToSlash(strings.TrimSpace(raw))
		if p == "" {
			continue
		}
		if p == "." || p == "**" || strings.HasSuffix(p, "/**") || strings.Contains(p, "/**/") || strings.HasSuffix(p, "/**/*") || strings.Contains(p, "**") {
			return true
		}
		norm := strings.TrimSuffix(strings.TrimPrefix(p, "./"), "/")
		if norm == "" {
			continue
		}
		seen[norm] = struct{}{}
	}
	return len(seen) >= 3
}

// HasConcurrencySignal reports whether task metadata carries concurrency,
// lock-free, race, mutex, atomic, HA, consensus, replication, comlink, or
// federation signals.
func HasConcurrencySignal(taskName, purpose, brief string, extra ...[]string) bool {
	checkText := func(raw string) bool {
		low := strings.ToLower(strings.TrimSpace(raw))
		if low == "" {
			return false
		}
		if containsAny(low,
			"lock-free", "lock free", "wait-free", "wait free",
			"race-condition", "race condition", "data-race", "data race",
			"high-availability", "high availability", "compare-and-swap",
			"split-brain", "split brain", "comlink",
		) {
			return true
		}
		return hasAnyRoutingToken(tokenizeModelText(low), concurrencySignalKeywords)
	}
	if checkText(taskName) || checkText(purpose) || checkText(brief) {
		return true
	}
	for _, list := range extra {
		for _, item := range list {
			if checkText(item) {
				return true
			}
		}
	}
	return false
}

// IsMultiFileConcurrencyTask reports whether a task combines multi-file owned
// scope (>=3 owned paths or '/**' dir glob) with concurrency/HA/consensus/
// replication/comlink/federation signals.
func IsMultiFileConcurrencyTask(taskName, purpose, brief string, ownedPaths, capabilityTags []string) bool {
	return HasMultiFileOwnedScope(ownedPaths) && HasConcurrencySignal(taskName, purpose, brief, capabilityTags, ownedPaths)
}

func hasAnyRoutingToken(tokens, dict map[string]bool) bool {
	for tok := range tokens {
		if dict[tok] {
			return true
		}
	}
	return false
}

func hasPrefixOrBase(name string, prefixes []string) bool {
	return slices.ContainsFunc(prefixes, func(pfx string) bool {
		base := strings.TrimSuffix(pfx, "_")
		return strings.HasPrefix(name, pfx) || strings.HasPrefix(name, base+"-") || name == base
	})
}

func classifyTaskText(taskName, purpose string) (name, purposeLow string, purpTok map[string]bool, isComplex, isMutating bool) {
	name, purposeLow = strings.ToLower(strings.TrimSpace(taskName)), strings.ToLower(strings.TrimSpace(purpose))
	nameTok := tokenizeModelText(name)
	purpTok = tokenizeModelText(purposeLow)
	isComplex = hasAnyRoutingToken(nameTok, complexOrCriticalTaskKeywords) ||
		hasAnyRoutingToken(purpTok, complexOrCriticalTaskKeywords) ||
		containsAny(purposeLow, "root-cause", "root cause", "threat model")
	isMutating = hasAnyRoutingToken(nameTok, mutatingTaskKeywords) || hasAnyRoutingToken(purpTok, mutatingTaskKeywords)
	return name, purposeLow, purpTok, isComplex, isMutating
}

// SuggestLiteCostTier returns true when taskName/purpose signal read-only/recon work
// without mutating or complex/critical signals.
func SuggestLiteCostTier(taskName, purpose string) bool {
	name, purposeLow, purpTok, isComplex, isMutating := classifyTaskText(taskName, purpose)
	if isComplex || isMutating {
		return false
	}
	if hasPrefixOrBase(name, liteTaskPrefixes) {
		return true
	}
	return purposeLow != "" && (containsAny(purposeLow, "read-only", "read only", "readonly", "flash-lite", "flash lite", "cost_tier=trivial", "cost-tier=trivial", "status check", "health check", "file list", "symbol index") ||
		hasAnyRoutingToken(purpTok, litePurposeKeywords))
}

// SuggestAutoTaskCostTier infers an automatic cost tier ("trivial", "standard", or "")
// for untagged tasks without overriding complex/critical or concurrency signals.
func SuggestAutoTaskCostTier(taskName, purpose string, readOnly bool) string {
	if SuggestLiteCostTier(taskName, purpose) || readOnly {
		return CostTierTrivial
	}
	name, purposeLow, purpTok, isComplex, isMutating := classifyTaskText(taskName, purpose)
	if isComplex || HasConcurrencySignal(taskName, purpose, "") {
		return ""
	}
	if hasPrefixOrBase(name, standardTaskPrefixes) || isMutating || hasAnyRoutingToken(purpTok, standardPurposeKeywords) ||
		containsAny(purposeLow, "unit test", "unit tests", "smoke test", "clean up", "small fix", "minor fix", "simple fix", "config update", "doc update", "update doc", "update docs") {
		return CostTierStandard
	}
	return ""
}

// ModelRoleTag returns a concise cost/role annotation for live model catalog listings.
func ModelRoleTag(m lsclient.ModelInfo) string {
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
	prof := currentCompiledProfile()
	low := modelSearchText(m, false)
	rank := prof.inferCostRank(m.Label, m.ModelEnum, "")
	entry, known := prof.lookupModelInfo(m)
	bid := nonEmpty(strings.TrimSpace(m.BucketID), entry.bucketID)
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

// ============================================================================
// Shared AIMD Window Pool + FamilyQuotaController Compat Shim + BucketQuotaController
// ============================================================================

type FamilyQuotaController struct{ *resources.FamilyAdmission }

func NewFamilyQuotaController(maxLocal int) *FamilyQuotaController {
	return &FamilyQuotaController{resources.NewFamilyAdmission(maxLocal)}
}
func (c *FamilyQuotaController) UpdateFromModels(models []lsclient.ModelInfo) {
	if c == nil || len(models) == 0 {
		return
	}
	facts := make([]resources.FamilyObservation, len(models))
	for i, m := range models {
		facts[i] = resources.FamilyObservation{Family: inferModelFamily(m.Label, m.ModelEnum, ""), Disabled: m.Disabled, QuotaKnown: m.QuotaKnown, QuotaPct: m.QuotaPct, ResetAt: parseModelResetTime(m.ResetTime)}
	}
	c.UpdateObservations(facts)
}

// SpilloverModel selects an equivalent-tier worker model alias in an unfrozen
// alternate family when the current (or preferred) family is frozen.
var crossFamilyPairs = map[string]string{
	"google":    "anthropic",
	"anthropic": "google",
	"xai":       "google",
	"openai":    "google",
}

func normalizeCrossFamilyName(s string) string {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "google", "gemini":
		return "google"
	case "anthropic", "claude":
		return "anthropic"
	case "xai", "grok":
		return "xai"
	case "openai", "gpt", "codex":
		return "openai"
	default:
		return ""
	}
}

// CrossFamilyPair returns the preferred opposing family for cross-family pairing,
// spillover, and witness selection. Non-Google families ("anthropic", "xai", "openai")
// pair with "google"; "google" pairs with "anthropic".
func CrossFamilyPair(family string) string {
	fam := normalizeCrossFamilyName(family)
	if fam == "" {
		_, _, inferred, _, _ := resolveModelOrInfer(family)
		if inferred == "" || inferred == "other" {
			inferred = inferModelFamily(family, family, family)
		}
		fam = normalizeCrossFamilyName(inferred)
	}
	return crossFamilyPairs[fam]
}

// AreCrossFamily reports whether two model IDs or family names belong to distinct
// recognized families suitable for independent cross-family pairing.
func AreCrossFamily(a, b string) bool {
	resolveFam := func(s string) string {
		if fam := normalizeCrossFamilyName(s); fam != "" {
			return fam
		}
		_, _, fam, _, _ := resolveModelOrInfer(s)
		if fam == "" || fam == "other" {
			fam = inferModelFamily(s, s, s)
		}
		return normalizeCrossFamilyName(fam)
	}
	fa, fb := resolveFam(a), resolveFam(b)
	return fa != "" && fb != "" && fa != fb
}

func SpilloverModel(currentModel, preferredFamily string, qc *FamilyQuotaController) string {
	_, _, curFam, curRank, _ := resolveModelOrInfer(currentModel)
	if curFam == "" || curFam == "other" {
		if inferred := inferModelFamily(currentModel, currentModel, currentModel); inferred != "" && inferred != "other" {
			curFam = inferred
		}
	}
	alt := crossFamilyPairs
	pref, target := normalizeQuotaFamily(preferredFamily), ""
	if pref == "" && hasExplicitXAIMarker(preferredFamily) {
		pref = "xai"
	}
	switch {
	case pref != "" && qc != nil && qc.IsFrozen(pref):
		target = alt[pref]
	case pref != "" && pref != curFam:
		target = pref
	case qc != nil && qc.IsFrozen(curFam):
		target = alt[curFam]
	default:
		return ""
	}
	if target == "" || (qc != nil && qc.IsFrozen(target)) {
		return ""
	}
	if target == "anthropic" {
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

// --- LatencyTracker ---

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
	return lt.hasSamples["anthropic"] && lt.hasSamples["google"] && lt.familyEMA["anthropic"] > 1.8*lt.familyEMA["google"]
}
func (lt *LatencyTracker) VerifierFamilyForSlot(verifierSlot, totalVerifiers int) string {
	twoToOne := lt.PreferTwoToOneAnthropic(totalVerifiers)
	if (twoToOne && verifierSlot%3 != 2) || (!twoToOne && verifierSlot%2 == 0) {
		return "anthropic"
	}
	return "google"
}

// --- 3-Tier Hybrid Virtual Bucket Resolver ---

type BucketMeta = resources.BucketMeta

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
	if strings.Contains(strings.ToLower(strings.TrimSpace(bid)), "wtu") {
		return "WTU"
	}
	return "calls"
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
		fam := prof.autoEnrollModel(m).family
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
		enum, fam := strings.TrimSpace(m.ModelEnum), prof.autoEnrollModel(m).family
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

// --- BucketQuotaController & BucketStatus ---

type BucketStatus = resources.BucketStatus
type BucketQuotaController struct{ *resources.BucketAdmission }

func NewBucketQuotaController(maxLocal int) *BucketQuotaController {
	prof := currentCompiledProfile()
	return &BucketQuotaController{resources.NewBucketAdmission(maxLocal, prof.bucketHints, prof.enumBucketHints)}
}
func (c *BucketQuotaController) now() time.Time {
	if c == nil {
		return time.Now()
	}
	return c.Now()
}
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
	return slices.Contains([]string{"anthropic", "openai"}, strings.ToLower(strings.TrimSpace(family)))
}

type aggregatedBuckets struct {
	metaMap      map[string]BucketMeta
	byBucket     map[string]*cascadeBucketView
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
		modelBuckets: make(map[string]string, len(models)),
		labelBuckets: make(map[string]string, len(models)),
	}
	fallbackResets := make(map[string]time.Time, len(resolved))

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
		if strings.EqualFold(meta.Family, "anthropic") {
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

	liveEnabledByFamily := make(map[string]int)
	for _, bv := range res.byBucket {
		if bv.anyEnabled && bv.meta.Family != "" && !strings.EqualFold(bv.meta.Family, "auto") {
			liveEnabledByFamily[bv.meta.Family]++
		}
	}
	reservePct := VerifierReservePct()
	p := strings.TrimSpace(profile)
	codexCatalog := !strings.EqualFold(p, "cursor") && !strings.EqualFold(p, "claude") && !strings.EqualFold(p, "opencode") && isCodexModelCatalogWithProfile(models, prof)
	soleClaudeCatalog := IsClaudeModelCatalog(models, p) && len(liveEnabledByFamily) == 1 && liveEnabledByFamily["anthropic"] == 1
	for bid, bv := range res.byBucket {
		bv.disabledAll = !bv.anyEnabled
		if bv.resetAt.IsZero() {
			bv.resetAt = fallbackResets[bid]
		}
		if !bv.disabledAll && !bv.resetAt.IsZero() && !now.Before(bv.resetAt) {
			bv.expired, bv.resetAt, bv.quotaKnown = true, time.Time{}, false
		}
		bv.frozen = bv.disabledAll || (!bv.expired && bv.quotaKnown && bv.quotaPct <= DefaultHardQuotaFloorPct)
		if isSingleBucketReserveFamily(bv.meta.Family) &&
			len(liveEnabledByFamily) > 1 &&
			liveEnabledByFamily[bv.meta.Family] == 1 &&
			bv.anyEnabled &&
			!(codexCatalog && strings.EqualFold(bv.meta.Family, "openai")) &&
			!(soleClaudeCatalog && strings.EqualFold(bv.meta.Family, "anthropic")) {
			bv.verifierReservePct = reservePct
			bv.verifierReserveActive = !bv.expired && bv.quotaKnown && bv.quotaPct <= reservePct
		}
	}
	return res
}

func (c *BucketQuotaController) UpdateFromModels(models []lsclient.ModelInfo) {
	if c == nil || len(models) == 0 {
		return
	}
	now := c.now()
	agg := aggregateModelBucketsWithProfile(models, now, currentCompiledProfile(), c.ModelProfile())
	facts := resources.BucketObservations{ByBucket: make(map[string]resources.BucketObservation, len(agg.byBucket)), ModelBuckets: agg.modelBuckets, LabelBuckets: agg.labelBuckets}
	for id, b := range agg.byBucket {
		facts.ByBucket[id] = resources.BucketObservation{Meta: b.meta, AnyEnabled: b.anyEnabled, DisabledAll: b.disabledAll, QuotaKnown: b.quotaKnown, Expired: b.expired, Frozen: b.frozen, QuotaPct: b.quotaPct, VerifierReservePct: b.verifierReservePct, ResetAt: b.resetAt}
	}
	c.UpdateObservations(models, facts, now)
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

// --- Unified Multi-Bucket Cascade Resolver (Op A/B/C/D + 3P Fallback) ---

type CascadeRequest struct {
	Requested                string
	Role                     string
	QuotaClass               string
	CostTier                 string
	ModelProfile             string
	WorkerWidth              int
	NoWidthDowngrade         bool
	AllowSpillover           bool
	StrictPin                bool // take the pinned fast-path even for logical lite aliases (when AllowSpillover is false)
	AllowWTUForTrivial       bool
	RequireStrictCrossFamily bool
	IsAuto                   bool
	WarmLease                bool
	AvoidCheckpoints         []string
	CurrentEnum              string
	CurrentLabel             string
	LastSwitchAt             time.Time
	HorizontalSwitches       int
	EstCtxTokens             int
	Buckets                  *BucketQuotaController
	Congestion               CongestionSnapshot
	Now                      time.Time
}

type CascadeDecision struct {
	Resolved       lsclient.ResolvedModel
	Alias          string
	BucketID       string
	Family         string
	Checkpoint     string
	Operator       string
	Cascaded       bool
	FallbackFrom3P bool
	Warning        string
	Note           string
}

type cascadeBucketView struct {
	meta                  BucketMeta
	anyEnabled            bool
	quotaKnown            bool
	quotaPct              float64
	resetAt               time.Time
	expired               bool
	frozen                bool
	disabledAll           bool
	verifierReservePct    float64
	verifierReserveActive bool
	recent429s            int
}

type cascadeEvalContext struct {
	prof         *compiledProfile
	models       []lsclient.ModelInfo
	byEnum       map[string]lsclient.ModelInfo
	byLabel      map[string]lsclient.ModelInfo
	byAliasHint  map[string]lsclient.ModelInfo
	bucketMeta   map[string]BucketMeta
	buckets      map[string]*cascadeBucketView
	now          time.Time
	cong         CongestionSnapshot
	live3PCount  int
	has3PCatalog bool
}

func bucketsModelProfile(bc *BucketQuotaController) string {
	if bc == nil {
		return ""
	}
	return bc.ModelProfile()
}

func buildCascadeEvalContext(models []lsclient.ModelInfo, bc *BucketQuotaController, cong CongestionSnapshot, now time.Time) *cascadeEvalContext {
	return buildCascadeEvalContextWithProfile(models, bc, cong, now, bucketsModelProfile(bc))
}

func buildCascadeEvalContextWithProfile(models []lsclient.ModelInfo, bc *BucketQuotaController, cong CongestionSnapshot, now time.Time, profile string) *cascadeEvalContext {
	if now.IsZero() {
		now = time.Now()
		if bc != nil {
			now = bc.now()
		}
	}
	prof := currentCompiledProfile()
	agg := aggregateModelBucketsWithProfile(models, now, prof, profile)
	byEnum := make(map[string]lsclient.ModelInfo, len(models))
	byLabel := make(map[string]lsclient.ModelInfo, len(models))
	byAliasHint := make(map[string]lsclient.ModelInfo, len(models))
	for _, m := range models {
		if enum := strings.TrimSpace(m.ModelEnum); enum != "" {
			byEnum[strings.ToUpper(enum)] = m
		}
		if lbl := strings.ToLower(strings.TrimSpace(m.Label)); lbl != "" {
			if _, exists := byLabel[lbl]; !exists {
				byLabel[lbl] = m
			}
		}
		for _, h := range m.AliasHints {
			if hl := strings.ToLower(strings.TrimSpace(h)); hl != "" {
				if _, exists := byAliasHint[hl]; !exists {
					byAliasHint[hl] = m
				}
			}
		}
	}
	if bc != nil {
		for bid, bv := range agg.byBucket {
			bv.recent429s = bc.Recent429Count(bid)
		}
	}
	return &cascadeEvalContext{
		prof: prof, models: models, byEnum: byEnum, byLabel: byLabel, byAliasHint: byAliasHint,
		bucketMeta: agg.metaMap, buckets: agg.byBucket,
		now: now, cong: cong, live3PCount: agg.live3PCount, has3PCatalog: agg.has3PCatalog,
	}
}

func (e *cascadeEvalContext) modelByEnum(enum string) (lsclient.ModelInfo, bool) {
	u := strings.ToUpper(strings.TrimSpace(enum))
	if u == "" {
		return lsclient.ModelInfo{}, false
	}
	if m, ok := e.byEnum[u]; ok {
		return m, true
	}
	// Fallback for slug-coded profiles (e.g. public_default.json "flash") matched
	// against live catalogs whose ModelEnum is a MODEL_* identifier.
	if e.prof != nil {
		if entry, ok := e.prof.entryByUpperEnum[u]; ok {
			if m, ok2 := e.byLabel[strings.ToLower(entry.label)]; ok2 {
				return m, true
			}
			if m, ok2 := e.byAliasHint[strings.ToLower(entry.alias)]; ok2 {
				return m, true
			}
		}
	}
	return lsclient.ModelInfo{}, false
}

func (e *cascadeEvalContext) bucketOfModel(m lsclient.ModelInfo) *cascadeBucketView {
	if meta, ok := e.bucketMeta[strings.TrimSpace(m.ModelEnum)]; ok {
		return e.buckets[meta.BucketID]
	}
	return nil
}

func (e *cascadeEvalContext) is3PExhausted() bool {
	if !e.has3PCatalog {
		return false
	}
	if e.live3PCount == 0 {
		return true
	}
	for _, bv := range e.buckets {
		if strings.EqualFold(bv.meta.Family, "anthropic") && !bv.frozen {
			return false
		}
	}
	return true
}

func (e *cascadeEvalContext) isBucketFrozenForFloor(bv *cascadeBucketView, floorPct float64) bool {
	return bv != nil && (bv.disabledAll || bv.frozen || (!bv.expired && bv.quotaKnown && bv.quotaPct <= floorPct))
}

func (e *cascadeEvalContext) isModelAvailableForQuotaClass(m lsclient.ModelInfo, quotaClass, role string, floorPct float64, requireAboveSoft, overflowOnly bool) bool {
	if m.Disabled {
		return false
	}
	bv := e.bucketOfModel(m)
	if bv == nil {
		return true
	}
	if e.isBucketFrozenForFloor(bv, floorPct) || bv.recent429s >= 2 {
		return false
	}
	if requireAboveSoft && !bv.expired && bv.quotaKnown && bv.quotaPct <= SoftQuotaFloorPct() {
		return false
	}
	if !UsesVerifierReserve(quotaClass, role) && (bv.verifierReserveActive || (overflowOnly && !bv.expired && bv.quotaKnown && bv.quotaPct <= VerifierReservePct())) {
		return false
	}
	return true
}

func matchModelInCatalog(models []lsclient.ModelInfo, query string) (lsclient.ModelInfo, string, bool) {
	return matchModelInCatalogWithProfile(models, query, currentCompiledProfile())
}

func matchModelInCatalogWithProfile(models []lsclient.ModelInfo, query string, prof *compiledProfile) (lsclient.ModelInfo, string, bool) {
	q := strings.TrimSpace(query)
	if q == "" {
		return lsclient.ModelInfo{}, "", false
	}
	if entry, ok := prof.lookup(q); ok {
		for _, m := range models {
			if strings.EqualFold(strings.TrimSpace(m.ModelEnum), entry.enum) {
				return m, prof.canonicalAliasForModel(m), true
			}
		}
		for _, m := range models {
			if strings.EqualFold(strings.TrimSpace(m.Label), entry.label) ||
				slices.ContainsFunc(m.AliasHints, func(h string) bool { return strings.EqualFold(strings.TrimSpace(h), entry.alias) }) {
				return m, entry.alias, true
			}
		}
	}
	qLow := strings.ToLower(q)
	for _, pred := range []func(lsclient.ModelInfo) bool{
		func(m lsclient.ModelInfo) bool { return strings.EqualFold(strings.TrimSpace(m.ModelEnum), q) },
		func(m lsclient.ModelInfo) bool { return strings.EqualFold(strings.TrimSpace(m.Label), q) },
		func(m lsclient.ModelInfo) bool {
			return slices.ContainsFunc(m.AliasHints, func(h string) bool { return strings.EqualFold(strings.TrimSpace(h), qLow) })
		},
		func(m lsclient.ModelInfo) bool { return strings.Contains(strings.ToLower(m.Label), qLow) },
	} {
		for _, m := range models {
			if pred(m) {
				return m, prof.canonicalAliasForModel(m), true
			}
		}
	}
	return lsclient.ModelInfo{}, "", false
}

func decisionFromModel(e *cascadeEvalContext, m lsclient.ModelInfo, alias, operator string, cascaded, fallbackFrom3P bool, warning, note string) CascadeDecision {
	var prof *compiledProfile
	if e != nil && e.prof != nil {
		prof = e.prof
	} else {
		prof = currentCompiledProfile()
	}
	alias = nonEmpty(alias, prof.canonicalAliasForModel(m))
	enrolled := prof.autoEnrollModel(m)
	bid := ""
	if e != nil {
		bid = e.bucketMeta[strings.TrimSpace(m.ModelEnum)].BucketID
	}
	if bid == "" {
		bid = staticOrUnmappedBucketID(prof, m.ModelEnum, m.Label, enrolled.family)
	}
	return CascadeDecision{
		Resolved: lsclient.ResolvedModel{Enum: m.ModelEnum, Label: m.Label, Warning: warning},
		Alias:    alias, BucketID: bid, Family: enrolled.family,
		Checkpoint: prof.inferCheckpoint(m.Label, m.ModelEnum, alias),
		Operator:   operator, Cascaded: cascaded, FallbackFrom3P: fallbackFrom3P, Warning: warning, Note: note,
	}
}

func makeAvoidCheckpointSet(avoid []string) map[string]bool {
	prof := currentCompiledProfile()
	set := make(map[string]bool, len(avoid))
	for _, c := range avoid {
		if norm := strings.ToLower(strings.TrimSpace(c)); norm != "" {
			set[norm] = true
			if cp := prof.inferCheckpoint(norm, norm, norm); cp != "other" {
				set[cp] = true
			}
		}
	}
	return set
}

var quotaClassDefaultTier = map[string]string{
	QuotaClassTrivial: CostTierTrivial, QuotaClassStandard: CostTierStandard,
	QuotaClassComplex: CostTierComplex, QuotaClassCritical: CostTierCritical,
}

// GoogleFallbackFor3P selects the best healthy equivalent-rank Google model when
// 3P (Anthropic) quota is exhausted (<=2%) or all 3P variants are disabled.
func GoogleFallbackFor3P(rank int, avoidCheckpoints []string, models []lsclient.ModelInfo, bc *BucketQuotaController, cong CongestionSnapshot) (lsclient.ResolvedModel, string, bool) {
	prof := currentCompiledProfile()
	avoid, targetRank := makeAvoidCheckpointSet(avoidCheckpoints), max(2, min(4, rank))

	primaryEnums := slices.Clone(prof.googleByRank[targetRank])
	if targetRank == 3 {
		// Allow rank-2 flash_next models as peers right after call-metered rank-3 models.
		var withFlashNext []string
		insertedFlash := false
		for _, en := range primaryEnums {
			e := prof.entryByUpperEnum[strings.ToUpper(en)]
			if !insertedFlash && prof.isBucketWTU(e.bucketID) {
				for _, r2 := range prof.googleByRank[2] {
					if e2, ok := prof.entryByUpperEnum[strings.ToUpper(r2)]; ok && prof.isFlashNextBucket(e2.bucketID) && !slices.Contains(withFlashNext, r2) {
						withFlashNext = append(withFlashNext, r2)
					}
				}
				insertedFlash = true
			}
			withFlashNext = append(withFlashNext, en)
		}
		if !insertedFlash {
			for _, r2 := range prof.googleByRank[2] {
				if e2, ok := prof.entryByUpperEnum[strings.ToUpper(r2)]; ok && prof.isFlashNextBucket(e2.bucketID) && !slices.Contains(withFlashNext, r2) {
					withFlashNext = append(withFlashNext, r2)
				}
			}
		}
		primaryEnums = withFlashNext
	}
	var backupEnums []string
	switch targetRank {
	case 2:
		backupEnums = slices.Concat(prof.googleByRank[3], prof.googleByRank[4], prof.googleByRank[1])
	case 3:
		backupEnums = slices.Concat(prof.googleByRank[4], prof.googleByRank[2])
	default:
		backupEnums = slices.Concat(prof.googleByRank[3], prof.googleByRank[2])
	}

	if len(models) == 0 {
		for _, noAvoid := range []bool{true, false} {
			for _, enum := range primaryEnums {
				if e, ok := prof.lookup(enum); ok && (!noAvoid || !avoid[prof.inferCheckpoint(e.label, e.enum, "")]) {
					return lsclient.ResolvedModel{Enum: e.enum, Label: e.label}, e.alias, true
				}
			}
		}
		return lsclient.ResolvedModel{}, "", false
	}
	eval := buildCascadeEvalContext(models, bc, cong, time.Time{})
	softFloor := SoftQuotaFloorPct()
	pickFrom := func(enums []string, noAvoid, noDegraded bool) (lsclient.ResolvedModel, string, bool) {
		var best lsclient.ModelInfo
		bestScore, found := -1e9, false
		for idx, enum := range enums {
			m, ok := eval.modelByEnum(enum)
			bv := eval.bucketOfModel(m)
			if !ok || m.Disabled || (bv != nil && (bv.frozen || bv.disabledAll || bv.recent429s >= 2)) ||
				(noAvoid && avoid[prof.inferCheckpoint(m.Label, m.ModelEnum, "")]) ||
				(noDegraded && cong.IsDegraded(m.ModelEnum, m.Label)) {
				continue
			}
			quota := 100.0
			if bv != nil && bv.quotaKnown {
				quota = bv.quotaPct
			}
			score := quota - float64(idx)*5.0
			if prof.inferCostRank(m.Label, m.ModelEnum, "") == targetRank {
				score += 25.0
			}
			if bv != nil && strings.EqualFold(bv.meta.Unit, "WTU") && quota <= softFloor {
				score -= 20.0
			}
			if !found || score > bestScore {
				best, bestScore, found = m, score, true
			}
		}
		if found {
			return lsclient.ResolvedModel{Enum: best.ModelEnum, Label: best.Label}, prof.canonicalAliasForModel(best), true
		}
		return lsclient.ResolvedModel{}, "", false
	}
	for _, cand := range []struct {
		enums          []string
		noAvoid, noDeg bool
	}{
		{primaryEnums, true, true}, {primaryEnums, true, false}, {primaryEnums, false, true},
		{backupEnums, true, true}, {primaryEnums, false, false}, {backupEnums, false, false},
	} {
		if res, alias, ok := pickFrom(cand.enums, cand.noAvoid, cand.noDeg); ok {
			return res, alias, true
		}
	}
	return lsclient.ResolvedModel{}, "", false
}

// --- Cascade Profiles (loaded dynamically from active ModelProfile) ---

type cascadeRung struct {
	enum         string
	alias        string
	overflowOnly bool
}

type cascadeProfile struct {
	name          string
	primaryEnum   string
	primaryAlias  string
	hardFloorPct  float64
	opARungs      []cascadeRung
	opCRungs      []cascadeRung
	isTrivial     bool
	isAnthropic   bool
	scoreEligible bool
}

func prependRung(prof *compiledProfile, primEnum string, rungs []cascadeRung) []cascadeRung {
	pe := strings.TrimSpace(primEnum)
	if pe == "" {
		return rungs
	}
	out := make([]cascadeRung, 0, len(rungs)+1)
	out = append(out, cascadeRung{enum: pe, alias: prof.canonicalAliasForEnum(pe)})
	for _, r := range rungs {
		if !strings.EqualFold(r.enum, pe) {
			out = append(out, r)
		}
	}
	return out
}

func resolveCascadeProfile(req CascadeRequest, eval *cascadeEvalContext, isAuto bool, effectiveTier string) cascadeProfile {
	prof := eval.prof
	role := strings.TrimSpace(req.Role)
	qc := EffectiveQuotaClass(req.QuotaClass, role)
	verifier, orchestrator := qc == QuotaClassVerifier, strings.EqualFold(role, "orchestrator")
	requested := strings.TrimSpace(req.Requested)
	if effectiveTier == "" && isAuto {
		effectiveTier = quotaClassDefaultTier[qc]
	}

	var reqEnum, reqLabel, reqFam string
	reqRank := 0
	if !isAuto && requested != "" {
		if m, _, ok := matchModelInCatalogWithProfile(eval.models, requested, prof); ok {
			enrolled := prof.autoEnrollModel(m)
			reqEnum, reqLabel, reqFam, reqRank = strings.TrimSpace(m.ModelEnum), strings.TrimSpace(m.Label), enrolled.family, enrolled.rank
		} else {
			reqEnum, reqLabel, reqFam, reqRank, _ = resolveModelOrInfer(requested)
		}
	}

	reqEntry, reqKnown := prof.entryByUpperEnum[strings.ToUpper(strings.TrimSpace(reqEnum))]
	if reqKnown && reqEntry.rank > 0 {
		reqRank = reqEntry.rank
	} else if reqRank <= 0 && reqEnum != "" {
		reqRank = prof.inferCostRank(nonEmpty(reqLabel, requested), reqEnum, requested)
	}

	// A Lite alias can resolve to a catalog entry while still requesting the
	// highest available generation. Only concrete requests prefer that entry.
	liteAliasQuery := IsLiteCascadeQuery(requested)
	isConcreteLiteReq := !verifier && !isAuto && !liteAliasQuery && reqEnum != "" && reqRank == 1 && !strings.EqualFold(reqFam, "anthropic")
	if liteAliasQuery || (!verifier && isAuto && effectiveTier == CostTierTrivial) || isConcreteLiteReq {
		floorPct := LiteQuotaFloorPct()
		liteEnum, _, liteAlias := prof.defaultLiteSpec()
		primEnum := liteEnum
		primAlias := liteAlias
		if isConcreteLiteReq {
			primEnum = reqEnum
			if alias := prof.canonicalAliasForEnum(reqEnum); alias != "" {
				primAlias = alias
			}
		} else if best, ok := SelectHighestLiteModel(eval.models, floorPct); ok {
			primEnum = strings.TrimSpace(best.ModelEnum)
		}
		var baseOpA, baseOpC []cascadeRung
		if prof.hasDefaultLiteModel {
			upperLite := strings.ToUpper(specEnum(prof.defaultLiteModel))
			baseOpA = slices.Clone(prof.opAMap[upperLite])
			baseOpC = slices.Clone(prof.opCMap[upperLite])
		}
		if len(baseOpA) == 0 {
			for _, c := range prof.liteSpilloverCandidates {
				baseOpA = append(baseOpA, cascadeRung{enum: c.enum, alias: c.alias})
			}
		}
		opA := prependRung(prof, primEnum, baseOpA)
		opC := baseOpC
		if len(opC) == 0 && len(opA) > 1 {
			opC = slices.Clone(opA[1:])
		}
		if req.AllowWTUForTrivial {
			var extra []cascadeRung
			for _, en := range prof.googleByRank[2] {
				if e, ok := prof.entryByUpperEnum[strings.ToUpper(en)]; ok && prof.isBucketWTU(e.bucketID) {
					extra = append(extra, cascadeRung{enum: e.enum, alias: e.alias})
					break
				}
			}
			if len(prof.anthPrimaryByRank[2]) > 0 {
				en := prof.anthPrimaryByRank[2][0]
				extra = append(extra, cascadeRung{enum: en, alias: prof.canonicalAliasForEnum(en), overflowOnly: true})
			}
			opA = append(opA, extra...)
			opC = append(slices.Clone(opC), extra...)
		}
		return cascadeProfile{name: "trivial", primaryEnum: primEnum, primaryAlias: primAlias, hardFloorPct: floorPct, opARungs: opA, opCRungs: opC, isTrivial: true}
	}

	profileName := "complex-deep"
	switch {
	case verifier && reqFam == "google":
		profileName = "google-verifier"
	case verifier && (reqFam == "" || reqFam == "anthropic"):
		profileName = "anthropic-verifier"
	case reqFam == "anthropic":
		profileName = "3p-worker"
	case orchestrator || (isAuto && effectiveTier == CostTierCritical) ||
		(reqKnown && reqRank == 4 && prof.isProNextBucket(reqEntry.bucketID)):
		profileName = "critical"
	case (isAuto && effectiveTier == CostTierStandard) || (reqEnum != "" && reqRank == 2):
		profileName = "standard"
	case (reqKnown && reqRank == 3 && !prof.isWTUOffloadBucket(reqEntry.bucketID) && !prof.isProNextBucket(reqEntry.bucketID) && !req.NoWidthDowngrade) ||
		(isAuto && req.WorkerWidth >= 6 && !req.NoWidthDowngrade):
		profileName = "complex-wide"
	}

	spec := prof.cascadeProfileSpec(profileName)
	defaultPrimEnum := prof.resolveRefEnum(spec.DefaultPrimary)
	prim := nonEmpty(reqEnum, defaultPrimEnum)
	if reqEnum == "" && profileName == "critical" && orchestrator {
		if orchEnum := prof.findOrchestratorEnum(); orchEnum != "" {
			prim = orchEnum
		}
	}
	if spec.IsAnthropic {
		peers := prof.opCMap[strings.ToUpper(strings.TrimSpace(prim))]
		if len(peers) == 0 && defaultPrimEnum != "" {
			peers = prof.opCMap[strings.ToUpper(strings.TrimSpace(defaultPrimEnum))]
		}
		primAlias := prof.canonicalAliasForEnum(prim)
		return cascadeProfile{
			name: profileName, primaryEnum: prim, primaryAlias: primAlias,
			hardFloorPct: DefaultHardQuotaFloorPct, opARungs: []cascadeRung{{enum: prim, alias: primAlias}},
			opCRungs: peers, isAnthropic: true,
		}
	}
	opA := prependRung(prof, prim, prof.makeRungs(spec.OpA))
	return cascadeProfile{
		name: profileName, primaryEnum: prim, primaryAlias: prof.canonicalAliasForEnum(prim),
		hardFloorPct: DefaultHardQuotaFloorPct, opARungs: opA, opCRungs: prof.makeRungs(spec.OpC),
		scoreEligible: spec.ScoreEligible,
	}
}

func fullBucketTasks(e *cascadeEvalContext, m lsclient.ModelInfo, req CascadeRequest) float64 {
	bv := e.bucketOfModel(m)
	if bv == nil {
		return 20000.0 / DefaultEstCallsPerTask
	}
	isWTU, capVal := strings.EqualFold(bv.meta.Unit, "WTU"), bv.meta.Capacity
	if capVal <= 0 {
		capVal = 20000
		if isWTU {
			capVal = 50000000
		}
	}
	if isWTU {
		baseTokens := max(250000.0, float64(req.EstCtxTokens)*2.0)
		return capVal / (baseTokens * e.prof.modelWTUWeight(m.Label, m.ModelEnum, ""))
	}
	return capVal / DefaultEstCallsPerTask
}

func scoreCascadeCandidate(e *cascadeEvalContext, m lsclient.ModelInfo, rungIdx int, req CascadeRequest, primFullTasks float64, primBid string) float64 {
	_ = primFullTasks
	prof := e.prof
	bv := e.bucketOfModel(m)
	burnUrgency, isWTU, candBid := 0.0, false, ""
	if bv != nil {
		candBid, isWTU = bv.meta.BucketID, strings.EqualFold(bv.meta.Unit, "WTU")
		pct := 100.0
		if bv.quotaKnown {
			pct = bv.quotaPct
		}
		// Primary Next buckets target 0% (hard floor 2%);
		// Secondary Google buckets preserve a ~2% residual lead buffer behind Next.
		effPct := pct
		if prof.isSecondaryGoogleBucket(candBid) {
			effPct = max(0.0, pct-NextLeadMarginPct())
		}
		hours := DefaultUrgencyHorizonHours
		if !bv.resetAt.IsZero() {
			hours = max(0.25, min(DefaultUrgencyHorizonHours, bv.resetAt.Sub(e.now).Hours()))
		}
		pacePctPerHr := effPct / hours
		rampWidth := 3.0
		if !bv.resetAt.IsZero() && bv.resetAt.Sub(e.now) <= DefaultExpiringPrimaryProtectHours*time.Hour {
			rampWidth = 1.0
		}
		reserveRamp := max(0.0, min(1.0, (pct-DefaultHardQuotaFloorPct)/rampWidth))
		burnUrgency = min(DefaultUrgencyCap, math.Log1p(pacePctPerHr*4.0)) * reserveRamp
	}
	tierFitPenalty := 0.0
	if rungIdx > 0 {
		primNext := prof.isNextModelBucket(primBid)
		candNext := prof.isNextModelBucket(candBid)
		switch {
		case primNext && !candNext:
			tierFitPenalty = DefaultNextToSecondaryPenalty + float64(rungIdx-1)*0.25
		case !primNext && candNext:
			tierFitPenalty = -DefaultSecondaryToNextBonus + float64(rungIdx-1)*0.10
		case prof.isProNextBucket(primBid) && prof.isFlashNextBucket(candBid):
			tierFitPenalty = DefaultProToFlashNextPenalty
		case prof.isFlashNextBucket(primBid) && prof.isProNextBucket(candBid):
			tierFitPenalty = DefaultFlashNextToProPenalty
		default:
			tierFitPenalty = 0.40 + float64(rungIdx-1)*0.30
		}
	}
	wtuPenalty := 0.0
	if isWTU {
		if req.WorkerWidth >= 6 {
			wtuPenalty += 0.60
		}
		if req.EstCtxTokens >= 64000 {
			wtuPenalty += 0.40 * min(1.5, float64(req.EstCtxTokens)/128000.0)
		}
		if rungIdx > 0 {
			wtuPenalty += 0.20
		}
	}
	return burnUrgency - tierFitPenalty - wtuPenalty - e.cong.Penalty(m.ModelEnum, m.Label)
}

func applyMidLeaseStickiness(e *cascadeEvalContext, req CascadeRequest, profile cascadeProfile, dec CascadeDecision) CascadeDecision {
	if !req.WarmLease || (strings.TrimSpace(req.CurrentEnum) == "" && strings.TrimSpace(req.CurrentLabel) == "") {
		return dec
	}
	curModel, curAlias, curFound := matchModelInCatalogWithProfile(e.models, nonEmpty(req.CurrentEnum, req.CurrentLabel), e.prof)
	if !curFound || strings.EqualFold(strings.TrimSpace(curModel.ModelEnum), strings.TrimSpace(dec.Resolved.Enum)) {
		return dec
	}
	sticky := func(note string) CascadeDecision {
		return decisionFromModel(e, curModel, curAlias, "sticky_keep", false, false, "", note)
	}
	curBV := e.bucketOfModel(curModel)
	if dec.Operator == "3p_google_fallback" {
		if !UsesVerifierReserve(req.QuotaClass, req.Role) && !curModel.Disabled && curBV != nil &&
			strings.EqualFold(curBV.meta.Family, "anthropic") && !curBV.frozen && !curBV.disabledAll && curBV.recent429s < 2 &&
			(!curBV.quotaKnown || curBV.quotaPct > DefaultHardQuotaFloorPct) {
			return sticky(fmt.Sprintf("warm lease kept on %s to finish active lease above hard 2%% floor", curBV.meta.BucketID))
		}
		return dec
	}
	floorPct := DefaultHardQuotaFloorPct
	if profile.hardFloorPct > 0 {
		floorPct = profile.hardFloorPct
	}
	if curModel.Disabled || (curBV != nil && (e.isBucketFrozenForFloor(curBV, floorPct) || curBV.recent429s >= 2)) {
		return dec
	}
	if req.HorizontalSwitches >= MaxHorizontalSwitchesPerLease {
		return sticky(fmt.Sprintf("mid-lease stickiness kept %s (horizontal switches %d >= max %d)", curAlias, req.HorizontalSwitches, MaxHorizontalSwitchesPerLease))
	}
	if !req.LastSwitchAt.IsZero() && e.now.Sub(req.LastSwitchAt) < MinSwitchCooldown {
		return sticky(fmt.Sprintf("mid-lease stickiness kept %s (cooldown %ds < %ds)", curAlias, int(e.now.Sub(req.LastSwitchAt).Seconds()), int(MinSwitchCooldown.Seconds())))
	}
	candModel, _, candFound := matchModelInCatalogWithProfile(e.models, dec.Resolved.Enum, e.prof)
	if !candFound {
		return dec
	}
	curFull, curBid := fullBucketTasks(e, curModel, req), ""
	if curBV != nil {
		curBid = curBV.meta.BucketID
	}
	curScore := scoreCascadeCandidate(e, curModel, 0, req, curFull, curBid) + MidLeaseCacheAffinityBonus
	candScore := scoreCascadeCandidate(e, candModel, 0, req, curFull, curBid) + map[string]float64{"op_b": 0.80, "orchestrator_offload": 0.80, "wtu_soft_offload": 2.50}[dec.Operator]
	reqDelta := SameFamilyHysteresisDelta
	if !strings.EqualFold(e.prof.autoEnrollModel(curModel).family, e.prof.autoEnrollModel(candModel).family) {
		reqDelta = CrossFamilyHysteresisDelta
	}
	if candScore-curScore < reqDelta {
		return sticky(fmt.Sprintf("mid-lease stickiness kept %s (score delta %.2f < %.2f threshold)", curAlias, candScore-curScore, reqDelta))
	}
	return dec
}

func stickDecision(e *cascadeEvalContext, req CascadeRequest, p cascadeProfile, m lsclient.ModelInfo, alias, op string, cascaded, fb3P bool, note string) CascadeDecision {
	return applyMidLeaseStickiness(e, req, p, decisionFromModel(e, m, alias, op, cascaded, fb3P, "", note))
}

func tryResolve3P(eval *cascadeEvalContext, req CascadeRequest, profile cascadeProfile, primModel lsclient.ModelInfo, primBV *cascadeBucketView) (CascadeDecision, bool, error) {
	if !profile.isAnthropic {
		return CascadeDecision{}, false, nil
	}
	primRank := eval.prof.inferCostRank(primModel.Label, profile.primaryEnum, profile.primaryAlias)
	fb3P := func(note string) (CascadeDecision, bool) {
		res, alias, ok := GoogleFallbackFor3P(primRank, req.AvoidCheckpoints, eval.models, req.Buckets, req.Congestion)
		if !ok {
			return CascadeDecision{}, false
		}
		fbModel, found := eval.modelByEnum(res.Enum)
		if !found {
			fbModel = lsclient.ModelInfo{ModelEnum: res.Enum, Label: res.Label}
		}
		return stickDecision(eval, req, profile, fbModel, alias, "3p_google_fallback", true, true, fmt.Sprintf("%s %s (%s)", note, fbModel.Label, alias)), true
	}
	if eval.is3PExhausted() || (primBV != nil && (primBV.frozen || primBV.disabledAll || primBV.recent429s >= 2)) {
		if UsesVerifierReserve(req.QuotaClass, req.Role) && req.RequireStrictCrossFamily {
			return CascadeDecision{}, false, ErrStrictCrossFamilyExhausted
		}
		if dec, ok := fb3P("3P exhausted/disabled -> automatic equivalent-rank Google fallback"); ok {
			return dec, true, nil
		}
		return CascadeDecision{}, false, fmt.Errorf("3P quota exhausted and no healthy Google fallback model available")
	}
	if !UsesVerifierReserve(req.QuotaClass, req.Role) && primBV != nil && primBV.verifierReserveActive {
		if dec, ok := fb3P(fmt.Sprintf("%s at %.1f%% <= %.0f%% verifier reserve -> Google fallback", primBV.meta.BucketID, primBV.quotaPct, primBV.verifierReservePct)); ok {
			return dec, true, nil
		}
	}
	return CascadeDecision{}, false, nil
}

func tryResolveOpD(eval *cascadeEvalContext, req CascadeRequest, profile cascadeProfile, primModel lsclient.ModelInfo, primBV *cascadeBucketView) (CascadeDecision, bool) {
	if !primModel.Disabled || (primBV != nil && (eval.isBucketFrozenForFloor(primBV, profile.hardFloorPct) || primBV.recent429s >= 2)) {
		return CascadeDecision{}, false
	}
	prof := eval.prof
	primWeight := prof.modelWTUWeight(primModel.Label, primModel.ModelEnum, "")
	enumU := strings.ToUpper(strings.TrimSpace(primModel.ModelEnum))
	if e, ok := prof.lookupModelInfo(primModel); ok {
		enumU = strings.ToUpper(e.enum)
	}
	for _, subEnum := range prof.opDSubMap[enumU] {
		if sub, ok := eval.modelByEnum(subEnum); ok && !sub.Disabled && prof.modelWTUWeight(sub.Label, sub.ModelEnum, "") <= primWeight &&
			eval.isModelAvailableForQuotaClass(sub, req.QuotaClass, req.Role, profile.hardFloorPct, false, false) {
			alias := prof.canonicalAliasForModel(sub)
			return stickDecision(eval, req, profile, sub, alias, "op_d", true, false,
				fmt.Sprintf("Op D disabled substitution: %s disabled -> %s (%s)", primModel.Label, sub.Label, alias)), true
		}
	}
	primCP := prof.inferCheckpoint(primModel.Label, primModel.ModelEnum, "")
	if prof.primaryAnthCheckpoint != "" && strings.EqualFold(primCP, prof.primaryAnthCheckpoint) && allPrimaryAnthropicDisabled(eval) {
		ver := UsesVerifierReserve(req.QuotaClass, req.Role)
		eligible3P := primBV == nil || (ver && !primBV.frozen) || (!ver && !primBV.verifierReserveActive && (!primBV.quotaKnown || primBV.quotaPct > VerifierReservePct()))
		if eligible3P {
			fallbacks := prof.outageFBMap[enumU]
			if len(fallbacks) == 0 {
				defAnth := prof.resolveRefEnum(prof.cascadeProfileSpec("anthropic-verifier").DefaultPrimary)
				if defAnth != "" {
					fallbacks = prof.outageFBMap[strings.ToUpper(defAnth)]
				}
			}
			for _, fbEnum := range fallbacks {
				if fb, ok := eval.modelByEnum(fbEnum); ok && !fb.Disabled && eval.isModelAvailableForQuotaClass(fb, req.QuotaClass, req.Role, DefaultHardQuotaFloorPct, false, !ver) {
					alias := prof.canonicalAliasForModel(fb)
					return stickDecision(eval, req, profile, fb, alias, "op_d", true, false,
						fmt.Sprintf("Op D full primary-3P outage fallback -> %s (%s)", fb.Label, alias)), true
				}
			}
		}
	}
	return CascadeDecision{}, false
}

func tryResolveOpA(eval *cascadeEvalContext, req CascadeRequest, profile cascadeProfile, primModel lsclient.ModelInfo, primFound bool, primBV *cascadeBucketView) (CascadeDecision, bool) {
	visited := map[string]bool{}
	if primFound && primBV != nil {
		visited[primBV.meta.BucketID] = true
	}
	reason := "quota/availability spillover"
	if primFound && primModel.Disabled {
		reason = fmt.Sprintf("%s disabled", primModel.Label)
	} else if primBV != nil && primBV.recent429s >= 2 {
		reason = fmt.Sprintf("%s hit %d recent 429s", primBV.meta.BucketID, primBV.recent429s)
	} else if primBV != nil && primBV.quotaKnown {
		reason = fmt.Sprintf("%s at %.1f%% <= %.0f%% floor", primBV.meta.BucketID, primBV.quotaPct, profile.hardFloorPct)
	}
	for _, rung := range profile.opARungs {
		if strings.EqualFold(rung.enum, profile.primaryEnum) {
			continue
		}
		m, ok := eval.modelByEnum(rung.enum)
		if !ok || m.Disabled {
			continue
		}
		if bv := eval.bucketOfModel(m); bv != nil {
			if visited[bv.meta.BucketID] {
				continue
			}
			visited[bv.meta.BucketID] = true
		}
		if eval.isModelAvailableForQuotaClass(m, req.QuotaClass, req.Role, DefaultHardQuotaFloorPct, false, rung.overflowOnly) {
			return stickDecision(eval, req, profile, m, rung.alias, "op_a", true, false,
				fmt.Sprintf("Op A cross-bucket spillover (%s) -> %s (%s)", reason, m.Label, rung.alias)), true
		}
	}
	return CascadeDecision{}, false
}

// ResolveModelWithCascadeFromModels runs the pure unified Op D / Op A / Op B / Op C /
// Headroom x TTR / mid-lease stickiness cascade pipeline against models.
func ResolveModelWithCascadeFromModels(models []lsclient.ModelInfo, req CascadeRequest) (CascadeDecision, error) {
	effProfile := nonEmpty(strings.TrimSpace(req.ModelProfile), bucketsModelProfile(req.Buckets))
	if req.ModelProfile == "" && effProfile != "" {
		req.ModelProfile = effProfile
	}
	eval := buildCascadeEvalContextWithProfile(models, req.Buckets, req.Congestion, req.Now, effProfile)
	prof := eval.prof
	requestedTrim, effectiveTier := strings.TrimSpace(req.Requested), NormalizeCostTier(req.CostTier)
	isAuto := req.IsAuto || requestedTrim == "" || strings.EqualFold(requestedTrim, "auto")
	if strings.HasPrefix(strings.ToLower(requestedTrim), "auto:") {
		isAuto = true
		effectiveTier = nonEmpty(effectiveTier, NormalizeCostTier(strings.TrimPrefix(strings.ToLower(requestedTrim), "auto:")))
	}
	if EffectiveQuotaClass(req.QuotaClass, req.Role) == QuotaClassZeroToken && isAuto {
		return CascadeDecision{Operator: "zero_token", Note: "quota_class=zero_token: executable agent bypasses LLM model cascade"}, nil
	}
	if IsClaudeModelCatalog(models, effProfile) {
		return resolveClaudeCascade(models, req)
	}
	if IsOpenCodeModelCatalog(models, effProfile) {
		return resolveOpenCodeCascade(models, req)
	}
	if IsCursorModelCatalog(models, effProfile) {
		return resolveCursorCascade(models, req)
	}
	if !strings.EqualFold(effProfile, "cursor") && !strings.EqualFold(effProfile, "claude") && !strings.EqualFold(effProfile, "opencode") && isCodexModelCatalogWithProfile(models, prof) {
		return resolveCodexCascade(models, req)
	}
	if !isAuto && (!IsLiteCascadeQuery(requestedTrim) || req.StrictPin) && !req.AllowSpillover {
		if m, alias, ok := matchModelInCatalogWithProfile(models, requestedTrim, prof); ok {
			warn := ""
			if bv := eval.bucketOfModel(m); !UsesVerifierReserve(req.QuotaClass, req.Role) && bv != nil && bv.verifierReserveActive {
				warn = fmt.Sprintf("explicit worker pin %s targets %s at %.1f%% (<= %.0f%% verifier reserve)", alias, bv.meta.BucketID, bv.quotaPct, bv.verifierReservePct)
			}
			return decisionFromModel(eval, m, alias, "pinned", false, false, warn, ""), nil
		}
		if e, ok := prof.lookup(requestedTrim); ok {
			return decisionFromModel(eval, lsclient.ModelInfo{ModelEnum: e.enum, Label: e.label}, e.alias, "pinned", false, false, "", ""), nil
		}
		return CascadeDecision{}, fmt.Errorf("model %q not found in live catalog", requestedTrim)
	}

	profile := resolveCascadeProfile(req, eval, isAuto, effectiveTier)
	primModel, primFound := eval.modelByEnum(profile.primaryEnum)
	var primBV *cascadeBucketView
	if primFound {
		primBV = eval.bucketOfModel(primModel)
	}

	if dec, ok, err := tryResolve3P(eval, req, profile, primModel, primBV); err != nil {
		return CascadeDecision{}, err
	} else if ok {
		return dec, nil
	}
	if primFound {
		if dec, ok := tryResolveOpD(eval, req, profile, primModel, primBV); ok {
			return dec, nil
		}
	}
	primHardUnavailable := !primFound || primModel.Disabled || (primBV != nil && (eval.isBucketFrozenForFloor(primBV, profile.hardFloorPct) || primBV.recent429s >= 2))
	if primHardUnavailable && !profile.isAnthropic {
		if dec, ok := tryResolveOpA(eval, req, profile, primModel, primFound, primBV); ok {
			return dec, nil
		}
	}
	if !primFound {
		if e, ok := prof.lookup(profile.primaryEnum); ok {
			return decisionFromModel(eval, lsclient.ModelInfo{ModelEnum: e.enum, Label: e.label}, profile.primaryAlias, "primary", false, false, "", ""), nil
		}
		return CascadeDecision{}, fmt.Errorf("no eligible live model found for %q", req.Requested)
	}

	if !primHardUnavailable && !primModel.Disabled && primBV != nil {
		isGoogleWTUOffload := prof.isWTUOffloadBucket(primBV.meta.BucketID) ||
			(strings.EqualFold(primBV.meta.Family, "google") && strings.EqualFold(primBV.meta.Unit, "WTU"))
		quotaLow := !primBV.expired && primBV.quotaKnown && primBV.quotaPct <= WTUSoftOffloadPct()
		if profile.name == "complex-deep" && isGoogleWTUOffload && (quotaLow || req.EstCtxTokens >= DefaultWTUOffloadCtxTokens) {
			reason := fmt.Sprintf("est_ctx_tokens %d >= %d", req.EstCtxTokens, DefaultWTUOffloadCtxTokens)
			if quotaLow {
				reason = fmt.Sprintf("%s at %.1f%% <= %.0f%% soft offload", primBV.meta.BucketID, primBV.quotaPct, WTUSoftOffloadPct())
			}
			if best, alias, ok := selectBestFlashTrustPair(eval, req, prof.wtuOffloadRungs, true); ok {
				return stickDecision(eval, req, profile, best, alias, "wtu_soft_offload", true, false, fmt.Sprintf("WTU soft-offload (%s) -> %s (%s)", reason, best.Label, alias)), nil
			}
		}
		primRank := prof.inferCostRank(primModel.Label, primModel.ModelEnum, profile.primaryAlias)
		critOffloadPct := CriticalOffloadPct()
		if (profile.name == "critical" || profile.name == "complex-deep") &&
			primRank == 4 && prof.isProNextBucket(primBV.meta.BucketID) && !prof.isOrchestratorModel(profile.primaryEnum) &&
			!primBV.expired && primBV.quotaKnown && primBV.quotaPct > profile.hardFloorPct && primBV.quotaPct <= critOffloadPct {
			if best, alias, ok := selectBestFlashTrustPair(eval, req, prof.flashTrustRungs, true); ok {
				return stickDecision(eval, req, profile, best, alias, "orchestrator_offload", true, false,
					fmt.Sprintf("Critical offload (%s at %.1f%% <= %.0f%%) -> %s (%s)", primBV.meta.BucketID, primBV.quotaPct, critOffloadPct, best.Label, alias)), nil
			}
		}
		if !primBV.expired && strings.EqualFold(primBV.meta.Unit, "WTU") && primBV.quotaKnown && primBV.quotaPct > DefaultHardQuotaFloorPct && primBV.quotaPct <= DefaultWTUOpBFloorPct {
			primWeight := prof.modelWTUWeight(primModel.Label, primModel.ModelEnum, "")
			enumU := strings.ToUpper(strings.TrimSpace(primModel.ModelEnum))
			if e, ok := prof.lookupModelInfo(primModel); ok {
				enumU = strings.ToUpper(e.enum)
			}
			for _, candEnum := range prof.opBChainMap[enumU] {
				if cand, ok := eval.modelByEnum(candEnum); ok && !cand.Disabled && prof.modelWTUWeight(cand.Label, cand.ModelEnum, "") <= primWeight {
					alias := prof.canonicalAliasForModel(cand)
					return stickDecision(eval, req, profile, cand, alias, "op_b", true, false,
						fmt.Sprintf("Op B WTU soft throttle (%s at %.1f%% in 2%%..15%%) -> %s (%s)", primBV.meta.BucketID, primBV.quotaPct, cand.Label, alias)), nil
				}
			}
		}
	}

	if req.Congestion.Available && !req.Congestion.Stale && req.Congestion.IsDegraded(primModel.ModelEnum, primModel.Label) {
		primWeight := prof.modelWTUWeight(primModel.Label, primModel.ModelEnum, "")
		for _, rung := range profile.opCRungs {
			cand, ok := eval.modelByEnum(rung.enum)
			if !ok || strings.EqualFold(rung.enum, primModel.ModelEnum) ||
				!eval.isModelAvailableForQuotaClass(cand, req.QuotaClass, req.Role, DefaultHardQuotaFloorPct, true, rung.overflowOnly) {
				continue
			}
			candBV := eval.bucketOfModel(cand)
			if prof.modelWTUWeight(cand.Label, cand.ModelEnum, "") > primWeight && candBV != nil && !candBV.expired && candBV.quotaKnown && candBV.quotaPct <= DefaultUpWeight3PFloorPct {
				continue
			}
			if p, pok := req.Congestion.Lookup(cand.ModelEnum, cand.Label); (pok && p.DegradedArmShare >= DegradedArmShareThreshold) ||
				req.Congestion.PoolOverlap(primModel.ModelEnum, primModel.Label, cand.ModelEnum, cand.Label) >= PoolOverlapThreshold {
				continue
			}
			return stickDecision(eval, req, profile, cand, rung.alias, "op_c", true, false,
				fmt.Sprintf("Op C congestion reroute (%s degraded) -> %s (%s)", primModel.Label, cand.Label, rung.alias)), nil
		}
	}

	if profile.scoreEligible && primBV != nil && !primBV.expired && primBV.quotaKnown {
		primDegraded := req.Congestion.IsDegraded(primModel.ModelEnum, primModel.Label) || req.Congestion.Penalty(primModel.ModelEnum, primModel.Label) > 0 || primBV.recent429s > 0
		if !primDegraded && prof.isProNextBucket(primBV.meta.BucketID) && !primBV.resetAt.IsZero() &&
			primBV.resetAt.Sub(eval.now) <= DefaultExpiringPrimaryProtectHours*time.Hour &&
			primBV.quotaPct > CriticalOffloadPct() {
			return stickDecision(eval, req, profile, primModel, profile.primaryAlias, "primary", false, false, ""), nil
		}
		bestModel, bestAlias, bestIdx := primModel, profile.primaryAlias, 0
		primFull := fullBucketTasks(eval, primModel, req)
		bestScore := scoreCascadeCandidate(eval, primModel, 0, req, primFull, primBV.meta.BucketID)
		visited, sameBucketSkipped := map[string]bool{primBV.meta.BucketID: true}, 0
		primIsNext := prof.isNextModelBucket(primBV.meta.BucketID)
		leadMargin := NextLeadMarginPct()
		softFloor := SoftQuotaFloorPct()
		clampHorizonHours := func(resetAt time.Time) float64 {
			if resetAt.IsZero() {
				return DefaultUrgencyHorizonHours
			}
			return max(0.25, min(DefaultUrgencyHorizonHours, resetAt.Sub(eval.now).Hours()))
		}
		primHours := clampHorizonHours(primBV.resetAt)
		primPace := primBV.quotaPct / primHours
		for idx := 1; idx < len(profile.opARungs); idx++ {
			rung := profile.opARungs[idx]
			cand, ok := eval.modelByEnum(rung.enum)
			candBV := eval.bucketOfModel(cand)
			if rung.overflowOnly || strings.EqualFold(rung.enum, primModel.ModelEnum) || !ok || cand.Disabled || candBV == nil || visited[candBV.meta.BucketID] {
				if ok && candBV != nil && strings.EqualFold(candBV.meta.BucketID, primBV.meta.BucketID) {
					sameBucketSkipped++
				}
				continue
			}
			visited[candBV.meta.BucketID] = true
			if !strings.EqualFold(candBV.meta.Family, "google") || req.Congestion.IsDegraded(cand.ModelEnum, cand.Label) {
				continue
			}
			candIsNext := prof.isNextModelBucket(candBV.meta.BucketID)
			candIsSec := prof.isSecondaryGoogleBucket(candBV.meta.BucketID)
			// Next buckets accept promoted traffic all the way down to the 2% hard floor;
			// Secondary buckets preserve their ~2% lead buffer during Step-7 pacing.
			candFloor, candRequireSoft := DefaultHardQuotaFloorPct, true
			if candIsNext {
				candRequireSoft = false
			} else if candIsSec {
				candFloor, candRequireSoft = DefaultSecondaryScoreFloorPct, false
			}
			if !eval.isModelAvailableForQuotaClass(cand, req.QuotaClass, req.Role, candFloor, candRequireSoft, false) {
				continue
			}
			// Guard 1: Never let a Secondary bucket steal off a healthy Next bucket
			// unless Secondary has strictly more remaining quota than Next + NextLeadMarginPct (~2%),
			// or is expiring soon (<= DefaultExpiringUrgencyHours) above SoftQuotaFloorPct with >= 1.5x burn pace.
			if primIsNext && candIsSec && !primDegraded && candBV.quotaKnown && candBV.quotaPct <= primBV.quotaPct+leadMargin {
				candHours := clampHorizonHours(candBV.resetAt)
				candPace := max(0.0, candBV.quotaPct-leadMargin) / candHours
				expiringBypass := !candBV.resetAt.IsZero() && candHours <= DefaultExpiringUrgencyHours &&
					candBV.quotaPct > softFloor && candPace >= primPace*1.5
				if !expiringBypass {
					continue
				}
			}
			// Guard 2: Do not downgrade healthy Pro Next onto Flash Next when Pro Next has >= Flash Next %.
			if prof.isProNextBucket(primBV.meta.BucketID) && prof.isFlashNextBucket(candBV.meta.BucketID) && !primDegraded && candBV.quotaKnown && candBV.quotaPct <= primBV.quotaPct {
				continue
			}
			// Guard 3: When NoWidthDowngrade is set (e.g. multi-file concurrency tasks),
			// do not let Headroom x TTR scoring demote a healthy R3/R4 primary below R3.
			if req.NoWidthDowngrade && !primDegraded && (!primBV.quotaKnown || primBV.quotaPct > softFloor) {
				primRank := prof.inferCostRank(primModel.Label, primModel.ModelEnum, profile.primaryAlias)
				candRank := prof.inferCostRank(cand.Label, cand.ModelEnum, rung.alias)
				if primRank >= 3 && candRank < 3 {
					continue
				}
			}
			if s := scoreCascadeCandidate(eval, cand, max(1, idx-sameBucketSkipped), req, primFull, primBV.meta.BucketID); s > bestScore {
				bestScore, bestModel, bestAlias, bestIdx = s, cand, rung.alias, idx
			}
		}
		if bestIdx > 0 {
			return stickDecision(eval, req, profile, bestModel, bestAlias, "score", true, false,
				fmt.Sprintf("Headroom x TTR scoring promoted %s (%s) over %s", bestModel.Label, bestAlias, primModel.Label)), nil
		}
	}
	return stickDecision(eval, req, profile, primModel, profile.primaryAlias, "primary", false, false, ""), nil
}

func allPrimaryAnthropicDisabled(e *cascadeEvalContext) bool {
	if e == nil || e.prof == nil || len(e.prof.anthVerifierLadder) == 0 {
		return false
	}
	return !slices.ContainsFunc(e.prof.anthVerifierLadder, func(step anthVerifierStep) bool {
		m, ok := e.modelByEnum(step.enum)
		return ok && !m.Disabled
	})
}

// ResolveModelWithCascade resolves a model request through the unified cascade
// pipeline using the live Language Server catalog.
func ResolveModelWithCascade(ctx context.Context, ls lsclient.API, req CascadeRequest) (CascadeDecision, error) {
	if strings.TrimSpace(req.ModelProfile) == "" {
		req.ModelProfile = nonEmpty(driverModelProfile(ls), bucketsModelProfile(req.Buckets))
	}
	if ls != nil {
		if models, err := ls.GetModels(ctx); err == nil && len(models) > 0 {
			if req.Buckets != nil {
				if req.ModelProfile != "" && req.Buckets.ModelProfile() == "" {
					req.Buckets.SetModelProfile(req.ModelProfile)
				}
				req.Buckets.UpdateFromModels(models)
			}
			return ResolveModelWithCascadeFromModels(models, req)
		}
		target := strings.TrimSpace(req.Requested)
		if target == "" || strings.EqualFold(target, "auto") || strings.HasPrefix(strings.ToLower(target), "auto:") {
			tier := NormalizeCostTier(req.CostTier)
			if strings.HasPrefix(strings.ToLower(target), "auto:") && tier == "" {
				tier = NormalizeCostTier(strings.TrimPrefix(strings.ToLower(target), "auto:"))
			}
			switch strings.ToLower(strings.TrimSpace(req.ModelProfile)) {
			case "claude":
				switch tier {
				case CostTierTrivial:
					target = DefaultClaudeEscalationLadder[0]
				case CostTierComplex, CostTierCritical:
					target = DefaultClaudeEscalationLadder[2]
				default:
					target = DefaultClaudeEscalationLadder[1]
				}
			case "opencode":
				switch tier {
				case CostTierTrivial:
					target = DefaultOpenCodeEscalationLadder[0]
				case CostTierComplex:
					target = DefaultOpenCodeEscalationLadder[2]
				case CostTierCritical:
					target = DefaultOpenCodeEscalationLadder[3]
				default:
					target = DefaultOpenCodeEscalationLadder[1]
				}
			case "cursor":
				switch tier {
				case CostTierTrivial:
					target = DefaultCursorEscalationLadder[0]
				case CostTierComplex:
					target = DefaultCursorEscalationLadder[2]
				case CostTierCritical:
					target = DefaultCursorEscalationLadder[3]
				default:
					target = DefaultCursorEscalationLadder[1]
				}
			default:
				target = resolveAutoModel(req.Role, req.WorkerWidth, 0, tier)
			}
		}
		res, rErr := ls.ResolveModel(ctx, target)
		if rErr != nil {
			return CascadeDecision{}, rErr
		}
		return decisionFromModel(nil, lsclient.ModelInfo{ModelEnum: res.Enum, Label: res.Label}, canonicalAliasForEnum(res.Enum), "fallback_rpc", false, false, res.Warning, ""), nil
	}
	if req.Buckets != nil {
		if snap := req.Buckets.ModelsSnapshot(); len(snap) > 0 {
			return ResolveModelWithCascadeFromModels(snap, req)
		}
	}
	return ResolveModelWithCascadeFromModels(nil, req)
}

// Vertical Capability Escalation (SelectNextVerticalRung)
type VerticalEscalationRequest struct {
	CurrentEnum              string
	CurrentLabel             string
	CurrentRequested         string
	Role                     string
	QuotaClass               string
	ModelProfile             string
	MaxRank                  int
	JumpToCeiling            bool
	RequireStrictCrossFamily bool
	AvoidCheckpoints         []string
	CustomLadder             []string
	Models                   []lsclient.ModelInfo
	Buckets                  *BucketQuotaController
	Congestion               CongestionSnapshot
}

// SelectNextVerticalRung picks the next healthy higher-capability model rung.
func SelectNextVerticalRung(req VerticalEscalationRequest) (alias, enum, label, family, note string, fallbackFrom3P, ok bool) {
	effProfile := nonEmpty(strings.TrimSpace(req.ModelProfile), bucketsModelProfile(req.Buckets))
	if req.ModelProfile == "" && effProfile != "" {
		req.ModelProfile = effProfile
	}
	hasCatalog := len(req.Models) > 0
	curEnum, curLabel, curReq := strings.TrimSpace(req.CurrentEnum), strings.TrimSpace(req.CurrentLabel), strings.TrimSpace(req.CurrentRequested)
	idSeed := nonEmpty(curEnum, nonEmpty(curLabel, curReq))
	if len(req.CustomLadder) > 0 && slices.Equal(req.CustomLadder, DefaultClaudeEscalationLadder) {
		return selectNextClaudeVerticalRung(req)
	}
	if len(req.CustomLadder) > 0 && slices.Equal(req.CustomLadder, DefaultOpenCodeEscalationLadder) {
		return selectNextOpenCodeVerticalRung(req)
	}
	if len(req.CustomLadder) > 0 && slices.Equal(req.CustomLadder, DefaultCursorEscalationLadder) {
		return selectNextCursorVerticalRung(req)
	}
	claudeCustom := len(req.CustomLadder) == 0 ||
		isDefaultEscalationLadder(req.CustomLadder) ||
		(!slices.ContainsFunc(req.CustomLadder, hasNonClaudeModelMarker) && slices.ContainsFunc(req.CustomLadder, IsClaudeModelID))
	if claudeCustom && (IsClaudeModelCatalog(req.Models, effProfile) ||
		(!hasCatalog && (strings.EqualFold(effProfile, "claude") || (effProfile == "" && IsClaudeModelID(idSeed))))) {
		return selectNextClaudeVerticalRung(req)
	}
	openCodeCustom := len(req.CustomLadder) == 0 ||
		isDefaultEscalationLadder(req.CustomLadder) ||
		slices.ContainsFunc(req.CustomLadder, IsOpenCodeModelID)
	if openCodeCustom && (IsOpenCodeModelCatalog(req.Models, effProfile) ||
		(!hasCatalog && (strings.EqualFold(effProfile, "opencode") || (effProfile == "" && IsOpenCodeModelID(idSeed))))) {
		return selectNextOpenCodeVerticalRung(req)
	}
	if IsCursorModelCatalog(req.Models, effProfile) ||
		(!hasCatalog && (strings.EqualFold(effProfile, "cursor") || (effProfile == "" && IsCursorModelID(idSeed)))) {
		return selectNextCursorVerticalRung(req)
	}
	if !strings.EqualFold(effProfile, "cursor") && !strings.EqualFold(effProfile, "claude") && !strings.EqualFold(effProfile, "opencode") &&
		(IsCodexModelCatalog(req.Models) || (!hasCatalog && isCodexModelRef(curEnum, curLabel, curReq))) {
		return selectNextCodexVerticalRung(req)
	}
	eval := buildCascadeEvalContextWithProfile(req.Models, req.Buckets, req.Congestion, time.Time{}, effProfile)
	prof := eval.prof
	if curEnum == "" && curReq != "" {
		if e, found := prof.lookup(curReq); found {
			curEnum, curLabel = e.enum, nonEmpty(curLabel, e.label)
		}
	}
	curRank := prof.inferCostRank(curLabel, curEnum, curReq)
	curFam := prof.autoEnrollModel(lsclient.ModelInfo{ModelEnum: curEnum, Label: curLabel}).family
	if curFam == "other" && curReq != "" {
		curFam = inferModelFamily(curLabel, curEnum, curReq)
	}
	maxRank := 4
	if req.MaxRank > 0 && req.MaxRank < maxRank {
		maxRank = req.MaxRank
	}
	isAvailable := func(en string, overflowOnly bool) (lsclient.ModelInfo, bool) {
		if !hasCatalog {
			if e, found := prof.lookup(en); found {
				return lsclient.ModelInfo{ModelEnum: e.enum, Label: e.label}, true
			}
			return lsclient.ModelInfo{}, false
		}
		m, found := eval.modelByEnum(en)
		return m, found && eval.isModelAvailableForQuotaClass(m, req.QuotaClass, req.Role, DefaultHardQuotaFloorPct, false, overflowOnly)
	}
	isHealthy := func(m lsclient.ModelInfo) bool { return !req.Congestion.IsDegraded(m.ModelEnum, m.Label) }
	pickGoogle := func(enums []string, wantHealthy bool) (lsclient.ModelInfo, string, bool) {
		for _, en := range enums {
			if m, avail := isAvailable(en, false); avail && !strings.EqualFold(en, curEnum) && (!wantHealthy || isHealthy(m)) {
				return m, prof.canonicalAliasForModel(m), true
			}
		}
		return lsclient.ModelInfo{}, "", false
	}
	pickAnthPeers := func(peers []string, overflowOnly, needHealthy bool) (lsclient.ModelInfo, string, bool) {
		for _, en := range peers {
			if m, avail := isAvailable(en, overflowOnly); avail && (!needHealthy || isHealthy(m)) {
				return m, prof.canonicalAliasForModel(m), true
			}
		}
		return lsclient.ModelInfo{}, "", false
	}
	try3PFallback := func(phase string) (string, string, string, string, string, bool, bool) {
		if curFam != "anthropic" || !hasCatalog || !eval.is3PExhausted() {
			return "", "", "", "", "", false, false
		}
		targetRank := min(curRank, maxRank)
		if req.JumpToCeiling {
			targetRank = maxRank
		}
		if res, fbAlias, found := GoogleFallbackFor3P(targetRank, req.AvoidCheckpoints, req.Models, req.Buckets, req.Congestion); found {
			if prof.inferCostRank(res.Label, res.Enum, fbAlias) <= maxRank {
				return fbAlias, res.Enum, res.Label, "google", fmt.Sprintf("3P exhausted during %s -> equivalent-rank Google fallback %s (%s)", phase, res.Label, fbAlias), true, true
			}
		}
		if req.JumpToCeiling && targetRank != min(curRank, maxRank) {
			if res, fbAlias, found := GoogleFallbackFor3P(min(curRank, maxRank), req.AvoidCheckpoints, req.Models, req.Buckets, req.Congestion); found && prof.inferCostRank(res.Label, res.Enum, fbAlias) <= maxRank {
				return fbAlias, res.Enum, res.Label, "google", fmt.Sprintf("3P exhausted during %s -> equivalent-rank Google fallback %s (%s)", phase, res.Label, fbAlias), true, true
			}
		}
		return "", "", "", "", "", false, false
	}

	if len(req.CustomLadder) > 0 {
		startIdx, matchedCur := 0, false
		for i, rung := range req.CustomLadder {
			rEnum, rLabel, _, _, known := CanonicalModelSpec(rung)
			if strings.EqualFold(strings.TrimSpace(rung), curReq) || (known && ((curEnum != "" && strings.EqualFold(rEnum, curEnum)) || (curLabel != "" && strings.EqualFold(rLabel, curLabel)))) {
				startIdx, matchedCur = i+1, true
				break
			}
		}
		var fb *[4]string
		if req.JumpToCeiling {
			for i := len(req.CustomLadder) - 1; i >= startIdx; i-- {
				rung := strings.TrimSpace(req.CustomLadder[i])
				if rung == "" {
					continue
				}
				nEnum, nLabel, nFam, nRank, known := resolveModelOrInfer(rung)
				if (curEnum != "" && strings.EqualFold(nEnum, curEnum)) || (!matchedCur && nRank <= curRank) || (req.MaxRank > 0 && nRank > req.MaxRank) {
					continue
				}
				m, avail := isAvailable(nEnum, !UsesVerifierReserve(req.QuotaClass, req.Role) && nFam == "anthropic")
				if !avail {
					if hasCatalog || known {
						continue
					}
					m = lsclient.ModelInfo{ModelEnum: nEnum, Label: nLabel}
				}
				m.Label = nonEmpty(m.Label, nLabel)
				if isHealthy(m) {
					return rung, m.ModelEnum, m.Label, nFam, "jump-to-ceiling escalation on custom ladder -> " + rung, false, true
				}
				if fb == nil {
					fb = &[4]string{rung, m.ModelEnum, m.Label, nFam}
				}
			}
			if fb != nil {
				return fb[0], fb[1], fb[2], fb[3], "jump-to-ceiling escalation on custom ladder (degraded fallback) -> " + fb[0], false, true
			}
			return "", "", "", "", "", false, false
		}
		for _, raw := range req.CustomLadder[startIdx:] {
			rung := strings.TrimSpace(raw)
			if rung == "" {
				continue
			}
			nEnum, nLabel, nFam, nRank, known := resolveModelOrInfer(rung)
			if (curEnum != "" && strings.EqualFold(nEnum, curEnum)) || (!matchedCur && nRank <= curRank) || (req.MaxRank > 0 && nRank > req.MaxRank) {
				continue
			}
			m, avail := isAvailable(nEnum, !UsesVerifierReserve(req.QuotaClass, req.Role) && nFam == "anthropic")
			if !avail {
				if hasCatalog || known {
					continue
				}
				m = lsclient.ModelInfo{ModelEnum: nEnum, Label: nLabel}
			}
			m.Label = nonEmpty(m.Label, nLabel)
			if isHealthy(m) {
				return rung, m.ModelEnum, m.Label, nFam, "vertical escalation on custom ladder -> " + rung, false, true
			}
			if fb == nil {
				fb = &[4]string{rung, m.ModelEnum, m.Label, nFam}
			}
		}
		if fb != nil {
			return fb[0], fb[1], fb[2], fb[3], "vertical escalation on custom ladder (degraded fallback) -> " + fb[0], false, true
		}
		return "", "", "", "", "", false, false
	}

	if UsesVerifierReserve(req.QuotaClass, req.Role) {
		if curFam == "anthropic" {
			if hasCatalog && eval.is3PExhausted() {
				if req.RequireStrictCrossFamily {
					return "", "", "", "", ErrStrictCrossFamilyExhausted.Error(), false, false
				}
				return try3PFallback("verifier escalation")
			}
			ladder := prof.anthVerifierLadder
			start := len(ladder)
			for i, step := range ladder {
				if strings.EqualFold(step.enum, curEnum) {
					start = i + 1
					break
				}
				if step.rank > curRank && start == len(ladder) {
					start = i
				}
			}
			if req.JumpToCeiling {
				var fb *[4]string
				for i := len(ladder) - 1; i >= start; i-- {
					step := ladder[i]
					if req.MaxRank > 0 && step.rank > req.MaxRank {
						continue
					}
					var peerEnums []string
					for _, p := range prof.opCMap[strings.ToUpper(step.enum)] {
						peerEnums = append(peerEnums, p.enum)
					}
					if m, avail := isAvailable(step.enum, false); avail {
						if isHealthy(m) {
							return step.alias, m.ModelEnum, m.Label, "anthropic", "verifier jump-to-ceiling escalation -> " + step.alias, false, true
						}
						if bv := eval.bucketOfModel(m); bv == nil || !bv.quotaKnown || bv.quotaPct > DefaultUpWeight3PFloorPct {
							if pm, pal, pok := pickAnthPeers(peerEnums, false, true); pok {
								return pal, pm.ModelEnum, pm.Label, "anthropic", "verifier jump-to-ceiling escalation (3P degraded, > 40%) -> " + pal, false, true
							}
						}
						if fb == nil {
							fb = &[4]string{step.alias, m.ModelEnum, m.Label, "verifier jump-to-ceiling escalation (degraded fallback) -> " + step.alias}
						}
						continue
					}
					if hasCatalog && allPrimaryAnthropicDisabled(eval) {
						if pm, pal, pok := pickAnthPeers(peerEnums, false, true); pok {
							return pal, pm.ModelEnum, pm.Label, "anthropic", "verifier jump-to-ceiling escalation (3P primary outage) -> " + pal, false, true
						}
						if fb == nil {
							if pm, pal, pok := pickAnthPeers(peerEnums, false, false); pok {
								fb = &[4]string{pal, pm.ModelEnum, pm.Label, "verifier jump-to-ceiling escalation (3P primary outage, degraded fallback) -> " + pal}
							}
						}
					}
				}
				if fb != nil {
					return fb[0], fb[1], fb[2], "anthropic", fb[3], false, true
				}
				return "", "", "", "", "", false, false
			}
			for _, step := range ladder[start:] {
				if req.MaxRank > 0 && step.rank > req.MaxRank {
					continue
				}
				var peerEnums []string
				for _, p := range prof.opCMap[strings.ToUpper(step.enum)] {
					peerEnums = append(peerEnums, p.enum)
				}
				if m, avail := isAvailable(step.enum, false); avail {
					if bv := eval.bucketOfModel(m); !isHealthy(m) && (bv == nil || !bv.quotaKnown || bv.quotaPct > DefaultUpWeight3PFloorPct) {
						if pm, pal, pok := pickAnthPeers(peerEnums, false, true); pok {
							return pal, pm.ModelEnum, pm.Label, "anthropic", "verifier vertical escalation (3P degraded, > 40%) -> " + pal, false, true
						}
					}
					return step.alias, m.ModelEnum, m.Label, "anthropic", "verifier vertical escalation -> " + step.alias, false, true
				}
				if hasCatalog && allPrimaryAnthropicDisabled(eval) {
					if pm, pal, pok := pickAnthPeers(peerEnums, false, false); pok {
						return pal, pm.ModelEnum, pm.Label, "anthropic", "verifier vertical escalation (3P primary outage) -> " + pal, false, true
					}
				}
			}
			return "", "", "", "", "", false, false
		}
		// Rank-4 non-ProNext Google verifier (e.g. secondary flash_trust) can step up to ProNext.
		curEntry, curKnown := prof.lookupAny(curEnum, curLabel, curReq)
		proNextVerifierEnums := func() []string {
			var out []string
			for _, en := range prof.googleByRank[4] {
				if e, ok := prof.entryByUpperEnum[strings.ToUpper(en)]; ok && prof.isProNextBucket(e.bucketID) {
					if prof.isOrchestratorModel(en) {
						out = append([]string{en}, out...)
					} else {
						out = append(out, en)
					}
				}
			}
			return out
		}
		if req.JumpToCeiling {
			proNextEnums := proNextVerifierEnums()
			for _, wh := range []bool{true, false} {
				for r := maxRank; r >= max(2, curRank); r-- {
					if r == 4 && (curRank < 4 || (curKnown && !prof.isProNextBucket(curEntry.bucketID))) {
						if m, al, found := pickGoogle(proNextEnums, wh); found {
							return al, m.ModelEnum, m.Label, "google", "google verifier jump-to-ceiling escalation -> " + al, false, true
						}
					}
					if r <= curRank {
						continue
					}
					if m, al, found := pickGoogle(prof.googleByRank[r], wh); found {
						return al, m.ModelEnum, m.Label, "google", "google verifier jump-to-ceiling escalation -> " + al, false, true
					}
				}
			}
			return "", "", "", "", "", false, false
		}
		if curRank == 4 && curKnown && !prof.isProNextBucket(curEntry.bucketID) && (req.MaxRank == 0 || req.MaxRank >= 4) {
			proNextEnums := proNextVerifierEnums()
			for _, wh := range []bool{true, false} {
				if m, al, found := pickGoogle(proNextEnums, wh); found {
					return al, m.ModelEnum, m.Label, "google", "google verifier escalation -> " + al, false, true
				}
			}
		}
		for _, r := range []int{2, 3, 4} {
			if r <= curRank || r > maxRank {
				continue
			}
			for _, wh := range []bool{true, false} {
				if m, al, found := pickGoogle(prof.googleByRank[r], wh); found {
					return al, m.ModelEnum, m.Label, "google", "google verifier escalation -> " + al, false, true
				}
			}
		}
		return "", "", "", "", "", false, false
	}

	if al, en, lb, fm, nt, fb, found := try3PFallback("worker escalation"); found {
		return al, en, lb, fm, nt, fb, true
	}
	if !req.JumpToCeiling && curRank == 1 && hasCatalog && (req.MaxRank == 0 || req.MaxRank >= 2) {
		if curM, found := eval.modelByEnum(curEnum); found {
			curBV := eval.bucketOfModel(curM)
			if curM.Disabled || (curBV != nil && eval.isBucketFrozenForFloor(curBV, LiteQuotaFloorPct())) {
				if m, al, found2 := pickGoogle(prof.googleByRank[2], true); found2 {
					return al, m.ModelEnum, m.Label, "google", "R1 Flash Lite <=5% quota -> Op A bridge to " + al, false, true
				}
			}
		}
	}
	if req.JumpToCeiling {
		for r := maxRank; r >= max(2, curRank+1); r-- {
			if m, al, found := pickGoogle(prof.googleByRank[r], true); found {
				return al, m.ModelEnum, m.Label, "google", fmt.Sprintf("worker jump-to-ceiling escalation R%d->R%d -> %s", curRank, r, al), false, true
			}
			if hasCatalog {
				if m, al, ok := pickAnthPeers(prof.anthPrimaryByRank[r], true, true); ok {
					return al, m.ModelEnum, m.Label, "anthropic", fmt.Sprintf("worker jump-to-ceiling escalation R%d->R%d (all Google R%d unavailable, 3P > 40%% overflow) -> %s", curRank, r, r, al), false, true
				}
				if _, _, anyAnth := pickAnthPeers(prof.anthPrimaryByRank[r], true, false); anyAnth {
					if fm, al, ok := pickAnthPeers(prof.anthPeerByRank[r], true, true); ok {
						return al, fm.ModelEnum, fm.Label, "anthropic", fmt.Sprintf("worker jump-to-ceiling escalation R%d->R%d (3P > 40%% congestion peer) -> %s", curRank, r, al), false, true
					}
				}
			}
		}
		for r := maxRank; r >= max(2, curRank+1); r-- {
			if m, al, found := pickGoogle(prof.googleByRank[r], false); found {
				return al, m.ModelEnum, m.Label, "google", fmt.Sprintf("worker jump-to-ceiling escalation R%d->R%d (degraded fallback) -> %s", curRank, r, al), false, true
			}
		}
		if curFam == "anthropic" && curRank == 4 && maxRank >= 4 {
			for i, step := range prof.anthVerifierLadder {
				if strings.EqualFold(step.enum, curEnum) && i+1 < len(prof.anthVerifierLadder) {
					var fb struct {
						alias string
						m     lsclient.ModelInfo
					}
					for j := len(prof.anthVerifierLadder) - 1; j > i; j-- {
						next := prof.anthVerifierLadder[j]
						if next.rank > maxRank {
							continue
						}
						if m, avail := isAvailable(next.enum, true); avail {
							if isHealthy(m) {
								return next.alias, m.ModelEnum, m.Label, "anthropic", "worker jump-to-ceiling escalation to " + next.alias + " ceiling", false, true
							}
							if fb.alias == "" {
								fb.alias, fb.m = next.alias, m
							}
						}
					}
					if fb.alias != "" {
						return fb.alias, fb.m.ModelEnum, fb.m.Label, "anthropic", "worker jump-to-ceiling escalation to " + fb.alias + " ceiling (degraded fallback)", false, true
					}
					break
				}
			}
		}
		return "", "", "", "", "", false, false
	}
	for r := max(2, curRank+1); r <= maxRank; r++ {
		if m, al, found := pickGoogle(prof.googleByRank[r], true); found {
			return al, m.ModelEnum, m.Label, "google", fmt.Sprintf("worker vertical escalation R%d->R%d -> %s", curRank, r, al), false, true
		}
		if hasCatalog {
			if m, al, ok := pickAnthPeers(prof.anthPrimaryByRank[r], true, true); ok {
				return al, m.ModelEnum, m.Label, "anthropic", fmt.Sprintf("worker vertical escalation R%d->R%d (all Google R%d unavailable, 3P > 40%% overflow) -> %s", curRank, r, r, al), false, true
			}
			if _, _, anyAnth := pickAnthPeers(prof.anthPrimaryByRank[r], true, false); anyAnth {
				if fm, al, ok := pickAnthPeers(prof.anthPeerByRank[r], true, true); ok {
					return al, fm.ModelEnum, fm.Label, "anthropic", fmt.Sprintf("worker vertical escalation R%d->R%d (3P > 40%% congestion peer) -> %s", curRank, r, al), false, true
				}
			}
		}
		if m, al, found := pickGoogle(prof.googleByRank[r], false); found {
			return al, m.ModelEnum, m.Label, "google", fmt.Sprintf("worker vertical escalation R%d->R%d (degraded fallback) -> %s", curRank, r, al), false, true
		}
	}
	if curFam == "anthropic" && curRank == 4 && maxRank >= 4 {
		for i, step := range prof.anthVerifierLadder {
			if strings.EqualFold(step.enum, curEnum) && i+1 < len(prof.anthVerifierLadder) {
				next := prof.anthVerifierLadder[i+1]
				if m, avail := isAvailable(next.enum, true); avail {
					return next.alias, m.ModelEnum, m.Label, "anthropic", "worker escalation to " + next.alias + " ceiling", false, true
				}
				break
			}
		}
	}
	return "", "", "", "", "", false, false
}

func selectBestFlashTrustPair(eval *cascadeEvalContext, req CascadeRequest, pair []cascadeRung, requireAboveSoft bool) (lsclient.ModelInfo, string, bool) {
	if eval == nil || len(pair) == 0 {
		return lsclient.ModelInfo{}, "", false
	}
	prof := eval.prof
	var primFull float64
	primBid := ""
	for _, r := range pair {
		if m, ok := eval.modelByEnum(r.enum); ok {
			primFull = fullBucketTasks(eval, m, req)
			if bv := eval.bucketOfModel(m); bv != nil {
				primBid = bv.meta.BucketID
			}
			break
		}
	}
	var best lsclient.ModelInfo
	bestAlias, bestScore, found := "", -1e9, false
	for _, r := range pair {
		m, ok := eval.modelByEnum(r.enum)
		if !ok || m.Disabled || req.Congestion.IsDegraded(m.ModelEnum, m.Label) {
			continue
		}
		candFloor, candSoft := DefaultHardQuotaFloorPct, requireAboveSoft
		if bv := eval.bucketOfModel(m); requireAboveSoft && bv != nil {
			if prof.isNextModelBucket(bv.meta.BucketID) {
				candSoft = false
			} else if prof.isSecondaryGoogleBucket(bv.meta.BucketID) {
				candFloor, candSoft = DefaultSecondaryScoreFloorPct, false
			}
		}
		if !eval.isModelAvailableForQuotaClass(m, req.QuotaClass, req.Role, candFloor, candSoft, false) {
			continue
		}
		score := scoreCascadeCandidate(eval, m, 0, req, primFull, primBid)
		if bv := eval.bucketOfModel(m); bv != nil && prof.isNextModelBucket(bv.meta.BucketID) {
			score += DefaultSecondaryToNextBonus
		}
		if !found || score > bestScore {
			best, bestAlias, bestScore, found = m, r.alias, score, true
		}
	}
	return best, bestAlias, found
}

// Top-Down Lifecycle Intelligence Annealing (SelectNextAnnealRung)
type AnnealingRequest struct {
	CurrentEnum    string
	CurrentLabel   string
	InitialModel   string
	Role           string
	QuotaClass     string
	ModelProfile   string
	WarmLease      bool
	ReadOnly       bool
	TaskCostTier   string
	EstCtxTokens   int
	AnnealStep     int
	MaxAnnealSteps int
	AllowLiteFloor bool
	Models         []lsclient.ModelInfo
	Buckets        *BucketQuotaController
	Congestion     CongestionSnapshot
}

// SelectNextAnnealRung picks the next downward model rung along the Google
// call-metered Flash Trust ladder while preserving cross-family verifiers and
// enforcing the Rank-2 warm-lease floor.
func SelectNextAnnealRung(req AnnealingRequest) (alias, enum, label, family, note string, ok bool) {
	if EffectiveQuotaClass(req.QuotaClass, req.Role) == QuotaClassZeroToken ||
		UsesVerifierReserve(req.QuotaClass, req.Role) ||
		(req.MaxAnnealSteps > 0 && req.AnnealStep >= req.MaxAnnealSteps) {
		return "", "", "", "", "", false
	}
	models := req.Models
	if len(models) == 0 && req.Buckets != nil {
		models = req.Buckets.ModelsSnapshot()
	}
	effProfile := nonEmpty(strings.TrimSpace(req.ModelProfile), bucketsModelProfile(req.Buckets))
	if req.ModelProfile == "" && effProfile != "" {
		req.ModelProfile = effProfile
	}
	curEnum, curLabel := strings.TrimSpace(req.CurrentEnum), strings.TrimSpace(req.CurrentLabel)
	idSeed := nonEmpty(curEnum, nonEmpty(curLabel, req.InitialModel))
	if IsClaudeModelCatalog(models, effProfile) ||
		(len(models) == 0 && (strings.EqualFold(effProfile, "claude") || (effProfile == "" && IsClaudeModelID(idSeed)))) {
		return selectNextClaudeAnnealRung(req, models)
	}
	if IsOpenCodeModelCatalog(models, effProfile) ||
		(len(models) == 0 && (strings.EqualFold(effProfile, "opencode") || (effProfile == "" && IsOpenCodeModelID(idSeed)))) {
		return selectNextOpenCodeAnnealRung(req, models)
	}
	if IsCursorModelCatalog(models, effProfile) ||
		(len(models) == 0 && (strings.EqualFold(effProfile, "cursor") || (effProfile == "" && IsCursorModelID(idSeed)))) {
		return selectNextCursorAnnealRung(req, models)
	}
	if !strings.EqualFold(effProfile, "cursor") && !strings.EqualFold(effProfile, "claude") && !strings.EqualFold(effProfile, "opencode") &&
		(IsCodexModelCatalog(models) || (len(models) == 0 && isCodexModelRef(curEnum, curLabel, req.InitialModel))) {
		return selectNextCodexAnnealRung(req, models)
	}
	eval := buildCascadeEvalContextWithProfile(models, req.Buckets, req.Congestion, time.Time{}, effProfile)
	prof := eval.prof
	if curEnum == "" && curLabel != "" {
		if e, found := prof.lookup(curLabel); found {
			curEnum, curLabel = e.enum, e.label
		}
	}
	curRank := prof.inferCostRank(curLabel, curEnum, "")
	if curRank <= 1 {
		return "", "", "", "", "", false
	}
	cascReq := CascadeRequest{Role: req.Role, QuotaClass: req.QuotaClass, WarmLease: req.WarmLease, EstCtxTokens: req.EstCtxTokens, Buckets: req.Buckets, ModelProfile: effProfile, Congestion: req.Congestion, Now: eval.now}
	curDisplay := nonEmpty(nonEmpty(curLabel, curEnum), nonEmpty(req.InitialModel, "current"))
	pickPool := func(rungs []cascadeRung) (lsclient.ModelInfo, string, bool) {
		if len(rungs) == 0 {
			return lsclient.ModelInfo{}, "", false
		}
		if len(models) == 0 {
			if e, known := prof.lookup(rungs[0].enum); known {
				return lsclient.ModelInfo{ModelEnum: e.enum, Label: e.label}, rungs[0].alias, true
			}
			return lsclient.ModelInfo{}, "", false
		}
		for _, aboveSoft := range []bool{true, false} {
			if m, al, found := selectBestFlashTrustPair(eval, cascReq, rungs, aboveSoft); found {
				return m, al, true
			}
		}
		for _, r := range rungs {
			if m, found := eval.modelByEnum(r.enum); found && !m.Disabled && eval.isModelAvailableForQuotaClass(m, req.QuotaClass, req.Role, DefaultHardQuotaFloorPct, false, false) {
				return m, r.alias, true
			}
		}
		return lsclient.ModelInfo{}, "", false
	}

	retModel := func(m lsclient.ModelInfo, al, msg string) (string, string, string, string, string, bool) {
		return al, m.ModelEnum, m.Label, prof.autoEnrollModel(m).family, msg, true
	}

	curBid := ""
	if curM, found := eval.modelByEnum(curEnum); found {
		if bv := eval.bucketOfModel(curM); bv != nil {
			curBid = bv.meta.BucketID
		}
	}
	if curBid == "" {
		if e, found := prof.lookupAny(curEnum, curLabel); found {
			curBid = e.bucketID
		}
	}
	curIsFlashTrust := prof.isFlashTrustBucket(curBid)
	curIsWTURank2 := curRank == 2 && (prof.isWTUOffloadBucket(curBid) || prof.isBucketWTU(curBid))

	if curRank >= 4 && !curIsFlashTrust {
		if m, al, found := pickPool(prof.flashTrustRungs); found && !strings.EqualFold(m.ModelEnum, curEnum) {
			return retModel(m, al, fmt.Sprintf("top-down anneal R4->FlashTrust (%s -> %s)", curDisplay, al))
		}
		if m, al, found := pickPool(prof.r2SecondaryFallbackRungs); found && !strings.EqualFold(m.ModelEnum, curEnum) {
			return retModel(m, al, fmt.Sprintf("top-down anneal fallback (%s -> %s)", curDisplay, al))
		}
		return "", "", "", "", "", false
	}
	if curRank == 3 || (curRank >= 4 && curIsFlashTrust) || curIsWTURank2 {
		if m, al, found := pickPool(prof.r2FlashTrustRungs); found && !strings.EqualFold(m.ModelEnum, curEnum) {
			return retModel(m, al, fmt.Sprintf("top-down anneal -> FlashTrust R2 (%s -> %s)", curDisplay, al))
		}
		if curIsWTURank2 {
			return "", "", "", "", "", false
		}
	}

	taskTier := NormalizeCostTier(req.TaskCostTier)
	allowReadOnlyOrTrivial := req.ReadOnly || taskTier == CostTierTrivial || (taskTier == "" && EffectiveQuotaClass(req.QuotaClass, req.Role) == QuotaClassTrivial)
	if !req.AllowLiteFloor && !allowReadOnlyOrTrivial {
		return "", "", "", "", "", false
	}
	if len(models) == 0 {
		if req.WarmLease && !allowReadOnlyOrTrivial {
			return "", "", "", "", "", false
		}
		liteEnum, liteLabel, liteAlias := prof.defaultLiteSpec()
		return liteAlias, liteEnum, liteLabel, "google", fmt.Sprintf("top-down anneal R2->R1 (%s -> %s)", curDisplay, liteAlias), true
	}
	best, found := SelectHighestLiteModel(models, LiteQuotaFloorPct())
	if !found || (req.WarmLease && !allowReadOnlyOrTrivial && !prof.isNextGenLiteModel(best)) {
		return "", "", "", "", "", false
	}
	al := prof.canonicalAliasForModel(best)
	if !strings.EqualFold(al, "flash-lite") && !IsLiteCascadeQuery(al) {
		al = "flash-lite"
	}
	return retModel(best, al, fmt.Sprintf("top-down anneal R2->R1 (%s -> %s)", curDisplay, best.Label))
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
		enrolled, meta := prof.autoEnrollModel(m), eval.bucketMeta[strings.TrimSpace(m.ModelEnum)]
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
			CostRank: enrolled.rank, RoleTag: ModelRoleTag(m), Frozen: frozen, VerifierReserveActive: reserveActive,
			ServingPool: p.ServingPool, CongestionBucket: p.Bucket, DegradedArmShare: p.DegradedArmShare, CongestionStale: snap.Stale,
		})
	}
	return out
}

func normalizeQuotaFamily(family string) string { return resources.NormalizeFamily(family) }
func (c *FamilyQuotaController) admission() *resources.FamilyAdmission {
	if c == nil {
		return nil
	}
	return c.FamilyAdmission
}
func (c *BucketQuotaController) admission() *resources.BucketAdmission {
	if c == nil {
		return nil
	}
	return c.BucketAdmission
}
func (c *FamilyQuotaController) TryAcquire(family string) bool {
	return c.admission().TryAcquire(family)
}
func (c *FamilyQuotaController) Release(family string, was429 bool) {
	c.admission().Release(family, was429)
}
func (c *FamilyQuotaController) Record429(family string)     { c.admission().Record429(family) }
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
	return c.admission().RecordBucket429(id)
}
func (c *BucketQuotaController) Recent429Count(id string) int {
	return c.admission().Recent429Count(id)
}
func (c *BucketQuotaController) MarkDeferredBucket(id string)  { c.admission().MarkDeferredBucket(id) }
func (c *BucketQuotaController) ClearDeferredBucket(id string) { c.admission().ClearDeferredBucket(id) }
func (c *BucketQuotaController) IsFamilyExhausted(family string) bool {
	return c.admission().IsFamilyExhausted(family)
}
func (c *BucketQuotaController) ResetAt(id string) time.Time { return c.admission().ResetAt(id) }
func (c *BucketQuotaController) ModelsSnapshot() []lsclient.ModelInfo {
	return c.admission().ModelsSnapshot()
}
func (c *BucketQuotaController) AdvertisedBucketQuotas() (map[string]int, map[string]int) {
	return c.admission().AdvertisedBucketQuotas()
}
func (c *BucketQuotaController) HasWaiters() bool { return c.admission().HasWaiters() }
