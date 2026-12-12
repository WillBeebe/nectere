package swarm

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/WillBeebe/nectere/internal/lsclient"
)

const (
	CostTierTrivial  = "trivial"
	CostTierStandard = "standard"
	CostTierComplex  = "complex"
	CostTierCritical = "critical"

	DefaultLiteQuotaFloorPct              = 5.0
	EnvLiteQuotaFloorPct                  = "NECTERE_LITE_QUOTA_FLOOR_PCT"
	DefaultSoftQuotaFloorPct              = 15.0
	DefaultHardQuotaFloorPct              = 2.0
	DefaultVerifierReservePct             = 40.0
	DefaultUpWeight3PFloorPct             = 40.0
	EnvVerifierReservePct                 = "NECTERE_VERIFIER_RESERVE_PCT"
	BucketGeminiFlash                     = "gemini-2.5-flash"
	BucketGeminiFlashNext                 = "gemini-flash-next"
	BucketGeminiProNext                   = "gemini-next-v2"
	BucketGeminiTeamfood                  = "gemini-google-teamfood-wtu-v2"
	DefaultFlashTrustPeerPenalty          = 0.15
	DefaultNextLeadMarginPct              = 10.0
	EnvNextLeadMarginPct                  = "NECTERE_NEXT_LEAD_MARGIN_PCT"
	DefaultNextToSecondaryPenalty         = 0.40
	DefaultSecondaryToNextBonus           = 0.40
	DefaultProToFlashNextPenalty          = 0.75
	DefaultFlashNextToProPenalty          = 0.45
	DefaultSecondaryScoreFloorPct         = 10.0
	DefaultTeamfoodSoftOffloadPct         = 45.0
	EnvTeamfoodSoftOffloadPct             = "NECTERE_TEAMFOOD_SOFT_OFFLOAD_PCT"
	DefaultCriticalOrchestratorOffloadPct = 10.0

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

	DefaultEstCallsPerTask     = 12.0
	DefaultMinReserveTasks     = 25.0
	DefaultUrgencyCap          = 6.5
	DefaultUrgencyHorizonHours = 20.0

	bucketRecent429Window     = 60 * time.Second
	aimdMinWindow             = 2
	aimdMaxInitWindow         = 16
	aimdDecreaseCooldown      = 2 * time.Second
	aimdSuccessThreshold      = 4
	aimdLowQuotaPct           = 15.0
	aimdFreezeQuotaPct        = 2.0
	VerifierRotationThreshold = 10
)

// ErrStrictCrossFamilyExhausted is returned when RequireStrictCrossFamily is set
// for a verifier and 3P quota is exhausted (<=2%) or all 3P variants are disabled.
var ErrStrictCrossFamilyExhausted = errors.New("strict cross-family verification required but 3P quota is exhausted or disabled")

// DefaultEscalationLadder defines the default cost-optimal progression from the
// cheapest fast model up to Gemini Pro Next ("the big one").
var DefaultEscalationLadder = []string{"flash-lite", "flash-next", "hydrogen-high", "pro-next"}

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
func VerifierReservePct() float64 {
	return parseEnvPct(EnvVerifierReservePct, DefaultVerifierReservePct)
}
func TeamfoodSoftOffloadPct() float64 {
	return parseEnvPct(EnvTeamfoodSoftOffloadPct, DefaultTeamfoodSoftOffloadPct)
}
func NextLeadMarginPct() float64 {
	return parseEnvPct(EnvNextLeadMarginPct, DefaultNextLeadMarginPct)
}

func isFlashTrustBucket(bid string) bool {
	b := strings.ToLower(strings.TrimSpace(bid))
	return b == BucketGeminiFlash || b == BucketGeminiFlashNext
}

func isNextModelBucket(bid string) bool {
	b := strings.ToLower(strings.TrimSpace(bid))
	return b == BucketGeminiProNext || b == BucketGeminiFlashNext
}

func isSecondaryGoogleBucket(bid string) bool {
	b := strings.ToLower(strings.TrimSpace(bid))
	return b == BucketGeminiFlash || b == BucketGeminiTeamfood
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
// participate in dynamic highest-thinking/Electron selection and quota spillover.
func IsLiteCascadeQuery(q string) bool {
	return slices.Contains([]string{"flash-lite", "flash-lite-highest", "flash-lite-high", "lite"}, strings.ToLower(strings.TrimSpace(q)))
}

var (
	costTierAliasMap = map[string]string{}
	costTierOrder    = []string{CostTierTrivial, CostTierStandard, CostTierComplex, CostTierCritical}
	costTierMeta     = map[string]struct {
		rank   int
		weight uint64
		model  string
	}{
		CostTierTrivial:  {1, 1, "flash-lite"},
		CostTierStandard: {2, 2, "flash-next"},
		CostTierComplex:  {3, 4, "hydrogen-high"},
		CostTierCritical: {4, 8, "pro-next"},
	}
)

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

func ModelForCostTier(tier string) string { return costTierMeta[NormalizeCostTier(tier)].model }

// ============================================================================
// Canonical Model Registry (compiled once in init())
// ============================================================================

type modelCatalogEntry struct {
	enum   string
	label  string
	family string
	rank   int
}

type modelSpec struct {
	code       string   // e.g. "M381" -> "MODEL_GEMINI_FLASH_NEXT"
	alias      string   // canonical primary alias
	aliases    []string // extra catalog aliases
	label      string
	family     string
	checkpoint string
	rank       int
	bucketID   string
	opD        []string // short enum codes for Op D substitutes
	opB        []string // short enum codes for Op B soft throttle
	congPeers  []string // short enum codes for Anthropic Op C congestion peers
	outageFB   []string // short enum codes for full Opus outage fallbacks
}

func mp(code string) string {
	if strings.HasPrefix(code, "MODEL_") {
		return code
	}
	return "MODEL_PLACEHOLDER_" + code
}

func expandCodes(codes []string) []string {
	if len(codes) == 0 {
		return nil
	}
	out := make([]string, len(codes))
	for i, c := range codes {
		out[i] = mp(c)
	}
	return out
}

var canonicalModelSpecs = []modelSpec{
	{code: "M198", alias: "flash-lite", aliases: []string{"lite", "flash-lite-high", "flash-lite-highest", "gemini-3.5-flash-lite", "flash-3.5-lite"}, label: "Gemini 3.5 Flash Lite", family: "google", checkpoint: "flash-lite", rank: 1, bucketID: "gemini-2.5-flash-lite"},
	{code: "M381", alias: "flash-next", aliases: []string{"gemini-flash-next"}, label: "Gemini Flash Next", family: "google", checkpoint: "hydrogen", rank: 2, bucketID: BucketGeminiFlashNext},
	{code: "M724", alias: "hydrogen-low", label: "Gemini 4 Hydrogen (Low)", family: "google", checkpoint: "hydrogen", rank: 2, bucketID: BucketGeminiFlash, opD: []string{"M484", "M483"}},
	{code: "M484", alias: "hydrogen-medium", label: "Gemini 4 Hydrogen (Medium)", family: "google", checkpoint: "hydrogen", rank: 2, bucketID: BucketGeminiFlash, opD: []string{"M483", "M724"}},
	{code: "M483", alias: "hydrogen-high", label: "Gemini 4 Hydrogen (High)", family: "google", checkpoint: "hydrogen", rank: 3, bucketID: BucketGeminiFlash, opD: []string{"M484", "M674", "M724"}},
	{code: "M674", alias: "hydrogen-xhigh", label: "Gemini 4 Hydrogen (XHigh)", family: "google", checkpoint: "hydrogen", rank: 4, bucketID: BucketGeminiFlash, opD: []string{"M483", "M484"}},
	{code: "M687", alias: "neon-low", label: "Gemini 4 Neon (Low)", family: "google", checkpoint: "neon", rank: 2, bucketID: "gemini-google-teamfood-wtu-v2", opD: []string{"M686", "M685"}},
	{code: "M686", alias: "neon-medium", label: "Gemini 4 Neon (Medium)", family: "google", checkpoint: "neon", rank: 3, bucketID: "gemini-google-teamfood-wtu-v2", opD: []string{"M687", "M685"}, opB: []string{"M687"}},
	{code: "M685", alias: "neon-high", label: "Gemini 4 Neon (High)", family: "google", checkpoint: "neon", rank: 3, bucketID: "gemini-google-teamfood-wtu-v2", opD: []string{"M686", "M687", "M684"}, opB: []string{"M686", "M687"}},
	{code: "M684", alias: "neon-xhigh", label: "Gemini 4 Neon (XHigh)", family: "google", checkpoint: "neon", rank: 4, bucketID: "gemini-google-teamfood-wtu-v2", opD: []string{"M685", "M686", "M687"}, opB: []string{"M685", "M686", "M687"}},
	{code: "M260", alias: "pro-next", aliases: []string{"gemini-pro-next"}, label: "Gemini Pro Next", family: "google", checkpoint: "pro-next", rank: 4, bucketID: "gemini-next-v2", opD: []string{"M415"}},
	{code: "M415", alias: "pro-orchestrator", aliases: []string{"gemini-pro-orchestrator"}, label: "Gemini Pro Orchestrator", family: "google", checkpoint: "pro-next", rank: 4, bucketID: "gemini-next-v2", opD: []string{"M260"}},
	{code: "M369", alias: "opus-low", aliases: []string{"opus-5.5-low"}, label: "Claude Opus 5.5 (Low)", family: "anthropic", checkpoint: "opus-5.5", rank: 2, bucketID: "3p-wtu-daily", opD: []string{"M367", "M370"}, congPeers: []string{"M500", "M385"}, outageFB: []string{"M500", "M501", "M502", "M385", "M386", "M383"}},
	{code: "M367", alias: "opus-medium", aliases: []string{"opus-5.5-medium"}, label: "Claude Opus 5.5 (Medium)", family: "anthropic", checkpoint: "opus-5.5", rank: 3, bucketID: "3p-wtu-daily", opD: []string{"M369", "M370"}, opB: []string{"M369"}, congPeers: []string{"M501", "M386"}, outageFB: []string{"M501", "M500", "M502", "M386", "M385", "M383"}},
	{code: "M370", alias: "opus-high", aliases: []string{"opus-5.5-high"}, label: "Claude Opus 5.5 (High)", family: "anthropic", checkpoint: "opus-5.5", rank: 4, bucketID: "3p-wtu-daily", opD: []string{"M367", "M369"}, opB: []string{"M367", "M369"}, congPeers: []string{"M502", "M383"}, outageFB: []string{"M502", "M501", "M500", "M503", "M504", "M383", "M386", "M385", "M387"}},
	{code: "M371", alias: "opus-max", aliases: []string{"opus-5.5-max"}, label: "Claude Opus 5.5 (Max)", family: "anthropic", checkpoint: "opus-5.5", rank: 4, bucketID: "3p-wtu-daily", opD: []string{"M370", "M367", "M369"}, opB: []string{"M370", "M367", "M369"}, congPeers: []string{"M503", "M504", "M387"}, outageFB: []string{"M502", "M501", "M500", "M503", "M504", "M383", "M386", "M385", "M387"}},
	{code: "M500", alias: "fable-low", aliases: []string{"fable-5.2-low"}, label: "Claude Fable 5.2 (Low)", family: "anthropic", checkpoint: "fable-5.2", rank: 2, bucketID: "3p-wtu-daily", opD: []string{"M369", "M501", "M502"}, opB: []string{"M369", "M367"}},
	{code: "M501", alias: "fable-medium", aliases: []string{"fable-5.2-medium"}, label: "Claude Fable 5.2 (Medium)", family: "anthropic", checkpoint: "fable-5.2", rank: 3, bucketID: "3p-wtu-daily", opD: []string{"M500", "M367", "M369"}, opB: []string{"M367", "M369", "M370"}},
	{code: "M502", alias: "fable-high", aliases: []string{"fable-5.2-high"}, label: "Claude Fable 5.2 (High)", family: "anthropic", checkpoint: "fable-5.2", rank: 3, bucketID: "3p-wtu-daily", opD: []string{"M501", "M500", "M370", "M367"}, opB: []string{"M367", "M369", "M370"}},
	{code: "M503", alias: "fable-xhigh", aliases: []string{"fable-5.2-xhigh"}, label: "Claude Fable 5.2 (XHigh)", family: "anthropic", checkpoint: "fable-5.2", rank: 4, bucketID: "3p-wtu-daily", opD: []string{"M502", "M501", "M500", "M370"}, opB: []string{"M370", "M367", "M369"}},
	{code: "M504", alias: "fable-max", aliases: []string{"fable-5.2-max"}, label: "Claude Fable 5.2 (Max)", family: "anthropic", checkpoint: "fable-5.2", rank: 4, bucketID: "3p-wtu-daily", opD: []string{"M503", "M502", "M501", "M500", "M371", "M370"}, opB: []string{"M370", "M367", "M369"}},
	{code: "M385", alias: "fable-5.1-low", label: "Claude Fable 5.1 (Low)", family: "anthropic", checkpoint: "fable-5.1", rank: 2, bucketID: "3p-wtu-daily", opD: []string{"M500", "M369", "M386", "M383"}, opB: []string{"M369", "M367"}},
	{code: "M386", alias: "fable-5.1-medium", label: "Claude Fable 5.1 (Medium)", family: "anthropic", checkpoint: "fable-5.1", rank: 3, bucketID: "3p-wtu-daily", opD: []string{"M385", "M501", "M500", "M367", "M369"}, opB: []string{"M367", "M369", "M370"}},
	{code: "M383", alias: "fable-5.1-high", label: "Claude Fable 5.1 (High)", family: "anthropic", checkpoint: "fable-5.1", rank: 3, bucketID: "3p-wtu-daily", opD: []string{"M386", "M385", "M502", "M501", "M370", "M367"}, opB: []string{"M367", "M369", "M370"}},
	{code: "M387", alias: "fable-5.1-max", label: "Claude Fable 5.1 (Max)", family: "anthropic", checkpoint: "fable-5.1", rank: 4, bucketID: "3p-wtu-daily", opD: []string{"M383", "M386", "M385", "M503", "M502", "M370"}, opB: []string{"M370", "M367", "M369"}},
}

var staticBucketHints = map[string]BucketMeta{
	"gemini-2.5-flash-lite":         {BucketID: "gemini-2.5-flash-lite", Family: "google", Unit: "calls", Window: "20h", Capacity: 100000, IsStaticHint: true},
	BucketGeminiFlashNext:           {BucketID: BucketGeminiFlashNext, Family: "google", Unit: "calls", Window: "20h", Capacity: 20000, IsStaticHint: true},
	BucketGeminiFlash:               {BucketID: BucketGeminiFlash, Family: "google", Unit: "calls", Window: "20h", Capacity: 20000, IsStaticHint: true},
	"gemini-next-v2":                {BucketID: "gemini-next-v2", Family: "google", Unit: "calls", Window: "20h", Capacity: 5000, IsStaticHint: true},
	"gemini-google-teamfood-wtu-v2": {BucketID: "gemini-google-teamfood-wtu-v2", Family: "google", Unit: "WTU", Window: "20h", Capacity: 50000000, IsStaticHint: true},
	"3p-wtu-daily":                  {BucketID: "3p-wtu-daily", Family: "anthropic", Unit: "WTU", Window: "20h", Capacity: 100000000, IsStaticHint: true},
}

var (
	ladderCatalog         = map[string]modelCatalogEntry{}
	staticEnumBucketHints = map[string]string{}
	canonicalAliasByEnum  = map[string]string{}
	opDSubMap             = map[string][]string{}
	opBChainMap           = map[string][]string{}
	congPeerMap           = map[string][]cascadeRung{}
	opusOutageMap         = map[string][]string{}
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

	for _, s := range canonicalModelSpecs {
		enum := mp(s.code)
		entry := modelCatalogEntry{enum: enum, label: s.label, family: s.family, rank: s.rank}
		ladderCatalog[strings.ToLower(s.alias)] = entry
		ladderCatalog[strings.ToLower(enum)] = entry
		ladderCatalog[strings.ToLower(s.label)] = entry
		for _, a := range s.aliases {
			ladderCatalog[strings.ToLower(a)] = entry
		}
		staticEnumBucketHints[enum] = s.bucketID
		canonicalAliasByEnum[enum] = s.alias
		if len(s.opD) > 0 {
			opDSubMap[enum] = expandCodes(s.opD)
		}
		if len(s.opB) > 0 {
			opBChainMap[enum] = expandCodes(s.opB)
		}
		if len(s.congPeers) > 0 {
			rungs := make([]cascadeRung, len(s.congPeers))
			for i, pc := range s.congPeers {
				pe := mp(pc)
				rungs[i] = cascadeRung{enum: pe, alias: canonicalAliasByEnum[pe]}
			}
			congPeerMap[enum] = rungs
		}
		if len(s.outageFB) > 0 {
			opusOutageMap[enum] = expandCodes(s.outageFB)
		}
	}
	// Resolve congPeerMap aliases now that canonicalAliasByEnum is fully populated.
	for _, s := range canonicalModelSpecs {
		if len(s.congPeers) == 0 {
			continue
		}
		enum := mp(s.code)
		for i := range congPeerMap[enum] {
			congPeerMap[enum][i].alias = canonicalAliasByEnum[congPeerMap[enum][i].enum]
		}
	}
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

var rankRules = []struct {
	rank int
	subs []string
}{
	{1, []string{"m198", "flash-lite", "flash lite", "electron", "gluon", "4.0-flash-lite", "4-flash-lite", "4.0 flash lite", "4 flash lite"}},
	{2, []string{"m484", "hydrogen-medium", "hydrogen (medium)", "m381", "flash-next", "flash next", "m724", "hydrogen-low", "hydrogen (low)", "m687", "neon-low", "neon (low)", "m369", "opus-low", "opus 5.5 (low)", "m500", "fable-low", "fable 5.2 (low)", "m385", "fable-5.1-low", "fable 5.1 (low)"}},
	{4, []string{"m260", "pro-next", "pro next", "m415", "pro-orchestrator", "pro orchestrator", "m684", "neon-xhigh", "neon (xhigh)", "m674", "hydrogen-xhigh", "hydrogen (xhigh)", "m370", "m371", "opus-high", "opus-max", "m503", "m504", "fable-xhigh", "fable-max", "m387", "fable-5.1-max", "fable 5.1 (max)"}},
}

// InferModelCostRank maps a member's model enum, label, or alias to a 1..4 cost rank.
// Unspecified models default to rank 3 (nexum-worker agent default is Neon High).
func InferModelCostRank(label, enum, requested string) int {
	combined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	if combined == "" {
		return 3
	}
	if isLiteralLiteToken(label, enum, requested) {
		return 1
	}
	for _, r := range rankRules {
		if containsAny(combined, r.subs...) {
			return r.rank
		}
	}
	if rank, ok := InferCodexModelRank(label, enum, requested); ok {
		return rank
	}
	return 3
}

// AutoEnrollModel infers catalog metadata (family and cost rank) for any live model.
func AutoEnrollModel(m lsclient.ModelInfo) modelCatalogEntry {
	enum, label := strings.TrimSpace(m.ModelEnum), strings.TrimSpace(m.Label)
	for _, q := range []string{enum, label} {
		if cEnum, cLabel, cFam, cRank, ok := CanonicalModelSpec(q); ok {
			return modelCatalogEntry{enum: nonEmpty(enum, cEnum), label: nonEmpty(label, cLabel), family: cFam, rank: cRank}
		}
	}
	joined := modelSearchText(m, true)
	family := inferModelFamily(label, enum, "")
	if (IsCodexModelID(enum) || IsCodexModelID(label) || containsAny(joined, "gpt", "o1-", "o3-", "o4-", "codex", "openai")) && family == "other" {
		family = "openai"
	}
	rank := 3
	if rk, ok := InferCodexModelRank(label, enum, ""); ok && family == "openai" {
		rank = rk
	} else {
		has := tokenizeModelText(joined)
		switch {
		case isLiteOrElectronModel(m) || containsAny(joined, "lite", "electron"):
			rank = 1
		case has["max"] || has["xhigh"]:
			rank = 4
		case has["low"]:
			rank = 2
		case !has["medium"] && !has["med"] && !has["high"]:
			rank = InferModelCostRank(label, enum, "")
		}
	}
	return modelCatalogEntry{enum: enum, label: label, family: family, rank: rank}
}

var checkpointRules = []struct {
	name string
	subs []string
}{
	{"flash-lite", []string{"m198", "flash-lite", "flash lite", "electron", "gluon"}},
	{"pro-next", []string{"m260", "m415", "pro-next", "pro next", "pro-orchestrator", "pro orchestrator"}},
	{"hydrogen", []string{"m724", "m484", "m483", "m674", "m381", "hydrogen", "flash-next", "flash next"}},
	{"neon", []string{"m687", "m686", "m685", "m684", "neon", "carbon"}},
	{"opus-5.5", []string{"m369", "m367", "m370", "m371", "opus"}},
	{"fable-5.1", []string{"m385", "m386", "m383", "m387", "fable-5.1", "fable 5.1"}},
	{"fable-5.2", []string{"m500", "m501", "m502", "m503", "m504", "fable"}},
}

// InferModelCheckpoint returns the canonical underlying model checkpoint name.
func InferModelCheckpoint(label, enum, requested string) string {
	joined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	if joined == "" {
		return "other"
	}
	if isLiteralLiteToken(label, enum, requested) {
		return "flash-lite"
	}
	for _, r := range checkpointRules {
		if containsAny(joined, r.subs...) {
			return r.name
		}
	}
	if cp := InferCodexCheckpoint(label, enum, requested); cp != "" {
		return cp
	}
	return "other"
}

// ModelWTUWeight returns the per-token WTU burn multiplier:
// opus-5.5 = 1.0, fable-5.2 = 2.0, fable-5.1 = 2.5, default = 1.0.
func ModelWTUWeight(label, enum, requested string) float64 {
	switch InferModelCheckpoint(label, enum, requested) {
	case "fable-5.2":
		return 2.0
	case "fable-5.1":
		return 2.5
	default:
		return 1.0
	}
}

// CanonicalModelSpec resolves a known ladder alias, enum, or label offline.
func CanonicalModelSpec(query string) (enum, label, family string, rank int, ok bool) {
	if e, found := ladderCatalog[strings.ToLower(strings.TrimSpace(query))]; found {
		return e.enum, e.label, e.family, e.rank, true
	}
	return "", "", "", 0, false
}

func canonicalAliasForEnum(enum string) string {
	if a, ok := canonicalAliasByEnum[strings.ToUpper(strings.TrimSpace(enum))]; ok {
		return a
	}
	return strings.TrimSpace(enum)
}

// NextEscalationTarget returns the next higher model rung on ladder above the
// member's current model, up to the top rung (default: pro-next).
func NextEscalationTarget(currentEnum, currentLabel, currentRequested string, ladder []string) (alias, enum, label, family string, ok bool) {
	if IsCodexModelID(nonEmpty(currentEnum, nonEmpty(currentLabel, currentRequested))) &&
		(len(ladder) == 0 || slices.Equal(ladder, DefaultEscalationLadder)) {
		return nextCodexOfflineLadderTarget(currentEnum, currentLabel, currentRequested, ladder)
	}
	if len(ladder) == 0 {
		ladder = DefaultEscalationLadder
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

func hasExplicitNonGoogleMarker(joined string) bool {
	return containsAny(joined, "anthropic", "claude", "opus", "fable", "sonnet", "haiku", "openai", "gpt", "codex", "o1-", "o3-", "o4-")
}

// IsNextGenLiteModel reports whether m represents a next-generation Google lite
// model (Electron, Gluon, or Gemini 4.x Flash Lite) eligible for automatic
// promotion over Gemini 3.5 Flash Lite (M198).
func IsNextGenLiteModel(m lsclient.ModelInfo) bool {
	joined := modelSearchText(m, true)
	return joined != "" && !hasExplicitNonGoogleMarker(joined) &&
		containsAny(joined, "electron", "gluon", "4.0-flash-lite", "4-flash-lite", "4.0 flash lite", "4 flash lite")
}

func isLiteOrElectronModel(m lsclient.ModelInfo) bool {
	if IsNextGenLiteModel(m) {
		return true
	}
	joined := modelSearchText(m, false)
	return !hasExplicitNonGoogleMarker(joined) &&
		(containsAny(strings.ToLower(strings.TrimSpace(m.Label)), "flash lite", "flash-lite") ||
			strings.EqualFold(strings.TrimSpace(m.ModelEnum), mp("M198")))
}

func liteFamilyGen(m lsclient.ModelInfo) int {
	low := modelSearchText(m, true)
	if containsAny(low, "electron", "gluon") {
		return 1000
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
	if containsAny(low, "4.0-flash-lite", "4-flash-lite", "4.0 flash lite", "4 flash lite") {
		return 400
	}
	return 300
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
	var best lsclient.ModelInfo
	var bestNG, found bool
	var bestGen, bestThink int
	var bestQ float64
	for _, m := range models {
		if m.Disabled || !isLiteOrElectronModel(m) || (m.QuotaKnown && m.QuotaPct <= floorPct) {
			continue
		}
		ng, gen, think, q := IsNextGenLiteModel(m), liteFamilyGen(m), liteThinkingScore(m.Label), m.QuotaPct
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
	_ = requested
	if ls == nil {
		return lsclient.ResolvedModel{Enum: mp("M198"), Label: "Gemini 3.5 Flash Lite"}, "flash-lite", "", nil
	}
	models, err := ls.GetModels(ctx)
	if err == nil && IsCodexModelCatalog(models) {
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
			if !isLiteOrElectronModel(m) {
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
		res, rErr := ls.ResolveModel(ctx, "flash-lite")
		return res, "flash-lite", "", rErr
	}
	floorPct := LiteQuotaFloorPct()
	if best, ok := SelectHighestLiteModel(models, floorPct); ok {
		return lsclient.ResolvedModel{Enum: best.ModelEnum, Label: best.Label}, "flash-lite", "", nil
	}
	liteReason := "no eligible Flash Lite model with quota headroom"
	if !anyLiteEnabled {
		liteReason = "Flash Lite disabled in live model catalog"
	} else if anyLiteQuotaKnown {
		liteReason = fmt.Sprintf("Flash Lite quota %.0f%% <= %.0f%% floor", maxLiteQuota, floorPct)
	}
	for _, cand := range []struct{ alias, enum, sub string }{
		{"flash-next", mp("M381"), "flash next"},
		{"hydrogen-medium", mp("M484"), "hydrogen (medium)"},
		{"hydrogen-high", mp("M483"), "hydrogen (high)"},
	} {
		var picked lsclient.ModelInfo
		var ok bool
		for _, m := range models {
			if !m.Disabled && (!m.QuotaKnown || m.QuotaPct > floorPct) &&
				(strings.EqualFold(strings.TrimSpace(m.ModelEnum), cand.enum) || strings.Contains(strings.ToLower(m.Label), cand.sub)) &&
				(!ok || m.QuotaPct > picked.QuotaPct) {
				picked, ok = m, true
			}
		}
		if ok {
			return lsclient.ResolvedModel{Enum: picked.ModelEnum, Label: picked.Label}, cand.alias,
				fmt.Sprintf("Flash Lite quota spillover (%s) -> %s (%s)", liteReason, picked.Label, cand.alias), nil
		}
	}
	res, rErr := ls.ResolveModel(ctx, "hydrogen-high")
	if rErr != nil {
		return res, "hydrogen-high", "", rErr
	}
	return res, "hydrogen-high", fmt.Sprintf("Flash Lite quota spillover (%s; flash-next/hydrogen-medium unavailable) -> %s (hydrogen-high)", liteReason, res.Label), nil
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
)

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
// for untagged tasks without overriding complex/critical signals.
func SuggestAutoTaskCostTier(taskName, purpose string, readOnly bool) string {
	if SuggestLiteCostTier(taskName, purpose) || readOnly {
		return CostTierTrivial
	}
	name, purposeLow, purpTok, isComplex, isMutating := classifyTaskText(taskName, purpose)
	if isComplex {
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
	if tag, ok := CodexModelRoleTag(m); ok {
		return tag
	}
	low, rank := modelSearchText(m, false), InferModelCostRank(m.Label, m.ModelEnum, "")
	switch {
	case isLiteOrElectronModel(m) || rank == 1:
		return "trivial · primary lite"
	case containsAny(low, "m260", "pro-next", "pro next"):
		return "complex/critical · primary pro next"
	case containsAny(low, "m381", "flash-next", "flash next"):
		return "standard · primary flash"
	case containsAny(low, "m674", "hydrogen-xhigh", "hydrogen (xhigh)"):
		return "complex/critical · call-metered flash trust"
	default:
		return CostTierFromRank(rank)
	}
}

// ============================================================================
// Shared AIMD Window Pool + FamilyQuotaController Compat Shim + BucketQuotaController
// ============================================================================

type aimdEntry struct {
	window             int
	inFlight           int
	successes          int
	lastDecrease       time.Time
	frozen             bool
	disabledAll        bool
	resetAt            time.Time
	deferred           bool
	meta               BucketMeta
	liveInCatalog      bool
	quotaPct           float64
	quotaKnown         bool
	expired            bool
	verifierReservePct float64
	recent429s         []time.Time
}

func (st *aimdEntry) checkExpiry(now time.Time) {
	if !st.disabledAll && !st.resetAt.IsZero() && !now.Before(st.resetAt) {
		st.frozen = false
		st.resetAt = time.Time{}
		st.expired = true
	}
}

func (st *aimdEntry) isFrozen(now time.Time) bool {
	st.checkExpiry(now)
	return st.frozen
}

func (st *aimdEntry) isVerifierReserveActive(now time.Time) bool {
	st.checkExpiry(now)
	return !st.expired && st.verifierReservePct > 0 && st.quotaKnown && st.quotaPct <= st.verifierReservePct
}

func (st *aimdEntry) decrease(minWin int, now time.Time) {
	st.successes = 0
	if st.lastDecrease.IsZero() || now.Sub(st.lastDecrease) >= aimdDecreaseCooldown {
		st.window = max(minWin, int(float64(st.window)*0.6))
		st.lastDecrease = now
	}
}

func (st *aimdEntry) release(minWin, maxWin int, was429 bool, now time.Time) {
	if st.inFlight > 0 {
		st.inFlight--
	}
	if was429 {
		st.decrease(minWin, now)
		return
	}
	st.successes++
	if st.successes >= aimdSuccessThreshold {
		st.successes = 0
		if st.window < maxWin {
			st.window++
		}
	}
}

func (st *aimdEntry) prune429s(now time.Time) int {
	if len(st.recent429s) == 0 {
		return 0
	}
	cutoff := now.Add(-bucketRecent429Window)
	n := 0
	for _, ts := range st.recent429s {
		if !ts.Before(cutoff) {
			st.recent429s[n] = ts
			n++
		}
	}
	st.recent429s = st.recent429s[:n]
	return n
}

type aimdPool struct {
	mu         sync.Mutex
	minWindow  int
	maxWindow  int
	initWindow int
	entries    map[string]*aimdEntry
	nowFn      func() time.Time
}

func newAIMDPool(maxLocal int, seedKeys ...string) aimdPool {
	if maxLocal <= 0 {
		maxLocal = 64
	}
	maxLocal = max(aimdMinWindow, maxLocal)
	initWin := max(aimdMinWindow, min(aimdMaxInitWindow, maxLocal/2))
	entries := make(map[string]*aimdEntry, len(seedKeys))
	for _, k := range seedKeys {
		entries[k] = &aimdEntry{window: initWin}
	}
	return aimdPool{
		minWindow:  aimdMinWindow,
		maxWindow:  maxLocal,
		initWindow: initWin,
		entries:    entries,
		nowFn:      time.Now,
	}
}

func (p *aimdPool) now() time.Time {
	if p != nil && p.nowFn != nil {
		return p.nowFn()
	}
	return time.Now()
}

// HasWaiters reports whether any tracked key currently has deferred tasks awaiting dispatch.
func (p *aimdPool) HasWaiters() bool {
	if p == nil {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, st := range p.entries {
		if st.deferred {
			return true
		}
	}
	return false
}

func (p *aimdPool) withLock(fn func(time.Time)) {
	now := p.now()
	p.mu.Lock()
	defer p.mu.Unlock()
	fn(now)
}

func poolLookup[T any](p *aimdPool, key string, fn func(*aimdEntry, time.Time) T) (T, bool) {
	var zero T
	k := strings.TrimSpace(key)
	if p == nil || k == "" {
		return zero, false
	}
	now := p.now()
	p.mu.Lock()
	defer p.mu.Unlock()
	st, ok := p.entries[k]
	if !ok {
		return zero, false
	}
	return fn(st, now), true
}

func (p *aimdPool) ensureKeyLocked(key string, initMeta func(string) BucketMeta) *aimdEntry {
	if st, ok := p.entries[key]; ok {
		return st
	}
	var meta BucketMeta
	if initMeta != nil {
		meta = initMeta(key)
	}
	st := &aimdEntry{meta: meta, window: p.initWindow}
	p.entries[key] = st
	return st
}

func (p *aimdPool) tryAcquireKey(key string, create bool, initMeta func(string) BucketMeta, blocked func(*aimdEntry, time.Time) bool) bool {
	k := strings.TrimSpace(key)
	if p == nil || k == "" {
		return true
	}
	acquired := false
	p.withLock(func(now time.Time) {
		st, ok := p.entries[k]
		if !ok {
			if !create {
				acquired = true
				return
			}
			st = p.ensureKeyLocked(k, initMeta)
		}
		if st.isFrozen(now) || (blocked != nil && blocked(st, now)) || st.inFlight >= st.window {
			return
		}
		st.inFlight++
		acquired = true
	})
	return acquired
}

func (p *aimdPool) releaseKey(key string, was429, create, track429 bool, initMeta func(string) BucketMeta) {
	k := strings.TrimSpace(key)
	if p == nil || k == "" {
		return
	}
	p.withLock(func(now time.Time) {
		st, ok := p.entries[k]
		if !ok {
			if !create {
				return
			}
			st = p.ensureKeyLocked(k, initMeta)
		}
		if track429 && was429 {
			st.recent429s = append(st.recent429s, now)
			st.prune429s(now)
		}
		st.release(p.minWindow, p.maxWindow, was429, now)
	})
}

func (p *aimdPool) record429Key(key string, create, track429 bool, initMeta func(string) BucketMeta) int {
	k := strings.TrimSpace(key)
	if p == nil || k == "" {
		return 0
	}
	count := 0
	p.withLock(func(now time.Time) {
		st, ok := p.entries[k]
		if !ok {
			if !create {
				return
			}
			st = p.ensureKeyLocked(k, initMeta)
		}
		if track429 {
			st.recent429s = append(st.recent429s, now)
			count = st.prune429s(now)
		}
		st.decrease(p.minWindow, now)
	})
	return count
}

func (p *aimdPool) setDeferred(key string, deferred, createIfMissing bool, initMeta func(string) BucketMeta) {
	if p == nil {
		return
	}
	k := strings.TrimSpace(key)
	p.mu.Lock()
	defer p.mu.Unlock()
	if k != "" {
		if st, ok := p.entries[k]; ok {
			st.deferred = deferred
		} else if createIfMissing {
			p.ensureKeyLocked(k, initMeta).deferred = deferred
		}
		return
	}
	for _, st := range p.entries {
		st.deferred = deferred
	}
}

// FamilyQuotaController is a thin compatibility shim over aimdPool for Wave 2
// callers in engine.go and lineage.go.
type FamilyQuotaController struct{ aimdPool }

func (c *FamilyQuotaController) pool() *aimdPool {
	if c == nil {
		return nil
	}
	return &c.aimdPool
}

// NewFamilyQuotaController constructs a per-family AIMD controller bounded by
// min=2, init=min(16, maxLocal/2) (clamped >= 2), and max=maxLocal.
func NewFamilyQuotaController(maxLocal int) *FamilyQuotaController {
	return &FamilyQuotaController{aimdPool: newAIMDPool(maxLocal, "google", "anthropic")}
}

func normalizeQuotaFamily(family string) string {
	switch f := strings.ToLower(strings.TrimSpace(family)); f {
	case "google", "anthropic":
		return f
	default:
		return ""
	}
}

// UpdateFromModels refreshes freeze and low-quota AIMD signals from live models.
func (c *FamilyQuotaController) UpdateFromModels(models []lsclient.ModelInfo) {
	if c == nil || len(models) == 0 {
		return
	}
	type agg struct {
		seen, anyEnabled, anyQuotaKnown bool
		maxQuota                        float64
		resetAt                         time.Time
	}
	byFam := map[string]*agg{"google": {}, "anthropic": {}}
	for _, m := range models {
		a := byFam[normalizeQuotaFamily(inferModelFamily(m.Label, m.ModelEnum, ""))]
		if a == nil {
			continue
		}
		a.seen = true
		if m.Disabled {
			continue
		}
		a.anyEnabled = true
		if m.QuotaKnown {
			rt := parseModelResetTime(m.ResetTime)
			if !a.anyQuotaKnown || m.QuotaPct > a.maxQuota {
				a.anyQuotaKnown, a.maxQuota, a.resetAt = true, m.QuotaPct, rt
			} else if m.QuotaPct == a.maxQuota && a.resetAt.IsZero() {
				a.resetAt = rt
			}
		}
	}
	c.withLock(func(now time.Time) {
		for fam, a := range byFam {
			if !a.seen {
				continue
			}
			st := c.entries[fam]
			st.disabledAll = !a.anyEnabled
			st.frozen = !a.anyEnabled || (a.anyQuotaKnown && a.maxQuota <= aimdFreezeQuotaPct)
			st.resetAt = time.Time{}
			if st.frozen {
				st.resetAt = a.resetAt
			}
			if a.anyEnabled && a.anyQuotaKnown && a.maxQuota < aimdLowQuotaPct {
				st.decrease(c.minWindow, now)
			}
		}
	})
}

func (c *FamilyQuotaController) TryAcquire(family string) bool {
	return c.pool().tryAcquireKey(normalizeQuotaFamily(family), false, nil, nil)
}
func (c *FamilyQuotaController) Release(family string, was429 bool) {
	c.pool().releaseKey(normalizeQuotaFamily(family), was429, false, false, nil)
}
func (c *FamilyQuotaController) Record429(family string) {
	c.pool().record429Key(normalizeQuotaFamily(family), false, false, nil)
}
func (c *FamilyQuotaController) Window(family string) int {
	if c == nil {
		return 0
	}
	if v, ok := poolLookup(c.pool(), normalizeQuotaFamily(family), func(st *aimdEntry, _ time.Time) int { return st.window }); ok {
		return v
	}
	return c.maxWindow
}
func (c *FamilyQuotaController) InFlight(family string) int {
	v, _ := poolLookup(c.pool(), normalizeQuotaFamily(family), func(st *aimdEntry, _ time.Time) int { return st.inFlight })
	return v
}
func (c *FamilyQuotaController) IsFrozen(family string) bool {
	v, _ := poolLookup(c.pool(), normalizeQuotaFamily(family), (*aimdEntry).isFrozen)
	return v
}
func (c *FamilyQuotaController) MarkDeferred(family string) {
	c.pool().setDeferred(normalizeQuotaFamily(family), true, false, nil)
}
func (c *FamilyQuotaController) ClearDeferred(family string) {
	c.pool().setDeferred(normalizeQuotaFamily(family), false, false, nil)
}

// SpilloverModel selects an equivalent-tier worker model alias in an unfrozen
// alternate family when the current (or preferred) family is frozen.
func SpilloverModel(currentModel, preferredFamily string, qc *FamilyQuotaController) string {
	_, _, curFam, curRank, _ := resolveModelOrInfer(currentModel)
	alt := map[string]string{"google": "anthropic", "anthropic": "google"}
	pref, target := normalizeQuotaFamily(preferredFamily), ""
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

type BucketMeta struct {
	BucketID     string  `json:"bucket_id"`
	Family       string  `json:"family"`
	Unit         string  `json:"unit"`
	Window       string  `json:"window,omitempty"`
	Capacity     float64 `json:"capacity"`
	IsStaticHint bool    `json:"is_static_hint,omitempty"`
}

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
// through the 3-tier hybrid virtual bucket pipeline.
func ResolveVirtualBuckets(models []lsclient.ModelInfo) map[string]BucketMeta {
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
		fam := AutoEnrollModel(m).family
		if bid := strings.TrimSpace(m.BucketID); bid != "" {
			meta := BucketMeta{BucketID: bid, Family: fam, Unit: strings.TrimSpace(m.QuotaUnit), Window: strings.TrimSpace(m.QuotaWindow), Capacity: float64(m.QuotaCapacity)}
			if hint, ok := staticBucketHints[bid]; ok {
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
			if h, ok := staticBucketHints[staticEnumBucketHints[strings.ToUpper(item.enum)]]; ok {
				if hintUnit == "" {
					hintUnit, hintCap, hintWin = h.Unit, h.Capacity, h.Window
				} else if hintUnit != h.Unit {
					hintConflict = true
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
		enum, fam := strings.TrimSpace(m.ModelEnum), AutoEnrollModel(m).family
		if hbid, ok := staticEnumBucketHints[strings.ToUpper(enum)]; ok {
			out[enum] = resolveMetaWithHint(m, staticBucketHints[hbid].BucketID, fam, staticBucketHints[hbid], true)
			continue
		}
		out[enum] = resolveMetaWithHint(m, fmt.Sprintf("unmapped:%s:%s", fam, enum), fam, BucketMeta{Unit: "calls"}, false)
	}
	return out
}

// --- BucketQuotaController & BucketStatus ---

type BucketStatus struct {
	BucketID              string    `json:"bucket_id"`
	Family                string    `json:"family"`
	Unit                  string    `json:"unit"`
	Capacity              float64   `json:"capacity"`
	QuotaPct              float64   `json:"quota_pct"`
	QuotaKnown            bool      `json:"quota_known"`
	ResetAt               time.Time `json:"reset_at,omitempty"`
	InFlight              int       `json:"in_flight"`
	Window                int       `json:"window"`
	Frozen                bool      `json:"frozen"`
	DisabledAll           bool      `json:"disabled_all"`
	VerifierReservePct    float64   `json:"verifier_reserve_pct"`
	VerifierReserveActive bool      `json:"verifier_reserve_active"`
}

// BucketQuotaController manages per-virtual-bucket AIMD concurrency windows,
// hard freeze gates, rolling 429 counters, and the single-bucket verifier reserve.
type BucketQuotaController struct {
	aimdPool
	modelBuckets map[string]string
	labelBuckets map[string]string
	models       []lsclient.ModelInfo
}

func NewBucketQuotaController(maxLocal int) *BucketQuotaController {
	return &BucketQuotaController{
		aimdPool:     newAIMDPool(maxLocal),
		modelBuckets: make(map[string]string),
		labelBuckets: make(map[string]string),
	}
}

func (c *BucketQuotaController) pool() *aimdPool {
	if c == nil {
		return nil
	}
	return &c.aimdPool
}

func isSingleBucketReserveFamily(family string) bool {
	return slices.Contains([]string{"anthropic", "openai"}, strings.ToLower(strings.TrimSpace(family)))
}

func defaultBucketMeta(bid string) BucketMeta {
	if hint, ok := staticBucketHints[bid]; ok {
		return hint
	}
	return BucketMeta{BucketID: bid, Unit: inferUnitFromBucketID(bid)}
}

func statusFromEntry(st *aimdEntry, now time.Time) BucketStatus {
	return BucketStatus{
		BucketID: st.meta.BucketID, Family: st.meta.Family, Unit: st.meta.Unit, Capacity: st.meta.Capacity,
		QuotaPct: st.quotaPct, QuotaKnown: st.quotaKnown, ResetAt: st.resetAt,
		InFlight: st.inFlight, Window: st.window, Frozen: st.isFrozen(now),
		DisabledAll: st.disabledAll, VerifierReservePct: st.verifierReservePct,
		VerifierReserveActive: st.isVerifierReserveActive(now),
	}
}

type aggregatedBuckets struct {
	metaMap      map[string]BucketMeta
	byBucket     map[string]*cascadeBucketView
	modelBuckets map[string]string
	labelBuckets map[string]string
	live3PCount  int
	has3PCatalog bool
}

func aggregateModelBuckets(models []lsclient.ModelInfo, now time.Time) aggregatedBuckets {
	resolved := ResolveVirtualBuckets(models)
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
		if bv.anyEnabled && bv.meta.Family != "" {
			liveEnabledByFamily[bv.meta.Family]++
		}
	}
	reservePct := VerifierReservePct()
	codexCatalog := IsCodexModelCatalog(models)
	for bid, bv := range res.byBucket {
		bv.disabledAll = !bv.anyEnabled
		if bv.resetAt.IsZero() {
			bv.resetAt = fallbackResets[bid]
		}
		if !bv.disabledAll && !bv.resetAt.IsZero() && !now.Before(bv.resetAt) {
			bv.expired, bv.resetAt, bv.quotaKnown = true, time.Time{}, false
		}
		bv.frozen = bv.disabledAll || (!bv.expired && bv.quotaKnown && bv.quotaPct <= DefaultHardQuotaFloorPct)
		if isSingleBucketReserveFamily(bv.meta.Family) && liveEnabledByFamily[bv.meta.Family] == 1 && bv.anyEnabled &&
			!(codexCatalog && strings.EqualFold(bv.meta.Family, "openai")) {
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
	agg := aggregateModelBuckets(models, now)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.models = append([]lsclient.ModelInfo(nil), models...)
	c.modelBuckets, c.labelBuckets = agg.modelBuckets, agg.labelBuckets
	for _, st := range c.entries {
		st.liveInCatalog = false
	}
	for bid, bv := range agg.byBucket {
		st := c.ensureKeyLocked(bid, defaultBucketMeta)
		st.meta, st.liveInCatalog, st.disabledAll, st.quotaKnown, st.expired = bv.meta, true, bv.disabledAll, bv.quotaKnown, bv.expired
		st.quotaPct, st.resetAt, st.verifierReservePct, st.frozen = bv.quotaPct, bv.resetAt, bv.verifierReservePct, bv.frozen
		st.checkExpiry(now)
		if bv.anyEnabled && bv.quotaKnown && !st.expired && bv.quotaPct < aimdLowQuotaPct {
			st.decrease(c.minWindow, now)
		}
	}
}

func staticOrUnmappedBucketID(enum, label, fam string) string {
	upperEnum := strings.ToUpper(strings.TrimSpace(enum))
	if bid, ok := staticEnumBucketHints[upperEnum]; upperEnum != "" && ok {
		return bid
	}
	if key := nonEmpty(enum, label); key != "" {
		if fam == "" {
			fam = AutoEnrollModel(lsclient.ModelInfo{ModelEnum: enum, Label: label}).family
		}
		return fmt.Sprintf("unmapped:%s:%s", fam, key)
	}
	return ""
}

func (c *BucketQuotaController) BucketForModel(enumOrAlias, label string) string {
	q, lbl := strings.TrimSpace(enumOrAlias), strings.TrimSpace(label)
	enum := q
	if cEnum, _, _, _, ok := CanonicalModelSpec(q); ok {
		enum = cEnum
	}
	upperEnum, lowLabel := strings.ToUpper(strings.TrimSpace(enum)), strings.ToLower(lbl)
	if c != nil {
		c.mu.Lock()
		bid := nonEmpty(c.modelBuckets[upperEnum], c.labelBuckets[lowLabel])
		c.mu.Unlock()
		if bid != "" {
			return bid
		}
	}
	if bid, ok := staticEnumBucketHints[upperEnum]; upperEnum != "" && ok {
		return bid
	}
	if cEnum, _, _, _, ok := CanonicalModelSpec(lbl); lbl != "" && ok {
		if bid, ok2 := staticEnumBucketHints[strings.ToUpper(cEnum)]; ok2 {
			return bid
		}
	}
	return staticOrUnmappedBucketID(enum, lbl, "")
}

// CanonicalBucketForModel resolves a cross-host stable bucket identifier suitable for
// remote mesh placement (RemoteHostProfileRequest.ModelBucket). When the local catalog
// fell into Tier-2 virtual clustering ("cluster:<fam>:<resetUnix>:<pct>") or an unmapped
// key, it prefers the canonical static bucket ID (e.g. "3p-wtu-daily", "gemini-flash-next")
// so peers match accurately even when reset timestamps or quota percentages differ slightly.
func (c *BucketQuotaController) CanonicalBucketForModel(enumOrAlias, label string) string {
	bid := c.BucketForModel(enumOrAlias, label)
	low := strings.ToLower(strings.TrimSpace(bid))
	if !strings.HasPrefix(low, "cluster:") && !strings.HasPrefix(low, "unmapped:") {
		return bid
	}
	q, lbl := strings.TrimSpace(enumOrAlias), strings.TrimSpace(label)
	enum := q
	if cEnum, _, _, _, ok := CanonicalModelSpec(q); ok {
		enum = cEnum
	}
	if hbid, ok := staticEnumBucketHints[strings.ToUpper(strings.TrimSpace(enum))]; hbid != "" && ok {
		return hbid
	}
	if cEnum, _, _, _, ok := CanonicalModelSpec(lbl); lbl != "" && ok {
		if hbid, ok2 := staticEnumBucketHints[strings.ToUpper(cEnum)]; hbid != "" && ok2 {
			return hbid
		}
	}
	return bid
}

func bucketStatusQuotaPct(st BucketStatus) int {
	switch {
	case st.DisabledAll || st.Frozen:
		return 0
	case st.QuotaKnown:
		pct := int(math.Round(st.QuotaPct))
		if pct < 0 {
			return 0
		}
		if pct > 100 {
			return 100
		}
		return pct
	default:
		return 100
	}
}

// AdvertisedBucketQuotas snapshots live per-bucket and per-family quota percentages for
// Comlink HostCapacity announcements. In addition to active catalog keys, it projects
// canonical static bucket aliases (e.g. "3p-wtu-daily", "gemini-next-v2", "gemini-flash-next")
// for any Tier-2 clustered buckets ("cluster:...") and filters stale non-live cluster entries
// from previous catalog refreshes so remote peers match quota floors reliably without leaking
// historical cluster keys.
func (c *BucketQuotaController) AdvertisedBucketQuotas() (map[string]int, map[string]int) {
	if c == nil {
		return nil, map[string]int{}
	}
	bucketPct := make(map[string]int)
	famPct := make(map[string]int)
	c.withLock(func(now time.Time) {
		hasCatalog := len(c.models) > 0
		authoritative := make(map[string]struct{}, len(c.entries))
		livePctByKey := make(map[string]int, len(c.entries))
		for bid, st := range c.entries {
			if st == nil || (hasCatalog && !st.liveInCatalog) {
				continue
			}
			bs := statusFromEntry(st, now)
			pct := bucketStatusQuotaPct(bs)
			bucketPct[bid] = pct
			livePctByKey[bid] = pct
			authoritative[bid] = struct{}{}
			if fam := strings.ToLower(strings.TrimSpace(bs.Family)); fam != "" {
				if prev, exists := famPct[fam]; !exists || pct > prev {
					famPct[fam] = pct
				}
			}
		}
		for upperEnum, liveBid := range c.modelBuckets {
			hbid, ok := staticEnumBucketHints[upperEnum]
			if !ok || hbid == "" || hbid == liveBid {
				continue
			}
			if _, isAuth := authoritative[hbid]; isAuth {
				continue
			}
			pct, ok := livePctByKey[liveBid]
			if !ok {
				continue
			}
			if prev, exists := bucketPct[hbid]; !exists || pct < prev {
				bucketPct[hbid] = pct
			}
		}
	})
	if len(bucketPct) == 0 {
		bucketPct = nil
	}
	return bucketPct, famPct
}

func (c *BucketQuotaController) Status(bucketID string) (BucketStatus, bool) {
	return poolLookup(c.pool(), bucketID, statusFromEntry)
}

func (c *BucketQuotaController) AllStatuses() map[string]BucketStatus {
	if c == nil {
		return map[string]BucketStatus{}
	}
	out := make(map[string]BucketStatus)
	c.withLock(func(now time.Time) {
		for bid, st := range c.entries {
			out[bid] = statusFromEntry(st, now)
		}
	})
	return out
}

func (c *BucketQuotaController) IsBucketFrozen(bucketID string) bool {
	v, _ := poolLookup(c.pool(), bucketID, (*aimdEntry).isFrozen)
	return v
}
func (c *BucketQuotaController) IsBucketDegradedQuota(bucketID string) bool {
	v, _ := poolLookup(c.pool(), bucketID, func(st *aimdEntry, now time.Time) bool {
		return st.isFrozen(now) || (!st.expired && st.quotaKnown && st.quotaPct <= DefaultSoftQuotaFloorPct)
	})
	return v
}
func (c *BucketQuotaController) IsVerifierReserveActive(bucketID string) bool {
	v, _ := poolLookup(c.pool(), bucketID, (*aimdEntry).isVerifierReserveActive)
	return v
}
func (c *BucketQuotaController) TryAcquireForRole(bucketID, role string) bool {
	return c.TryAcquireForQuotaClass(bucketID, "", role)
}
func (c *BucketQuotaController) TryAcquireForQuotaClass(bucketID, quotaClass, role string) bool {
	return c.pool().tryAcquireKey(bucketID, true, defaultBucketMeta, func(st *aimdEntry, now time.Time) bool {
		return !UsesVerifierReserve(quotaClass, role) && st.isVerifierReserveActive(now)
	})
}
func (c *BucketQuotaController) ReleaseBucket(bucketID string, was429 bool) {
	c.pool().releaseKey(bucketID, was429, true, true, defaultBucketMeta)
}
func (c *BucketQuotaController) RecordBucket429(bucketID string) int {
	return c.pool().record429Key(bucketID, true, true, defaultBucketMeta)
}
func (c *BucketQuotaController) Recent429Count(bucketID string) int {
	v, _ := poolLookup(c.pool(), bucketID, (*aimdEntry).prune429s)
	return v
}
func (c *BucketQuotaController) MarkDeferredBucket(bucketID string) {
	c.pool().setDeferred(bucketID, true, true, defaultBucketMeta)
}
func (c *BucketQuotaController) ClearDeferredBucket(bucketID string) {
	c.pool().setDeferred(bucketID, false, false, nil)
}

func (c *BucketQuotaController) isFamilyUnavailable(family string, verifier bool) bool {
	fam := strings.ToLower(strings.TrimSpace(family))
	if c == nil || fam == "" {
		return false
	}
	found, avail := false, false
	c.withLock(func(now time.Time) {
		for _, st := range c.entries {
			if st.liveInCatalog && strings.EqualFold(st.meta.Family, fam) {
				found = true
				if !st.isFrozen(now) && (verifier || !st.isVerifierReserveActive(now)) {
					avail = true
					return
				}
			}
		}
	})
	return found && !avail
}

func (c *BucketQuotaController) IsFamilyFrozenForRole(family, role string) bool {
	return c.IsFamilyUnavailableForQuotaClass(family, "", role)
}
func (c *BucketQuotaController) IsFamilyUnavailableForQuotaClass(family, quotaClass, role string) bool {
	return c.isFamilyUnavailable(family, UsesVerifierReserve(quotaClass, role))
}
func (c *BucketQuotaController) IsFamilyExhausted(family string) bool {
	return c.isFamilyUnavailable(family, true)
}
func (c *BucketQuotaController) ResetAt(bucketID string) time.Time {
	v, _ := poolLookup(c.pool(), bucketID, func(st *aimdEntry, now time.Time) time.Time { st.checkExpiry(now); return st.resetAt })
	return v
}
func (c *BucketQuotaController) ModelsSnapshot() []lsclient.ModelInfo {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.models)
}

// --- Unified Multi-Bucket Cascade Resolver (Op A/B/C/D + 3P Fallback) ---

type CascadeRequest struct {
	Requested                string
	Role                     string
	QuotaClass               string
	CostTier                 string
	WorkerWidth              int
	AllowSpillover           bool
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
	models       []lsclient.ModelInfo
	byEnum       map[string]lsclient.ModelInfo
	bucketMeta   map[string]BucketMeta
	buckets      map[string]*cascadeBucketView
	now          time.Time
	cong         CongestionSnapshot
	live3PCount  int
	has3PCatalog bool
}

func buildCascadeEvalContext(models []lsclient.ModelInfo, bc *BucketQuotaController, cong CongestionSnapshot, now time.Time) *cascadeEvalContext {
	if now.IsZero() {
		now = time.Now()
		if bc != nil {
			now = bc.now()
		}
	}
	agg := aggregateModelBuckets(models, now)
	byEnum := make(map[string]lsclient.ModelInfo, len(models))
	for _, m := range models {
		if enum := strings.TrimSpace(m.ModelEnum); enum != "" {
			byEnum[strings.ToUpper(enum)] = m
		}
	}
	if bc != nil {
		for bid, bv := range agg.byBucket {
			bv.recent429s = bc.Recent429Count(bid)
		}
	}
	return &cascadeEvalContext{
		models: models, byEnum: byEnum, bucketMeta: agg.metaMap, buckets: agg.byBucket,
		now: now, cong: cong, live3PCount: agg.live3PCount, has3PCatalog: agg.has3PCatalog,
	}
}

func (e *cascadeEvalContext) modelByEnum(enum string) (lsclient.ModelInfo, bool) {
	m, ok := e.byEnum[strings.ToUpper(strings.TrimSpace(enum))]
	return m, ok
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
	if requireAboveSoft && !bv.expired && bv.quotaKnown && bv.quotaPct <= DefaultSoftQuotaFloorPct {
		return false
	}
	if !UsesVerifierReserve(quotaClass, role) && (bv.verifierReserveActive || (overflowOnly && !bv.expired && bv.quotaKnown && bv.quotaPct <= VerifierReservePct())) {
		return false
	}
	return true
}

func matchModelInCatalog(models []lsclient.ModelInfo, query string) (lsclient.ModelInfo, string, bool) {
	q := strings.TrimSpace(query)
	if q == "" {
		return lsclient.ModelInfo{}, "", false
	}
	if cEnum, _, _, _, ok := CanonicalModelSpec(q); ok {
		for _, m := range models {
			if strings.EqualFold(strings.TrimSpace(m.ModelEnum), cEnum) {
				return m, canonicalAliasForEnum(m.ModelEnum), true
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
				return m, canonicalAliasForEnum(m.ModelEnum), true
			}
		}
	}
	return lsclient.ModelInfo{}, "", false
}

func decisionFromModel(e *cascadeEvalContext, m lsclient.ModelInfo, alias, operator string, cascaded, fallbackFrom3P bool, warning, note string) CascadeDecision {
	alias = nonEmpty(alias, canonicalAliasForEnum(m.ModelEnum))
	enrolled := AutoEnrollModel(m)
	bid := ""
	if e != nil {
		bid = e.bucketMeta[strings.TrimSpace(m.ModelEnum)].BucketID
	}
	if bid == "" {
		bid = staticOrUnmappedBucketID(m.ModelEnum, m.Label, enrolled.family)
	}
	return CascadeDecision{
		Resolved: lsclient.ResolvedModel{Enum: m.ModelEnum, Label: m.Label, Warning: warning},
		Alias:    alias, BucketID: bid, Family: enrolled.family,
		Checkpoint: InferModelCheckpoint(m.Label, m.ModelEnum, alias),
		Operator:   operator, Cascaded: cascaded, FallbackFrom3P: fallbackFrom3P, Warning: warning, Note: note,
	}
}

func makeAvoidCheckpointSet(avoid []string) map[string]bool {
	set := make(map[string]bool, len(avoid))
	for _, c := range avoid {
		if norm := strings.ToLower(strings.TrimSpace(c)); norm != "" {
			set[norm] = true
			if cp := InferModelCheckpoint(norm, norm, norm); cp != "other" {
				set[cp] = true
			}
		}
	}
	return set
}

var (
	googleEnumsByRank = map[int][]string{
		2: {mp("M381"), mp("M484"), mp("M687")},
		3: {mp("M483"), mp("M685"), mp("M686")},
		4: {mp("M260"), mp("M415"), mp("M674"), mp("M684")},
	}
	googleVerifierByRank = map[int][]string{
		2: {mp("M381"), mp("M484"), mp("M687")},
		3: {mp("M483"), mp("M685")},
		4: {mp("M260"), mp("M415"), mp("M674"), mp("M684")},
	}
	anthOverflowByRank = map[int][]string{2: {mp("M369")}, 3: {mp("M367")}, 4: {mp("M370"), mp("M371")}}
	fablePeersByRank   = map[int][]string{
		2: {mp("M500"), mp("M385")},
		3: {mp("M501"), mp("M386")},
		4: {mp("M502"), mp("M503"), mp("M504"), mp("M383"), mp("M387")},
	}
	anthVerifierLadder = []struct {
		enum, alias string
		rank        int
	}{
		{mp("M369"), "opus-low", 2}, {mp("M367"), "opus-medium", 3},
		{mp("M370"), "opus-high", 4}, {mp("M371"), "opus-max", 4},
	}
	quotaClassDefaultTier = map[string]string{
		QuotaClassTrivial: CostTierTrivial, QuotaClassStandard: CostTierStandard,
		QuotaClassComplex: CostTierComplex, QuotaClassCritical: CostTierCritical,
	}
)

// GoogleFallbackFor3P selects the best healthy equivalent-rank Google model when
// 3P (Anthropic) quota is exhausted (<=2%) or all 3P variants are disabled.
func GoogleFallbackFor3P(rank int, avoidCheckpoints []string, models []lsclient.ModelInfo, bc *BucketQuotaController, cong CongestionSnapshot) (lsclient.ResolvedModel, string, bool) {
	avoid, targetRank := makeAvoidCheckpointSet(avoidCheckpoints), max(2, min(4, rank))
	primaryEnums := googleEnumsByRank[targetRank]
	if targetRank == 3 {
		primaryEnums = []string{mp("M483"), mp("M381"), mp("M685"), mp("M686")}
	}
	backupEnums := slices.Concat(googleEnumsByRank[7-targetRank], googleEnumsByRank[2])
	if targetRank == 2 {
		backupEnums = slices.Concat(googleEnumsByRank[3], googleEnumsByRank[4], []string{mp("M198")})
	}
	if len(models) == 0 {
		for _, noAvoid := range []bool{true, false} {
			for _, enum := range primaryEnums {
				if _, label, _, _, ok := CanonicalModelSpec(enum); ok && (!noAvoid || !avoid[InferModelCheckpoint(label, enum, "")]) {
					return lsclient.ResolvedModel{Enum: enum, Label: label}, canonicalAliasForEnum(enum), true
				}
			}
		}
		return lsclient.ResolvedModel{}, "", false
	}
	eval := buildCascadeEvalContext(models, bc, cong, time.Time{})
	pickFrom := func(enums []string, noAvoid, noDegraded bool) (lsclient.ResolvedModel, string, bool) {
		var best lsclient.ModelInfo
		bestScore, found := -1e9, false
		for idx, enum := range enums {
			m, ok := eval.modelByEnum(enum)
			bv := eval.bucketOfModel(m)
			if !ok || m.Disabled || (bv != nil && (bv.frozen || bv.disabledAll || bv.recent429s >= 2)) ||
				(noAvoid && avoid[InferModelCheckpoint(m.Label, m.ModelEnum, "")]) ||
				(noDegraded && cong.IsDegraded(m.ModelEnum, m.Label)) {
				continue
			}
			quota := 100.0
			if bv != nil && bv.quotaKnown {
				quota = bv.quotaPct
			}
			score := quota - float64(idx)*5.0
			if InferModelCostRank(m.Label, m.ModelEnum, "") == targetRank {
				score += 25.0
			}
			if bv != nil && bv.meta.Unit == "WTU" && quota <= DefaultSoftQuotaFloorPct {
				score -= 20.0
			}
			if !found || score > bestScore {
				best, bestScore, found = m, score, true
			}
		}
		if found {
			return lsclient.ResolvedModel{Enum: best.ModelEnum, Label: best.Label}, canonicalAliasForEnum(best.ModelEnum), true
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

// --- Cascade Profiles Table (7 profiles unified via profile map) ---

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

type cascadeProfileSpec struct {
	defaultPrimary string
	opACodes       []string // prefix "!" marks overflowOnly
	opCCodes       []string // prefix "!" marks overflowOnly
	isAnthropic    bool
	scoreEligible  bool
}

func makeRungs(codes []string) []cascadeRung {
	out := make([]cascadeRung, len(codes))
	for i, c := range codes {
		ov := strings.HasPrefix(c, "!")
		en := mp(strings.TrimPrefix(c, "!"))
		out[i] = cascadeRung{enum: en, alias: canonicalAliasForEnum(en), overflowOnly: ov}
	}
	return out
}

func prependRung(primEnum string, rungs []cascadeRung) []cascadeRung {
	pe := strings.ToUpper(strings.TrimSpace(primEnum))
	if pe == "" {
		return rungs
	}
	out := make([]cascadeRung, 0, len(rungs)+1)
	out = append(out, cascadeRung{enum: pe, alias: canonicalAliasForEnum(pe)})
	for _, r := range rungs {
		if !strings.EqualFold(r.enum, pe) {
			out = append(out, r)
		}
	}
	return out
}

var cascadeProfileSpecs = map[string]cascadeProfileSpec{
	"google-verifier": {
		defaultPrimary: "M381",
		opACodes:       []string{"M381", "M260", "M415", "M483", "M674", "M685"},
		opCCodes:       []string{"M260", "M415", "M674", "M685"},
		scoreEligible:  true,
	},
	"anthropic-verifier": {defaultPrimary: "M370", isAnthropic: true},
	"3p-worker":          {defaultPrimary: "M370", isAnthropic: true},
	"critical": {
		defaultPrimary: "M260",
		opACodes:       []string{"M381", "M674", "M684", "!M370"},
		opCCodes:       []string{"M381", "M674", "M684", "M260", "M415", "!M370", "!M503", "!M504", "!M387"},
		scoreEligible:  true,
	},
	"standard": {
		defaultPrimary: "M381",
		opACodes:       []string{"M381", "M484", "M687", "!M369"},
		opCCodes:       []string{"M687", "M381", "M484", "!M369", "!M500", "!M385"},
		scoreEligible:  true,
	},
	"complex-wide": {
		defaultPrimary: "M381",
		opACodes:       []string{"M381", "M260", "M483", "M674", "M686", "!M367"},
		opCCodes:       []string{"M260", "M686", "M381", "M483", "!M367", "!M501", "!M386"},
		scoreEligible:  true,
	},
	"complex-deep": {
		defaultPrimary: "M260",
		opACodes:       []string{"M260", "M381", "M674", "M684", "!M370"},
		opCCodes:       []string{"M381", "M674", "M260", "M415", "!M370", "!M502", "!M503"},
		scoreEligible:  true,
	},
}

func resolveCascadeProfile(req CascadeRequest, eval *cascadeEvalContext, isAuto bool, effectiveTier string) cascadeProfile {
	role := strings.TrimSpace(req.Role)
	qc := EffectiveQuotaClass(req.QuotaClass, role)
	verifier, orchestrator := qc == QuotaClassVerifier, strings.EqualFold(role, "orchestrator")
	requested := strings.TrimSpace(req.Requested)
	if effectiveTier == "" && isAuto {
		effectiveTier = quotaClassDefaultTier[qc]
	}

	var reqEnum, reqFam string
	if !isAuto && requested != "" {
		if m, _, ok := matchModelInCatalog(eval.models, requested); ok {
			reqEnum, reqFam = strings.ToUpper(strings.TrimSpace(m.ModelEnum)), AutoEnrollModel(m).family
		} else {
			reqEnum, _, reqFam, _, _ = resolveModelOrInfer(requested)
			reqEnum = strings.ToUpper(reqEnum)
		}
	}

	if IsLiteCascadeQuery(requested) || (!verifier && isAuto && effectiveTier == CostTierTrivial) {
		floorPct, primEnum := LiteQuotaFloorPct(), mp("M198")
		if best, ok := SelectHighestLiteModel(eval.models, floorPct); ok {
			primEnum = strings.ToUpper(strings.TrimSpace(best.ModelEnum))
		}
		opA := []cascadeRung{{enum: primEnum, alias: "flash-lite"}, {enum: mp("M381"), alias: "flash-next"}, {enum: mp("M724"), alias: "hydrogen-low"}}
		opC := opA[1:]
		if req.AllowWTUForTrivial {
			extra := makeRungs([]string{"M687", "!M369"})
			opA, opC = append(opA, extra...), append(slices.Clone(opC), extra...)
		}
		return cascadeProfile{name: "trivial", primaryEnum: primEnum, primaryAlias: "flash-lite", hardFloorPct: floorPct, opARungs: opA, opCRungs: opC, isTrivial: true}
	}

	profileName := "complex-deep"
	switch {
	case verifier && reqFam == "google":
		profileName = "google-verifier"
	case verifier:
		profileName = "anthropic-verifier"
	case reqFam == "anthropic":
		profileName = "3p-worker"
	case orchestrator || (isAuto && effectiveTier == CostTierCritical) || slices.Contains([]string{mp("M260"), mp("M415")}, reqEnum):
		profileName = "critical"
	case (isAuto && effectiveTier == CostTierStandard) || slices.Contains([]string{mp("M484"), mp("M724"), mp("M381"), mp("M687")}, reqEnum):
		profileName = "standard"
	case reqEnum == mp("M483") || (isAuto && req.WorkerWidth >= 6):
		profileName = "complex-wide"
	}

	spec := cascadeProfileSpecs[profileName]
	prim := nonEmpty(reqEnum, mp(spec.defaultPrimary))
	if reqEnum == "" && profileName == "critical" && orchestrator {
		prim = mp("M415")
	}
	if spec.isAnthropic {
		peers := congPeerMap[strings.ToUpper(strings.TrimSpace(prim))]
		if len(peers) == 0 {
			peers = congPeerMap[mp("M370")]
		}
		return cascadeProfile{
			name: profileName, primaryEnum: prim, primaryAlias: canonicalAliasForEnum(prim),
			hardFloorPct: DefaultHardQuotaFloorPct, opARungs: []cascadeRung{{enum: prim, alias: canonicalAliasForEnum(prim)}},
			opCRungs: peers, isAnthropic: true,
		}
	}
	opA := makeRungs(spec.opACodes)
	if profileName == "google-verifier" {
		opA = prependRung(prim, opA)
		if _, ok := eval.modelByEnum(mp("M415")); !ok {
			for i := range opA {
				if opA[i].enum == mp("M415") {
					opA[i] = cascadeRung{enum: mp("M260"), alias: "pro-next"}
				}
			}
		}
	} else {
		opA = prependRung(prim, opA)
	}
	return cascadeProfile{name: profileName, primaryEnum: prim, primaryAlias: canonicalAliasForEnum(prim), hardFloorPct: DefaultHardQuotaFloorPct, opARungs: opA, opCRungs: makeRungs(spec.opCCodes), scoreEligible: spec.scoreEligible}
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
		return capVal / (baseTokens * ModelWTUWeight(m.Label, m.ModelEnum, ""))
	}
	return capVal / DefaultEstCallsPerTask
}

func scoreCascadeCandidate(e *cascadeEvalContext, m lsclient.ModelInfo, rungIdx int, req CascadeRequest, primFullTasks float64, primBid string) float64 {
	_ = primFullTasks
	bv := e.bucketOfModel(m)
	burnUrgency, isWTU, candBid := 0.0, false, ""
	if bv != nil {
		candBid, isWTU = bv.meta.BucketID, strings.EqualFold(bv.meta.Unit, "WTU")
		pct := 100.0
		if bv.quotaKnown {
			pct = bv.quotaPct
		}
		// Next buckets (Pro Next, Flash Next) target 0% (hard floor 2%);
		// Secondary Google buckets (Hydrogen, Neon) preserve a ~10% residual lead buffer behind Next.
		effPct := pct
		if isSecondaryGoogleBucket(candBid) {
			effPct = max(0.0, pct-NextLeadMarginPct())
		}
		hours := DefaultUrgencyHorizonHours
		if !bv.resetAt.IsZero() {
			hours = max(0.25, min(DefaultUrgencyHorizonHours, bv.resetAt.Sub(e.now).Hours()))
		}
		pacePctPerHr := effPct / hours
		reserveRamp := max(0.0, min(1.0, (pct-DefaultHardQuotaFloorPct)/10.0))
		burnUrgency = min(DefaultUrgencyCap, math.Log1p(pacePctPerHr*4.0)) * reserveRamp
	}
	tierFitPenalty := 0.0
	if rungIdx > 0 {
		primNext := isNextModelBucket(primBid)
		candNext := isNextModelBucket(candBid)
		switch {
		case primNext && !candNext:
			tierFitPenalty = DefaultNextToSecondaryPenalty + float64(rungIdx-1)*0.25
		case !primNext && candNext:
			tierFitPenalty = -DefaultSecondaryToNextBonus + float64(rungIdx-1)*0.10
		case strings.EqualFold(primBid, BucketGeminiProNext) && strings.EqualFold(candBid, BucketGeminiFlashNext):
			tierFitPenalty = DefaultProToFlashNextPenalty
		case strings.EqualFold(primBid, BucketGeminiFlashNext) && strings.EqualFold(candBid, BucketGeminiProNext):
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
	curModel, curAlias, curFound := matchModelInCatalog(e.models, nonEmpty(req.CurrentEnum, req.CurrentLabel))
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
			return sticky("warm lease kept on 3p-wtu-daily to finish active lease above hard 2% floor")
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
	candModel, _, candFound := matchModelInCatalog(e.models, dec.Resolved.Enum)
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
	if !strings.EqualFold(AutoEnrollModel(curModel).family, AutoEnrollModel(candModel).family) {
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
	primRank := InferModelCostRank(primModel.Label, profile.primaryEnum, profile.primaryAlias)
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
		if dec, ok := fb3P(fmt.Sprintf("3p-wtu-daily at %.1f%% <= %.0f%% verifier reserve -> Google fallback", primBV.quotaPct, primBV.verifierReservePct)); ok {
			return dec, true, nil
		}
	}
	return CascadeDecision{}, false, nil
}

func tryResolveOpD(eval *cascadeEvalContext, req CascadeRequest, profile cascadeProfile, primModel lsclient.ModelInfo, primBV *cascadeBucketView) (CascadeDecision, bool) {
	if !primModel.Disabled || (primBV != nil && (eval.isBucketFrozenForFloor(primBV, profile.hardFloorPct) || primBV.recent429s >= 2)) {
		return CascadeDecision{}, false
	}
	primWeight, enumU := ModelWTUWeight(primModel.Label, primModel.ModelEnum, ""), strings.ToUpper(strings.TrimSpace(primModel.ModelEnum))
	for _, subEnum := range opDSubMap[enumU] {
		if sub, ok := eval.modelByEnum(subEnum); ok && !sub.Disabled && ModelWTUWeight(sub.Label, sub.ModelEnum, "") <= primWeight &&
			eval.isModelAvailableForQuotaClass(sub, req.QuotaClass, req.Role, profile.hardFloorPct, false, false) {
			alias := canonicalAliasForEnum(sub.ModelEnum)
			return stickDecision(eval, req, profile, sub, alias, "op_d", true, false,
				fmt.Sprintf("Op D disabled substitution: %s disabled -> %s (%s)", primModel.Label, sub.Label, alias)), true
		}
	}
	if InferModelCheckpoint(primModel.Label, primModel.ModelEnum, "") == "opus-5.5" && allOpusDisabled(eval) {
		ver := UsesVerifierReserve(req.QuotaClass, req.Role)
		eligible3P := primBV == nil || (ver && !primBV.frozen) || (!ver && !primBV.verifierReserveActive && (!primBV.quotaKnown || primBV.quotaPct > VerifierReservePct()))
		if eligible3P {
			fallbacks := opusOutageMap[enumU]
			if len(fallbacks) == 0 {
				fallbacks = opusOutageMap[mp("M370")]
			}
			for _, fbEnum := range fallbacks {
				if fb, ok := eval.modelByEnum(fbEnum); ok && !fb.Disabled && eval.isModelAvailableForQuotaClass(fb, req.QuotaClass, req.Role, DefaultHardQuotaFloorPct, false, !ver) {
					alias := canonicalAliasForEnum(fb.ModelEnum)
					return stickDecision(eval, req, profile, fb, alias, "op_d", true, false,
						fmt.Sprintf("Op D full Opus 5.5 outage fallback -> %s (%s)", fb.Label, alias)), true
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
	eval := buildCascadeEvalContext(models, req.Buckets, req.Congestion, req.Now)
	requestedTrim, effectiveTier := strings.TrimSpace(req.Requested), NormalizeCostTier(req.CostTier)
	isAuto := req.IsAuto || requestedTrim == "" || strings.EqualFold(requestedTrim, "auto")
	if strings.HasPrefix(strings.ToLower(requestedTrim), "auto:") {
		isAuto = true
		effectiveTier = nonEmpty(effectiveTier, NormalizeCostTier(strings.TrimPrefix(strings.ToLower(requestedTrim), "auto:")))
	}
	if EffectiveQuotaClass(req.QuotaClass, req.Role) == QuotaClassZeroToken && isAuto {
		return CascadeDecision{Operator: "zero_token", Note: "quota_class=zero_token: executable agent bypasses LLM model cascade"}, nil
	}
	if IsCodexModelCatalog(models) {
		return resolveCodexCascade(models, req)
	}
	if !isAuto && !IsLiteCascadeQuery(requestedTrim) && !req.AllowSpillover {
		if m, alias, ok := matchModelInCatalog(models, requestedTrim); ok {
			warn := ""
			if bv := eval.bucketOfModel(m); !UsesVerifierReserve(req.QuotaClass, req.Role) && bv != nil && bv.verifierReserveActive {
				warn = fmt.Sprintf("explicit worker pin %s targets %s at %.1f%% (<= %.0f%% verifier reserve)", alias, bv.meta.BucketID, bv.quotaPct, bv.verifierReservePct)
			}
			return decisionFromModel(eval, m, alias, "pinned", false, false, warn, ""), nil
		}
		if cEnum, cLabel, _, _, ok := CanonicalModelSpec(requestedTrim); ok {
			return decisionFromModel(eval, lsclient.ModelInfo{ModelEnum: cEnum, Label: cLabel}, canonicalAliasForEnum(cEnum), "pinned", false, false, "", ""), nil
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
		if cEnum, cLabel, _, _, ok := CanonicalModelSpec(profile.primaryEnum); ok {
			return decisionFromModel(eval, lsclient.ModelInfo{ModelEnum: cEnum, Label: cLabel}, profile.primaryAlias, "primary", false, false, "", ""), nil
		}
		return CascadeDecision{}, fmt.Errorf("no eligible live model found for %q", req.Requested)
	}

	ftPair := []cascadeRung{{enum: mp("M381"), alias: "flash-next"}, {enum: mp("M674"), alias: "hydrogen-xhigh"}}
	wtuOffloadPair := []cascadeRung{{enum: mp("M381"), alias: "flash-next"}, {enum: mp("M260"), alias: "pro-next"}, {enum: mp("M674"), alias: "hydrogen-xhigh"}}
	if !primHardUnavailable && !primModel.Disabled && primBV != nil {
		isNeonTeamfood := strings.Contains(strings.ToLower(primBV.meta.BucketID), "teamfood") ||
			(InferModelCheckpoint(primModel.Label, primModel.ModelEnum, profile.primaryAlias) == "neon" && strings.EqualFold(primBV.meta.Unit, "WTU"))
		quotaLow := !primBV.expired && primBV.quotaKnown && primBV.quotaPct <= TeamfoodSoftOffloadPct()
		if profile.name == "complex-deep" && isNeonTeamfood && (quotaLow || req.EstCtxTokens >= DefaultWTUOffloadCtxTokens) {
			reason := fmt.Sprintf("est_ctx_tokens %d >= %d", req.EstCtxTokens, DefaultWTUOffloadCtxTokens)
			if quotaLow {
				reason = fmt.Sprintf("%s at %.1f%% <= %.0f%% soft offload", primBV.meta.BucketID, primBV.quotaPct, TeamfoodSoftOffloadPct())
			}
			if best, alias, ok := selectBestFlashTrustPair(eval, req, wtuOffloadPair, true); ok {
				return stickDecision(eval, req, profile, best, alias, "wtu_soft_offload", true, false, fmt.Sprintf("WTU soft-offload (%s) -> %s (%s)", reason, best.Label, alias)), nil
			}
		}
		if (profile.name == "critical" || profile.name == "complex-deep") && strings.EqualFold(profile.primaryEnum, mp("M260")) &&
			!primBV.expired && primBV.quotaKnown && primBV.quotaPct > profile.hardFloorPct && primBV.quotaPct <= DefaultCriticalOrchestratorOffloadPct {
			if best, alias, ok := selectBestFlashTrustPair(eval, req, ftPair, true); ok {
				return stickDecision(eval, req, profile, best, alias, "orchestrator_offload", true, false,
					fmt.Sprintf("Critical offload (%s at %.1f%% <= %.0f%%) -> %s (%s)", primBV.meta.BucketID, primBV.quotaPct, DefaultCriticalOrchestratorOffloadPct, best.Label, alias)), nil
			}
		}
		if !primBV.expired && strings.EqualFold(primBV.meta.Unit, "WTU") && primBV.quotaKnown && primBV.quotaPct > DefaultHardQuotaFloorPct && primBV.quotaPct <= DefaultSoftQuotaFloorPct {
			primWeight := ModelWTUWeight(primModel.Label, primModel.ModelEnum, "")
			for _, candEnum := range opBChainMap[strings.ToUpper(strings.TrimSpace(primModel.ModelEnum))] {
				if cand, ok := eval.modelByEnum(candEnum); ok && !cand.Disabled && ModelWTUWeight(cand.Label, cand.ModelEnum, "") <= primWeight {
					alias := canonicalAliasForEnum(cand.ModelEnum)
					return stickDecision(eval, req, profile, cand, alias, "op_b", true, false,
						fmt.Sprintf("Op B WTU soft throttle (%s at %.1f%% in 2%%..15%%) -> %s (%s)", primBV.meta.BucketID, primBV.quotaPct, cand.Label, alias)), nil
				}
			}
		}
	}

	if req.Congestion.Available && !req.Congestion.Stale && req.Congestion.IsDegraded(primModel.ModelEnum, primModel.Label) {
		primWeight := ModelWTUWeight(primModel.Label, primModel.ModelEnum, "")
		for _, rung := range profile.opCRungs {
			cand, ok := eval.modelByEnum(rung.enum)
			if !ok || strings.EqualFold(rung.enum, primModel.ModelEnum) ||
				!eval.isModelAvailableForQuotaClass(cand, req.QuotaClass, req.Role, DefaultHardQuotaFloorPct, true, rung.overflowOnly) {
				continue
			}
			candBV := eval.bucketOfModel(cand)
			if ModelWTUWeight(cand.Label, cand.ModelEnum, "") > primWeight && candBV != nil && !candBV.expired && candBV.quotaKnown && candBV.quotaPct <= DefaultUpWeight3PFloorPct {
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
		bestModel, bestAlias, bestIdx := primModel, profile.primaryAlias, 0
		primFull := fullBucketTasks(eval, primModel, req)
		bestScore := scoreCascadeCandidate(eval, primModel, 0, req, primFull, primBV.meta.BucketID)
		visited, sameBucketSkipped := map[string]bool{primBV.meta.BucketID: true}, 0
		primDegraded := req.Congestion.IsDegraded(primModel.ModelEnum, primModel.Label) || req.Congestion.Penalty(primModel.ModelEnum, primModel.Label) > 0 || primBV.recent429s > 0
		primIsNext := isNextModelBucket(primBV.meta.BucketID)
		leadMargin := NextLeadMarginPct()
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
			candIsNext := isNextModelBucket(candBV.meta.BucketID)
			candIsSec := isSecondaryGoogleBucket(candBV.meta.BucketID)
			// Next buckets accept promoted traffic all the way down to the 2% hard floor;
			// Secondary buckets (Hydrogen, Neon) preserve their ~10% lead buffer during Step-7 pacing.
			candFloor, candRequireSoft := DefaultHardQuotaFloorPct, true
			if candIsNext {
				candRequireSoft = false
			} else if candIsSec {
				candFloor, candRequireSoft = DefaultSecondaryScoreFloorPct, false
			}
			if !eval.isModelAvailableForQuotaClass(cand, req.QuotaClass, req.Role, candFloor, candRequireSoft, false) {
				continue
			}
			// Guard 1: Never let a Secondary bucket (Hydrogen/Neon) steal off a healthy Next bucket
			// unless Secondary has strictly more remaining quota than Next + NextLeadMarginPct (~10%).
			if primIsNext && candIsSec && !primDegraded && candBV.quotaKnown && candBV.quotaPct <= primBV.quotaPct+leadMargin {
				continue
			}
			// Guard 2: Do not downgrade healthy Pro Next onto Flash Next when Pro Next has >= Flash Next %.
			if strings.EqualFold(primBV.meta.BucketID, BucketGeminiProNext) && strings.EqualFold(candBV.meta.BucketID, BucketGeminiFlashNext) && !primDegraded && candBV.quotaKnown && candBV.quotaPct <= primBV.quotaPct {
				continue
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

func allOpusDisabled(e *cascadeEvalContext) bool {
	return !slices.ContainsFunc([]string{"M369", "M367", "M370", "M371"}, func(c string) bool {
		m, ok := e.modelByEnum(mp(c))
		return ok && !m.Disabled
	})
}

// ResolveModelWithCascade resolves a model request through the unified cascade
// pipeline using the live Language Server catalog.
func ResolveModelWithCascade(ctx context.Context, ls lsclient.API, req CascadeRequest) (CascadeDecision, error) {
	if ls != nil {
		if models, err := ls.GetModels(ctx); err == nil && len(models) > 0 {
			if req.Buckets != nil {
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
			target = resolveAutoModel(req.Role, req.WorkerWidth, 0, tier)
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
	MaxRank                  int
	RequireStrictCrossFamily bool
	AvoidCheckpoints         []string
	CustomLadder             []string
	Models                   []lsclient.ModelInfo
	Buckets                  *BucketQuotaController
	Congestion               CongestionSnapshot
}

// SelectNextVerticalRung picks the next healthy higher-capability model rung.
func SelectNextVerticalRung(req VerticalEscalationRequest) (alias, enum, label, family, note string, fallbackFrom3P, ok bool) {
	eval, hasCatalog := buildCascadeEvalContext(req.Models, req.Buckets, req.Congestion, time.Time{}), len(req.Models) > 0
	curEnum, curLabel, curReq := strings.ToUpper(strings.TrimSpace(req.CurrentEnum)), strings.TrimSpace(req.CurrentLabel), strings.TrimSpace(req.CurrentRequested)
	if curEnum == "" && curReq != "" {
		if cEnum, cLabel, _, _, found := CanonicalModelSpec(curReq); found {
			curEnum, curLabel = strings.ToUpper(cEnum), nonEmpty(curLabel, cLabel)
		}
	}
	curRank := InferModelCostRank(curLabel, curEnum, curReq)
	curFam := AutoEnrollModel(lsclient.ModelInfo{ModelEnum: curEnum, Label: curLabel}).family
	if curFam == "other" && curReq != "" {
		curFam = inferModelFamily(curLabel, curEnum, curReq)
	}
	maxRank := 4
	if req.MaxRank > 0 && req.MaxRank < maxRank {
		maxRank = req.MaxRank
	}
	isAvailable := func(en string, overflowOnly bool) (lsclient.ModelInfo, bool) {
		enU := strings.ToUpper(strings.TrimSpace(en))
		if !hasCatalog {
			if cEnum, cLabel, _, _, found := CanonicalModelSpec(enU); found {
				return lsclient.ModelInfo{ModelEnum: cEnum, Label: cLabel}, true
			}
			return lsclient.ModelInfo{}, false
		}
		m, found := eval.modelByEnum(enU)
		return m, found && eval.isModelAvailableForQuotaClass(m, req.QuotaClass, req.Role, DefaultHardQuotaFloorPct, false, overflowOnly)
	}
	isHealthy := func(m lsclient.ModelInfo) bool { return !req.Congestion.IsDegraded(m.ModelEnum, m.Label) }
	pickGoogle := func(enums []string, wantHealthy bool) (lsclient.ModelInfo, string, bool) {
		for _, en := range enums {
			if m, avail := isAvailable(en, false); avail && !strings.EqualFold(en, curEnum) && (!wantHealthy || isHealthy(m)) {
				return m, canonicalAliasForEnum(m.ModelEnum), true
			}
		}
		return lsclient.ModelInfo{}, "", false
	}
	pickAnthPeers := func(peers []string, overflowOnly, needHealthy bool) (lsclient.ModelInfo, string, bool) {
		for _, en := range peers {
			if m, avail := isAvailable(en, overflowOnly); avail && (!needHealthy || isHealthy(m)) {
				return m, canonicalAliasForEnum(m.ModelEnum), true
			}
		}
		return lsclient.ModelInfo{}, "", false
	}
	try3PFallback := func(phase string) (string, string, string, string, string, bool, bool) {
		if curFam != "anthropic" || !hasCatalog || !eval.is3PExhausted() {
			return "", "", "", "", "", false, false
		}
		targetRank := min(curRank, maxRank)
		if res, fbAlias, found := GoogleFallbackFor3P(targetRank, req.AvoidCheckpoints, req.Models, req.Buckets, req.Congestion); found {
			return fbAlias, res.Enum, res.Label, "google", fmt.Sprintf("3P exhausted during %s -> equivalent-rank Google fallback %s (%s)", phase, res.Label, fbAlias), true, true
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

	if IsCodexModelCatalog(req.Models) || (!hasCatalog && IsCodexModelID(nonEmpty(curEnum, nonEmpty(curLabel, curReq)))) {
		return selectNextCodexVerticalRung(req)
	}

	if UsesVerifierReserve(req.QuotaClass, req.Role) {
		if curFam == "anthropic" {
			if hasCatalog && eval.is3PExhausted() {
				if req.RequireStrictCrossFamily {
					return "", "", "", "", ErrStrictCrossFamilyExhausted.Error(), false, false
				}
				return try3PFallback("verifier escalation")
			}
			start := len(anthVerifierLadder)
			for i, step := range anthVerifierLadder {
				if strings.EqualFold(step.enum, curEnum) {
					start = i + 1
					break
				}
				if step.rank > curRank && start == len(anthVerifierLadder) {
					start = i
				}
			}
			for _, step := range anthVerifierLadder[start:] {
				if req.MaxRank > 0 && step.rank > req.MaxRank {
					continue
				}
				var peerEnums []string
				for _, p := range congPeerMap[step.enum] {
					peerEnums = append(peerEnums, p.enum)
				}
				if m, avail := isAvailable(step.enum, false); avail {
					if bv := eval.bucketOfModel(m); !isHealthy(m) && (bv == nil || !bv.quotaKnown || bv.quotaPct > DefaultUpWeight3PFloorPct) {
						if pm, pal, pok := pickAnthPeers(peerEnums, false, true); pok {
							return pal, pm.ModelEnum, pm.Label, "anthropic", "verifier vertical escalation (Opus degraded, 3P > 40%) -> " + pal, false, true
						}
					}
					return step.alias, m.ModelEnum, m.Label, "anthropic", "verifier vertical escalation -> " + step.alias, false, true
				}
				if hasCatalog && allOpusDisabled(eval) {
					if pm, pal, pok := pickAnthPeers(peerEnums, false, false); pok {
						return pal, pm.ModelEnum, pm.Label, "anthropic", "verifier vertical escalation (Opus outage) -> " + pal, false, true
					}
				}
			}
			return "", "", "", "", "", false, false
		}
		for _, wh := range []bool{true, false} {
			if curEnum == mp("M674") && (req.MaxRank == 0 || req.MaxRank >= 4) {
				if m, al, found := pickGoogle([]string{mp("M415"), mp("M260")}, wh); found {
					return al, m.ModelEnum, m.Label, "google", "google verifier escalation -> " + al, false, true
				}
			}
		}
		for _, r := range []int{2, 3, 4} {
			if r <= curRank || r > maxRank {
				continue
			}
			for _, wh := range []bool{true, false} {
				if m, al, found := pickGoogle(googleVerifierByRank[r], wh); found {
					return al, m.ModelEnum, m.Label, "google", "google verifier escalation -> " + al, false, true
				}
			}
		}
		return "", "", "", "", "", false, false
	}

	if al, en, lb, fm, nt, fb, found := try3PFallback("worker escalation"); found {
		return al, en, lb, fm, nt, fb, true
	}
	if curRank == 1 && hasCatalog && (req.MaxRank == 0 || req.MaxRank >= 2) {
		if curM, found := eval.modelByEnum(curEnum); found {
			curBV := eval.bucketOfModel(curM)
			if curM.Disabled || (curBV != nil && eval.isBucketFrozenForFloor(curBV, LiteQuotaFloorPct())) {
				if m381, avail := isAvailable(mp("M381"), false); avail && isHealthy(m381) {
					return "flash-next", m381.ModelEnum, m381.Label, "google", "R1 Flash Lite <=5% quota -> Op A bridge to flash-next (M381)", false, true
				}
			}
		}
	}
	for r := max(2, curRank+1); r <= maxRank; r++ {
		if m, al, found := pickGoogle(googleEnumsByRank[r], true); found {
			return al, m.ModelEnum, m.Label, "google", fmt.Sprintf("worker vertical escalation R%d->R%d -> %s", curRank, r, al), false, true
		}
		if hasCatalog {
			if m, al, ok := pickAnthPeers(anthOverflowByRank[r], true, true); ok {
				return al, m.ModelEnum, m.Label, "anthropic", fmt.Sprintf("worker vertical escalation R%d->R%d (all Google R%d unavailable, 3P > 40%% overflow) -> %s", curRank, r, r, al), false, true
			}
			if _, _, anyAnth := pickAnthPeers(anthOverflowByRank[r], true, false); anyAnth {
				if fm, al, ok := pickAnthPeers(fablePeersByRank[r], true, true); ok {
					return al, fm.ModelEnum, fm.Label, "anthropic", fmt.Sprintf("worker vertical escalation R%d->R%d (3P > 40%% Fable congestion peer) -> %s", curRank, r, al), false, true
				}
			}
		}
		if m, al, found := pickGoogle(googleEnumsByRank[r], false); found {
			return al, m.ModelEnum, m.Label, "google", fmt.Sprintf("worker vertical escalation R%d->R%d (degraded fallback) -> %s", curRank, r, al), false, true
		}
	}
	if curEnum == mp("M370") && maxRank >= 4 {
		if m, avail := isAvailable(mp("M371"), true); avail {
			return "opus-max", m.ModelEnum, m.Label, "anthropic", "worker escalation to opus-max ceiling", false, true
		}
	}
	return "", "", "", "", "", false, false
}

func selectBestFlashTrustPair(eval *cascadeEvalContext, req CascadeRequest, pair []cascadeRung, requireAboveSoft bool) (lsclient.ModelInfo, string, bool) {
	if eval == nil || len(pair) == 0 {
		return lsclient.ModelInfo{}, "", false
	}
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
			if isNextModelBucket(bv.meta.BucketID) {
				candSoft = false
			} else if isSecondaryGoogleBucket(bv.meta.BucketID) {
				candFloor, candSoft = DefaultSecondaryScoreFloorPct, false
			}
		}
		if !eval.isModelAvailableForQuotaClass(m, req.QuotaClass, req.Role, candFloor, candSoft, false) {
			continue
		}
		score := scoreCascadeCandidate(eval, m, 0, req, primFull, primBid)
		if bv := eval.bucketOfModel(m); bv != nil && isNextModelBucket(bv.meta.BucketID) {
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
// 40k Flash Trust ladder while preserving cross-family verifiers and enforcing
// the Rank-2 warm-lease floor.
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
	curEnum, curLabel := strings.ToUpper(strings.TrimSpace(req.CurrentEnum)), strings.TrimSpace(req.CurrentLabel)
	if curEnum == "" && curLabel != "" {
		if cEnum, cLabel, _, _, found := CanonicalModelSpec(curLabel); found {
			curEnum, curLabel = strings.ToUpper(cEnum), cLabel
		}
	}
	curRank := InferModelCostRank(curLabel, curEnum, "")
	if curRank <= 1 {
		return "", "", "", "", "", false
	}
	if IsCodexModelCatalog(models) || (len(models) == 0 && IsCodexModelID(nonEmpty(curEnum, nonEmpty(curLabel, req.InitialModel)))) {
		return selectNextCodexAnnealRung(req, models)
	}
	eval := buildCascadeEvalContext(models, req.Buckets, req.Congestion, time.Time{})
	cascReq := CascadeRequest{Role: req.Role, QuotaClass: req.QuotaClass, WarmLease: req.WarmLease, EstCtxTokens: req.EstCtxTokens, Buckets: req.Buckets, Congestion: req.Congestion, Now: eval.now}
	curDisplay := nonEmpty(nonEmpty(curLabel, curEnum), nonEmpty(req.InitialModel, "current"))
	pickPool := func(codes []string) (lsclient.ModelInfo, string, bool) {
		rungs := makeRungs(codes)
		if len(models) == 0 {
			if cEnum, cLabel, _, _, known := CanonicalModelSpec(rungs[0].enum); known {
				return lsclient.ModelInfo{ModelEnum: cEnum, Label: cLabel}, rungs[0].alias, true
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
		return al, m.ModelEnum, m.Label, AutoEnrollModel(m).family, msg, true
	}
	if curRank >= 4 && curEnum != mp("M674") {
		if m, al, found := pickPool([]string{"M381", "M674"}); found {
			return retModel(m, al, fmt.Sprintf("top-down anneal R4->FlashTrust (%s -> %s)", curDisplay, al))
		}
		if m, al, found := pickPool([]string{"M484"}); found {
			return retModel(m, al, fmt.Sprintf("top-down anneal fallback (%s -> %s)", curDisplay, al))
		}
		return "", "", "", "", "", false
	}
	if curRank == 3 || curEnum == mp("M674") || curEnum == mp("M687") {
		if m, al, found := pickPool([]string{"M381", "M484"}); found && !strings.EqualFold(m.ModelEnum, curEnum) {
			return retModel(m, al, fmt.Sprintf("top-down anneal -> FlashTrust R2 (%s -> %s)", curDisplay, al))
		}
		if curEnum == mp("M687") {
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
		return "flash-lite", mp("M198"), "Gemini 3.5 Flash Lite", "google", fmt.Sprintf("top-down anneal R2->R1 (%s -> flash-lite)", curDisplay), true
	}
	best, found := SelectHighestLiteModel(models, LiteQuotaFloorPct())
	if !found || (req.WarmLease && !allowReadOnlyOrTrivial && !IsNextGenLiteModel(best)) {
		return "", "", "", "", "", false
	}
	al := canonicalAliasForEnum(best.ModelEnum)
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
	out := make([]EnrichedModelInfo, 0, len(models))
	for _, m := range models {
		enrolled, meta := AutoEnrollModel(m), eval.bucketMeta[strings.TrimSpace(m.ModelEnum)]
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
			Family: enrolled.family, Checkpoint: InferModelCheckpoint(m.Label, m.ModelEnum, ""),
			CostRank: enrolled.rank, RoleTag: ModelRoleTag(m), Frozen: frozen, VerifierReserveActive: reserveActive,
			ServingPool: p.ServingPool, CongestionBucket: p.Bucket, DegradedArmShare: p.DegradedArmShare, CongestionStale: snap.Stale,
		})
	}
	return out
}
