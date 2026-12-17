// Package placement evaluates scheduling facts without owning mutable resources.
package placement

import (
	"sort"
	"strings"
	"unicode"

	"github.com/WillBeebe/nectere/internal/swarm/model"
)

const (
	CostTierTrivial  = "trivial"
	CostTierStandard = "standard"
	CostTierComplex  = "complex"
	CostTierCritical = "critical"

	AnnealingModeOff        = "off"
	AnnealingModeBalanced   = "balanced"
	AnnealingModeAggressive = "aggressive"
)

const nonFariTextSentinel = "__non_fari_text__"

var (
	costTierAliasMap = map[string]string{}
	fariBoolFalse    = []uint16{0}
	fariBoolTrue     = []uint16{1}
	crossFamilyPairs = map[string]string{
		"google":    "anthropic",
		"anthropic": "google",
		"xai":       "google",
		"openai":    "google",
	}
	liteThinkRanks = []struct {
		tok   string
		score int
	}{{"highest", 6}, {"max", 5}, {"xhigh", 4}, {"high", 3}, {"medium", 1}, {"med", 1}, {"low", 0}}
)

func fariBoolGlyph(b bool) []uint16 {
	if b {
		return fariBoolTrue
	}
	return fariBoolFalse
}

// sanitizeFariKeywordInput trims and lowercases s (Fari 2 does not yet support
// whitespace trimming or case-folding) and substitutes a non-empty wildcard
// sentinel when normalized text exceeds maxFariTextBytes (2,048) or contains
// non-printable-ASCII / invalid-UTF-8 bytes.
func sanitizeFariKeywordInput(s string) string {
	low := strings.ToLower(strings.TrimSpace(s))
	if low == "" {
		return ""
	}
	if len(low) > maxFariTextBytes {
		return nonFariTextSentinel
	}
	for i := 0; i < len(low); i++ {
		if low[i] < 32 || low[i] > 126 {
			return nonFariTextSentinel
		}
	}
	return low
}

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

// CostTierRank returns the 1..4 rank for a canonical or aliased cost tier, or 0 for unknown/empty tiers.
func CostTierRank(tier string) int {
	res, err := DecidePolicyTier(DecidePolicyTierInput{
		Mode: "rank",
		Text: sanitizeFariKeywordInput(tier),
	})
	if err != nil {
		return 0
	}
	switch res {
	case "1":
		return 1
	case "2":
		return 2
	case "3":
		return 3
	case "4":
		return 4
	default:
		return 0
	}
}

// CostTierWeight returns the relative cost weight (1, 2, 4, 8) for tier, defaulting to 1.
func CostTierWeight(tier string) uint64 {
	res, err := DecidePolicyTier(DecidePolicyTierInput{
		Mode: "weight",
		Text: sanitizeFariKeywordInput(tier),
	})
	if err != nil {
		return 1
	}
	switch res {
	case "2":
		return 2
	case "4":
		return 4
	case "8":
		return 8
	default:
		return 1
	}
}

// ClampCostTierRank clamps rank into the valid [1, 4] cost tier range.
func ClampCostTierRank(rank int) int {
	res, err := DecidePolicyTier(DecidePolicyTierInput{
		Mode: "clamp_rank",
		Rank: uint64(max(0, rank)),
	})
	if err != nil {
		return 1
	}
	switch res {
	case "2":
		return 2
	case "3":
		return 3
	case "4":
		return 4
	default:
		return 1
	}
}

// CostTierFromRank maps a rank (clamped to [1, 4]) to its canonical cost tier.
func CostTierFromRank(rank int) string {
	res, err := DecidePolicyTier(DecidePolicyTierInput{
		Mode: "from_rank",
		Rank: uint64(max(0, rank)),
	})
	if err != nil {
		return CostTierTrivial
	}
	switch res {
	case "standard":
		return CostTierStandard
	case "complex":
		return CostTierComplex
	case "critical":
		return CostTierCritical
	default:
		return CostTierTrivial
	}
}

// TierRankOrder returns the preference and spillover rank sequence for a cost tier.
func TierRankOrder(tier string) []int {
	switch NormalizeCostTier(tier) {
	case CostTierTrivial:
		return []int{1, 2, 3, 4}
	case CostTierComplex:
		return []int{3, 4, 2, 1}
	case CostTierCritical:
		return []int{4, 3, 2, 1}
	default:
		return []int{2, 3, 1, 4}
	}
}

// QuotaClassDefaultTier maps a tier-bound quota class to its default canonical cost tier.
func QuotaClassDefaultTier(quotaClass string) string {
	res, err := DecidePolicyTier(DecidePolicyTierInput{
		Mode: "quota_class",
		Text: sanitizeFariKeywordInput(quotaClass),
	})
	if err != nil {
		return ""
	}
	switch res {
	case "trivial":
		return CostTierTrivial
	case "standard":
		return CostTierStandard
	case "complex":
		return CostTierComplex
	case "critical":
		return CostTierCritical
	default:
		return ""
	}
}

// NormalizeAnnealingMode maps friendly annealing mode tokens to canonical constants.
func NormalizeAnnealingMode(s string) string {
	res, err := DecideAnnealAndFamily(DecideAnnealAndFamilyInput{
		Mode:           "anneal",
		Text:           sanitizeFariKeywordInput(s),
		IsAuto:         fariBoolFalse,
		StrictPin:      fariBoolFalse,
		AllowSpillover: fariBoolFalse,
	})
	if err != nil {
		return ""
	}
	switch res {
	case "off":
		return AnnealingModeOff
	case "balanced":
		return AnnealingModeBalanced
	case "aggressive":
		return AnnealingModeAggressive
	default:
		return ""
	}
}

// IsLiteCascadeQuery returns true ONLY for logical Flash Lite aliases that
// participate in dynamic highest-thinking/next-gen lite selection and quota spillover.
func IsLiteCascadeQuery(q string) bool {
	res, err := DecideAnnealAndFamily(DecideAnnealAndFamilyInput{
		Mode:           "lite_cascade",
		Text:           sanitizeFariKeywordInput(q),
		IsAuto:         fariBoolFalse,
		StrictPin:      fariBoolFalse,
		AllowSpillover: fariBoolFalse,
	})
	return err == nil && res == "yes"
}

// ParseAutoRequest determines whether a request is auto-routed and resolves its
// effective normalized cost tier (including "auto:<tier>" syntax).
func ParseAutoRequest(requested, costTier string, isAuto bool) (bool, string) {
	requestedTrim := strings.TrimSpace(requested)
	effectiveTier := NormalizeCostTier(costTier)
	auto := isAuto || requestedTrim == "" || strings.EqualFold(requestedTrim, "auto")
	low := strings.ToLower(requestedTrim)
	if strings.HasPrefix(low, "auto:") {
		auto = true
		if effectiveTier == "" {
			effectiveTier = NormalizeCostTier(strings.TrimPrefix(low, "auto:"))
		}
	}
	return auto, effectiveTier
}

// ShouldUseStrictPin reports whether a model request takes the pinned fast-path
// without cascade spillover.
func ShouldUseStrictPin(requested string, isAuto, strictPin, allowSpillover bool) bool {
	res, err := DecideAnnealAndFamily(DecideAnnealAndFamilyInput{
		Mode:           "strict_pin",
		Text:           sanitizeFariKeywordInput(requested),
		IsAuto:         fariBoolGlyph(isAuto),
		StrictPin:      fariBoolGlyph(strictPin),
		AllowSpillover: fariBoolGlyph(allowSpillover),
	})
	return err == nil && res == "yes"
}

// NormalizeCrossFamily maps canonical or friendly family names to a recognized
// cross-family pairing key ("google", "anthropic", "xai", "openai"), or "".
func NormalizeCrossFamily(s string) string {
	res, err := DecideAnnealAndFamily(DecideAnnealAndFamilyInput{
		Mode:           "cross_family",
		Text:           sanitizeFariKeywordInput(s),
		IsAuto:         fariBoolFalse,
		StrictPin:      fariBoolFalse,
		AllowSpillover: fariBoolFalse,
	})
	if err != nil || res == "none" {
		return ""
	}
	return res
}

// CrossFamilyOpposite returns the preferred opposing family for a recognized
// family name (e.g. "google" <-> "anthropic", "xai"/"openai" -> "google").
func CrossFamilyOpposite(family string) string {
	res, err := DecideAnnealAndFamily(DecideAnnealAndFamilyInput{
		Mode:           "cross_family_opposite",
		Text:           sanitizeFariKeywordInput(family),
		IsAuto:         fariBoolFalse,
		StrictPin:      fariBoolFalse,
		AllowSpillover: fariBoolFalse,
	})
	if err != nil || res == "none" {
		return ""
	}
	return res
}

// TokenizeModelText splits model text into lowercase alphanumeric tokens and
// merges adjacent "x" + "high" tokens into "xhigh".
func TokenizeModelText(s string) map[string]bool {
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

// EffortLevelScore maps effort tokens (max/xhigh/high/medium/low) to an ordinal score (1..5, or 0).
func EffortLevelScore(s string) int {
	has := TokenizeModelText(s)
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

// LiteThinkingScore scores thinking-effort hints in a model label for ranking lite variants.
func LiteThinkingScore(label string) int {
	has := TokenizeModelText(label)
	for _, r := range liteThinkRanks {
		if has[r.tok] {
			return r.score
		}
	}
	return 2
}

// HasExplicitXAIMarker reports whether normalized model text explicitly references xAI or Grok.
// Note: "vertexai" ends in "xai", so "xai" is matched only on tokenized boundaries while "grok" matches substrings.
func HasExplicitXAIMarker(joined string) bool {
	low := strings.ToLower(strings.TrimSpace(joined))
	if low == "" {
		return false
	}
	if strings.Contains(low, "grok") {
		return true
	}
	return TokenizeModelText(low)["xai"]
}

type Candidate struct {
	SwarmID, RootID string
	Depth           int
}

// FairOrder returns input indexes, interleaving root trees and rotating the
// starting root. Within a root it preserves depth preference and stable ID order.
func FairOrder(candidates []Candidate, cursor uint64, preferDeep bool) []int {
	groups := make(map[string][]int)
	var roots []string
	for i, c := range candidates {
		root := c.RootID
		if root == "" {
			root = c.SwarmID
		}
		if _, ok := groups[root]; !ok {
			roots = append(roots, root)
		}
		groups[root] = append(groups[root], i)
	}
	sort.Strings(roots)
	for _, root := range roots {
		group := groups[root]
		sort.Slice(group, func(i, j int) bool {
			a, b := candidates[group[i]], candidates[group[j]]
			if a.Depth != b.Depth {
				if preferDeep {
					return a.Depth > b.Depth
				}
				return a.Depth < b.Depth
			}
			return a.SwarmID < b.SwarmID
		})
	}
	out := make([]int, 0, len(candidates))
	if len(roots) == 0 {
		return out
	}
	shift := int(cursor % uint64(len(roots)))
	for round := 0; len(out) < len(candidates); round++ {
		for i := range roots {
			group := groups[roots[(shift+i)%len(roots)]]
			if round < len(group) {
				out = append(out, group[round])
			}
		}
	}
	return out
}

// PressureFacts is a detached admission observation; it does not reserve capacity.
type PressureFacts struct {
	LocalActive, LocalLimit, TreeActive, TreeLimit                         int
	FamilyFrozen, FamilyWaiters, BucketFamilyExhausted, BucketFamilyFrozen bool
	BucketFrozen, BucketDegraded, BucketWaiters                            bool
}

func mapPlacementPolicyResult(res string) string {
	switch res {
	case "local_only":
		return model.PlacementPolicyLocalOnly
	case "prefer_mesh":
		return model.PlacementPolicyPreferMesh
	case "mesh_only":
		return model.PlacementPolicyMeshOnly
	default:
		return model.PlacementPolicyAutoResource
	}
}

func LocalUnderPressure(f PressureFacts) bool {
	res, err := DecideLocalPressure(DecideLocalPressureInput{
		LocalActive:           uint64(max(0, f.LocalActive)),
		LocalLimit:            uint64(max(0, f.LocalLimit)),
		TreeActive:            uint64(max(0, f.TreeActive)),
		TreeLimit:             uint64(max(0, f.TreeLimit)),
		FamilyFrozen:          fariBoolGlyph(f.FamilyFrozen),
		FamilyWaiters:         fariBoolGlyph(f.FamilyWaiters),
		BucketFamilyExhausted: fariBoolGlyph(f.BucketFamilyExhausted),
		BucketFamilyFrozen:    fariBoolGlyph(f.BucketFamilyFrozen),
		BucketFrozen:          fariBoolGlyph(f.BucketFrozen),
		BucketDegraded:        fariBoolGlyph(f.BucketDegraded),
		BucketWaiters:         fariBoolGlyph(f.BucketWaiters),
	})
	return err == nil && res == "yes"
}

func NormalizePolicy(raw string) string {
	res, err := DecidePlacementPolicy(DecidePlacementPolicyInput{
		Mode:      "normalize",
		Requested: sanitizeFariKeywordInput(raw),
	})
	if err != nil {
		return model.PlacementPolicyAutoResource
	}
	return mapPlacementPolicyResult(res)
}

func ResolvePolicy(requested, swarm, fallback string) string {
	res, err := DecidePlacementPolicy(DecidePlacementPolicyInput{
		Mode:      "resolve",
		Requested: sanitizeFariKeywordInput(requested),
		Swarm:     sanitizeFariKeywordInput(swarm),
		Fallback:  sanitizeFariKeywordInput(fallback),
	})
	if err != nil {
		return model.PlacementPolicyAutoResource
	}
	return mapPlacementPolicyResult(res)
}
