// Package placement evaluates scheduling facts without owning mutable resources.
package placement

import (
	"sort"
	"strings"
	"unicode"

	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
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

var (
	crossFamilyPairs = map[string]string{
		"google":    "anthropic",
		"anthropic": "google",
		"xai":       "google",
		"openai":    "google",
	}
)

// NormalizeCostTier maps friendly tier aliases to canonical cost tiers via Fari 5.
func NormalizeCostTier(s string) string {
	return AppNormalizeCostTier(clampStr(strings.ToLower(strings.TrimSpace(s)), 128))
}

// CostTierRank returns the 1..4 rank for a canonical or aliased cost tier, or 0 for unknown/empty tiers.
func CostTierRank(tier string) int {
	res, err := PolicyTierRank(PolicyTierRankInput{Tier: faritext.Keyword(tier)})
	if err != nil || res.Ruling != "grant" {
		return 0
	}
	switch res.Value {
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
	res, err := PolicyTierWeight(PolicyTierWeightInput{Tier: faritext.Keyword(tier)})
	if err != nil || res.Ruling != "grant" {
		return 1
	}
	switch res.Value {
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
	res, err := PolicyTierClampRank(PolicyTierClampRankInput{Rank: uint64(max(0, rank))})
	if err != nil || res.Ruling != "grant" {
		return 1
	}
	switch res.Value {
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
	res, err := PolicyTierFromRank(PolicyTierFromRankInput{Rank: uint64(max(0, rank))})
	if err != nil || res.Ruling != "grant" {
		return CostTierTrivial
	}
	return res.Value
}

// TierRankOrder returns the preference and spillover rank sequence for a cost tier via Fari 5.
func TierRankOrder(tier string) []int {
	raw := AppTierRankOrder(clampStr(NormalizeCostTier(tier), 32))
	out := make([]int, len(raw))
	for i, r := range raw {
		out[i] = int(r)
	}
	return out
}

// QuotaClassDefaultTier maps a tier-bound quota class to its default canonical cost tier.
func QuotaClassDefaultTier(quotaClass string) string {
	res, err := PolicyTierQuotaClass(PolicyTierQuotaClassInput{Quota: faritext.Keyword(quotaClass)})
	if err != nil || res.Ruling != "grant" {
		return ""
	}
	return res.Value
}

// NormalizeAnnealingMode maps friendly annealing mode tokens to canonical constants.
func NormalizeAnnealingMode(s string) string {
	res, err := RoutingAnneal(RoutingAnnealInput{Requested: faritext.Keyword(s)})
	if err != nil || res.Ruling != "grant" {
		return ""
	}
	return res.Value
}

// IsLiteCascadeQuery returns true ONLY for logical Flash Lite aliases that
// participate in dynamic highest-thinking/next-gen lite selection and quota spillover.
func IsLiteCascadeQuery(q string) bool {
	res, err := RoutingLiteCascade(RoutingLiteCascadeInput{Query: faritext.Keyword(q)})
	return err == nil && res.Ruling == "grant" && res.Value
}

// ParseAutoRequest determines whether a request is auto-routed via Fari 5.
func ParseAutoRequest(requested, costTier string, isAuto bool) (bool, string) {
	res := AppParseAutoRequest(
		clampStr(strings.ToLower(strings.TrimSpace(requested)), 128),
		clampStr(strings.ToLower(strings.TrimSpace(costTier)), 128),
		isAuto,
	)
	return res.F0, res.F1
}

// ShouldUseStrictPin reports whether a model request takes the pinned fast-path
// without cascade spillover.
func ShouldUseStrictPin(requested string, isAuto, strictPin, allowSpillover bool) bool {
	res, err := RoutingStrictPin(RoutingStrictPinInput{
		Query:           faritext.Keyword(requested),
		IsAuto:          isAuto,
		StrictRequested: strictPin,
		AllowSpillover:  allowSpillover,
	})
	return err != nil || res.Ruling != "grant" || res.Value
}

// NormalizeCrossFamily maps canonical or friendly family names to a recognized
// cross-family pairing key ("google", "anthropic", "xai", "openai"), or "".
func NormalizeCrossFamily(s string) string {
	res, err := RoutingCrossFamily(RoutingCrossFamilyInput{Family: faritext.Keyword(s)})
	if err != nil || res.Ruling != "grant" {
		return ""
	}
	return res.Value
}

// CrossFamilyOpposite returns the preferred opposing family for a recognized
// family name (e.g. "google" <-> "anthropic", "xai"/"openai" -> "google").
func CrossFamilyOpposite(family string) string {
	res, err := RoutingCrossFamilyOpposite(RoutingCrossFamilyOppositeInput{Family: faritext.Keyword(family)})
	if err != nil || res.Ruling != "grant" {
		return ""
	}
	return res.Value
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

// EffortLevelScore maps effort tokens (max/xhigh/high/medium/low) via Fari 5.
func EffortLevelScore(s string) int {
	h := TokenizeModelText(s)
	return int(AppEffortLevelScore(h["max"], h["xhigh"], h["high"], h["medium"] || h["med"], h["low"]))
}

// LiteThinkingScore scores thinking-effort hints in a model label via Fari 5.
func LiteThinkingScore(label string) int {
	h := TokenizeModelText(label)
	return int(AppLiteThinkingScore(h["highest"], h["max"], h["xhigh"], h["high"], h["medium"] || h["med"], h["low"]))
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
		FamilyFrozen:          f.FamilyFrozen,
		FamilyWaiters:         f.FamilyWaiters,
		BucketFamilyExhausted: f.BucketFamilyExhausted,
		BucketFamilyFrozen:    f.BucketFamilyFrozen,
		BucketFrozen:          f.BucketFrozen,
		BucketDegraded:        f.BucketDegraded,
		BucketWaiters:         f.BucketWaiters,
	})
	return err == nil && res
}

func NormalizePolicy(raw string) string {
	res, err := PlacementPolicyNormalize(PlacementPolicyNormalizeInput{
		Requested: faritext.Keyword(raw),
	})
	if err != nil || res.Ruling != "grant" {
		return model.PlacementPolicyAutoResource
	}
	return mapPlacementPolicyResult(res.Value)
}

func ResolvePolicy(requested, swarm, fallback string) string {
	res, err := PlacementPolicyResolve(PlacementPolicyResolveInput{
		Requested: faritext.Keyword(requested),
		Swarm:     faritext.Keyword(swarm),
		Fallback:  faritext.Keyword(fallback),
	})
	if err != nil || res.Ruling != "grant" {
		return model.PlacementPolicyAutoResource
	}
	return mapPlacementPolicyResult(res.Value)
}
