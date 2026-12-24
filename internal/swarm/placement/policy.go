// Package placement evaluates scheduling facts without owning mutable resources.
package placement

import (
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement/internal/placew5"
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

func asciiKeyword(s string, maxBytes int) (string, bool) {
	t := strings.ToLower(strings.TrimSpace(s))
	if len(t) > maxBytes {
		return "", false
	}
	for i := range len(t) {
		if t[i] < 0x20 || t[i] > 0x7e {
			return "", false
		}
	}
	return t, true
}

func isPureASCIIValid(s string, maxBytes int) bool {
	if len(s) > maxBytes || !utf8.ValidString(s) {
		return false
	}
	for i := range len(s) {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

// NormalizeCostTier maps friendly tier aliases to canonical cost tiers via Fari 5.
func NormalizeCostTier(s string) string {
	low := clampStr(strings.ToLower(strings.TrimSpace(s)), 128)
	if out, err := TryAppNormalizeCostTier(low); err == nil {
		return out
	}
	return low
}

// CostTierRank returns the 1..4 rank for a canonical or aliased cost tier via placew5, or 0 for unknown/empty tiers.
func CostTierRank(tier string) int {
	kw, ok := asciiKeyword(tier, 128)
	if !ok {
		return 0
	}
	res, err := placew5.TryW5CostTierRank(kw)
	if err != nil {
		return 0
	}
	return int(res)
}

// CostTierWeight returns the relative cost weight (1, 2, 4, 8) for tier via placew5, defaulting to 1.
func CostTierWeight(tier string) uint64 {
	kw, ok := asciiKeyword(tier, 128)
	if !ok {
		return 1
	}
	res, err := placew5.TryW5CostTierWeight(kw)
	if err != nil {
		return 1
	}
	return res
}

// ClampCostTierRank clamps rank into the valid [1, 4] cost tier range via placew5.
func ClampCostTierRank(rank int) int {
	if res, err := placew5.TryW5ClampCostTierRank(int64(rank)); err == nil {
		return int(res)
	}
	return max(1, min(4, rank))
}

// CostTierFromRank maps a rank (clamped to [1, 4]) to its canonical cost tier via placew5.
func CostTierFromRank(rank int) string {
	if res, err := placew5.TryW5CostTierFromRank(int64(rank)); err == nil {
		return res
	}
	return CostTierTrivial
}

// TierRankOrder returns the preference and spillover rank sequence for a cost tier via placew5.
func TierRankOrder(tier string) []int {
	norm := clampStr(NormalizeCostTier(tier), 32)
	if raw, err := placew5.TryW5TierRankOrder(norm); err == nil && len(raw) > 0 {
		out := make([]int, len(raw))
		for i, r := range raw {
			out[i] = int(r)
		}
		return out
	}
	if raw, err := TryAppTierRankOrder(norm); err == nil && len(raw) > 0 {
		out := make([]int, len(raw))
		for i, r := range raw {
			out[i] = int(r)
		}
		return out
	}
	return []int{2, 3, 1, 4}
}

// QuotaClassDefaultTier maps a tier-bound quota class to its default canonical cost tier via placew5.
func QuotaClassDefaultTier(quotaClass string) string {
	kw, ok := asciiKeyword(quotaClass, 64)
	if !ok {
		return ""
	}
	res, err := placew5.TryW5QuotaClassDefaultTier(kw)
	if err != nil {
		return ""
	}
	return res
}

// NormalizeAnnealingMode maps friendly annealing mode tokens to canonical constants via placew5.
func NormalizeAnnealingMode(s string) string {
	kw, ok := asciiKeyword(s, 64)
	if !ok {
		return ""
	}
	res, err := placew5.TryW5NormalizeAnnealingMode(kw)
	if err != nil {
		return ""
	}
	return res
}

// IsLiteCascadeQuery returns true ONLY for logical Flash Lite aliases that
// participate in dynamic highest-thinking/next-gen lite selection and quota spillover via placew5.
func IsLiteCascadeQuery(q string) bool {
	kw, ok := asciiKeyword(q, 64)
	if !ok {
		return false
	}
	res, err := placew5.TryW5IsLiteCascadeQuery(kw)
	return err == nil && res
}

// ParseAutoRequest determines whether a request is auto-routed via Fari 5.
func ParseAutoRequest(requested, costTier string, isAuto bool) (bool, string) {
	reqLow := clampStr(strings.ToLower(strings.TrimSpace(requested)), 128)
	tierLow := clampStr(strings.ToLower(strings.TrimSpace(costTier)), 128)
	if res, err := TryAppParseAutoRequest(reqLow, tierLow, isAuto); err == nil {
		return res.F0, res.F1
	}
	return isAuto, NormalizeCostTier(costTier)
}

// ShouldUseStrictPin reports whether a model request takes the pinned fast-path
// without cascade spillover via placew5.
func ShouldUseStrictPin(requested string, isAuto, strictPin, allowSpillover bool) bool {
	kw, ok := asciiKeyword(requested, 64)
	if !ok {
		kw = "!"
	}
	res, err := placew5.TryW5ShouldUseStrictPin(kw, isAuto, strictPin, allowSpillover)
	if err != nil {
		return !isAuto && strictPin && !allowSpillover
	}
	return res
}

// NormalizeCrossFamily maps canonical or friendly family names to a recognized
// cross-family pairing key ("google", "anthropic", "xai", "openai"), or "" via placew5.
func NormalizeCrossFamily(s string) string {
	kw, ok := asciiKeyword(s, 64)
	if !ok {
		return ""
	}
	res, err := placew5.TryW5NormalizeCrossFamily(kw)
	if err != nil {
		return ""
	}
	return res
}

// CrossFamilyOpposite returns the preferred opposing family for a recognized
// family name (e.g. "google" <-> "anthropic", "xai"/"openai" -> "google") via placew5.
func CrossFamilyOpposite(family string) string {
	kw, ok := asciiKeyword(family, 64)
	if !ok {
		return ""
	}
	res, err := placew5.TryW5CrossFamilyOpposite(kw)
	if err != nil {
		return ""
	}
	return res
}

// TokenizeModelText splits model text into lowercase alphanumeric tokens and
// merges adjacent "x" + "high" tokens into "xhigh" via placew5.
func TokenizeModelText(s string) map[string]bool {
	low := strings.ToLower(strings.TrimSpace(s))
	if low == "" {
		return nil
	}
	if isPureASCIIValid(low, 512) {
		if res, err := placew5.TryW5TokenizeModelTokens(low); err == nil && res.Ok {
			if len(res.Tokens) == 0 {
				return map[string]bool{}
			}
			has := make(map[string]bool, len(res.Tokens))
			for _, tok := range res.Tokens {
				has[tok] = true
			}
			return has
		}
	}
	return tokenizeModelTextUnicodeFallback(low)
}

func tokenizeModelTextUnicodeFallback(low string) map[string]bool {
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

// EffortLevelScore maps effort tokens (max/xhigh/high/medium/low) via placew5.
func EffortLevelScore(s string) int {
	low := strings.ToLower(strings.TrimSpace(s))
	if isPureASCIIValid(low, 512) {
		if res, err := placew5.TryW5TokenizeModelFlags(low); err == nil && res.Ok {
			return int(res.EffortScore)
		}
	}
	h := tokenizeModelTextUnicodeFallback(low)
	if res, err := TryAppEffortLevelScore(h["max"], h["xhigh"], h["high"], h["medium"] || h["med"], h["low"]); err == nil {
		return int(res)
	}
	return 0
}

// LiteThinkingScore scores thinking-effort hints in a model label via placew5.
func LiteThinkingScore(label string) int {
	low := strings.ToLower(strings.TrimSpace(label))
	if isPureASCIIValid(low, 512) {
		if res, err := placew5.TryW5TokenizeModelFlags(low); err == nil && res.Ok {
			return int(res.LiteThinkingScore)
		}
	}
	h := tokenizeModelTextUnicodeFallback(low)
	if res, err := TryAppLiteThinkingScore(h["highest"], h["max"], h["xhigh"], h["high"], h["medium"] || h["med"], h["low"]); err == nil {
		return int(res)
	}
	return 2
}

// HasExplicitXAIMarker reports whether normalized model text explicitly references xAI or Grok via placew5.
// Note: "vertexai" ends in "xai", so "xai" is matched only on tokenized boundaries while "grok" matches substrings.
func HasExplicitXAIMarker(joined string) bool {
	low := strings.ToLower(strings.TrimSpace(joined))
	if low == "" {
		return false
	}
	if isPureASCIIValid(low, 512) {
		if res, err := placew5.TryW5TokenizeModelFlags(low); err == nil && res.Ok {
			return res.HasXai
		}
	}
	if strings.Contains(low, "grok") {
		return true
	}
	return tokenizeModelTextUnicodeFallback(low)["xai"]
}

type Candidate struct {
	SwarmID, RootID string
	Depth           int
}

func canUseW5FairOrder(candidates []Candidate) ([]placew5.W5FairCand, bool) {
	if len(candidates) > 64 {
		return nil, false
	}
	out := make([]placew5.W5FairCand, len(candidates))
	for i, c := range candidates {
		if len(c.SwarmID) > 128 || len(c.RootID) > 128 || !utf8.ValidString(c.SwarmID) || !utf8.ValidString(c.RootID) {
			return nil, false
		}
		out[i] = placew5.W5FairCand{
			Index:   int64(i),
			SwarmId: c.SwarmID,
			RootId:  c.RootID,
			Depth:   int64(c.Depth),
		}
	}
	return out, true
}

// FairOrder returns input indexes, interleaving root trees and rotating the
// starting root via placew5. Within a root it preserves depth preference and stable ID order.
func FairOrder(candidates []Candidate, cursor uint64, preferDeep bool) []int {
	if len(candidates) == 0 {
		return []int{}
	}
	if w5Cands, ok := canUseW5FairOrder(candidates); ok {
		if raw, err := placew5.TryW5FairOrder(w5Cands, cursor, preferDeep); err == nil && len(raw) == len(candidates) {
			out := make([]int, len(raw))
			for i, idx := range raw {
				out[i] = int(idx)
			}
			return out
		}
	}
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
	res, err := placew5.TryW5LocalUnderPressure(
		int64(f.LocalActive), int64(f.LocalLimit),
		int64(f.TreeActive), int64(f.TreeLimit),
		f.FamilyFrozen, f.FamilyWaiters,
		f.BucketFamilyExhausted, f.BucketFamilyFrozen,
		f.BucketFrozen, f.BucketDegraded, f.BucketWaiters,
	)
	if err == nil {
		return res
	}
	return (f.LocalLimit > 0 && f.LocalActive >= f.LocalLimit) ||
		(f.TreeLimit > 0 && f.TreeActive >= f.TreeLimit) ||
		f.FamilyFrozen || f.FamilyWaiters || f.BucketFamilyExhausted ||
		f.BucketFamilyFrozen || f.BucketFrozen || f.BucketDegraded || f.BucketWaiters
}

func NormalizePolicy(raw string) string {
	kw, ok := asciiKeyword(raw, 64)
	if !ok {
		return model.PlacementPolicyAutoResource
	}
	res, err := placew5.TryW5NormalizePlacementPolicy(kw)
	if err != nil {
		return model.PlacementPolicyAutoResource
	}
	return mapPlacementPolicyResult(res)
}

func ResolvePolicy(requested, swarm, fallback string) string {
	kwOrSentinel := func(s string) string {
		if strings.TrimSpace(s) == "" {
			return ""
		}
		kw, ok := asciiKeyword(s, 64)
		if !ok {
			return "!"
		}
		return kw
	}
	res, err := placew5.TryW5ResolvePlacementPolicy(kwOrSentinel(requested), kwOrSentinel(swarm), kwOrSentinel(fallback))
	if err != nil {
		return model.PlacementPolicyAutoResource
	}
	return mapPlacementPolicyResult(res)
}
