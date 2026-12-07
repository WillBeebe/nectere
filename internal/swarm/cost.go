package swarm

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"regexp"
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

	// DefaultLiteQuotaFloorPct is the remaining quota percentage at or below
	// which logical Flash Lite requests automatically spill over to the live
	// catalog fallback chain.
	DefaultLiteQuotaFloorPct = 5.0

	// EnvLiteQuotaFloorPct overrides DefaultLiteQuotaFloorPct when set to a
	// valid float in [0, 100].
	EnvLiteQuotaFloorPct = "NECTERE_LITE_QUOTA_FLOOR_PCT"
)

// DefaultEscalationLadder defines the default cost-optimal progression from the
// cheapest fast model up to the top reasoning tier (neon-xhigh).
// Vertical capability escalation steps flash-lite -> hydrogen-medium -> hydrogen-high -> neon-xhigh.
var DefaultEscalationLadder = []string{
	"flash-lite",
	"hydrogen-medium",
	"hydrogen-high",
	"neon-xhigh",
}

// LiteQuotaFloorPct returns the configured Flash Lite quota spillover threshold
// clamped to [0, 100], defaulting to DefaultLiteQuotaFloorPct (5.0) on empty or invalid input.
func LiteQuotaFloorPct() float64 {
	raw := strings.TrimSpace(os.Getenv(EnvLiteQuotaFloorPct))
	if raw == "" {
		return DefaultLiteQuotaFloorPct
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return DefaultLiteQuotaFloorPct
	}
	if v < 0 {
		return 0
	}
	if v > 100 {
		return 100
	}
	return v
}

// IsLiteCascadeQuery returns true ONLY for logical Flash Lite aliases that
// participate in dynamic highest-thinking selection and catalog spillover.
// Explicit model pins (e.g. gemini-4-flash-lite, hydrogen-medium, or explicit
// MODEL_* wire enums) return false and bypass the cascade.
func IsLiteCascadeQuery(q string) bool {
	switch strings.ToLower(strings.TrimSpace(q)) {
	case "flash-lite", "flash-lite-highest", "flash-lite-high", "lite":
		return true
	default:
		return false
	}
}

// NormalizeCostTier maps friendly tier aliases to canonical cost tiers.
func NormalizeCostTier(s string) string {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "auto":
		return ""
	case "trivial", "cheap", "low", "lite", "mechanical", "t0", "tier1",
		"explore", "exploratory", "scout", "summary", "summarize", "extract",
		"triage", "fast", "simple", "boilerplate", "lint":
		return CostTierTrivial
	case "standard", "medium", "normal", "med", "t1", "tier2":
		return CostTierStandard
	case "complex", "high", "hard", "t2", "tier3":
		return CostTierComplex
	case "critical", "big", "pro", "max", "top", "frontier", "t3", "tier4":
		return CostTierCritical
	default:
		return strings.ToLower(strings.TrimSpace(s))
	}
}

// CostTierRank returns 1..4 for canonical cost tiers (0 when unset/unknown).
func CostTierRank(tier string) int {
	switch NormalizeCostTier(tier) {
	case CostTierTrivial:
		return 1
	case CostTierStandard:
		return 2
	case CostTierComplex:
		return 3
	case CostTierCritical:
		return 4
	default:
		return 0
	}
}

// CostTierWeight returns the TreeBudget weight multiplier for a cost tier:
// trivial/tier1=1, standard/tier2=2, complex/tier3=4, critical/tier4=8.
func CostTierWeight(tier string) uint64 {
	switch NormalizeCostTier(tier) {
	case CostTierTrivial:
		return 1
	case CostTierStandard:
		return 2
	case CostTierComplex:
		return 4
	case CostTierCritical:
		return 8
	default:
		return 1
	}
}

// CostTierFromRank converts a numeric cost rank (1..4) back to its canonical name.
func CostTierFromRank(rank int) string {
	switch {
	case rank <= 1:
		return CostTierTrivial
	case rank == 2:
		return CostTierStandard
	case rank == 3:
		return CostTierComplex
	default:
		return CostTierCritical
	}
}

// ModelForCostTier returns the cheapest recommended model alias for a cost tier.
func ModelForCostTier(tier string) string {
	switch NormalizeCostTier(tier) {
	case CostTierTrivial:
		return "flash-lite"
	case CostTierStandard:
		return "hydrogen-medium"
	case CostTierComplex:
		return "hydrogen-high"
	case CostTierCritical:
		return "neon-xhigh"
	default:
		return ""
	}
}

func tokenizeModelName(s string) map[string]bool {
	raw := strings.FieldsFunc(strings.ToLower(s), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
	has := make(map[string]bool, len(raw)+1)
	for i, tok := range raw {
		has[tok] = true
		if tok == "x" && i+1 < len(raw) && raw[i+1] == "high" {
			has["xhigh"] = true
		}
	}
	return has
}

// InferModelCostRank maps a member's model label, enum, or alias to a 1..4 cost rank
// using public model family and effort-tier tokens.
// Unspecified models default to rank 3 (nexum-worker default is Neon High).
func InferModelCostRank(label, enum, requested string) int {
	combined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	if combined == "" {
		return 3
	}
	has := tokenizeModelName(combined)

	// Rank 1: Flash Lite (cheapest/fastest mechanical tier)
	if strings.Contains(combined, "flash-lite") || strings.Contains(combined, "flash lite") || has["lite"] {
		return 1
	}
	// Rank 2: Hydrogen Medium and low thinking tiers
	if strings.Contains(combined, "hydrogen-medium") || strings.Contains(combined, "hydrogen (medium)") ||
		(has["hydrogen"] && (has["medium"] || has["med"])) ||
		strings.Contains(combined, "(low)") || strings.Contains(combined, "-low") || has["low"] {
		return 2
	}
	// Rank 4: Frontier / XHigh / Max / Carbon / standalone Pro / Opus High or Max
	if has["carbon"] || has["pro"] ||
		strings.Contains(combined, "(xhigh)") || strings.Contains(combined, "-xhigh") || has["xhigh"] ||
		strings.Contains(combined, "(max)") || strings.Contains(combined, "-max") || has["max"] ||
		strings.Contains(combined, "opus-high") || strings.Contains(combined, "opus-max") ||
		strings.Contains(combined, "opus 5.5 (high)") || strings.Contains(combined, "opus 5.5 (max)") ||
		(has["opus"] && has["high"]) {
		return 4
	}
	// Rank 2: non-lite Flash tier (after checking explicit xhigh/max effort suffixes)
	if has["flash"] {
		return 2
	}
	// Rank 3: Hydrogen High, Neon Medium/High, Sonnet Medium/High, Opus Medium
	return 3
}

type modelCatalogEntry struct {
	label  string
	family string
	rank   int
}

var ladderCatalog = map[string]modelCatalogEntry{
	"lite":                     {label: "Gemini Flash Lite", family: "google", rank: 1},
	"flash-lite":               {label: "Gemini Flash Lite", family: "google", rank: 1},
	"flash-lite-high":          {label: "Gemini Flash Lite", family: "google", rank: 1},
	"flash-lite-highest":       {label: "Gemini Flash Lite", family: "google", rank: 1},
	"gemini-4-flash-lite":      {label: "Gemini 4 Flash Lite", family: "google", rank: 1},
	"hydrogen-low":             {label: "Gemini 4 Hydrogen (Low)", family: "google", rank: 2},
	"hydrogen-medium":          {label: "Gemini 4 Hydrogen (Medium)", family: "google", rank: 2},
	"hydrogen-high":            {label: "Gemini 4 Hydrogen (High)", family: "google", rank: 3},
	"hydrogen-xhigh":           {label: "Gemini 4 Hydrogen (XHigh)", family: "google", rank: 4},
	"gemini-4-hydrogen-low":    {label: "Gemini 4 Hydrogen (Low)", family: "google", rank: 2},
	"gemini-4-hydrogen-med":    {label: "Gemini 4 Hydrogen (Medium)", family: "google", rank: 2},
	"gemini-4-hydrogen-medium": {label: "Gemini 4 Hydrogen (Medium)", family: "google", rank: 2},
	"gemini-4-hydrogen-high":   {label: "Gemini 4 Hydrogen (High)", family: "google", rank: 3},
	"gemini-4-hydrogen-xhigh":  {label: "Gemini 4 Hydrogen (XHigh)", family: "google", rank: 4},
	"neon-low":                 {label: "Gemini 4 Neon (Low)", family: "google", rank: 2},
	"neon-medium":              {label: "Gemini 4 Neon (Medium)", family: "google", rank: 3},
	"neon-high":                {label: "Gemini 4 Neon (High)", family: "google", rank: 3},
	"neon-xhigh":               {label: "Gemini 4 Neon (XHigh)", family: "google", rank: 4},
	"gemini-4-neon-low":        {label: "Gemini 4 Neon (Low)", family: "google", rank: 2},
	"gemini-4-neon-medium":     {label: "Gemini 4 Neon (Medium)", family: "google", rank: 3},
	"gemini-4-neon-high":       {label: "Gemini 4 Neon (High)", family: "google", rank: 3},
	"gemini-4-neon-xhigh":      {label: "Gemini 4 Neon (XHigh)", family: "google", rank: 4},
	"carbon-low":               {label: "Gemini 4 Carbon (Low)", family: "google", rank: 2},
	"carbon-medium":            {label: "Gemini 4 Carbon (Medium)", family: "google", rank: 4},
	"carbon-high":              {label: "Gemini 4 Carbon (High)", family: "google", rank: 4},
	"carbon-xhigh":             {label: "Gemini 4 Carbon (XHigh)", family: "google", rank: 4},
	"gemini-4-carbon-low":      {label: "Gemini 4 Carbon (Low)", family: "google", rank: 2},
	"gemini-4-carbon-medium":   {label: "Gemini 4 Carbon (Medium)", family: "google", rank: 4},
	"gemini-4-carbon-high":     {label: "Gemini 4 Carbon (High)", family: "google", rank: 4},
	"gemini-4-carbon-xhigh":    {label: "Gemini 4 Carbon (XHigh)", family: "google", rank: 4},
	"opus-low":                 {label: "Claude Opus 5.5 (Low)", family: "anthropic", rank: 2},
	"opus-medium":              {label: "Claude Opus 5.5 (Medium)", family: "anthropic", rank: 3},
	"opus-high":                {label: "Claude Opus 5.5 (High)", family: "anthropic", rank: 4},
	"opus-max":                 {label: "Claude Opus 5.5 (Max)", family: "anthropic", rank: 4},
	"opus-5.5-low":             {label: "Claude Opus 5.5 (Low)", family: "anthropic", rank: 2},
	"opus-5.5-medium":          {label: "Claude Opus 5.5 (Medium)", family: "anthropic", rank: 3},
	"opus-5.5-high":            {label: "Claude Opus 5.5 (High)", family: "anthropic", rank: 4},
	"opus-5.5-max":             {label: "Claude Opus 5.5 (Max)", family: "anthropic", rank: 4},
	"sonnet-low":               {label: "Claude Sonnet 5.5 (Low)", family: "anthropic", rank: 2},
	"sonnet-medium":            {label: "Claude Sonnet 5.5 (Medium)", family: "anthropic", rank: 3},
	"sonnet-high":              {label: "Claude Sonnet 5.5 (High)", family: "anthropic", rank: 3},
	"sonnet-max":               {label: "Claude Sonnet 5.5 (Max)", family: "anthropic", rank: 4},
	"sonnet-5.5-low":           {label: "Claude Sonnet 5.5 (Low)", family: "anthropic", rank: 2},
	"sonnet-5.5-medium":        {label: "Claude Sonnet 5.5 (Medium)", family: "anthropic", rank: 3},
	"sonnet-5.5-high":          {label: "Claude Sonnet 5.5 (High)", family: "anthropic", rank: 3},
	"sonnet-5.5-max":           {label: "Claude Sonnet 5.5 (Max)", family: "anthropic", rank: 4},
}

// preferredAliasByLabel maps canonical display labels back to short logical aliases
// for live fallback notes and ModelRequested bookkeeping.
var preferredAliasByLabel = map[string]string{
	"gemini flash lite":          "flash-lite",
	"gemini 4 flash lite":        "flash-lite",
	"gemini 4 hydrogen (low)":    "hydrogen-low",
	"gemini 4 hydrogen (medium)": "hydrogen-medium",
	"gemini 4 hydrogen (high)":   "hydrogen-high",
	"gemini 4 hydrogen (xhigh)":  "hydrogen-xhigh",
	"gemini 4 neon (low)":        "neon-low",
	"gemini 4 neon (medium)":     "neon-medium",
	"gemini 4 neon (high)":       "neon-high",
	"gemini 4 neon (xhigh)":      "neon-xhigh",
	"gemini 4 carbon (low)":      "carbon-low",
	"gemini 4 carbon (medium)":   "carbon-medium",
	"gemini 4 carbon (high)":     "carbon-high",
	"gemini 4 carbon (xhigh)":    "carbon-xhigh",
	"claude opus 5.5 (low)":      "opus-low",
	"claude opus 5.5 (medium)":   "opus-medium",
	"claude opus 5.5 (high)":     "opus-high",
	"claude opus 5.5 (max)":      "opus-max",
	"claude sonnet 5.5 (low)":    "sonnet-low",
	"claude sonnet 5.5 (medium)": "sonnet-medium",
	"claude sonnet 5.5 (high)":   "sonnet-high",
	"claude sonnet 5.5 (max)":    "sonnet-max",
}

// CanonicalModelSpec resolves a known ladder alias or display label offline with zero RPC overhead.
// Wire enums are resolved dynamically against the live Language Server catalog, so enum is always "".
func CanonicalModelSpec(query string) (enum, label, family string, rank int, ok bool) {
	q := strings.ToLower(strings.TrimSpace(query))
	if q == "" {
		return "", "", "", 0, false
	}
	if entry, found := ladderCatalog[q]; found {
		return "", entry.label, entry.family, entry.rank, true
	}
	for _, entry := range ladderCatalog {
		if strings.EqualFold(entry.label, q) {
			return "", entry.label, entry.family, entry.rank, true
		}
	}
	return "", "", "", 0, false
}

// NextEscalationTarget returns the next higher model rung on ladder above the
// member's current model, up to the top rung (default: neon-xhigh).
// Returned enum is empty for logical aliases (resolved live via Language Server before wake delivery)
// and populated only when the ladder rung itself is an explicit MODEL_* wire enum.
func NextEscalationTarget(currentEnum, currentLabel, currentRequested string, ladder []string) (alias, enum, label, family string, ok bool) {
	if len(ladder) == 0 {
		ladder = DefaultEscalationLadder
	}
	curRank := InferModelCostRank(currentLabel, currentEnum, currentRequested)
	curEnum := strings.TrimSpace(currentEnum)
	curLabel := strings.TrimSpace(currentLabel)
	curReq := strings.TrimSpace(currentRequested)
	_, curCanonLabel, _, _, curCanonKnown := CanonicalModelSpec(curReq)
	if !curCanonKnown && curLabel != "" {
		_, curCanonLabel, _, _, curCanonKnown = CanonicalModelSpec(curLabel)
	}

	resolveNext := func(nextRung string) (string, string, string, string) {
		if _, nLabel, nFam, _, nKnown := CanonicalModelSpec(nextRung); nKnown {
			return nextRung, "", nLabel, nFam
		}
		fam := inferModelFamily(nextRung, nextRung, nextRung)
		if strings.HasPrefix(strings.ToUpper(nextRung), "MODEL_") {
			return nextRung, nextRung, nextRung, fam
		}
		return nextRung, "", nextRung, fam
	}

	sameAsCurrent := func(nextRung, nLabel string) bool {
		if curReq != "" && strings.EqualFold(nextRung, curReq) {
			return true
		}
		if curEnum != "" && strings.HasPrefix(strings.ToUpper(nextRung), "MODEL_") && strings.EqualFold(nextRung, curEnum) {
			return true
		}
		if curLabel != "" && nLabel != "" && strings.EqualFold(nLabel, curLabel) {
			return true
		}
		if curCanonKnown && curCanonLabel != "" && nLabel != "" && strings.EqualFold(nLabel, curCanonLabel) {
			return true
		}
		return false
	}

	// First check if current model matches an explicit position in the ladder; if so,
	// step immediately to position+1 even if two adjacent rungs share the same numeric rank.
	for i, rung := range ladder {
		rungTrim := strings.TrimSpace(rung)
		if rungTrim == "" {
			continue
		}
		_, rLabel, _, _, known := CanonicalModelSpec(rungTrim)
		matched := (curReq != "" && strings.EqualFold(rungTrim, curReq)) ||
			(curEnum != "" && strings.HasPrefix(strings.ToUpper(rungTrim), "MODEL_") && strings.EqualFold(rungTrim, curEnum)) ||
			(known && ((curLabel != "" && strings.EqualFold(rLabel, curLabel)) || (curCanonKnown && strings.EqualFold(rLabel, curCanonLabel))))
		if matched {
			for j := i + 1; j < len(ladder); j++ {
				nextRung := strings.TrimSpace(ladder[j])
				if nextRung == "" {
					continue
				}
				a, e, l, f := resolveNext(nextRung)
				if sameAsCurrent(a, l) {
					continue
				}
				return a, e, l, f, true
			}
			return "", "", "", "", false
		}
	}

	// Otherwise pick the first rung with strictly higher cost rank than curRank.
	for _, rung := range ladder {
		nextRung := strings.TrimSpace(rung)
		if nextRung == "" {
			continue
		}
		if _, nLabel, nFam, nRank, nKnown := CanonicalModelSpec(nextRung); nKnown {
			if nRank > curRank && !sameAsCurrent(nextRung, nLabel) {
				return nextRung, "", nLabel, nFam, true
			}
			continue
		}
		nRank := InferModelCostRank(nextRung, nextRung, nextRung)
		if nRank > curRank && !sameAsCurrent(nextRung, nextRung) {
			a, e, l, f := resolveNext(nextRung)
			return a, e, l, f, true
		}
	}
	return "", "", "", "", false
}

var geminiVersionRe = regexp.MustCompile(`(?i)\bgemini[\s-]+(\d+)(?:\.(\d+))?\b`)

func isLiteModel(m lsclient.ModelInfo) bool {
	labelLow := strings.ToLower(strings.TrimSpace(m.Label))
	if strings.Contains(labelLow, "flash lite") || strings.Contains(labelLow, "flash-lite") {
		return true
	}
	for _, h := range m.AliasHints {
		hLow := strings.ToLower(strings.TrimSpace(h))
		if hLow == "lite" || strings.Contains(hLow, "flash-lite") || strings.Contains(hLow, "flash lite") {
			return true
		}
	}
	return false
}

func liteFamilyGen(label string) int {
	low := strings.ToLower(strings.TrimSpace(label))
	if match := geminiVersionRe.FindStringSubmatch(low); len(match) >= 2 {
		if major, err := strconv.Atoi(match[1]); err == nil {
			minor := 0
			if len(match) >= 3 && match[2] != "" {
				minor, _ = strconv.Atoi(match[2])
			}
			return major*100 + minor*10
		}
	}
	return 300
}

func liteThinkingScore(label string) int {
	has := tokenizeModelName(label)
	switch {
	case has["highest"]:
		return 6
	case has["max"]:
		return 5
	case has["xhigh"]:
		return 4
	case has["high"]:
		return 3
	case has["medium"], has["med"]:
		return 1
	case has["low"]:
		return 0
	default:
		return 2
	}
}

// SelectHighestLiteModel picks the highest-ranked enabled Gemini Flash Lite
// model with headroom (!QuotaKnown || QuotaPct > floorPct).
// Ranking order: familyGen (Gemini major*100+minor*10 > unversioned=300),
// thinkingScore (highest=6 > max=5 > xhigh=4 > high=3 > unsuffixed=2 > medium=1 > low=0),
// then quotaPct descending.
func SelectHighestLiteModel(models []lsclient.ModelInfo, floorPct float64) (lsclient.ModelInfo, bool) {
	var best lsclient.ModelInfo
	var bestGen, bestThink int
	var bestQuota float64
	found := false

	for _, m := range models {
		if m.Disabled || !isLiteModel(m) {
			continue
		}
		if m.QuotaKnown && m.QuotaPct <= floorPct {
			continue
		}
		gen := liteFamilyGen(m.Label)
		think := liteThinkingScore(m.Label)
		q := m.QuotaPct
		if !found ||
			gen > bestGen ||
			(gen == bestGen && think > bestThink) ||
			(gen == bestGen && think == bestThink && q > bestQuota) {
			best = m
			bestGen = gen
			bestThink = think
			bestQuota = q
			found = true
		}
	}
	return best, found
}

func fallbackAliasForModel(m lsclient.ModelInfo) string {
	for _, h := range m.AliasHints {
		if trimmed := strings.TrimSpace(h); trimmed != "" {
			return trimmed
		}
	}
	if alias, ok := preferredAliasByLabel[strings.ToLower(strings.TrimSpace(m.Label))]; ok {
		return alias
	}
	if lbl := strings.TrimSpace(m.Label); lbl != "" {
		return lbl
	}
	return strings.TrimSpace(m.ModelEnum)
}

func matchesHydrogenCascadeTarget(m lsclient.ModelInfo, alias, tierToken string) bool {
	for _, h := range m.AliasHints {
		if strings.EqualFold(strings.TrimSpace(h), alias) {
			return true
		}
	}
	has := tokenizeModelName(m.Label)
	if !has["hydrogen"] {
		return false
	}
	switch tierToken {
	case "low":
		return has["low"]
	case "medium":
		return has["medium"] || has["med"]
	case "high":
		return has["high"] && !has["xhigh"]
	default:
		return false
	}
}

// ResolveLiteWithCascade resolves a logical Flash Lite request against the live
// Language Server model catalog, dynamically selecting the highest-generation and
// highest-thinking enabled Flash Lite above floorPct. When Flash Lite is disabled,
// at/below floorPct, or absent from the live catalog, it falls back cleanly through
// hydrogen-low -> hydrogen-medium -> hydrogen-high -> catalog default -> first
// enabled Google model -> first enabled model.
func ResolveLiteWithCascade(ctx context.Context, ls lsclient.API, requested string) (lsclient.ResolvedModel, string, string, error) {
	_ = requested
	if ls == nil {
		return lsclient.ResolvedModel{}, "flash-lite", "", errors.New("cannot resolve flash-lite: Antigravity Language Server client unavailable")
	}

	models, err := ls.GetModels(ctx)
	if err != nil {
		return lsclient.ResolvedModel{}, "flash-lite", "", err
	}

	hasLiteCatalog := false
	anyLiteEnabled := false
	anyLiteQuotaKnown := false
	maxLiteQuota := -1.0
	for _, m := range models {
		if !isLiteModel(m) {
			continue
		}
		hasLiteCatalog = true
		if !m.Disabled {
			anyLiteEnabled = true
			if m.QuotaKnown && (!anyLiteQuotaKnown || m.QuotaPct > maxLiteQuota) {
				anyLiteQuotaKnown = true
				maxLiteQuota = m.QuotaPct
			}
		}
	}

	floorPct := LiteQuotaFloorPct()
	if best, ok := SelectHighestLiteModel(models, floorPct); ok {
		return lsclient.ResolvedModel{
			Enum:  best.ModelEnum,
			Label: best.Label,
		}, "flash-lite", "", nil
	}

	liteReason := "no eligible Flash Lite model with quota headroom"
	switch {
	case !hasLiteCatalog:
		liteReason = "no Flash Lite model listed in live catalog"
	case !anyLiteEnabled:
		liteReason = "Flash Lite disabled in live model catalog"
	case anyLiteQuotaKnown:
		liteReason = fmt.Sprintf("Flash Lite quota %.0f%% <= %.0f%% floor", maxLiteQuota, floorPct)
	}

	effQuota := func(m lsclient.ModelInfo) float64 {
		if !m.QuotaKnown {
			return 100.0
		}
		return m.QuotaPct
	}

	cascadeTargets := []struct {
		alias     string
		tierToken string
	}{
		{alias: "hydrogen-low", tierToken: "low"},
		{alias: "hydrogen-medium", tierToken: "medium"},
		{alias: "hydrogen-high", tierToken: "high"},
	}
	for _, cand := range cascadeTargets {
		var picked lsclient.ModelInfo
		pickedOK := false
		for _, m := range models {
			if m.Disabled || (m.QuotaKnown && m.QuotaPct <= floorPct) {
				continue
			}
			if matchesHydrogenCascadeTarget(m, cand.alias, cand.tierToken) {
				if !pickedOK || effQuota(m) > effQuota(picked) {
					picked = m
					pickedOK = true
				}
			}
		}
		if pickedOK {
			note := fmt.Sprintf("Flash Lite fallback (%s) -> %s (%s)", liteReason, picked.Label, cand.alias)
			return lsclient.ResolvedModel{
				Enum:  picked.ModelEnum,
				Label: picked.Label,
			}, cand.alias, note, nil
		}
	}

	// Fallback chain when Hydrogen targets are unavailable or below floor:
	// 1) enabled catalog IsDefault, 2) first enabled Google model, 3) first enabled model
	// (preferring entries with quota headroom > floorPct first, then any enabled entry).
	pickFallback := func(requireHeadroom bool, pred func(lsclient.ModelInfo) bool) (lsclient.ModelInfo, bool) {
		for _, m := range models {
			if m.Disabled {
				continue
			}
			if requireHeadroom && m.QuotaKnown && m.QuotaPct <= floorPct {
				continue
			}
			if pred(m) {
				return m, true
			}
		}
		return lsclient.ModelInfo{}, false
	}
	fallbackSteps := []struct {
		requireHeadroom bool
		pred            func(lsclient.ModelInfo) bool
	}{
		{true, func(m lsclient.ModelInfo) bool { return m.IsDefault }},
		{true, func(m lsclient.ModelInfo) bool { return inferModelFamily(m.Label, m.ModelEnum, "") == "google" }},
		{true, func(lsclient.ModelInfo) bool { return true }},
		{false, func(m lsclient.ModelInfo) bool { return !isLiteModel(m) && m.IsDefault }},
		{false, func(m lsclient.ModelInfo) bool {
			return !isLiteModel(m) && inferModelFamily(m.Label, m.ModelEnum, "") == "google"
		}},
		{false, func(m lsclient.ModelInfo) bool { return !isLiteModel(m) }},
		{false, func(lsclient.ModelInfo) bool { return true }},
	}
	for _, step := range fallbackSteps {
		if picked, ok := pickFallback(step.requireHeadroom, step.pred); ok {
			fbAlias := fallbackAliasForModel(picked)
			note := fmt.Sprintf("Flash Lite fallback (%s) -> %s (%s)", liteReason, picked.Label, fbAlias)
			return lsclient.ResolvedModel{
				Enum:  picked.ModelEnum,
				Label: picked.Label,
			}, fbAlias, note, nil
		}
	}

	return lsclient.ResolvedModel{}, "flash-lite", "", fmt.Errorf("cannot resolve flash-lite: %s and no enabled fallback model exists in live catalog", liteReason)
}

var liteTaskPrefixes = []string{
	"scout_",
	"explore_",
	"inv_",
	"inventory_",
	"sum_",
	"summary_",
	"extract_",
	"lint_",
	"index_",
	"map_",
	"triage_",
	"catalog_",
}

// SuggestLiteCostTier returns true when taskName carries a recon, inventory,
// summary, extraction, triage, or mechanical lint prefix suited to cost_tier="trivial".
func SuggestLiteCostTier(taskName, purpose string) bool {
	_ = purpose
	name := strings.ToLower(strings.TrimSpace(taskName))
	for _, pfx := range liteTaskPrefixes {
		if strings.HasPrefix(name, pfx) {
			return true
		}
	}
	return false
}

// ModelRoleTag returns a concise cost/role annotation for live model catalog listings.
func ModelRoleTag(m lsclient.ModelInfo) string {
	if isLiteModel(m) || InferModelCostRank(m.Label, m.ModelEnum, "") == 1 {
		return "trivial · primary lite"
	}
	switch InferModelCostRank(m.Label, m.ModelEnum, "") {
	case 2:
		return "standard"
	case 3:
		return "complex"
	case 4:
		return "critical"
	default:
		return ""
	}
}

const (
	aimdMinWindow        = 2
	aimdMaxInitWindow    = 16
	aimdDecreaseCooldown = 2 * time.Second
	aimdSuccessThreshold = 4
	aimdLowQuotaPct      = 15.0
	aimdFreezeQuotaPct   = 2.0

	// VerifierRotationThreshold flags verifiers with >=10 completed reviews
	// for context-bloat rotation once their active queue drains.
	VerifierRotationThreshold = 10
)

type familyQuotaState struct {
	window       int
	inFlight     int
	successes    int
	lastDecrease time.Time
	frozen       bool
	disabledAll  bool
	resetAt      time.Time
	deferred     bool
}

// FamilyQuotaController manages per-family ("google", "anthropic") AIMD
// concurrency windows and quota-exhaustion freeze gates.
type FamilyQuotaController struct {
	mu        sync.Mutex
	minWindow int
	maxWindow int
	families  map[string]*familyQuotaState
	nowFn     func() time.Time
}

// NewFamilyQuotaController constructs a per-family AIMD controller bounded by
// min=2, init=min(16, maxLocal/2) (clamped >= 2), and max=maxLocal.
func NewFamilyQuotaController(maxLocal int) *FamilyQuotaController {
	if maxLocal <= 0 {
		maxLocal = 64
	}
	if maxLocal < aimdMinWindow {
		maxLocal = aimdMinWindow
	}
	initWin := maxLocal / 2
	if initWin > aimdMaxInitWindow {
		initWin = aimdMaxInitWindow
	}
	if initWin < aimdMinWindow {
		initWin = aimdMinWindow
	}
	return &FamilyQuotaController{
		minWindow: aimdMinWindow,
		maxWindow: maxLocal,
		families: map[string]*familyQuotaState{
			"google":    {window: initWin},
			"anthropic": {window: initWin},
		},
		nowFn: time.Now,
	}
}

func (c *FamilyQuotaController) now() time.Time {
	if c.nowFn != nil {
		return c.nowFn()
	}
	return time.Now()
}

func normalizeQuotaFamily(family string) string {
	f := strings.ToLower(strings.TrimSpace(family))
	switch f {
	case "google", "anthropic":
		return f
	default:
		return ""
	}
}

func (c *FamilyQuotaController) isFrozenLocked(st *familyQuotaState, now time.Time) bool {
	if !st.frozen {
		return false
	}
	if !st.disabledAll && !st.resetAt.IsZero() && !now.Before(st.resetAt) {
		st.frozen = false
		st.resetAt = time.Time{}
		return false
	}
	return true
}

func (c *FamilyQuotaController) decreaseLocked(st *familyQuotaState, now time.Time) {
	st.successes = 0
	if st.lastDecrease.IsZero() || now.Sub(st.lastDecrease) >= aimdDecreaseCooldown {
		next := int(float64(st.window) * 0.6)
		if next < c.minWindow {
			next = c.minWindow
		}
		st.window = next
		st.lastDecrease = now
	}
}

// UpdateFromModels refreshes freeze and low-quota AIMD signals from the live
// Language Server model catalog. Models with QuotaKnown==false are never
// treated as exhausted or 0%.
func (c *FamilyQuotaController) UpdateFromModels(models []lsclient.ModelInfo) {
	if c == nil || len(models) == 0 {
		return
	}
	type agg struct {
		seen          bool
		anyEnabled    bool
		anyQuotaKnown bool
		maxQuota      float64
		resetAt       time.Time
	}
	byFam := map[string]*agg{
		"google":    {},
		"anthropic": {},
	}
	for _, m := range models {
		fam := normalizeQuotaFamily(inferModelFamily(m.Label, m.ModelEnum, ""))
		if fam == "" {
			continue
		}
		a := byFam[fam]
		a.seen = true
		if m.Disabled {
			continue
		}
		a.anyEnabled = true
		if m.QuotaKnown {
			var parsedReset time.Time
			if rs := strings.TrimSpace(m.ResetTime); rs != "" {
				if t, err := time.Parse(time.RFC3339Nano, rs); err == nil {
					parsedReset = t
				} else if t, err := time.Parse(time.RFC3339, rs); err == nil {
					parsedReset = t
				}
			}
			if !a.anyQuotaKnown || m.QuotaPct > a.maxQuota {
				a.anyQuotaKnown = true
				a.maxQuota = m.QuotaPct
				a.resetAt = parsedReset
			} else if m.QuotaPct == a.maxQuota && a.resetAt.IsZero() {
				a.resetAt = parsedReset
			}
		}
	}

	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	for fam, a := range byFam {
		if !a.seen {
			continue
		}
		st := c.families[fam]
		st.disabledAll = !a.anyEnabled
		if !a.anyEnabled || (a.anyQuotaKnown && a.maxQuota <= aimdFreezeQuotaPct) {
			st.frozen = true
			st.resetAt = a.resetAt
		} else {
			st.frozen = false
			st.resetAt = time.Time{}
		}
		if a.anyEnabled && a.anyQuotaKnown && a.maxQuota < aimdLowQuotaPct {
			c.decreaseLocked(st, now)
		}
	}
}

// TryAcquire reserves one concurrency slot for family when unfrozen and below window.
func (c *FamilyQuotaController) TryAcquire(family string) bool {
	if c == nil {
		return true
	}
	fam := normalizeQuotaFamily(family)
	if fam == "" {
		return true
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.families[fam]
	if c.isFrozenLocked(st, now) {
		return false
	}
	if st.inFlight >= st.window {
		return false
	}
	st.inFlight++
	return true
}

// Release frees one in-flight slot and updates AIMD window on 429 vs success.
func (c *FamilyQuotaController) Release(family string, was429 bool) {
	if c == nil {
		return
	}
	fam := normalizeQuotaFamily(family)
	if fam == "" {
		return
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.families[fam]
	if st.inFlight > 0 {
		st.inFlight--
	}
	if was429 {
		c.decreaseLocked(st, now)
		return
	}
	st.successes++
	if st.successes >= aimdSuccessThreshold {
		st.successes = 0
		if st.window < c.maxWindow {
			st.window++
		}
	}
}

// Record429 applies a cooldown-gated multiplicative decrease for family without
// modifying inFlight counts.
func (c *FamilyQuotaController) Record429(family string) {
	if c == nil {
		return
	}
	fam := normalizeQuotaFamily(family)
	if fam == "" {
		return
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.decreaseLocked(c.families[fam], now)
}

// Window returns the current AIMD concurrency window for family.
func (c *FamilyQuotaController) Window(family string) int {
	if c == nil {
		return 0
	}
	fam := normalizeQuotaFamily(family)
	c.mu.Lock()
	defer c.mu.Unlock()
	if fam == "" {
		return c.maxWindow
	}
	return c.families[fam].window
}

// InFlight returns the current in-flight count for family.
func (c *FamilyQuotaController) InFlight(family string) int {
	if c == nil {
		return 0
	}
	fam := normalizeQuotaFamily(family)
	if fam == "" {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.families[fam].inFlight
}

// IsFrozen reports whether family is currently frozen due to disabled catalog or <=2% quota.
func (c *FamilyQuotaController) IsFrozen(family string) bool {
	if c == nil {
		return false
	}
	fam := normalizeQuotaFamily(family)
	if fam == "" {
		return false
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.isFrozenLocked(c.families[fam], now)
}

// MarkDeferred records that ready tasks are waiting on AIMD/quota headroom for family.
func (c *FamilyQuotaController) MarkDeferred(family string) {
	if c == nil {
		return
	}
	fam := normalizeQuotaFamily(family)
	c.mu.Lock()
	defer c.mu.Unlock()
	if fam != "" {
		c.families[fam].deferred = true
		return
	}
	for _, st := range c.families {
		st.deferred = true
	}
}

// ClearDeferred clears the deferred-waiter flag for family (or all families when empty).
func (c *FamilyQuotaController) ClearDeferred(family string) {
	if c == nil {
		return
	}
	fam := normalizeQuotaFamily(family)
	c.mu.Lock()
	defer c.mu.Unlock()
	if fam != "" {
		c.families[fam].deferred = false
		return
	}
	for _, st := range c.families {
		st.deferred = false
	}
}

// HasWaiters reports whether any family currently has AIMD-deferred tasks awaiting dispatch.
func (c *FamilyQuotaController) HasWaiters() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, st := range c.families {
		if st.deferred {
			return true
		}
	}
	return false
}

// SpilloverModel selects an equivalent-tier worker model alias in an unfrozen
// alternate family when the current (or preferred) family is frozen. Returns ""
// if no spillover is needed or no healthy target family is available.
// Strictly for worker escalation/dispatch — never call for cross-family verifiers.
func SpilloverModel(currentModel, preferredFamily string, qc *FamilyQuotaController) string {
	_, _, curFam, curRank, known := CanonicalModelSpec(currentModel)
	if !known {
		curFam = inferModelFamily(currentModel, currentModel, currentModel)
		curRank = InferModelCostRank(currentModel, currentModel, currentModel)
	}
	pref := normalizeQuotaFamily(preferredFamily)
	otherFamily := func(f string) string {
		switch f {
		case "google":
			return "anthropic"
		case "anthropic":
			return "google"
		default:
			return ""
		}
	}

	target := ""
	if pref != "" {
		if qc != nil && qc.IsFrozen(pref) {
			target = otherFamily(pref)
		} else if pref != curFam {
			target = pref
		} else if qc != nil && qc.IsFrozen(curFam) {
			target = otherFamily(curFam)
		} else {
			return ""
		}
	} else {
		if qc == nil || !qc.IsFrozen(curFam) {
			return ""
		}
		target = otherFamily(curFam)
	}
	if target == "" || (qc != nil && qc.IsFrozen(target)) {
		return ""
	}
	switch target {
	case "anthropic":
		if curRank <= 2 {
			return "opus-low"
		}
		if curRank == 3 {
			return "opus-medium"
		}
		return "opus-high"
	case "google":
		if curRank <= 1 {
			return "flash-lite"
		}
		if curRank == 2 {
			return "hydrogen-medium"
		}
		if curRank == 3 {
			return "hydrogen-high"
		}
		return "neon-xhigh"
	default:
		return ""
	}
}

// LatencyTracker tracks rolling exponential moving average (EMA) review latencies
// per model family to weight verifier routing and detect >1.8x family skew.
type LatencyTracker struct {
	mu         sync.RWMutex
	alpha      float64
	defaultMs  float64
	familyEMA  map[string]float64
	hasSamples map[string]bool
}

// NewLatencyTracker initializes a per-family review latency EMA tracker.
func NewLatencyTracker() *LatencyTracker {
	return &LatencyTracker{
		alpha:      0.25,
		defaultMs:  1000.0,
		familyEMA:  make(map[string]float64),
		hasSamples: make(map[string]bool),
	}
}

// Record updates the rolling EMA for family with a completed review duration.
func (lt *LatencyTracker) Record(family string, d time.Duration) {
	if lt == nil || d <= 0 {
		return
	}
	fam := strings.ToLower(strings.TrimSpace(family))
	if fam == "" {
		fam = "other"
	}
	ms := float64(d) / float64(time.Millisecond)
	if ms < 1.0 {
		ms = 1.0
	}
	lt.mu.Lock()
	if lt.familyEMA == nil {
		lt.familyEMA = make(map[string]float64)
		lt.hasSamples = make(map[string]bool)
	}
	if !lt.hasSamples[fam] {
		lt.familyEMA[fam] = ms
		lt.hasSamples[fam] = true
	} else {
		lt.familyEMA[fam] = lt.alpha*ms + (1.0-lt.alpha)*lt.familyEMA[fam]
	}
	lt.mu.Unlock()
}

// EMAMs returns the current family EMA latency in milliseconds (defaulting to 1000ms).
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

// EMA returns the current family EMA latency as a time.Duration.
func (lt *LatencyTracker) EMA(family string) time.Duration {
	return time.Duration(lt.EMAMs(family) * float64(time.Millisecond))
}

// Score computes the verifier selection cost:
// (inFlight + 1) * familyEMA * (1 + 0.05 * reviewsCompleted).
func (lt *LatencyTracker) Score(family string, inFlight, reviewsCompleted int) float64 {
	if inFlight < 0 {
		inFlight = 0
	}
	if reviewsCompleted < 0 {
		reviewsCompleted = 0
	}
	return float64(inFlight+1) * lt.EMAMs(family) * (1.0 + 0.05*float64(reviewsCompleted))
}

// PreferTwoToOneAnthropic returns true when spawning >=3 auto verifiers and
// observed Anthropic review EMA exceeds 1.8x Google review EMA.
func (lt *LatencyTracker) PreferTwoToOneAnthropic(numVerifiers int) bool {
	if lt == nil || numVerifiers < 3 {
		return false
	}
	lt.mu.RLock()
	defer lt.mu.RUnlock()
	if !lt.hasSamples["anthropic"] || !lt.hasSamples["google"] {
		return false
	}
	return lt.familyEMA["anthropic"] > 1.8*lt.familyEMA["google"]
}

// VerifierFamilyForSlot returns the recommended family ("anthropic" or "google")
// for verifierSlot among totalVerifiers, switching from 1:1 to 2:1 Anthropic:Google
// whenever PreferTwoToOneAnthropic(totalVerifiers) holds.
func (lt *LatencyTracker) VerifierFamilyForSlot(verifierSlot, totalVerifiers int) string {
	if lt.PreferTwoToOneAnthropic(totalVerifiers) {
		if verifierSlot%3 == 2 {
			return "google"
		}
		return "anthropic"
	}
	if verifierSlot%2 == 0 {
		return "anthropic"
	}
	return "google"
}
