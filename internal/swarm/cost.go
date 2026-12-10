package swarm

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"regexp"
	"sort"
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

	// DefaultSoftQuotaFloorPct is the WTU soft-throttle threshold (Op B) and
	// minimum target bucket headroom for Op C congestion rerouting.
	DefaultSoftQuotaFloorPct = 15.0

	// DefaultHardQuotaFloorPct is the hard quota freeze threshold (Op A / 3P fallback).
	DefaultHardQuotaFloorPct = 2.0

	// DefaultVerifierReservePct reserves the bottom 40% of a single-bucket
	// cross-family witness pool exclusively for verifiers.
	DefaultVerifierReservePct = 40.0

	// EnvVerifierReservePct overrides DefaultVerifierReservePct when set to a
	// valid float in [0, 100].
	EnvVerifierReservePct = "NECTERE_VERIFIER_RESERVE_PCT"

	// Flash Trust call-bucket IDs and peer load-spreading penalty.
	BucketGeminiFlash            = "gemini-2.5-flash"
	BucketGeminiFlashNext        = "gemini-flash-next"
	DefaultFlashTrustPeerPenalty = 0.15

	// WTU soft-offload & critical offload thresholds.
	DefaultWTUSoftOffloadPct         = 45.0
	EnvWTUSoftOffloadPct             = "NECTERE_WTU_SOFT_OFFLOAD_PCT"
	DefaultCriticalOrchestratorOffloadPct = 50.0

	// Top-down lifecycle intelligence annealing modes & step/context thresholds.
	AnnealingModeOff              = "off"
	AnnealingModeBalanced         = "balanced"
	AnnealingModeAggressive       = "aggressive"
	DefaultWTUOffloadCtxTokens    = 80000
	AggressiveWTUOffloadCtxTokens = 48000
	DefaultAnnealStepThreshold    = uint32(12)
	ReadOnlyAnnealStepThreshold   = uint32(6)

	// Mid-lease cache-stickiness and anti-thrashing constants.
	MinSwitchCooldown             = 90 * time.Second
	MaxHorizontalSwitchesPerLease = 2
	SameFamilyHysteresisDelta     = 0.20
	CrossFamilyHysteresisDelta    = 0.35
	MidLeaseCacheAffinityBonus    = 0.25

	// Capacity-optional Headroom x TTR task-start scoring constants.
	DefaultEstCallsPerTask     = 12.0
	DefaultMinReserveTasks     = 25.0
	DefaultUrgencyCap          = 6.5
	DefaultUrgencyHorizonHours = 6.0

	// Rolling window for counting per-bucket 429s toward horizontal spillover.
	bucketRecent429Window = 60 * time.Second
)

// ErrStrictCrossFamilyExhausted is returned when RequireStrictCrossFamily is set
// for a verifier and 3P quota is exhausted (<=2%) or all 3P variants are disabled.
var ErrStrictCrossFamilyExhausted = errors.New("strict cross-family verification required but 3P quota is exhausted or disabled")

// DefaultEscalationLadder defines the default cost-optimal progression from the
// cheapest fast model up to the top reasoning tier (neon-xhigh).
// Vertical capability escalation steps flash-lite -> hydrogen-medium -> hydrogen-high -> neon-xhigh.
var DefaultEscalationLadder = []string{
	"flash-lite",
	"flash-next",
	"hydrogen-high",
	"neon-xhigh",
}

func parseClampedPctEnv(envKey string, fallback float64) float64 {
	raw := strings.TrimSpace(os.Getenv(envKey))
	if raw == "" {
		return fallback
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return fallback
	}
	if v < 0 {
		return 0
	}
	if v > 100 {
		return 100
	}
	return v
}

// LiteQuotaFloorPct returns the configured Flash Lite quota spillover threshold
// clamped to [0, 100], defaulting to DefaultLiteQuotaFloorPct (5.0) on empty or invalid input.
func LiteQuotaFloorPct() float64 {
	return parseClampedPctEnv(EnvLiteQuotaFloorPct, DefaultLiteQuotaFloorPct)
}

// VerifierReservePct returns the configured single-bucket witness verifier
// reserve threshold clamped to [0, 100], defaulting to DefaultVerifierReservePct (40.0).
func VerifierReservePct() float64 {
	return parseClampedPctEnv(EnvVerifierReservePct, DefaultVerifierReservePct)
}

// WTUSoftOffloadPct returns the configured WTU soft-offload threshold
// clamped to [0, 100], defaulting to DefaultWTUSoftOffloadPct (45.0).
func WTUSoftOffloadPct() float64 {
	return parseClampedPctEnv(EnvWTUSoftOffloadPct, DefaultWTUSoftOffloadPct)
}

func isFlashTrustBucket(bid string) bool {
	switch strings.ToLower(strings.TrimSpace(bid)) {
	case BucketGeminiFlash, BucketGeminiFlashNext:
		return true
	default:
		return false
	}
}

// NormalizeAnnealingMode maps friendly annealing mode tokens to canonical mode
// constants ("off", "balanced", "aggressive"), returning "" when unset or unknown.
func NormalizeAnnealingMode(s string) string {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "":
		return ""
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
		return "flash-next"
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

func extractEffortLevel(s string) string {
	has := tokenizeModelName(s)
	switch {
	case has["xhigh"]:
		return "xhigh"
	case has["max"]:
		return "max"
	case has["highest"]:
		return "highest"
	case has["high"]:
		return "high"
	case has["medium"], has["med"]:
		return "medium"
	case has["low"]:
		return "low"
	default:
		return ""
	}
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
	// Rank 4: Frontier / XHigh / Max / standalone Pro / Opus High or Max
	if has["pro"] ||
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
	// Rank 3: Hydrogen High, Neon Medium/High, Argon High, Carbon Medium/High, Opus Medium, Sonnet Medium/High
	return 3
}

type modelCatalogEntry struct {
	enum       string
	label      string
	family     string
	rank       int
	checkpoint string
}

var ladderCatalog = map[string]modelCatalogEntry{
	"lite":                     {label: "Gemini Flash Lite", family: "google", rank: 1, checkpoint: "flash-lite"},
	"flash-lite":               {label: "Gemini Flash Lite", family: "google", rank: 1, checkpoint: "flash-lite"},
	"flash-lite-high":          {label: "Gemini Flash Lite", family: "google", rank: 1, checkpoint: "flash-lite"},
	"flash-lite-highest":       {label: "Gemini Flash Lite", family: "google", rank: 1, checkpoint: "flash-lite"},
	"gemini-4-flash-lite":      {label: "Gemini 4 Flash Lite", family: "google", rank: 1, checkpoint: "flash-lite"},
	"flash-next":               {label: "Gemini Flash Next", family: "google", rank: 2, checkpoint: "flash-next"},
	"gemini-flash-next":        {label: "Gemini Flash Next", family: "google", rank: 2, checkpoint: "flash-next"},
	"flash":                    {label: "Gemini Flash", family: "google", rank: 2, checkpoint: "flash-next"},
	"hydrogen-low":             {label: "Gemini 4 Hydrogen (Low)", family: "google", rank: 2, checkpoint: "hydrogen"},
	"hydrogen-medium":          {label: "Gemini 4 Hydrogen (Medium)", family: "google", rank: 2, checkpoint: "hydrogen"},
	"hydrogen-high":            {label: "Gemini 4 Hydrogen (High)", family: "google", rank: 3, checkpoint: "hydrogen"},
	"hydrogen-xhigh":           {label: "Gemini 4 Hydrogen (XHigh)", family: "google", rank: 4, checkpoint: "hydrogen"},
	"gemini-4-hydrogen-low":    {label: "Gemini 4 Hydrogen (Low)", family: "google", rank: 2, checkpoint: "hydrogen"},
	"gemini-4-hydrogen-med":    {label: "Gemini 4 Hydrogen (Medium)", family: "google", rank: 2, checkpoint: "hydrogen"},
	"gemini-4-hydrogen-medium": {label: "Gemini 4 Hydrogen (Medium)", family: "google", rank: 2, checkpoint: "hydrogen"},
	"gemini-4-hydrogen-high":   {label: "Gemini 4 Hydrogen (High)", family: "google", rank: 3, checkpoint: "hydrogen"},
	"gemini-4-hydrogen-xhigh":  {label: "Gemini 4 Hydrogen (XHigh)", family: "google", rank: 4, checkpoint: "hydrogen"},
	"neon-low":                 {label: "Gemini 4 Neon (Low)", family: "google", rank: 2, checkpoint: "neon"},
	"neon-medium":              {label: "Gemini 4 Neon (Medium)", family: "google", rank: 3, checkpoint: "neon"},
	"neon-high":                {label: "Gemini 4 Neon (High)", family: "google", rank: 3, checkpoint: "neon"},
	"neon-xhigh":               {label: "Gemini 4 Neon (XHigh)", family: "google", rank: 4, checkpoint: "neon"},
	"gemini-4-neon-low":        {label: "Gemini 4 Neon (Low)", family: "google", rank: 2, checkpoint: "neon"},
	"gemini-4-neon-medium":     {label: "Gemini 4 Neon (Medium)", family: "google", rank: 3, checkpoint: "neon"},
	"gemini-4-neon-high":       {label: "Gemini 4 Neon (High)", family: "google", rank: 3, checkpoint: "neon"},
	"gemini-4-neon-xhigh":      {label: "Gemini 4 Neon (XHigh)", family: "google", rank: 4, checkpoint: "neon"},
	"argon-high":               {label: "Gemini 4 Argon (High)", family: "google", rank: 3, checkpoint: "argon"},
	"gemini-4-argon-high":      {label: "Gemini 4 Argon (High)", family: "google", rank: 3, checkpoint: "argon"},
	"carbon-low":               {label: "Gemini 4 Carbon (Low)", family: "google", rank: 2, checkpoint: "carbon"},
	"carbon-medium":            {label: "Gemini 4 Carbon (Medium)", family: "google", rank: 3, checkpoint: "carbon"},
	"carbon-high":              {label: "Gemini 4 Carbon (High)", family: "google", rank: 3, checkpoint: "carbon"},
	"carbon-xhigh":             {label: "Gemini 4 Carbon (XHigh)", family: "google", rank: 4, checkpoint: "carbon"},
	"gemini-4-carbon-low":      {label: "Gemini 4 Carbon (Low)", family: "google", rank: 2, checkpoint: "carbon"},
	"gemini-4-carbon-medium":   {label: "Gemini 4 Carbon (Medium)", family: "google", rank: 3, checkpoint: "carbon"},
	"gemini-4-carbon-high":     {label: "Gemini 4 Carbon (High)", family: "google", rank: 3, checkpoint: "carbon"},
	"gemini-4-carbon-xhigh":    {label: "Gemini 4 Carbon (XHigh)", family: "google", rank: 4, checkpoint: "carbon"},
	"opus-low":                 {label: "Claude Opus 5.5 (Low)", family: "anthropic", rank: 2, checkpoint: "opus-5.5"},
	"opus-medium":              {label: "Claude Opus 5.5 (Medium)", family: "anthropic", rank: 3, checkpoint: "opus-5.5"},
	"opus-high":                {label: "Claude Opus 5.5 (High)", family: "anthropic", rank: 4, checkpoint: "opus-5.5"},
	"opus-max":                 {label: "Claude Opus 5.5 (Max)", family: "anthropic", rank: 4, checkpoint: "opus-5.5"},
	"opus-5.5-low":             {label: "Claude Opus 5.5 (Low)", family: "anthropic", rank: 2, checkpoint: "opus-5.5"},
	"opus-5.5-medium":          {label: "Claude Opus 5.5 (Medium)", family: "anthropic", rank: 3, checkpoint: "opus-5.5"},
	"opus-5.5-high":            {label: "Claude Opus 5.5 (High)", family: "anthropic", rank: 4, checkpoint: "opus-5.5"},
	"opus-5.5-max":             {label: "Claude Opus 5.5 (Max)", family: "anthropic", rank: 4, checkpoint: "opus-5.5"},
	"sonnet-low":               {label: "Claude Sonnet 5.5 (Low)", family: "anthropic", rank: 2, checkpoint: "sonnet-5.5"},
	"sonnet-medium":            {label: "Claude Sonnet 5.5 (Medium)", family: "anthropic", rank: 3, checkpoint: "sonnet-5.5"},
	"sonnet-high":              {label: "Claude Sonnet 5.5 (High)", family: "anthropic", rank: 3, checkpoint: "sonnet-5.5"},
	"sonnet-max":               {label: "Claude Sonnet 5.5 (Max)", family: "anthropic", rank: 4, checkpoint: "sonnet-5.5"},
	"sonnet-5.5-low":           {label: "Claude Sonnet 5.5 (Low)", family: "anthropic", rank: 2, checkpoint: "sonnet-5.5"},
	"sonnet-5.5-medium":        {label: "Claude Sonnet 5.5 (Medium)", family: "anthropic", rank: 3, checkpoint: "sonnet-5.5"},
	"sonnet-5.5-high":          {label: "Claude Sonnet 5.5 (High)", family: "anthropic", rank: 3, checkpoint: "sonnet-5.5"},
	"sonnet-5.5-max":           {label: "Claude Sonnet 5.5 (Max)", family: "anthropic", rank: 4, checkpoint: "sonnet-5.5"},
}

// preferredAliasByLabel maps canonical display labels back to short logical aliases
// for live fallback notes and ModelRequested bookkeeping.
var preferredAliasByLabel = map[string]string{
	"gemini flash lite":          "flash-lite",
	"gemini 4 flash lite":        "flash-lite",
	"gemini flash next":          "flash-next",
	"gemini flash":               "flash-next",
	"gemini 4 hydrogen (low)":    "hydrogen-low",
	"gemini 4 hydrogen (medium)": "hydrogen-medium",
	"gemini 4 hydrogen (high)":   "hydrogen-high",
	"gemini 4 hydrogen (xhigh)":  "hydrogen-xhigh",
	"gemini 4 neon (low)":        "neon-low",
	"gemini 4 neon (medium)":     "neon-medium",
	"gemini 4 neon (high)":       "neon-high",
	"gemini 4 neon (xhigh)":      "neon-xhigh",
	"gemini 4 argon (high)":      "argon-high",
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

// InferModelCheckpoint returns the canonical underlying public model checkpoint name:
// "flash-lite" | "hydrogen" | "neon" | "carbon" | "argon" | "opus-5.5" | "sonnet-5.5" | "other".
func InferModelCheckpoint(label, enum, requested string) string {
	joined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	if joined == "" {
		return "other"
	}
	has := tokenizeModelName(joined)
	switch {
	case strings.Contains(joined, "flash-lite") || strings.Contains(joined, "flash lite") || has["lite"]:
		return "flash-lite"
	case strings.Contains(joined, "flash-next") || strings.Contains(joined, "flash next") || (has["flash"] && !has["lite"]):
		return "flash-next"
	case has["hydrogen"]:
		return "hydrogen"
	case has["neon"]:
		return "neon"
	case has["carbon"]:
		return "carbon"
	case has["argon"]:
		return "argon"
	case has["opus"]:
		return "opus-5.5"
	case has["sonnet"]:
		return "sonnet-5.5"
	default:
		return "other"
	}
}

// AutoEnrollModel infers catalog metadata (family, cost rank, and checkpoint)
// for any live model, including future/unknown Google, Anthropic, OpenAI, or other models.
func AutoEnrollModel(m lsclient.ModelInfo) modelCatalogEntry {
	enum := strings.TrimSpace(m.ModelEnum)
	label := strings.TrimSpace(m.Label)
	if entry, ok := lookupCatalogEntry(label); ok {
		if label == "" {
			label = entry.label
		}
		return modelCatalogEntry{
			enum:       enum,
			label:      label,
			family:     entry.family,
			rank:       entry.rank,
			checkpoint: entry.checkpoint,
		}
	}
	for _, h := range m.AliasHints {
		if entry, ok := lookupCatalogEntry(h); ok {
			if label == "" {
				label = entry.label
			}
			return modelCatalogEntry{
				enum:       enum,
				label:      label,
				family:     entry.family,
				rank:       entry.rank,
				checkpoint: entry.checkpoint,
			}
		}
	}

	joined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + strings.Join(m.AliasHints, " ")))
	family := "other"
	switch {
	case strings.Contains(joined, "claude") ||
		strings.Contains(joined, "anthropic") ||
		strings.Contains(joined, "opus") ||
		strings.Contains(joined, "sonnet") ||
		strings.Contains(joined, "haiku"):
		family = "anthropic"
	case strings.Contains(joined, "gemini") ||
		strings.Contains(joined, "hydrogen") ||
		strings.Contains(joined, "neon") ||
		strings.Contains(joined, "carbon") ||
		strings.Contains(joined, "argon") ||
		strings.Contains(joined, "flash"):
		family = "google"
	case strings.Contains(joined, "gpt") ||
		strings.Contains(joined, "o1-") ||
		strings.Contains(joined, "o3-") ||
		strings.Contains(joined, "o4-") ||
		strings.Contains(joined, "codex") ||
		strings.Contains(joined, "openai"):
		family = "openai"
	default:
		if f := inferModelFamily(label, enum, ""); f != "other" {
			family = f
		}
	}

	rank := 3
	if isLiteModel(m) {
		rank = 1
	} else {
		has := tokenizeModelName(joined)
		switch {
		case has["lite"]:
			rank = 1
		case has["max"] || has["xhigh"]:
			rank = 4
		case has["low"]:
			rank = 2
		default:
			rank = InferModelCostRank(label, enum, "")
		}
	}

	return modelCatalogEntry{
		enum:       enum,
		label:      label,
		family:     family,
		rank:       rank,
		checkpoint: InferModelCheckpoint(label, enum, ""),
	}
}

func lookupCatalogEntry(query string) (modelCatalogEntry, bool) {
	q := strings.ToLower(strings.TrimSpace(query))
	if q == "" {
		return modelCatalogEntry{}, false
	}
	if entry, found := ladderCatalog[q]; found {
		return entry, true
	}
	for _, entry := range ladderCatalog {
		if strings.EqualFold(entry.label, q) {
			return entry, true
		}
	}
	return modelCatalogEntry{}, false
}

// CanonicalModelSpec resolves a known ladder alias or display label offline with zero RPC overhead.
// Wire enums are resolved dynamically against the live Language Server catalog, so enum is always "".
func CanonicalModelSpec(query string) (enum, label, family string, rank int, ok bool) {
	entry, found := lookupCatalogEntry(query)
	if !found {
		return "", "", "", 0, false
	}
	return "", entry.label, entry.family, entry.rank, true
}

func canonicalAliasForModel(m lsclient.ModelInfo) string {
	if alias, ok := preferredAliasByLabel[strings.ToLower(strings.TrimSpace(m.Label))]; ok {
		return alias
	}
	if isLiteModel(m) {
		return "flash-lite"
	}
	cp := InferModelCheckpoint(m.Label, m.ModelEnum, "")
	eff := extractEffortLevel(m.Label)
	if cp != "other" && eff != "" {
		prefix := cp
		switch cp {
		case "opus-5.5":
			prefix = "opus"
		case "sonnet-5.5":
			prefix = "sonnet"
		}
		cand := prefix + "-" + eff
		if _, ok := ladderCatalog[cand]; ok {
			return cand
		}
	}
	bestHint := ""
	for _, h := range m.AliasHints {
		trimmed := strings.ToLower(strings.TrimSpace(h))
		if trimmed == "" {
			continue
		}
		if _, ok := ladderCatalog[trimmed]; ok {
			if bestHint == "" || len(trimmed) < len(bestHint) {
				bestHint = trimmed
			}
		}
	}
	if bestHint != "" {
		return bestHint
	}
	return fallbackAliasForModel(m)
}

func canonicalAliasForQuery(query string) string {
	q := strings.ToLower(strings.TrimSpace(query))
	if q == "" {
		return ""
	}
	if entry, ok := lookupCatalogEntry(q); ok {
		if alias, aok := preferredAliasByLabel[strings.ToLower(entry.label)]; aok {
			return alias
		}
		return q
	}
	return strings.TrimSpace(query)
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

func hasExplicitNonGoogleMarker(joined string) bool {
	for _, marker := range []string{
		"anthropic", "claude", "opus", "sonnet", "haiku",
		"openai", "gpt", "codex", "o1-", "o3-", "o4-",
	} {
		if strings.Contains(joined, marker) {
			return true
		}
	}
	return false
}

// IsNextGenLiteModel reports whether m represents a next-generation Google lite
// model (Gemini 4.x Flash Lite) eligible for automatic promotion over earlier Flash Lite models.
func IsNextGenLiteModel(m lsclient.ModelInfo) bool {
	joined := strings.ToLower(strings.TrimSpace(m.Label + " " + m.ModelEnum + " " + strings.Join(m.AliasHints, " ")))
	if joined == "" || hasExplicitNonGoogleMarker(joined) {
		return false
	}
	return strings.Contains(joined, "4.0-flash-lite") ||
		strings.Contains(joined, "4-flash-lite") ||
		strings.Contains(joined, "4.0 flash lite") ||
		strings.Contains(joined, "4 flash lite")
}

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
	return selectRankedLiteModel(models, floorPct, true, true)
}

func selectRankedLiteModel(models []lsclient.ModelInfo, floorPct float64, requireEnabled, requireHeadroom bool) (lsclient.ModelInfo, bool) {
	var best lsclient.ModelInfo
	var bestGen, bestThink int
	var bestQuota float64
	found := false

	for _, m := range models {
		if !isLiteModel(m) {
			continue
		}
		if requireEnabled && m.Disabled {
			continue
		}
		if requireHeadroom && m.QuotaKnown && m.QuotaPct <= floorPct {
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

func matchesLiteCascadeTarget(m lsclient.ModelInfo, alias, tierToken string) bool {
	for _, h := range m.AliasHints {
		if strings.EqualFold(strings.TrimSpace(h), alias) {
			return true
		}
	}
	if tierToken == "flash-next" {
		low := strings.ToLower(strings.TrimSpace(m.Label + " " + m.ModelEnum))
		has := tokenizeModelName(low)
		return strings.Contains(low, "flash-next") || strings.Contains(low, "flash next") || strings.Contains(low, "flash_next") || (has["flash"] && has["next"])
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
		{alias: "flash-next", tierToken: "flash-next"},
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
			if matchesLiteCascadeTarget(m, cand.alias, cand.tierToken) {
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
		{true, func(m lsclient.ModelInfo) bool { return true }},
		{false, func(m lsclient.ModelInfo) bool { return !isLiteModel(m) && m.IsDefault }},
		{false, func(m lsclient.ModelInfo) bool {
			return !isLiteModel(m) && inferModelFamily(m.Label, m.ModelEnum, "") == "google"
		}},
		{false, func(m lsclient.ModelInfo) bool { return !isLiteModel(m) }},
		{false, func(m lsclient.ModelInfo) bool { return true }},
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

var standardTaskPrefixes = []string{
	"test_", "tests_", "unit_", "doc_", "docs_", "readme_",
	"fmt_", "format_", "gofmt_", "chore_", "clean_", "cleanup_",
	"config_", "cfg_", "yaml_", "json_", "schema_", "typo_",
	"rename_", "helper_", "util_", "stub_", "mock_", "fixture_",
	"validate_", "verify_",
}

var standardPurposeKeywords = map[string]bool{
	"test": true, "tests": true, "testing": true, "unit": true,
	"doc": true, "docs": true, "documentation": true, "docstring": true,
	"comment": true, "comments": true, "markdown": true, "readme": true,
	"changelog": true, "typo": true, "typos": true, "format": true,
	"formatting": true, "gofmt": true, "cleanup": true, "chore": true,
	"rename": true, "renaming": true, "config": true, "configs": true,
	"yaml": true, "json": true, "schema": true, "fixture": true,
	"fixtures": true, "mock": true, "mocks": true, "stub": true,
	"stubs": true, "helper": true, "helpers": true, "validate": true,
	"validation": true, "verify": true, "verification": true,
	"standard": true, "routine": true, "straightforward": true, "minor": true,
}

var mutatingTaskKeywords = map[string]bool{
	"implement": true, "implements": true, "implemented": true, "implementing": true,
	"impl": true, "fix": true, "fixes": true, "fixed": true, "fixing": true,
	"hotfix": true, "patch": true, "patches": true, "patched": true, "patching": true,
	"edit": true, "edits": true, "edited": true, "editing": true,
	"modify": true, "modifies": true, "modified": true, "modifying": true,
	"write": true, "writes": true, "writing": true,
	"update": true, "updates": true, "updating": true,
	"upgrade": true, "upgrades": true, "upgrading": true,
	"integrate": true, "integrates": true, "integrating": true, "integration": true,
	"deploy": true, "deploys": true, "deployed": true, "deploying": true,
	"debug": true, "debugging": true, "add": true, "adds": true, "adding": true,
	"create": true, "creates": true, "creating": true,
	"remove": true, "delete": true, "build": true, "builds": true, "building": true,
}

var complexOrCriticalTaskKeywords = map[string]bool{
	"architect": true, "architecture": true, "architectural": true,
	"design": true, "redesign": true,
	"refactor": true, "refactors": true, "refactored": true, "refactoring": true,
	"migrate": true, "migrates": true, "migrated": true, "migration": true,
	"rewrite": true, "rewrites": true, "rewriting": true,
	"security": true, "vulnerability": true, "auth": true, "oauth": true,
	"cryptographic": true, "crypto": true, "consensus": true, "accord": true,
	"concurrency": true, "concurrent": true, "race": true, "deadlock": true,
	"mutex": true, "distributed": true, "protocol": true, "compiler": true,
	"scheduler": true, "engine": true, "core": true, "kernel": true,
	"critical": true, "complex": true, "deep": true,
	"synthesize": true, "synthesis": true,
}

func splitRoutingTokens(s string) map[string]bool {
	low := strings.ToLower(strings.TrimSpace(s))
	if low == "" {
		return nil
	}
	parts := strings.FieldsFunc(low, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
	tokens := make(map[string]bool, len(parts))
	for _, p := range parts {
		if p != "" {
			tokens[p] = true
		}
	}
	return tokens
}

func hasAnyRoutingToken(tokens map[string]bool, dict map[string]bool) bool {
	for tok := range tokens {
		if dict[tok] {
			return true
		}
	}
	return false
}

func hasComplexOrCriticalSignal(purposeLow string, nameTokens, purposeTokens map[string]bool) bool {
	if hasAnyRoutingToken(nameTokens, complexOrCriticalTaskKeywords) ||
		hasAnyRoutingToken(purposeTokens, complexOrCriticalTaskKeywords) {
		return true
	}
	return strings.Contains(purposeLow, "root-cause") ||
		strings.Contains(purposeLow, "root cause") ||
		strings.Contains(purposeLow, "threat model")
}

// SuggestAutoTaskCostTier infers an automatic cost tier ("trivial", "standard", or "")
// for untagged non-read-only tasks without overriding complex/critical signals; readOnly tasks default to "trivial".
func SuggestAutoTaskCostTier(taskName, purpose string, readOnly bool) string {
	if SuggestLiteCostTier(taskName, purpose) || readOnly {
		return CostTierTrivial
	}
	name := strings.ToLower(strings.TrimSpace(taskName))
	purposeLow := strings.ToLower(strings.TrimSpace(purpose))
	nameTokens := splitRoutingTokens(name)
	purposeTokens := splitRoutingTokens(purposeLow)
	if hasComplexOrCriticalSignal(purposeLow, nameTokens, purposeTokens) {
		return ""
	}
	for _, pfx := range standardTaskPrefixes {
		base := strings.TrimSuffix(pfx, "_")
		if strings.HasPrefix(name, pfx) || strings.HasPrefix(name, base+"-") || name == base {
			return CostTierStandard
		}
	}
	for _, phrase := range []string{
		"unit test", "unit tests", "smoke test", "clean up",
		"small fix", "minor fix", "simple fix",
		"config update", "doc update", "update doc", "update docs",
	} {
		if strings.Contains(purposeLow, phrase) {
			return CostTierStandard
		}
	}
	if hasAnyRoutingToken(purposeTokens, standardPurposeKeywords) {
		return CostTierStandard
	}
	if hasAnyRoutingToken(nameTokens, mutatingTaskKeywords) ||
		hasAnyRoutingToken(purposeTokens, mutatingTaskKeywords) {
		return CostTierStandard
	}
	return ""
}

// ModelRoleTag returns a concise cost/role annotation for live model catalog listings.
func ModelRoleTag(m lsclient.ModelInfo) string {
	low := strings.ToLower(strings.TrimSpace(m.Label + " " + m.ModelEnum + " " + strings.Join(m.AliasHints, " ")))
	has := tokenizeModelName(low)
	if isLiteModel(m) || InferModelCostRank(m.Label, m.ModelEnum, "") == 1 {
		return "trivial · primary lite"
	}
	if strings.Contains(low, "flash-next") || strings.Contains(low, "flash next") || strings.Contains(low, "flash_next") || (has["flash"] && has["next"]) {
		return "standard · primary flash"
	}
	if strings.Contains(low, "hydrogen-xhigh") || strings.Contains(low, "hydrogen (xhigh)") || strings.Contains(low, "hydrogen_xhigh") {
		return "complex/critical · call-metered flash trust"
	}
	if has["carbon"] && (has["high"] || has["xhigh"] || has["max"] || (!has["low"] && !has["medium"] && !has["med"])) {
		return "critical"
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
			parsedReset := parseModelResetTime(m.ResetTime)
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

// ============================================================================
// 3-Tier Dynamic Virtual Bucket Resolver
// ============================================================================

// BucketMeta describes a resolved quota bucket and its capacity/unit metadata.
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
	if t, err := time.Parse(time.RFC3339Nano, rs); err == nil {
		return t.UTC()
	}
	if t, err := time.Parse(time.RFC3339, rs); err == nil {
		return t.UTC()
	}
	return time.Time{}
}

func inferUnitFromBucketID(bid string) string {
	if strings.Contains(strings.ToLower(strings.TrimSpace(bid)), "wtu") {
		return "WTU"
	}
	return "calls"
}

// ResolveVirtualBuckets resolves every model in models (keyed by ModelEnum)
// through the 3-tier dynamic virtual bucket pipeline:
//   - Tier 1: Authoritative LS RPC BucketID (using m.QuotaUnit, m.QuotaWindow, float64(m.QuotaCapacity))
//   - Tier 2: Order-independent dynamic clustering for QuotaKnown && QuotaPct < 100.0 with valid ResetTime
//     by (family, parsedResetTime within +/-1s anchor, math.Round(QuotaPct*100)/100) into
//     "cluster:<family>:<resetUnix>:<pct>". NEVER clusters untouched 100% models.
//   - Tier 3: Untouched 100%, !QuotaKnown, or missing ResetTime without LS BucketID ->
//     isolated synthetic bucket "unmapped:<family>:<enum>".
func ResolveVirtualBuckets(models []lsclient.ModelInfo) map[string]BucketMeta {
	out := make(map[string]BucketMeta, len(models))
	type tier2Item struct {
		model      lsclient.ModelInfo
		enum       string
		family     string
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
		enrolled := AutoEnrollModel(m)
		fam := enrolled.family

		// Tier 1: Authoritative LS RPC BucketID.
		if bid := strings.TrimSpace(m.BucketID); bid != "" {
			unit := strings.TrimSpace(m.QuotaUnit)
			if unit == "" {
				unit = inferUnitFromBucketID(bid)
			}
			out[enum] = BucketMeta{
				BucketID:     bid,
				Family:       fam,
				Unit:         unit,
				Window:       strings.TrimSpace(m.QuotaWindow),
				Capacity:     float64(m.QuotaCapacity),
				IsStaticHint: false,
			}
			continue
		}

		// Tier 2: Dynamic clustering for partially-consumed models (< 100%) with valid ResetTime.
		// Untouched 100% models NEVER enter Tier 2.
		if m.QuotaKnown && m.QuotaPct < 100.0 {
			if rt := parseModelResetTime(m.ResetTime); !rt.IsZero() {
				tier2 = append(tier2, tier2Item{
					model:      m,
					enum:       enum,
					family:     fam,
					roundedPct: math.Round(m.QuotaPct*100) / 100,
					resetAt:    rt,
				})
				continue
			}
		}

		// Tier 3: Isolated synthetic bucket.
		tier3 = append(tier3, m)
	}

	// Sort Tier 2 deterministically by (family, roundedPct, resetAt, enum) and cluster within +/-1s anchor.
	sort.Slice(tier2, func(i, j int) bool {
		if tier2[i].family != tier2[j].family {
			return tier2[i].family < tier2[j].family
		}
		if tier2[i].roundedPct != tier2[j].roundedPct {
			return tier2[i].roundedPct < tier2[j].roundedPct
		}
		if !tier2[i].resetAt.Equal(tier2[j].resetAt) {
			return tier2[i].resetAt.Before(tier2[j].resetAt)
		}
		return tier2[i].enum < tier2[j].enum
	})

	for i := 0; i < len(tier2); {
		anchor := tier2[i]
		j := i + 1
		for j < len(tier2) &&
			tier2[j].family == anchor.family &&
			tier2[j].roundedPct == anchor.roundedPct &&
			tier2[j].resetAt.Sub(anchor.resetAt) <= time.Second {
			j++
		}
		cluster := tier2[i:j]
		clusterID := fmt.Sprintf("cluster:%s:%d:%.2f", anchor.family, anchor.resetAt.Unix(), anchor.roundedPct)

		unit := ""
		window := ""
		capacity := 0.0
		for _, item := range cluster {
			if unit == "" && strings.TrimSpace(item.model.QuotaUnit) != "" {
				unit = strings.TrimSpace(item.model.QuotaUnit)
			}
			if window == "" && strings.TrimSpace(item.model.QuotaWindow) != "" {
				window = strings.TrimSpace(item.model.QuotaWindow)
			}
			if capacity <= 0 && item.model.QuotaCapacity > 0 {
				capacity = float64(item.model.QuotaCapacity)
			}
		}
		if unit == "" {
			unit = "calls"
		}
		for _, item := range cluster {
			out[item.enum] = BucketMeta{
				BucketID:     clusterID,
				Family:       item.family,
				Unit:         unit,
				Window:       window,
				Capacity:     capacity,
				IsStaticHint: false,
			}
		}
		i = j
	}

	// Tier 3: Isolated synthetic buckets for untouched 100% or !QuotaKnown models.
	for _, m := range tier3 {
		enum := strings.TrimSpace(m.ModelEnum)
		enrolled := AutoEnrollModel(m)
		fam := enrolled.family
		unit := strings.TrimSpace(m.QuotaUnit)
		if unit == "" {
			unit = "calls"
		}
		out[enum] = BucketMeta{
			BucketID:     fmt.Sprintf("unmapped:%s:%s", fam, enum),
			Family:       fam,
			Unit:         unit,
			Window:       strings.TrimSpace(m.QuotaWindow),
			Capacity:     float64(m.QuotaCapacity),
			IsStaticHint: false,
		}
	}

	return out
}

// ============================================================================
// BucketQuotaController & BucketStatus
// ============================================================================

// BucketStatus reports live quota, AIMD concurrency, and verifier-reserve state
// for a single resolved virtual bucket.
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

type bucketQuotaState struct {
	meta               BucketMeta
	liveInCatalog      bool
	quotaPct           float64
	quotaKnown         bool
	resetAt            time.Time
	expired            bool
	window             int
	inFlight           int
	successes          int
	lastDecrease       time.Time
	frozen             bool
	disabledAll        bool
	deferred           bool
	verifierReservePct float64
	recent429s         []time.Time
}

// BucketQuotaController manages per-virtual-bucket AIMD concurrency windows,
// hard freeze gates, rolling 429 counters, and the single-bucket verifier reserve.
type BucketQuotaController struct {
	mu           sync.Mutex
	minWindow    int
	maxWindow    int
	initWindow   int
	buckets      map[string]*bucketQuotaState
	modelBuckets map[string]string // upper(enum) -> bucketID
	labelBuckets map[string]string // lower(label) -> bucketID
	aliasBuckets map[string]string // lower(alias) -> bucketID
	models       []lsclient.ModelInfo
	nowFn        func() time.Time
}

// NewBucketQuotaController constructs a per-bucket AIMD controller bounded by
// min=2, init=min(16, maxLocal/2) (clamped >= 2), and max=maxLocal.
func NewBucketQuotaController(maxLocal int) *BucketQuotaController {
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
	return &BucketQuotaController{
		minWindow:    aimdMinWindow,
		maxWindow:    maxLocal,
		initWindow:   initWin,
		buckets:      make(map[string]*bucketQuotaState),
		modelBuckets: make(map[string]string),
		labelBuckets: make(map[string]string),
		aliasBuckets: make(map[string]string),
		nowFn:        time.Now,
	}
}

func (c *BucketQuotaController) now() time.Time {
	if c != nil && c.nowFn != nil {
		return c.nowFn()
	}
	return time.Now()
}

func isVerifierRole(role string) bool {
	return strings.EqualFold(strings.TrimSpace(role), "verifier")
}

func isSingleBucketReserveFamily(family string) bool {
	switch strings.ToLower(strings.TrimSpace(family)) {
	case "anthropic", "openai":
		return true
	default:
		return false
	}
}

func (c *BucketQuotaController) ensureBucketLocked(bucketID string) *bucketQuotaState {
	bid := strings.TrimSpace(bucketID)
	if st, ok := c.buckets[bid]; ok {
		return st
	}
	st := &bucketQuotaState{
		meta: BucketMeta{
			BucketID: bid,
			Unit:     inferUnitFromBucketID(bid),
		},
		window: c.initWindow,
	}
	c.buckets[bid] = st
	return st
}

func (c *BucketQuotaController) checkExpiryLocked(st *bucketQuotaState, now time.Time) {
	if !st.disabledAll && !st.resetAt.IsZero() && !now.Before(st.resetAt) {
		st.frozen = false
		st.resetAt = time.Time{}
		st.expired = true
	}
}

func (c *BucketQuotaController) isFrozenLocked(st *bucketQuotaState, now time.Time) bool {
	c.checkExpiryLocked(st, now)
	return st.frozen
}

func (c *BucketQuotaController) isVerifierReserveActiveLocked(st *bucketQuotaState, now time.Time) bool {
	c.checkExpiryLocked(st, now)
	if st.expired || st.verifierReservePct <= 0 || !st.quotaKnown {
		return false
	}
	return st.quotaPct <= st.verifierReservePct
}

func (c *BucketQuotaController) decreaseLocked(st *bucketQuotaState, now time.Time) {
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

func (c *BucketQuotaController) prune429sLocked(st *bucketQuotaState, now time.Time) int {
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

func (c *BucketQuotaController) statusLocked(st *bucketQuotaState, now time.Time) BucketStatus {
	frozen := c.isFrozenLocked(st, now)
	reserveActive := c.isVerifierReserveActiveLocked(st, now)
	return BucketStatus{
		BucketID:              st.meta.BucketID,
		Family:                st.meta.Family,
		Unit:                  st.meta.Unit,
		Capacity:              st.meta.Capacity,
		QuotaPct:              st.quotaPct,
		QuotaKnown:            st.quotaKnown,
		ResetAt:               st.resetAt,
		InFlight:              st.inFlight,
		Window:                st.window,
		Frozen:                frozen,
		DisabledAll:           st.disabledAll,
		VerifierReservePct:    st.verifierReservePct,
		VerifierReserveActive: reserveActive,
	}
}

// UpdateFromModels refreshes per-bucket quota, freeze, AIMD low-quota, and
// single-bucket verifier-reserve state from the live Language Server catalog.
func (c *BucketQuotaController) UpdateFromModels(models []lsclient.ModelInfo) {
	if c == nil || len(models) == 0 {
		return
	}
	resolved := ResolveVirtualBuckets(models)
	type agg struct {
		meta          BucketMeta
		anyEnabled    bool
		anyQuotaKnown bool
		minQuota      float64
		resetAt       time.Time
		fallbackReset time.Time
	}
	byBucket := make(map[string]*agg, len(resolved))
	newModelBuckets := make(map[string]string, len(models))
	newLabelBuckets := make(map[string]string, len(models))
	newAliasBuckets := make(map[string]string, len(models)*2)

	for _, m := range models {
		enum := strings.TrimSpace(m.ModelEnum)
		if enum == "" {
			continue
		}
		meta, ok := resolved[enum]
		if !ok {
			continue
		}
		newModelBuckets[strings.ToUpper(enum)] = meta.BucketID
		if lbl := strings.ToLower(strings.TrimSpace(m.Label)); lbl != "" {
			newLabelBuckets[lbl] = meta.BucketID
		}
		if alias := strings.ToLower(strings.TrimSpace(canonicalAliasForModel(m))); alias != "" {
			newAliasBuckets[alias] = meta.BucketID
		}
		for _, h := range m.AliasHints {
			if hl := strings.ToLower(strings.TrimSpace(h)); hl != "" {
				newAliasBuckets[hl] = meta.BucketID
			}
		}

		a := byBucket[meta.BucketID]
		if a == nil {
			a = &agg{meta: meta}
			byBucket[meta.BucketID] = a
		}
		rt := parseModelResetTime(m.ResetTime)
		if !rt.IsZero() && (a.fallbackReset.IsZero() || rt.Before(a.fallbackReset)) {
			a.fallbackReset = rt
		}
		if m.Disabled {
			continue
		}
		a.anyEnabled = true
		if m.QuotaKnown {
			if !a.anyQuotaKnown || m.QuotaPct < a.minQuota {
				a.anyQuotaKnown = true
				a.minQuota = m.QuotaPct
			}
			if !rt.IsZero() && (a.resetAt.IsZero() || rt.Before(a.resetAt)) {
				a.resetAt = rt
			}
		} else if !rt.IsZero() && (a.resetAt.IsZero() || rt.Before(a.resetAt)) {
			a.resetAt = rt
		}
	}

	// Count live enabled buckets per family for single-bucket verifier reserve.
	liveEnabledByFamily := make(map[string]int)
	for _, a := range byBucket {
		if a.anyEnabled && a.meta.Family != "" {
			liveEnabledByFamily[a.meta.Family]++
		}
	}

	reservePct := VerifierReservePct()
	now := c.now()

	c.mu.Lock()
	defer c.mu.Unlock()
	c.models = append([]lsclient.ModelInfo(nil), models...)
	c.modelBuckets = newModelBuckets
	c.labelBuckets = newLabelBuckets
	c.aliasBuckets = newAliasBuckets
	for _, st := range c.buckets {
		st.liveInCatalog = false
	}

	for bid, a := range byBucket {
		st := c.ensureBucketLocked(bid)
		st.meta = a.meta
		st.liveInCatalog = true
		st.disabledAll = !a.anyEnabled
		st.quotaKnown = a.anyQuotaKnown
		st.expired = false
		if a.anyQuotaKnown {
			st.quotaPct = a.minQuota
		} else {
			st.quotaPct = 0
		}
		resetAt := a.resetAt
		if resetAt.IsZero() {
			resetAt = a.fallbackReset
		}
		st.resetAt = resetAt

		if isSingleBucketReserveFamily(a.meta.Family) && liveEnabledByFamily[a.meta.Family] == 1 && a.anyEnabled {
			st.verifierReservePct = reservePct
		} else {
			st.verifierReservePct = 0
		}

		if !a.anyEnabled || (a.anyQuotaKnown && a.minQuota <= aimdFreezeQuotaPct) {
			st.frozen = true
		} else {
			st.frozen = false
		}
		c.checkExpiryLocked(st, now)

		if a.anyEnabled && a.anyQuotaKnown && !st.expired && a.minQuota < aimdLowQuotaPct {
			c.decreaseLocked(st, now)
		}
	}
}

// BucketForModel returns the resolved virtual bucket ID for an enum, alias, or label.
func (c *BucketQuotaController) BucketForModel(enumOrAlias, label string) string {
	q := strings.TrimSpace(enumOrAlias)
	lbl := strings.TrimSpace(label)
	upperQ := strings.ToUpper(q)
	lowQ := strings.ToLower(q)
	lowLabel := strings.ToLower(lbl)

	if c != nil {
		c.mu.Lock()
		if upperQ != "" {
			if bid, ok := c.modelBuckets[upperQ]; ok {
				c.mu.Unlock()
				return bid
			}
		}
		if lowQ != "" {
			if bid, ok := c.aliasBuckets[lowQ]; ok {
				c.mu.Unlock()
				return bid
			}
			if bid, ok := c.labelBuckets[lowQ]; ok {
				c.mu.Unlock()
				return bid
			}
			if _, cLabel, _, _, ok := CanonicalModelSpec(lowQ); ok {
				if bid, ok2 := c.labelBuckets[strings.ToLower(cLabel)]; ok2 {
					c.mu.Unlock()
					return bid
				}
			}
		}
		if lowLabel != "" {
			if bid, ok := c.labelBuckets[lowLabel]; ok {
				c.mu.Unlock()
				return bid
			}
			if bid, ok := c.aliasBuckets[lowLabel]; ok {
				c.mu.Unlock()
				return bid
			}
		}
		c.mu.Unlock()
	}

	enrolled := AutoEnrollModel(lsclient.ModelInfo{ModelEnum: q, Label: lbl})
	key := q
	if key == "" {
		key = lbl
	}
	if key == "" {
		return ""
	}
	return fmt.Sprintf("unmapped:%s:%s", enrolled.family, key)
}

// Status returns a point-in-time BucketStatus snapshot for bucketID.
func (c *BucketQuotaController) Status(bucketID string) (BucketStatus, bool) {
	if c == nil || strings.TrimSpace(bucketID) == "" {
		return BucketStatus{}, false
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	st, ok := c.buckets[strings.TrimSpace(bucketID)]
	if !ok {
		return BucketStatus{}, false
	}
	return c.statusLocked(st, now), true
}

// AllStatuses returns a snapshot copy of all tracked virtual buckets.
func (c *BucketQuotaController) AllStatuses() map[string]BucketStatus {
	if c == nil {
		return map[string]BucketStatus{}
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]BucketStatus, len(c.buckets))
	for bid, st := range c.buckets {
		out[bid] = c.statusLocked(st, now)
	}
	return out
}

// IsBucketFrozen reports whether bucketID is frozen (all disabled or <=2% quota).
func (c *BucketQuotaController) IsBucketFrozen(bucketID string) bool {
	if c == nil || strings.TrimSpace(bucketID) == "" {
		return false
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	st, ok := c.buckets[strings.TrimSpace(bucketID)]
	if !ok {
		return false
	}
	return c.isFrozenLocked(st, now)
}

// IsBucketDegradedQuota reports whether bucketID is frozen or at/below DefaultSoftQuotaFloorPct (15%).
func (c *BucketQuotaController) IsBucketDegradedQuota(bucketID string) bool {
	if c == nil || strings.TrimSpace(bucketID) == "" {
		return false
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	st, ok := c.buckets[strings.TrimSpace(bucketID)]
	if !ok {
		return false
	}
	if c.isFrozenLocked(st, now) {
		return true
	}
	if st.expired || !st.quotaKnown {
		return false
	}
	return st.quotaPct <= DefaultSoftQuotaFloorPct
}

// IsVerifierReserveActive reports whether bucketID's single-bucket verifier
// reserve gate is currently active (quota <= verifierReservePct).
func (c *BucketQuotaController) IsVerifierReserveActive(bucketID string) bool {
	if c == nil || strings.TrimSpace(bucketID) == "" {
		return false
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	st, ok := c.buckets[strings.TrimSpace(bucketID)]
	if !ok {
		return false
	}
	return c.isVerifierReserveActiveLocked(st, now)
}

// TryAcquireForRole reserves one concurrency slot on bucketID for role.
// Non-verifiers are blocked when IsVerifierReserveActive(bucketID) is true;
// verifiers may draw down to the 2% hard freeze floor.
func (c *BucketQuotaController) TryAcquireForRole(bucketID, role string) bool {
	return c.TryAcquireForQuotaClass(bucketID, "", role)
}

// TryAcquireForQuotaClass reserves one concurrency slot on bucketID for quotaClass/role.
func (c *BucketQuotaController) TryAcquireForQuotaClass(bucketID, quotaClass, role string) bool {
	if c == nil || strings.TrimSpace(bucketID) == "" {
		return true
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.ensureBucketLocked(bucketID)
	if c.isFrozenLocked(st, now) {
		return false
	}
	if !UsesVerifierReserve(quotaClass, role) && c.isVerifierReserveActiveLocked(st, now) {
		return false
	}
	if st.inFlight >= st.window {
		return false
	}
	st.inFlight++
	return true
}

// ReleaseBucket releases one in-flight slot on bucketID and updates AIMD window
// and recent 429 history.
func (c *BucketQuotaController) ReleaseBucket(bucketID string, was429 bool) {
	if c == nil || strings.TrimSpace(bucketID) == "" {
		return
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.ensureBucketLocked(bucketID)
	if st.inFlight > 0 {
		st.inFlight--
	}
	if was429 {
		st.recent429s = append(st.recent429s, now)
		c.prune429sLocked(st, now)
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

// RecordBucket429 records a 429 rate-limit event on bucketID within the rolling
// 60s window, applies cooldown-gated AIMD decrease, and returns the recent 429 count.
func (c *BucketQuotaController) RecordBucket429(bucketID string) int {
	if c == nil || strings.TrimSpace(bucketID) == "" {
		return 0
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.ensureBucketLocked(bucketID)
	st.recent429s = append(st.recent429s, now)
	count := c.prune429sLocked(st, now)
	c.decreaseLocked(st, now)
	return count
}

// Recent429Count returns the number of 429s recorded for bucketID in the last 60s.
func (c *BucketQuotaController) Recent429Count(bucketID string) int {
	if c == nil || strings.TrimSpace(bucketID) == "" {
		return 0
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	st, ok := c.buckets[strings.TrimSpace(bucketID)]
	if !ok {
		return 0
	}
	return c.prune429sLocked(st, now)
}

// MarkDeferredBucket marks ready tasks waiting on headroom for bucketID (or all buckets if empty).
func (c *BucketQuotaController) MarkDeferredBucket(bucketID string) {
	if c == nil {
		return
	}
	bid := strings.TrimSpace(bucketID)
	c.mu.Lock()
	defer c.mu.Unlock()
	if bid != "" {
		c.ensureBucketLocked(bid).deferred = true
		return
	}
	for _, st := range c.buckets {
		st.deferred = true
	}
}

// ClearDeferredBucket clears the deferred-waiter flag for bucketID (or all buckets if empty).
func (c *BucketQuotaController) ClearDeferredBucket(bucketID string) {
	if c == nil {
		return
	}
	bid := strings.TrimSpace(bucketID)
	c.mu.Lock()
	defer c.mu.Unlock()
	if bid != "" {
		if st, ok := c.buckets[bid]; ok {
			st.deferred = false
		}
		return
	}
	for _, st := range c.buckets {
		st.deferred = false
	}
}

// HasWaiters reports whether any bucket currently has deferred tasks waiting.
func (c *BucketQuotaController) HasWaiters() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, st := range c.buckets {
		if st.deferred {
			return true
		}
	}
	return false
}

// IsFamilyFrozenForRole returns true when family has >=1 tracked live bucket and
// every bucket in family is frozen or (for non-verifiers) blocked by verifier reserve.
func (c *BucketQuotaController) IsFamilyFrozenForRole(family, role string) bool {
	return c.IsFamilyUnavailableForQuotaClass(family, "", role)
}

// IsFamilyUnavailableForQuotaClass returns true when family has >=1 tracked live bucket and
// every bucket in family is frozen or blocked by verifier reserve for quotaClass/role.
func (c *BucketQuotaController) IsFamilyUnavailableForQuotaClass(family, quotaClass, role string) bool {
	if c == nil {
		return false
	}
	fam := strings.ToLower(strings.TrimSpace(family))
	if fam == "" {
		return false
	}
	now := c.now()
	verifier := UsesVerifierReserve(quotaClass, role)
	c.mu.Lock()
	defer c.mu.Unlock()
	found := false
	for _, st := range c.buckets {
		if !st.liveInCatalog || !strings.EqualFold(st.meta.Family, fam) {
			continue
		}
		found = true
		if !c.isFrozenLocked(st, now) && (verifier || !c.isVerifierReserveActiveLocked(st, now)) {
			return false
		}
	}
	return found
}

// IsFamilyExhausted returns true when family has >=1 tracked live bucket and every
// bucket in family is frozen (<=2% or all disabled), ignoring verifier reserve.
func (c *BucketQuotaController) IsFamilyExhausted(family string) bool {
	if c == nil {
		return false
	}
	fam := strings.ToLower(strings.TrimSpace(family))
	if fam == "" {
		return false
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	found := false
	for _, st := range c.buckets {
		if !st.liveInCatalog || !strings.EqualFold(st.meta.Family, fam) {
			continue
		}
		found = true
		if !c.isFrozenLocked(st, now) {
			return false
		}
	}
	return found
}

// ResetAt returns the parsed reset timestamp for bucketID (zero if unknown or expired).
func (c *BucketQuotaController) ResetAt(bucketID string) time.Time {
	if c == nil || strings.TrimSpace(bucketID) == "" {
		return time.Time{}
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	st, ok := c.buckets[strings.TrimSpace(bucketID)]
	if !ok {
		return time.Time{}
	}
	c.checkExpiryLocked(st, now)
	return st.resetAt
}

// ModelsSnapshot returns a copy of the latest model catalog passed to UpdateFromModels.
func (c *BucketQuotaController) ModelsSnapshot() []lsclient.ModelInfo {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.models) == 0 {
		return nil
	}
	return append([]lsclient.ModelInfo(nil), c.models...)
}

// ============================================================================
// Unified Multi-Bucket Cascade Resolver (Op A / B / C / D + 3P Google Fallback)
// ============================================================================

// CascadeRequest captures all inputs to the unified model cascade resolver.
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

// CascadeDecision is the structured output of ResolveModelWithCascade.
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
		if bc != nil {
			now = bc.now()
		} else {
			now = time.Now()
		}
	}
	metaMap := ResolveVirtualBuckets(models)
	ctx := &cascadeEvalContext{
		models:     models,
		byEnum:     make(map[string]lsclient.ModelInfo, len(models)),
		bucketMeta: metaMap,
		buckets:    make(map[string]*cascadeBucketView),
		now:        now,
		cong:       cong,
	}

	for _, m := range models {
		enum := strings.TrimSpace(m.ModelEnum)
		if enum == "" {
			continue
		}
		upper := strings.ToUpper(enum)
		ctx.byEnum[upper] = m
		meta, ok := metaMap[enum]
		if !ok {
			continue
		}
		if strings.EqualFold(meta.Family, "anthropic") {
			ctx.has3PCatalog = true
			if !m.Disabled {
				ctx.live3PCount++
			}
		}
		bv := ctx.buckets[meta.BucketID]
		if bv == nil {
			bv = &cascadeBucketView{meta: meta}
			ctx.buckets[meta.BucketID] = bv
		}
		rt := parseModelResetTime(m.ResetTime)
		if !m.Disabled {
			bv.anyEnabled = true
			if m.QuotaKnown {
				if !bv.quotaKnown || m.QuotaPct < bv.quotaPct {
					bv.quotaKnown = true
					bv.quotaPct = m.QuotaPct
				}
			}
			if !rt.IsZero() && (bv.resetAt.IsZero() || rt.Before(bv.resetAt)) {
				bv.resetAt = rt
			}
		} else if !rt.IsZero() && bv.resetAt.IsZero() {
			bv.resetAt = rt
		}
	}

	liveEnabledByFamily := make(map[string]int)
	for _, bv := range ctx.buckets {
		if bv.anyEnabled && bv.meta.Family != "" {
			liveEnabledByFamily[bv.meta.Family]++
		}
	}
	reservePct := VerifierReservePct()
	for bid, bv := range ctx.buckets {
		bv.disabledAll = !bv.anyEnabled
		expired := !bv.disabledAll && !bv.resetAt.IsZero() && !now.Before(bv.resetAt)
		if expired {
			bv.expired = true
			bv.resetAt = time.Time{}
			bv.quotaKnown = false
		}
		if bv.disabledAll || (!bv.expired && bv.quotaKnown && bv.quotaPct <= DefaultHardQuotaFloorPct) {
			bv.frozen = true
		}
		if isSingleBucketReserveFamily(bv.meta.Family) && liveEnabledByFamily[bv.meta.Family] == 1 && bv.anyEnabled {
			bv.verifierReservePct = reservePct
			if !bv.expired && bv.quotaKnown && bv.quotaPct <= reservePct {
				bv.verifierReserveActive = true
			}
		}
		if bc != nil {
			bv.recent429s = bc.Recent429Count(bid)
		}
	}
	return ctx
}

func (e *cascadeEvalContext) modelByEnum(enum string) (lsclient.ModelInfo, bool) {
	m, ok := e.byEnum[strings.ToUpper(strings.TrimSpace(enum))]
	return m, ok
}

func (e *cascadeEvalContext) bucketOfModel(m lsclient.ModelInfo) *cascadeBucketView {
	if meta, ok := e.bucketMeta[strings.TrimSpace(m.ModelEnum)]; ok {
		if bv, ok2 := e.buckets[meta.BucketID]; ok2 {
			return bv
		}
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

func (e *cascadeEvalContext) allCheckpointDisabled(checkpoint string) bool {
	found := false
	for _, m := range e.models {
		if InferModelCheckpoint(m.Label, m.ModelEnum, "") == checkpoint {
			found = true
			if !m.Disabled {
				return false
			}
		}
	}
	return found
}

func (e *cascadeEvalContext) isBucketFrozenForFloor(bv *cascadeBucketView, floorPct float64) bool {
	if bv == nil {
		return false
	}
	if bv.disabledAll || bv.frozen {
		return true
	}
	if !bv.expired && bv.quotaKnown && bv.quotaPct <= floorPct {
		return true
	}
	return false
}

func (e *cascadeEvalContext) isModelAvailable(m lsclient.ModelInfo, role string, floorPct float64, requireAboveSoft bool, overflowOnly bool) bool {
	return e.isModelAvailableForQuotaClass(m, "", role, floorPct, requireAboveSoft, overflowOnly)
}

func (e *cascadeEvalContext) isModelAvailableForQuotaClass(m lsclient.ModelInfo, quotaClass, role string, floorPct float64, requireAboveSoft bool, overflowOnly bool) bool {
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

func modelMatchesCatalogEntry(m lsclient.ModelInfo, entry modelCatalogEntry) bool {
	if strings.EqualFold(strings.TrimSpace(m.Label), entry.label) {
		return true
	}
	if entry.checkpoint == "flash-lite" {
		return isLiteModel(m)
	}
	cp := InferModelCheckpoint(m.Label, m.ModelEnum, "")
	if cp != entry.checkpoint {
		return false
	}
	wantEff := extractEffortLevel(entry.label)
	gotEff := extractEffortLevel(m.Label)
	return wantEff != "" && gotEff == wantEff
}

func matchModelInCatalog(models []lsclient.ModelInfo, query string) (lsclient.ModelInfo, string, bool) {
	q := strings.TrimSpace(query)
	if q == "" {
		return lsclient.ModelInfo{}, "", false
	}
	// 1. Direct enum match.
	for _, m := range models {
		if strings.EqualFold(strings.TrimSpace(m.ModelEnum), q) {
			return m, canonicalAliasForModel(m), true
		}
	}
	// 2. Exact label match.
	for _, m := range models {
		if strings.EqualFold(strings.TrimSpace(m.Label), q) {
			return m, canonicalAliasForModel(m), true
		}
	}
	// 3. Exact AliasHints match.
	qLow := strings.ToLower(q)
	for _, m := range models {
		for _, h := range m.AliasHints {
			if strings.EqualFold(strings.TrimSpace(h), qLow) {
				return m, canonicalAliasForModel(m), true
			}
		}
	}
	// 4. Canonical public catalog entry match (exact label or checkpoint+effort token match).
	if entry, ok := lookupCatalogEntry(qLow); ok {
		if entry.checkpoint == "flash-lite" && IsLiteCascadeQuery(qLow) {
			if best, found := selectRankedLiteModel(models, -1, true, false); found {
				return best, "flash-lite", true
			}
			if best, found := selectRankedLiteModel(models, -1, false, false); found {
				return best, "flash-lite", true
			}
		}
		var firstDisabled lsclient.ModelInfo
		hasDisabled := false
		for _, m := range models {
			if modelMatchesCatalogEntry(m, entry) {
				if !m.Disabled {
					return m, canonicalAliasForModel(m), true
				}
				if !hasDisabled {
					firstDisabled = m
					hasDisabled = true
				}
			}
		}
		if hasDisabled {
			return firstDisabled, canonicalAliasForModel(firstDisabled), true
		}
	}
	// 5. Case-insensitive label substring match.
	for _, m := range models {
		if strings.Contains(strings.ToLower(m.Label), qLow) {
			return m, canonicalAliasForModel(m), true
		}
	}
	return lsclient.ModelInfo{}, "", false
}

func (e *cascadeEvalContext) modelByAliasOrEnum(ref string) (lsclient.ModelInfo, string, bool) {
	if m, ok := e.modelByEnum(ref); ok {
		return m, canonicalAliasForModel(m), true
	}
	return matchModelInCatalog(e.models, ref)
}

func decisionFromModel(e *cascadeEvalContext, m lsclient.ModelInfo, alias, operator string, cascaded, fallbackFrom3P bool, warning, note string) CascadeDecision {
	if alias == "" {
		alias = canonicalAliasForModel(m)
	}
	enrolled := AutoEnrollModel(m)
	bid := ""
	if e != nil {
		if meta, ok := e.bucketMeta[strings.TrimSpace(m.ModelEnum)]; ok {
			bid = meta.BucketID
		}
	}
	if bid == "" {
		if strings.TrimSpace(m.BucketID) != "" {
			bid = strings.TrimSpace(m.BucketID)
		} else if m.ModelEnum != "" {
			bid = fmt.Sprintf("unmapped:%s:%s", enrolled.family, m.ModelEnum)
		}
	}
	return CascadeDecision{
		Resolved: lsclient.ResolvedModel{
			Enum:    m.ModelEnum,
			Label:   m.Label,
			Warning: warning,
		},
		Alias:          alias,
		BucketID:       bid,
		Family:         enrolled.family,
		Checkpoint:     InferModelCheckpoint(m.Label, m.ModelEnum, alias),
		Operator:       operator,
		Cascaded:       cascaded,
		FallbackFrom3P: fallbackFrom3P,
		Warning:        warning,
		Note:           note,
	}
}

func makeAvoidCheckpointSet(avoid []string) map[string]bool {
	set := make(map[string]bool, len(avoid))
	for _, c := range avoid {
		norm := strings.ToLower(strings.TrimSpace(c))
		if norm == "" {
			continue
		}
		set[norm] = true
		if cp := InferModelCheckpoint(norm, norm, norm); cp != "other" {
			set[cp] = true
		}
	}
	return set
}

// GoogleFallbackFor3P selects the best healthy equivalent-rank Google model when
// 3P (Anthropic) quota is exhausted (<=2%) or all 3P variants are disabled.
// Strongly prefers candidates whose InferModelCheckpoint is NOT in avoidCheckpoints.
func GoogleFallbackFor3P(rank int, avoidCheckpoints []string, models []lsclient.ModelInfo, bc *BucketQuotaController, cong CongestionSnapshot) (lsclient.ResolvedModel, string, bool) {
	avoid := makeAvoidCheckpointSet(avoidCheckpoints)
	rankPools := map[int][]string{
		2: {"hydrogen-medium", "neon-low", "carbon-low", "hydrogen-low"},
		3: {"hydrogen-high", "neon-high", "carbon-high", "argon-high", "neon-medium", "carbon-medium"},
		4: {"neon-xhigh", "carbon-xhigh", "hydrogen-xhigh", "argon-high"},
	}
	targetRank := rank
	if targetRank <= 2 {
		targetRank = 2
	} else if targetRank >= 4 {
		targetRank = 4
	}
	primaryAliases := rankPools[targetRank]
	var backupAliases []string
	switch targetRank {
	case 2:
		backupAliases = append(backupAliases, rankPools[3]...)
		backupAliases = append(backupAliases, rankPools[4]...)
		backupAliases = append(backupAliases, "flash-lite")
	case 3:
		backupAliases = append(backupAliases, rankPools[4]...)
		backupAliases = append(backupAliases, rankPools[2]...)
	default:
		backupAliases = append(backupAliases, rankPools[3]...)
		backupAliases = append(backupAliases, rankPools[2]...)
	}

	if len(models) == 0 {
		for _, wantAvoidFree := range []bool{true, false} {
			for _, alias := range primaryAliases {
				_, label, _, _, ok := CanonicalModelSpec(alias)
				if !ok {
					continue
				}
				cp := InferModelCheckpoint(label, "", alias)
				if wantAvoidFree && avoid[cp] {
					continue
				}
				return lsclient.ResolvedModel{Enum: "", Label: label}, alias, true
			}
		}
		return lsclient.ResolvedModel{}, "", false
	}

	now := time.Now()
	if bc != nil {
		now = bc.now()
	}
	eval := buildCascadeEvalContext(models, bc, cong, now)

	pickFrom := func(aliases []string, requireNonAvoided, requireNonDegraded bool) (lsclient.ResolvedModel, string, bool) {
		var best lsclient.ModelInfo
		bestAlias := ""
		bestScore := -1e9
		found := false
		for idx, alias := range aliases {
			m, matchedAlias, ok := eval.modelByAliasOrEnum(alias)
			if !ok || m.Disabled {
				continue
			}
			bv := eval.bucketOfModel(m)
			if bv != nil && (bv.frozen || bv.disabledAll || bv.recent429s >= 2) {
				continue
			}
			cp := InferModelCheckpoint(m.Label, m.ModelEnum, matchedAlias)
			if requireNonAvoided && avoid[cp] {
				continue
			}
			degraded := cong.IsDegraded(m.ModelEnum, m.Label)
			if requireNonDegraded && degraded {
				continue
			}
			quota := 100.0
			if bv != nil && !bv.expired && bv.quotaKnown {
				quota = bv.quotaPct
			}
			score := quota - float64(idx)*5.0
			if InferModelCostRank(m.Label, m.ModelEnum, matchedAlias) == targetRank {
				score += 25.0
			}
			if bv != nil && strings.EqualFold(bv.meta.Unit, "WTU") && quota <= DefaultSoftQuotaFloorPct {
				score -= 20.0
			}
			if !found || score > bestScore {
				best = m
				bestAlias = matchedAlias
				bestScore = score
				found = true
			}
		}
		if found {
			return lsclient.ResolvedModel{Enum: best.ModelEnum, Label: best.Label}, bestAlias, true
		}
		return lsclient.ResolvedModel{}, "", false
	}

	// Pass 1: same-rank, checkpoint-diverse, non-degraded.
	if res, alias, ok := pickFrom(primaryAliases, true, true); ok {
		return res, alias, true
	}
	// Pass 2: same-rank, checkpoint-diverse (even if degraded).
	if res, alias, ok := pickFrom(primaryAliases, true, false); ok {
		return res, alias, true
	}
	// Pass 3: same-rank, non-degraded (accepting avoided checkpoint if no diverse peer exists).
	if res, alias, ok := pickFrom(primaryAliases, false, true); ok {
		return res, alias, true
	}
	// Pass 4: adjacent-rank Google models, checkpoint-diverse, non-degraded.
	if res, alias, ok := pickFrom(backupAliases, true, true); ok {
		return res, alias, true
	}
	// Pass 5: same-rank any enabled unfrozen.
	if res, alias, ok := pickFrom(primaryAliases, false, false); ok {
		return res, alias, true
	}
	// Pass 6: adjacent-rank any enabled unfrozen.
	if res, alias, ok := pickFrom(backupAliases, false, false); ok {
		return res, alias, true
	}
	return lsclient.ResolvedModel{}, "", false
}

type cascadeRung struct {
	ref          string // public alias or explicit enum
	overflowOnly bool
}

type cascadeProfile struct {
	name          string
	primaryRef    string
	primaryAlias  string
	hardFloorPct  float64
	opARungs      []cascadeRung
	opCRungs      []cascadeRung
	isTrivial     bool
	isAnthropic   bool
	scoreEligible bool
}

func prependRung(primRef string, rungs []cascadeRung) []cascadeRung {
	pr := strings.TrimSpace(primRef)
	if pr == "" {
		return rungs
	}
	out := make([]cascadeRung, 0, len(rungs)+1)
	out = append(out, cascadeRung{ref: pr})
	for _, r := range rungs {
		if strings.EqualFold(r.ref, pr) {
			continue
		}
		out = append(out, r)
	}
	return out
}

func resolveCascadeProfile(req CascadeRequest, eval *cascadeEvalContext, isAuto bool, effectiveTier string) cascadeProfile {
	role := strings.TrimSpace(req.Role)
	qc := EffectiveQuotaClass(req.QuotaClass, role)
	verifier := qc == QuotaClassVerifier
	orchestrator := strings.EqualFold(role, "orchestrator")
	requested := strings.TrimSpace(req.Requested)

	if effectiveTier == "" && isAuto {
		switch qc {
		case QuotaClassTrivial:
			effectiveTier = CostTierTrivial
		case QuotaClassStandard:
			effectiveTier = CostTierStandard
		case QuotaClassComplex:
			effectiveTier = CostTierComplex
		case QuotaClassCritical:
			effectiveTier = CostTierCritical
		}
	}

	var reqAlias, reqRef, reqFam string
	if !isAuto && requested != "" {
		if m, alias, ok := matchModelInCatalog(eval.models, requested); ok {
			reqRef = m.ModelEnum
			reqAlias = alias
			reqFam = AutoEnrollModel(m).family
		} else if _, _, cFam, _, ok := CanonicalModelSpec(requested); ok {
			reqAlias = canonicalAliasForQuery(requested)
			reqRef = reqAlias
			reqFam = cFam
		} else {
			reqAlias = requested
			reqRef = requested
			reqFam = inferModelFamily(requested, requested, requested)
		}
	}

	// 1. Trivial / logical Flash Lite cascade.
	if IsLiteCascadeQuery(requested) || (!verifier && isAuto && effectiveTier == CostTierTrivial) {
		floorPct := LiteQuotaFloorPct()
		primRef := "flash-lite"
		if best, ok := SelectHighestLiteModel(eval.models, floorPct); ok {
			primRef = best.ModelEnum
		} else if best, ok := selectRankedLiteModel(eval.models, -1, true, false); ok {
			// Preserve primary selection when lite bucket has expired reset window.
			primRef = best.ModelEnum
		} else if best, ok := selectRankedLiteModel(eval.models, -1, false, false); ok {
			primRef = best.ModelEnum
		}
		opA := []cascadeRung{
			{ref: primRef},
			{ref: "flash-next"},
			{ref: "hydrogen-low"},
			{ref: "hydrogen-medium"},
			{ref: "hydrogen-high"},
		}
		opC := []cascadeRung{
			{ref: "flash-next"},
			{ref: "hydrogen-low"},
			{ref: "hydrogen-medium"},
			{ref: "hydrogen-high"},
		}
		if req.AllowWTUForTrivial {
			opA = append(opA,
				cascadeRung{ref: "neon-low"},
				cascadeRung{ref: "opus-low", overflowOnly: true},
			)
			opC = append(opC,
				cascadeRung{ref: "neon-low"},
				cascadeRung{ref: "opus-low", overflowOnly: true},
			)
		}
		return cascadeProfile{
			name:          "trivial",
			primaryRef:    primRef,
			primaryAlias:  "flash-lite",
			hardFloorPct:  floorPct,
			opARungs:      opA,
			opCRungs:      opC,
			isTrivial:     true,
			scoreEligible: false,
		}
	}

	// 2. Verifier profiles (google-verifier vs anthropic-verifier).
	if verifier {
		if reqFam == "google" {
			primRef := reqRef
			primAlias := reqAlias
			if primRef == "" {
				primRef = "hydrogen-high"
				primAlias = "hydrogen-high"
			}
			opA := prependRung(primAlias, []cascadeRung{
				{ref: "hydrogen-high"},
				{ref: "neon-high"},
				{ref: "carbon-high"},
				{ref: "argon-high"},
				{ref: "neon-xhigh"},
			})
			opC := []cascadeRung{
				{ref: "neon-high"},
				{ref: "carbon-high"},
				{ref: "argon-high"},
				{ref: "neon-xhigh"},
				{ref: "carbon-xhigh"},
				{ref: "hydrogen-xhigh"},
				{ref: "hydrogen-high"},
			}
			return cascadeProfile{
				name:          "google-verifier",
				primaryRef:    primRef,
				primaryAlias:  primAlias,
				hardFloorPct:  DefaultHardQuotaFloorPct,
				opARungs:      opA,
				opCRungs:      opC,
				scoreEligible: true,
			}
		}
		// Default verifier / anthropic-verifier.
		primRef := reqRef
		primAlias := reqAlias
		if primRef == "" {
			primRef = "opus-high"
			primAlias = "opus-high"
		}
		return cascadeProfile{
			name:          "anthropic-verifier",
			primaryRef:    primRef,
			primaryAlias:  primAlias,
			hardFloorPct:  DefaultHardQuotaFloorPct,
			opARungs:      []cascadeRung{{ref: primRef}},
			opCRungs:      anthropicCongestionPeers(primAlias),
			isAnthropic:   true,
			scoreEligible: false,
		}
	}

	// 3. 3P worker profile (Anthropic requested with AllowSpillover).
	if reqFam == "anthropic" {
		primRef := reqRef
		primAlias := reqAlias
		if primRef == "" {
			primRef = "opus-high"
			primAlias = "opus-high"
		}
		return cascadeProfile{
			name:          "3p-worker",
			primaryRef:    primRef,
			primaryAlias:  primAlias,
			hardFloorPct:  DefaultHardQuotaFloorPct,
			opARungs:      []cascadeRung{{ref: primRef}},
			opCRungs:      anthropicCongestionPeers(primAlias),
			isAnthropic:   true,
			scoreEligible: false,
		}
	}

	// 4. Critical / Orchestrator worker profile.
	if orchestrator || effectiveTier == CostTierCritical {
		primRef := reqRef
		primAlias := reqAlias
		if primRef == "" {
			primRef = "neon-xhigh"
			primAlias = "neon-xhigh"
		}
		opA := prependRung(primAlias, []cascadeRung{
			{ref: "neon-xhigh"},
			{ref: "carbon-xhigh"},
			{ref: "hydrogen-xhigh"},
			{ref: "argon-high"},
			{ref: "opus-high", overflowOnly: true},
		})
		opC := []cascadeRung{
			{ref: "carbon-xhigh"},
			{ref: "hydrogen-xhigh"},
			{ref: "neon-xhigh"},
			{ref: "argon-high"},
			{ref: "opus-high", overflowOnly: true},
			{ref: "sonnet-max", overflowOnly: true},
		}
		return cascadeProfile{
			name:          "critical",
			primaryRef:    primRef,
			primaryAlias:  primAlias,
			hardFloorPct:  DefaultHardQuotaFloorPct,
			opARungs:      opA,
			opCRungs:      opC,
			scoreEligible: true,
		}
	}

	// 5. Standard worker profile.
	if (isAuto && effectiveTier == CostTierStandard) ||
		reqAlias == "flash-next" ||
		reqAlias == "hydrogen-medium" ||
		reqAlias == "hydrogen-low" ||
		reqAlias == "neon-low" ||
		reqAlias == "carbon-low" {
		primRef := reqRef
		primAlias := reqAlias
		if primRef == "" {
			if len(eval.models) == 0 {
				primRef = "flash-next"
				primAlias = "flash-next"
			} else if fn, _, ok := eval.modelByAliasOrEnum("flash-next"); ok && !fn.Disabled {
				primRef = fn.ModelEnum
				primAlias = "flash-next"
			} else {
				primRef = "hydrogen-medium"
				primAlias = "hydrogen-medium"
			}
		}
		opA := prependRung(primAlias, []cascadeRung{
			{ref: "flash-next"},
			{ref: "hydrogen-medium"},
			{ref: "neon-low"},
			{ref: "carbon-low"},
			{ref: "opus-low", overflowOnly: true},
		})
		opC := []cascadeRung{
			{ref: "flash-next"},
			{ref: "neon-low"},
			{ref: "carbon-low"},
			{ref: "hydrogen-medium"},
			{ref: "hydrogen-low"},
			{ref: "opus-low", overflowOnly: true},
			{ref: "sonnet-low", overflowOnly: true},
		}
		return cascadeProfile{
			name:          "standard",
			primaryRef:    primRef,
			primaryAlias:  primAlias,
			hardFloorPct:  DefaultHardQuotaFloorPct,
			opARungs:      opA,
			opCRungs:      opC,
			scoreEligible: true,
		}
	}

	// 6. Complex-wide worker profile (width >= 6 or Rank 3 Google alias requested).
	if (isAuto && req.WorkerWidth >= 6) ||
		reqAlias == "hydrogen-high" ||
		reqAlias == "neon-medium" ||
		reqAlias == "neon-high" ||
		reqAlias == "argon-high" ||
		reqAlias == "carbon-medium" ||
		reqAlias == "carbon-high" {
		primRef := reqRef
		primAlias := reqAlias
		if primRef == "" {
			primRef = "hydrogen-high"
			primAlias = "hydrogen-high"
		}
		opA := prependRung(primAlias, []cascadeRung{
			{ref: "hydrogen-high"},
			{ref: "neon-medium"},
			{ref: "argon-high"},
			{ref: "carbon-medium"},
			{ref: "opus-medium", overflowOnly: true},
		})
		opC := []cascadeRung{
			{ref: "neon-medium"},
			{ref: "argon-high"},
			{ref: "carbon-medium"},
			{ref: "hydrogen-high"},
			{ref: "neon-high"},
			{ref: "carbon-high"},
			{ref: "opus-medium", overflowOnly: true},
			{ref: "sonnet-high", overflowOnly: true},
			{ref: "sonnet-medium", overflowOnly: true},
		}
		return cascadeProfile{
			name:          "complex-wide",
			primaryRef:    primRef,
			primaryAlias:  primAlias,
			hardFloorPct:  DefaultHardQuotaFloorPct,
			opARungs:      opA,
			opCRungs:      opC,
			scoreEligible: true,
		}
	}

	// 7. Complex-deep worker profile (width <= 5 or Rank 4 Google alias requested).
	primRef := reqRef
	primAlias := reqAlias
	if primRef == "" {
		primRef = "neon-xhigh"
		primAlias = "neon-xhigh"
	}
	opA := prependRung(primAlias, []cascadeRung{
		{ref: "neon-xhigh"},
		{ref: "carbon-xhigh"},
		{ref: "hydrogen-xhigh"},
		{ref: "opus-high", overflowOnly: true},
	})
	opC := []cascadeRung{
		{ref: "carbon-xhigh"},
		{ref: "hydrogen-xhigh"},
		{ref: "neon-xhigh"},
		{ref: "argon-high"},
		{ref: "opus-high", overflowOnly: true},
		{ref: "sonnet-max", overflowOnly: true},
	}
	return cascadeProfile{
		name:          "complex-deep",
		primaryRef:    primRef,
		primaryAlias:  primAlias,
		hardFloorPct:  DefaultHardQuotaFloorPct,
		opARungs:      opA,
		opCRungs:      opC,
		scoreEligible: true,
	}
}

func anthropicCongestionPeers(primAlias string) []cascadeRung {
	switch strings.ToLower(strings.TrimSpace(primAlias)) {
	case "opus-low":
		return []cascadeRung{{ref: "sonnet-low"}}
	case "opus-medium":
		return []cascadeRung{{ref: "sonnet-medium"}, {ref: "sonnet-high"}}
	case "opus-high":
		return []cascadeRung{{ref: "sonnet-high"}, {ref: "sonnet-max"}}
	case "opus-max":
		return []cascadeRung{{ref: "sonnet-max"}, {ref: "sonnet-high"}}
	case "sonnet-low":
		return []cascadeRung{{ref: "opus-low"}}
	case "sonnet-medium", "sonnet-high":
		return []cascadeRung{{ref: "opus-medium"}, {ref: "opus-high"}}
	case "sonnet-max":
		return []cascadeRung{{ref: "opus-high"}, {ref: "opus-max"}}
	default:
		return []cascadeRung{{ref: "sonnet-high"}, {ref: "sonnet-max"}, {ref: "opus-high"}}
	}
}

// opDSubstitutes returns the ordered same-canonical-model substitution chain
// when the primary variant is Disabled while its bucket still has headroom.
func opDSubstitutes(alias string) []string {
	switch strings.ToLower(strings.TrimSpace(alias)) {
	case "hydrogen-low":
		return []string{"hydrogen-medium", "hydrogen-high"}
	case "hydrogen-medium":
		return []string{"hydrogen-high", "hydrogen-low"}
	case "hydrogen-high":
		return []string{"hydrogen-medium", "hydrogen-xhigh", "hydrogen-low"}
	case "hydrogen-xhigh":
		return []string{"hydrogen-high", "hydrogen-medium"}
	case "neon-xhigh":
		return []string{"neon-high", "neon-medium", "neon-low"}
	case "neon-high":
		return []string{"neon-medium", "neon-low", "neon-xhigh"}
	case "neon-medium":
		return []string{"neon-low", "neon-high"}
	case "neon-low":
		return []string{"neon-medium", "neon-high"}
	case "carbon-xhigh":
		return []string{"carbon-high", "carbon-medium", "carbon-low"}
	case "carbon-high":
		return []string{"carbon-medium", "carbon-low", "carbon-xhigh"}
	case "carbon-medium":
		return []string{"carbon-low", "carbon-high"}
	case "carbon-low":
		return []string{"carbon-medium", "carbon-high"}
	case "opus-max":
		return []string{"opus-high", "opus-medium", "opus-low"}
	case "opus-high":
		return []string{"opus-medium", "opus-low", "opus-max"}
	case "opus-medium":
		return []string{"opus-low", "opus-high"}
	case "opus-low":
		return []string{"opus-medium", "opus-high"}
	case "sonnet-max":
		return []string{"sonnet-high", "sonnet-medium", "sonnet-low"}
	case "sonnet-high":
		return []string{"sonnet-medium", "sonnet-low", "sonnet-max"}
	case "sonnet-medium":
		return []string{"sonnet-low", "sonnet-high"}
	case "sonnet-low":
		return []string{"sonnet-medium", "sonnet-high"}
	default:
		return nil
	}
}

func crossModelAnthropicOutageFallbacks(alias string) []string {
	switch strings.ToLower(strings.TrimSpace(alias)) {
	case "opus-low":
		return []string{"sonnet-low", "sonnet-medium", "sonnet-high"}
	case "opus-medium":
		return []string{"sonnet-medium", "sonnet-high", "sonnet-low"}
	case "opus-high":
		return []string{"sonnet-high", "sonnet-max", "sonnet-medium", "sonnet-low"}
	case "opus-max":
		return []string{"sonnet-max", "sonnet-high", "sonnet-medium", "sonnet-low"}
	case "sonnet-low":
		return []string{"opus-low", "opus-medium", "opus-high"}
	case "sonnet-medium":
		return []string{"opus-medium", "opus-low", "opus-high"}
	case "sonnet-high":
		return []string{"opus-medium", "opus-high", "opus-low"}
	case "sonnet-max":
		return []string{"opus-high", "opus-max", "opus-medium", "opus-low"}
	default:
		return nil
	}
}

// opBThrottleChain steps effort down within the same canonical model (max->xhigh->high->medium->low)
// for WTU soft-throttling in (2%, 15%].
func opBThrottleChain(alias string) []string {
	switch strings.ToLower(strings.TrimSpace(alias)) {
	case "hydrogen-xhigh":
		return []string{"hydrogen-high", "hydrogen-medium", "hydrogen-low"}
	case "hydrogen-high":
		return []string{"hydrogen-medium", "hydrogen-low"}
	case "hydrogen-medium":
		return []string{"hydrogen-low"}
	case "neon-xhigh":
		return []string{"neon-high", "neon-medium", "neon-low"}
	case "neon-high":
		return []string{"neon-medium", "neon-low"}
	case "neon-medium":
		return []string{"neon-low"}
	case "carbon-xhigh":
		return []string{"carbon-high", "carbon-medium", "carbon-low"}
	case "carbon-high":
		return []string{"carbon-medium", "carbon-low"}
	case "carbon-medium":
		return []string{"carbon-low"}
	case "opus-max":
		return []string{"opus-high", "opus-medium", "opus-low"}
	case "opus-high":
		return []string{"opus-medium", "opus-low"}
	case "opus-medium":
		return []string{"opus-low"}
	case "sonnet-max":
		return []string{"sonnet-high", "sonnet-medium", "sonnet-low"}
	case "sonnet-high":
		return []string{"sonnet-medium", "sonnet-low"}
	case "sonnet-medium":
		return []string{"sonnet-low"}
	default:
		return nil
	}
}

func fullBucketTasks(e *cascadeEvalContext, m lsclient.ModelInfo, req CascadeRequest) float64 {
	bv := e.bucketOfModel(m)
	if bv == nil {
		return 1000.0
	}
	isWTU := strings.EqualFold(bv.meta.Unit, "WTU")
	capVal := bv.meta.Capacity
	if capVal <= 0 {
		// Capacity-optional normalized baseline when host LS does not advertise capacity.
		if isWTU && req.EstCtxTokens > 125000 {
			return 1000.0 * (250000.0 / (float64(req.EstCtxTokens) * 2.0))
		}
		return 1000.0
	}
	if isWTU {
		baseTokens := 250000.0
		if req.EstCtxTokens > 0 {
			if scaled := float64(req.EstCtxTokens) * 2.0; scaled > baseTokens {
				baseTokens = scaled
			}
		}
		return capVal / baseTokens
	}
	return capVal / DefaultEstCallsPerTask
}

func scoreCascadeCandidate(e *cascadeEvalContext, m lsclient.ModelInfo, rungIdx int, req CascadeRequest, primFullTasks float64, primBid string) float64 {
	bv := e.bucketOfModel(m)
	burnUrgency := 0.0
	isWTU := false
	candBid := ""
	candFullTasks := fullBucketTasks(e, m, req)
	if bv != nil {
		candBid = bv.meta.BucketID
		isWTU = strings.EqualFold(bv.meta.Unit, "WTU")
		pct := 100.0
		if !bv.expired && bv.quotaKnown {
			pct = bv.quotaPct
		}
		remainingTasks := (pct / 100.0) * candFullTasks
		hoursToReset := 10.0
		if !bv.resetAt.IsZero() {
			h := bv.resetAt.Sub(e.now).Hours()
			if h < 0.25 {
				h = 0.25
			} else if h > 20.0 {
				h = 20.0
			}
			hoursToReset = h
		}
		tasksPerHour := remainingTasks / hoursToReset
		reserveFactor := (remainingTasks - DefaultMinReserveTasks) / DefaultMinReserveTasks
		if reserveFactor < 0 {
			reserveFactor = 0
		} else if reserveFactor > 1 {
			reserveFactor = 1
		}
		u := math.Log1p(tasksPerHour)
		if u > DefaultUrgencyCap {
			u = DefaultUrgencyCap
		}
		burnUrgency = u * reserveFactor
	}

	// Tier-fit penalty keeps rank-0 primary selected when comfortably healthy,
	// while smoothly promoting abundant/fast-resetting peers as primary drains.
	tierFitPenalty := 0.0
	if rungIdx == 1 {
		if isFlashTrustBucket(primBid) && isFlashTrustBucket(candBid) && !strings.EqualFold(primBid, candBid) {
			tierFitPenalty = DefaultFlashTrustPeerPenalty
		} else {
			tierFitPenalty = 0.95
		}
	} else if rungIdx >= 2 {
		tierFitPenalty = 1.60 + float64(rungIdx-2)*0.45
	}
	if rungIdx > 0 && primFullTasks > 0 && candFullTasks > primFullTasks {
		tierFitPenalty += math.Log(candFullTasks / primFullTasks)
	}

	wtuPenalty := 0.0
	if isWTU {
		if req.WorkerWidth >= 6 {
			wtuPenalty += 0.60
		}
		if req.EstCtxTokens >= 64000 {
			scale := float64(req.EstCtxTokens) / 128000.0
			if scale > 1.5 {
				scale = 1.5
			}
			wtuPenalty += 0.40 * scale
		}
		if rungIdx > 0 {
			wtuPenalty += 0.15
		}
	}

	congPenalty := e.cong.Penalty(m.ModelEnum, m.Label)
	return burnUrgency - tierFitPenalty - wtuPenalty - congPenalty
}

func selectBestFlashTrustPair(eval *cascadeEvalContext, req CascadeRequest, aliases []string, requireAboveSoft bool) (lsclient.ModelInfo, string, bool) {
	if eval == nil || len(aliases) == 0 {
		return lsclient.ModelInfo{}, "", false
	}
	var primFull float64
	primBid := ""
	for _, al := range aliases {
		if m, _, ok := eval.modelByAliasOrEnum(al); ok {
			if bv := eval.bucketOfModel(m); bv != nil && isFlashTrustBucket(bv.meta.BucketID) {
				primFull = fullBucketTasks(eval, m, req)
				primBid = bv.meta.BucketID
				break
			}
		}
	}
	var best lsclient.ModelInfo
	bestAlias := ""
	bestScore := -1e9
	found := false
	for _, al := range aliases {
		m, matched, ok := eval.modelByAliasOrEnum(al)
		if !ok || m.Disabled {
			continue
		}
		bv := eval.bucketOfModel(m)
		if bv == nil || !isFlashTrustBucket(bv.meta.BucketID) {
			continue
		}
		if !eval.isModelAvailableForQuotaClass(m, req.QuotaClass, req.Role, DefaultHardQuotaFloorPct, requireAboveSoft, false) {
			continue
		}
		if req.Congestion.IsDegraded(m.ModelEnum, m.Label) {
			continue
		}
		score := scoreCascadeCandidate(eval, m, 0, req, primFull, primBid)
		if !found || score > bestScore {
			best = m
			bestAlias = nonEmptyCascade(matched, al)
			bestScore = score
			found = true
		}
	}
	return best, bestAlias, found
}

func applyMidLeaseStickiness(e *cascadeEvalContext, req CascadeRequest, profile cascadeProfile, dec CascadeDecision) CascadeDecision {
	if !req.WarmLease || (strings.TrimSpace(req.CurrentEnum) == "" && strings.TrimSpace(req.CurrentLabel) == "") {
		return dec
	}
	curModel, curAlias, curFound := matchModelInCatalog(e.models, nonEmptyCascade(req.CurrentEnum, req.CurrentLabel))
	if !curFound {
		return dec
	}
	if strings.EqualFold(strings.TrimSpace(curModel.ModelEnum), strings.TrimSpace(dec.Resolved.Enum)) {
		return dec
	}

	// Hard bypasses: never keep a disabled, hard-frozen, 429-tripped, or 3P-exhausted model.
	if dec.Operator == "3p_google_fallback" {
		// Exception: if a warm worker lease is already active on an Anthropic model and
		// merely crossed <= 40% verifier reserve (still > 2%, enabled, < 2 429s), finish active lease.
		curBV := e.bucketOfModel(curModel)
		if !UsesVerifierReserve(req.QuotaClass, req.Role) && !curModel.Disabled && curBV != nil &&
			strings.EqualFold(curBV.meta.Family, "anthropic") &&
			!curBV.frozen && !curBV.disabledAll && curBV.recent429s < 2 &&
			(curBV.expired || !curBV.quotaKnown || curBV.quotaPct > DefaultHardQuotaFloorPct) {
			return decisionFromModel(e, curModel, curAlias, "sticky_keep", false, false, "",
				fmt.Sprintf("warm lease kept on %s to finish active lease above hard 2%% floor", curBV.meta.BucketID))
		}
		return dec
	}
	if curModel.Disabled {
		return dec
	}
	curBV := e.bucketOfModel(curModel)
	floorPct := profile.hardFloorPct
	if floorPct <= 0 {
		floorPct = DefaultHardQuotaFloorPct
	}
	if curBV != nil && (e.isBucketFrozenForFloor(curBV, floorPct) || curBV.recent429s >= 2) {
		return dec
	}

	// Soft-switch gate 1: max horizontal switches per lease.
	if req.HorizontalSwitches >= MaxHorizontalSwitchesPerLease {
		return decisionFromModel(e, curModel, curAlias, "sticky_keep", false, false, "",
			fmt.Sprintf("mid-lease stickiness kept %s (horizontal switches %d >= max %d)", curAlias, req.HorizontalSwitches, MaxHorizontalSwitchesPerLease))
	}

	// Soft-switch gate 2: minimum switch cooldown (90s).
	if !req.LastSwitchAt.IsZero() && e.now.Sub(req.LastSwitchAt) < MinSwitchCooldown {
		return decisionFromModel(e, curModel, curAlias, "sticky_keep", false, false, "",
			fmt.Sprintf("mid-lease stickiness kept %s (cooldown %ds < %ds)", curAlias, int(e.now.Sub(req.LastSwitchAt).Seconds()), int(MinSwitchCooldown.Seconds())))
	}

	// Soft-switch gate 3: cache affinity (+0.25) + hysteresis delta (0.20 same-family / 0.35 cross-family).
	candModel, _, candFound := matchModelInCatalog(e.models, nonEmptyCascade(dec.Resolved.Enum, dec.Resolved.Label))
	if !candFound {
		return dec
	}
	curBid := ""
	if curBV != nil {
		curBid = curBV.meta.BucketID
	}
	curFull := fullBucketTasks(e, curModel, req)
	curScore := scoreCascadeCandidate(e, curModel, 0, req, curFull, curBid) + MidLeaseCacheAffinityBonus
	candScore := scoreCascadeCandidate(e, candModel, 0, req, curFull, curBid)
	switch dec.Operator {
	case "op_b", "orchestrator_offload":
		// WTU effort throttle and critical offload provide explicit conservation once cooldown has elapsed.
		candScore += 0.80
	case "wtu_soft_offload":
		// WTU soft offload moves off WTU buckets onto Flash Trust call buckets after cooldown.
		candScore += 2.50
	}
	curFam := AutoEnrollModel(curModel).family
	candFam := AutoEnrollModel(candModel).family
	reqDelta := SameFamilyHysteresisDelta
	if !strings.EqualFold(curFam, candFam) {
		reqDelta = CrossFamilyHysteresisDelta
	}
	if candScore-curScore < reqDelta {
		return decisionFromModel(e, curModel, curAlias, "sticky_keep", false, false, "",
			fmt.Sprintf("mid-lease stickiness kept %s (score delta %.2f < %.2f threshold)", curAlias, candScore-curScore, reqDelta))
	}
	return dec
}

func nonEmptyCascade(a, b string) string {
	if strings.TrimSpace(a) != "" {
		return strings.TrimSpace(a)
	}
	return strings.TrimSpace(b)
}

// ResolveModelWithCascadeFromModels runs the pure unified Op D / Op A / Op B / Op C /
// Headroom x TTR / mid-lease stickiness cascade pipeline against models.
func ResolveModelWithCascadeFromModels(models []lsclient.ModelInfo, req CascadeRequest) (CascadeDecision, error) {
	now := req.Now
	if now.IsZero() {
		if req.Buckets != nil {
			now = req.Buckets.now()
		} else {
			now = time.Now()
		}
	}
	eval := buildCascadeEvalContext(models, req.Buckets, req.Congestion, now)

	requestedTrim := strings.TrimSpace(req.Requested)
	effectiveTier := NormalizeCostTier(req.CostTier)
	isAuto := req.IsAuto || requestedTrim == "" || strings.EqualFold(requestedTrim, "auto")
	if strings.HasPrefix(strings.ToLower(requestedTrim), "auto:") {
		isAuto = true
		if effectiveTier == "" {
			effectiveTier = NormalizeCostTier(strings.TrimPrefix(strings.ToLower(requestedTrim), "auto:"))
		}
	}

	// Step 0: Zero-token executable quota_class short-circuit when no explicit LLM model is pinned.
	if EffectiveQuotaClass(req.QuotaClass, req.Role) == QuotaClassZeroToken && isAuto {
		return CascadeDecision{
			Operator: "zero_token",
			Note:     "quota_class=zero_token: executable agent bypasses LLM model cascade",
		}, nil
	}

	// Step 1: Explicit-pin bypass (non-IsAuto && !IsLiteCascadeQuery && !AllowSpillover).
	if !isAuto && !IsLiteCascadeQuery(requestedTrim) && !req.AllowSpillover {
		if m, alias, ok := matchModelInCatalog(models, requestedTrim); ok {
			warning := ""
			if !UsesVerifierReserve(req.QuotaClass, req.Role) {
				if bv := eval.bucketOfModel(m); bv != nil && bv.verifierReserveActive {
					warning = fmt.Sprintf("explicit worker pin %s targets %s at %.1f%% (<= %.0f%% verifier reserve)",
						alias, bv.meta.BucketID, bv.quotaPct, bv.verifierReservePct)
				}
			}
			return decisionFromModel(eval, m, alias, "pinned", false, false, warning, ""), nil
		}
		if _, cLabel, _, _, ok := CanonicalModelSpec(requestedTrim); ok {
			m := lsclient.ModelInfo{Label: cLabel}
			return decisionFromModel(eval, m, canonicalAliasForQuery(requestedTrim), "pinned", false, false, "", ""), nil
		}
		return CascadeDecision{}, fmt.Errorf("model %q not found in live catalog", requestedTrim)
	}

	profile := resolveCascadeProfile(req, eval, isAuto, effectiveTier)
	primModel, primMatchedAlias, primFound := eval.modelByAliasOrEnum(profile.primaryRef)
	if primFound && profile.primaryAlias == "" {
		profile.primaryAlias = primMatchedAlias
	}
	var primBV *cascadeBucketView
	if primFound {
		primBV = eval.bucketOfModel(primModel)
	}

	// Step 2: 3P exhaustion / worker verifier-reserve gate for Anthropic profiles.
	if profile.isAnthropic {
		primRank := InferModelCostRank(primModel.Label, primModel.ModelEnum, profile.primaryAlias)
		exhausted := eval.is3PExhausted() || (primBV != nil && (primBV.frozen || primBV.disabledAll || primBV.recent429s >= 2))
		if exhausted {
			if UsesVerifierReserve(req.QuotaClass, req.Role) && req.RequireStrictCrossFamily {
				return CascadeDecision{}, ErrStrictCrossFamilyExhausted
			}
			if res, alias, ok := GoogleFallbackFor3P(primRank, req.AvoidCheckpoints, models, req.Buckets, req.Congestion); ok {
				fbModel, _ := eval.modelByEnum(res.Enum)
				if fbModel.ModelEnum == "" {
					fbModel = lsclient.ModelInfo{ModelEnum: res.Enum, Label: res.Label}
				}
				note := fmt.Sprintf("3P exhausted/disabled -> automatic equivalent-rank Google fallback %s (%s)", fbModel.Label, alias)
				dec := decisionFromModel(eval, fbModel, alias, "3p_google_fallback", true, true, "", note)
				return applyMidLeaseStickiness(eval, req, profile, dec), nil
			}
			return CascadeDecision{}, fmt.Errorf("3P quota exhausted and no healthy Google fallback model available")
		}

		// Non-verifier worker blocked by single-bucket verifier reserve (default 40%).
		if !UsesVerifierReserve(req.QuotaClass, req.Role) && primBV != nil && primBV.verifierReserveActive {
			if res, alias, ok := GoogleFallbackFor3P(primRank, req.AvoidCheckpoints, models, req.Buckets, req.Congestion); ok {
				fbModel, _ := eval.modelByEnum(res.Enum)
				if fbModel.ModelEnum == "" {
					fbModel = lsclient.ModelInfo{ModelEnum: res.Enum, Label: res.Label}
				}
				note := fmt.Sprintf("%s at %.1f%% <= %.0f%% verifier reserve -> Google fallback %s (%s)",
					primBV.meta.BucketID, primBV.quotaPct, primBV.verifierReservePct, fbModel.Label, alias)
				dec := decisionFromModel(eval, fbModel, alias, "3p_google_fallback", true, true, "", note)
				return applyMidLeaseStickiness(eval, req, profile, dec), nil
			}
		}
	}

	// Step 3: Op D — Primary variant Disabled while its bucket still has headroom.
	if primFound && primModel.Disabled && (primBV == nil || (!eval.isBucketFrozenForFloor(primBV, profile.hardFloorPct) && primBV.recent429s < 2)) {
		primAlias := canonicalAliasForModel(primModel)
		// Try strictly same-canonical-model substitutes first.
		for _, subAlias := range opDSubstitutes(primAlias) {
			sub, matchedAlias, ok := eval.modelByAliasOrEnum(subAlias)
			if !ok || sub.Disabled {
				continue
			}
			if !eval.isModelAvailableForQuotaClass(sub, req.QuotaClass, req.Role, profile.hardFloorPct, false, false) {
				continue
			}
			note := fmt.Sprintf("Op D disabled substitution: %s disabled -> %s (%s)", primModel.Label, sub.Label, matchedAlias)
			dec := decisionFromModel(eval, sub, matchedAlias, "op_d", true, false, "", note)
			return applyMidLeaseStickiness(eval, req, profile, dec), nil
		}

		// Same-family cross-model fallback (opus <-> sonnet) when all variants of one canonical Anthropic model are disabled.
		primCP := InferModelCheckpoint(primModel.Label, primModel.ModelEnum, primAlias)
		if (primCP == "opus-5.5" || primCP == "sonnet-5.5") && eval.allCheckpointDisabled(primCP) {
			eligible3P := primBV == nil ||
				(UsesVerifierReserve(req.QuotaClass, req.Role) && !primBV.frozen) ||
				(!UsesVerifierReserve(req.QuotaClass, req.Role) && !primBV.verifierReserveActive && (primBV.expired || !primBV.quotaKnown || primBV.quotaPct > VerifierReservePct()))
			if eligible3P {
				for _, fbAlias := range crossModelAnthropicOutageFallbacks(primAlias) {
					fb, matchedAlias, ok := eval.modelByAliasOrEnum(fbAlias)
					if !ok || fb.Disabled {
						continue
					}
					if !eval.isModelAvailableForQuotaClass(fb, req.QuotaClass, req.Role, DefaultHardQuotaFloorPct, false, !UsesVerifierReserve(req.QuotaClass, req.Role)) {
						continue
					}
					note := fmt.Sprintf("Op D full %s outage fallback -> %s (%s)", primCP, fb.Label, matchedAlias)
					dec := decisionFromModel(eval, fb, matchedAlias, "op_d", true, false, "", note)
					return applyMidLeaseStickiness(eval, req, profile, dec), nil
				}
			}
		}
	}

	// Step 4: Op A — Hard freeze (<=2% or trivial <=5%), >=2 recent 429s, or primary unavailable/disabled.
	primHardUnavailable := !primFound || primModel.Disabled ||
		(primBV != nil && (eval.isBucketFrozenForFloor(primBV, profile.hardFloorPct) || primBV.recent429s >= 2))
	if primHardUnavailable && !profile.isAnthropic {
		visitedBuckets := make(map[string]bool)
		if primFound && primBV != nil && (eval.isBucketFrozenForFloor(primBV, profile.hardFloorPct) || primBV.recent429s >= 2) {
			visitedBuckets[primBV.meta.BucketID] = true
		}
		for _, rung := range profile.opARungs {
			m, matchedAlias, ok := eval.modelByAliasOrEnum(rung.ref)
			if !ok {
				continue
			}
			if primFound && strings.EqualFold(m.ModelEnum, primModel.ModelEnum) {
				continue
			}
			bv := eval.bucketOfModel(m)
			if bv != nil {
				if visitedBuckets[bv.meta.BucketID] {
					continue // Strictly 1 rung per bucketId.
				}
				if !m.Disabled {
					visitedBuckets[bv.meta.BucketID] = true
				}
			}
			if !eval.isModelAvailableForQuotaClass(m, req.QuotaClass, req.Role, DefaultHardQuotaFloorPct, false, rung.overflowOnly) {
				continue
			}
			reason := "quota/availability spillover"
			if primFound && primModel.Disabled {
				reason = fmt.Sprintf("%s disabled", primModel.Label)
			} else if primBV != nil && primBV.recent429s >= 2 {
				reason = fmt.Sprintf("%s hit %d recent 429s", primBV.meta.BucketID, primBV.recent429s)
			} else if primBV != nil && !primBV.expired && primBV.quotaKnown {
				reason = fmt.Sprintf("%s at %.1f%% <= %.0f%% floor", primBV.meta.BucketID, primBV.quotaPct, profile.hardFloorPct)
			}
			note := fmt.Sprintf("Op A cross-bucket spillover (%s) -> %s (%s)", reason, m.Label, matchedAlias)
			dec := decisionFromModel(eval, m, matchedAlias, "op_a", true, false, "", note)
			return applyMidLeaseStickiness(eval, req, profile, dec), nil
		}
	}

	// If primary wasn't found in catalog and Op A couldn't find any live rung, return offline canonical fallback.
	if !primFound {
		if _, cLabel, _, _, ok := CanonicalModelSpec(profile.primaryAlias); ok {
			return decisionFromModel(eval, lsclient.ModelInfo{Label: cLabel}, profile.primaryAlias, "primary", false, false, "", ""), nil
		}
		return CascadeDecision{}, fmt.Errorf("no eligible live model found for %q", req.Requested)
	}

	// Step 4.5a: WTU soft-offload for complex-deep Neon WTU primaries when quota <= WTUSoftOffloadPct (45%)
	// or estimated context >= DefaultWTUOffloadCtxTokens (80,000), offloading onto healthy Flash Trust call buckets.
	if profile.name == "complex-deep" && !primHardUnavailable && !primModel.Disabled && primBV != nil {
		isNeonWTU := InferModelCheckpoint(primModel.Label, primModel.ModelEnum, profile.primaryAlias) == "neon" &&
			strings.EqualFold(primBV.meta.Unit, "WTU")
		quotaLow := !primBV.expired && primBV.quotaKnown && primBV.quotaPct <= WTUSoftOffloadPct()
		ctxHigh := req.EstCtxTokens >= DefaultWTUOffloadCtxTokens
		if isNeonWTU && (quotaLow || ctxHigh) {
			if best, bestAlias, ok := selectBestFlashTrustPair(eval, req, []string{"flash-next", "hydrogen-xhigh"}, true); ok {
				reason := fmt.Sprintf("est_ctx_tokens %d >= %d", req.EstCtxTokens, DefaultWTUOffloadCtxTokens)
				if quotaLow {
					reason = fmt.Sprintf("%s at %.1f%% <= %.0f%% soft offload", primBV.meta.BucketID, primBV.quotaPct, WTUSoftOffloadPct())
				}
				note := fmt.Sprintf("WTU soft-offload (%s) -> %s (%s)", reason, best.Label, bestAlias)
				dec := decisionFromModel(eval, best, bestAlias, "wtu_soft_offload", true, false, "", note)
				return applyMidLeaseStickiness(eval, req, profile, dec), nil
			}
		}
	}

	// Step 4.5b: Critical Flash Trust offload when primary critical bucket <= 50% (above hard floor)
	// and a distinct healthy Flash Trust model (flash-next / hydrogen-xhigh) is live in catalog.
	if profile.name == "critical" &&
		primBV != nil &&
		!primBV.expired &&
		primBV.quotaKnown &&
		primBV.quotaPct > DefaultHardQuotaFloorPct &&
		primBV.quotaPct <= DefaultCriticalOrchestratorOffloadPct &&
		!isFlashTrustBucket(primBV.meta.BucketID) {
		if best, bestAlias, ok := selectBestFlashTrustPair(eval, req, []string{"flash-next", "hydrogen-xhigh"}, true); ok {
			note := fmt.Sprintf("Critical offload (%s at %.1f%% <= %.0f%%) -> %s (%s)",
				primBV.meta.BucketID, primBV.quotaPct, DefaultCriticalOrchestratorOffloadPct, best.Label, bestAlias)
			dec := decisionFromModel(eval, best, bestAlias, "orchestrator_offload", true, false, "", note)
			return applyMidLeaseStickiness(eval, req, profile, dec), nil
		}
	}

	// Step 5: Op B — WTU soft throttle for 2% < pct <= 15% on WTU buckets ONLY.
	if primBV != nil &&
		!primBV.expired &&
		strings.EqualFold(primBV.meta.Unit, "WTU") &&
		primBV.quotaKnown &&
		primBV.quotaPct > DefaultHardQuotaFloorPct &&
		primBV.quotaPct <= DefaultSoftQuotaFloorPct {
		primAlias := canonicalAliasForModel(primModel)
		for _, candAlias := range opBThrottleChain(primAlias) {
			cand, matchedAlias, ok := eval.modelByAliasOrEnum(candAlias)
			if !ok || cand.Disabled {
				continue
			}
			note := fmt.Sprintf("Op B WTU soft throttle (%s at %.1f%% in 2%%..15%%) -> %s (%s)",
				primBV.meta.BucketID, primBV.quotaPct, cand.Label, matchedAlias)
			dec := decisionFromModel(eval, cand, matchedAlias, "op_b", true, false, "", note)
			return applyMidLeaseStickiness(eval, req, profile, dec), nil
		}
	}

	// Step 6: Op C — Distinct servingPool congestion reroute (fail-open if unavailable or stale).
	if req.Congestion.Available && !req.Congestion.Stale && req.Congestion.IsDegraded(primModel.ModelEnum, primModel.Label) {
		for _, rung := range profile.opCRungs {
			cand, matchedAlias, ok := eval.modelByAliasOrEnum(rung.ref)
			if !ok || cand.Disabled || strings.EqualFold(cand.ModelEnum, primModel.ModelEnum) {
				continue
			}
			// Target bucket must be > 15% softFloorPct and not frozen/429-tripped.
			if !eval.isModelAvailableForQuotaClass(cand, req.QuotaClass, req.Role, DefaultHardQuotaFloorPct, true, rung.overflowOnly) {
				continue
			}
			// Must have DegradedArmShare < 0.50 and PoolOverlap < 0.50.
			if p, pok := req.Congestion.Lookup(cand.ModelEnum, cand.Label); pok && p.DegradedArmShare >= DegradedArmShareThreshold {
				continue
			}
			if overlap := req.Congestion.PoolOverlap(primModel.ModelEnum, primModel.Label, cand.ModelEnum, cand.Label); overlap >= PoolOverlapThreshold {
				continue
			}
			note := fmt.Sprintf("Op C congestion reroute (%s degraded) -> %s (%s)", primModel.Label, cand.Label, matchedAlias)
			dec := decisionFromModel(eval, cand, matchedAlias, "op_c", true, false, "", note)
			return applyMidLeaseStickiness(eval, req, profile, dec), nil
		}
	}

	// Step 7: Capacity-optional Headroom x TTR task-start scoring among admitted non-overflow Google Op A rungs.
	if profile.scoreEligible && primBV != nil && !primBV.expired && primBV.quotaKnown {
		bestModel := primModel
		bestAlias := profile.primaryAlias
		primFull := fullBucketTasks(eval, primModel, req)
		bestScore := scoreCascadeCandidate(eval, primModel, 0, req, primFull, primBV.meta.BucketID)
		bestIdx := 0
		visitedBuckets := map[string]bool{primBV.meta.BucketID: true}
		peerRank := 0

		for idx, rung := range profile.opARungs {
			if idx == 0 || rung.overflowOnly {
				continue
			}
			cand, matchedAlias, ok := eval.modelByAliasOrEnum(rung.ref)
			if !ok || cand.Disabled || strings.EqualFold(cand.ModelEnum, primModel.ModelEnum) {
				continue
			}
			candBV := eval.bucketOfModel(cand)
			if candBV == nil || visitedBuckets[candBV.meta.BucketID] {
				continue
			}
			visitedBuckets[candBV.meta.BucketID] = true
			if !strings.EqualFold(candBV.meta.Family, "google") {
				continue
			}
			if !eval.isModelAvailableForQuotaClass(cand, req.QuotaClass, req.Role, DefaultHardQuotaFloorPct, true, false) {
				continue
			}
			if req.Congestion.IsDegraded(cand.ModelEnum, cand.Label) {
				continue
			}
			// Flash-Trust downward-steal guard: when both prim and cand are Flash Trust
			// call buckets and prim is healthy, never score-switch to equal or lower quotaPct.
			primExpiringSoon := !primBV.resetAt.IsZero() && primBV.resetAt.Sub(eval.now).Hours() < DefaultUrgencyHorizonHours
			primCongestedOrDegraded := req.Congestion.IsDegraded(primModel.ModelEnum, primModel.Label) ||
				req.Congestion.Penalty(primModel.ModelEnum, primModel.Label) > 0 ||
				primBV.recent429s > 0
			if isFlashTrustBucket(primBV.meta.BucketID) && isFlashTrustBucket(candBV.meta.BucketID) &&
				!primExpiringSoon && !primCongestedOrDegraded &&
				candBV.quotaKnown && candBV.quotaPct <= primBV.quotaPct {
				continue
			}
			peerRank++
			s := scoreCascadeCandidate(eval, cand, peerRank, req, primFull, primBV.meta.BucketID)
			if s > bestScore {
				bestScore = s
				bestModel = cand
				bestAlias = matchedAlias
				bestIdx = idx
			}
		}

		if bestIdx > 0 {
			note := fmt.Sprintf("Headroom x TTR scoring promoted %s (%s) over %s", bestModel.Label, bestAlias, primModel.Label)
			dec := decisionFromModel(eval, bestModel, bestAlias, "score", true, false, "", note)
			return applyMidLeaseStickiness(eval, req, profile, dec), nil
		}
	}

	dec := decisionFromModel(eval, primModel, profile.primaryAlias, "primary", false, false, "", "")
	return applyMidLeaseStickiness(eval, req, profile, dec), nil
}

// ResolveModelWithCascade resolves a model request through the unified cascade
// pipeline using the live Language Server catalog (with offline fallback when ls is nil).
func ResolveModelWithCascade(ctx context.Context, ls lsclient.API, req CascadeRequest) (CascadeDecision, error) {
	if ls != nil {
		models, err := ls.GetModels(ctx)
		if err == nil && len(models) > 0 {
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
		m := lsclient.ModelInfo{ModelEnum: res.Enum, Label: res.Label}
		return decisionFromModel(nil, m, canonicalAliasForModel(m), "fallback_rpc", false, false, res.Warning, ""), nil
	}

	if req.Buckets != nil {
		if snap := req.Buckets.ModelsSnapshot(); len(snap) > 0 {
			return ResolveModelWithCascadeFromModels(snap, req)
		}
	}
	return ResolveModelWithCascadeFromModels(nil, req)
}

// ============================================================================
// Vertical Capability Escalation (SelectNextVerticalRung)
// ============================================================================

// VerticalEscalationRequest configures role- and quota-aware vertical escalation.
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

// SelectNextVerticalRung picks the next healthy higher-capability model rung,
// enforcing MaxRank, skipping disabled/frozen/degraded models when healthy peers exist,
// keeping worker 3P strictly overflow-only (>40% and all Google rungs unavailable),
// and cascading exhausted Anthropic verifiers to equivalent-rank checkpoint-diverse Google rungs.
func SelectNextVerticalRung(req VerticalEscalationRequest) (alias, enum, label, family, note string, fallbackFrom3P, ok bool) {
	now := time.Now()
	if req.Buckets != nil {
		now = req.Buckets.now()
	}
	eval := buildCascadeEvalContext(req.Models, req.Buckets, req.Congestion, now)
	hasCatalog := len(req.Models) > 0

	curEnum := strings.TrimSpace(req.CurrentEnum)
	curLabel := strings.TrimSpace(req.CurrentLabel)
	curReq := strings.TrimSpace(req.CurrentRequested)
	curAlias := ""
	if hasCatalog {
		if curM, matchedAlias, found := matchModelInCatalog(req.Models, nonEmptyCascade(curEnum, nonEmptyCascade(curLabel, curReq))); found {
			curEnum = curM.ModelEnum
			if curLabel == "" {
				curLabel = curM.Label
			}
			curAlias = matchedAlias
		}
	}
	if curAlias == "" {
		if curReq != "" {
			curAlias = canonicalAliasForQuery(curReq)
		} else if curLabel != "" {
			curAlias = canonicalAliasForQuery(curLabel)
		}
	}
	if curLabel == "" && curAlias != "" {
		if _, cLabel, _, _, found := CanonicalModelSpec(curAlias); found {
			curLabel = cLabel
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

	isAvailable := func(ref string, role string, overflowOnly bool) (lsclient.ModelInfo, string, bool) {
		r := strings.TrimSpace(ref)
		if r == "" {
			return lsclient.ModelInfo{}, "", false
		}
		if !hasCatalog {
			if _, cLabel, _, _, found := CanonicalModelSpec(r); found {
				return lsclient.ModelInfo{Label: cLabel}, canonicalAliasForQuery(r), true
			}
			return lsclient.ModelInfo{}, "", false
		}
		m, matchedAlias, found := eval.modelByAliasOrEnum(r)
		if !found {
			return lsclient.ModelInfo{}, "", false
		}
		if !eval.isModelAvailable(m, role, DefaultHardQuotaFloorPct, false, overflowOnly) {
			return lsclient.ModelInfo{}, "", false
		}
		return m, matchedAlias, true
	}

	isSameAsCurrent := func(m lsclient.ModelInfo, candAlias string) bool {
		if curEnum != "" && m.ModelEnum != "" && strings.EqualFold(curEnum, m.ModelEnum) {
			return true
		}
		if curAlias != "" && candAlias != "" && strings.EqualFold(curAlias, candAlias) {
			return true
		}
		return false
	}

	isHealthy := func(m lsclient.ModelInfo) bool {
		return !req.Congestion.IsDegraded(m.ModelEnum, m.Label)
	}

	// 1. Explicit CustomLadder takes precedence when provided.
	if len(req.CustomLadder) > 0 {
		startIdx := 0
		matchedCur := false
		for i, rung := range req.CustomLadder {
			rTrim := strings.TrimSpace(rung)
			if rTrim == "" {
				continue
			}
			rAlias := canonicalAliasForQuery(rTrim)
			_, rLabel, _, _, known := CanonicalModelSpec(rTrim)
			if (curReq != "" && strings.EqualFold(rTrim, curReq)) ||
				(curAlias != "" && strings.EqualFold(rAlias, curAlias)) ||
				(curEnum != "" && strings.EqualFold(rTrim, curEnum)) ||
				(known && curLabel != "" && strings.EqualFold(rLabel, curLabel)) {
				startIdx = i + 1
				matchedCur = true
				break
			}
		}
		var fallbackCand *struct {
			alias, enum, label, fam string
		}
		for i := startIdx; i < len(req.CustomLadder); i++ {
			rung := strings.TrimSpace(req.CustomLadder[i])
			if rung == "" {
				continue
			}
			_, nLabel, nFam, nRank, known := CanonicalModelSpec(rung)
			if !known {
				nLabel = rung
				nFam = inferModelFamily(rung, rung, rung)
				nRank = InferModelCostRank(rung, rung, rung)
			}
			if !matchedCur && nRank <= curRank {
				continue
			}
			if req.MaxRank > 0 && nRank > req.MaxRank {
				continue
			}
			m, matchedAlias, avail := isAvailable(rung, req.Role, !isVerifierRole(req.Role) && nFam == "anthropic")
			if !avail {
				if !hasCatalog && !known {
					m = lsclient.ModelInfo{Label: nLabel}
					if strings.HasPrefix(strings.ToUpper(rung), "MODEL_") {
						m.ModelEnum = rung
					}
					matchedAlias = rung
				} else {
					continue
				}
			}
			if isSameAsCurrent(m, matchedAlias) {
				continue
			}
			if m.Label == "" {
				m.Label = nLabel
			}
			if isHealthy(m) {
				return rung, m.ModelEnum, m.Label, nFam, fmt.Sprintf("vertical escalation on custom ladder -> %s", rung), false, true
			}
			if fallbackCand == nil {
				fallbackCand = &struct{ alias, enum, label, fam string }{rung, m.ModelEnum, m.Label, nFam}
			}
		}
		if fallbackCand != nil {
			return fallbackCand.alias, fallbackCand.enum, fallbackCand.label, fallbackCand.fam,
				fmt.Sprintf("vertical escalation on custom ladder (degraded fallback) -> %s", fallbackCand.alias), false, true
		}
		return "", "", "", "", "", false, false
	}

	// 2. Verifier vertical escalation.
	if isVerifierRole(req.Role) {
		if curFam == "anthropic" {
			// Check 3P exhaustion first -> equivalent-rank checkpoint-diverse Google fallback.
			if hasCatalog && eval.is3PExhausted() {
				if req.RequireStrictCrossFamily {
					return "", "", "", "", ErrStrictCrossFamilyExhausted.Error(), false, false
				}
				targetRank := curRank
				if req.MaxRank > 0 && targetRank > req.MaxRank {
					targetRank = req.MaxRank
				}
				if res, fbAlias, found := GoogleFallbackFor3P(targetRank, req.AvoidCheckpoints, req.Models, req.Buckets, req.Congestion); found {
					return fbAlias, res.Enum, res.Label, "google",
						fmt.Sprintf("3P exhausted during verifier escalation -> equivalent-rank Google fallback %s (%s)", res.Label, fbAlias),
						true, true
				}
				return "", "", "", "", "", false, false
			}

			// Walk Anthropic verifier ladder strictly upward (non-downgrading start := len(anthLadder)).
			anthLadder := []struct {
				alias string
				rank  int
				peers []string
			}{
				{"opus-low", 2, []string{"sonnet-low"}},
				{"opus-medium", 3, []string{"sonnet-medium", "sonnet-high"}},
				{"opus-high", 4, []string{"sonnet-high", "sonnet-max"}},
				{"opus-max", 4, []string{"sonnet-max"}},
			}
			start := len(anthLadder)
			for i, step := range anthLadder {
				if strings.EqualFold(step.alias, curAlias) {
					start = i + 1
					break
				}
				if step.rank > curRank && start == len(anthLadder) {
					start = i
				}
			}
			for i := start; i < len(anthLadder); i++ {
				step := anthLadder[i]
				if req.MaxRank > 0 && step.rank > req.MaxRank {
					continue
				}
				if m, _, avail := isAvailable(step.alias, req.Role, false); avail {
					if isHealthy(m) {
						return step.alias, m.ModelEnum, m.Label, "anthropic",
							fmt.Sprintf("verifier vertical escalation -> %s", step.alias), false, true
					}
					for _, pAlias := range step.peers {
						if pm, matchedPeer, pavail := isAvailable(pAlias, req.Role, false); pavail && isHealthy(pm) {
							return matchedPeer, pm.ModelEnum, pm.Label, "anthropic",
								fmt.Sprintf("verifier vertical escalation (congestion peer) -> %s", matchedPeer), false, true
						}
					}
					return step.alias, m.ModelEnum, m.Label, "anthropic",
						fmt.Sprintf("verifier vertical escalation -> %s", step.alias), false, true
				}
				// Target Opus disabled: check full-Opus outage Sonnet fallback.
				if hasCatalog && eval.allCheckpointDisabled("opus-5.5") {
					for _, pAlias := range step.peers {
						if pm, matchedPeer, pavail := isAvailable(pAlias, req.Role, false); pavail {
							return matchedPeer, pm.ModelEnum, pm.Label, "anthropic",
								fmt.Sprintf("verifier vertical escalation (Opus outage) -> %s", matchedPeer), false, true
						}
					}
				}
			}
			return "", "", "", "", "", false, false
		}

		// Google verifier ladder.
		googleVerSteps := []struct {
			rank    int
			aliases []string
		}{
			{2, []string{"hydrogen-medium", "neon-low", "carbon-low"}},
			{3, []string{"hydrogen-high", "neon-high", "carbon-high", "argon-high"}},
			{4, []string{"hydrogen-xhigh", "neon-xhigh", "carbon-xhigh"}},
		}
		// Special step inside R4: hydrogen-xhigh -> neon-xhigh / carbon-xhigh.
		if strings.EqualFold(curAlias, "hydrogen-xhigh") && (req.MaxRank == 0 || req.MaxRank >= 4) {
			for _, passHealthy := range []bool{true, false} {
				for _, al := range []string{"neon-xhigh", "carbon-xhigh"} {
					if m, matched, avail := isAvailable(al, req.Role, false); avail && (!passHealthy || isHealthy(m)) {
						return matched, m.ModelEnum, m.Label, "google", fmt.Sprintf("google verifier escalation -> %s", matched), false, true
					}
				}
			}
		}
		for _, grp := range googleVerSteps {
			if grp.rank <= curRank || grp.rank > maxRank {
				continue
			}
			for _, passHealthy := range []bool{true, false} {
				for _, al := range grp.aliases {
					if m, matched, avail := isAvailable(al, req.Role, false); avail && !isSameAsCurrent(m, matched) && (!passHealthy || isHealthy(m)) {
						return matched, m.ModelEnum, m.Label, "google", fmt.Sprintf("google verifier escalation -> %s", matched), false, true
					}
				}
			}
		}
		return "", "", "", "", "", false, false
	}

	// 3. Worker vertical escalation.
	// Special case: worker currently on exhausted 3P model -> cascade to equivalent-rank Google.
	if curFam == "anthropic" && hasCatalog && eval.is3PExhausted() {
		targetRank := curRank
		if req.MaxRank > 0 && targetRank > req.MaxRank {
			targetRank = req.MaxRank
		}
		if res, fbAlias, found := GoogleFallbackFor3P(targetRank, req.AvoidCheckpoints, req.Models, req.Buckets, req.Congestion); found {
			return fbAlias, res.Enum, res.Label, "google",
				fmt.Sprintf("3P exhausted during worker escalation -> equivalent-rank Google fallback %s (%s)", res.Label, fbAlias),
				true, true
		}
	}

	// Special case: R1 Flash Lite stalled at <=5% quota -> Op A bridge to hydrogen-low first.
	if curRank == 1 && hasCatalog && (req.MaxRank == 0 || req.MaxRank >= 2) {
		if curM, _, found := eval.modelByAliasOrEnum(nonEmptyCascade(curEnum, curAlias)); found {
			curBV := eval.bucketOfModel(curM)
			if curM.Disabled || (curBV != nil && eval.isBucketFrozenForFloor(curBV, LiteQuotaFloorPct())) {
				if mLow, matched, avail := isAvailable("hydrogen-low", req.Role, false); avail && isHealthy(mLow) {
					return matched, mLow.ModelEnum, mLow.Label, "google",
						"R1 Flash Lite <=5% quota -> Op A bridge to hydrogen-low", false, true
				}
			}
		}
	}

	googleByRank := map[int][]string{
		2: {"flash-next", "hydrogen-medium", "neon-low", "carbon-low", "hydrogen-low"},
		3: {"hydrogen-high", "neon-high", "carbon-high", "argon-high", "neon-medium", "carbon-medium"},
		4: {"neon-xhigh", "carbon-xhigh", "hydrogen-xhigh"},
	}
	anthOverflowByRank := map[int][]string{
		2: {"opus-low", "sonnet-low"},
		3: {"opus-medium", "sonnet-high", "sonnet-medium"},
		4: {"opus-high", "opus-max", "sonnet-max"},
	}

	targetStart := curRank + 1
	if targetStart < 2 {
		targetStart = 2
	}
	for r := targetStart; r <= maxRank; r++ {
		// Pass 1: healthy (enabled, unfrozen, non-degraded) Google rung at rank r.
		for _, al := range googleByRank[r] {
			if m, matched, avail := isAvailable(al, req.Role, false); avail && !isSameAsCurrent(m, matched) && isHealthy(m) {
				return matched, m.ModelEnum, m.Label, "google",
					fmt.Sprintf("worker vertical escalation R%d->R%d -> %s", curRank, r, matched), false, true
			}
		}
		// Pass 2: Anthropic overflow-only tail ONLY when every Google rung at rank r is
		// frozen/disabled/degraded AND Anthropic bucket > 40%.
		if hasCatalog {
			for _, al := range anthOverflowByRank[r] {
				if m, matched, avail := isAvailable(al, req.Role, true); avail && isHealthy(m) {
					return matched, m.ModelEnum, m.Label, "anthropic",
						fmt.Sprintf("worker vertical escalation R%d->R%d (all Google R%d unavailable, 3P > 40%% overflow) -> %s", curRank, r, r, matched),
						false, true
				}
			}
		}
		// Pass 3: degraded-but-available Google rung at rank r (if 3P overflow was ineligible).
		for _, al := range googleByRank[r] {
			if m, matched, avail := isAvailable(al, req.Role, false); avail && !isSameAsCurrent(m, matched) {
				return matched, m.ModelEnum, m.Label, "google",
					fmt.Sprintf("worker vertical escalation R%d->R%d (degraded fallback) -> %s", curRank, r, matched), false, true
			}
		}
	}

	// Special R4 worker ceiling: opus-high -> opus-max if 3P > 40%.
	if strings.EqualFold(curAlias, "opus-high") && maxRank >= 4 {
		if m, matched, avail := isAvailable("opus-max", req.Role, true); avail {
			return matched, m.ModelEnum, m.Label, "anthropic", "worker escalation to opus-max ceiling", false, true
		}
	}

	return "", "", "", "", "", false, false
}

// ============================================================================
// Top-Down Lifecycle Intelligence Annealing (SelectNextAnnealRung)
// ============================================================================

// AnnealingRequest configures one reversible step down the Google model ladder
// when a member's context grows heavy or a clean sub-phase completes.
type AnnealingRequest struct {
	CurrentEnum    string
	CurrentLabel   string
	InitialModel   string
	Role           string
	QuotaClass     string
	TaskCostTier   string
	ReadOnly       bool
	WarmLease      bool
	AnnealStep     int
	MaxAnnealSteps int
	AllowLiteFloor bool
	EstCtxTokens   int
	Models         []lsclient.ModelInfo
	Buckets        *BucketQuotaController
	Congestion     CongestionSnapshot
}

// SelectNextAnnealRung picks the next healthier lower-cost Google rung for a
// member without ever crossing families into Anthropic or dropping warm
// non-trivial write leases onto Flash Lite unless a next-gen lite model is live.
func SelectNextAnnealRung(req AnnealingRequest) (alias, enum, label, family, note string, ok bool) {
	if req.MaxAnnealSteps > 0 && req.AnnealStep >= req.MaxAnnealSteps {
		return "", "", "", "", "", false
	}
	models := req.Models
	if len(models) == 0 && req.Buckets != nil {
		models = req.Buckets.ModelsSnapshot()
	}
	curEnum := strings.TrimSpace(req.CurrentEnum)
	curLabel := strings.TrimSpace(req.CurrentLabel)
	curAlias := ""
	if len(models) > 0 {
		if curM, matched, found := matchModelInCatalog(models, nonEmptyCascade(curEnum, curLabel)); found {
			curEnum = curM.ModelEnum
			if curLabel == "" {
				curLabel = curM.Label
			}
			curAlias = matched
		}
	}
	if curAlias == "" {
		curAlias = canonicalAliasForQuery(nonEmptyCascade(curLabel, curEnum))
	}
	curRank := InferModelCostRank(curLabel, curEnum, curAlias)
	if curRank <= 1 {
		return "", "", "", "", "", false
	}

	now := time.Now()
	if req.Buckets != nil {
		now = req.Buckets.now()
	}
	eval := buildCascadeEvalContext(models, req.Buckets, req.Congestion, now)
	curDisplay := nonEmptyCascade(curLabel, nonEmptyCascade(curAlias, nonEmptyCascade(curEnum, nonEmptyCascade(req.InitialModel, "current"))))

	pickPool := func(aliases []string) (lsclient.ModelInfo, string, bool) {
		if len(models) == 0 {
			al := aliases[0]
			if _, cLabel, _, _, known := CanonicalModelSpec(al); known {
				return lsclient.ModelInfo{Label: cLabel}, al, true
			}
			return lsclient.ModelInfo{}, "", false
		}
		for _, requireAboveSoft := range []bool{true, false} {
			var best lsclient.ModelInfo
			bestAlias := ""
			bestQuota := -1.0
			found := false
			for _, al := range aliases {
				m, matched, mok := eval.modelByAliasOrEnum(al)
				if !mok || m.Disabled {
					continue
				}
				if !eval.isModelAvailableForQuotaClass(m, req.QuotaClass, req.Role, DefaultHardQuotaFloorPct, requireAboveSoft, false) {
					continue
				}
				if req.Congestion.IsDegraded(m.ModelEnum, m.Label) {
					continue
				}
				q := 100.0
				if bv := eval.bucketOfModel(m); bv != nil && !bv.expired && bv.quotaKnown {
					q = bv.quotaPct
				}
				if !found || q > bestQuota {
					best = m
					bestAlias = nonEmptyCascade(matched, al)
					bestQuota = q
					found = true
				}
			}
			if found {
				return best, bestAlias, true
			}
		}
		for _, al := range aliases {
			if m, matched, mok := eval.modelByAliasOrEnum(al); mok && !m.Disabled &&
				eval.isModelAvailableForQuotaClass(m, req.QuotaClass, req.Role, DefaultHardQuotaFloorPct, false, false) {
				return m, nonEmptyCascade(matched, al), true
			}
		}
		return lsclient.ModelInfo{}, "", false
	}

	isSameModel := func(m lsclient.ModelInfo, al string) bool {
		if curEnum != "" && m.ModelEnum != "" && strings.EqualFold(curEnum, m.ModelEnum) {
			return true
		}
		if curAlias != "" && al != "" && strings.EqualFold(curAlias, al) {
			return true
		}
		return false
	}

	// Rank 4 (excluding hydrogen-xhigh) -> healthiest of {flash-next, hydrogen-xhigh} then hydrogen-medium.
	if curRank >= 4 && !strings.EqualFold(curAlias, "hydrogen-xhigh") {
		if m, al, found := pickPool([]string{"flash-next", "hydrogen-xhigh"}); found && !isSameModel(m, al) {
			return al, m.ModelEnum, m.Label, AutoEnrollModel(m).family,
				fmt.Sprintf("top-down anneal R4->FlashTrust (%s -> %s)", curDisplay, al), true
		}
		if m, al, found := pickPool([]string{"hydrogen-medium"}); found && !isSameModel(m, al) {
			return al, m.ModelEnum, m.Label, AutoEnrollModel(m).family,
				fmt.Sprintf("top-down anneal fallback (%s -> %s)", curDisplay, al), true
		}
		return "", "", "", "", "", false
	}

	// Rank 3 or hydrogen-xhigh or neon-low -> healthiest of {flash-next, hydrogen-medium}.
	if curRank == 3 || strings.EqualFold(curAlias, "hydrogen-xhigh") || strings.EqualFold(curAlias, "neon-low") {
		if m, al, found := pickPool([]string{"flash-next", "hydrogen-medium"}); found && !isSameModel(m, al) {
			return al, m.ModelEnum, m.Label, AutoEnrollModel(m).family,
				fmt.Sprintf("top-down anneal -> FlashTrust R2 (%s -> %s)", curDisplay, al), true
		}
		if strings.EqualFold(curAlias, "neon-low") {
			return "", "", "", "", "", false
		}
	}

	// Rank 2 floor guardrail: never drop below Rank 2 onto Flash Lite on warm
	// non-trivial write leases unless a live next-gen lite model is present and AllowLiteFloor is true.
	taskTier := NormalizeCostTier(req.TaskCostTier)
	allowReadOnlyOrTrivial := req.ReadOnly ||
		taskTier == CostTierTrivial ||
		(taskTier == "" && EffectiveQuotaClass(req.QuotaClass, req.Role) == QuotaClassTrivial)
	if !req.AllowLiteFloor && !allowReadOnlyOrTrivial {
		return "", "", "", "", "", false
	}
	floorPct := LiteQuotaFloorPct()
	if len(models) == 0 {
		if req.WarmLease && !allowReadOnlyOrTrivial {
			return "", "", "", "", "", false
		}
		return "flash-lite", "", "Gemini Flash Lite", "google",
			fmt.Sprintf("top-down anneal R2->R1 (%s -> flash-lite)", curDisplay), true
	}
	best, found := SelectHighestLiteModel(models, floorPct)
	if !found {
		return "", "", "", "", "", false
	}
	if req.WarmLease && !allowReadOnlyOrTrivial && !IsNextGenLiteModel(best) {
		return "", "", "", "", "", false
	}
	al := canonicalAliasForModel(best)
	if !strings.EqualFold(al, "flash-lite") && !IsLiteCascadeQuery(al) {
		al = "flash-lite"
	}
	return al, best.ModelEnum, best.Label, AutoEnrollModel(best).family,
		fmt.Sprintf("top-down anneal R2->R1 (%s -> %s)", curDisplay, best.Label), true
}

// ============================================================================
// API Enrichment Helper (/api/models)
// ============================================================================

// EnrichedModelInfo embeds lsclient.ModelInfo and adds resolved bucket,
// quota-controller, catalog, and fleet-congestion metadata for UI & API responses.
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

// ModelMetadataForAPI enriches live Language Server models with virtual bucket,
// BucketQuotaController status, checkpoint/rank metadata, and fleet congestion telemetry.
func ModelMetadataForAPI(models []lsclient.ModelInfo, bc *BucketQuotaController, snap CongestionSnapshot) []EnrichedModelInfo {
	if len(models) == 0 {
		return []EnrichedModelInfo{}
	}
	bucketMap := ResolveVirtualBuckets(models)
	now := time.Now()
	if bc != nil {
		now = bc.now()
	}
	eval := buildCascadeEvalContext(models, bc, snap, now)

	out := make([]EnrichedModelInfo, 0, len(models))
	for _, m := range models {
		enrolled := AutoEnrollModel(m)
		meta, hasMeta := bucketMap[strings.TrimSpace(m.ModelEnum)]
		bid := meta.BucketID
		unit := meta.Unit
		capacity := meta.Capacity
		if !hasMeta && bc != nil {
			bid = bc.BucketForModel(m.ModelEnum, m.Label)
		}

		var resetAt time.Time
		var frozen, reserveActive bool
		if bc != nil && bid != "" {
			if st, ok := bc.Status(bid); ok {
				resetAt = st.ResetAt
				frozen = st.Frozen
				reserveActive = st.VerifierReserveActive
				if unit == "" {
					unit = st.Unit
				}
				if capacity <= 0 {
					capacity = st.Capacity
				}
			}
		}
		if bv, ok := eval.buckets[bid]; ok {
			if resetAt.IsZero() {
				resetAt = bv.resetAt
			}
			if bc == nil {
				frozen = bv.frozen
				reserveActive = bv.verifierReserveActive
			}
		}
		if resetAt.IsZero() {
			resetAt = parseModelResetTime(m.ResetTime)
		}

		servingPool := ""
		congBucket := ""
		degradedShare := 0.0
		if p, ok := snap.Lookup(m.ModelEnum, m.Label); ok {
			servingPool = p.ServingPool
			congBucket = p.Bucket
			degradedShare = p.DegradedArmShare
		}

		mCopy := m
		mCopy.BucketID = bid // Keep embedded copy aligned to avoid any shadowing ambiguity.
		out = append(out, EnrichedModelInfo{
			ModelInfo:             mCopy,
			BucketID:              bid,
			Unit:                  unit,
			Capacity:              capacity,
			ResetAt:               resetAt,
			Family:                enrolled.family,
			Checkpoint:            InferModelCheckpoint(m.Label, m.ModelEnum, ""),
			CostRank:              enrolled.rank,
			RoleTag:               ModelRoleTag(m),
			Frozen:                frozen,
			VerifierReserveActive: reserveActive,
			ServingPool:           servingPool,
			CongestionBucket:      congBucket,
			DegradedArmShare:      degradedShare,
			CongestionStale:       snap.Stale,
		})
	}
	return out
}
