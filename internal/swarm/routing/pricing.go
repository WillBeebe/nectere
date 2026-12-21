package routing

import (
	"math"
	"strings"
)

const (
	// DefaultCacheBreakEvenMargin requires downward switches that bust a warm KV
	// cache to save strictly more than 1.1x the immediate re-prefill bust cost.
	DefaultCacheBreakEvenMargin = 1.1
)

// PriceRates holds approximate per-million-token USD rates and the per-call
// floor used when token counters are unavailable. All fields are scalars.
type PriceRates struct {
	InputPerM      float64
	CacheReadPerM  float64
	CacheWritePerM float64
	OutputPerM     float64
	PerCallFloor   float64
}

// CheckpointPricingInput supplies pure, profile-derived metadata for resolving
// a single base pricing rank shared by every thinking-effort rung of one
// checkpoint. Pointer-containing fields precede the scalar tail.
type CheckpointPricingInput struct {
	BucketRoles  []string // Role tags from modelprofile.BucketSpec (comma-separated entries supported).
	Category     string   // Experiment category ("thinking_effort", "model_tier", or "").
	Checkpoint   string   // Canonical checkpoint identifier (e.g. "opus", "sonnet", or profile checkpoint).
	Model        string   // Model enum, alias, or label (used when Checkpoint is empty/"other").
	Family       string   // Provider family (e.g. "google", "anthropic").
	BucketUnit   string   // Quota unit (e.g. "calls", "WTU").
	WTUWeight    float64  // Optional WTU weight hint from modelprofile.ModelSpec.
	BaseRank     int      // Explicit profile-declared base pricing rank (1..4); wins when > 0.
	FallbackRank int      // Per-rung rank used for model_tier/cross-checkpoint or unrecognized checkpoints.
}

// SegmentCostInput supplies token deltas and checkpoint-pricing metadata for
// EstimateModelSegmentCostUSD. Pointer-containing fields precede the scalar tail.
type SegmentCostInput struct {
	Pricing               CheckpointPricingInput
	InputTokens           int64
	CacheReadTokens       int64
	CacheWriteTokens      int64
	OutputTokens          int64
	ThinkingTokens        int64
	Calls                 int
	ThinkIncludedInOutput bool
}

// CacheBreakEvenInput supplies context size, pricing ranks/hints, cache state,
// and expected remaining work for EvaluateTaperCacheBreakEven.
// Pointer-containing fields precede the scalar tail.
type CacheBreakEvenInput struct {
	FromPricing                 CheckpointPricingInput // Optional; when non-zero, resolves FromRank via CheckpointPricingRank.
	ToPricing                   CheckpointPricingInput // Optional; when non-zero, resolves ToRank via CheckpointPricingRank.
	Margin                      float64                // Safety multiplier on CacheBustUSD (defaults to DefaultCacheBreakEvenMargin when <= 0 or non-finite).
	ContextTokens               int64                  // Current live prefix/context token count subject to re-prefill.
	ExpectedInputPerCall        int64                  // Expected cached/repeated prefix tokens per remaining call (defaults to ContextTokens when <= 0).
	ExpectedNewInputPerCall     int64                  // Expected fresh uncached input tokens per remaining call.
	ExpectedOutputPerCall       int64                  // Expected pre-switch billable output tokens per remaining call.
	ExpectedSavedOutputTokens   int64                  // Expected total output tokens eliminated across remaining calls.
	ExpectedSavedThinkingTokens int64                  // Expected total thinking tokens eliminated across remaining calls.
	ExpectedRemainingCalls      int                    // Remaining model calls expected after the switch.
	FromRank                    int                    // Direct pricing rank (1..4) for current model when FromPricing is unset.
	ToRank                      int                    // Direct pricing rank (1..4) for target model when ToPricing is unset.
	CacheCold                   bool                   // True when the current KV cache is already cold/expired.
	CachePreserved              bool                   // True when the switch preserves KV cache across the boundary.
	IsEscalation                bool                   // True for upward switches; escalations are never blocked.
}

// CacheBreakEvenResult is the pure decision returned by EvaluateTaperCacheBreakEven.
// Pointer-containing fields precede the scalar tail.
type CacheBreakEvenResult struct {
	Reason             string
	CacheBustUSD       float64
	ExpectedSavingsUSD float64
	RequiredSavingsUSD float64
	NetSavingsUSD      float64
	Margin             float64
	CacheBustTokens    int64
	FromRank           int
	ToRank             int
	Allow              bool
	BlockedByCacheBust bool
}

// PriceRatesForRank returns approximate per-rank USD pricing rates.
// Cache writes are billed at 1.25x the input rate. Ranks outside {1, 2, 4}
// default to rank 3.
func PriceRatesForRank(rank int) PriceRates {
	switch rank {
	case 4:
		return PriceRates{InputPerM: 10.0, CacheReadPerM: 1.0, CacheWritePerM: 12.5, OutputPerM: 30.0, PerCallFloor: 0.002}
	case 2:
		return PriceRates{InputPerM: 0.50, CacheReadPerM: 0.05, CacheWritePerM: 0.625, OutputPerM: 2.50, PerCallFloor: 0.0003}
	case 1:
		return PriceRates{InputPerM: 0.10, CacheReadPerM: 0.01, CacheWritePerM: 0.125, OutputPerM: 0.40, PerCallFloor: 0.0001}
	default: // rank 3
		return PriceRates{InputPerM: 3.0, CacheReadPerM: 0.30, CacheWritePerM: 3.75, OutputPerM: 12.0, PerCallFloor: 0.001}
	}
}

func normalizePricingRank(rank int) int {
	switch rank {
	case 1, 2, 3, 4:
		return rank
	default:
		return 3
	}
}

func (in CheckpointPricingInput) hasMetadata() bool {
	return in.BaseRank > 0 ||
		len(in.BucketRoles) > 0 ||
		strings.TrimSpace(in.Category) != "" ||
		strings.TrimSpace(in.Checkpoint) != "" ||
		strings.TrimSpace(in.Model) != "" ||
		strings.TrimSpace(in.Family) != "" ||
		strings.TrimSpace(in.BucketUnit) != ""
}

// CheckpointPricingRank returns the single base pricing rank (1..4) shared by
// all thinking-effort rungs of one checkpoint so stepping down thinking effort
// never produces a fake 12x/20x per-token discount.
//
// Resolution order:
//  1. model_tier category or cross-checkpoint next-tier group -> FallbackRank.
//  2. Explicit BaseRank > 0 -> min(BaseRank, 4).
//  3. Bucket role "next" without "secondary" -> FallbackRank (when Category is omitted).
//  4. Known public checkpoints/models (lite->1, haiku->2, sonnet->3, opus->4,
//     flash->2, pro-next/pro-max/pro-orchestrator->4, pro->3, codex->3).
//  5. Profile bucket roles (lite->1, flash_trust->2, 3p_reserve->4,
//     secondary/wtu_offload->3) and WTU family fallback (google->3, anthropic->4).
//  6. FallbackRank (normalized into {1..4}, defaulting to 3).
func CheckpointPricingRank(in CheckpointPricingInput) int {
	cat := strings.ToLower(strings.TrimSpace(in.Category))
	cp := strings.ToLower(strings.TrimSpace(in.Checkpoint))
	fallback := normalizePricingRank(in.FallbackRank)
	if cat == CategoryModelTier || isCrossCheckpointGroup(cp) {
		return fallback
	}
	if in.BaseRank > 0 {
		return min(in.BaseRank, 4)
	}

	var hasLite, hasNext, hasFlashTrust, hasSecondary, hasWTUOffload, has3PReserve bool
	for _, raw := range in.BucketRoles {
		for _, part := range strings.Split(raw, ",") {
			switch strings.ToLower(strings.TrimSpace(part)) {
			case "lite":
				hasLite = true
			case "next":
				hasNext = true
			case "flash_trust":
				hasFlashTrust = true
			case "secondary":
				hasSecondary = true
			case "wtu_offload":
				hasWTUOffload = true
			case "3p_reserve":
				has3PReserve = true
			}
		}
	}
	if hasNext && !hasSecondary {
		return fallback
	}

	if rk := publicCheckpointPricingRank(cp, in.Model, cat == CategoryThinkingEffort); rk > 0 {
		return rk
	}
	switch {
	case hasLite:
		return 1
	case hasFlashTrust:
		return 2
	case has3PReserve:
		return 4
	case hasSecondary || hasWTUOffload:
		return 3
	}
	if strings.EqualFold(strings.TrimSpace(in.BucketUnit), "wtu") {
		switch strings.ToLower(strings.TrimSpace(in.Family)) {
		case "google":
			return 3
		case "anthropic", "openai":
			return 4
		}
	}
	return fallback
}

func isCrossCheckpointGroup(normCP string) bool {
	switch normCP {
	case "next-tier", "next_tier", "next tier", "next":
		return true
	default:
		return false
	}
}

func publicCheckpointPricingRank(normCP, rawModel string, thinkingOnly bool) int {
	target := normCP
	if target == "" || target == "other" {
		target = strings.ToLower(strings.TrimSpace(rawModel))
	}
	if target == "" {
		return 0
	}
	if !thinkingOnly {
		modelToks := modelTokenSet(rawModel)
		if modelToks["pro"] && (modelToks["next"] || modelToks["max"] || modelToks["orchestrator"]) {
			return 4
		}
	}
	toks := modelTokenSet(target)
	switch {
	case toks["lite"]:
		return 1
	case toks["haiku"]:
		return 2
	case toks["sonnet"]:
		return 3
	case toks["opus"]:
		return 4
	case toks["flash"]:
		return 2
	case toks["pro"] && (toks["next"] || toks["max"] || toks["orchestrator"]):
		return 4
	case toks["pro"]:
		return 3
	case toks["codex"]:
		return 3
	default:
		return 0
	}
}

func modelTokenSet(raw string) map[string]bool {
	low := strings.ToLower(strings.TrimSpace(raw))
	if low == "" {
		return nil
	}
	parts := strings.FieldsFunc(low, func(r rune) bool {
		return !((r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'))
	})
	set := make(map[string]bool, len(parts))
	for _, p := range parts {
		set[p] = true
	}
	return set
}

// BillableOutputTokens returns total billable output tokens without
// double-counting thinking tokens when outputTokens already includes them.
// Negative inputs are clamped to 0.
func BillableOutputTokens(outputTokens, thinkingTokens int64, thinkIncludedInOutput bool) int64 {
	out := max(int64(0), outputTokens)
	think := max(int64(0), thinkingTokens)
	if thinkIncludedInOutput {
		return max(out, think)
	}
	return out + think
}

func estimateSegmentCostForRank(rank int, dIn, dCache, dCacheWrite, dOut, dThink int64, dCalls int, thinkIncludedInOutput bool) float64 {
	rates := PriceRatesForRank(rank)
	in := max(int64(0), dIn)
	cache := max(int64(0), dCache)
	cacheWrite := max(int64(0), dCacheWrite)
	billableOut := BillableOutputTokens(dOut, dThink, thinkIncludedInOutput)
	tokCost := (float64(in)*rates.InputPerM +
		float64(cache)*rates.CacheReadPerM +
		float64(cacheWrite)*rates.CacheWritePerM +
		float64(billableOut)*rates.OutputPerM) / 1_000_000.0
	if tokCost <= 0 && dCalls > 0 {
		return float64(dCalls) * rates.PerCallFloor
	}
	return tokCost
}

// EstimateModelSegmentCostUSD estimates USD cost for one usage segment using
// CheckpointPricingRank and BillableOutputTokens so same-checkpoint effort
// rungs share one rate and thinking tokens are not double-counted when
// ThinkIncludedInOutput is true.
func EstimateModelSegmentCostUSD(in SegmentCostInput) float64 {
	rank := CheckpointPricingRank(in.Pricing)
	return estimateSegmentCostForRank(
		rank,
		in.InputTokens,
		in.CacheReadTokens,
		in.CacheWriteTokens,
		in.OutputTokens,
		in.ThinkingTokens,
		in.Calls,
		in.ThinkIncludedInOutput,
	)
}

func resolveBreakEvenRank(hint CheckpointPricingInput, directRank int) int {
	if hint.hasMetadata() {
		if hint.FallbackRank == 0 && directRank > 0 {
			hint.FallbackRank = directRank
		}
		return CheckpointPricingRank(hint)
	}
	if directRank > 0 {
		return normalizePricingRank(directRank)
	}
	return normalizePricingRank(hint.FallbackRank)
}

// EvaluateTaperCacheBreakEven evaluates whether a mid-task switch clears its
// immediate KV-cache re-prefill penalty.
//
// CacheBustUSD is 0 when CacheCold, CachePreserved, or ContextTokens <= 0;
// otherwise it is max(0, ContextTokens*(toInPerM-fromCachePerM)/1e6) (when the
// target's uncached input is cheaper than the source's cached read, any
// immediate first-call gain is credited into ExpectedSavingsUSD instead of
// producing a negative bust cost). Escalations (IsEscalation == true) are never
// blocked. Downward switches require ExpectedSavingsUSD > CacheBustUSD * margin
// (defaulting margin to DefaultCacheBreakEvenMargin = 1.1).
func EvaluateTaperCacheBreakEven(in CacheBreakEvenInput) CacheBreakEvenResult {
	fromRank := resolveBreakEvenRank(in.FromPricing, in.FromRank)
	toRank := resolveBreakEvenRank(in.ToPricing, in.ToRank)
	fromRates := PriceRatesForRank(fromRank)
	toRates := PriceRatesForRank(toRank)

	margin := in.Margin
	if math.IsNaN(margin) || math.IsInf(margin, 0) || margin <= 0 {
		margin = DefaultCacheBreakEvenMargin
	}

	ctxTokens := max(int64(0), in.ContextTokens)
	remCalls := max(0, in.ExpectedRemainingCalls)
	prefixPerCall := max(int64(0), in.ExpectedInputPerCall)
	if prefixPerCall == 0 {
		prefixPerCall = ctxTokens
	}
	newInPerCall := max(int64(0), in.ExpectedNewInputPerCall)
	outPerCall := max(int64(0), in.ExpectedOutputPerCall)
	savedOut := max(int64(0), in.ExpectedSavedOutputTokens)
	savedThink := max(int64(0), in.ExpectedSavedThinkingTokens)

	var (
		cacheBustUSD       float64
		cacheBustTokens    int64
		expectedSavingsUSD float64
		warmPrefixCalls    int
	)
	switch {
	case in.CachePreserved:
		warmPrefixCalls = remCalls
	case in.CacheCold:
		if remCalls > 0 {
			expectedSavingsUSD += float64(prefixPerCall) * (fromRates.InputPerM - toRates.InputPerM) / 1_000_000.0
			warmPrefixCalls = remCalls - 1
		}
	default:
		if ctxTokens > 0 {
			cacheBustTokens = ctxTokens
			rawBust := float64(ctxTokens) * (toRates.InputPerM - fromRates.CacheReadPerM) / 1_000_000.0
			if rawBust > 0 {
				cacheBustUSD = rawBust
			} else if remCalls > 0 {
				expectedSavingsUSD += -rawBust
			}
			warmPrefixCalls = max(0, remCalls-1)
		} else {
			warmPrefixCalls = remCalls
		}
	}

	if warmPrefixCalls > 0 && prefixPerCall > 0 {
		expectedSavingsUSD += float64(warmPrefixCalls) * float64(prefixPerCall) * (fromRates.CacheReadPerM - toRates.CacheReadPerM) / 1_000_000.0
	}
	if remCalls > 0 && newInPerCall > 0 {
		expectedSavingsUSD += float64(remCalls) * float64(newInPerCall) * (fromRates.InputPerM - toRates.InputPerM) / 1_000_000.0
	}

	// Avoid double-counting output rate differential on eliminated tokens:
	// baseOut*fromOut - (baseOut-saved)*toOut = baseOut*(fromOut-toOut) + saved*toOut.
	// If caller supplies saved tokens beyond baseOut (e.g. ExpectedOutputPerCall=0),
	// value the excess at fromOut because those tokens are no longer emitted.
	baseOut := int64(remCalls) * outPerCall
	totalSavedOut := savedOut + savedThink
	if baseOut > 0 {
		expectedSavingsUSD += float64(baseOut) * (fromRates.OutputPerM - toRates.OutputPerM) / 1_000_000.0
	}
	if totalSavedOut > 0 {
		savedInBase := min(totalSavedOut, baseOut)
		extraSaved := totalSavedOut - savedInBase
		expectedSavingsUSD += (float64(savedInBase)*toRates.OutputPerM + float64(extraSaved)*fromRates.OutputPerM) / 1_000_000.0
	}

	requiredSavingsUSD := cacheBustUSD * margin
	res := CacheBreakEvenResult{
		CacheBustUSD:       cacheBustUSD,
		ExpectedSavingsUSD: expectedSavingsUSD,
		RequiredSavingsUSD: requiredSavingsUSD,
		NetSavingsUSD:      expectedSavingsUSD - cacheBustUSD,
		Margin:             margin,
		CacheBustTokens:    cacheBustTokens,
		FromRank:           fromRank,
		ToRank:             toRank,
	}
	if in.IsEscalation {
		res.Allow = true
		res.Reason = "escalation_never_blocked"
		return res
	}
	if expectedSavingsUSD > requiredSavingsUSD {
		res.Allow = true
		res.Reason = "cache_break_even_passed"
		return res
	}
	if cacheBustUSD > 0 {
		res.BlockedByCacheBust = true
		res.Reason = "cache_bust_exceeds_expected_savings"
	} else {
		res.Reason = "no_expected_savings"
	}
	return res
}
