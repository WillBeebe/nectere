package routing

import (
	"math"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/swarm/routing/internal/routew5"
)

const (
	// DefaultCacheBreakEvenMargin requires downward switches that bust a warm KV
	// cache to save strictly more than 1.1x the immediate re-prefill bust cost.
	DefaultCacheBreakEvenMargin = 1.1
)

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

func clampStr(s string, maxBytes int) string {
	s = strings.ToValidUTF8(s, "!")
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func lowerClamp(s string, maxBytes int) string {
	return clampStr(strings.ToLower(strings.TrimSpace(s)), maxBytes)
}

func finiteOrZero(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return v
}

func toF5Pricing(in CheckpointPricingInput) F5CheckpointPricingInput {
	roles := make([]string, 0, min(len(in.BucketRoles), 32))
	for _, r := range in.BucketRoles {
		if len(roles) >= 32 {
			break
		}
		roles = append(roles, lowerClamp(r, 128))
	}
	return F5CheckpointPricingInput{
		BucketRoles:  roles,
		Category:     lowerClamp(in.Category, 64),
		Checkpoint:   lowerClamp(in.Checkpoint, 128),
		Model:        lowerClamp(in.Model, 128),
		Family:       lowerClamp(in.Family, 64),
		BucketUnit:   lowerClamp(in.BucketUnit, 64),
		WtuWeight:    finiteOrZero(in.WTUWeight),
		BaseRank:     int64(in.BaseRank),
		FallbackRank: int64(in.FallbackRank),
	}
}

// PriceRatesForRank returns approximate per-rank USD pricing rates via routew5.
func PriceRatesForRank(rank int) PriceRates {
	if r, err := routew5.TryW5PriceRatesForRank(int64(rank)); err == nil {
		return PriceRates{
			InputPerM:      r.InputPerM,
			CacheReadPerM:  r.CacheReadPerM,
			CacheWritePerM: r.CacheWritePerM,
			OutputPerM:     r.OutputPerM,
			PerCallFloor:   r.PerCallFloor,
		}
	}
	if r, err := TryAppPriceRatesForRank(int64(rank)); err == nil {
		return r
	}
	return PriceRates{InputPerM: 3.0, CacheReadPerM: 0.30, CacheWritePerM: 3.75, OutputPerM: 12.0, PerCallFloor: 0.001}
}

// CheckpointPricingRank returns the single base pricing rank (1..4) via Fari 5.
func CheckpointPricingRank(in CheckpointPricingInput) int {
	if r, err := TryAppCheckpointPricingRank(toF5Pricing(in)); err == nil {
		return int(r)
	}
	if n, err := routew5.TryW5NormalizePricingRank(int64(in.FallbackRank)); err == nil {
		return int(n)
	}
	return 3
}

// EstimateModelSegmentCostUSD estimates USD cost for one usage segment via Fari 5.
func EstimateModelSegmentCostUSD(in SegmentCostInput) float64 {
	if c, err := TryAppEstimateModelSegmentCostUsd(F5SegmentCostInput{
		Pricing:               toF5Pricing(in.Pricing),
		InputTokens:           in.InputTokens,
		CacheReadTokens:       in.CacheReadTokens,
		CacheWriteTokens:      in.CacheWriteTokens,
		OutputTokens:          in.OutputTokens,
		ThinkingTokens:        in.ThinkingTokens,
		Calls:                 int64(in.Calls),
		ThinkIncludedInOutput: in.ThinkIncludedInOutput,
	}); err == nil {
		return c
	}
	rank := CheckpointPricingRank(in.Pricing)
	if c, err := routew5.TryW5EstimateSegmentCostForRank(
		int64(rank), in.InputTokens, in.CacheReadTokens, in.CacheWriteTokens,
		in.OutputTokens, in.ThinkingTokens, int64(in.Calls), in.ThinkIncludedInOutput,
	); err == nil {
		return c
	}
	return 0
}

// EvaluateTaperCacheBreakEven evaluates whether a mid-task switch clears its
// immediate KV-cache re-prefill penalty via Fari 5.
func EvaluateTaperCacheBreakEven(in CacheBreakEvenInput) CacheBreakEvenResult {
	res, err := TryAppEvaluateTaperCacheBreakEven(F5CacheBreakEvenInput{
		FromPricing:                 toF5Pricing(in.FromPricing),
		ToPricing:                   toF5Pricing(in.ToPricing),
		Margin:                      finiteOrZero(in.Margin),
		ContextTokens:               in.ContextTokens,
		ExpectedInputPerCall:        in.ExpectedInputPerCall,
		ExpectedNewInputPerCall:     in.ExpectedNewInputPerCall,
		ExpectedOutputPerCall:       in.ExpectedOutputPerCall,
		ExpectedSavedOutputTokens:   in.ExpectedSavedOutputTokens,
		ExpectedSavedThinkingTokens: in.ExpectedSavedThinkingTokens,
		ExpectedRemainingCalls:      int64(in.ExpectedRemainingCalls),
		FromRank:                    int64(in.FromRank),
		ToRank:                      int64(in.ToRank),
		CacheCold:                   in.CacheCold,
		CachePreserved:              in.CachePreserved,
		IsEscalation:                in.IsEscalation,
	})
	if err != nil {
		return CacheBreakEvenResult{Allow: false, BlockedByCacheBust: true, Reason: "fari_eval_error"}
	}
	return CacheBreakEvenResult{
		Reason:             res.Reason,
		CacheBustUSD:       res.CacheBustUsd,
		ExpectedSavingsUSD: res.ExpectedSavingsUsd,
		RequiredSavingsUSD: res.RequiredSavingsUsd,
		NetSavingsUSD:      res.NetSavingsUsd,
		Margin:             res.Margin,
		CacheBustTokens:    res.CacheBustTokens,
		FromRank:           int(res.FromRank),
		ToRank:             int(res.ToRank),
		Allow:              res.Allow,
		BlockedByCacheBust: res.BlockedByCacheBust,
	}
}
