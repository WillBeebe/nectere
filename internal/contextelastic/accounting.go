package contextelastic

import (
	"fmt"
	"strings"
)

func toFariModelPricing(mp ModelPricing) F5ModelPricingIn {
	return F5ModelPricingIn{
		Model: fariUtf8(mp.Model, 128), Metering: fariUtf8(string(mp.Metering), 32),
		UncachedInputPer1m: mp.UncachedInputPer1M, CacheReadPer1m: mp.CacheReadPer1M,
		CacheWritePer1m: mp.CacheWritePer1M, OutputPer1m: mp.OutputPer1M,
		ThinkingPer1m: mp.ThinkingPer1M, CallFloorUsd: mp.CallFloorUSD, PerCallUnitUsd: mp.PerCallUnitUSD,
	}
}

func optI64(p *int64) F5Option[int64] {
	if p == nil {
		return F5Option[int64]{}
	}
	return F5Option[int64]{Some: true, Val: *p}
}

func optBool(p *bool) F5Option[bool] {
	if p == nil {
		return F5Option[bool]{}
	}
	return F5Option[bool]{Some: true, Val: *p}
}

func toFariCursor(c cumulativeCursor) F5UsageCursorVals {
	return F5UsageCursorVals{
		Prompt: optI64(c.prompt), Uncached: optI64(c.uncached), CacheRead: optI64(c.cacheRead),
		CacheWrite: optI64(c.cacheWrite), Completion: optI64(c.completion), VisibleOut: optI64(c.visibleOut),
		Thinking: optI64(c.thinking), Calls: optI64(c.calls), Prefix: optI64(c.prefix),
	}
}

// NormalizationRuleVersion identifies the deterministic counter-normalization
// version attached to every NormalizedUsage record.
const NormalizationRuleVersion = "norm/v1"

// Int64Ptr returns a pointer to v for optional usage counter fields.
func Int64Ptr(v int64) *int64 { return &v }

// BoolPtr returns a pointer to v for explicit usage-inclusion flags.
func BoolPtr(v bool) *bool { return &v }

// UsageCounter captures a single raw provider/session usage observation.
// Pointer fields distinguish an observed zero from a missing/unknown signal
// so missing data never fabricates savings or assumes zero cost.
type UsageCounter struct {
	RuleVersion           string        `json:"rule_version,omitempty"`
	ScopeID               string        `json:"scope_id"`
	SessionIncarnation    string        `json:"session_incarnation"`
	Model                 string        `json:"model,omitempty"`
	Metering              MeteringClass `json:"metering_class"`
	IsCumulative          bool          `json:"is_cumulative,omitempty"`
	ProviderCounterReset  bool          `json:"provider_counter_reset,omitempty"`
	ProviderCacheObserved bool          `json:"provider_cache_observed,omitempty"`

	PromptTokens        *int64 `json:"prompt_tokens,omitempty"`
	UncachedInputTokens *int64 `json:"uncached_input_tokens,omitempty"`
	CacheReadTokens     *int64 `json:"cache_read_tokens,omitempty"`
	CacheWriteTokens    *int64 `json:"cache_write_tokens,omitempty"`

	CompletionTokens    *int64 `json:"completion_tokens,omitempty"`
	VisibleOutputTokens *int64 `json:"visible_output_tokens,omitempty"`
	ThinkingTokens      *int64 `json:"thinking_tokens,omitempty"`

	CallCount *int64 `json:"call_count,omitempty"`

	// Explicit provider inclusion definitions (nil = unknown).
	TotalsIncludeCached   *bool `json:"totals_include_cached,omitempty"`
	TotalsIncludeThinking *bool `json:"totals_include_thinking,omitempty"`

	// Optional untracked global system/tool prefix size reported separately
	// from conversation-attributable context tokens.
	UntrackedProviderPrefixTokens *int64 `json:"untracked_provider_prefix_tokens,omitempty"`
}

// FromUsageCounters adapts a contract UsageCounters record into a UsageCounter delta.
func FromUsageCounters(u UsageCounters, scopeID, sessionID, model string, metering MeteringClass) UsageCounter {
	var uncachedPtr *int64
	if u.UncachedInputTokens > 0 ||
		(u.TotalsIncludeCached && u.InputTokens == u.CacheReadTokens+u.CacheWriteTokens) ||
		(!u.TotalsIncludeCached && u.InputTokens == 0) {
		uncachedPtr = Int64Ptr(u.UncachedInputTokens)
	}
	return UsageCounter{
		RuleVersion:           NormalizationRuleVersion,
		ScopeID:               scopeID,
		SessionIncarnation:    sessionID,
		Model:                 model,
		Metering:              metering,
		ProviderCacheObserved: u.ProviderCacheObserved,
		PromptTokens:          Int64Ptr(u.InputTokens),
		UncachedInputTokens:   uncachedPtr,
		CacheReadTokens:       Int64Ptr(u.CacheReadTokens),
		CacheWriteTokens:      Int64Ptr(u.CacheWriteTokens),
		CompletionTokens:      Int64Ptr(u.OutputTokens),
		ThinkingTokens:        Int64Ptr(u.ThinkingTokens),
		CallCount:             Int64Ptr(1),
		TotalsIncludeCached:   BoolPtr(u.TotalsIncludeCached),
		TotalsIncludeThinking: BoolPtr(u.TotalsIncludeThinking),
	}
}

// Validate checks non-negative bounds on all populated counters and opaque identifiers.
func (u UsageCounter) Validate() error {
	if err := validateRequiredOpaqueTokens([]opaqueField{
		{"usage.scope_id", u.ScopeID},
		{"usage.session_incarnation", u.SessionIncarnation},
	}); err != nil {
		return err
	}
	if err := validateOptionalOpaqueTokens([]opaqueField{
		{"usage.model", u.Model},
	}); err != nil {
		return err
	}
	if u.Metering != "" && !u.Metering.Valid() {
		return fmt.Errorf("%w: usage.metering_class %q invalid", ErrInvalidRecord, u.Metering)
	}
	checks := []struct {
		name string
		ptr  *int64
	}{
		{"prompt_tokens", u.PromptTokens},
		{"uncached_input_tokens", u.UncachedInputTokens},
		{"cache_read_tokens", u.CacheReadTokens},
		{"cache_write_tokens", u.CacheWriteTokens},
		{"completion_tokens", u.CompletionTokens},
		{"visible_output_tokens", u.VisibleOutputTokens},
		{"thinking_tokens", u.ThinkingTokens},
		{"call_count", u.CallCount},
		{"untracked_provider_prefix_tokens", u.UntrackedProviderPrefixTokens},
	}
	for _, c := range checks {
		if c.ptr != nil && *c.ptr < 0 {
			return fmt.Errorf("%w: usage.%s must be >= 0 (got %d)", ErrInvalidRecord, c.name, *c.ptr)
		}
	}
	return nil
}

// NormalizedUsage holds reconciled per-call token, cache, thinking, call-floor,
// and cost estimates with explicit unknown-field tracking and zero double-counting.
type NormalizedUsage struct {
	RuleVersion           string        `json:"rule_version"`
	ScopeID               string        `json:"scope_id"`
	SessionIncarnation    string        `json:"session_incarnation"`
	Model                 string        `json:"model,omitempty"`
	Metering              MeteringClass `json:"metering_class"`
	UncachedInputTokens   int64         `json:"uncached_input_tokens"`
	CacheReadTokens       int64         `json:"cache_read_tokens"`
	CacheWriteTokens      int64         `json:"cache_write_tokens"`
	TotalInputTokens      int64         `json:"total_input_tokens"`
	VisibleOutputTokens   int64         `json:"visible_output_tokens"`
	ThinkingTokens        int64         `json:"thinking_tokens"`
	TotalOutputTokens     int64         `json:"total_output_tokens"`
	ProcessedTokens       int64         `json:"processed_tokens"`
	UntrackedPrefixTokens int64         `json:"untracked_prefix_tokens,omitempty"`
	Calls                 int64         `json:"calls"`
	BillableCalls         int64         `json:"billable_calls"`
	EstimatedCostUSD      float64       `json:"estimated_cost_usd"`
	CallFloorApplied      bool          `json:"call_floor_applied,omitempty"`
	ResetDetected         bool          `json:"reset_detected,omitempty"`
	Anomalous             bool          `json:"anomalous,omitempty"`
	SavingsKnown          bool          `json:"savings_known"`
	UnknownFields         []string      `json:"unknown_fields,omitempty"`
	Raw                   UsageCounter  `json:"raw"`
}

// ToUsageCounters converts n back to contract UsageCounters using exclusive
// uncached/visible fields and explicit totals flags.
func (n NormalizedUsage) ToUsageCounters() UsageCounters {
	return UsageCounters{
		InputTokens:           n.TotalInputTokens,
		UncachedInputTokens:   n.UncachedInputTokens,
		CacheReadTokens:       n.CacheReadTokens,
		CacheWriteTokens:      n.CacheWriteTokens,
		OutputTokens:          n.TotalOutputTokens,
		ThinkingTokens:        n.ThinkingTokens,
		ProviderCacheObserved: n.Raw.ProviderCacheObserved,
		TotalsIncludeCached:   true,
		TotalsIncludeThinking: true,
	}
}

// ModelPricing defines versioned price-table estimates (not invoices) for one
// model/cohort, including per-call minimum floor and call-metered fixed fees.
type ModelPricing struct {
	Model              string        `json:"model"`
	Metering           MeteringClass `json:"metering_class"`
	UncachedInputPer1M float64       `json:"uncached_input_per_1m"`
	CacheReadPer1M     float64       `json:"cache_read_per_1m"`
	CacheWritePer1M    float64       `json:"cache_write_per_1m"`
	OutputPer1M        float64       `json:"output_per_1m"`
	ThinkingPer1M      float64       `json:"thinking_per_1m"`
	CallFloorUSD       float64       `json:"call_floor_usd,omitempty"`
	PerCallUnitUSD     float64       `json:"per_call_unit_usd,omitempty"`
}

// PriceSchedule maps model identifiers to ModelPricing estimates under a pinned revision.
type PriceSchedule struct {
	PriceRevision string                  `json:"price_revision"`
	Models        map[string]ModelPricing `json:"models"`
}

// EstimateCost computes estimated USD for n without mixing incompatible units.
// Missing pricing or unknown metering returns (0, false, false).
func (ps *PriceSchedule) EstimateCost(n NormalizedUsage) (usd float64, floorApplied bool, known bool) {
	if ps == nil {
		return 0, false, false
	}
	mp, hasMP := ps.Models[n.Model]
	o, err := TryF5EstimateUsageCost(
		hasMP, toFariModelPricing(mp), fariUtf8(string(n.Metering), 32), n.Anomalous,
		n.UncachedInputTokens, n.CacheReadTokens, n.CacheWriteTokens,
		n.VisibleOutputTokens, n.ThinkingTokens, n.Calls, n.BillableCalls,
	)
	if err != nil {
		return 0, false, false
	}
	return o.Usd, o.FloorApplied, o.Known
}

type cumulativeCursor struct {
	prompt     *int64
	uncached   *int64
	cacheRead  *int64
	cacheWrite *int64
	completion *int64
	visibleOut *int64
	thinking   *int64
	calls      *int64
	prefix     *int64
}

// UsageNormalizer converts raw cumulative or delta UsageCounter observations
// into reconciled per-call NormalizedUsage records while detecting provider
// counter resets and preserving explicit unknown markers.
type UsageNormalizer struct {
	pricing *PriceSchedule
	cursors map[string]cumulativeCursor
}

// NewUsageNormalizer constructs a normalizer with optional price-schedule estimation.
func NewUsageNormalizer(pricing *PriceSchedule) *UsageNormalizer {
	return &UsageNormalizer{
		pricing: pricing,
		cursors: make(map[string]cumulativeCursor),
	}
}

// Normalize reconciles u into a per-call NormalizedUsage delta without double-counting
// cached or thinking tokens, detecting cumulative counter resets automatically.
func (n *UsageNormalizer) Normalize(u UsageCounter) (NormalizedUsage, error) {
	if err := u.Validate(); err != nil {
		return NormalizedUsage{}, err
	}
	var prev cumulativeCursor
	var hasPrev bool
	if u.IsCumulative {
		key := u.ScopeID + "\x00" + u.SessionIncarnation
		prev, hasPrev = n.cursors[key]
		n.cursors[key] = cumulativeCursor{
			prompt: cloneInt64Ptr(u.PromptTokens), uncached: cloneInt64Ptr(u.UncachedInputTokens),
			cacheRead: cloneInt64Ptr(u.CacheReadTokens), cacheWrite: cloneInt64Ptr(u.CacheWriteTokens),
			completion: cloneInt64Ptr(u.CompletionTokens), visibleOut: cloneInt64Ptr(u.VisibleOutputTokens),
			thinking: cloneInt64Ptr(u.ThinkingTokens), calls: cloneInt64Ptr(u.CallCount),
			prefix: cloneInt64Ptr(u.UntrackedProviderPrefixTokens),
		}
	}
	var hasMP bool
	var mp ModelPricing
	if n.pricing != nil {
		mp, hasMP = n.pricing.Models[u.Model]
	}
	in := F5NormalizeUsageInput{
		RuleVersion: fariUtf8(u.RuleVersion, 64), Metering: fariUtf8(string(u.Metering), 32),
		IsCumulative: u.IsCumulative, ProviderCounterReset: u.ProviderCounterReset,
		HasPrev: hasPrev, Prev: toFariCursor(prev),
		Curr: F5UsageCursorVals{
			Prompt: optI64(u.PromptTokens), Uncached: optI64(u.UncachedInputTokens),
			CacheRead: optI64(u.CacheReadTokens), CacheWrite: optI64(u.CacheWriteTokens),
			Completion: optI64(u.CompletionTokens), VisibleOut: optI64(u.VisibleOutputTokens),
			Thinking: optI64(u.ThinkingTokens), Calls: optI64(u.CallCount), Prefix: optI64(u.UntrackedProviderPrefixTokens),
		},
		TotalsIncludeCached: optBool(u.TotalsIncludeCached), TotalsIncludeThinking: optBool(u.TotalsIncludeThinking),
		HasPricing: hasMP, Pricing: toFariModelPricing(mp),
	}
	o, err := TryF5NormalizeUsageStep(in)
	if err != nil {
		return NormalizedUsage{}, fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if o.Overflow {
		return NormalizedUsage{}, ErrOverflow
	}
	var unks []string
	if len(o.UnknownFields) > 0 {
		unks = o.UnknownFields
	}
	return NormalizedUsage{
		RuleVersion: o.RuleVersion, ScopeID: u.ScopeID, SessionIncarnation: u.SessionIncarnation,
		Model: u.Model, Metering: MeteringClass(o.Metering),
		UncachedInputTokens: o.UncachedInputTokens, CacheReadTokens: o.CacheReadTokens,
		CacheWriteTokens: o.CacheWriteTokens, TotalInputTokens: o.TotalInputTokens,
		VisibleOutputTokens: o.VisibleOutputTokens, ThinkingTokens: o.ThinkingTokens,
		TotalOutputTokens: o.TotalOutputTokens, ProcessedTokens: o.ProcessedTokens,
		UntrackedPrefixTokens: o.UntrackedPrefixTokens, Calls: o.Calls, BillableCalls: o.BillableCalls,
		EstimatedCostUSD: o.EstimatedCostUsd, CallFloorApplied: o.CallFloorApplied,
		ResetDetected: o.ResetDetected, Anomalous: o.Anomalous, SavingsKnown: o.SavingsKnown,
		UnknownFields: unks, Raw: u,
	}, nil
}

// AggregateNormalizedUsage sums distinct per-request NormalizedUsage entries once
// (e.g., across a swarm tree) without double-counting nested subtrees.
func AggregateNormalizedUsage(items []NormalizedUsage) NormalizedUsage {
	if len(items) == 0 {
		return NormalizedUsage{RuleVersion: NormalizationRuleVersion, Metering: MeteringUnknown}
	}
	toItem := func(it NormalizedUsage) F5AggregateUsageItem {
		return F5AggregateUsageItem{
			RuleVersion: fariUtf8(it.RuleVersion, 64), Metering: fariUtf8(string(it.Metering), 32),
			UncachedInputTokens: it.UncachedInputTokens, CacheReadTokens: it.CacheReadTokens,
			CacheWriteTokens: it.CacheWriteTokens, TotalInputTokens: it.TotalInputTokens,
			VisibleOutputTokens: it.VisibleOutputTokens, ThinkingTokens: it.ThinkingTokens,
			TotalOutputTokens: it.TotalOutputTokens, ProcessedTokens: it.ProcessedTokens,
			UntrackedPrefixTokens: it.UntrackedPrefixTokens, Calls: it.Calls, BillableCalls: it.BillableCalls,
			EstimatedCostUsd: it.EstimatedCostUSD, CallFloorApplied: it.CallFloorApplied,
			ResetDetected: it.ResetDetected, Anomalous: it.Anomalous, SavingsKnown: it.SavingsKnown,
			UnknownFields: fariUtf8Slice(it.UnknownFields, 64, 64),
		}
	}
	var acc F5AggregateUsageItem
	for off := 0; off < len(items); off += 2047 {
		end := min(len(items), off+2047)
		chunk := make([]F5AggregateUsageItem, 0, end-off+1)
		if off > 0 {
			chunk = append(chunk, acc)
		}
		for _, it := range items[off:end] {
			chunk = append(chunk, toItem(it))
		}
		acc, _ = TryF5AggregateNormalizedUsage(chunk)
	}
	var unks []string
	if len(acc.UnknownFields) > 0 {
		unks = acc.UnknownFields
	}
	return NormalizedUsage{
		RuleVersion: acc.RuleVersion, Metering: MeteringClass(acc.Metering),
		UncachedInputTokens: acc.UncachedInputTokens, CacheReadTokens: acc.CacheReadTokens,
		CacheWriteTokens: acc.CacheWriteTokens, TotalInputTokens: acc.TotalInputTokens,
		VisibleOutputTokens: acc.VisibleOutputTokens, ThinkingTokens: acc.ThinkingTokens,
		TotalOutputTokens: acc.TotalOutputTokens, ProcessedTokens: acc.ProcessedTokens,
		UntrackedPrefixTokens: acc.UntrackedPrefixTokens, Calls: acc.Calls, BillableCalls: acc.BillableCalls,
		EstimatedCostUSD: acc.EstimatedCostUsd, CallFloorApplied: acc.CallFloorApplied,
		ResetDetected: acc.ResetDetected, Anomalous: acc.Anomalous, SavingsKnown: acc.SavingsKnown,
		UnknownFields: unks,
	}
}

// AmplificationLedger tracks visible input amplification relative to unique
// first-included versioned blocks within one accounting scope, keeping
// untracked provider prefixes separate.
type AmplificationLedger struct {
	ScopeID                 string
	VisibleInputSum         int64
	UniqueFirstIncluded     int64
	UntrackedPrefixSum      int64
	PeakResidentTokens      int64
	CumulativeProcessedSum  int64
	seenVersions            map[string]struct{}
}

// NewAmplificationLedger initializes an amplification ledger for scopeID.
func NewAmplificationLedger(scopeID string) *AmplificationLedger {
	return &AmplificationLedger{
		ScopeID:      scopeID,
		seenVersions: make(map[string]struct{}),
	}
}

// RecordFirstIncluded adds unique first-included tokens for (blockID, version)
// once per versioned block and updates peak resident token tracking.
func (l *AmplificationLedger) RecordFirstIncluded(blockID string, sourceVersion uint64, tokens int64, activeResidentTokens int64) error {
	if l == nil || strings.TrimSpace(blockID) == "" || sourceVersion == 0 || tokens < 0 || activeResidentTokens < 0 {
		return fmt.Errorf("%w: invalid amplification block record", ErrInvalidRecord)
	}
	key := fmt.Sprintf("%s#%d", blockID, sourceVersion)
	if _, exists := l.seenVersions[key]; !exists {
		l.seenVersions[key] = struct{}{}
		sum, err := safeAddInt64(l.UniqueFirstIncluded, tokens)
		if err != nil {
			return err
		}
		l.UniqueFirstIncluded = sum
	}
	if activeResidentTokens > l.PeakResidentTokens {
		l.PeakResidentTokens = activeResidentTokens
	}
	return nil
}

// RecordRequest adds one normalized request's visible input, processed volume,
// and separate untracked provider prefix volume.
func (l *AmplificationLedger) RecordRequest(n NormalizedUsage) error {
	if l == nil {
		return fmt.Errorf("%w: nil amplification ledger", ErrInvalidRecord)
	}
	res, err := TryF5RecordAmpRequest(l.VisibleInputSum, l.UntrackedPrefixSum, l.CumulativeProcessedSum, n.TotalInputTokens, n.UntrackedPrefixTokens, n.ProcessedTokens)
	if err != nil || !res.Ok {
		return ErrOverflow
	}
	l.VisibleInputSum = res.Val.VisibleInputSum
	l.UntrackedPrefixSum = res.Val.UntrackedPrefixSum
	l.CumulativeProcessedSum = res.Val.CumulativeProcessedSum
	return nil
}

// Ratio returns VisibleInputSum / UniqueFirstIncluded when UniqueFirstIncluded > 0.
func (l *AmplificationLedger) Ratio() (float64, bool) {
	if l == nil {
		return 0, false
	}
	t, err := TryF5AmpRatio(l.VisibleInputSum, l.UniqueFirstIncluded)
	if err != nil {
		return 0, false
	}
	return t.F0, t.F1
}

func cloneInt64Ptr(p *int64) *int64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func safeAddInt64(a, b int64) (int64, error) {
	res, err := TryF5SafeAddI64(a, b)
	if err != nil || !res.Ok {
		return 0, ErrOverflow
	}
	return res.Val, nil
}
