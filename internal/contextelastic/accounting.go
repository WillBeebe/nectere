package contextelastic

import (
	"fmt"
	"math"
	"slices"
	"strings"
)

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
	if ps == nil || n.Anomalous || n.Metering == MeteringUnknown || n.Metering == "" {
		return 0, false, false
	}
	mp, ok := ps.Models[n.Model]
	if !ok {
		return 0, false, false
	}
	if mp.Metering != "" && mp.Metering != n.Metering {
		return 0, false, false
	}
	for _, rate := range []float64{
		mp.UncachedInputPer1M, mp.CacheReadPer1M, mp.CacheWritePer1M,
		mp.OutputPer1M, mp.ThinkingPer1M, mp.CallFloorUSD, mp.PerCallUnitUSD,
	} {
		if math.IsNaN(rate) || math.IsInf(rate, 0) || rate < 0 {
			return 0, false, false
		}
	}
	if n.Metering == MeteringCall {
		if mp.PerCallUnitUSD <= 0 {
			// Call-metered quota units are distinct from dollars when no unit fee exists.
			return 0, false, false
		}
		return float64(n.BillableCalls) * mp.PerCallUnitUSD, false, true
	}
	// Token-metered pricing (with optional per-call minimum floor).
	thinkRate := mp.ThinkingPer1M
	if thinkRate == 0 {
		thinkRate = mp.OutputPer1M
	}
	tokenCost := (float64(n.UncachedInputTokens)*mp.UncachedInputPer1M +
		float64(n.CacheReadTokens)*mp.CacheReadPer1M +
		float64(n.CacheWriteTokens)*mp.CacheWritePer1M +
		float64(n.VisibleOutputTokens)*mp.OutputPer1M +
		float64(n.ThinkingTokens)*thinkRate) / 1_000_000.0
	floorCost := float64(n.Calls) * mp.CallFloorUSD
	if mp.CallFloorUSD > 0 && n.Calls > 0 && floorCost > tokenCost {
		return floorCost, true, true
	}
	return tokenCost, false, true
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
	ruleVer := u.RuleVersion
	if ruleVer == "" {
		ruleVer = NormalizationRuleVersion
	}
	metering := u.Metering
	if metering == "" {
		metering = MeteringUnknown
	}

	delta := u
	resetDetected := u.ProviderCounterReset
	if u.IsCumulative {
		key := u.ScopeID + "\x00" + u.SessionIncarnation
		prev, seen := n.cursors[key]
		if seen && !resetDetected {
			if counterDecreased(prev.prompt, u.PromptTokens) ||
				counterDecreased(prev.uncached, u.UncachedInputTokens) ||
				counterDecreased(prev.cacheRead, u.CacheReadTokens) ||
				counterDecreased(prev.cacheWrite, u.CacheWriteTokens) ||
				counterDecreased(prev.completion, u.CompletionTokens) ||
				counterDecreased(prev.visibleOut, u.VisibleOutputTokens) ||
				counterDecreased(prev.thinking, u.ThinkingTokens) ||
				counterDecreased(prev.calls, u.CallCount) ||
				counterDecreased(prev.prefix, u.UntrackedProviderPrefixTokens) {
				resetDetected = true
			}
		}
		if seen && !resetDetected {
			delta.PromptTokens = diffPtr(prev.prompt, u.PromptTokens)
			delta.UncachedInputTokens = diffPtr(prev.uncached, u.UncachedInputTokens)
			delta.CacheReadTokens = diffPtr(prev.cacheRead, u.CacheReadTokens)
			delta.CacheWriteTokens = diffPtr(prev.cacheWrite, u.CacheWriteTokens)
			delta.CompletionTokens = diffPtr(prev.completion, u.CompletionTokens)
			delta.VisibleOutputTokens = diffPtr(prev.visibleOut, u.VisibleOutputTokens)
			delta.ThinkingTokens = diffPtr(prev.thinking, u.ThinkingTokens)
			delta.CallCount = diffPtr(prev.calls, u.CallCount)
			delta.UntrackedProviderPrefixTokens = diffPtr(prev.prefix, u.UntrackedProviderPrefixTokens)
		}
		n.cursors[key] = cumulativeCursor{
			prompt:     cloneInt64Ptr(u.PromptTokens),
			uncached:   cloneInt64Ptr(u.UncachedInputTokens),
			cacheRead:  cloneInt64Ptr(u.CacheReadTokens),
			cacheWrite: cloneInt64Ptr(u.CacheWriteTokens),
			completion: cloneInt64Ptr(u.CompletionTokens),
			visibleOut: cloneInt64Ptr(u.VisibleOutputTokens),
			thinking:   cloneInt64Ptr(u.ThinkingTokens),
			calls:      cloneInt64Ptr(u.CallCount),
			prefix:     cloneInt64Ptr(u.UntrackedProviderPrefixTokens),
		}
	}

	out := NormalizedUsage{
		RuleVersion:        ruleVer,
		ScopeID:            u.ScopeID,
		SessionIncarnation: u.SessionIncarnation,
		Model:              u.Model,
		Metering:           metering,
		ResetDetected:      resetDetected,
		SavingsKnown:       true,
		Raw:                u,
	}
	var unknowns []string
	addUnknown := func(field string) {
		if !slices.Contains(unknowns, field) {
			unknowns = append(unknowns, field)
		}
	}

	if metering == MeteringUnknown {
		addUnknown("metering_class")
		out.SavingsKnown = false
	}

	// Reconcile input/cache tokens without double-counting.
	reconcileInput(&delta, &out, addUnknown)

	// Reconcile output/thinking tokens without double-counting.
	reconcileOutput(&delta, &out, addUnknown)

	if delta.UntrackedProviderPrefixTokens != nil {
		if *delta.UntrackedProviderPrefixTokens < 0 {
			out.Anomalous = true
			out.SavingsKnown = false
			addUnknown("untracked_provider_prefix_tokens")
		} else {
			out.UntrackedPrefixTokens = *delta.UntrackedProviderPrefixTokens
		}
	}

	if delta.CallCount != nil {
		out.Calls = *delta.CallCount
	} else {
		out.Calls = 1
		if u.IsCumulative {
			addUnknown("call_count")
		}
	}
	if out.Metering == MeteringCall {
		out.BillableCalls = out.Calls
	}

	var err error
	out.ProcessedTokens, err = safeAddInt64(out.TotalInputTokens, out.TotalOutputTokens)
	if err != nil {
		return NormalizedUsage{}, err
	}

	if out.Anomalous || len(unknowns) > 0 {
		out.SavingsKnown = false
	}
	if n.pricing != nil {
		usd, floorApplied, priceKnown := n.pricing.EstimateCost(out)
		out.EstimatedCostUSD = usd
		out.CallFloorApplied = floorApplied
		if !priceKnown {
			addUnknown("pricing")
			out.SavingsKnown = false
		}
	} else {
		addUnknown("pricing")
		out.SavingsKnown = false
	}
	slices.Sort(unknowns)
	out.UnknownFields = unknowns
	return out, nil
}

func reconcileInput(d *UsageCounter, out *NormalizedUsage, addUnknown func(string)) {
	var cacheRead, cacheWrite int64
	if d.CacheReadTokens != nil {
		cacheRead = *d.CacheReadTokens
	} else {
		addUnknown("cache_read_tokens")
	}
	if d.CacheWriteTokens != nil {
		cacheWrite = *d.CacheWriteTokens
	} else {
		addUnknown("cache_write_tokens")
	}
	out.CacheReadTokens = cacheRead
	out.CacheWriteTokens = cacheWrite
	cacheTotal := cacheRead + cacheWrite

	if d.PromptTokens == nil {
		if d.UncachedInputTokens != nil {
			out.UncachedInputTokens = *d.UncachedInputTokens
			out.TotalInputTokens = out.UncachedInputTokens + cacheTotal
		} else {
			addUnknown("prompt_tokens")
			out.TotalInputTokens = cacheTotal
			out.SavingsKnown = false
		}
		return
	}

	prompt := *d.PromptTokens
	switch {
	case d.TotalsIncludeCached != nil && *d.TotalsIncludeCached:
		if prompt < cacheTotal {
			out.Anomalous = true
			out.SavingsKnown = false
			addUnknown("prompt_cache_reconcile")
			out.TotalInputTokens = max(prompt, cacheTotal)
			return
		}
		uncached := prompt - cacheTotal
		if d.UncachedInputTokens != nil && *d.UncachedInputTokens != uncached {
			out.Anomalous = true
			out.SavingsKnown = false
			addUnknown("prompt_cache_reconcile")
			out.UncachedInputTokens = *d.UncachedInputTokens
			out.TotalInputTokens = *d.UncachedInputTokens + cacheTotal
			return
		}
		out.UncachedInputTokens = uncached
		out.TotalInputTokens = prompt

	case d.TotalsIncludeCached != nil && !*d.TotalsIncludeCached:
		// PromptTokens already excludes cached tokens.
		if d.UncachedInputTokens != nil && *d.UncachedInputTokens != prompt {
			out.Anomalous = true
			out.SavingsKnown = false
			addUnknown("prompt_cache_reconcile")
			out.UncachedInputTokens = *d.UncachedInputTokens
			out.TotalInputTokens = *d.UncachedInputTokens + cacheTotal
			return
		}
		out.UncachedInputTokens = prompt
		out.TotalInputTokens = prompt + cacheTotal

	default:
		// Inclusion rule unknown: use explicit UncachedInputTokens if supplied,
		// otherwise preserve PromptTokens without speculative addition.
		addUnknown("totals_include_cached")
		out.SavingsKnown = false
		if d.UncachedInputTokens != nil {
			out.UncachedInputTokens = *d.UncachedInputTokens
			out.TotalInputTokens = *d.UncachedInputTokens + cacheTotal
		} else if d.CacheReadTokens == nil && d.CacheWriteTokens == nil {
			out.UncachedInputTokens = prompt
			out.TotalInputTokens = prompt
		} else {
			out.TotalInputTokens = max(prompt, cacheTotal)
		}
	}
}

func reconcileOutput(d *UsageCounter, out *NormalizedUsage, addUnknown func(string)) {
	var thinking int64
	if d.ThinkingTokens != nil {
		thinking = *d.ThinkingTokens
	} else {
		addUnknown("thinking_tokens")
	}
	out.ThinkingTokens = thinking

	if d.CompletionTokens == nil {
		if d.VisibleOutputTokens != nil {
			out.VisibleOutputTokens = *d.VisibleOutputTokens
			out.TotalOutputTokens = out.VisibleOutputTokens + thinking
		} else {
			addUnknown("completion_tokens")
			out.TotalOutputTokens = thinking
			out.SavingsKnown = false
		}
		return
	}

	comp := *d.CompletionTokens
	switch {
	case d.TotalsIncludeThinking != nil && *d.TotalsIncludeThinking:
		if comp < thinking {
			out.Anomalous = true
			out.SavingsKnown = false
			addUnknown("completion_thinking_reconcile")
			out.TotalOutputTokens = max(comp, thinking)
			return
		}
		visible := comp - thinking
		if d.VisibleOutputTokens != nil && *d.VisibleOutputTokens != visible {
			out.Anomalous = true
			out.SavingsKnown = false
			addUnknown("completion_thinking_reconcile")
			out.VisibleOutputTokens = *d.VisibleOutputTokens
			out.TotalOutputTokens = *d.VisibleOutputTokens + thinking
			return
		}
		out.VisibleOutputTokens = visible
		out.TotalOutputTokens = comp

	case d.TotalsIncludeThinking != nil && !*d.TotalsIncludeThinking:
		if d.VisibleOutputTokens != nil && *d.VisibleOutputTokens != comp {
			out.Anomalous = true
			out.SavingsKnown = false
			addUnknown("completion_thinking_reconcile")
			out.VisibleOutputTokens = *d.VisibleOutputTokens
			out.TotalOutputTokens = *d.VisibleOutputTokens + thinking
			return
		}
		out.VisibleOutputTokens = comp
		out.TotalOutputTokens = comp + thinking

	default:
		addUnknown("totals_include_thinking")
		out.SavingsKnown = false
		if d.VisibleOutputTokens != nil {
			out.VisibleOutputTokens = *d.VisibleOutputTokens
			out.TotalOutputTokens = *d.VisibleOutputTokens + thinking
		} else if d.ThinkingTokens == nil {
			out.VisibleOutputTokens = comp
			out.TotalOutputTokens = comp
		} else {
			out.TotalOutputTokens = max(comp, thinking)
		}
	}
}

// AggregateNormalizedUsage sums distinct per-request NormalizedUsage entries once
// (e.g., across a swarm tree) without double-counting nested subtrees.
func AggregateNormalizedUsage(items []NormalizedUsage) NormalizedUsage {
	if len(items) == 0 {
		return NormalizedUsage{RuleVersion: NormalizationRuleVersion, Metering: MeteringUnknown}
	}
	agg := NormalizedUsage{
		RuleVersion:  items[0].RuleVersion,
		Metering:     items[0].Metering,
		SavingsKnown: true,
	}
	unknownSet := make(map[string]bool)
	for _, it := range items {
		agg.UncachedInputTokens += it.UncachedInputTokens
		agg.CacheReadTokens += it.CacheReadTokens
		agg.CacheWriteTokens += it.CacheWriteTokens
		agg.TotalInputTokens += it.TotalInputTokens
		agg.VisibleOutputTokens += it.VisibleOutputTokens
		agg.ThinkingTokens += it.ThinkingTokens
		agg.TotalOutputTokens += it.TotalOutputTokens
		agg.ProcessedTokens += it.ProcessedTokens
		agg.UntrackedPrefixTokens += it.UntrackedPrefixTokens
		agg.Calls += it.Calls
		agg.BillableCalls += it.BillableCalls
		agg.EstimatedCostUSD += it.EstimatedCostUSD
		if it.CallFloorApplied {
			agg.CallFloorApplied = true
		}
		if it.ResetDetected {
			agg.ResetDetected = true
		}
		if it.Anomalous {
			agg.Anomalous = true
		}
		if !it.SavingsKnown {
			agg.SavingsKnown = false
		}
		if it.Metering != agg.Metering {
			agg.Metering = MeteringUnknown
			unknownSet["mixed_metering_cohorts"] = true
			agg.SavingsKnown = false
		}
		for _, uf := range it.UnknownFields {
			unknownSet[uf] = true
		}
	}
	for uf := range unknownSet {
		agg.UnknownFields = append(agg.UnknownFields, uf)
	}
	slices.Sort(agg.UnknownFields)
	return agg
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
	visInput := n.TotalInputTokens - n.UntrackedPrefixTokens
	if visInput < 0 {
		visInput = 0
	}
	var err error
	l.VisibleInputSum, err = safeAddInt64(l.VisibleInputSum, visInput)
	if err != nil {
		return err
	}
	l.UntrackedPrefixSum, err = safeAddInt64(l.UntrackedPrefixSum, n.UntrackedPrefixTokens)
	if err != nil {
		return err
	}
	l.CumulativeProcessedSum, err = safeAddInt64(l.CumulativeProcessedSum, n.ProcessedTokens)
	return err
}

// Ratio returns VisibleInputSum / UniqueFirstIncluded when UniqueFirstIncluded > 0.
func (l *AmplificationLedger) Ratio() (float64, bool) {
	if l == nil || l.UniqueFirstIncluded <= 0 {
		return 0, false
	}
	return float64(l.VisibleInputSum) / float64(l.UniqueFirstIncluded), true
}

func counterDecreased(prev, curr *int64) bool {
	return prev != nil && curr != nil && *curr < *prev
}

func diffPtr(prev, curr *int64) *int64 {
	if curr == nil {
		return nil
	}
	if prev == nil {
		v := *curr
		return &v
	}
	v := *curr - *prev
	return &v
}

func cloneInt64Ptr(p *int64) *int64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func safeAddInt64(a, b int64) (int64, error) {
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		return 0, ErrOverflow
	}
	return a + b, nil
}
