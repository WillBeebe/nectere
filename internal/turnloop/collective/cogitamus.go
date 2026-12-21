package collective

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// ErrInferenceDegraded is wrapped when local Cogitamus inference fails, times
// out, panics, or returns invalid/low-confidence output, triggering automatic
// deterministic fallback.
var ErrInferenceDegraded = errors.New("turnloop/collective: local inference degraded")

// CollectiveFeatures is the strictly bounded, privacy-safe numeric and
// categorical feature vector passed to an in-process InferenceModel. It never
// contains raw prompts, transcripts, file paths, or sibling swarm task text.
type CollectiveFeatures struct {
	ReadyTasks           int     `json:"ready_tasks"`
	EligibleReviews      int     `json:"eligible_reviews"`
	BlockedTasks         int     `json:"blocked_tasks"`
	ActiveLeases         int     `json:"active_leases"`
	SafeYieldLeases      int     `json:"safe_yield_leases"`
	SplitCandidatesSafe  int     `json:"split_candidates_safe"`
	PendingLaunches      int     `json:"pending_launches"`
	EffectiveOpenings    int     `json:"effective_openings"`
	FittingCount         int     `json:"fitting_count"`
	DeferredCount        int     `json:"deferred_count"`
	SerialFrontier       bool    `json:"serial_frontier"`
	PoolFreeCPUFrac      float64 `json:"pool_free_cpu_frac"`
	PoolFreeMemFrac      float64 `json:"pool_free_mem_frac"`
	BudgetRemainingFrac  float64 `json:"budget_remaining_frac"`
	QuotaRemainingFrac   float64 `json:"quota_remaining_frac"`
	BlockedSiblingSwarms int     `json:"blocked_sibling_swarms"`
	WaitingSiblingSwarms int     `json:"waiting_sibling_swarms"`
	OldestSiblingWaitSec float64 `json:"oldest_sibling_wait_sec"`
	TurnsSinceProgress   int     `json:"turns_since_progress"`
	MemoriaTrustedFresh  bool    `json:"memoria_trusted_fresh"`
}

// InferenceAdvice is the bounded advisory output returned by an in-process
// InferenceModel. Advice never grants authority, bypasses pins, exceeds
// capacity fit, or creates duplicate launches.
type InferenceAdvice struct {
	Confidence            float64 `json:"confidence"`
	PreferYield           bool    `json:"prefer_yield,omitempty"`
	SuggestTaper          bool    `json:"suggest_taper,omitempty"`
	SuggestedProfileID    string  `json:"suggested_profile_id,omitempty"`
	SuppressGraphSplits   bool    `json:"suppress_graph_splits,omitempty"`
	PolicyVersionOverride string  `json:"-"`
}

// Validate rejects NaN/Inf or out-of-range confidence scores fail-closed.
func (a InferenceAdvice) Validate() error {
	if math.IsNaN(a.Confidence) || math.IsInf(a.Confidence, 0) || a.Confidence < 0 || a.Confidence > 1 {
		return fmt.Errorf("%w: invalid confidence %v", ErrInferenceDegraded, a.Confidence)
	}
	return nil
}

// InferenceModel is a strictly local, bounded, in-process scoring engine.
// Implementations MUST NOT make external provider/network/LLM calls and MUST
// NOT mutate live weights online (Revision 5 §§5, 8.3).
type InferenceModel interface {
	ModelVersion() string
	Infer(ctx context.Context, features CollectiveFeatures) (InferenceAdvice, error)
}

// LocalLinearModel is a frozen-weight, zero-allocation, deterministic local
// scoring model embedded directly in Go. Weights are immutable constants
// (no online weight mutation) and evaluation completes in microseconds with
// zero external provider calls.
type LocalLinearModel struct {
	version       string
	minConfidence float64
}

// NewLocalLinearModel returns the frozen v1 in-process Cogitamus scoring model.
func NewLocalLinearModel() *LocalLinearModel {
	return &LocalLinearModel{
		version:       "cogitamus-local-linear/v1",
		minConfidence: 0.55,
	}
}

// ModelVersion returns the frozen model version string.
func (m *LocalLinearModel) ModelVersion() string {
	return m.version
}

// Infer evaluates frozen linear logits over bounded CollectiveFeatures without
// network I/O, external provider calls, or mutable state.
func (m *LocalLinearModel) Infer(ctx context.Context, f CollectiveFeatures) (InferenceAdvice, error) {
	if err := ctx.Err(); err != nil {
		return InferenceAdvice{}, err
	}

	// Frozen linear score for voluntary yield: positive when a sibling swarm is
	// compute-blocked, we have a safe yield point, and we have no urgent ready burst.
	yieldLogit := -1.8
	if f.BlockedSiblingSwarms > 0 {
		yieldLogit += 1.6
	}
	if f.SafeYieldLeases > 0 {
		yieldLogit += 1.2
	}
	if f.ReadyTasks == 0 && f.EligibleReviews == 0 {
		yieldLogit += 0.8
	} else {
		yieldLogit -= 1.4
	}
	if f.OldestSiblingWaitSec >= 30 {
		yieldLogit += 0.5
	}
	yieldProb := sigmoid(yieldLogit)

	// Frozen linear score for downward model taper under tight budget/quota.
	taperLogit := -1.6
	if f.BudgetRemainingFrac > 0 && f.BudgetRemainingFrac <= 0.25 {
		taperLogit += 1.5
	}
	if f.QuotaRemainingFrac > 0 && f.QuotaRemainingFrac <= 0.25 {
		taperLogit += 1.3
	}
	if f.TurnsSinceProgress >= 2 {
		taperLogit -= 0.4
	}
	taperProb := sigmoid(taperLogit)

	// Suppress speculative splits when pool free memory is heavily constrained.
	suppressSplits := f.PoolFreeMemFrac < 0.10 && f.DeferredCount > 0

	// Confidence reflects bounded margin clarity (high when signals are clear).
	conf := max(yieldProb, 1-yieldProb)
	if tConf := max(taperProb, 1-taperProb); tConf < conf {
		conf = tConf
	}

	return InferenceAdvice{
		Confidence:          conf,
		PreferYield:         yieldProb >= m.minConfidence,
		SuggestTaper:        taperProb >= m.minConfidence,
		SuppressGraphSplits: suppressSplits,
	}, nil
}

func sigmoid(x float64) float64 {
	return 1.0 / (1.0 + math.Exp(-x))
}

// EvaluatorMetrics tracks successful Cogitamus assessments separately from
// degraded fallbacks and proves zero extra provider calls (Revision 5 §§5, 8.5).
type EvaluatorMetrics struct {
	TotalEvaluations      uint64 `json:"total_evaluations"`
	InferenceSuccessCount uint64 `json:"inference_success_count"`
	FallbackCount         uint64 `json:"fallback_count"`
	MemoriaAbstainCount   uint64 `json:"memoria_abstain_count"`
	ExtraProviderCalls    uint64 `json:"extra_provider_calls"`
}

// CogitamusConfig configures CogitamusEvaluator.
type CogitamusConfig struct {
	Config
	Model            InferenceModel
	MinConfidence    float64
	InferenceTimeout time.Duration
}

// CogitamusEvaluator implements contract.NativeLoopEvaluator combining bounded
// in-process inference (InferenceModel) with Fari 2 policy guardrails and
// automatic deterministic fallback whenever inference fails, times out, panics,
// or produces invalid/low-confidence output (Revision 5 §§2, 5, 8.3).
type CogitamusEvaluator struct {
	det              *DeterministicEvaluator
	model            InferenceModel
	minConfidence    float64
	inferenceTimeout time.Duration

	mu      sync.Mutex
	metrics EvaluatorMetrics
}

// NewCogitamusEvaluator constructs a native bounded Cogitamus collective evaluator.
func NewCogitamusEvaluator(cfg CogitamusConfig) *CogitamusEvaluator {
	baseCfg := normalizeConfig(cfg.Config, DefaultCogitamusPolicyVersion)
	model := cfg.Model
	if model == nil {
		model = NewLocalLinearModel()
	}
	minConf := cfg.MinConfidence
	if minConf <= 0 || minConf > 1 {
		minConf = 0.50
	}
	timeout := cfg.InferenceTimeout
	if timeout <= 0 {
		timeout = 2 * time.Millisecond
	}
	return &CogitamusEvaluator{
		det:              NewDeterministicEvaluator(baseCfg),
		model:            model,
		minConfidence:    minConf,
		inferenceTimeout: timeout,
	}
}

// PolicyVersion returns the policy version string (including model identity).
func (c *CogitamusEvaluator) PolicyVersion() string {
	return c.det.cfg.PolicyVersion
}

// Metrics returns a snapshot of successful vs fallback evaluation counts.
// ExtraProviderCalls is structurally guaranteed to remain 0.
func (c *CogitamusEvaluator) Metrics() EvaluatorMetrics {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.metrics
}

// Evaluate runs bounded in-process Cogitamus inference over snap and falls back
// deterministically on any inference error, timeout, panic, or low-confidence
// result while preserving valid ready-task dispatch and independent reviews.
func (c *CogitamusEvaluator) Evaluate(ctx context.Context, snap contract.DecisionSnapshot) (contract.DecisionBatch, error) {
	return c.evaluate(ctx, snap, nil)
}

// InferenceTrace belongs to one evaluation. It never enters the decision batch.
type InferenceTrace struct {
	// PostCallTimeout means that the evaluator discarded a returned result
	// at its deadline check. A model observer can finish before that check.
	PostCallTimeout bool
}

// EvaluateWithInferenceTrace exposes the evaluator's own deadline observation
// to the replay audit without inferring it from the whole decision's latency.
func (c *CogitamusEvaluator) EvaluateWithInferenceTrace(ctx context.Context, snap contract.DecisionSnapshot) (batch contract.DecisionBatch, trace InferenceTrace, err error) {
	batch, err = c.evaluate(ctx, snap, &trace)
	return
}

func (c *CogitamusEvaluator) evaluate(ctx context.Context, snap contract.DecisionSnapshot, trace *InferenceTrace) (contract.DecisionBatch, error) {
	if err := ctx.Err(); err != nil {
		return contract.DecisionBatch{}, err
	}
	if err := snap.Validate(); err != nil {
		return contract.DecisionBatch{}, err
	}

	nowUTC := snap.ObservedAt
	if c.det.cfg.Clock != nil {
		if clkUTC := c.det.cfg.Clock.NowUTC(); !clkUTC.IsZero() {
			nowUTC = clkUTC
		}
	}
	abstained, _ := snap.MemoryPin.ShouldAbstain(nowUTC)

	pack := PackFrontier(snap)
	idxCtx := c.det.cfg.Index.readEvalContext(snap.SwarmID)
	features := extractFeatures(snap, pack, idxCtx, !abstained)

	advice, inferErr := c.runBoundedInference(ctx, features, trace)
	if ctx.Err() != nil {
		return contract.DecisionBatch{}, ctx.Err()
	}
	degraded := false
	if inferErr != nil {
		degraded = true
	} else if err := advice.Validate(); err != nil {
		degraded = true
	} else if advice.Confidence < c.minConfidence {
		degraded = true
	}

	c.mu.Lock()
	c.metrics.TotalEvaluations++
	if abstained {
		c.metrics.MemoriaAbstainCount++
	}
	if degraded {
		c.metrics.FallbackCount++
	} else {
		c.metrics.InferenceSuccessCount++
	}
	c.mu.Unlock()

	if degraded {
		return c.det.evaluate(ctx, snap, &pack, nil, true, contract.ReasonFallbackDeterministic)
	}
	advice.PolicyVersionOverride = c.det.cfg.PolicyVersion
	return c.det.evaluate(ctx, snap, &pack, &advice, false, "")
}

func (c *CogitamusEvaluator) runBoundedInference(ctx context.Context, features CollectiveFeatures, trace *InferenceTrace) (out InferenceAdvice, err error) {
	if c.model == nil {
		return InferenceAdvice{}, fmt.Errorf("%w: nil inference model", ErrInferenceDegraded)
	}
	inferCtx, cancel := context.WithTimeout(ctx, c.inferenceTimeout)
	defer cancel()

	defer func() {
		if r := recover(); r != nil {
			out = InferenceAdvice{}
			err = fmt.Errorf("%w: inference panic: %v", ErrInferenceDegraded, r)
		}
	}()

	start := time.Now()
	res, callErr := c.model.Infer(inferCtx, features)
	if callErr != nil {
		return InferenceAdvice{}, fmt.Errorf("%w: %v", ErrInferenceDegraded, callErr)
	}
	elapsed := time.Since(start) > c.inferenceTimeout
	if elapsed || inferCtx.Err() != nil {
		if trace != nil {
			trace.PostCallTimeout = elapsed || errors.Is(inferCtx.Err(), context.DeadlineExceeded)
		}
		return InferenceAdvice{}, fmt.Errorf("%w: inference exceeded bounded timeout %s", ErrInferenceDegraded, c.inferenceTimeout)
	}
	return res, nil
}

func extractFeatures(
	snap contract.DecisionSnapshot,
	pack PackingResult,
	idxCtx indexContextSnapshot,
	memoriaTrustedFresh bool,
) CollectiveFeatures {
	safeSplits := 0
	for _, sc := range snap.Frontier.SplitCandidates {
		if sc.IsParallelSafe() {
			safeSplits++
		}
	}
	cpuFrac := 0.0
	if snap.Pool.Envelope.CPUMilli > 0 {
		cpuFrac = float64(snap.Pool.Free.CPUMilli) / float64(snap.Pool.Envelope.CPUMilli)
	}
	memFrac := 0.0
	if snap.Pool.Envelope.MemoryMiB > 0 {
		memFrac = float64(snap.Pool.Free.MemoryMiB) / float64(snap.Pool.Envelope.MemoryMiB)
	}
	return CollectiveFeatures{
		ReadyTasks:           len(snap.Frontier.ReadyTasks),
		EligibleReviews:      len(snap.Frontier.EligibleReviews),
		BlockedTasks:         len(snap.Frontier.BlockedTasks),
		ActiveLeases:         len(snap.Frontier.ActiveLeases),
		SafeYieldLeases:      countSafeYieldLeases(snap.Frontier.ActiveLeases),
		SplitCandidatesSafe:  safeSplits,
		PendingLaunches:      snap.Frontier.PendingLaunches,
		EffectiveOpenings:    pack.EffectiveOpenings,
		FittingCount:         pack.TotalFitting(),
		DeferredCount:        pack.TotalDeferred(),
		SerialFrontier:       snap.Frontier.SerialFrontier,
		PoolFreeCPUFrac:      cpuFrac,
		PoolFreeMemFrac:      memFrac,
		BudgetRemainingFrac:  float64(snap.Quota.BudgetRemainingPct) / 100.0,
		QuotaRemainingFrac:   float64(snap.Quota.QuotaRemainingPct) / 100.0,
		BlockedSiblingSwarms: snap.Pool.Contention.BlockedSwarmCount,
		WaitingSiblingSwarms: snap.Pool.Contention.WaitingSwarmCount,
		OldestSiblingWaitSec: snap.Pool.Contention.OldestEligibleWait.Seconds(),
		TurnsSinceProgress:   idxCtx.turnsSinceProgress,
		MemoriaTrustedFresh:  memoriaTrustedFresh,
	}
}
