package collective

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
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
	TurnsSinceProgress        int     `json:"turns_since_progress"`
	MemoriaTrustedFresh       bool    `json:"memoria_trusted_fresh"`
	StarterPriorMode          string  `json:"starter_prior_mode,omitempty"`
	StarterTaperProb          float64 `json:"starter_taper_prob,omitempty"`
	StarterWakeSuccessProb    float64 `json:"starter_wake_success_prob,omitempty"`
	StarterLongDurationProb   float64 `json:"starter_long_duration_prob,omitempty"`
	StarterPriorWeight        float64 `json:"starter_prior_weight,omitempty"`
	StarterLocalEvidenceCount int     `json:"starter_local_evidence_count,omitempty"`
	StarterPriorActive        bool    `json:"starter_prior_active,omitempty"`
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
	// Optional fail-closed advisory nudge from verified Starter Memoria
	// taper_cache posterior. Bounded to +/-0.4 logit so it never grants
	// authority or overrides explicit pins, cordons, or Fari safety gates.
	if f.StarterPriorActive && !math.IsNaN(f.StarterTaperProb) && !math.IsInf(f.StarterTaperProb, 0) &&
		f.StarterTaperProb >= 0 && f.StarterTaperProb <= 1 {
		taperLogit += 0.8 * (f.StarterTaperProb - 0.5)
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
	StarterUsedCount      uint64 `json:"starter_used_count,omitempty"`
	StarterAbstainCount   uint64 `json:"starter_abstain_count,omitempty"`
	ExtraProviderCalls    uint64 `json:"extra_provider_calls"`
}

// CogitamusConfig configures CogitamusEvaluator.
type CogitamusConfig struct {
	Config
	Model              InferenceModel
	StarterBundle      *startermemoria.StarterBundle
	StarterEnv         *startermemoria.CompatEnv
	StarterBlendConfig *startermemoria.BlendConfig
	StarterLocalCounts StarterLocalCountsFunc
	StarterEnabled     bool
	MinConfidence      float64
	InferenceTimeout   time.Duration
}

// CogitamusEvaluator implements contract.NativeLoopEvaluator combining bounded
// in-process inference (InferenceModel) with Fari 2 policy guardrails, optional
// fail-closed Starter Memoria advisory priors, and automatic deterministic
// fallback whenever inference fails, times out, panics, or produces
// invalid/low-confidence output (Revision 5 §§2, 5, 8.3).
type CogitamusEvaluator struct {
	det                *DeterministicEvaluator
	model              InferenceModel
	starterBundle      *startermemoria.StarterBundle
	starterLocalCounts StarterLocalCountsFunc
	starterEnv         startermemoria.CompatEnv
	starterBlendCfg    startermemoria.BlendConfig
	minConfidence      float64
	inferenceTimeout   time.Duration
	starterConfigured  bool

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
	env := startermemoria.DefaultCompatEnv()
	if cfg.StarterEnv != nil {
		env = *cfg.StarterEnv
	}
	return &CogitamusEvaluator{
		det:                NewDeterministicEvaluator(baseCfg),
		model:              model,
		starterBundle:      cloneStarterBundle(cfg.StarterBundle),
		starterLocalCounts: cfg.StarterLocalCounts,
		starterEnv:         env,
		starterBlendCfg:    cloneBlendConfig(cfg.StarterBlendConfig),
		minConfidence:      minConf,
		inferenceTimeout:   timeout,
		starterConfigured:  cfg.StarterBundle != nil || cfg.StarterEnabled,
	}
}

// PolicyVersion returns the policy version string (including model identity).
func (c *CogitamusEvaluator) PolicyVersion() string {
	return c.det.cfg.PolicyVersion
}

// Settings returns a copy of the underlying normalized deterministic configuration.
func (c *CogitamusEvaluator) Settings() Config {
	return c.det.cfg
}

// Metrics returns a snapshot of successful vs fallback evaluation counts.
// ExtraProviderCalls is structurally guaranteed to remain 0.
func (c *CogitamusEvaluator) Metrics() EvaluatorMetrics {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.metrics
}

// EvaluateStarterAdvisory evaluates the configured Starter Memoria bundle
// fail-closed for snap without mutating state or granting authority.
func (c *CogitamusEvaluator) EvaluateStarterAdvisory(snap contract.DecisionSnapshot, nowUTC time.Time) StarterAdvisorySnapshot {
	if !c.starterConfigured {
		return StarterAdvisorySnapshot{}
	}
	if nowUTC.IsZero() {
		nowUTC = snap.ObservedAt
	}
	idxCtx := c.det.cfg.Index.readEvalContext(snap.SwarmID)
	return evaluateStarterBundle(c.starterBundle, c.starterEnv, c.starterBlendCfg, c.starterLocalCounts, snap, idxCtx, nowUTC)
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
	// HasAdvice and Advice capture the accepted advisory output passed into the
	// deterministic evaluator when a caller requests an InferenceTrace, so
	// read-only shadow comparison can observe it without a second model call.
	HasAdvice bool
	Advice    InferenceAdvice
	// Fallback reports whether local inference degraded to deterministic fallback.
	Fallback bool
	// Evaluation captures the exact optional callback outputs observed during the
	// underlying DeterministicEvaluator pass when a trace is requested.
	Evaluation EvaluationTrace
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

	var starterAdv StarterAdvisorySnapshot
	if c.starterConfigured {
		if _, isBuiltinLinear := c.model.(*LocalLinearModel); isBuiltinLinear {
			starterAdv = evaluateStarterTaperOnly(c.starterBundle, c.starterEnv, c.starterBlendCfg, c.starterLocalCounts, snap, idxCtx, nowUTC)
		} else {
			starterAdv = evaluateStarterBundle(c.starterBundle, c.starterEnv, c.starterBlendCfg, c.starterLocalCounts, snap, idxCtx, nowUTC)
		}
		applyStarterFeatures(&features, starterAdv)
	}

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
	if starterAdv.Configured {
		if starterAdv.Active {
			c.metrics.StarterUsedCount++
		} else if starterAdv.Abstained {
			c.metrics.StarterAbstainCount++
		}
	}
	if degraded {
		c.metrics.FallbackCount++
	} else {
		c.metrics.InferenceSuccessCount++
	}
	c.mu.Unlock()

	var detTrace *EvaluationTrace
	if trace != nil {
		detTrace = &trace.Evaluation
	}
	if degraded {
		if trace != nil {
			trace.Fallback = true
		}
		return c.det.evaluate(ctx, snap, &pack, nil, true, contract.ReasonFallbackDeterministic, detTrace)
	}
	advice.PolicyVersionOverride = c.det.cfg.PolicyVersion
	if trace != nil {
		trace.HasAdvice = true
		trace.Advice = advice
	}
	return c.det.evaluate(ctx, snap, &pack, &advice, false, "", detTrace)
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
