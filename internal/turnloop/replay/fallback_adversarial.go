package replay

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/elastic"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/revision"
)

const (
	// productionDefaultInferenceTimeout mirrors collective.NewCogitamusEvaluator's
	// untouched production default (collective/cogitamus.go:200).
	productionDefaultInferenceTimeout = 2 * time.Millisecond

	// learnedPathTestTimeout is an explicit bounded test-only InferenceTimeout
	// used solely for deterministic learned-path conformance under heavy host
	// test concurrency. It MUST NOT be used to claim production latency or
	// production timeout reliability.
	learnedPathTestTimeout = 100 * time.Millisecond

	// defaultCogitamusMinConfidence mirrors collective.NewCogitamusEvaluator's
	// untouched production default (collective/cogitamus.go:196).
	defaultCogitamusMinConfidence = 0.50
)

type observedInferenceCall struct {
	invoked      bool
	panicked     bool
	panicVal     any
	entryErr     error
	exitErr      error
	hasDeadline  bool
	deadlineRem0 time.Duration
	deadlineRem1 time.Duration
	inferDur     time.Duration
	advice       collective.InferenceAdvice
	callErr      error
}

func (o observedInferenceCall) formatDiag() string {
	return fmt.Sprintf("invoked=%t panicked=%t entryErr=%v exitErr=%v hasDeadline=%t remEntry=%v remExit=%v inferDur=%v callErr=%v conf=%.4f",
		o.invoked, o.panicked, o.entryErr, o.exitErr, o.hasDeadline,
		o.deadlineRem0, o.deadlineRem1, o.inferDur, o.callErr, o.advice.Confidence)
}

type observingInferenceModel struct {
	inner collective.InferenceModel

	mu   sync.Mutex
	last observedInferenceCall
}

func newObservingInferenceModel(inner collective.InferenceModel) *observingInferenceModel {
	return &observingInferenceModel{inner: inner}
}

func (m *observingInferenceModel) ModelVersion() string {
	if m.inner == nil {
		return "nil-observed-model"
	}
	return m.inner.ModelVersion()
}

func (m *observingInferenceModel) ResetLast() {
	m.mu.Lock()
	m.last = observedInferenceCall{}
	m.mu.Unlock()
}

func (m *observingInferenceModel) Last() observedInferenceCall {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.last
}

func (m *observingInferenceModel) Infer(ctx context.Context, f collective.CollectiveFeatures) (adv collective.InferenceAdvice, err error) {
	obs := observedInferenceCall{
		invoked:  true,
		entryErr: ctx.Err(),
	}
	var dl time.Time
	if d, ok := ctx.Deadline(); ok {
		obs.hasDeadline = true
		dl = d
		obs.deadlineRem0 = time.Until(dl)
	}
	t0 := time.Now()
	defer func() {
		obs.inferDur = time.Since(t0)
		obs.exitErr = ctx.Err()
		if obs.hasDeadline {
			obs.deadlineRem1 = time.Until(dl)
		}
		if r := recover(); r != nil {
			obs.panicked = true
			obs.panicVal = r
			m.mu.Lock()
			m.last = obs
			m.mu.Unlock()
			panic(r)
		}
		obs.advice = adv
		obs.callErr = err
		m.mu.Lock()
		m.last = obs
		m.mu.Unlock()
	}()
	return m.inner.Infer(ctx, f)
}

// classifyScaleFallback strictly distinguishes genuine wall-clock deadline
// expiries from non-timeout policy/model defects. Non-timeout faults (nil
// model, panic, non-deadline error, NaN/Inf/out-of-range advice, low
// confidence, or unexplained fallback) ALWAYS return isTimeout=false so the
// replay harness fails hard and never masks model defects as host load.
func classifyScaleFallback(obs observedInferenceCall, trace collective.InferenceTrace, prodTimeout time.Duration, minConf float64) (isTimeout bool, preEntry bool, cause string) {
	if !obs.invoked {
		return false, false, "model_not_invoked"
	}
	if obs.panicked {
		return false, false, fmt.Sprintf("model_panic:%v", obs.panicVal)
	}
	if obs.callErr != nil && !errors.Is(obs.callErr, context.DeadlineExceeded) {
		return false, false, fmt.Sprintf("model_error:%v", obs.callErr)
	}
	if obs.callErr == nil {
		if err := obs.advice.Validate(); err != nil {
			return false, false, fmt.Sprintf("invalid_advice:conf=%v", obs.advice.Confidence)
		}
		if obs.advice.Confidence < minConf {
			return false, false, fmt.Sprintf("low_confidence:%.4f<%.2f", obs.advice.Confidence, minConf)
		}
	}
	preEntry = errors.Is(obs.entryErr, context.DeadlineExceeded) || (obs.hasDeadline && obs.deadlineRem0 <= 0)
	midOrPost := errors.Is(obs.callErr, context.DeadlineExceeded) ||
		errors.Is(obs.exitErr, context.DeadlineExceeded) ||
		(obs.hasDeadline && obs.deadlineRem1 <= 0) ||
		(prodTimeout > 0 && obs.inferDur > prodTimeout)
	if preEntry {
		return true, true, "pre_entry_deadline_exceeded"
	}
	if midOrPost {
		return true, false, "mid_or_post_call_deadline_exceeded"
	}
	if trace.PostCallTimeout {
		return true, false, "evaluator_post_call_timeout"
	}
	return false, false, "unexplained_fallback"
}

type funcInferenceModel struct {
	version string
	fn      func(context.Context, collective.CollectiveFeatures) (collective.InferenceAdvice, error)
}

func (f funcInferenceModel) ModelVersion() string { return f.version }
func (f funcInferenceModel) Infer(ctx context.Context, feat collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
	return f.fn(ctx, feat)
}

// RunCogitamusFallbackAdversarialSuite deterministically verifies:
//   - Healthy learned-path execution across 5/65/256 scale snapshots
//   - Untouched production default 2ms InferenceTimeout enforcement (both
//     ctx-aware deadline expiry and slow-return post-call timeout discarding
//     valid advice, plus deterministic pre-entry expired-deadline handling)
//   - All intentional non-timeout degraded fallback paths (error, panic, NaN,
//     +Inf, out-of-range confidence, low confidence) preserving valid dispatch
//     and stripping speculative splits with 0 extra provider calls
//   - Scale fallback classifier rejecting every non-timeout defect (never
//     relabeling model faults as host load)
//   - Visibility-boundary parent cancellation before/during Infer without
//     partial metric mutation, plus clean learned-path recovery after fallback.
func RunCogitamusFallbackAdversarialSuite(ctx context.Context) ScenarioResult {
	res := ScenarioResult{
		Name:       "cogitamus_learned_and_fallback_adversarial",
		SectionRef: "Revision 5 §§2, 5, 8.5, 8.6",
		Counts:     make(map[string]int64),
	}

	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		res.Error = fmt.Sprintf("LoadGoldenFixtures: %v", err)
		return res
	}
	baseSnap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	snapMixed := fixtures.FivePlusSixty.Cases[1].Snapshot.Clone() // 19 workers + 6 reviews -> target 30
	stdProf := MakeStdProfile("profile-std-1c2g", 1000, 2048)

	// 1. Healthy learned path on 5/65/256 scale snapshots.
	for _, members := range []int{5, 65, 256} {
		s := buildScaledSnapshot(baseSnap, members, stdProf)
		obs := newObservingInferenceModel(collective.NewLocalLinearModel())
		ev := collective.NewCogitamusEvaluator(collective.CogitamusConfig{
			Config: collective.Config{
				WorkforceArbitrator: elastic.NewArbitrator(elastic.Config{}),
				GraphValidator:      revision.NewValidator(revision.ValidatorConfig{}),
				DisableCoalescing:   true,
			},
			Model:            obs,
			InferenceTimeout: learnedPathTestTimeout,
		})
		b, eErr := ev.Evaluate(ctx, s)
		if eErr != nil || b.Fallback || b.FallbackReason != "" {
			res.Error = fmt.Sprintf("healthy tier %d unexpected fallback=%v reason=%q err=%v (%s)",
				members, b.Fallback, b.FallbackReason, eErr, obs.Last().formatDiag())
			return res
		}
		if obs.Last().advice.Confidence < defaultCogitamusMinConfidence {
			res.Error = fmt.Sprintf("healthy tier %d confidence %.4f below %.2f", members, obs.Last().advice.Confidence, defaultCogitamusMinConfidence)
			return res
		}
		m := ev.Metrics()
		if m.InferenceSuccessCount != 1 || m.FallbackCount != 0 || m.ExtraProviderCalls != 0 {
			res.Error = fmt.Sprintf("healthy tier %d bad metrics: %+v", members, m)
			return res
		}
		res.Counts["healthy_tiers_verified"]++
	}

	validSplit := contract.SplitSpec{
		ParentTaskName:        "work_item_01",
		ParentPlanHead:        snapMixed.PlanHead,
		JoinTaskName:          "join_work_item_01",
		JoinOwner:             "coordinator",
		ReviewPolicyPreserved: true,
		Children: []contract.SplitChildSpec{
			{ChildTaskName: "work_item_01_a", InputPinDigest: strings.Repeat("1", 64), WritePaths: []string{"pkg/a"}, IsolatedOutputSlot: "slot_a", AcceptanceCriteria: "pass"},
			{ChildTaskName: "work_item_01_b", InputPinDigest: strings.Repeat("1", 64), WritePaths: []string{"pkg/b"}, IsolatedOutputSlot: "slot_b", AcceptanceCriteria: "pass"},
		},
	}
	splitCfg := collective.Config{
		DisableCoalescing: true,
		CandidateSplits: func(contract.DecisionSnapshot) []contract.SplitSpec {
			return []contract.SplitSpec{validSplit}
		},
	}

	// 2a. Verify untouched production default 2ms deadline is wired when InferenceTimeout==0.
	var seenDefaultRem time.Duration
	var sawDefaultDeadline bool
	probeEval := collective.NewCogitamusEvaluator(collective.CogitamusConfig{
		Config: collective.Config{DisableCoalescing: true},
		Model: funcInferenceModel{
			version: "probe-default-deadline/v1",
			fn: func(inferCtx context.Context, f collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
				if dl, ok := inferCtx.Deadline(); ok {
					sawDefaultDeadline = true
					seenDefaultRem = time.Until(dl)
				}
				return collective.NewLocalLinearModel().Infer(inferCtx, f)
			},
		},
	})
	if _, eErr := probeEval.Evaluate(ctx, snapMixed); eErr != nil {
		res.Error = fmt.Sprintf("probe default 2ms deadline: %v", eErr)
		return res
	}
	if !sawDefaultDeadline || seenDefaultRem > productionDefaultInferenceTimeout+500*time.Microsecond {
		res.Error = fmt.Sprintf("production default InferenceTimeout expected <=2ms, sawDeadline=%t rem=%v", sawDefaultDeadline, seenDefaultRem)
		return res
	}
	res.Counts["production_2ms_default_verified"] = 1

	// 2b. Deterministic pre-entry expired deadline on LocalLinearModel.Infer directly (Catch #1).
	preExpiredCtx, cancelExpired := context.WithDeadline(ctx, time.Now().Add(-time.Millisecond))
	defer cancelExpired()
	if _, expErr := collective.NewLocalLinearModel().Infer(preExpiredCtx, collective.CollectiveFeatures{ReadyTasks: 5}); !errors.Is(expErr, context.DeadlineExceeded) {
		res.Error = fmt.Sprintf("LocalLinearModel pre-expired ctx expected DeadlineExceeded, got %v", expErr)
		return res
	}
	res.Counts["pre_entry_deadline_reproduced"] = 1

	// 2c. Production-default 2ms deadline fallback cases (ctx-aware, slow-return discarding valid advice, immediate DeadlineExceeded).
	deadlineCases := []struct {
		name  string
		model collective.InferenceModel
	}{
		{
			name: "default_2ms_ctx_aware_deadline",
			model: funcInferenceModel{
				version: "timeout-ctx-aware/v1",
				fn: func(inferCtx context.Context, _ collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
					<-inferCtx.Done()
					return collective.InferenceAdvice{}, inferCtx.Err()
				},
			},
		},
		{
			name: "default_2ms_slow_return_discards_valid_advice",
			model: funcInferenceModel{
				version: "timeout-slow-valid/v1",
				fn: func(_ context.Context, _ collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
					time.Sleep(4 * time.Millisecond)
					return collective.InferenceAdvice{Confidence: 0.99}, nil
				},
			},
		},
		{
			name: "deterministic_immediate_deadline_exceeded",
			model: funcInferenceModel{
				version: "timeout-deterministic/v1",
				fn: func(_ context.Context, _ collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
					return collective.InferenceAdvice{}, context.DeadlineExceeded
				},
			},
		},
	}
	for _, dc := range deadlineCases {
		obs := newObservingInferenceModel(dc.model)
		ev := collective.NewCogitamusEvaluator(collective.CogitamusConfig{
			Config: splitCfg,
			Model:  obs, // InferenceTimeout omitted -> untouched production default 2ms
		})
		b, trace, eErr := ev.EvaluateWithInferenceTrace(ctx, snapMixed)
		if eErr != nil || !b.Fallback || b.FallbackReason != contract.ReasonFallbackDeterministic {
			res.Error = fmt.Sprintf("deadline case %s: fallback=%v reason=%q err=%v", dc.name, b.Fallback, b.FallbackReason, eErr)
			return res
		}
		if err := verifyDegradedBatchSafety(b, 30); err != nil {
			res.Error = fmt.Sprintf("deadline case %s: %v", dc.name, err)
			return res
		}
		if isTimeout, _, cause := classifyScaleFallback(obs.Last(), trace, productionDefaultInferenceTimeout, defaultCogitamusMinConfidence); !isTimeout {
			res.Error = fmt.Sprintf("deadline case %s misclassified as non-timeout (%s)", dc.name, cause)
			return res
		}
		m := ev.Metrics()
		if m.FallbackCount != 1 || m.InferenceSuccessCount != 0 || m.ExtraProviderCalls != 0 {
			res.Error = fmt.Sprintf("deadline case %s unexpected metrics: %+v", dc.name, m)
			return res
		}
		res.Counts["deadline_fallback_cases_passed"]++
	}

	// 3. All intentional non-timeout faults must fall back safely AND classify as NON-TIMEOUT.
	nonTimeoutCases := []struct {
		name  string
		model collective.InferenceModel
	}{
		{
			name: "model_error",
			model: funcInferenceModel{version: "fault-err/v1", fn: func(context.Context, collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
				return collective.InferenceAdvice{}, errors.New("corrupt local weights")
			}},
		},
		{
			name: "model_panic",
			model: funcInferenceModel{version: "fault-panic/v1", fn: func(context.Context, collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
				panic("simulated model panic")
			}},
		},
		{
			name: "nan_confidence",
			model: funcInferenceModel{version: "fault-nan/v1", fn: func(context.Context, collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
				return collective.InferenceAdvice{Confidence: math.NaN()}, nil
			}},
		},
		{
			name: "inf_confidence",
			model: funcInferenceModel{version: "fault-inf/v1", fn: func(context.Context, collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
				return collective.InferenceAdvice{Confidence: math.Inf(1)}, nil
			}},
		},
		{
			name: "out_of_range_confidence",
			model: funcInferenceModel{version: "fault-oor/v1", fn: func(context.Context, collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
				return collective.InferenceAdvice{Confidence: 1.5}, nil
			}},
		},
		{
			name: "low_confidence",
			model: funcInferenceModel{version: "fault-low/v1", fn: func(context.Context, collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
				return collective.InferenceAdvice{Confidence: 0.25}, nil
			}},
		},
	}
	for _, nc := range nonTimeoutCases {
		obs := newObservingInferenceModel(nc.model)
		ev := collective.NewCogitamusEvaluator(collective.CogitamusConfig{
			Config:           splitCfg,
			Model:            obs,
			InferenceTimeout: learnedPathTestTimeout,
		})
		b, trace, eErr := ev.EvaluateWithInferenceTrace(ctx, snapMixed)
		if eErr != nil || !b.Fallback || b.FallbackReason != contract.ReasonFallbackDeterministic {
			res.Error = fmt.Sprintf("non-timeout case %s: fallback=%v reason=%q err=%v", nc.name, b.Fallback, b.FallbackReason, eErr)
			return res
		}
		if err := verifyDegradedBatchSafety(b, 30); err != nil {
			res.Error = fmt.Sprintf("non-timeout case %s: %v", nc.name, err)
			return res
		}
		if isTimeout, _, cause := classifyScaleFallback(obs.Last(), trace, productionDefaultInferenceTimeout, defaultCogitamusMinConfidence); isTimeout {
			res.Error = fmt.Sprintf("non-timeout case %s MUST NOT be classified as timeout (got cause=%s)", nc.name, cause)
			return res
		}
		m := ev.Metrics()
		if m.FallbackCount != 1 || m.InferenceSuccessCount != 0 || m.ExtraProviderCalls != 0 {
			res.Error = fmt.Sprintf("non-timeout case %s unexpected metrics: %+v", nc.name, m)
			return res
		}
		res.Counts["non_timeout_fallback_cases_passed"]++
	}

	// 4. Visibility-boundary parent cancellation (before & during Infer) + clean post-fallback recovery.
	canceledParent, cancelNow := context.WithCancel(ctx)
	cancelNow()
	boundaryEv := collective.NewCogitamusEvaluator(collective.CogitamusConfig{
		Config:           collective.Config{DisableCoalescing: true},
		Model:            collective.NewLocalLinearModel(),
		InferenceTimeout: learnedPathTestTimeout,
	})
	if _, err := boundaryEv.Evaluate(canceledParent, snapMixed); !errors.Is(err, context.Canceled) {
		res.Error = fmt.Sprintf("pre-cancelled parent ctx expected context.Canceled, got %v", err)
		return res
	}
	if m := boundaryEv.Metrics(); m.TotalEvaluations != 0 || m.FallbackCount != 0 {
		res.Error = fmt.Sprintf("pre-cancelled parent ctx mutated metrics: %+v", m)
		return res
	}

	midCtx, midCancel := context.WithCancel(ctx)
	midEv := collective.NewCogitamusEvaluator(collective.CogitamusConfig{
		Config: collective.Config{DisableCoalescing: true},
		Model: funcInferenceModel{
			version: "cancel-mid-infer/v1",
			fn: func(_ context.Context, _ collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
				midCancel()
				return collective.InferenceAdvice{}, context.Canceled
			},
		},
		InferenceTimeout: learnedPathTestTimeout,
	})
	if _, err := midEv.Evaluate(midCtx, snapMixed); !errors.Is(err, context.Canceled) {
		res.Error = fmt.Sprintf("mid-infer parent cancel expected context.Canceled, got %v", err)
		return res
	}
	if m := midEv.Metrics(); m.TotalEvaluations != 0 || m.FallbackCount != 0 {
		res.Error = fmt.Sprintf("mid-infer parent cancel mutated metrics: %+v", m)
		return res
	}

	// Recovery on the same evaluator after an inference-only deadline fallback.
	var callNum int
	recEv := collective.NewCogitamusEvaluator(collective.CogitamusConfig{
		Config: collective.Config{DisableCoalescing: true},
		Model: funcInferenceModel{
			version: "recover-after-timeout/v1",
			fn: func(inferCtx context.Context, f collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
				callNum++
				if callNum == 1 {
					return collective.InferenceAdvice{}, context.DeadlineExceeded
				}
				return collective.NewLocalLinearModel().Infer(inferCtx, f)
			},
		},
		InferenceTimeout: learnedPathTestTimeout,
	})
	b1, err1 := recEv.Evaluate(ctx, snapMixed)
	b2, err2 := recEv.Evaluate(ctx, snapMixed)
	if err1 != nil || !b1.Fallback || err2 != nil || b2.Fallback {
		res.Error = fmt.Sprintf("post-fallback recovery mismatch: b1=(fb=%v err=%v) b2=(fb=%v err=%v)", b1.Fallback, err1, b2.Fallback, err2)
		return res
	}
	if m := recEv.Metrics(); m.TotalEvaluations != 2 || m.FallbackCount != 1 || m.InferenceSuccessCount != 1 || m.ExtraProviderCalls != 0 {
		res.Error = fmt.Sprintf("post-fallback recovery bad metrics: %+v", m)
		return res
	}
	res.Counts["visibility_boundary_and_recovery_checks"] = 3

	res.Passed = true
	res.Details = "healthy 5/65/256 learned path, untouched 2ms default deadline fallbacks, 6 non-timeout faults, classifier strictness, and cancellation/recovery boundaries verified"
	return res
}

func verifyDegradedBatchSafety(b contract.DecisionBatch, wantTargetActive int) error {
	if err := b.Validate(); err != nil {
		return fmt.Errorf("invalid fallback batch: %w", err)
	}
	if len(b.Dispositions.Slice()) != 8 {
		return fmt.Errorf("expected 8 dispositions, got %d", len(b.Dispositions.Slice()))
	}
	if b.TargetActive != wantTargetActive {
		return fmt.Errorf("fallback TargetActive=%d want %d", b.TargetActive, wantTargetActive)
	}
	for _, a := range b.Actions {
		if a.Kind == contract.ActionSplitTask || a.Kind == contract.ActionMergeTasks ||
			a.Kind == contract.ActionProposeSettlement || a.Params.Speculation != nil {
			return fmt.Errorf("fallback batch failed to strip %s", a.Kind)
		}
	}
	return nil
}
