package runtime_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/shadow"
)

type callbackCounts struct {
	planWorkforce int64
	candSplits    int64
	candMerges    int64
	valSplit      int64
	valMerge      int64
	clockNowUTC   int64
	modelInfer    int64
	errText       int64
}

type countingClock struct {
	inner contract.Clock
	calls atomic.Int64
}

func (c *countingClock) Now() time.Time             { return c.inner.Now() }
func (c *countingClock) NowUTC() time.Time          { c.calls.Add(1); return c.inner.NowUTC() }
func (c *countingClock) BootID() string             { return c.inner.BootID() }
func (c *countingClock) BootElapsed() time.Duration { return c.inner.BootElapsed() }

type countingErr struct {
	msg   string
	calls *atomic.Int64
}

func (e countingErr) Error() string {
	if e.calls != nil {
		e.calls.Add(1)
	}
	return e.msg
}

type scriptedArbitrator struct {
	calls atomic.Int64
	fn    func(call int64, snap contract.DecisionSnapshot, pol contract.ContentionPolicy) (contract.WorkforcePlan, error)
}

func (a *scriptedArbitrator) PlanWorkforce(snap contract.DecisionSnapshot, pol contract.ContentionPolicy) (contract.WorkforcePlan, error) {
	n := a.calls.Add(1)
	if a.fn != nil {
		return a.fn(n, snap, pol)
	}
	return contract.WorkforcePlan{TargetActive: snap.Workforce.Active}, nil
}

func (a *scriptedArbitrator) RankEligibleRequests(_ contract.PoolCapacitySnapshot, candidates []contract.AdmissionCandidate, _ contract.ContentionPolicy, _ time.Duration) []contract.AdmissionCandidate {
	return candidates
}

type scriptedValidator struct {
	splitCalls atomic.Int64
	mergeCalls atomic.Int64
	splitFn    func(call int64, snap contract.DecisionSnapshot, spec contract.SplitSpec) error
	mergeFn    func(call int64, snap contract.DecisionSnapshot, spec contract.MergeSpec) error
}

func (v *scriptedValidator) ValidateSplit(snap contract.DecisionSnapshot, spec contract.SplitSpec) error {
	n := v.splitCalls.Add(1)
	if v.splitFn != nil {
		return v.splitFn(n, snap, spec)
	}
	return nil
}

func (v *scriptedValidator) ValidateMerge(snap contract.DecisionSnapshot, spec contract.MergeSpec) error {
	n := v.mergeCalls.Add(1)
	if v.mergeFn != nil {
		return v.mergeFn(n, snap, spec)
	}
	return nil
}

type countingCustomEvaluator struct {
	inner     contract.NativeLoopEvaluator
	pvCalls   atomic.Int64
	evalCalls atomic.Int64
}

func (e *countingCustomEvaluator) PolicyVersion() string {
	e.pvCalls.Add(1)
	return e.inner.PolicyVersion()
}

func (e *countingCustomEvaluator) Evaluate(ctx context.Context, snap contract.DecisionSnapshot) (contract.DecisionBatch, error) {
	e.evalCalls.Add(1)
	return e.inner.Evaluate(ctx, snap)
}

func makeIsolationSplit(planHead, parent, childPrefix string) contract.SplitSpec {
	return contract.SplitSpec{
		ParentTaskName: parent,
		ParentPlanHead: planHead,
		Children: []contract.SplitChildSpec{
			{ChildTaskName: childPrefix + "_a", InputPinDigest: strings.Repeat("1", 64), WritePaths: []string{"pkg/" + childPrefix + "_a.go"}, IsolatedOutputSlot: "slot_a", AcceptanceCriteria: "pass a"},
			{ChildTaskName: childPrefix + "_b", InputPinDigest: strings.Repeat("2", 64), WritePaths: []string{"pkg/" + childPrefix + "_b.go"}, IsolatedOutputSlot: "slot_b", AcceptanceCriteria: "pass b"},
		},
		JoinTaskName:          childPrefix + "_join",
		JoinOwner:             "coordinator",
		ReviewPolicyPreserved: true,
	}
}

func makeIsolationMerge(merged, srcA, srcB string) contract.MergeSpec {
	return contract.MergeSpec{
		MergedTaskName:           merged,
		SourceTaskNames:          []string{srcA, srcB},
		PreservesAllChecks:       true,
		PreservesProvenanceLinks: true,
	}
}

func TestWholeTurnShadowCallbackIsolation(t *testing.T) {
	ctx := context.Background()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	baseSnap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	baseSnap.ObservedAt = time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC)

	fullCoverage := func() *cogito.CoverageRegistry {
		reg := cogito.NewEmptyCoverageRegistry()
		reg.Set(contract.DriverCoverageStatus{
			Runtime:          contract.RuntimeCodex,
			MemberRole:       contract.RoleWorker,
			SupportsPreTurn:  true,
			SupportsPostTurn: true,
			SupportsFailure:  true,
			SupportsCancel:   true,
		})
		return reg
	}
	globalGapCoverage := func() *cogito.CoverageRegistry {
		reg := fullCoverage()
		reg.MarkGap(contract.RuntimeClaude, contract.RoleWorker, contract.ReasonCoverageGap)
		return reg
	}

	runOneShot := func(t *testing.T, useCogitamus, enableShadow, arbErrored bool) (contract.DecisionBatch, int, callbackCounts, runtime.WholeTurnShadowStats) {
		t.Helper()
		h := newHarness(t)
		h.seedFromSnapshot(baseSnap)
		clk := &countingClock{inner: h.clock}
		var errTextCalls atomic.Int64
		var splitCalls, mergeCalls atomic.Int64

		// Pick non-active task names from the fixture so both split and merge pass validation.
		splitAccept := makeIsolationSplit(baseSnap.PlanHead, "iso_split_ok", "iso_s1")
		splitReject := makeIsolationSplit(baseSnap.PlanHead, "iso_split_rej", "iso_s2")
		mergeAccept := makeIsolationMerge("iso_merge_ok", "iso_m1", "iso_m2")

		arb := &scriptedArbitrator{
			fn: func(call int64, snap contract.DecisionSnapshot, _ contract.ContentionPolicy) (contract.WorkforcePlan, error) {
				if call != 1 {
					return contract.WorkforcePlan{}, fmt.Errorf("one-shot arbitrator consumed twice (call=%d)", call)
				}
				if arbErrored {
					return contract.WorkforcePlan{}, countingErr{msg: "boom", calls: &errTextCalls}
				}
				return contract.WorkforcePlan{
					TargetActive:           snap.Workforce.Active + 1,
					UnusedSlotsExplanation: "one-shot-arb-first-call",
				}, nil
			},
		}
		val := &scriptedValidator{
			splitFn: func(call int64, _ contract.DecisionSnapshot, spec contract.SplitSpec) error {
				if call > 2 {
					return fmt.Errorf("one-shot ValidateSplit called too many times (%d)", call)
				}
				if spec.ParentTaskName == splitReject.ParentTaskName {
					return errors.New("cycle detected")
				}
				return nil
			},
			mergeFn: func(call int64, _ contract.DecisionSnapshot, _ contract.MergeSpec) error {
				if call != 1 {
					return fmt.Errorf("one-shot ValidateMerge consumed twice (call=%d)", call)
				}
				return nil
			},
		}
		idx := collective.NewFrontierIndex()
		_ = idx.SeedFromSnapshot(baseSnap.Clone())
		detCfg := collective.Config{
			Clock:               clk,
			Index:               idx,
			WorkforceArbitrator: arb,
			GraphValidator:      val,
			CandidateSplits: func(contract.DecisionSnapshot) []contract.SplitSpec {
				if splitCalls.Add(1) != 1 {
					return nil // one-shot: consumed on call 1
				}
				return []contract.SplitSpec{splitAccept, splitReject}
			},
			CandidateMerges: func(contract.DecisionSnapshot) []contract.MergeSpec {
				if mergeCalls.Add(1) != 1 {
					return nil // one-shot: consumed on call 1
				}
				return []contract.MergeSpec{mergeAccept}
			},
		}

		var ev contract.NativeLoopEvaluator
		mdl := &countingInferenceModel{
			fn: func(context.Context, collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
				return collective.InferenceAdvice{Confidence: 0.91, SuggestTaper: true, SuggestedProfileID: "small"}, nil
			},
		}
		if useCogitamus {
			detCfg.PolicyVersion = collective.DefaultCogitamusPolicyVersion
			ev = collective.NewCogitamusEvaluator(collective.CogitamusConfig{
				Config:           detCfg,
				Model:            mdl,
				MinConfidence:    0.55,
				InferenceTimeout: time.Second,
			})
		} else {
			ev = collective.NewDeterministicEvaluator(detCfg)
		}

		var shadowCfg *runtime.WholeTurnShadowConfig
		if enableShadow {
			shadowCfg = &runtime.WholeTurnShadowConfig{Enabled: true, QueueSize: 16}
		}
		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:          filepath.Join(t.TempDir(), "tl.db"),
			StateProvider:   h,
			Actuator:        h,
			Clock:           clk,
			Coverage:        fullCoverage(),
			Evaluator:       ev,
			WholeTurnShadow: shadowCfg,
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		defer svc.Close()

		res := observeWithTimeout(t, svc, makeShadowTestEvent(baseSnap, "ev-oneshot-1", 1), 3*time.Second)
		if enableShadow {
			if err := svc.DrainWholeTurnShadow(ctx); err != nil {
				t.Fatalf("DrainWholeTurnShadow: %v", err)
			}
		}
		h.mu.Lock()
		execLen := len(h.executed)
		h.mu.Unlock()
		return res.Batch, execLen, callbackCounts{
			planWorkforce: arb.calls.Load(),
			candSplits:    splitCalls.Load(),
			candMerges:    mergeCalls.Load(),
			valSplit:      val.splitCalls.Load(),
			valMerge:      val.mergeCalls.Load(),
			clockNowUTC:   clk.calls.Load(),
			modelInfer:    mdl.calls.Load(),
			errText:       errTextCalls.Load(),
		}, svc.WholeTurnShadowStats()
	}

	t.Run("deterministic_one_shot_all_callbacks", func(t *testing.T) {
		offB, offExec, offC, _ := runOneShot(t, false, false, false)
		onB, onExec, onC, st := runOneShot(t, false, true, false)
		if offC != onC {
			t.Fatalf("callback counts differ OFF=%+v ON=%+v", offC, onC)
		}
		if onC.planWorkforce != 1 || onC.candSplits != 1 || onC.candMerges != 1 || onC.valSplit != 2 || onC.valMerge != 1 {
			t.Fatalf("unexpected callback counts (expected 1/1/1/2/1): %+v", onC)
		}
		if offExec != onExec {
			t.Fatalf("actuator exec count altered: off=%d on=%d", offExec, onExec)
		}
		if diff, err := shadow.CompareWholeTurnBatches(offB, onB); err != nil || diff != nil {
			t.Fatalf("authoritative batch altered by shadow: diff=%s err=%v", diff, err)
		}
		if offB.Dispositions.Graph.Status != contract.DispositionAct {
			t.Fatalf("expected graph DispositionAct from one-shot split/merge, got %+v", offB.Dispositions.Graph)
		}
		if !st.Promotable || st.Matched != 1 || st.Diverged != 0 || st.ComparisonGaps != 0 {
			t.Fatalf("expected clean shadow match on traced one-shot callbacks, got %+v", st)
		}
	})

	t.Run("cogitamus_one_shot_callbacks_and_model", func(t *testing.T) {
		offB, offExec, offC, _ := runOneShot(t, true, false, false)
		onB, onExec, onC, st := runOneShot(t, true, true, false)
		if offC != onC {
			t.Fatalf("callback counts differ OFF=%+v ON=%+v", offC, onC)
		}
		if onC.planWorkforce != 1 || onC.candSplits != 1 || onC.candMerges != 1 || onC.valSplit != 2 || onC.valMerge != 1 || onC.modelInfer != 1 {
			t.Fatalf("unexpected cogitamus callback counts: %+v", onC)
		}
		if offExec != onExec {
			t.Fatalf("actuator exec count altered: off=%d on=%d", offExec, onExec)
		}
		if diff, err := shadow.CompareWholeTurnBatches(offB, onB); err != nil || diff != nil {
			t.Fatalf("authoritative batch altered by shadow: diff=%s err=%v", diff, err)
		}
		if !st.Promotable || st.Matched != 1 || st.Diverged != 0 || st.ComparisonGaps != 0 {
			t.Fatalf("expected clean cogitamus shadow match, got %+v", st)
		}
	})

	t.Run("arbitrator_error_does_not_invoke_error_method", func(t *testing.T) {
		offB, _, offC, _ := runOneShot(t, false, false, true)
		onB, _, onC, st := runOneShot(t, false, true, true)
		if offC != onC || onC.errText != 0 {
			t.Fatalf("expected identical counts with errText=0: OFF=%+v ON=%+v", offC, onC)
		}
		if diff, err := shadow.CompareWholeTurnBatches(offB, onB); err != nil || diff != nil {
			t.Fatalf("authoritative fallback batch altered: diff=%s err=%v", diff, err)
		}
		if !st.Promotable || st.Matched != 1 || st.Diverged != 0 {
			t.Fatalf("expected clean shadow match on arbitrator error fallback, got %+v", st)
		}
	})

	t.Run("one_shot_and_second_call_stalling_callback_with_full_queue", func(t *testing.T) {
		// Exact Astra #73 scenario: QueueSize=1, stall worker on turn 1, fill queue
		// with turn 2, then run turn 3 with one-shot callbacks that would block
		// forever on a duplicate invocation.
		runThreeTurns := func(t *testing.T, enableShadow bool) (contract.DecisionBatch, callbackCounts, runtime.WholeTurnShadowStats) {
			t.Helper()
			h := newHarness(t)
			h.seedFromSnapshot(baseSnap)
			clk := &countingClock{inner: h.clock}
			var armed atomic.Bool
			var turn3Arb, turn3Split, turn3Merge, turn3ValSplit, turn3ValMerge atomic.Int64
			var turn3ClockStart int64

			never := make(chan struct{})
			defer close(never)

			split3 := makeIsolationSplit(baseSnap.PlanHead, "qfull_split", "qf_s")
			merge3 := makeIsolationMerge("qfull_merge", "qf_m1", "qf_m2")

			arb := &scriptedArbitrator{
				fn: func(_ int64, snap contract.DecisionSnapshot, _ contract.ContentionPolicy) (contract.WorkforcePlan, error) {
					if armed.Load() {
						if turn3Arb.Add(1) > 1 {
							<-never // stalls if shadow invokes callback again
						}
						return contract.WorkforcePlan{
							TargetActive:           snap.Workforce.Active + 1,
							UnusedSlotsExplanation: "qfull-oneshot-winner",
						}, nil
					}
					return contract.WorkforcePlan{TargetActive: snap.Workforce.Active}, nil
				},
			}
			val := &scriptedValidator{
				splitFn: func(int64, contract.DecisionSnapshot, contract.SplitSpec) error {
					if armed.Load() && turn3ValSplit.Add(1) > 1 {
						<-never
					}
					return nil
				},
				mergeFn: func(int64, contract.DecisionSnapshot, contract.MergeSpec) error {
					if armed.Load() && turn3ValMerge.Add(1) > 1 {
						<-never
					}
					return nil
				},
			}
			det := collective.NewDeterministicEvaluator(collective.Config{
				Clock:               clk,
				WorkforceArbitrator: arb,
				GraphValidator:      val,
				CandidateSplits: func(contract.DecisionSnapshot) []contract.SplitSpec {
					if !armed.Load() {
						return nil
					}
					if turn3Split.Add(1) > 1 {
						<-never
					}
					return []contract.SplitSpec{split3}
				},
				CandidateMerges: func(contract.DecisionSnapshot) []contract.MergeSpec {
					if !armed.Load() {
						return nil
					}
					if turn3Merge.Add(1) > 1 {
						<-never
					}
					return []contract.MergeSpec{merge3}
				},
			})

			evalEntered := make(chan struct{}, 1)
			releaseEval := make(chan struct{})
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(releaseEval) }) }

			var shadowCfg *runtime.WholeTurnShadowConfig
			if enableShadow {
				shadowCfg = &runtime.WholeTurnShadowConfig{
					Enabled:   true,
					QueueSize: 1,
					BeforeEvaluate: func(bctx context.Context) {
						select {
						case evalEntered <- struct{}{}:
						default:
						}
						select {
						case <-releaseEval:
						case <-bctx.Done():
						}
					},
				}
			}
			svc, err := runtime.OpenService(ctx, runtime.Config{
				DBPath:          filepath.Join(t.TempDir(), "tl.db"),
				StateProvider:   h,
				Actuator:        h,
				Clock:           clk,
				Coverage:        fullCoverage(),
				Evaluator:       det,
				WholeTurnShadow: shadowCfg,
			})
			if err != nil {
				t.Fatalf("OpenService: %v", err)
			}
			defer svc.Close()
			defer release()

			observeWithTimeout(t, svc, makeShadowTestEvent(baseSnap, "ev-qf-1", 1), 2*time.Second)
			if enableShadow {
				<-evalEntered
			}
			observeWithTimeout(t, svc, makeShadowTestEvent(baseSnap, "ev-qf-2", 2), 2*time.Second)

			// Arm one-shot + second-call-stalling callbacks while QueueSize=1 is full.
			armed.Store(true)
			turn3ClockStart = clk.calls.Load()
			res3 := observeWithTimeout(t, svc, makeShadowTestEvent(baseSnap, "ev-qf-3", 3), 2*time.Second)
			counts := callbackCounts{
				planWorkforce: turn3Arb.Load(),
				candSplits:    turn3Split.Load(),
				candMerges:    turn3Merge.Load(),
				valSplit:      turn3ValSplit.Load(),
				valMerge:      turn3ValMerge.Load(),
				clockNowUTC:   clk.calls.Load() - turn3ClockStart,
			}
			mid := svc.WholeTurnShadowStats()
			release()
			return res3.Batch, counts, mid
		}

		offB, offC, _ := runThreeTurns(t, false)
		onB, onC, mid := runThreeTurns(t, true)
		if offC != onC {
			t.Fatalf("queue-full turn 3 callback counts differ OFF=%+v ON=%+v", offC, onC)
		}
		if onC.planWorkforce != 1 || onC.candSplits != 1 || onC.candMerges != 1 || onC.valSplit != 1 || onC.valMerge != 1 {
			t.Fatalf("expected exactly 1 call each on turn 3, got %+v", onC)
		}
		if diff, err := shadow.CompareWholeTurnBatches(offB, onB); err != nil || diff != nil {
			t.Fatalf("queue-full turn 3 authoritative batch altered: diff=%s err=%v", diff, err)
		}
		if offB.Dispositions.Graph.Status != contract.DispositionAct {
			t.Fatalf("expected one-shot split/merge to produce DispositionAct on turn 3, got %+v", offB.Dispositions.Graph)
		}
		if mid.DroppedQueueFull != 1 || mid.ComparisonGaps != 1 || mid.Submitted != 2 || mid.Promotable {
			t.Fatalf("expected 1 DroppedQueueFull gap and 2 submitted on full queue, got %+v", mid)
		}
	})

	t.Run("probe_vs_graph_stateful_callback_under_coverage_gap", func(t *testing.T) {
		gapSnap := baseSnap.Clone()
		gapSnap.DriverCoverage = []contract.DriverCoverageStatus{{
			Runtime:          contract.RuntimeCodex,
			MemberRole:       contract.RoleWorker,
			SupportsPostTurn: false,
			CoverageGap:      true,
			GapReason:        contract.ReasonCoverageGap,
		}}
		sp := makeIsolationSplit(gapSnap.PlanHead, "cov_split", "cv_s")

		for _, tc := range []struct {
			name         string
			firstNonNil  bool
			secondNonNil bool
			wantCalls    int64
			wantValCalls int64
			wantGraphAct bool
		}{
			{"non_empty_on_probe_only", true, false, 1, 0, false},
			{"empty_on_probe_non_empty_on_graph", false, true, 2, 1, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				runCase := func(enableShadow bool) (contract.DecisionBatch, int64, int64, runtime.WholeTurnShadowStats) {
					h := newHarness(t)
					h.seedFromSnapshot(gapSnap)
					var splitCalls atomic.Int64
					val := &scriptedValidator{}
					ev := makeShadowTestEvent(gapSnap, "ev-cov-1", 1)
					ev.Progress = contract.ProgressDelta{} // unverified so willProposeSpeculativeOrSettlement probes CandidateSplits
					idx := collective.NewFrontierIndex()
					_ = idx.SeedFromSnapshot(gapSnap.Clone())
					_, _ = idx.ObserveTurn(ev)
					det := collective.NewDeterministicEvaluator(collective.Config{
						Clock:          h.clock,
						Index:          idx,
						GraphValidator: val,
						CandidateSplits: func(contract.DecisionSnapshot) []contract.SplitSpec {
							n := splitCalls.Add(1)
							if n == 1 && tc.firstNonNil {
								return []contract.SplitSpec{sp}
							}
							if n == 2 && tc.secondNonNil {
								return []contract.SplitSpec{sp}
							}
							return nil
						},
					})
					var shadowCfg *runtime.WholeTurnShadowConfig
					if enableShadow {
						shadowCfg = &runtime.WholeTurnShadowConfig{Enabled: true, QueueSize: 8}
					}
					svc, err := runtime.OpenService(ctx, runtime.Config{
						DBPath:          filepath.Join(t.TempDir(), "tl.db"),
						StateProvider:   h,
						Actuator:        h,
						Clock:           h.clock,
						Coverage:        globalGapCoverage(),
						Evaluator:       det,
						WholeTurnShadow: shadowCfg,
					})
					if err != nil {
						t.Fatalf("OpenService: %v", err)
					}
					defer svc.Close()

					res := observeWithTimeout(t, svc, ev, 3*time.Second)
					if enableShadow {
						if err := svc.DrainWholeTurnShadow(ctx); err != nil {
							t.Fatalf("DrainWholeTurnShadow: %v", err)
						}
					}
					return res.Batch, splitCalls.Load(), val.splitCalls.Load(), svc.WholeTurnShadowStats()
				}

				offB, offSC, offVC, _ := runCase(false)
				onB, onSC, onVC, st := runCase(true)
				if offSC != onSC || offVC != onVC {
					t.Fatalf("counts differ OFF=(%d,%d) ON=(%d,%d)", offSC, offVC, onSC, onVC)
				}
				if onSC != tc.wantCalls || onVC != tc.wantValCalls {
					t.Fatalf("unexpected counts got=(%d,%d) want=(%d,%d)", onSC, onVC, tc.wantCalls, tc.wantValCalls)
				}
				if diff, err := shadow.CompareWholeTurnBatches(offB, onB); err != nil || diff != nil {
					t.Fatalf("authoritative batch altered: diff=%s err=%v", diff, err)
				}
				// In both cases Progress ends Unknown (pre-graph on probe hit;
				// post-graph coverage guard when probe missed and graph emitted a split),
				// while only the empty-probe case reaches evaluateGraph and emits DispositionAct.
				if offB.Dispositions.Progress.Status != contract.DispositionUnknown {
					t.Fatalf("expected Progress=Unknown under unverified global coverage gap, got %+v", offB.Dispositions.Progress)
				}
				if gotAct := offB.Dispositions.Graph.Status == contract.DispositionAct; gotAct != tc.wantGraphAct {
					t.Fatalf("Graph DispositionAct mismatch: got=%v want=%v disp=%+v", gotAct, tc.wantGraphAct, offB.Dispositions.Graph)
				}
				if !st.Promotable || st.Matched != 1 || st.Diverged != 0 {
					t.Fatalf("expected shadow match on stateful probe-vs-graph callback, got %+v", st)
				}
			})
		}
	})

	t.Run("shared_slice_mutation_after_return_isolated", func(t *testing.T) {
		h := newHarness(t)
		h.seedFromSnapshot(baseSnap)
		sharedSplit := makeIsolationSplit(baseSnap.PlanHead, "mut_parent", "mut_s")
		sharedWritePaths := sharedSplit.Children[0].WritePaths

		evalEntered := make(chan struct{}, 1)
		releaseEval := make(chan struct{})
		det := collective.NewDeterministicEvaluator(collective.Config{
			Clock: h.clock,
			CandidateSplits: func(contract.DecisionSnapshot) []contract.SplitSpec {
				return []contract.SplitSpec{sharedSplit}
			},
		})
		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        filepath.Join(t.TempDir(), "tl.db"),
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
			Evaluator:     det,
			WholeTurnShadow: &runtime.WholeTurnShadowConfig{
				Enabled:   true,
				QueueSize: 4,
				BeforeEvaluate: func(bctx context.Context) {
					select {
					case evalEntered <- struct{}{}:
					default:
					}
					select {
					case <-releaseEval:
					case <-bctx.Done():
					}
				},
			},
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		defer svc.Close()

		observeWithTimeout(t, svc, makeShadowTestEvent(baseSnap, "ev-mut-1", 1), 2*time.Second)
		<-evalEntered
		// Mutate the callback's backing slice before the shadow worker executes.
		sharedWritePaths[0] = "corrupted/after/return.go"
		close(releaseEval)
		if err := svc.DrainWholeTurnShadow(ctx); err != nil {
			t.Fatalf("DrainWholeTurnShadow: %v", err)
		}
		if st := svc.WholeTurnShadowStats(); !st.Promotable || st.Matched != 1 || st.Diverged != 0 {
			t.Fatalf("expected deep-cloned trace to isolate backing-slice mutation, got %+v", st)
		}
	})

	t.Run("unknown_custom_evaluator_zero_extra_calls", func(t *testing.T) {
		runCustom := func(enableShadow bool) (int64, int64, runtime.WholeTurnShadowStats) {
			h := newHarness(t)
			h.seedFromSnapshot(baseSnap)
			custom := &countingCustomEvaluator{
				inner: collective.NewDeterministicEvaluator(collective.Config{Clock: h.clock}),
			}
			var shadowCfg *runtime.WholeTurnShadowConfig
			if enableShadow {
				shadowCfg = &runtime.WholeTurnShadowConfig{Enabled: true}
			}
			svc, err := runtime.OpenService(ctx, runtime.Config{
				DBPath:          filepath.Join(t.TempDir(), "tl.db"),
				StateProvider:   h,
				Actuator:        h,
				Clock:           h.clock,
				Evaluator:       custom,
				WholeTurnShadow: shadowCfg,
			})
			if err != nil {
				t.Fatalf("OpenService: %v", err)
			}
			defer svc.Close()
			observeWithTimeout(t, svc, makeShadowTestEvent(baseSnap, "ev-cust-1", 1), 2*time.Second)
			return custom.pvCalls.Load(), custom.evalCalls.Load(), svc.WholeTurnShadowStats()
		}
		offPV, offEv, _ := runCustom(false)
		onPV, onEv, st := runCustom(true)
		if offEv != 1 || onEv != 1 {
			t.Fatalf("expected Evaluate=1 OFF and ON, got OFF=%d ON=%d", offEv, onEv)
		}
		if offPV != onPV {
			t.Fatalf("shadow must not add PolicyVersion calls on unknown custom evaluator: OFF=%d ON=%d", offPV, onPV)
		}
		if st.SkippedUnsupported != 1 || st.ComparisonGaps != 1 || st.Submitted != 0 || st.Promotable {
			t.Fatalf("expected SkippedUnsupported=1 gap for unknown custom evaluator, got %+v", st)
		}
	})
}
