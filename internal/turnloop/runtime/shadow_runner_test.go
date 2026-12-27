package runtime_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	goruntime "runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/elastic"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/shadow"
)

type countingInferenceModel struct {
	calls atomic.Int64
	fn    func(ctx context.Context, f collective.CollectiveFeatures) (collective.InferenceAdvice, error)
}

func (m *countingInferenceModel) ModelVersion() string { return "counting-model/v1" }
func (m *countingInferenceModel) Infer(ctx context.Context, f collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
	m.calls.Add(1)
	if m.fn != nil {
		return m.fn(ctx, f)
	}
	return collective.InferenceAdvice{Confidence: 0.9}, nil
}

func makeShadowTestEvent(snap contract.DecisionSnapshot, eventID string, seq uint64) contract.TurnEvent {
	return contract.TurnEvent{
		SchemaVersion:      contract.SchemaVersion,
		EventID:            eventID,
		Source:             contract.SourceDriver,
		Runtime:            contract.RuntimeCodex,
		SessionIncarnation: "inc-shadow-1",
		SwarmID:            snap.SwarmID,
		RootSwarmID:        snap.RootSwarmID,
		MemberName:         "worker-1",
		MemberRole:         contract.RoleWorker,
		LogicalTurnID:      "lt-" + eventID,
		Phase:              contract.PhasePostTurn,
		MonotonicSeq:       seq,
		ObservedAt:         snap.ObservedAt,
		BootElapsed:        time.Second,
		Progress:           contract.ProgressDelta{VerifiedCheckpoints: 1},
	}
}

func TestWholeTurnShadowDefaultOff(t *testing.T) {
	ctx := context.Background()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	snap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()

	for _, tc := range []struct {
		name string
		cfg  *runtime.WholeTurnShadowConfig
	}{
		{"nil_config", nil},
		{"explicit_disabled", &runtime.WholeTurnShadowConfig{Enabled: false, QueueSize: 8}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.seedFromSnapshot(snap)
			svc, err := runtime.OpenService(ctx, runtime.Config{
				DBPath:          filepath.Join(t.TempDir(), "tl.db"),
				StateProvider:   h,
				Actuator:        h,
				Clock:           h.clock,
				WholeTurnShadow: tc.cfg,
			})
			if err != nil {
				t.Fatalf("OpenService: %v", err)
			}
			defer svc.Close()

			if st := svc.WholeTurnShadowStats(); st.Enabled {
				t.Fatalf("expected shadow disabled by default, got %+v", st)
			}
			if st := svc.Stats(); st.WholeTurnShadow != nil {
				t.Fatalf("expected nil ServiceStats.WholeTurnShadow when disabled, got %+v", st.WholeTurnShadow)
			}
			if _, err := svc.ObserveTurnWithResult(ctx, makeShadowTestEvent(snap, "ev-off-1", 1)); err != nil {
				t.Fatalf("ObserveTurnWithResult: %v", err)
			}
			if err := svc.DrainWholeTurnShadow(ctx); err != nil {
				t.Fatalf("DrainWholeTurnShadow: %v", err)
			}
			if st := svc.WholeTurnShadowStats(); st.Enabled || st.Submitted != 0 || st.Completed != 0 {
				t.Fatalf("expected zero shadow activity when disabled, got %+v", st)
			}
		})
	}
}

func TestWholeTurnShadowDeterministicMatchesZeroSideEffects(t *testing.T) {
	ctx := context.Background()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	snap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	snap.ObservedAt = time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC)

	runTwoTurns := func(t *testing.T, enableShadow bool) (runtime.TurnCycleResult, runtime.TurnCycleResult, int, runtime.WholeTurnShadowStats) {
		t.Helper()
		h := newHarness(t)
		h.seedFromSnapshot(snap)
		detIdx := collective.NewFrontierIndex()
		_ = detIdx.SeedFromSnapshot(snap.Clone())
		det := collective.NewDeterministicEvaluator(collective.Config{
			Clock:               h.clock,
			Index:               detIdx,
			WorkforceArbitrator: elastic.NewArbitrator(elastic.Config{}),
		})
		var shadowCfg *runtime.WholeTurnShadowConfig
		if enableShadow {
			shadowCfg = &runtime.WholeTurnShadowConfig{Enabled: true, QueueSize: 16}
		}
		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:          filepath.Join(t.TempDir(), "tl.db"),
			StateProvider:   h,
			Actuator:        h,
			Clock:           h.clock,
			Evaluator:       det,
			WholeTurnShadow: shadowCfg,
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		defer svc.Close()

		r1, err := svc.ObserveTurnWithResult(ctx, makeShadowTestEvent(snap, "ev-det-1", 1))
		if err != nil {
			t.Fatalf("turn 1: %v", err)
		}
		r2, err := svc.ObserveTurnWithResult(ctx, makeShadowTestEvent(snap, "ev-det-2", 2))
		if err != nil {
			t.Fatalf("turn 2: %v", err)
		}
		if err := svc.DrainWholeTurnShadow(ctx); err != nil {
			t.Fatalf("DrainWholeTurnShadow: %v", err)
		}
		if svc.Stats().ExtraInferenceCalls != 0 {
			t.Fatalf("expected ExtraInferenceCalls=0, got %d", svc.Stats().ExtraInferenceCalls)
		}
		h.mu.Lock()
		execLen := len(h.executed)
		h.mu.Unlock()
		return r1, r2, execLen, svc.WholeTurnShadowStats()
	}

	off1, off2, offExec, _ := runTwoTurns(t, false)
	on1, on2, onExec, st := runTwoTurns(t, true)

	if offExec != onExec {
		t.Fatalf("shadow altered actuator execution count: off=%d on=%d", offExec, onExec)
	}
	if diff, err := shadow.CompareWholeTurnBatches(off1.Batch, on1.Batch); err != nil || diff != nil {
		t.Fatalf("shadow altered turn 1 authoritative batch: diff=%s err=%v", diff, err)
	}
	if diff, err := shadow.CompareWholeTurnBatches(off2.Batch, on2.Batch); err != nil || diff != nil {
		t.Fatalf("shadow altered turn 2 authoritative batch: diff=%s err=%v", diff, err)
	}
	if !st.Enabled || st.Submitted != 2 || st.Completed != 2 || st.Matched != 2 || st.Diverged != 0 || st.Errors != 0 || st.ComparisonGaps != 0 || st.EffectSlotsSeen != 0 || !st.Promotable {
		t.Fatalf("unexpected shadow stats: %+v", st)
	}
	if st.ColdPasses != 1 || st.IncrementalPasses != 1 {
		t.Fatalf("expected 1 cold and 1 incremental pass, got %+v", st)
	}
	if st.NodesEvaluated == 0 || st.SourceChanges == 0 || st.SupportChanges == 0 {
		t.Fatalf("expected non-zero node/source/support counters, got %+v", st)
	}
}

func TestWholeTurnShadowCogitamusMatchesAndZeroExtraModelCalls(t *testing.T) {
	ctx := context.Background()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	snap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	snap.ObservedAt = time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC)

	var failModel atomic.Bool
	mdl := &countingInferenceModel{
		fn: func(context.Context, collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
			if failModel.Load() {
				return collective.InferenceAdvice{}, collective.ErrInferenceDegraded
			}
			return collective.InferenceAdvice{Confidence: 0.92, SuggestTaper: true, SuggestedProfileID: "small"}, nil
		},
	}
	h := newHarness(t)
	h.seedFromSnapshot(snap)
	cogIdx := collective.NewFrontierIndex()
	_ = cogIdx.SeedFromSnapshot(snap.Clone())
	cog := collective.NewCogitamusEvaluator(collective.CogitamusConfig{
		Config: collective.Config{
			Clock:               h.clock,
			Index:               cogIdx,
			WorkforceArbitrator: elastic.NewArbitrator(elastic.Config{}),
			PolicyVersion:       collective.DefaultCogitamusPolicyVersion,
		},
		Model:            mdl,
		MinConfidence:    0.55,
		InferenceTimeout: time.Second,
	})
	svc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:          filepath.Join(t.TempDir(), "tl.db"),
		StateProvider:   h,
		Actuator:        h,
		Clock:           h.clock,
		Evaluator:       cog,
		WholeTurnShadow: &runtime.WholeTurnShadowConfig{Enabled: true},
	})
	if err != nil {
		t.Fatalf("OpenService: %v", err)
	}
	defer svc.Close()

	// Turn 1: successful inference advice.
	if _, err := svc.ObserveTurnWithResult(ctx, makeShadowTestEvent(snap, "ev-cog-1", 1)); err != nil {
		t.Fatalf("turn 1: %v", err)
	}
	if err := svc.DrainWholeTurnShadow(ctx); err != nil {
		t.Fatalf("drain 1: %v", err)
	}
	if mdl.calls.Load() != 1 {
		t.Fatalf("expected exactly 1 model call (0 extra from shadow), got %d", mdl.calls.Load())
	}

	// Turn 2: degraded inference fallback.
	failModel.Store(true)
	res2, err := svc.ObserveTurnWithResult(ctx, makeShadowTestEvent(snap, "ev-cog-2", 2))
	if err != nil {
		t.Fatalf("turn 2: %v", err)
	}
	if !res2.Batch.Fallback {
		t.Fatal("expected Fallback=true on turn 2")
	}
	if err := svc.DrainWholeTurnShadow(ctx); err != nil {
		t.Fatalf("drain 2: %v", err)
	}
	if mdl.calls.Load() != 2 {
		t.Fatalf("expected exactly 2 model calls (0 extra from shadow), got %d", mdl.calls.Load())
	}
	st := svc.WholeTurnShadowStats()
	if st.Matched != 2 || st.Diverged != 0 || st.Errors != 0 || st.ComparisonGaps != 0 || !st.Promotable {
		t.Fatalf("unexpected cogitamus shadow stats: %+v", st)
	}
}

func TestWholeTurnShadowDeliberativeRecordsGapZeroExtraModelCalls(t *testing.T) {
	ctx := context.Background()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	snap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	mdl := &countingInferenceModel{}
	h := newHarness(t)
	h.seedFromSnapshot(snap)
	svc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:          filepath.Join(t.TempDir(), "tl.db"),
		StateProvider:   h,
		Actuator:        h,
		Clock:           h.clock,
		InferenceModel:  mdl,
		WholeTurnShadow: &runtime.WholeTurnShadowConfig{Enabled: true},
	})
	if err != nil {
		t.Fatalf("OpenService: %v", err)
	}
	defer svc.Close()

	if _, err := svc.ObserveTurnWithResult(ctx, makeShadowTestEvent(snap, "ev-delib-1", 1)); err != nil {
		t.Fatalf("ObserveTurnWithResult: %v", err)
	}
	if mdl.calls.Load() != 1 {
		t.Fatalf("expected 1 model call (0 extra from shadow), got %d", mdl.calls.Load())
	}
	st := svc.WholeTurnShadowStats()
	if st.SkippedDeliberated != 1 || st.ComparisonGaps != 1 || st.Submitted != 0 || st.Promotable {
		t.Fatalf("expected explicit deliberative gap, got %+v", st)
	}
}

func TestWholeTurnShadowQueueFullDropsNeverBlocksWriter(t *testing.T) {
	ctx := context.Background()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	snap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	snap.ObservedAt = time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC)

	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var mu sync.Mutex
	var obs []runtime.WholeTurnShadowObservation

	h := newHarness(t)
	h.seedFromSnapshot(snap)
	detIdx := collective.NewFrontierIndex()
	_ = detIdx.SeedFromSnapshot(snap.Clone())
	det := collective.NewDeterministicEvaluator(collective.Config{
		Clock: h.clock, Index: detIdx, WorkforceArbitrator: elastic.NewArbitrator(elastic.Config{}),
	})
	svc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        filepath.Join(t.TempDir(), "tl.db"),
		StateProvider: h,
		Actuator:      h,
		Clock:         h.clock,
		Evaluator:     det,
		WholeTurnShadow: &runtime.WholeTurnShadowConfig{
			Enabled:   true,
			QueueSize: 2,
			BeforeEvaluate: func(bctx context.Context) {
				select {
				case entered <- struct{}{}:
				default:
				}
				select {
				case <-release:
				case <-bctx.Done():
				}
			},
			OnResult: func(o runtime.WholeTurnShadowObservation) {
				mu.Lock()
				obs = append(obs, o)
				mu.Unlock()
			},
		},
	})
	if err != nil {
		t.Fatalf("OpenService: %v", err)
	}
	defer svc.Close()

	// Turn 1 enters BeforeEvaluate and stalls the shadow worker.
	if _, err := svc.ObserveTurnWithResult(ctx, makeShadowTestEvent(snap, "ev-q-1", 1)); err != nil {
		t.Fatalf("turn 1: %v", err)
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("shadow worker did not enter BeforeEvaluate")
	}

	// Turns 2..8 must never block the active writer even though queue capacity is 2.
	for i := 2; i <= 8; i++ {
		if _, err := svc.ObserveTurnWithResult(ctx, makeShadowTestEvent(snap, fmt.Sprintf("ev-q-%d", i), uint64(i))); err != nil {
			t.Fatalf("turn %d: %v", i, err)
		}
	}

	mid := svc.WholeTurnShadowStats()
	if mid.DroppedQueueFull != 5 || mid.ComparisonGaps != 5 || mid.Submitted != 3 || mid.Promotable {
		t.Fatalf("expected 3 submitted and 5 dropped queue-full gaps, got %+v", mid)
	}

	close(release)
	drainCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := svc.DrainWholeTurnShadow(drainCtx); err != nil {
		t.Fatalf("DrainWholeTurnShadow: %v", err)
	}
	after := svc.WholeTurnShadowStats()
	if after.Completed != 3 || after.Matched != 3 || after.DroppedQueueFull != 5 || after.ComparisonGaps != 5 || after.Promotable {
		t.Fatalf("expected Promotable=false after drops even when remaining matched, got %+v", after)
	}
	// Verify all 8 authoritative decisions were durably committed.
	for i := 1; i <= 8; i++ {
		if _, found, err := svc.Outbox().LookupDecisionByTrigger(ctx, snap.SwarmID, contract.SourceDriver, fmt.Sprintf("ev-q-%d", i)); err != nil || !found {
			t.Fatalf("missing authoritative decision ev-q-%d: found=%v err=%v", i, found, err)
		}
	}
}

func TestWholeTurnShadowCloseUnblocksStalledWorker(t *testing.T) {
	ctx := context.Background()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	snap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	entered := make(chan struct{}, 1)

	h := newHarness(t)
	h.seedFromSnapshot(snap)
	det := collective.NewDeterministicEvaluator(collective.Config{Clock: h.clock})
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
				case entered <- struct{}{}:
				default:
				}
				<-bctx.Done()
			},
		},
	})
	if err != nil {
		t.Fatalf("OpenService: %v", err)
	}
	if _, err := svc.ObserveTurnWithResult(ctx, makeShadowTestEvent(snap, "ev-close-1", 1)); err != nil {
		t.Fatalf("turn 1: %v", err)
	}
	<-entered
	_, _ = svc.ObserveTurnWithResult(ctx, makeShadowTestEvent(snap, "ev-close-2", 2))
	_, _ = svc.ObserveTurnWithResult(ctx, makeShadowTestEvent(snap, "ev-close-3", 3))

	closedCh := make(chan error, 1)
	go func() { closedCh <- svc.Close() }()
	select {
	case err := <-closedCh:
		if err != nil {
			t.Fatalf("Close returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Service.Close deadlocked on stalled shadow worker")
	}
	// Idempotent second Close.
	if err := svc.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	st := svc.WholeTurnShadowStats()
	if st.DroppedClosed != 3 || st.ComparisonGaps != 3 || st.Completed != 0 || st.Promotable {
		t.Fatalf("expected 3 DroppedClosed gaps on abrupt Close, got %+v", st)
	}
}

func TestWholeTurnShadowImmutablePreEvalCloneIsolation(t *testing.T) {
	ctx := context.Background()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	snap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	snap.ObservedAt = time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC)

	entered := make(chan struct{}, 1)
	release := make(chan struct{})

	h := newHarness(t)
	h.seedFromSnapshot(snap)
	detIdx := collective.NewFrontierIndex()
	_ = detIdx.SeedFromSnapshot(snap.Clone())
	det := collective.NewDeterministicEvaluator(collective.Config{
		Clock: h.clock, Index: detIdx, WorkforceArbitrator: elastic.NewArbitrator(elastic.Config{}),
	})
	svc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        filepath.Join(t.TempDir(), "tl.db"),
		StateProvider: h,
		Actuator:      h,
		Clock:         h.clock,
		Evaluator:     det,
		WholeTurnShadow: &runtime.WholeTurnShadowConfig{
			Enabled: true,
			BeforeEvaluate: func(bctx context.Context) {
				select {
				case entered <- struct{}{}:
				default:
				}
				select {
				case <-release:
				case <-bctx.Done():
				}
			},
		},
	})
	if err != nil {
		t.Fatalf("OpenService: %v", err)
	}
	defer svc.Close()

	ev := makeShadowTestEvent(snap, "ev-iso-1", 1)
	if _, err := svc.ObserveTurnWithResult(ctx, ev); err != nil {
		t.Fatalf("ObserveTurnWithResult: %v", err)
	}
	<-entered
	if stMid := svc.WholeTurnShadowStats(); stMid.Promotable {
		t.Fatalf("shadow must not report Promotable while a comparison is in flight: %+v", stMid)
	}

	// Mutate live state, index direction, index epoch, and clock while shadow job is waiting.
	detIdx.RecordCommittedDirection(snap.SwarmID, "expand", snap.Clone())
	h.clock.Advance(10 * time.Minute)
	h.mu.Lock()
	h.swarms[snap.SwarmID].live.Pool.Cordoned = true
	h.swarms[snap.SwarmID].live.Quota.BudgetRemainingPct = 0
	h.mu.Unlock()

	close(release)
	if err := svc.DrainWholeTurnShadow(ctx); err != nil {
		t.Fatalf("DrainWholeTurnShadow: %v", err)
	}
	st := svc.WholeTurnShadowStats()
	if st.Matched != 1 || st.Diverged != 0 || !st.Promotable {
		t.Fatalf("expected immutable pre-eval clone match despite post-eval mutations, got %+v", st)
	}

	// Also prove Promotable flips back to false while a second turn is in flight after 1 clean match.
	entered2 := make(chan struct{}, 1)
	release2 := make(chan struct{})
	var callNum atomic.Int32
	h2 := newHarness(t)
	h2.seedFromSnapshot(snap)
	det2 := collective.NewDeterministicEvaluator(collective.Config{Clock: h2.clock, WorkforceArbitrator: elastic.NewArbitrator(elastic.Config{})})
	svc2, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        filepath.Join(t.TempDir(), "tl2.db"),
		StateProvider: h2,
		Actuator:      h2,
		Clock:         h2.clock,
		Evaluator:     det2,
		WholeTurnShadow: &runtime.WholeTurnShadowConfig{
			Enabled: true,
			BeforeEvaluate: func(bctx context.Context) {
				if callNum.Add(1) == 2 {
					select {
					case entered2 <- struct{}{}:
					default:
					}
					select {
					case <-release2:
					case <-bctx.Done():
					}
				}
			},
		},
	})
	if err != nil {
		t.Fatalf("OpenService 2: %v", err)
	}
	defer svc2.Close()
	if _, err := svc2.ObserveTurnWithResult(ctx, makeShadowTestEvent(snap, "ev-prom-1", 1)); err != nil {
		t.Fatalf("prom turn 1: %v", err)
	}
	if err := svc2.DrainWholeTurnShadow(ctx); err != nil {
		t.Fatalf("drain prom 1: %v", err)
	}
	if !svc2.WholeTurnShadowStats().Promotable {
		t.Fatalf("expected Promotable=true after 1 drained clean match, got %+v", svc2.WholeTurnShadowStats())
	}
	if _, err := svc2.ObserveTurnWithResult(ctx, makeShadowTestEvent(snap, "ev-prom-2", 2)); err != nil {
		t.Fatalf("prom turn 2: %v", err)
	}
	<-entered2
	if svc2.WholeTurnShadowStats().Promotable {
		t.Fatalf("expected Promotable=false while turn 2 is in flight, got %+v", svc2.WholeTurnShadowStats())
	}
	close(release2)
	if err := svc2.DrainWholeTurnShadow(ctx); err != nil {
		t.Fatalf("drain prom 2: %v", err)
	}
	if !svc2.WholeTurnShadowStats().Promotable {
		t.Fatalf("expected Promotable=true once turn 2 drains cleanly, got %+v", svc2.WholeTurnShadowStats())
	}
}

func TestWholeTurnShadowDivergenceNegativeControl(t *testing.T) {
	ctx := context.Background()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	snap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()

	// Build a tampered shadow evaluator with DisableDamping=true while legacy has damping enabled.
	tamperedEv, err := shadow.NewWholeTurnEvaluator(shadow.WholeTurnConfig{
		ActorRole: contract.RoleWorker,
	})
	if err != nil {
		t.Fatalf("tamperedEv: %v", err)
	}
	// Note: runner passes ActorRole from capture, so trigger divergence via custom MaxActions=1 or wrong PolicyVersion?
	// Use a deterministic evaluator whose PolicyVersion matches, and override actor role? No: runner sets opts.ActorRole = capData.actorRole,
	// opts.PolicyVersion = capData.policyVersion, opts.DisableCoalescing, opts.DisableDamping.
	// Using MaxActions=1 when batch has >=2 actions triggers OutcomeDeny("action_bound_exceeded") -> Diverged=1!
	_ = tamperedEv
	tightEv, err := shadow.NewWholeTurnEvaluator(shadow.WholeTurnConfig{MaxActions: 1})
	if err != nil {
		t.Fatalf("tightEv: %v", err)
	}

	var gotObs runtime.WholeTurnShadowObservation
	var obsCount atomic.Int32

	h := newHarness(t)
	// Ensure >=2 actions (mixed work and reviews).
	mixed := fixtures.FivePlusSixty.Cases[1].Snapshot.Clone()
	h.seedFromSnapshot(mixed)
	det := collective.NewDeterministicEvaluator(collective.Config{
		Clock:               h.clock,
		WorkforceArbitrator: elastic.NewArbitrator(elastic.Config{}),
	})
	svc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        filepath.Join(t.TempDir(), "tl.db"),
		StateProvider: h,
		Actuator:      h,
		Clock:         h.clock,
		Evaluator:     det,
		WholeTurnShadow: &runtime.WholeTurnShadowConfig{
			Enabled:   true,
			Evaluator: tightEv,
			OnResult: func(o runtime.WholeTurnShadowObservation) {
				gotObs = o
				obsCount.Add(1)
			},
		},
	})
	if err != nil {
		t.Fatalf("OpenService: %v", err)
	}
	defer svc.Close()

	res, err := svc.ObserveTurnWithResult(ctx, makeShadowTestEvent(mixed, "ev-div-1", 1))
	if err != nil {
		t.Fatalf("authoritative turn must succeed despite shadow divergence: %v", err)
	}
	if len(res.Batch.Actions) < 2 {
		t.Fatalf("expected >=2 actions in fixture to exercise bound divergence, got %d", len(res.Batch.Actions))
	}
	if err := svc.DrainWholeTurnShadow(ctx); err != nil {
		t.Fatalf("DrainWholeTurnShadow: %v", err)
	}
	st := svc.WholeTurnShadowStats()
	if st.Diverged != 1 || st.Matched != 0 || st.Promotable || obsCount.Load() != 1 || gotObs.State != "diverged" || gotObs.AllowPromote {
		t.Fatalf("expected divergent shadow observation with Promotable=false, got stats=%+v obs=%+v", st, gotObs)
	}
	if gotObs.Diff == nil || gotObs.Diff.Category != "outcome" {
		t.Fatalf("expected structured outcome diff, got %+v", gotObs.Diff)
	}
	// Verify authoritative batch was still committed untouched.
	dec, found, err := svc.Outbox().LookupDecisionByTrigger(ctx, mixed.SwarmID, contract.SourceDriver, "ev-div-1")
	if err != nil || !found || len(dec.Batch.Actions) != len(res.Batch.Actions) {
		t.Fatalf("authoritative decision corrupted: found=%v err=%v", found, err)
	}
	_ = snap
}

func TestWholeTurnShadowVisibilityBoundaryInterruptions(t *testing.T) {
	ctx := context.Background()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	snap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	snap.ObservedAt = time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC)

	// 1. Pre-visibility interruption (BeforeDecisionCommit) + restart recovery.
	t.Run("pre_visibility_interrupt_and_recover", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "pre.db")
		h := newHarness(t)
		h.seedFromSnapshot(snap)
		det1 := collective.NewDeterministicEvaluator(collective.Config{Clock: h.clock, WorkforceArbitrator: elastic.NewArbitrator(elastic.Config{})})
		svc1, err := runtime.OpenService(ctx, runtime.Config{
			DBPath: dbPath, StateProvider: h, Actuator: h, Clock: h.clock, Evaluator: det1,
			Faults: &runtime.FaultHooks{
				BeforeDecisionCommit: func(context.Context, contract.DecisionSnapshot, contract.DecisionBatch) error {
					return errors.New("simulated crash before WAL commit")
				},
			},
			WholeTurnShadow: &runtime.WholeTurnShadowConfig{Enabled: true},
		})
		if err != nil {
			t.Fatalf("OpenService 1: %v", err)
		}
		ev := makeShadowTestEvent(snap, "ev-pre-1", 1)
		if _, err := svc1.ObserveTurnWithResult(ctx, ev); !errors.Is(err, runtime.ErrInterruptedPreVisible) {
			t.Fatalf("expected ErrInterruptedPreVisible, got %v", err)
		}
		if _, found, err := svc1.Outbox().LookupDecisionByTrigger(ctx, snap.SwarmID, contract.SourceDriver, "ev-pre-1"); err != nil || found {
			t.Fatalf("expected zero visible decision before commit: found=%v err=%v", found, err)
		}
		h.mu.Lock()
		execBefore := len(h.executed)
		h.mu.Unlock()
		if execBefore != 0 {
			t.Fatalf("expected 0 actuator executions before commit, got %d", execBefore)
		}
		if err := svc1.Close(); err != nil {
			t.Fatalf("Close 1: %v", err)
		}

		// Reopen fresh Service (clean recovery) and retry exact same event.
		det2 := collective.NewDeterministicEvaluator(collective.Config{Clock: h.clock, WorkforceArbitrator: elastic.NewArbitrator(elastic.Config{})})
		svc2, err := runtime.OpenService(ctx, runtime.Config{
			DBPath: dbPath, StateProvider: h, Actuator: h, Clock: h.clock, Evaluator: det2,
			WholeTurnShadow: &runtime.WholeTurnShadowConfig{Enabled: true},
		})
		if err != nil {
			t.Fatalf("OpenService 2: %v", err)
		}
		defer svc2.Close()
		res, err := svc2.ObserveTurnWithResult(ctx, ev)
		if err != nil {
			t.Fatalf("retry ObserveTurnWithResult: %v", err)
		}
		if err := svc2.DrainWholeTurnShadow(ctx); err != nil {
			t.Fatalf("drain 2: %v", err)
		}
		if res.DecisionStatus != runtime.DecisionSettled {
			t.Fatalf("expected DecisionSettled after recovery, got %s", res.DecisionStatus)
		}
		st := svc2.WholeTurnShadowStats()
		if st.Matched != 1 || st.Diverged != 0 || !st.Promotable {
			t.Fatalf("expected clean shadow match after pre-visibility recovery, got %+v", st)
		}
	})

	// 2. Post-visibility interruption (AfterDecisionCommit) + restart recovery.
	t.Run("post_visibility_interrupt_and_recover", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "post.db")
		h := newHarness(t)
		h.seedFromSnapshot(snap)
		det1 := collective.NewDeterministicEvaluator(collective.Config{Clock: h.clock, WorkforceArbitrator: elastic.NewArbitrator(elastic.Config{})})
		var committedID string
		svc1, err := runtime.OpenService(ctx, runtime.Config{
			DBPath: dbPath, StateProvider: h, Actuator: h, Clock: h.clock, Evaluator: det1,
			Faults: &runtime.FaultHooks{
				AfterDecisionCommit: func(_ context.Context, rec runtime.CommittedDecision) error {
					committedID = rec.DecisionID
					return errors.New("simulated crash after WAL commit")
				},
			},
			WholeTurnShadow: &runtime.WholeTurnShadowConfig{Enabled: true},
		})
		if err != nil {
			t.Fatalf("OpenService 1: %v", err)
		}
		ev := makeShadowTestEvent(snap, "ev-post-1", 1)
		if _, err := svc1.ObserveTurnWithResult(ctx, ev); !errors.Is(err, runtime.ErrInterruptedPostVisible) {
			t.Fatalf("expected ErrInterruptedPostVisible, got %v", err)
		}
		if err := svc1.DrainWholeTurnShadow(ctx); err != nil {
			t.Fatalf("drain 1: %v", err)
		}
		if st1 := svc1.WholeTurnShadowStats(); st1.Matched != 1 || st1.Diverged != 0 {
			t.Fatalf("expected 1 shadow match on first pass, got %+v", st1)
		}
		if err := svc1.Close(); err != nil {
			t.Fatalf("Close 1: %v", err)
		}

		// Reopen fresh Service and retry exact same event: must recover same DecisionID without re-evaluating or duplicating.
		det2 := collective.NewDeterministicEvaluator(collective.Config{Clock: h.clock, WorkforceArbitrator: elastic.NewArbitrator(elastic.Config{})})
		svc2, err := runtime.OpenService(ctx, runtime.Config{
			DBPath: dbPath, StateProvider: h, Actuator: h, Clock: h.clock, Evaluator: det2,
			WholeTurnShadow: &runtime.WholeTurnShadowConfig{Enabled: true},
		})
		if err != nil {
			t.Fatalf("OpenService 2: %v", err)
		}
		defer svc2.Close()
		res, err := svc2.ObserveTurnWithResult(ctx, ev)
		if err != nil {
			t.Fatalf("retry ObserveTurnWithResult: %v", err)
		}
		if res.Batch.DecisionID != committedID || !res.Recovered || res.DecisionStatus != runtime.DecisionSettled {
			t.Fatalf("expected recovered DecisionID=%s settled, got id=%s recovered=%v status=%s", committedID, res.Batch.DecisionID, res.Recovered, res.DecisionStatus)
		}
		// Duplicate/recovery path must not re-evaluate or double-submit shadow.
		if st2 := svc2.WholeTurnShadowStats(); st2.Submitted != 0 {
			t.Fatalf("expected 0 new shadow submissions on post-visibility outbox recovery, got %+v", st2)
		}
		// Second retry is pure duplicate.
		resDup, err := svc2.ObserveTurnWithResult(ctx, ev)
		if err != nil || !resDup.Duplicate || resDup.Batch.DecisionID != committedID {
			t.Fatalf("expected duplicate replay of %s, got dup=%v id=%s err=%v", committedID, resDup.Duplicate, resDup.Batch.DecisionID, err)
		}
	})
}

func benchmarkActiveWriterMode(b *testing.B, mode string) {
	b.Helper()
	ctx := context.Background()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		b.Fatalf("LoadGoldenFixtures: %v", err)
	}
	snap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	snap.ObservedAt = time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC)

	h := &harness{
		clock:       contract.NewFakeClock(snap.ObservedAt, "boot-bench-1"),
		swarms:      make(map[string]*swarmStateEntry),
		poolMap:     make(map[string][]runtime.SwarmTarget),
		byActionKey: make(map[string]contract.ActionResult),
		execCount:   make(map[string]int),
	}
	h.seedFromSnapshot(snap)
	detIdx := collective.NewFrontierIndex()
	_ = detIdx.SeedFromSnapshot(snap.Clone())
	det := collective.NewDeterministicEvaluator(collective.Config{
		Clock:               h.clock,
		Index:               detIdx,
		WorkforceArbitrator: elastic.NewArbitrator(elastic.Config{}),
		DisableCoalescing:   true,
	})

	var shadowCfg *runtime.WholeTurnShadowConfig
	var entered chan struct{}
	switch mode {
	case "off":
		shadowCfg = nil
	case "on_async":
		shadowCfg = &runtime.WholeTurnShadowConfig{Enabled: true, QueueSize: 64}
	case "on_queue_full_drop":
		entered = make(chan struct{}, 1)
		shadowCfg = &runtime.WholeTurnShadowConfig{
			Enabled:   true,
			QueueSize: 1,
			BeforeEvaluate: func(bctx context.Context) {
				select {
				case entered <- struct{}{}:
				default:
				}
				<-bctx.Done()
			},
		}
	default:
		b.Fatalf("unknown mode %q", mode)
	}

	svc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:          filepath.Join(b.TempDir(), "bench.db"),
		StateProvider:   h,
		Actuator:        h,
		Clock:           h.clock,
		Evaluator:       det,
		WholeTurnShadow: shadowCfg,
	})
	if err != nil {
		b.Fatalf("OpenService: %v", err)
	}
	defer svc.Close()

	var seq uint64
	// Warmup outside timing window (and fill queue in on_queue_full_drop mode).
	for w := 0; w < 3; w++ {
		seq++
		if _, err := svc.ObserveTurnWithResult(ctx, makeShadowTestEvent(snap, fmt.Sprintf("ev-warm-%d", seq), seq)); err != nil {
			b.Fatalf("warmup: %v", err)
		}
		if w == 0 && entered != nil {
			<-entered
		}
	}
	if mode == "on_async" {
		_ = svc.DrainWholeTurnShadow(ctx)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		seq++
		if _, err := svc.ObserveTurnWithResult(ctx, makeShadowTestEvent(snap, fmt.Sprintf("ev-b-%d", seq), seq)); err != nil {
			b.Fatalf("ObserveTurnWithResult: %v", err)
		}
	}
	b.StopTimer()
	st := svc.WholeTurnShadowStats()
	if mode == "on_queue_full_drop" && st.DroppedQueueFull == 0 {
		b.Fatalf("expected non-zero DroppedQueueFull in on_queue_full_drop mode, got %+v", st)
	}
	b.ReportMetric(float64(st.Submitted), "shadow_sub")
	b.ReportMetric(float64(st.DroppedQueueFull), "shadow_drop")
}

func BenchmarkWholeTurnShadowActiveWriterOff(b *testing.B) {
	benchmarkActiveWriterMode(b, "off")
}

func BenchmarkWholeTurnShadowActiveWriterOnAsync(b *testing.B) {
	benchmarkActiveWriterMode(b, "on_async")
}

func BenchmarkWholeTurnShadowActiveWriterOnQueueFullDrop(b *testing.B) {
	benchmarkActiveWriterMode(b, "on_queue_full_drop")
}

func observeWithTimeout(t *testing.T, svc *runtime.Service, ev contract.TurnEvent, timeout time.Duration) runtime.TurnCycleResult {
	t.Helper()
	type out struct {
		res runtime.TurnCycleResult
		err error
	}
	ch := make(chan out, 1)
	go func() {
		r, err := svc.ObserveTurnWithResult(context.Background(), ev)
		ch <- out{res: r, err: err}
	}()
	select {
	case o := <-ch:
		if o.err != nil {
			t.Fatalf("ObserveTurnWithResult(%s): %v", ev.EventID, o.err)
		}
		return o.res
	case <-time.After(timeout):
		t.Fatalf("active writer blocked on ObserveTurnWithResult(%s) beyond %s", ev.EventID, timeout)
		return runtime.TurnCycleResult{}
	}
}

func checkWholeTurnStatsCoherent(st runtime.WholeTurnShadowStats, maxGapSwarms int, beforeClose bool) error {
	if !st.Enabled {
		return fmt.Errorf("expected Enabled=true, got %+v", st)
	}
	if st.Pending < 0 || st.PendingObservations < 0 {
		return fmt.Errorf("negative pending count: %+v", st)
	}
	if st.QueueDepth < 0 || st.QueueDepth > st.QueueCapacity {
		return fmt.Errorf("queue depth out of bounds: %+v", st)
	}
	if st.QueueDepth > st.Pending {
		return fmt.Errorf("queue depth exceeds pending count: %+v", st)
	}
	if beforeClose {
		if st.Submitted < st.Completed+uint64(st.Pending) || st.Submitted > st.Completed+uint64(st.Pending)+st.SkippedUnsupported {
			return fmt.Errorf("incoherent submitted accounting before close: %+v", st)
		}
	} else {
		if st.Submitted < st.Completed+uint64(st.Pending) || st.Submitted > st.Completed+uint64(st.Pending)+st.DroppedClosed+st.SkippedUnsupported {
			return fmt.Errorf("incoherent submitted accounting across close: %+v", st)
		}
	}
	if st.Completed != st.Matched+st.Diverged+st.Errors && st.Errors == 0 {
		return fmt.Errorf("incoherent completed breakdown: %+v", st)
	}
	wantGaps := st.DroppedQueueFull + st.DroppedClosed + st.SkippedDeliberated + st.SkippedUnsupported + st.Errors
	if st.ComparisonGaps != wantGaps {
		return fmt.Errorf("incoherent comparison gaps (want %d): %+v", wantGaps, st)
	}
	if st.TrackedGapSwarms < 0 || st.TrackedGapSwarms > maxGapSwarms {
		return fmt.Errorf("tracked gap swarms exceeds cap %d: %+v", maxGapSwarms, st)
	}
	if st.GlobalGapUnknown && (st.TrackedGapSwarms != 0 || st.Promotable) {
		return fmt.Errorf("GlobalGapUnknown must clear tracked map and forbid Promotable: %+v", st)
	}
	if st.Promotable {
		if st.Completed == 0 ||
			st.Submitted != st.Completed ||
			st.Pending != 0 ||
			st.PendingObservations != 0 ||
			st.QueueDepth != 0 ||
			st.Matched != st.Completed ||
			st.Diverged != 0 ||
			st.Errors != 0 ||
			st.DroppedQueueFull != 0 ||
			st.DroppedClosed != 0 ||
			st.DroppedObservations != 0 ||
			st.SkippedDeliberated != 0 ||
			st.SkippedUnsupported != 0 ||
			st.ComparisonGaps != 0 ||
			st.GlobalGapUnknown ||
			st.TrackedGapSwarms != 0 ||
			st.EffectSlotsSeen != 0 {
			return fmt.Errorf("Promotable=true on incomplete or inconsistent snapshot: %+v", st)
		}
	}
	return nil
}

func assertWholeTurnStatsCoherent(t testing.TB, st runtime.WholeTurnShadowStats, maxGapSwarms int, beforeClose bool) {
	t.Helper()
	if err := checkWholeTurnStatsCoherent(st, maxGapSwarms, beforeClose); err != nil {
		t.Fatal(err)
	}
}

func TestWholeTurnShadowBlockedOnResultNeverBlocksWriter(t *testing.T) {
	ctx := context.Background()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	baseSnap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	baseSnap.ObservedAt = time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC)

	t.Run("queue_full_stalled_eval_and_blocked_callback", func(t *testing.T) {
		evalEntered := make(chan struct{}, 1)
		releaseEval := make(chan struct{})
		obsEntered := make(chan struct{}, 1)
		releaseObs := make(chan struct{})
		var releaseOnce sync.Once
		releaseAll := func() {
			releaseOnce.Do(func() {
				close(releaseObs)
				close(releaseEval)
			})
		}

		h := newHarness(t)
		h.seedFromSnapshot(baseSnap)
		det := collective.NewDeterministicEvaluator(collective.Config{Clock: h.clock})
		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        filepath.Join(t.TempDir(), "tl.db"),
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
			Evaluator:     det,
			WholeTurnShadow: &runtime.WholeTurnShadowConfig{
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
				OnResult: func(runtime.WholeTurnShadowObservation) {
					select {
					case obsEntered <- struct{}{}:
					default:
					}
					<-releaseObs
				},
			},
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		defer svc.Close()
		defer releaseAll()

		// Turn 1 stalls BeforeEvaluate; turn 2 fills QueueSize=1.
		observeWithTimeout(t, svc, makeShadowTestEvent(baseSnap, "ev-blk-1", 1), 2*time.Second)
		select {
		case <-evalEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("shadow worker did not enter BeforeEvaluate")
		}
		observeWithTimeout(t, svc, makeShadowTestEvent(baseSnap, "ev-blk-2", 2), 2*time.Second)

		// Turn 3 hits drop_queue_full and must return BEFORE releaseObs is closed.
		observeWithTimeout(t, svc, makeShadowTestEvent(baseSnap, "ev-blk-3", 3), 2*time.Second)
		select {
		case <-obsEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("observation worker did not enter blocked OnResult")
		}

		// Turns 4..40 must all return without blocking while OnResult remains
		// blocked and without spawning unbounded goroutines.
		goroutinesBefore := goruntime.NumGoroutine()
		for i := 4; i <= 40; i++ {
			observeWithTimeout(t, svc, makeShadowTestEvent(baseSnap, fmt.Sprintf("ev-blk-%d", i), uint64(i)), 2*time.Second)
		}
		goroutinesAfter := goruntime.NumGoroutine()
		if goroutinesAfter > goroutinesBefore+4 {
			t.Fatalf("unbounded goroutine growth across 37 dropped turns: before=%d after=%d", goroutinesBefore, goroutinesAfter)
		}

		mid := svc.WholeTurnShadowStats()
		assertWholeTurnStatsCoherent(t, mid, runtime.DefaultWholeTurnShadowMaxTrackedGapSwarms, true)
		if mid.Submitted != 2 || mid.Pending != 2 || mid.Completed != 0 || mid.DroppedQueueFull != 38 || mid.ComparisonGaps != 38 || mid.DroppedObservations < 36 || mid.PendingObservations == 0 || mid.Promotable {
			t.Fatalf("unexpected mid stats while callback blocked: %+v", mid)
		}

		// Release callback and worker, then confirm Drain and Close succeed.
		releaseAll()
		drainCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if err := svc.DrainWholeTurnShadow(drainCtx); err != nil {
			t.Fatalf("DrainWholeTurnShadow: %v", err)
		}
		after := svc.WholeTurnShadowStats()
		assertWholeTurnStatsCoherent(t, after, runtime.DefaultWholeTurnShadowMaxTrackedGapSwarms, true)
		if after.Completed != 2 || after.Pending != 0 || after.PendingObservations != 0 || after.Promotable {
			t.Fatalf("unexpected post-drain stats: %+v", after)
		}
	})

	t.Run("deliberative_skip_with_blocked_callback", func(t *testing.T) {
		obsEntered := make(chan struct{}, 1)
		releaseObs := make(chan struct{})
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseObs) }) }

		mdl := &countingInferenceModel{}
		h := newHarness(t)
		h.seedFromSnapshot(baseSnap)
		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:         filepath.Join(t.TempDir(), "tl.db"),
			StateProvider:  h,
			Actuator:       h,
			Clock:          h.clock,
			InferenceModel: mdl,
			WholeTurnShadow: &runtime.WholeTurnShadowConfig{
				Enabled:   true,
				QueueSize: 1,
				OnResult: func(runtime.WholeTurnShadowObservation) {
					select {
					case obsEntered <- struct{}{}:
					default:
					}
					<-releaseObs
				},
			},
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		defer svc.Close()
		defer release()

		observeWithTimeout(t, svc, makeShadowTestEvent(baseSnap, "ev-dskip-1", 1), 2*time.Second)
		select {
		case <-obsEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("observation worker did not enter blocked OnResult")
		}
		for i := 2; i <= 10; i++ {
			observeWithTimeout(t, svc, makeShadowTestEvent(baseSnap, fmt.Sprintf("ev-dskip-%d", i), uint64(i)), 2*time.Second)
		}
		mid := svc.WholeTurnShadowStats()
		assertWholeTurnStatsCoherent(t, mid, runtime.DefaultWholeTurnShadowMaxTrackedGapSwarms, true)
		if mid.SkippedDeliberated != 10 || mid.ComparisonGaps != 10 || mid.DroppedObservations < 8 || mid.Promotable {
			t.Fatalf("unexpected deliberative skip stats: %+v", mid)
		}
		release()
	})

	t.Run("completed_match_with_blocked_callback", func(t *testing.T) {
		obsEntered := make(chan struct{}, 1)
		releaseObs := make(chan struct{})
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseObs) }) }

		h := newHarness(t)
		h.seedFromSnapshot(baseSnap)
		det := collective.NewDeterministicEvaluator(collective.Config{Clock: h.clock})
		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        filepath.Join(t.TempDir(), "tl.db"),
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
			Evaluator:     det,
			WholeTurnShadow: &runtime.WholeTurnShadowConfig{
				Enabled:   true,
				QueueSize: 1,
				OnResult: func(runtime.WholeTurnShadowObservation) {
					select {
					case obsEntered <- struct{}{}:
					default:
					}
					<-releaseObs
				},
			},
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		defer svc.Close()
		defer release()

		observeWithTimeout(t, svc, makeShadowTestEvent(baseSnap, "ev-cm-1", 1), 2*time.Second)
		select {
		case <-obsEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("observation worker did not enter blocked OnResult")
		}
		if st := svc.WholeTurnShadowStats(); st.PendingObservations == 0 || st.Promotable {
			t.Fatalf("expected PendingObservations>0 and Promotable=false while OnResult blocked, got %+v", st)
		}
		for i := 2; i <= 10; i++ {
			observeWithTimeout(t, svc, makeShadowTestEvent(baseSnap, fmt.Sprintf("ev-cm-%d", i), uint64(i)), 2*time.Second)
		}
		release()
		drainCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if err := svc.DrainWholeTurnShadow(drainCtx); err != nil {
			t.Fatalf("DrainWholeTurnShadow: %v", err)
		}
		after := svc.WholeTurnShadowStats()
		assertWholeTurnStatsCoherent(t, after, runtime.DefaultWholeTurnShadowMaxTrackedGapSwarms, true)
		if after.DroppedObservations == 0 || after.Promotable {
			t.Fatalf("expected DroppedObservations>0 and Promotable=false after obs buffer overflow, got %+v", after)
		}
	})
}

func TestWholeTurnShadowGapOverflowStickyGlobalUnknown(t *testing.T) {
	ctx := context.Background()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	baseSnap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	baseSnap.ObservedAt = time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC)

	snapFor := func(swarmID string) contract.DecisionSnapshot {
		s := baseSnap.Clone()
		s.SwarmID = swarmID
		s.RootSwarmID = swarmID
		return s
	}

	t.Run("explicit_cap_and_sticky_overflow", func(t *testing.T) {
		var stallActive atomic.Bool
		stallActive.Store(true)
		evalEntered := make(chan struct{}, 1)
		releaseEval := make(chan struct{})
		obsCh := make(chan runtime.WholeTurnShadowObservation, 16)

		h := newHarness(t)
		for _, id := range []string{"stall-1", "stall-2", "gap-0", "gap-1", "gap-2", "gap-3", "clean-other"} {
			h.seedFromSnapshot(snapFor(id))
		}
		det := collective.NewDeterministicEvaluator(collective.Config{Clock: h.clock})
		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        filepath.Join(t.TempDir(), "tl.db"),
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
			Evaluator:     det,
			WholeTurnShadow: &runtime.WholeTurnShadowConfig{
				Enabled:             true,
				QueueSize:           4,
				MaxTrackedGapSwarms: 2,
				BeforeEvaluate: func(bctx context.Context) {
					if !stallActive.Load() {
						return
					}
					select {
					case evalEntered <- struct{}{}:
					default:
					}
					select {
					case <-releaseEval:
					case <-bctx.Done():
					}
				},
				OnResult: func(o runtime.WholeTurnShadowObservation) {
					obsCh <- o
				},
			},
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		defer svc.Close()

		// Fill active slot + QueueSize=4.
		observeWithTimeout(t, svc, makeShadowTestEvent(snapFor("stall-1"), "ev-s1", 1), 2*time.Second)
		<-evalEntered
		for i := 1; i <= 4; i++ {
			observeWithTimeout(t, svc, makeShadowTestEvent(snapFor("stall-2"), fmt.Sprintf("ev-s2-%d", i), uint64(i)), 2*time.Second)
		}

		// Drop 1 distinct swarm (gap-0) -> TrackedGapSwarms=1, not overflowed.
		observeWithTimeout(t, svc, makeShadowTestEvent(snapFor("gap-0"), "ev-g0-1", 1), 2*time.Second)
		<-obsCh
		if st := svc.WholeTurnShadowStats(); st.TrackedGapSwarms != 1 || st.GlobalGapUnknown || st.Promotable {
			t.Fatalf("after 1st gap swarm: %+v", st)
		}

		// Release stall and verify clean-other is NOT marked gapped before overflow.
		stallActive.Store(false)
		close(releaseEval)
		if err := svc.DrainWholeTurnShadow(ctx); err != nil {
			t.Fatalf("drain before overflow: %v", err)
		}
		for len(obsCh) > 0 {
			<-obsCh
		}
		observeWithTimeout(t, svc, makeShadowTestEvent(snapFor("clean-other"), "ev-clean-1", 1), 2*time.Second)
		cleanBefore := <-obsCh
		if cleanBefore.State != "matched" || cleanBefore.HasGap || !cleanBefore.AllowPromote {
			t.Fatalf("expected clean-other observation unaffected before overflow, got %+v", cleanBefore)
		}
		if st := svc.WholeTurnShadowStats(); st.Promotable || st.DroppedObservations != 0 {
			t.Fatalf("expected runner Promotable=false and 0 dropped obs, got %+v", st)
		}

		// Re-arm stall and fill queue again (use fresh channel via service 2 with QueueSize=1 for deterministic overflow).
		releaseEval2 := make(chan struct{})
		evalEntered2 := make(chan struct{}, 1)
		stallActive2 := atomic.Bool{}
		stallActive2.Store(true)
		obsCh2 := make(chan runtime.WholeTurnShadowObservation, 16)
		h2 := newHarness(t)
		for _, id := range []string{"stall-a", "stall-b", "gap-0", "gap-1", "gap-2", "gap-3", "never-gapped"} {
			h2.seedFromSnapshot(snapFor(id))
		}
		det2 := collective.NewDeterministicEvaluator(collective.Config{Clock: h2.clock})
		svc2, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        filepath.Join(t.TempDir(), "tl2.db"),
			StateProvider: h2,
			Actuator:      h2,
			Clock:         h2.clock,
			Evaluator:     det2,
			WholeTurnShadow: &runtime.WholeTurnShadowConfig{
				Enabled:             true,
				QueueSize:           1,
				MaxTrackedGapSwarms: 2,
				BeforeEvaluate: func(bctx context.Context) {
					if !stallActive2.Load() {
						return
					}
					select {
					case evalEntered2 <- struct{}{}:
					default:
					}
					select {
					case <-releaseEval2:
					case <-bctx.Done():
					}
				},
				OnResult: func(o runtime.WholeTurnShadowObservation) {
					obsCh2 <- o
				},
			},
		})
		if err != nil {
			t.Fatalf("OpenService 2: %v", err)
		}
		defer svc2.Close()

		observeWithTimeout(t, svc2, makeShadowTestEvent(snapFor("stall-a"), "ev-sa", 1), 2*time.Second)
		<-evalEntered2
		observeWithTimeout(t, svc2, makeShadowTestEvent(snapFor("stall-b"), "ev-sb", 1), 2*time.Second)

		// gap-0 -> 1, gap-1 -> 2, duplicate gap-1 -> still 2 (no overflow), gap-2 -> overflow!
		observeWithTimeout(t, svc2, makeShadowTestEvent(snapFor("gap-0"), "ev-g0", 1), 2*time.Second)
		<-obsCh2
		observeWithTimeout(t, svc2, makeShadowTestEvent(snapFor("gap-1"), "ev-g1a", 1), 2*time.Second)
		<-obsCh2
		observeWithTimeout(t, svc2, makeShadowTestEvent(snapFor("gap-1"), "ev-g1b", 2), 2*time.Second)
		<-obsCh2
		if st := svc2.WholeTurnShadowStats(); st.TrackedGapSwarms != 2 || st.GlobalGapUnknown {
			t.Fatalf("duplicate gapped swarm must not trigger overflow at cap=2: %+v", st)
		}
		observeWithTimeout(t, svc2, makeShadowTestEvent(snapFor("gap-2"), "ev-g2", 1), 2*time.Second)
		<-obsCh2
		if st := svc2.WholeTurnShadowStats(); !st.GlobalGapUnknown || st.TrackedGapSwarms != 0 || st.Promotable {
			t.Fatalf("3rd distinct gapped swarm must overflow to sticky GlobalGapUnknown with cleared map: %+v", st)
		}
		// Further gapped swarm keeps map empty and GlobalGapUnknown sticky.
		observeWithTimeout(t, svc2, makeShadowTestEvent(snapFor("gap-3"), "ev-g3", 1), 2*time.Second)
		<-obsCh2
		if st := svc2.WholeTurnShadowStats(); !st.GlobalGapUnknown || st.TrackedGapSwarms != 0 {
			t.Fatalf("expected map to remain empty after overflow: %+v", st)
		}

		// Release stall, drain, then confirm a never-gapped swarm inherits global unknown.
		stallActive2.Store(false)
		close(releaseEval2)
		if err := svc2.DrainWholeTurnShadow(ctx); err != nil {
			t.Fatalf("drain 2: %v", err)
		}
		for len(obsCh2) > 0 {
			<-obsCh2
		}
		observeWithTimeout(t, svc2, makeShadowTestEvent(snapFor("never-gapped"), "ev-ng-1", 1), 2*time.Second)
		ngObs := <-obsCh2
		if ngObs.State != "matched" || !ngObs.HasGap || ngObs.AllowPromote {
			t.Fatalf("expected never-gapped swarm to inherit conservative sticky global unknown, got %+v", ngObs)
		}
		stFinal := svc2.WholeTurnShadowStats()
		assertWholeTurnStatsCoherent(t, stFinal, 2, true)
		if !stFinal.GlobalGapUnknown || stFinal.TrackedGapSwarms != 0 || stFinal.Promotable || stFinal.DroppedObservations != 0 {
			t.Fatalf("unexpected final overflow stats: %+v", stFinal)
		}
	})

	t.Run("default_cap_64_overflows_on_65th_swarm", func(t *testing.T) {
		evalEntered := make(chan struct{}, 1)
		releaseEval := make(chan struct{})
		h := newHarness(t)
		h.seedFromSnapshot(snapFor("d-stall-a"))
		h.seedFromSnapshot(snapFor("d-stall-b"))
		for i := 0; i <= runtime.DefaultWholeTurnShadowMaxTrackedGapSwarms; i++ {
			h.seedFromSnapshot(snapFor(fmt.Sprintf("d-gap-%d", i)))
		}
		det := collective.NewDeterministicEvaluator(collective.Config{Clock: h.clock})
		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        filepath.Join(t.TempDir(), "tl-def.db"),
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
			Evaluator:     det,
			WholeTurnShadow: &runtime.WholeTurnShadowConfig{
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
			},
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		defer svc.Close()
		defer close(releaseEval)

		observeWithTimeout(t, svc, makeShadowTestEvent(snapFor("d-stall-a"), "ev-dsa", 1), 2*time.Second)
		<-evalEntered
		observeWithTimeout(t, svc, makeShadowTestEvent(snapFor("d-stall-b"), "ev-dsb", 1), 2*time.Second)

		capN := runtime.DefaultWholeTurnShadowMaxTrackedGapSwarms
		for i := 0; i < capN; i++ {
			id := fmt.Sprintf("d-gap-%d", i)
			observeWithTimeout(t, svc, makeShadowTestEvent(snapFor(id), "ev-"+id, 1), 2*time.Second)
		}
		if st := svc.WholeTurnShadowStats(); st.TrackedGapSwarms != capN || st.GlobalGapUnknown {
			t.Fatalf("at exact default cap %d expected TrackedGapSwarms=%d without overflow, got %+v", capN, capN, st)
		}
		overflowID := fmt.Sprintf("d-gap-%d", capN)
		observeWithTimeout(t, svc, makeShadowTestEvent(snapFor(overflowID), "ev-"+overflowID, 1), 2*time.Second)
		if st := svc.WholeTurnShadowStats(); !st.GlobalGapUnknown || st.TrackedGapSwarms != 0 {
			t.Fatalf("on %dth distinct swarm expected GlobalGapUnknown=true and TrackedGapSwarms=0, got %+v", capN+1, st)
		}
	})
}

func TestWholeTurnShadowStatsCoherenceRace(t *testing.T) {
	ctx := context.Background()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	baseSnap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	baseSnap.ObservedAt = time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC)

	snapFor := func(swarmID string) contract.DecisionSnapshot {
		s := baseSnap.Clone()
		s.SwarmID = swarmID
		s.RootSwarmID = swarmID
		return s
	}

	t.Run("in_flight_admission_and_completion_coherence", func(t *testing.T) {
		h := newHarness(t)
		const writers = 4
		const turnsPerWriter = 10
		for w := 0; w < writers; w++ {
			h.seedFromSnapshot(snapFor(fmt.Sprintf("race-sw-%d", w)))
		}
		det := collective.NewDeterministicEvaluator(collective.Config{Clock: h.clock})
		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        filepath.Join(t.TempDir(), "tl-race.db"),
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
			Evaluator:     det,
			WholeTurnShadow: &runtime.WholeTurnShadowConfig{
				Enabled:   true,
				QueueSize: writers*turnsPerWriter + 8,
				BeforeEvaluate: func(context.Context) {
					goruntime.Gosched()
				},
			},
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		defer svc.Close()

		// Prime one completed turn so Promotable starts true before concurrent admissions.
		observeWithTimeout(t, svc, makeShadowTestEvent(snapFor("race-sw-0"), "ev-prime", 1), 5*time.Second)
		if err := svc.DrainWholeTurnShadow(ctx); err != nil {
			t.Fatalf("prime drain: %v", err)
		}
		if st := svc.WholeTurnShadowStats(); !st.Promotable || st.Submitted != 1 || st.Completed != 1 {
			t.Fatalf("expected Promotable=true after prime drain, got %+v", st)
		}

		stopPoll := make(chan struct{})
		var pollWG sync.WaitGroup
		var samples atomic.Int64
		var sawInFlight atomic.Bool
		for r := 0; r < 2; r++ {
			pollWG.Add(1)
			go func() {
				defer pollWG.Done()
				for {
					select {
					case <-stopPoll:
						return
					default:
						st := svc.WholeTurnShadowStats()
						if err := checkWholeTurnStatsCoherent(st, runtime.DefaultWholeTurnShadowMaxTrackedGapSwarms, true); err != nil {
							t.Error(err)
							return
						}
						if st.Submitted > st.Completed {
							sawInFlight.Store(true)
							if st.Promotable {
								t.Errorf("observed Promotable=true while Submitted=%d > Completed=%d: %+v", st.Submitted, st.Completed, st)
								return
							}
						}
						samples.Add(1)
					}
				}
			}()
		}

		var writerWG sync.WaitGroup
		for w := 0; w < writers; w++ {
			writerWG.Add(1)
			go func(w int) {
				defer writerWG.Done()
				id := fmt.Sprintf("race-sw-%d", w)
				for i := 0; i < turnsPerWriter; i++ {
					seq := uint64(i + 2)
					ev := makeShadowTestEvent(snapFor(id), fmt.Sprintf("ev-r-%d-%d", w, i), seq)
					if _, err := svc.ObserveTurnWithResult(ctx, ev); err != nil {
						t.Errorf("writer %d turn %d: %v", w, i, err)
						return
					}
				}
			}(w)
		}
		writerWG.Wait()
		if err := svc.DrainWholeTurnShadow(ctx); err != nil {
			t.Fatalf("final drain: %v", err)
		}
		close(stopPoll)
		pollWG.Wait()

		final := svc.WholeTurnShadowStats()
		assertWholeTurnStatsCoherent(t, final, runtime.DefaultWholeTurnShadowMaxTrackedGapSwarms, true)
		wantTotal := uint64(1 + writers*turnsPerWriter)
		if !final.Promotable || final.Submitted != wantTotal || final.Completed != wantTotal || final.Matched != wantTotal {
			t.Fatalf("expected clean drained Promotable=true (%d/%d), got %+v", wantTotal, wantTotal, final)
		}
		if samples.Load() == 0 || !sawInFlight.Load() {
			t.Logf("stats race samples=%d sawInFlight=%v", samples.Load(), sawInFlight.Load())
		}
	})

	t.Run("gap_and_overflow_race_monotonic_non_promotable", func(t *testing.T) {
		h := newHarness(t)
		const writers = 6
		const turnsPerWriter = 10
		const maxGap = 2
		for w := 0; w < writers; w++ {
			h.seedFromSnapshot(snapFor(fmt.Sprintf("gap-race-%d", w)))
		}
		det := collective.NewDeterministicEvaluator(collective.Config{Clock: h.clock})
		svc, err := runtime.OpenService(ctx, runtime.Config{
			DBPath:        filepath.Join(t.TempDir(), "tl-gap-race.db"),
			StateProvider: h,
			Actuator:      h,
			Clock:         h.clock,
			Evaluator:     det,
			WholeTurnShadow: &runtime.WholeTurnShadowConfig{
				Enabled:             true,
				QueueSize:           1,
				MaxTrackedGapSwarms: maxGap,
				OnResult:            func(runtime.WholeTurnShadowObservation) {},
			},
		})
		if err != nil {
			t.Fatalf("OpenService: %v", err)
		}
		defer svc.Close()

		stopPoll := make(chan struct{})
		var pollWG sync.WaitGroup
		for r := 0; r < 2; r++ {
			pollWG.Add(1)
			go func() {
				defer pollWG.Done()
				var sawGap bool
				for {
					select {
					case <-stopPoll:
						return
					default:
						st := svc.WholeTurnShadowStats()
						if err := checkWholeTurnStatsCoherent(st, maxGap, true); err != nil {
							t.Error(err)
							return
						}
						if st.ComparisonGaps > 0 || st.DroppedObservations > 0 || st.GlobalGapUnknown {
							sawGap = true
						}
						if sawGap && st.Promotable {
							t.Errorf("Promotable returned true after observing gap: %+v", st)
							return
						}
					}
				}
			}()
		}

		var writerWG sync.WaitGroup
		for w := 0; w < writers; w++ {
			writerWG.Add(1)
			go func(w int) {
				defer writerWG.Done()
				id := fmt.Sprintf("gap-race-%d", w)
				for i := 0; i < turnsPerWriter; i++ {
					ev := makeShadowTestEvent(snapFor(id), fmt.Sprintf("ev-gr-%d-%d", w, i), uint64(i+1))
					if _, err := svc.ObserveTurnWithResult(ctx, ev); err != nil {
						t.Errorf("writer %d turn %d: %v", w, i, err)
						return
					}
				}
			}(w)
		}
		writerWG.Wait()
		if err := svc.DrainWholeTurnShadow(ctx); err != nil {
			t.Fatalf("drain: %v", err)
		}
		close(stopPoll)
		pollWG.Wait()

		final := svc.WholeTurnShadowStats()
		assertWholeTurnStatsCoherent(t, final, maxGap, true)
		if final.DroppedQueueFull == 0 && final.DroppedObservations == 0 {
			t.Fatalf("expected queue pressure during burst with QueueSize=1, got %+v", final)
		}
		if final.Promotable {
			t.Fatalf("expected Promotable=false after burst gaps, got %+v", final)
		}
	})
}
