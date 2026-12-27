package runtime

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/shadow"
)

func TestWholeTurnShadowRunnerPostCloseAndTightCoherence(t *testing.T) {
	t.Run("post_close_enqueue_never_invokes_callback_or_blocks", func(t *testing.T) {
		var cbCalls atomic.Int32
		r, err := newWholeTurnShadowRunner(WholeTurnShadowConfig{
			Enabled:             true,
			QueueSize:           1,
			MaxTrackedGapSwarms: 2,
			OnResult: func(WholeTurnShadowObservation) {
				cbCalls.Add(1)
				select {} // Would hang forever if invoked after Close.
			},
		}, shadow.WholeTurnConfig{})
		if err != nil {
			t.Fatalf("newWholeTurnShadowRunner: %v", err)
		}
		r.Close()

		for i := 0; i < 4; i++ {
			done := make(chan struct{})
			go func(i int) {
				r.Enqueue(wholeTurnShadowJob{
					capture:   wholeTurnShadowCapture{swarmID: fmt.Sprintf("closed-%d", i)},
					supported: true,
				})
				close(done)
			}(i)
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatalf("post-Close Enqueue %d blocked", i)
			}
		}
		if cbCalls.Load() != 0 {
			t.Fatalf("OnResult must never be invoked for post-Close drops, got %d", cbCalls.Load())
		}
		st := r.Stats()
		if st.DroppedClosed != 4 || st.ComparisonGaps != 4 || st.DroppedObservations != 4 || !st.GlobalGapUnknown || st.TrackedGapSwarms != 0 || st.Promotable {
			t.Fatalf("unexpected post-Close stats: %+v", st)
		}
	})

	t.Run("tight_concurrent_enqueue_stats_and_close", func(t *testing.T) {
		const maxGap = 3
		r, err := newWholeTurnShadowRunner(WholeTurnShadowConfig{
			Enabled:             true,
			QueueSize:           2,
			MaxTrackedGapSwarms: maxGap,
			OnResult:            func(WholeTurnShadowObservation) {},
			BeforeEvaluate: func(ctx context.Context) {
				select {
				case <-time.After(time.Millisecond):
				case <-ctx.Done():
				}
			},
		}, shadow.WholeTurnConfig{})
		if err != nil {
			t.Fatalf("newWholeTurnShadowRunner: %v", err)
		}

		var stopPoll atomic.Bool
		var pollWG sync.WaitGroup
		for p := 0; p < 2; p++ {
			pollWG.Add(1)
			go func() {
				defer pollWG.Done()
				for !stopPoll.Load() {
					st := r.Stats()
					if st.Pending < 0 || st.PendingObservations < 0 || st.QueueDepth < 0 || st.QueueDepth > st.Pending {
						t.Errorf("incoherent pending/depth: %+v", st)
						return
					}
					if st.Submitted < st.Completed+uint64(st.Pending) || st.Submitted > st.Completed+uint64(st.Pending)+st.DroppedClosed {
						t.Errorf("incoherent submitted: %+v", st)
						return
					}
					if st.TrackedGapSwarms > maxGap || (st.GlobalGapUnknown && st.TrackedGapSwarms != 0) {
						t.Errorf("gap tracking overflow invariant violated: %+v", st)
						return
					}
					if st.Promotable && (st.Submitted != st.Completed || st.Pending != 0 || st.PendingObservations != 0 || st.ComparisonGaps != 0 || st.DroppedObservations != 0 || st.GlobalGapUnknown) {
						t.Errorf("Promotable=true on inconsistent snapshot: %+v", st)
						return
					}
				}
			}()
		}

		var wg sync.WaitGroup
		for w := 0; w < 6; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				for i := 0; i < 40; i++ {
					r.Enqueue(wholeTurnShadowJob{
						capture: wholeTurnShadowCapture{
							swarmID:   fmt.Sprintf("tight-%d", w),
							snap:      contract.DecisionSnapshot{SwarmID: fmt.Sprintf("tight-%d", w), SnapshotID: fmt.Sprintf("s-%d-%d", w, i)},
							supported: i%5 != 0, // mix skip_unsupported with enqueue/drop_queue_full
						},
						supported:        i%5 != 0,
						deliberatedPass2: i%7 == 0,
					})
				}
			}(w)
		}
		time.Sleep(5 * time.Millisecond)
		r.Close()
		wg.Wait()
		stopPoll.Store(true)
		pollWG.Wait()

		st := r.Stats()
		if st.Pending != 0 || st.PendingObservations != 0 || st.Promotable {
			t.Fatalf("expected fully drained non-promotable stats after Close, got %+v", st)
		}
		if st.Submitted < st.Completed || st.Submitted > st.Completed+st.DroppedClosed {
			t.Fatalf("expected Completed <= Submitted <= Completed + DroppedClosed after Close, got %+v", st)
		}
		if !st.GlobalGapUnknown || st.TrackedGapSwarms != 0 {
			t.Fatalf("expected sticky GlobalGapUnknown after 6 distinct gapped swarms with cap=%d, got %+v", maxGap, st)
		}
	})
}

type internalCountingArb struct {
	calls atomic.Int64
}

func (a *internalCountingArb) PlanWorkforce(snap contract.DecisionSnapshot, _ contract.ContentionPolicy) (contract.WorkforcePlan, error) {
	a.calls.Add(1)
	return contract.WorkforcePlan{
		TargetActive:           snap.Workforce.Active + 1,
		UnusedSlotsExplanation: "internal-arb-plan",
	}, nil
}

func (a *internalCountingArb) RankEligibleRequests(_ contract.PoolCapacitySnapshot, c []contract.AdmissionCandidate, _ contract.ContentionPolicy, _ time.Duration) []contract.AdmissionCandidate {
	return c
}

func TestWholeTurnShadowCoalescedHitZeroCallbacksAndUncachedGap(t *testing.T) {
	ctx := context.Background()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	snap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	snap.ObservedAt = time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC)

	idx := collective.NewFrontierIndex()
	_ = idx.SeedFromSnapshot(snap.Clone())
	arb := &internalCountingArb{}
	det := collective.NewDeterministicEvaluator(collective.Config{
		Clock:               contract.NewFakeClock(snap.ObservedAt, "boot-coal"),
		Index:               idx,
		WorkforceArbitrator: arb,
	})

	// Pass 1: miss -> invokes arbitrator once.
	evalCtx1 := idx.ReadEvalContext(snap.SwarmID)
	b1, tr1, err := det.EvaluateWithTrace(ctx, snap.Clone())
	if err != nil {
		t.Fatalf("pass 1: %v", err)
	}
	if arb.calls.Load() != 1 || tr1.CoalescedHit || !tr1.ArbitratorCalled {
		t.Fatalf("unexpected pass 1 trace: calls=%d tr=%+v", arb.calls.Load(), tr1)
	}

	// Pass 2: exact same snapshot -> coalesced hit -> 0 arbitrator calls.
	evalCtx2 := idx.ReadEvalContext(snap.SwarmID)
	b2, tr2, err := det.EvaluateWithTrace(ctx, snap.Clone())
	if err != nil {
		t.Fatalf("pass 2: %v", err)
	}
	if arb.calls.Load() != 1 || !tr2.CoalescedHit || tr2.ArbitratorCalled {
		t.Fatalf("expected coalesced hit with 0 extra arb calls: calls=%d tr=%+v", arb.calls.Load(), tr2)
	}

	svc := &Service{}
	makeCap := func(ec collective.EvalContextSnapshot) *wholeTurnShadowCapture {
		return &wholeTurnShadowCapture{
			swarmID:              snap.SwarmID,
			snap:                 snap.Clone(),
			capturedAt:           snap.ObservedAt,
			indexAttached:        true,
			evalCtx:              ec,
			hasEvalCtx:           true,
			withinScope:          true,
			policyVersion:        det.Settings().PolicyVersion,
			actorRole:            det.Settings().ActorRole,
			hadOptionalCallbacks: true,
			supported:            true,
		}
	}

	// Runner A receives pass 1 then pass 2 -> both match cleanly with 0 extra arb calls.
	rA, err := newWholeTurnShadowRunner(WholeTurnShadowConfig{Enabled: true, QueueSize: 4}, shadow.WholeTurnConfig{
		ActorRole:     det.Settings().ActorRole,
		PolicyVersion: det.Settings().PolicyVersion,
	})
	if err != nil {
		t.Fatalf("rA: %v", err)
	}
	defer rA.Close()
	rA.Enqueue(svc.buildWholeTurnShadowJob(makeCap(evalCtx1), b1, nil, &tr1))
	rA.Enqueue(svc.buildWholeTurnShadowJob(makeCap(evalCtx2), b2, nil, &tr2))
	if err := rA.Drain(ctx); err != nil {
		t.Fatalf("rA drain: %v", err)
	}
	if st := rA.Stats(); !st.Promotable || st.Matched != 2 || st.Diverged != 0 || arb.calls.Load() != 1 {
		t.Fatalf("expected rA 2/2 match with 0 extra arb calls, got st=%+v calls=%d", st, arb.calls.Load())
	}

	// Runner B misses pass 1 (simulating dropped turn 1) and receives coalesced pass 2
	// -> must record explicit SkippedUnsupported gap, NOT a false divergence or extra callback.
	rB, err := newWholeTurnShadowRunner(WholeTurnShadowConfig{Enabled: true, QueueSize: 4}, shadow.WholeTurnConfig{
		ActorRole:     det.Settings().ActorRole,
		PolicyVersion: det.Settings().PolicyVersion,
	})
	if err != nil {
		t.Fatalf("rB: %v", err)
	}
	defer rB.Close()
	rB.Enqueue(svc.buildWholeTurnShadowJob(makeCap(evalCtx2), b2, nil, &tr2))
	if err := rB.Drain(ctx); err != nil {
		t.Fatalf("rB drain: %v", err)
	}
	if st := rB.Stats(); st.SkippedUnsupported != 1 || st.ComparisonGaps != 1 || st.Diverged != 0 || st.Completed != 0 || st.Promotable || arb.calls.Load() != 1 {
		t.Fatalf("expected rB explicit SkippedUnsupported gap with 0 divergence/callbacks, got st=%+v calls=%d", st, arb.calls.Load())
	}
}
