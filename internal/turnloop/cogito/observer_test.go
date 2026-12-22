package cogito

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

type countingEvaluator struct {
	inner contract.CogitoEvaluator
	calls atomic.Int64
	hook  func(ctx context.Context, input contract.CogitoInput) error
}

func (c *countingEvaluator) EvaluateLocal(ctx context.Context, input contract.CogitoInput) (contract.CogitoObservation, error) {
	c.calls.Add(1)
	if c.hook != nil {
		if err := c.hook(ctx, input); err != nil {
			return contract.CogitoObservation{}, err
		}
	}
	return c.inner.EvaluateLocal(ctx, input)
}

type memoryCommitStore struct {
	mu      sync.Mutex
	records []CommittedObservation
	failFn  func(rec CommittedObservation) error
}

func (m *memoryCommitStore) Commit(ctx context.Context, rec CommittedObservation) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failFn != nil {
		if err := m.failFn(rec); err != nil {
			return err
		}
	}
	m.records = append(m.records, cloneCommittedObservation(rec))
	return nil
}

func (m *memoryCommitStore) Records() []CommittedObservation {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]CommittedObservation, len(m.records))
	for i, r := range m.records {
		out[i] = cloneCommittedObservation(r)
	}
	return out
}

func sampleTurnEvent(clk *contract.FakeClock, id string, seq uint64, phase contract.TurnPhase) contract.TurnEvent {
	ev := contract.TurnEvent{
		SchemaVersion:      contract.SchemaVersion,
		EventID:            id,
		Source:             contract.SourceDriver,
		Runtime:            contract.RuntimeCodex,
		SessionIncarnation: "inc-obs-1",
		SwarmID:            "swm-obs-1",
		RootSwarmID:        "swm-obs-root",
		MemberName:         "worker-a",
		MemberRole:         contract.RoleWorker,
		LogicalTurnID:      "turn-1",
		Phase:              phase,
		MonotonicSeq:       seq,
		TaskName:           "task_alpha",
		TaskGeneration:     1,
		ObservedAt:         clk.NowUTC(),
		BootElapsed:        clk.BootElapsed(),
	}
	if phase == contract.PhaseCheckpoint {
		ev.Progress = contract.ProgressDelta{VerifiedCheckpoints: 1}
		ev.EvidenceRefs = []contract.EvidenceRef{OpaqueRef("checkpoint", "cp-"+id)}
	}
	return ev
}

func TestObserverDuplicateSequentialAndConcurrent(t *testing.T) {
	ctx := context.Background()
	clk := testClock()
	eval := &countingEvaluator{inner: NewEvaluator(EvaluatorConfig{})}
	store := &memoryCommitStore{}
	var sinkCalls atomic.Int64

	obs := NewObserver(ObserverConfig{
		Clock:       clk,
		Evaluator:   eval,
		CommitStore: store,
		Sink: EventSinkFunc(func(ctx context.Context, rec CommittedObservation) error {
			sinkCalls.Add(1)
			return nil
		}),
	})

	ev := sampleTurnEvent(clk, "ev-dup-1", 1, contract.PhaseCheckpoint)

	// Sequential duplicate deliveries must commit and notify exactly once.
	for i := 0; i < 5; i++ {
		if err := obs.ObserveTurn(ctx, ev); err != nil {
			t.Fatalf("ObserveTurn sequential %d: %v", i, err)
		}
	}
	stats := obs.Stats()
	if stats.CommittedEvents != 1 || stats.DuplicatesSuppressed != 4 {
		t.Fatalf("unexpected sequential dedupe stats: %+v", stats)
	}
	if eval.calls.Load() != 1 || sinkCalls.Load() != 1 || len(store.Records()) != 1 {
		t.Fatalf("duplicate triggered extra work: eval=%d sink=%d store=%d",
			eval.calls.Load(), sinkCalls.Load(), len(store.Records()))
	}

	// Concurrent 32-goroutine race for the exact same (Source, EventID).
	ev2 := sampleTurnEvent(clk, "ev-dup-race-2", 2, contract.PhaseCheckpoint)
	const workers = 32
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs <- obs.ObserveTurn(ctx, ev2)
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent ObserveTurn error: %v", err)
		}
	}

	stats = obs.Stats()
	if stats.CommittedEvents != 2 {
		t.Fatalf("expected exactly 2 committed events, got %d", stats.CommittedEvents)
	}
	if stats.DuplicatesSuppressed != 4+(workers-1) {
		t.Fatalf("expected %d suppressed duplicates, got %d", 4+(workers-1), stats.DuplicatesSuppressed)
	}
	if sinkCalls.Load() != 2 || len(store.Records()) != 2 {
		t.Fatalf("concurrent duplicates leaked side effects: sink=%d store=%d", sinkCalls.Load(), len(store.Records()))
	}
	st, ok := obs.StreamState(ev.StreamKey())
	if !ok || st.CumulativeProgress.VerifiedCheckpoints != 2 {
		t.Fatalf("expected exactly 2 cumulative checkpoints, got ok=%v state=%+v", ok, st)
	}
}

func TestObserverSequenceGapsOutOfOrderAndCorrections(t *testing.T) {
	ctx := context.Background()
	clk := testClock()
	var notices []GapNotice
	obs := NewObserver(ObserverConfig{
		Clock: clk,
		OnGap: func(ctx context.Context, n GapNotice) {
			notices = append(notices, n)
		},
	})

	// Seq 1: normal.
	ev1 := sampleTurnEvent(clk, "ev-1", 1, contract.PhasePreTurn)
	if err := obs.ObserveTurn(ctx, ev1); err != nil {
		t.Fatalf("seq 1: %v", err)
	}
	// Jump straight to Seq 4 -> missing 2 and 3 (MissingCount = 2).
	ev4 := sampleTurnEvent(clk, "ev-4", 4, contract.PhaseCheckpoint)
	if err := obs.ObserveTurn(ctx, ev4); err != nil {
		t.Fatalf("seq 4: %v", err)
	}
	// Late out-of-order Seq 2 -> OutOfOrder=true, LastSeq stays 4.
	ev2 := sampleTurnEvent(clk, "ev-2", 2, contract.PhaseCheckpoint)
	if err := obs.ObserveTurn(ctx, ev2); err != nil {
		t.Fatalf("seq 2 out-of-order: %v", err)
	}
	// Explicit correction event citing ev-4 at Seq 5.
	ev5 := sampleTurnEvent(clk, "ev-5", 5, contract.PhaseCheckpoint)
	ev5.CorrectionOfEventID = "ev-4"
	if err := obs.ObserveTurn(ctx, ev5); err != nil {
		t.Fatalf("seq 5 correction: %v", err)
	}

	// Self-referential correction must fail validation cleanly.
	badCorr := sampleTurnEvent(clk, "ev-6", 6, contract.PhasePostTurn)
	badCorr.CorrectionOfEventID = "ev-6"
	if err := obs.ObserveTurn(ctx, badCorr); err == nil {
		t.Fatalf("expected self-referential CorrectionOfEventID to fail")
	}

	if obs.TotalMissingEvents() != 2 {
		t.Fatalf("TotalMissingEvents = %d, want 2", obs.TotalMissingEvents())
	}
	if len(notices) != 2 {
		t.Fatalf("expected 2 gap/out-of-order notices, got %d: %+v", len(notices), notices)
	}
	if !notices[0].GapDetected || notices[0].ExpectedSeq != 2 || notices[0].ObservedSeq != 4 || notices[0].MissingCount != 2 {
		t.Fatalf("unexpected gap notice[0]: %+v", notices[0])
	}
	if !notices[1].OutOfOrder || notices[1].ExpectedSeq != 5 || notices[1].ObservedSeq != 2 {
		t.Fatalf("unexpected out-of-order notice[1]: %+v", notices[1])
	}

	st, ok := obs.StreamState(ev1.StreamKey())
	if !ok {
		t.Fatalf("missing stream state")
	}
	if st.LastSeq != 5 || st.GapCount != 1 || st.MissingEvents != 2 || st.OutOfOrderCount != 1 {
		t.Fatalf("unexpected stream state: %+v", st)
	}
	if stats := obs.Stats(); stats.CorrectionsApplied != 1 {
		t.Fatalf("expected CorrectionsApplied=1, got %+v", stats)
	}
}

// TestVisibilityBoundaryInterruptBeforeAndAfterCommit verifies the core
// invariant on BOTH sides of the visibility point:
//   - Interruption strictly BEFORE commit leaves zero visible state; retry
//     succeeds cleanly with one committed record and zero gaps.
//   - Interruption strictly AFTER commit (both in-process ack loss and crash +
//     Recover) keeps state visible; retry deduplicates idempotently and leaves
//     one consistent result without double-counting.
func TestVisibilityBoundaryInterruptBeforeAndAfterCommit(t *testing.T) {
	t.Run("interrupt_before_visibility_context_eval_hook_and_store", func(t *testing.T) {
		clk := testClock()
		ev := sampleTurnEvent(clk, "ev-pre-vis-1", 1, contract.PhaseCheckpoint)

		// 1. Pre-cancelled context before entering ObserveTurn.
		{
			store := &memoryCommitStore{}
			var sinkCount int
			obs := NewObserver(ObserverConfig{
				Clock:       clk,
				CommitStore: store,
				Sink: EventSinkFunc(func(ctx context.Context, rec CommittedObservation) error {
					sinkCount++
					return nil
				}),
			})
			cctx, cancel := context.WithCancel(context.Background())
			cancel()
			err := obs.ObserveTurn(cctx, ev)
			if !errors.Is(err, ErrInterruptedPreCommit) {
				t.Fatalf("expected ErrInterruptedPreCommit, got %v", err)
			}
			if len(obs.History()) != 0 || obs.TotalMissingEvents() != 0 || sinkCount != 0 || len(store.Records()) != 0 {
				t.Fatalf("pre-cancel mutated visible state")
			}
			// Recovery retry commits cleanly once.
			if err := obs.ObserveTurn(context.Background(), ev); err != nil {
				t.Fatalf("recovery retry failed: %v", err)
			}
			if len(obs.History()) != 1 || sinkCount != 1 || len(store.Records()) != 1 || obs.Stats().DuplicatesSuppressed != 0 {
				t.Fatalf("unexpected state after pre-cancel recovery: stats=%+v hist=%d sink=%d", obs.Stats(), len(obs.History()), sinkCount)
			}
		}

		// 2. Interruption during CogitoEvaluator.EvaluateLocal (before commit).
		{
			failOnce := true
			eval := &countingEvaluator{
				inner: NewEvaluator(EvaluatorConfig{}),
				hook: func(ctx context.Context, input contract.CogitoInput) error {
					if failOnce {
						failOnce = false
						return context.Canceled
					}
					return nil
				},
			}
			obs := NewObserver(ObserverConfig{Clock: clk, Evaluator: eval})
			err := obs.ObserveTurn(context.Background(), ev)
			if !errors.Is(err, ErrInterruptedPreCommit) {
				t.Fatalf("expected ErrInterruptedPreCommit during eval, got %v", err)
			}
			if _, ok := obs.StreamState(ev.StreamKey()); ok || len(obs.History()) != 0 {
				t.Fatalf("eval abort mutated visible state")
			}
			if err := obs.ObserveTurn(context.Background(), ev); err != nil {
				t.Fatalf("recovery after eval abort failed: %v", err)
			}
			st, ok := obs.StreamState(ev.StreamKey())
			if !ok || st.LastSeq != 1 || st.CumulativeProgress.VerifiedCheckpoints != 1 || obs.Stats().DuplicatesSuppressed != 0 {
				t.Fatalf("inconsistent state after eval recovery: ok=%v st=%+v stats=%+v", ok, st, obs.Stats())
			}
		}

		// 3. Interruption at BeforeVisibleHook and inside CommitStore.Commit
		// right before visibility.
		{
			hookFail := true
			storeFail := true
			store := &memoryCommitStore{
				failFn: func(rec CommittedObservation) error {
					if storeFail {
						storeFail = false
						return errors.New("injected disk flush abort pre-commit")
					}
					return nil
				},
			}
			var sinkCount int
			obs := NewObserver(ObserverConfig{
				Clock:       clk,
				CommitStore: store,
				BeforeVisibleHook: func(ctx context.Context, e contract.TurnEvent) error {
					if hookFail {
						hookFail = false
						return errors.New("injected pre-visible hook interrupt")
					}
					return nil
				},
				Sink: EventSinkFunc(func(ctx context.Context, rec CommittedObservation) error {
					sinkCount++
					return nil
				}),
			})

			// First attempt: aborted at BeforeVisibleHook.
			if err := obs.ObserveTurn(context.Background(), ev); !errors.Is(err, ErrInterruptedPreCommit) {
				t.Fatalf("expected ErrInterruptedPreCommit at hook, got %v", err)
			}
			// Second attempt: aborted at CommitStore before durable commit.
			if err := obs.ObserveTurn(context.Background(), ev); !errors.Is(err, ErrInterruptedPreCommit) {
				t.Fatalf("expected ErrInterruptedPreCommit at CommitStore, got %v", err)
			}
			// Confirm STILL zero visible state and zero sequence mutations.
			if len(obs.History()) != 0 || sinkCount != 0 || len(store.Records()) != 0 || obs.TotalMissingEvents() != 0 {
				t.Fatalf("pre-commit store failure leaked visible state")
			}
			// Third attempt: recovery succeeds and leaves one consistent commit.
			if err := obs.ObserveTurn(context.Background(), ev); err != nil {
				t.Fatalf("recovery after pre-commit aborts failed: %v", err)
			}
			st, ok := obs.StreamState(ev.StreamKey())
			if !ok || st.LastSeq != 1 || st.CommittedCount != 1 || st.CumulativeProgress.VerifiedCheckpoints != 1 {
				t.Fatalf("inconsistent recovered stream state: %+v", st)
			}
			if sinkCount != 1 || len(store.Records()) != 1 || obs.Stats().PreCommitAborts != 2 || obs.Stats().DuplicatesSuppressed != 0 {
				t.Fatalf("unexpected recovery counters: sink=%d store=%d stats=%+v", sinkCount, len(store.Records()), obs.Stats())
			}
		}
	})

	t.Run("interrupt_after_visibility_in_process_and_crash_recover", func(t *testing.T) {
		clk := testClock()
		ev1 := sampleTurnEvent(clk, "ev-post-vis-1", 1, contract.PhaseCheckpoint)
		store := &memoryCommitStore{}
		postFail := true
		var sinkCount int

		obs := NewObserver(ObserverConfig{
			Clock:       clk,
			CommitStore: store,
			AfterVisibleHook: func(ctx context.Context, rec CommittedObservation) error {
				if postFail {
					postFail = false
					return context.Canceled
				}
				return nil
			},
			Sink: EventSinkFunc(func(ctx context.Context, rec CommittedObservation) error {
				sinkCount++
				return nil
			}),
		})

		// First attempt commits to visibility, then caller/ack is interrupted before Sink.
		err := obs.ObserveTurn(context.Background(), ev1)
		if !errors.Is(err, ErrInterruptedPostCommit) {
			t.Fatalf("expected ErrInterruptedPostCommit, got %v", err)
		}
		// State IS already visible and persisted, while pre-sink AfterVisibleHook abort prevented Sink execution.
		if _, ok := obs.Committed(ev1.Source, ev1.EventID); !ok || len(store.Records()) != 1 || sinkCount != 0 {
			t.Fatalf("post-commit interruption mismatch: store=%d sink=%d", len(store.Records()), sinkCount)
		}
		// Retry of exact same event deduplicates idempotently without re-committing, double-counting, or firing duplicate side effects.
		if err := obs.ObserveTurn(context.Background(), ev1); err != nil {
			t.Fatalf("post-commit recovery retry failed: %v", err)
		}
		st, _ := obs.StreamState(ev1.StreamKey())
		if st.CommittedCount != 1 || st.CumulativeProgress.VerifiedCheckpoints != 1 || len(store.Records()) != 1 || sinkCount != 0 || len(obs.History()) != 1 {
			t.Fatalf("post-commit retry double-counted state: st=%+v store=%d sink=%d hist=%d", st, len(store.Records()), sinkCount, len(obs.History()))
		}
		if stats := obs.Stats(); stats.PostCommitInterrupts != 1 || stats.DuplicatesSuppressed != 1 {
			t.Fatalf("unexpected post-commit stats: %+v", stats)
		}

		// Simulated process crash + cold restart recovery from durable CommitStore:
		// replaying committed records and then receiving a transport retry of ev1
		// plus next event ev2 yields ONE exact consistent result.
		recovered := NewObserver(ObserverConfig{Clock: clk, CommitStore: store})
		if err := recovered.Recover(store.Records()); err != nil {
			t.Fatalf("Recover failed: %v", err)
		}
		// Transport retries ev1 after crash recovery -> idempotent dedupe!
		if err := recovered.ObserveTurn(context.Background(), ev1); err != nil {
			t.Fatalf("post-crash retry of ev1 failed: %v", err)
		}
		// Next turn ev2 arrives -> sequential seq=2, zero gaps!
		ev2 := sampleTurnEvent(clk, "ev-post-vis-2", 2, contract.PhasePostTurn)
		ev2.Progress = contract.ProgressDelta{AcceptedOutputs: 1}
		ev2.EvidenceRefs = []contract.EvidenceRef{OpaqueRef("artifact", "out-2")}
		if err := recovered.ObserveTurn(context.Background(), ev2); err != nil {
			t.Fatalf("post-crash ev2 failed: %v", err)
		}

		rst, ok := recovered.StreamState(ev1.StreamKey())
		if !ok || rst.LastSeq != 2 || rst.CommittedCount != 2 || rst.GapCount != 0 ||
			rst.CumulativeProgress.VerifiedCheckpoints != 1 || rst.CumulativeProgress.AcceptedOutputs != 1 {
			t.Fatalf("post-crash recovered state inconsistent: ok=%v st=%+v", ok, rst)
		}
		if len(store.Records()) != 2 {
			t.Fatalf("expected exactly 2 durable records across crash/recovery, got %d", len(store.Records()))
		}
	})

	t.Run("ambiguous_store_write_ack_loss_idempotent_retry", func(t *testing.T) {
		clk := testClock()
		ev := sampleTurnEvent(clk, "ev-ambig-1", 1, contract.PhaseCheckpoint)

		// Idempotent durable store that writes the record on attempt 1 but
		// returns a timeout error (simulating lost write ack). On retry, the
		// store recognizes the committed (Source, EventID) and returns nil.
		persisted := map[contract.TurnDedupeKey]CommittedObservation{}
		firstCall := true
		ambigStore := CommitStoreFunc(func(ctx context.Context, rec CommittedObservation) error {
			dk := rec.Event.DedupeKey()
			if _, exists := persisted[dk]; !exists {
				persisted[dk] = cloneCommittedObservation(rec)
			}
			if firstCall {
				firstCall = false
				return context.DeadlineExceeded
			}
			return nil
		})

		var sinkCount int
		obs := NewObserver(ObserverConfig{
			Clock:       clk,
			CommitStore: ambigStore,
			Sink: EventSinkFunc(func(ctx context.Context, rec CommittedObservation) error {
				sinkCount++
				return nil
			}),
		})

		if err := obs.ObserveTurn(context.Background(), ev); !errors.Is(err, ErrInterruptedPreCommit) {
			t.Fatalf("expected ErrInterruptedPreCommit on ambiguous write ack loss, got %v", err)
		}
		if err := obs.ObserveTurn(context.Background(), ev); err != nil {
			t.Fatalf("idempotent retry after ambiguous write failed: %v", err)
		}
		if len(persisted) != 1 || len(obs.History()) != 1 || sinkCount != 1 || obs.TotalMissingEvents() != 0 {
			t.Fatalf("ambiguous commit retry left inconsistent state: persisted=%d hist=%d sink=%d missing=%d",
				len(persisted), len(obs.History()), sinkCount, obs.TotalMissingEvents())
		}
	})
}

func TestObserverDistinctSourcesErrorEscalationAndProfileResolver(t *testing.T) {
	ctx := context.Background()
	clk := testClock()

	smallProf := contract.ResourceProfile{
		ProfileID:       "small-2c-2g",
		ProfileRevision: 1,
		WorkClass:       contract.WorkClassTest,
		Vector:          contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 2048},
		MaxRuntime:      5 * time.Minute,
	}
	largeProf := contract.ResourceProfile{
		ProfileID:       "large-8c-8g",
		ProfileRevision: 1,
		WorkClass:       contract.WorkClassTest,
		Vector:          contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 8192},
		MaxRuntime:      5 * time.Minute,
	}

	eval := NewEvaluator(EvaluatorConfig{
		Profiles: map[string]contract.ResourceProfile{
			smallProf.ProfileID: smallProf,
			largeProf.ProfileID: largeProf,
		},
	})
	obs := NewObserver(ObserverConfig{
		Clock:     clk,
		Evaluator: eval,
		ProfileResolver: func(stream contract.TurnStreamKey) StreamProfileContext {
			return StreamProfileContext{
				ActiveProfileID:   largeProf.ProfileID,
				ActiveVector:      largeProf.Vector,
				AvailableProfiles: []string{largeProf.ProfileID, smallProf.ProfileID},
				ObservedPeakUsage: &contract.ObservedResourceUsage{
					Known:         true,
					PeakCPUMilli:  1000,
					PeakMemoryMiB: 1024,
				},
			}
		},
	})

	// 1. Same EventID across DIFFERENT EventSources must NOT collapse.
	evDriver := sampleTurnEvent(clk, "shared-id-1", 1, contract.PhaseFailed)
	evDriver.Source = contract.SourceDriver
	evHook := sampleTurnEvent(clk, "shared-id-1", 2, contract.PhaseFailed)
	evHook.Source = contract.SourceHook
	if err := obs.ObserveTurn(ctx, evDriver); err != nil {
		t.Fatalf("driver failed event: %v", err)
	}
	if err := obs.ObserveTurn(ctx, evHook); err != nil {
		t.Fatalf("hook failed event: %v", err)
	}
	if obs.Stats().CommittedEvents != 2 || obs.Stats().DuplicatesSuppressed != 0 {
		t.Fatalf("distinct sources with same EventID should not collapse: %+v", obs.Stats())
	}

	// 2. Third failure -> RecentErrorCount reaches 3 on 4th failure, escalating
	// from BlockerEvidence to BlockerStrategy, while ProfileResolver suggests small profile.
	evFail3 := sampleTurnEvent(clk, "fail-3", 3, contract.PhaseFailed)
	evFail4 := sampleTurnEvent(clk, "fail-4", 4, contract.PhaseFailed)
	if err := obs.ObserveTurn(ctx, evFail3); err != nil {
		t.Fatalf("fail 3: %v", err)
	}
	if err := obs.ObserveTurn(ctx, evFail4); err != nil {
		t.Fatalf("fail 4: %v", err)
	}
	rec4, _ := obs.Committed(evFail4.Source, evFail4.EventID)
	if rec4.Event.Cogito.Blocker != contract.BlockerStrategy || rec4.Event.Cogito.BlockerReason != contract.ReasonFallbackDeterministic {
		t.Fatalf("expected strategy escalation on 4th consecutive failure, got %+v", rec4.Event.Cogito)
	}
	if !rec4.Event.Cogito.SmallerProfileFeasible || rec4.Event.Cogito.SuggestedProfileID != smallProf.ProfileID {
		t.Fatalf("expected ProfileResolver smaller profile suggestion, got %+v", rec4.Event.Cogito)
	}

	// 3. Verified checkpoint resets RecentErrorCount to 0.
	evRecover := sampleTurnEvent(clk, "recover-5", 5, contract.PhaseCheckpoint)
	if err := obs.ObserveTurn(ctx, evRecover); err != nil {
		t.Fatalf("recover 5: %v", err)
	}
	st, _ := obs.StreamState(evDriver.StreamKey())
	if st.RecentErrorCount != 0 {
		t.Fatalf("verified checkpoint must reset RecentErrorCount to 0, got %d", st.RecentErrorCount)
	}
}

// TestObserverConcurrentSameStreamFreshCheckpointSnapshot proves the optimistic
// per-stream version CAS prevents stale pre-lock reads of LastCheckpointRef
// across concurrent calls on the same stream.
func TestObserverConcurrentSameStreamFreshCheckpointSnapshot(t *testing.T) {
	ctx := context.Background()
	clk := testClock()

	ev1 := sampleTurnEvent(clk, "ev-cas-1", 1, contract.PhaseCheckpoint)
	cpRef := ev1.EvidenceRefs[0]

	// ev2 carries the exact same checkpoint ref as ev1 and no verified progress
	// counters; when evaluated against ev1's committed LastCheckpointRef it MUST
	// report ChangedSinceCheckpoint=false (whereas a stale pre-lock read of ""
	// would falsely report ChangedSinceCheckpoint=true!).
	ev2 := sampleTurnEvent(clk, "ev-cas-2", 2, contract.PhasePostTurn)
	ev2.EvidenceRefs = []contract.EvidenceRef{cpRef}

	ev2EnteredEval := make(chan struct{})
	releaseEv2 := make(chan struct{})
	var ev2EvalCount atomic.Int32
	var ev2SeenLastCP string
	var mu sync.Mutex

	eval := &countingEvaluator{
		inner: NewEvaluator(EvaluatorConfig{}),
		hook: func(ctx context.Context, input contract.CogitoInput) error {
			if input.Event.EventID == ev2.EventID {
				n := ev2EvalCount.Add(1)
				mu.Lock()
				ev2SeenLastCP = input.LastCheckpointRef
				mu.Unlock()
				if n == 1 {
					close(ev2EnteredEval)
					<-releaseEv2
				}
			}
			return nil
		},
	}

	obs := NewObserver(ObserverConfig{Clock: clk, Evaluator: eval})

	ev2Done := make(chan error, 1)
	go func() {
		ev2Done <- obs.ObserveTurn(ctx, ev2)
	}()

	// Wait until ev2 is paused mid-evaluation with stale LastCheckpointRef == "".
	<-ev2EnteredEval

	// Commit ev1 on the exact same stream, advancing stream.version and setting
	// stream.lastCheckpointRef = cpRef.RefID.
	if err := obs.ObserveTurn(ctx, ev1); err != nil {
		t.Fatalf("ev1 commit failed: %v", err)
	}

	// Unblock ev2; the visibility-point version check must detect the stale
	// snapshot and re-evaluate ev2 against ev1's committed checkpoint ref!
	close(releaseEv2)
	if err := <-ev2Done; err != nil {
		t.Fatalf("ev2 commit failed: %v", err)
	}

	if ev2EvalCount.Load() != 2 {
		t.Fatalf("expected ev2 to re-evaluate once after concurrent stream advance, eval count=%d", ev2EvalCount.Load())
	}
	mu.Lock()
	gotLastCP := ev2SeenLastCP
	mu.Unlock()
	if gotLastCP != cpRef.RefID {
		t.Fatalf("ev2 final evaluation saw LastCheckpointRef=%q, want %q", gotLastCP, cpRef.RefID)
	}
	rec2, ok := obs.Committed(ev2.Source, ev2.EventID)
	if !ok {
		t.Fatalf("ev2 not committed")
	}
	if rec2.Event.Cogito.ChangedSinceCheckpoint {
		t.Fatalf("ev2 committed stale ChangedSinceCheckpoint=true despite matching committed checkpoint %q", cpRef.RefID)
	}
}

func TestMidTurnInterruptBeforeVsAfterVerifiedCheckpoint(t *testing.T) {
	ctx := context.Background()

	for _, rt := range SupportedRuntimes() {
		t.Run(string(rt), func(t *testing.T) {
			clk := testClock()
			obs := NewObserver(ObserverConfig{Clock: clk})
			role := contract.RoleWorker
			if rt == contract.RuntimeExec {
				role = contract.RoleExec
			}
			adapter, err := NewRuntimeAdapter(StreamIdentity{
				Runtime:            rt,
				Mode:               ModeDriver,
				SessionIncarnation: "inc-mid-" + string(rt),
				SwarmID:            "swm-mid-1",
				RootSwarmID:        "swm-mid-root",
				MemberName:         "worker-mid",
				MemberRole:         role,
				TaskName:           "task_mid",
				TaskGeneration:     1,
			}, clk)
			if err != nil {
				t.Fatalf("NewRuntimeAdapter: %v", err)
			}

			emitStep := func(step string, meta RawMetadata) CommittedObservation {
				var raw any
				switch rt {
				case contract.RuntimeAntigravity:
					m := map[string]string{"pre": "send_cascade_message", "cp": "trajectory_checkpoint", "int": "trajectory_cancelled"}
					raw = AntigravityRawEvent{Kind: m[step], VerifiedCheckpoint: step == "cp", RawMetadata: meta}
				case contract.RuntimeClaude:
					m := map[string]string{"pre": "turn_start", "cp": "checkpoint", "int": "canceled"}
					raw = ClaudeRawEvent{Type: m[step], VerifiedCheckpoint: step == "cp", RawMetadata: meta}
				case contract.RuntimeCodex:
					switch step {
					case "pre":
						raw = CodexRawEvent{Method: "turn/started", RawMetadata: meta}
					case "cp":
						raw = CodexRawEvent{Method: "item/completed", VerifiedCheckpoint: true, RawMetadata: meta}
					case "int":
						raw = CodexRawEvent{Method: "turn/completed", TurnStatus: "interrupted", RawMetadata: meta}
					}
				case contract.RuntimeCursor:
					m := map[string]string{"pre": "turn_start", "cp": "checkpoint", "int": "canceled"}
					raw = CursorRawEvent{Type: m[step], VerifiedCheckpoint: step == "cp", RawMetadata: meta}
				case contract.RuntimeOpenCode:
					m := map[string]string{"pre": "turn_start", "cp": "checkpoint", "int": "canceled"}
					raw = OpenCodeRawEvent{Type: m[step], VerifiedCheckpoint: step == "cp", RawMetadata: meta}
				case contract.RuntimeVertexMaaS:
					m := map[string]string{"pre": "turn_start", "cp": "checkpoint", "int": "canceled"}
					raw = VertexMaaSRawEvent{Type: m[step], VerifiedCheckpoint: step == "cp", RawMetadata: meta}
				case contract.RuntimeExec:
					m := map[string]string{"pre": "wake", "cp": "checkpoint", "int": "canceled"}
					raw = ExecRawEvent{Type: m[step], ZeroLLMTokens: true, RawMetadata: meta}
				}
				clk.Advance(time.Second)
				res, err := adapter.AdaptAndObserve(ctx, obs, raw)
				if err != nil || !res.Emitted {
					t.Fatalf("rt=%s step=%s failed: res=%+v err=%v", rt, step, res, err)
				}
				rec, ok := obs.Committed(res.Event.Source, res.Event.EventID)
				if !ok {
					t.Fatalf("rt=%s step=%s not committed", rt, step)
				}
				return rec
			}

			// Side 1: Interrupted BEFORE any verified checkpoint in turn-1.
			emitStep("pre", RawMetadata{NativeEventID: "pre-1", LogicalTurnID: "turn-1"})
			preInt := emitStep("int", RawMetadata{NativeEventID: "int-1", LogicalTurnID: "turn-1"})
			if preInt.LastCheckpointRef != "" {
				t.Fatalf("pre-checkpoint interrupt should not create checkpoint ref, got %q", preInt.LastCheckpointRef)
			}
			if preInt.Event.Cogito.SafeHandoffPoint || preInt.Event.Cogito.SafeYieldPoint {
				t.Fatalf("pre-checkpoint interrupt must not mark safe handoff/yield: %+v", preInt.Event.Cogito)
			}
			if preInt.Event.Cogito.Blocker != contract.BlockerCompute || preInt.Event.Cogito.BlockerReason != contract.ReasonWaitingCleanup {
				t.Fatalf("pre-checkpoint interrupt blocker mismatch: %+v", preInt.Event.Cogito)
			}

			// Side 2: Interrupted AFTER a verified checkpoint in turn-2.
			emitStep("pre", RawMetadata{NativeEventID: "pre-2", LogicalTurnID: "turn-2"})
			cpRec := emitStep("cp", RawMetadata{
				NativeEventID:     "cp-2",
				LogicalTurnID:     "turn-2",
				Progress:          contract.ProgressDelta{VerifiedCheckpoints: 1},
				CheckpointPayload: "verified-state-turn-2",
			})
			postInt := emitStep("int", RawMetadata{NativeEventID: "int-2", LogicalTurnID: "turn-2"})
			if postInt.LastCheckpointRef == "" || postInt.LastCheckpointRef != cpRec.LastCheckpointRef {
				t.Fatalf("post-checkpoint interrupt must preserve committed checkpoint %q, got %q", cpRec.LastCheckpointRef, postInt.LastCheckpointRef)
			}
			if postInt.CumulativeVerifiedProgress.VerifiedCheckpoints != 1 {
				t.Fatalf("post-checkpoint interrupt double-counted checkpoint: got %d, want 1", postInt.CumulativeVerifiedProgress.VerifiedCheckpoints)
			}
			if !postInt.Event.Cogito.SafeHandoffPoint || !postInt.Event.Cogito.SafeYieldPoint || postInt.Event.Cogito.Blocker != contract.BlockerNone {
				t.Fatalf("post-checkpoint interrupt should remain cleanly handoff/yield safe: %+v", postInt.Event.Cogito)
			}
		})
	}

	// Exec ErrOutcomeUnknown must fail closed even if a prior checkpoint existed.
	t.Run("exec_outcome_unknown_fail_closed", func(t *testing.T) {
		clk := testClock()
		obs := NewObserver(ObserverConfig{Clock: clk})
		execAdapter := NewExecAdapter(StreamIdentity{
			SessionIncarnation: "inc-exec-unk",
			SwarmID:            "swm-exec-1",
			RootSwarmID:        "swm-exec-root",
			MemberName:         "exec-worker-1",
			MemberRole:         contract.RoleExec,
			TaskName:           "task_exec",
			TaskGeneration:     1,
		}, clk)
		_, _ = execAdapter.AdaptAndObserve(ctx, obs, ExecRawEvent{Type: "wake", ZeroLLMTokens: true, RawMetadata: RawMetadata{LogicalTurnID: "turn-1"}})
		_, _ = execAdapter.AdaptAndObserve(ctx, obs, ExecRawEvent{
			Type:          "checkpoint",
			ZeroLLMTokens: true,
			RawMetadata: RawMetadata{
				LogicalTurnID:     "turn-1",
				Progress:          contract.ProgressDelta{VerifiedCheckpoints: 1},
				CheckpointPayload: "exec-cp-1",
			},
		})
		res, err := execAdapter.AdaptAndObserve(ctx, obs, ExecRawEvent{
			Type:          "outcome_unknown",
			ZeroLLMTokens: true,
			RawMetadata:   RawMetadata{LogicalTurnID: "turn-1"},
		})
		if err != nil || !res.Emitted {
			t.Fatalf("outcome_unknown failed: res=%+v err=%v", res, err)
		}
		rec, _ := obs.Committed(res.Event.Source, res.Event.EventID)
		c := rec.Event.Cogito
		if c.Blocker != contract.BlockerEvidence || c.BlockerReason != contract.ReasonUnknownResult ||
			c.SafeHandoffPoint || c.SafeYieldPoint || c.MissingFactRef != "exec_outcome_unknown" {
			t.Fatalf("exec outcome_unknown did not fail closed: %+v", c)
		}
	})
}

func TestNonRecursiveEventsAndReentrancy(t *testing.T) {
	ctx := context.Background()
	clk := testClock()

	// 1. Burst of token deltas, heartbeats, pings, telemetry, receipts, and
	// decision echoes across all 6 adapters must emit 0 turns and keep LastSeq=0.
	obs := NewObserver(ObserverConfig{Clock: clk})
	noiseByRuntime := map[contract.RuntimeKind][]any{
		contract.RuntimeAntigravity: {
			AntigravityRawEvent{Kind: "token_delta"},
			AntigravityRawEvent{Kind: "heartbeat"},
			AntigravityRawEvent{Kind: "telemetry"},
			AntigravityRawEvent{Kind: "receipt"},
			AntigravityRawEvent{Kind: "decision_echo"},
			AntigravityRawEvent{Kind: "hook_post_tool_use"}, // non-checkpoint tool noise
		},
		contract.RuntimeClaude: {
			ClaudeRawEvent{Type: "thinking", IsDelta: true},
			ClaudeRawEvent{Type: "assistant", IsDelta: true},
			ClaudeRawEvent{Type: "tool_call"},
			ClaudeRawEvent{Type: "tool_result"}, // no verified checkpoint
			ClaudeRawEvent{Type: "heartbeat"},
			ClaudeRawEvent{Type: "decision_echo"},
		},
		contract.RuntimeCodex: {
			CodexRawEvent{Method: "item/agentMessage/delta"},
			CodexRawEvent{Method: "item/plan/delta"},
			CodexRawEvent{Method: "item/commandExecution/outputDelta"},
			CodexRawEvent{Method: "thread/tokenUsage/updated"},
			CodexRawEvent{Method: "thread/status/changed"},
			CodexRawEvent{Method: "item/started"},
			CodexRawEvent{Method: "item/completed"}, // no verified checkpoint
			CodexRawEvent{Method: "decision_echo"},
		},
		contract.RuntimeCursor: {
			CursorRawEvent{Type: "thinking", IsDelta: true},
			CursorRawEvent{Type: "assistant", IsDelta: true},
			CursorRawEvent{Type: "tool_call"},
			CursorRawEvent{Type: "heartbeat"},
			CursorRawEvent{Type: "receipt"},
			CursorRawEvent{Type: "decision_echo"},
		},
		contract.RuntimeOpenCode: {
			OpenCodeRawEvent{Type: "thinking", IsDelta: true},
			OpenCodeRawEvent{Type: "assistant", IsDelta: true},
			OpenCodeRawEvent{Type: "tool_call"},
			OpenCodeRawEvent{Type: "telemetry"},
			OpenCodeRawEvent{Type: "decision_echo"},
		},
		contract.RuntimeExec: {
			ExecRawEvent{Type: "ping", ZeroLLMTokens: true},
			ExecRawEvent{Type: "heartbeat", ZeroLLMTokens: true},
			ExecRawEvent{Type: "telemetry", ZeroLLMTokens: true},
			ExecRawEvent{Type: "receipt", ZeroLLMTokens: true},
			ExecRawEvent{Type: "decision_echo", ZeroLLMTokens: true},
		},
	}

	for rt, frames := range noiseByRuntime {
		adapter, err := NewRuntimeAdapter(StreamIdentity{
			Runtime:            rt,
			SessionIncarnation: "inc-noise-" + string(rt),
			SwarmID:            "swm-noise",
			RootSwarmID:        "swm-noise-root",
			MemberName:         "worker-noise",
			MemberRole:         contract.RoleWorker,
		}, clk)
		if err != nil {
			t.Fatalf("NewRuntimeAdapter(%s): %v", rt, err)
		}
		for _, frame := range frames {
			res, err := adapter.AdaptAndObserve(ctx, obs, frame)
			if err != nil {
				t.Fatalf("rt=%s noise frame returned error: %v", rt, err)
			}
			if res.Emitted || !res.Ignored || res.IgnoreReason == IgnoreNone {
				t.Fatalf("rt=%s noise frame was not suppressed: %+v", rt, res)
			}
		}
		if adapter.LastSeq() != 0 {
			t.Fatalf("rt=%s noise frame incremented sequence to %d", rt, adapter.LastSeq())
		}
	}
	if obs.Stats().CommittedEvents != 0 {
		t.Fatalf("noise burst committed %d events, want 0", obs.Stats().CommittedEvents)
	}

	// 2. Direct forged synthetic echo events rejected fail-closed with ErrRecursiveEvent.
	forgedKinds := []string{"decision_echo", "telemetry_echo", "heartbeat_echo", "receipt_echo"}
	for idx, kind := range forgedKinds {
		ev := sampleTurnEvent(clk, "forged-"+kind, uint64(idx+1), contract.PhasePostTurn)
		ev.EvidenceRefs = []contract.EvidenceRef{{Kind: kind, RefID: "echo_1"}}
		if err := obs.ObserveTurn(ctx, ev); !errors.Is(err, ErrRecursiveEvent) {
			t.Fatalf("expected ErrRecursiveEvent for forged %q, got %v", kind, err)
		}
	}
	if stats := obs.Stats(); stats.CommittedEvents != 0 || stats.SyntheticSuppressed != uint64(len(forgedKinds)) {
		t.Fatalf("unexpected synthetic suppression stats: %+v", stats)
	}

	// 3. Synchronous re-entry from EventSink and OnGap must fail with
	// ErrRecursiveEvent without deadlocking or mutating state.
	var reentrantSinkErr error
	var reentrantGapErr error
	var obsRef *Observer
	obsRef = NewObserver(ObserverConfig{
		Clock: clk,
		OnGap: func(gCtx context.Context, notice GapNotice) {
			reentrantGapErr = obsRef.ObserveTurn(gCtx, sampleTurnEvent(clk, "reenter-gap", 99, contract.PhasePostTurn))
		},
		Sink: EventSinkFunc(func(sCtx context.Context, rec CommittedObservation) error {
			reentrantSinkErr = obsRef.ObserveTurn(sCtx, sampleTurnEvent(clk, "reenter-sink", 100, contract.PhasePostTurn))
			return nil
		}),
	})

	// Jump to seq 3 to trigger BOTH OnGap and Sink in one delivery.
	if err := obsRef.ObserveTurn(ctx, sampleTurnEvent(clk, "ev-trigger-reenter", 3, contract.PhasePostTurn)); err != nil {
		t.Fatalf("outer ObserveTurn failed: %v", err)
	}
	if !errors.Is(reentrantGapErr, ErrRecursiveEvent) {
		t.Fatalf("expected ErrRecursiveEvent on OnGap re-entry, got %v", reentrantGapErr)
	}
	if !errors.Is(reentrantSinkErr, ErrRecursiveEvent) {
		t.Fatalf("expected ErrRecursiveEvent on Sink re-entry, got %v", reentrantSinkErr)
	}
	if stats := obsRef.Stats(); stats.CommittedEvents != 1 || stats.RecursiveBlocked != 2 {
		t.Fatalf("unexpected re-entrancy stats: %+v", stats)
	}
}
