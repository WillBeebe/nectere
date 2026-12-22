package collective

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func loadFixturesOrFail(t *testing.T) contract.GoldenFixtures {
	t.Helper()
	f, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	return f
}

func assertAllEightValid(t *testing.T, batch contract.DecisionBatch) {
	t.Helper()
	if err := batch.Validate(); err != nil {
		t.Fatalf("DecisionBatch.Validate failed: %v", err)
	}
	dims := contract.AllDimensions()
	items := batch.Dispositions.Slice()
	for i, d := range dims {
		if items[i].Dimension != d {
			t.Fatalf("disposition[%d] dimension=%q want=%q", i, items[i].Dimension, d)
		}
		if !items[i].Status.Valid() || !items[i].Reason.Valid() {
			t.Fatalf("disposition %s invalid: %+v", d, items[i])
		}
	}
}

func TestGoldenFivePlusSixtyFullExpansion(t *testing.T) {
	fixtures := loadFixturesOrFail(t)
	tc := fixtures.FivePlusSixty.Cases[0] // 5+60_full_expansion

	evaluators := []contract.NativeLoopEvaluator{
		NewDeterministicEvaluator(Config{}),
		NewCogitamusEvaluator(CogitamusConfig{}),
	}

	for _, ev := range evaluators {
		t.Run(ev.PolicyVersion(), func(t *testing.T) {
			batch, err := ev.Evaluate(context.Background(), tc.Snapshot)
			if err != nil {
				t.Fatalf("Evaluate: %v", err)
			}
			assertAllEightValid(t, batch)

			if batch.TargetActive != 65 {
				t.Fatalf("TargetActive = %d, want 65 in ONE decision", batch.TargetActive)
			}
			if batch.Fallback {
				t.Fatalf("expected non-fallback assessment, got fallback=%v (%s)", batch.Fallback, batch.FallbackReason)
			}
			if batch.Dispositions.Workforce.Status != contract.DispositionAct {
				t.Fatalf("Workforce disposition = %s, want act", batch.Dispositions.Workforce.Status)
			}
			if batch.Dispositions.Resources.Status != contract.DispositionAct {
				t.Fatalf("Resources disposition = %s, want act", batch.Dispositions.Resources.Status)
			}
			// Must reuse 4 parked members BEFORE batch-spawning 56 (total = 60).
			var wakeAct, expandAct *contract.Action
			for i := range batch.Actions {
				switch batch.Actions[i].Kind {
				case contract.ActionWakeMember:
					wakeAct = &batch.Actions[i]
				case contract.ActionExpand:
					expandAct = &batch.Actions[i]
				}
			}
			if wakeAct == nil || expandAct == nil {
				t.Fatalf("expected both ActionWakeMember and ActionExpand, got %+v", batch.Actions)
			}
			if wakeAct.Params.ReuseIdleCount != 4 {
				t.Fatalf("wake ReuseIdleCount = %d, want 4", wakeAct.Params.ReuseIdleCount)
			}
			if expandAct.Params.TargetSlots != 65 || expandAct.Params.DeltaSlots != 60 ||
				expandAct.Params.ReuseIdleCount != 4 || expandAct.Params.SpawnBatchCount != 56 {
				t.Fatalf("unexpected expand params: %+v", expandAct.Params)
			}
			if len(expandAct.DependsOnActions) != 1 || expandAct.DependsOnActions[0] != wakeAct.ActionID {
				t.Fatalf("expand must depend on wake action %q, got %v", wakeAct.ActionID, expandAct.DependsOnActions)
			}
			if totalPlannedStarts(batch.Actions) != 60 {
				t.Fatalf("totalPlannedStarts = %d, want 60", totalPlannedStarts(batch.Actions))
			}
		})
	}
}

func TestGoldenMixedWorkAndReviews(t *testing.T) {
	fixtures := loadFixturesOrFail(t)
	tc := fixtures.FivePlusSixty.Cases[1] // 5+60_mixed_work_and_reviews

	evaluators := []contract.NativeLoopEvaluator{
		NewDeterministicEvaluator(Config{}),
		NewCogitamusEvaluator(CogitamusConfig{}),
	}

	for _, ev := range evaluators {
		t.Run(ev.PolicyVersion(), func(t *testing.T) {
			batch, err := ev.Evaluate(context.Background(), tc.Snapshot)
			if err != nil {
				t.Fatalf("Evaluate: %v", err)
			}
			assertAllEightValid(t, batch)

			if batch.TargetActive != 30 {
				t.Fatalf("TargetActive = %d, want 30 (5 active + 19 workers + 6 reviews)", batch.TargetActive)
			}
			if batch.Dispositions.Workforce.Status != contract.DispositionAct {
				t.Fatalf("Workforce status = %s, want act", batch.Dispositions.Workforce.Status)
			}
			if batch.Dispositions.Verification.Status != contract.DispositionAct {
				t.Fatalf("Verification status = %s, want act", batch.Dispositions.Verification.Status)
			}
			if batch.Dispositions.Graph.Status != contract.DispositionKeep || !strings.Contains(batch.Dispositions.Graph.Summary, "4 split") {
				t.Fatalf("Graph disposition should note 4 split candidates without counting children before commit: %+v", batch.Dispositions.Graph)
			}

			// Verify phase ordering: ActionStartVerification (Phase 3) before ActionExpand (Phase 5).
			var verifyIdx, expandIdx = -1, -1
			for i, a := range batch.Actions {
				if a.Kind == contract.ActionStartVerification {
					verifyIdx = i
					if a.Params.SpawnBatchCount != 6 || len(a.Params.ReviewTaskNames) != 6 {
						t.Fatalf("expected 6 independent reviews, got %+v", a.Params)
					}
					if a.Subject.GroupID != "reviewers-main" {
						t.Fatalf("expected reviewers-main subject, got %+v", a.Subject)
					}
				}
				if a.Kind == contract.ActionExpand {
					expandIdx = i
					if a.Params.TargetSlots != 30 || a.Params.DeltaSlots != 25 || a.Params.SpawnBatchCount != 19 {
						t.Fatalf("expected TargetSlots=30 DeltaSlots=25 SpawnBatchCount=19, got %+v", a.Params)
					}
					if a.Subject.GroupID != "workers-main" {
						t.Fatalf("expected workers-main subject, got %+v", a.Subject)
					}
				}
			}
			if verifyIdx < 0 || expandIdx < 0 || verifyIdx > expandIdx {
				t.Fatalf("expected verification (idx=%d) before expand (idx=%d) in %+v", verifyIdx, expandIdx, batch.Actions)
			}
			if batch.UnusedSlotsExplanation == "" || !strings.Contains(batch.UnusedSlotsExplanation, "35") {
				t.Fatalf("expected explanation for 35 unused slots, got %q", batch.UnusedSlotsExplanation)
			}
			if !strings.Contains(batch.UnusedSlotsExplanation, "waiting_dependency") || !strings.Contains(batch.UnusedSlotsExplanation, "workspace_conflict") {
				t.Fatalf("expected blocker summary in unused slots explanation, got %q", batch.UnusedSlotsExplanation)
			}
		})
	}
}

func TestGoldenSerialRestraint(t *testing.T) {
	fixtures := loadFixturesOrFail(t)
	tc := fixtures.FivePlusSixty.Cases[2] // 5+60_serial_restraint

	evaluators := []contract.NativeLoopEvaluator{
		NewDeterministicEvaluator(Config{}),
		NewCogitamusEvaluator(CogitamusConfig{}),
	}

	for _, ev := range evaluators {
		t.Run(ev.PolicyVersion(), func(t *testing.T) {
			batch, err := ev.Evaluate(context.Background(), tc.Snapshot)
			if err != nil {
				t.Fatalf("Evaluate: %v", err)
			}
			assertAllEightValid(t, batch)

			if batch.TargetActive != 5 {
				t.Fatalf("TargetActive = %d, want 5 on serial frontier", batch.TargetActive)
			}
			if len(batch.Actions) != 0 {
				t.Fatalf("expected 0 actions on serial frontier, got %+v", batch.Actions)
			}
			if batch.NoChangeReason != contract.ReasonSerialFrontier {
				t.Fatalf("NoChangeReason = %q, want %q", batch.NoChangeReason, contract.ReasonSerialFrontier)
			}
			if batch.Dispositions.Workforce.Status != contract.DispositionKeep || batch.Dispositions.Workforce.Reason != contract.ReasonSerialFrontier {
				t.Fatalf("unexpected workforce disposition on serial frontier: %+v", batch.Dispositions.Workforce)
			}
			if batch.UnusedSlotsExplanation == "" || !strings.Contains(batch.UnusedSlotsExplanation, "60") {
				t.Fatalf("expected explanation for 60 unused slots, got %q", batch.UnusedSlotsExplanation)
			}
		})
	}
}

func TestGoldenProfileBottleneck12AndNonTurnReleaseReeval(t *testing.T) {
	fixtures := loadFixturesOrFail(t)
	tc := fixtures.FivePlusSixty.Cases[3] // 5+60_profile_bottleneck_12

	ev := NewCogitamusEvaluator(CogitamusConfig{})
	batch, err := ev.Evaluate(context.Background(), tc.Snapshot)
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	assertAllEightValid(t, batch)

	if batch.TargetActive != 17 {
		t.Fatalf("TargetActive = %d, want 17 (5 active + 12 fitting)", batch.TargetActive)
	}
	if batch.Dispositions.Resources.Status != contract.DispositionBlocked ||
		batch.Dispositions.Resources.Reason != contract.ReasonWaitingMemory ||
		batch.Dispositions.Resources.LimitingDimension != "memory_mib" {
		t.Fatalf("Resources disposition mismatch: %+v", batch.Dispositions.Resources)
	}
	if batch.Dispositions.Workforce.Status != contract.DispositionAct ||
		batch.Dispositions.Workforce.LimitingDimension != "memory_mib" {
		t.Fatalf("Workforce disposition mismatch: %+v", batch.Dispositions.Workforce)
	}
	if len(batch.Actions) != 1 || batch.Actions[0].Kind != contract.ActionExpand || batch.Actions[0].Params.SpawnBatchCount != 12 {
		t.Fatalf("expected single expand of 12 profiles, got %+v", batch.Actions)
	}
	if !strings.Contains(batch.UnusedSlotsExplanation, "48") || !strings.Contains(batch.UnusedSlotsExplanation, "memory_mib") {
		t.Fatalf("expected 48 deferred / memory_mib explanation, got %q", batch.UnusedSlotsExplanation)
	}

	// Simulate non-turn capacity release freeing 12 GiB (fits 6 more 2 GiB profiles)
	// without requiring any agent turn.
	releaseSnap := tc.Snapshot.Clone()
	releaseSnap.SnapshotID = "snap-5p60-1d-release"
	releaseSnap.TriggerEventID = "ev-release-1"
	releaseSnap.TriggerPhase = contract.PhaseCapacityRelease
	releaseSnap.PoolRev++
	releaseSnap.WorkforceRev++
	releaseSnap.DemandRev++
	releaseSnap.Workforce.Desired = 17
	releaseSnap.Workforce.Admitted = 17
	releaseSnap.Workforce.Active = 17
	releaseSnap.Workforce.AdditionalOpenings = 48
	releaseSnap.Frontier.ReadyTasks = releaseSnap.Frontier.ReadyTasks[12:]
	releaseSnap.Pool.Free = contract.ResourceVector{CPUMilli: 47000, MemoryMiB: 12288} // 12 GiB -> 6 more profiles

	relBatch, err := ev.Evaluate(context.Background(), releaseSnap)
	if err != nil {
		t.Fatalf("Evaluate on capacity_release: %v", err)
	}
	assertAllEightValid(t, relBatch)
	if relBatch.TargetActive != 23 || totalPlannedStarts(relBatch.Actions) != 6 {
		t.Fatalf("expected 6 additional starts on non-turn release (target=23), got target=%d starts=%d",
			relBatch.TargetActive, totalPlannedStarts(relBatch.Actions))
	}
}

func TestGoldenConcurrentTurnsStaleSnapshotRebase(t *testing.T) {
	fixtures := loadFixturesOrFail(t)
	tc := fixtures.FivePlusSixty.Cases[4] // 5+60_concurrent_turns

	idx := NewFrontierIndex()
	if err := idx.SeedFromSnapshot(tc.Snapshot); err != nil {
		t.Fatalf("SeedFromSnapshot: %v", err)
	}
	eval := NewDeterministicEvaluator(Config{Index: idx})
	coord := NewCommitCoordinator(idx, eval, nil)

	// Turn A commits first on snap1e -> allocates all 60 slots as pending launches.
	resA, err := coord.EvaluateAndCommit(context.Background(), tc.Snapshot, CommitHooks{})
	if err != nil {
		t.Fatalf("Turn A commit failed: %v", err)
	}
	if resA.Status != CommitCommitted || resA.Record.PendingAdded != 60 || resA.Record.TargetActive != 65 {
		t.Fatalf("unexpected Turn A result: %+v", resA)
	}

	// Turn B observed the same stale snapshot concurrently.
	staleSnapB := tc.Snapshot.Clone()
	staleSnapB.SnapshotID = "snap-5p60-1e-turn-b"
	staleSnapB.TriggerEventID = tc.SecondConcurrentEvent.EventID

	// Raw commit without rebase must reject with stale revision sentinel.
	resBStale, err := coord.EvaluateAndCommit(context.Background(), staleSnapB, CommitHooks{})
	if resBStale.Status != CommitStaleRequiresRebase ||
		(!errors.Is(err, contract.ErrStaleWorkforceRevision) && !errors.Is(err, contract.ErrStaleDemandRevision)) {
		t.Fatalf("expected stale rejection on Turn B, got status=%s err=%v", resBStale.Status, err)
	}

	// Rebase Turn B against updated live revisions and pending launches -> 0 additional starts.
	resBRebased, err := coord.EvaluateAndCommitWithRebase(
		context.Background(),
		staleSnapB,
		func(live contract.LiveRevisionState, stats FrontierStats) (contract.DecisionSnapshot, error) {
			fresh := staleSnapB.Clone()
			fresh.SnapshotID = "snap-5p60-1e-turn-b-rebased"
			fresh.WorkforceRev = live.WorkforceRev
			fresh.DemandRev = live.DemandRev
			fresh.PoolRev = live.PoolRev
			fresh.Workforce.Desired = stats.DesiredSlots
			fresh.Workforce.Starting = stats.PendingLaunches
			fresh.Frontier.PendingLaunches = stats.PendingLaunches
			return fresh, nil
		},
		CommitHooks{},
		2,
	)
	if err != nil {
		t.Fatalf("Turn B rebased commit failed: %v", err)
	}
	if resBRebased.RebaseCount != 1 || resBRebased.Status != CommitNoOp || resBRebased.Record.PendingAdded != 0 {
		t.Fatalf("expected 1 rebase and 0 duplicate starts, got %+v", resBRebased)
	}

	// Also prove direct RebaseBatch helper produces 0 additional starts.
	freshSnap := staleSnapB.Clone()
	freshSnap.SnapshotID = "snap-fresh-direct"
	freshSnap.WorkforceRev = resA.LiveRevisions.WorkforceRev
	freshSnap.DemandRev = resA.LiveRevisions.DemandRev
	freshSnap.PoolRev = resA.LiveRevisions.PoolRev
	freshSnap.Workforce.Desired = 65
	freshSnap.Workforce.Starting = 60
	freshSnap.Frontier.PendingLaunches = 60
	rebased, err := RebaseBatch(context.Background(), eval, resA.Record.Batch, freshSnap)
	if err != nil {
		t.Fatalf("RebaseBatch: %v", err)
	}
	if !rebased.WasStale || rebased.AdditionalPlanned != 0 || len(rebased.InvalidatedIDs) == 0 {
		t.Fatalf("unexpected direct RebaseBatch result: %+v", rebased)
	}

	stats, _ := idx.Summary(tc.Snapshot.SwarmID)
	if stats.PendingLaunches != 60 {
		t.Fatalf("total pending launches = %d, must not exceed 60", stats.PendingLaunches)
	}
}

func TestConcurrentRace16TurnsNeverExceed60Starts(t *testing.T) {
	fixtures := loadFixturesOrFail(t)
	baseSnap := fixtures.FivePlusSixty.Cases[4].Snapshot

	idx := NewFrontierIndex()
	if err := idx.SeedFromSnapshot(baseSnap); err != nil {
		t.Fatalf("SeedFromSnapshot: %v", err)
	}
	eval := NewCogitamusEvaluator(CogitamusConfig{Config: Config{Index: idx}})
	coord := NewCommitCoordinator(idx, eval, nil)

	const workers = 16
	var wg sync.WaitGroup
	var mu sync.Mutex
	totalAdded := 0
	committedCount := 0
	rebasedCount := 0

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			snap := baseSnap.Clone()
			snap.SnapshotID = "snap-race-" + string(rune('a'+id))
			snap.TriggerEventID = "ev-race-" + string(rune('a'+id))

			res, err := coord.EvaluateAndCommitWithRebase(
				context.Background(),
				snap,
				func(live contract.LiveRevisionState, stats FrontierStats) (contract.DecisionSnapshot, error) {
					f := snap.Clone()
					f.SnapshotID = snap.SnapshotID + "-rebased"
					f.WorkforceRev = live.WorkforceRev
					f.DemandRev = live.DemandRev
					f.PoolRev = live.PoolRev
					f.Workforce.Desired = stats.DesiredSlots
					f.Workforce.Starting = stats.PendingLaunches
					f.Frontier.PendingLaunches = stats.PendingLaunches
					return f, nil
				},
				CommitHooks{},
				4,
			)
			if err != nil {
				t.Errorf("goroutine %d failed: %v", id, err)
				return
			}
			mu.Lock()
			totalAdded += res.Record.PendingAdded
			if res.Status == CommitCommitted {
				committedCount++
			}
			if res.RebaseCount > 0 {
				rebasedCount++
			}
			mu.Unlock()
		}(i)
	}
	wg.Wait()

	if totalAdded != 60 {
		t.Fatalf("total starts added across 16 concurrent turns = %d, want exact 60", totalAdded)
	}
	if committedCount != 1 {
		t.Fatalf("expected exactly 1 expanding commit, got %d", committedCount)
	}
	if rebasedCount == 0 {
		t.Fatalf("expected remaining concurrent turns to rebase, got rebasedCount=0")
	}
	stats, _ := idx.Summary(baseSnap.SwarmID)
	if stats.PendingLaunches != 60 {
		t.Fatalf("index PendingLaunches = %d, want 60", stats.PendingLaunches)
	}
}

func TestUntrustedOrInvalidSnapshotRejected(t *testing.T) {
	fixtures := loadFixturesOrFail(t)
	badSnap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	badSnap.TrustedSource = false

	for _, ev := range []contract.NativeLoopEvaluator{
		NewDeterministicEvaluator(Config{}),
		NewFixedPlanEvaluator(Config{}),
		NewCogitamusEvaluator(CogitamusConfig{}),
	} {
		if _, err := ev.Evaluate(context.Background(), badSnap); !errors.Is(err, contract.ErrInvalidSnapshot) {
			t.Fatalf("%s accepted untrusted snapshot: err=%v", ev.PolicyVersion(), err)
		}
	}

	// Canceled parent context must fail fast without returning a partial batch.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	goodSnap := fixtures.FivePlusSixty.Cases[0].Snapshot
	if _, err := NewCogitamusEvaluator(CogitamusConfig{}).Evaluate(canceledCtx, goodSnap); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	_ = time.Second
}

// TestRegressionContractionAndPendingStartHeadroomParity directly verifies
// Gen 2 fixes against the exact counterexamples and Package E parity cases:
//  1. 64->10 contraction when Desired < Active + max(Starting, PendingLaunches)
//     (with active-only and active+pending starts, even with leftover ready tasks).
//  2. Zero spurious contraction when Desired > Active with empty ready frontier.
//  3. EffectiveAdditionalOpenings & PackFrontier do not double-subtract Starting
//     and PendingLaunches against MaxMemberSlots headroom.
func TestRegressionContractionAndPendingStartHeadroomParity(t *testing.T) {
	fixtures := loadFixturesOrFail(t)
	base := fixtures.FivePlusSixty.Cases[0].Snapshot

	evaluators := []contract.NativeLoopEvaluator{
		NewDeterministicEvaluator(Config{}),
		NewCogitamusEvaluator(CogitamusConfig{}),
	}

	for _, ev := range evaluators {
		t.Run(ev.PolicyVersion()+"/contract_64_to_10_active_only", func(t *testing.T) {
			for _, leaseCount := range []int{10, 64} {
				s := base.Clone()
				s.Workforce.Desired = 10
				s.Workforce.Active = 64
				s.Workforce.Starting = 0
				s.Workforce.AdditionalOpenings = 0
				s.Workforce.MaxMemberSlots = 64
				s.Frontier.PendingLaunches = 0
				s.Frontier.ReadyTasks = nil
				s.Frontier.ActiveLeases = make([]contract.ActiveLeaseView, leaseCount)
				for i := range s.Frontier.ActiveLeases {
					s.Frontier.ActiveLeases[i] = contract.ActiveLeaseView{
						TaskName:   "run_" + string(rune('a'+(i%26))) + string(rune('0'+(i/26))),
						Generation: 1, MemberName: "worker-run", MemberRole: contract.RoleWorker,
					}
				}
				b, err := ev.Evaluate(context.Background(), s)
				if err != nil {
					t.Fatalf("Evaluate(leases=%d): %v", leaseCount, err)
				}
				assertAllEightValid(t, b)
				if b.TargetActive != 10 {
					t.Fatalf("leases=%d: TargetActive=%d want 10", leaseCount, b.TargetActive)
				}
				if len(b.Actions) != 1 || b.Actions[0].Kind != contract.ActionContract ||
					b.Actions[0].Params.TargetSlots != 10 || b.Actions[0].Params.DeltaSlots != -54 {
					t.Fatalf("leases=%d: expected ActionContract{TargetSlots:10, DeltaSlots:-54}, got %+v", leaseCount, b.Actions)
				}
			}
		})

		t.Run(ev.PolicyVersion()+"/contract_64_to_10_cancels_pending_first", func(t *testing.T) {
			// Mirrors elastic_test.go:962-976: 50 active + 14 starting/pending -> Desired=10
			// with 15 leftover ReadyTasks must still immediately contract (-54: cancel 14 pending, drain 40 running).
			s := base.Clone()
			s.Workforce.Desired = 10
			s.Workforce.Active = 50
			s.Workforce.Starting = 14
			s.Workforce.AdditionalOpenings = 0
			s.Workforce.MaxMemberSlots = 64
			s.Frontier.PendingLaunches = 14
			s.Frontier.ReadyTasks = s.Frontier.ReadyTasks[:15]

			b, err := ev.Evaluate(context.Background(), s)
			if err != nil {
				t.Fatalf("Evaluate: %v", err)
			}
			assertAllEightValid(t, b)
			if b.TargetActive != 10 {
				t.Fatalf("TargetActive=%d want 10", b.TargetActive)
			}
			if len(b.Actions) != 1 || b.Actions[0].Kind != contract.ActionContract ||
				b.Actions[0].Params.TargetSlots != 10 || b.Actions[0].Params.DeltaSlots != -54 {
				t.Fatalf("expected ActionContract{TargetSlots:10, DeltaSlots:-54}, got %+v", b.Actions)
			}
			if !strings.Contains(b.Dispositions.Workforce.Summary, "cancel 14 pending") ||
				!strings.Contains(b.Dispositions.Workforce.Summary, "drain 40 running") {
				t.Fatalf("expected cancel-pending-first summary, got %q", b.Dispositions.Workforce.Summary)
			}
		})

		t.Run(ev.PolicyVersion()+"/no_spurious_contract_when_desired_gt_active", func(t *testing.T) {
			// Desired=10, Active=5, len(ActiveLeases)=5, ReadyTasks=nil must NOT contract!
			s := base.Clone()
			s.Workforce.Desired = 10
			s.Workforce.Active = 5
			s.Workforce.Starting = 0
			s.Workforce.AdditionalOpenings = 5
			s.Workforce.MaxMemberSlots = 65
			s.Frontier.PendingLaunches = 0
			s.Frontier.ReadyTasks = nil
			s.Frontier.SerialFrontier = false

			b, err := ev.Evaluate(context.Background(), s)
			if err != nil {
				t.Fatalf("Evaluate: %v", err)
			}
			assertAllEightValid(t, b)
			if b.TargetActive != 5 || len(b.Actions) != 0 {
				t.Fatalf("must not emit spurious contraction when Desired(10) > Active(5): target=%d actions=%+v", b.TargetActive, b.Actions)
			}
		})

		t.Run(ev.PolicyVersion()+"/pending_starting_headroom_no_double_subtraction", func(t *testing.T) {
			// Case 1: MaxMemberSlots=20, Active=5, Starting=10, PendingLaunches=10, AdditionalOpenings=5, ReadyTasks=15 -> 5 open slots, TargetActive=20.
			s20 := base.Clone()
			s20.Workforce.Desired = 15
			s20.Workforce.Active = 5
			s20.Workforce.Starting = 10
			s20.Workforce.Parked = 0
			s20.Workforce.AdditionalOpenings = 5
			s20.Workforce.MaxMemberSlots = 20
			s20.Frontier.PendingLaunches = 10
			s20.Frontier.ReadyTasks = s20.Frontier.ReadyTasks[:15]

			if got := EffectiveAdditionalOpenings(s20.Workforce, s20.Frontier.PendingLaunches); got != 5 {
				t.Fatalf("EffectiveAdditionalOpenings(20-slot) = %d, want 5", got)
			}
			b20, err := ev.Evaluate(context.Background(), s20)
			if err != nil {
				t.Fatalf("Evaluate 20-slot: %v", err)
			}
			assertAllEightValid(t, b20)
			if b20.TargetActive != 20 || totalPlannedStarts(b20.Actions) != 5 {
				t.Fatalf("20-slot: want target=20 starts=5, got target=%d starts=%d actions=%+v",
					b20.TargetActive, totalPlannedStarts(b20.Actions), b20.Actions)
			}

			// Case 2: elastic_test.go:926-933 parity: MaxMemberSlots=65, Active=5, Starting=10, PendingLaunches=10, AdditionalOpenings=50, ReadyTasks=15 -> 50 openings, 5 uncovered -> TargetActive=20.
			s65 := s20.Clone()
			s65.Workforce.AdditionalOpenings = 50
			s65.Workforce.MaxMemberSlots = 65
			if got := EffectiveAdditionalOpenings(s65.Workforce, s65.Frontier.PendingLaunches); got != 50 {
				t.Fatalf("EffectiveAdditionalOpenings(65-slot) = %d, want 50", got)
			}
			b65, err := ev.Evaluate(context.Background(), s65)
			if err != nil {
				t.Fatalf("Evaluate 65-slot: %v", err)
			}
			assertAllEightValid(t, b65)
			if b65.TargetActive != 20 || totalPlannedStarts(b65.Actions) != 5 {
				t.Fatalf("65-slot: want target=20 starts=5, got target=%d starts=%d", b65.TargetActive, totalPlannedStarts(b65.Actions))
			}

			// Case 3: Partial overlap (Starting=4, PendingLaunches=10 -> unaccounted=6 deducted from 50 -> 44 openings).
			wPartial := contract.WorkforceCounts{
				Active: 5, Starting: 4, AdditionalOpenings: 50, MaxMemberSlots: 65,
			}
			if got := EffectiveAdditionalOpenings(wPartial, 10); got != 44 {
				t.Fatalf("EffectiveAdditionalOpenings(partial) = %d, want 44", got)
			}
		})
	}
}
