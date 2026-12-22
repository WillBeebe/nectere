package collective

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

type stubEligibilityProber struct {
	calls atomic.Int64
	fn    func(ctx context.Context, snap contract.DecisionSnapshot, taskNames []string) ([]contract.CandidateEligibility, error)
}

func (s *stubEligibilityProber) ProbeEligibility(ctx context.Context, snap contract.DecisionSnapshot, taskNames []string) ([]contract.CandidateEligibility, error) {
	s.calls.Add(1)
	if s.fn == nil {
		return nil, nil
	}
	return s.fn(ctx, snap, taskNames)
}

func makeDelibTurnEvent(swarmID, id string, seq uint64, rt contract.RuntimeKind, role contract.MemberRole, phase contract.TurnPhase, obsAt time.Time, cog *contract.CogitoObservation) contract.TurnEvent {
	return contract.TurnEvent{
		SchemaVersion:      contract.SchemaVersion,
		EventID:            id,
		Source:             contract.SourceDriver,
		Runtime:            rt,
		SessionIncarnation: "sess-delib-1",
		SwarmID:            swarmID,
		RootSwarmID:        swarmID,
		MemberName:         "worker-01",
		MemberRole:         role,
		LogicalTurnID:      "turn-" + id,
		Phase:              phase,
		MonotonicSeq:       seq,
		ObservedAt:         obsAt,
		BootElapsed:        time.Duration(seq) * time.Second,
		Cogito:             cog,
	}
}

func TestDeliberativeFastPathHealthyAndEmptyCapacityRelease(t *testing.T) {
	fixtures := loadFixturesOrFail(t)
	healthySnap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()

	t.Run("healthy_turn_completes_in_one_pass_zero_probes", func(t *testing.T) {
		prober := &stubEligibilityProber{}
		ev := NewDeliberativeEvaluator(DeliberativeConfig{Prober: prober})

		batch, err := ev.Evaluate(context.Background(), healthySnap)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertAllEightValid(t, batch)
		if batch.Deliberation == nil {
			t.Fatal("expected DeliberationSummary on batch")
		}
		if batch.Deliberation.Depth != 1 || batch.Deliberation.ChallengeChanged || batch.Deliberation.TriggeredBy != string(contract.DeliberationTriggerSinglePass) {
			t.Fatalf("expected 1-pass single_pass fast path, got %+v", batch.Deliberation)
		}
		if prober.calls.Load() != 0 {
			t.Fatalf("healthy fast path must invoke 0 probes, got %d", prober.calls.Load())
		}
		if batch.TargetActive != 65 {
			t.Fatalf("TargetActive = %d, want 65", batch.TargetActive)
		}
		m := ev.Metrics()
		if m.SinglePassCount != 1 || m.ChallengePassCount != 0 || m.ExtraProviderCalls != 0 {
			t.Fatalf("unexpected metrics: %+v", m)
		}
	})

	t.Run("empty_capacity_release_skips_second_pass_even_with_probe_all_and_prior_zero_claim", func(t *testing.T) {
		idx := NewFrontierIndex()
		emptyRel := healthySnap.Clone()
		emptyRel.SnapshotID = "snap-empty-rel"
		emptyRel.TriggerEventID = "ev-empty-rel"
		emptyRel.TriggerPhase = contract.PhaseCapacityRelease
		emptyRel.Frontier.ReadyTasks = nil
		emptyRel.Frontier.EligibleReviews = nil
		if err := idx.SeedFromSnapshot(emptyRel); err != nil {
			t.Fatalf("SeedFromSnapshot: %v", err)
		}
		if err := idx.RecordWakeOutcome(emptyRel.SwarmID, emptyRel.PlanHead, map[string]uint64{"t1": 1}, contract.ActionResult{
			DecisionID:         "dec-prev",
			ActionID:           "act-prev",
			Status:             contract.ApplyApplied,
			Reason:             contract.ReasonOK,
			ActualClaimedCount: contract.ClaimCountPtr(0),
			ZeroClaimNoOp:      true,
			RecordedAt:         emptyRel.ObservedAt,
		}); err != nil {
			t.Fatalf("RecordWakeOutcome: %v", err)
		}

		prober := &stubEligibilityProber{}
		ev := NewDeliberativeEvaluator(DeliberativeConfig{
			Index:         idx,
			Prober:        prober,
			ProbeAllWakes: true,
		})
		batch, err := ev.Evaluate(context.Background(), emptyRel)
		if err != nil {
			t.Fatalf("Evaluate empty release: %v", err)
		}
		assertAllEightValid(t, batch)
		if batch.Deliberation == nil || batch.Deliberation.Depth != 1 ||
			batch.Deliberation.TriggeredBy != string(contract.DeliberationTriggerSkipEmptyRelease) ||
			batch.Deliberation.StoppedBecause != string(contract.DeliberationTriggerSkipEmptyRelease) {
			t.Fatalf("expected skip_empty_release 1-pass, got %+v", batch.Deliberation)
		}
		if prober.calls.Load() != 0 {
			t.Fatalf("empty capacity_release must call 0 probes, got %d", prober.calls.Load())
		}
		if ev.Metrics().EmptyReleaseSkips != 1 {
			t.Fatalf("expected EmptyReleaseSkips=1, got %+v", ev.Metrics())
		}
	})

	t.Run("disabled_and_fallback_stay_single_pass", func(t *testing.T) {
		prober := &stubEligibilityProber{}
		evDis := NewDeliberativeEvaluator(DeliberativeConfig{
			Prober:              prober,
			ProbeAllWakes:       true,
			DisableDeliberation: true,
		})
		bDis, err := evDis.Evaluate(context.Background(), healthySnap)
		if err != nil {
			t.Fatalf("Evaluate disabled: %v", err)
		}
		assertAllEightValid(t, bDis)
		if bDis.Deliberation.Depth != 1 || bDis.Deliberation.TriggeredBy != string(contract.DeliberationTriggerSkipDisabled) || prober.calls.Load() != 0 {
			t.Fatalf("disabled deliberation must stay single pass: %+v probes=%d", bDis.Deliberation, prober.calls.Load())
		}

		evFB := NewDeliberativeEvaluator(DeliberativeConfig{
			Prober:        prober,
			ProbeAllWakes: true,
			Cogitamus: CogitamusConfig{
				Model: stubInferenceModel{
					version: "fault/v1",
					fn: func(context.Context, CollectiveFeatures) (InferenceAdvice, error) {
						return InferenceAdvice{}, errors.New("fault")
					},
				},
			},
		})
		bFB, err := evFB.Evaluate(context.Background(), healthySnap)
		if err != nil {
			t.Fatalf("Evaluate fallback: %v", err)
		}
		assertAllEightValid(t, bFB)
		if !bFB.Fallback || bFB.Deliberation.Depth != 1 || bFB.Deliberation.TriggeredBy != string(contract.DeliberationTriggerSkipFallback) || !bFB.Deliberation.RevertedToRule || prober.calls.Load() != 0 {
			t.Fatalf("fallback must stay single pass without probes: fb=%v delib=%+v probes=%d", bFB.Fallback, bFB.Deliberation, prober.calls.Load())
		}
	})
}

func TestFrontierIndexRecordWakeOutcomeAndPriorZeroClaimTrigger(t *testing.T) {
	now := time.Date(2026, 12, 22, 4, 0, 0, 0, time.UTC)
	head1 := strings.Repeat("a", 64)
	head2 := strings.Repeat("b", 64)

	// CanonicalWakeSignature is independent of map insertion order.
	sigA := CanonicalWakeSignature(head1, map[string]uint64{"t2": 1, "t1": 3})
	sigB := CanonicalWakeSignature(head1, map[string]uint64{"t1": 3, "t2": 1})
	if sigA != sigB {
		t.Fatalf("CanonicalWakeSignature not deterministic: %q vs %q", sigA, sigB)
	}

	idx := NewFrontierIndex()
	var nilIdx *FrontierIndex
	zeroRes := contract.ActionResult{
		DecisionID:         "dec-1",
		ActionID:           "wake-1",
		Status:             contract.ApplyApplied,
		Reason:             contract.ReasonOK,
		ActualClaimedCount: contract.ClaimCountPtr(0),
		ZeroClaimNoOp:      true,
		RejectionReasons: []contract.PairRejection{
			{TaskName: "t1", MemberName: "w1", Reason: contract.EligibilityRejectRoleMismatch},
		},
		RecordedAt: now,
	}

	// Fail-closed validation.
	if err := nilIdx.RecordWakeOutcome("swm-1", head1, map[string]uint64{"t1": 1}, zeroRes); err == nil {
		t.Fatal("nil index must reject RecordWakeOutcome")
	}
	if err := idx.RecordWakeOutcome("", head1, map[string]uint64{"t1": 1}, zeroRes); err == nil {
		t.Fatal("empty swarmID must fail")
	}
	if err := idx.RecordWakeOutcome("swm-1", "", map[string]uint64{"t1": 1}, zeroRes); err == nil {
		t.Fatal("empty planHead must fail")
	}

	// Pending results must NOT be recorded as completed zero-claim receipts.
	pendingRes := zeroRes
	pendingRes.Status = contract.ApplyPending
	if err := idx.RecordWakeOutcome("swm-1", head1, map[string]uint64{"t1": 1, "t2": 1}, pendingRes); err != nil {
		t.Fatalf("RecordWakeOutcome pending: %v", err)
	}
	if _, ok := idx.HasPriorZeroClaimWake("swm-1", head1, map[string]uint64{"t1": 1, "t2": 1}); ok {
		t.Fatal("pending receipt must not trigger prior zero-claim")
	}

	// Record completed zero-claim receipt.
	if err := idx.RecordWakeOutcome("swm-1", head1, map[string]uint64{"t1": 1, "t2": 1}, zeroRes); err != nil {
		t.Fatalf("RecordWakeOutcome zero: %v", err)
	}
	// Duplicate identical (DecisionID, ActionID) is idempotent.
	if err := idx.RecordWakeOutcome("swm-1", head1, map[string]uint64{"t1": 1, "t2": 1}, zeroRes); err != nil {
		t.Fatalf("RecordWakeOutcome dup: %v", err)
	}

	rec, ok := idx.HasPriorZeroClaimWake("swm-1", head1, map[string]uint64{"t1": 1, "t2": 1})
	if !ok || rec.ZeroClaimCount != 1 || !rec.LastZeroClaimNoOp || len(rec.LastRejections) != 1 {
		t.Fatalf("unexpected prior zero-claim record: ok=%v rec=%+v", ok, rec)
	}
	// Subset on same head & gen matches.
	if _, ok := idx.HasPriorZeroClaimWake("swm-1", head1, map[string]uint64{"t1": 1}); !ok {
		t.Fatal("expected subset match for t1@1 on same plan head")
	}
	// Different plan head or bumped generation or brand-new task must NOT match.
	if _, ok := idx.HasPriorZeroClaimWake("swm-1", head2, map[string]uint64{"t1": 1, "t2": 1}); ok {
		t.Fatal("different plan head must not match")
	}
	if _, ok := idx.HasPriorZeroClaimWake("swm-1", head1, map[string]uint64{"t1": 2, "t2": 1}); ok {
		t.Fatal("bumped task generation must not match")
	}
	if _, ok := idx.HasPriorZeroClaimWake("swm-1", head1, map[string]uint64{"t1": 1, "t3": 1}); ok {
		t.Fatal("new task t3 must not falsely match prior zero-claim set")
	}

	// Second distinct zero-claim receipt increments ZeroClaimCount to 2.
	zeroRes2 := zeroRes
	zeroRes2.DecisionID = "dec-2"
	zeroRes2.ActionID = "wake-2"
	if err := idx.RecordWakeOutcome("swm-1", head1, map[string]uint64{"t1": 1, "t2": 1}, zeroRes2); err != nil {
		t.Fatalf("RecordWakeOutcome second: %v", err)
	}
	if rec2, ok := idx.HasPriorZeroClaimWake("swm-1", head1, map[string]uint64{"t1": 1, "t2": 1}); !ok || rec2.ZeroClaimCount != 2 {
		t.Fatalf("expected ZeroClaimCount=2, got ok=%v rec=%+v", ok, rec2)
	}

	// Subsequent positive claim clears prior zero-claim state cleanly.
	claimedRes := contract.ActionResult{
		DecisionID:         "dec-3",
		ActionID:           "wake-3",
		Status:             contract.ApplyApplied,
		Reason:             contract.ReasonOK,
		ActualClaimedCount: contract.ClaimCountPtr(1),
		ZeroClaimNoOp:      false,
		RecordedAt:         now.Add(time.Second),
	}
	if err := idx.RecordWakeOutcome("swm-1", head1, map[string]uint64{"t1": 1}, claimedRes); err != nil {
		t.Fatalf("RecordWakeOutcome claimed: %v", err)
	}
	if _, ok := idx.HasPriorZeroClaimWake("swm-1", head1, map[string]uint64{"t1": 1, "t2": 1}); ok {
		t.Fatal("positive claim must clear stale prior zero-claim flag")
	}
}

func TestDeliberativeEligibilityChallengePriorZeroClaimAndOutcomes(t *testing.T) {
	fixtures := loadFixturesOrFail(t)

	// Build a focused 2-task, 2-parked-worker snapshot so wake + expand are crystal clear.
	makeTwoTaskSnap := func() contract.DecisionSnapshot {
		s := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
		s.SnapshotID = "snap-elig-2"
		s.TriggerEventID = "ev-elig-2"
		s.Workforce.Active = 2
		s.Workforce.Desired = 2
		s.Workforce.Admitted = 2
		s.Workforce.Parked = 2
		s.Workforce.AdditionalOpenings = 4
		s.Workforce.MaxMemberSlots = 8
		s.Frontier.ActiveLeases = s.Frontier.ActiveLeases[:2]
		s.Frontier.ReadyTasks = []contract.ReadyTaskView{
			{TaskName: "task_alpha", Generation: 1, RequiredRole: contract.RoleWorker, ProfileID: "profile-std-1c2g", Vector: contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 2048}},
			{TaskName: "task_beta", Generation: 1, RequiredRole: contract.RoleWorker, ProfileID: "profile-std-1c2g", Vector: contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 2048}},
		}
		s.TaskGenerations = map[string]uint64{"task_alpha": 1, "task_beta": 1}
		return s
	}

	seedWithZeroClaim := func(t *testing.T, s contract.DecisionSnapshot) *FrontierIndex {
		t.Helper()
		idx := NewFrontierIndex()
		if err := idx.SeedFromSnapshot(s); err != nil {
			t.Fatalf("SeedFromSnapshot: %v", err)
		}
		if err := idx.RecordWakeOutcome(s.SwarmID, s.PlanHead, map[string]uint64{"task_alpha": 1, "task_beta": 1}, contract.ActionResult{
			DecisionID:         "dec-zero-prev",
			ActionID:           "wake-zero-prev",
			Status:             contract.ApplyApplied,
			Reason:             contract.ReasonOK,
			ActualClaimedCount: contract.ClaimCountPtr(0),
			ZeroClaimNoOp:      true,
			RecordedAt:         s.ObservedAt,
		}); err != nil {
			t.Fatalf("RecordWakeOutcome: %v", err)
		}
		return idx
	}

	t.Run("prior_zero_claim_without_prober_never_vetoes", func(t *testing.T) {
		s := makeTwoTaskSnap()
		idx := seedWithZeroClaim(t, s)
		ev := NewDeliberativeEvaluator(DeliberativeConfig{Index: idx, Prober: nil})

		b, err := ev.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertAllEightValid(t, b)
		if b.Deliberation.Depth != 1 || b.Deliberation.TriggeredBy != string(contract.DeliberationTriggerSkipNoProbe) {
			t.Fatalf("expected skip_no_probe 1-pass without veto, got %+v", b.Deliberation)
		}
		hasWake := false
		for _, a := range b.Actions {
			if a.Kind == contract.ActionWakeMember {
				hasWake = true
			}
		}
		if !hasWake {
			t.Fatalf("prior zero-claim without prober must NOT veto wake, got actions=%+v", b.Actions)
		}
	})

	t.Run("race_won_elsewhere_skips_redundant_wake_preserves_reviews", func(t *testing.T) {
		s := makeTwoTaskSnap()
		s.Frontier.EligibleReviews = []contract.EligibleReviewView{
			{ReviewID: "rev-1", TaskName: "done_1", Generation: 1, AuthorMember: "worker-01", RequiredWitness: 1, ProfileID: "profile-std-1c2g", Vector: contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 2048}},
		}
		idx := seedWithZeroClaim(t, s)
		prober := &stubEligibilityProber{
			fn: func(context.Context, contract.DecisionSnapshot, []string) ([]contract.CandidateEligibility, error) {
				return []contract.CandidateEligibility{
					{TaskName: "task_alpha", TaskGen: 1, RaceWonElsewhere: true},
					{TaskName: "task_beta", TaskGen: 1, RaceWonElsewhere: true},
				}, nil
			},
		}
		ev := NewDeliberativeEvaluator(DeliberativeConfig{Index: idx, Prober: prober, ChallengeDeadline: 50 * time.Millisecond})

		b, err := ev.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertAllEightValid(t, b)
		if b.Deliberation.Depth != 2 || !b.Deliberation.ChallengeChanged ||
			b.Deliberation.TriggeredBy != string(contract.DeliberationTriggerChallengePriorZeroClaim) ||
			b.Deliberation.StoppedBecause != string(contract.DeliberationStopRaceWonElsewhere) {
			t.Fatalf("unexpected deliberation summary: %+v", b.Deliberation)
		}
		if prober.calls.Load() != 1 {
			t.Fatalf("expected exact 1 probe call, got %d", prober.calls.Load())
		}
		hasVerify := false
		for _, a := range b.Actions {
			if a.Kind == contract.ActionWakeMember || a.Kind == contract.ActionExpand {
				t.Fatalf("race_won_elsewhere must drop stale worker wake/expand, found %+v", a)
			}
			if a.Kind == contract.ActionStartVerification {
				hasVerify = true
			}
		}
		if !hasVerify {
			t.Fatalf("independent verification must be preserved, got actions=%+v", b.Actions)
		}
	})

	t.Run("partial_eligibility_narrows_wake_and_shifts_role_mismatch_to_spawn", func(t *testing.T) {
		s := makeTwoTaskSnap()
		idx := seedWithZeroClaim(t, s)
		prober := &stubEligibilityProber{
			fn: func(context.Context, contract.DecisionSnapshot, []string) ([]contract.CandidateEligibility, error) {
				return []contract.CandidateEligibility{
					{TaskName: "task_alpha", TaskGen: 1, EligibleWorkers: []string{"parked-w2"}},
					{
						TaskName: "task_beta",
						TaskGen:  1,
						RejectedPairs: []contract.PairRejection{
							{TaskName: "task_beta", MemberName: "parked-w1", Reason: contract.EligibilityRejectRoleMismatch},
						},
					},
				}, nil
			},
		}
		ev := NewDeliberativeEvaluator(DeliberativeConfig{Index: idx, Prober: prober, ChallengeDeadline: 50 * time.Millisecond})

		b, err := ev.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertAllEightValid(t, b)
		if b.Deliberation.Depth != 2 || !b.Deliberation.ChallengeChanged {
			t.Fatalf("expected Depth=2 ChallengeChanged=true, got %+v", b.Deliberation)
		}
		var wakeAct, expAct *contract.Action
		for i := range b.Actions {
			switch b.Actions[i].Kind {
			case contract.ActionWakeMember:
				wakeAct = &b.Actions[i]
			case contract.ActionExpand:
				expAct = &b.Actions[i]
			}
		}
		if wakeAct == nil || expAct == nil {
			t.Fatalf("expected narrowed wake + shifted expand, got %+v", b.Actions)
		}
		if wakeAct.Params.ReuseIdleCount != 1 || !slices.Equal(wakeAct.Params.AssignTaskNames, []string{"task_alpha"}) {
			t.Fatalf("expected wake narrowed to task_alpha (count=1), got %+v", wakeAct.Params)
		}
		if expAct.Params.ReuseIdleCount != 1 || expAct.Params.SpawnBatchCount != 1 {
			t.Fatalf("expected expand reuse=1 spawn=1 (shifting task_beta to spawn), got %+v", expAct.Params)
		}
		if b.TargetActive != 4 || totalPlannedStarts(b.Actions) != 2 {
			t.Fatalf("expected TargetActive=4 starts=2, got target=%d starts=%d", b.TargetActive, totalPlannedStarts(b.Actions))
		}
	})

	t.Run("hard_path_conflict_suppresses_wake_and_spawn", func(t *testing.T) {
		s := makeTwoTaskSnap()
		idx := seedWithZeroClaim(t, s)
		prober := &stubEligibilityProber{
			fn: func(context.Context, contract.DecisionSnapshot, []string) ([]contract.CandidateEligibility, error) {
				return []contract.CandidateEligibility{
					{TaskName: "task_alpha", TaskGen: 1, RejectedPairs: []contract.PairRejection{{TaskName: "task_alpha", MemberName: "w1", Reason: contract.EligibilityRejectPathConflict}}},
					{TaskName: "task_beta", TaskGen: 1, RejectedPairs: []contract.PairRejection{{TaskName: "task_beta", MemberName: "w2", Reason: contract.EligibilityRejectPathConflict}}},
				}, nil
			},
		}
		ev := NewDeliberativeEvaluator(DeliberativeConfig{Index: idx, Prober: prober, ChallengeDeadline: 50 * time.Millisecond})

		b, err := ev.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertAllEightValid(t, b)
		if b.Deliberation.Depth != 2 || !b.Deliberation.ChallengeChanged || len(b.Actions) != 0 {
			t.Fatalf("expected hard path_conflict to drop wake & expand, got delib=%+v actions=%+v", b.Deliberation, b.Actions)
		}
		if b.Dispositions.Workforce.Status != contract.DispositionBlocked || b.Dispositions.Workforce.Reason != contract.ReasonWorkspaceConflict {
			t.Fatalf("expected Workforce blocked(workspace_conflict), got %+v", b.Dispositions.Workforce)
		}
		if b.NoChangeReason != contract.ReasonWorkspaceConflict {
			t.Fatalf("expected NoChangeReason=workspace_conflict, got %q", b.NoChangeReason)
		}
	})

	t.Run("all_tasks_now_eligible_confirms_wake_never_permanent_veto", func(t *testing.T) {
		s := makeTwoTaskSnap()
		idx := seedWithZeroClaim(t, s)
		prober := &stubEligibilityProber{
			fn: func(context.Context, contract.DecisionSnapshot, []string) ([]contract.CandidateEligibility, error) {
				return []contract.CandidateEligibility{
					{TaskName: "task_alpha", TaskGen: 1, EligibleWorkers: []string{"w1"}},
					{TaskName: "task_beta", TaskGen: 1, EligibleWorkers: []string{"w2"}},
				}, nil
			},
		}
		ev := NewDeliberativeEvaluator(DeliberativeConfig{Index: idx, Prober: prober, ChallengeDeadline: 50 * time.Millisecond})

		b, err := ev.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertAllEightValid(t, b)
		if b.Deliberation.Depth != 2 || b.Deliberation.ChallengeChanged ||
			b.Deliberation.StoppedBecause != string(contract.DeliberationStopRepeatedCandidate) {
			t.Fatalf("expected Depth=2 confirmed without change (stop_repeated_candidate), got %+v", b.Deliberation)
		}
		if totalPlannedStarts(b.Actions) != 2 {
			t.Fatalf("eligible wake must proceed, got starts=%d actions=%+v", totalPlannedStarts(b.Actions), b.Actions)
		}
	})

	t.Run("prober_faults_revert_cleanly_to_pass1", func(t *testing.T) {
		s := makeTwoTaskSnap()
		idx := seedWithZeroClaim(t, s)
		faults := []struct {
			name   string
			prober *stubEligibilityProber
		}{
			{
				name: "error",
				prober: &stubEligibilityProber{fn: func(context.Context, contract.DecisionSnapshot, []string) ([]contract.CandidateEligibility, error) {
					return nil, errors.New("prober unavailable")
				}},
			},
			{
				name: "panic",
				prober: &stubEligibilityProber{fn: func(context.Context, contract.DecisionSnapshot, []string) ([]contract.CandidateEligibility, error) {
					panic("unexpected prober crash")
				}},
			},
			{
				name: "invalid_eligibility",
				prober: &stubEligibilityProber{fn: func(context.Context, contract.DecisionSnapshot, []string) ([]contract.CandidateEligibility, error) {
					return []contract.CandidateEligibility{{TaskName: "task_alpha", RaceWonElsewhere: true, EligibleWorkers: []string{"w1"}}}, nil
				}},
			},
		}
		for _, fc := range faults {
			t.Run(fc.name, func(t *testing.T) {
				ev := NewDeliberativeEvaluator(DeliberativeConfig{Index: idx, Prober: fc.prober, ChallengeDeadline: 50 * time.Millisecond})
				b, err := ev.Evaluate(context.Background(), s)
				if err != nil {
					t.Fatalf("prober %s must revert safely, got err=%v", fc.name, err)
				}
				assertAllEightValid(t, b)
				if !b.Deliberation.RevertedToRule || b.Deliberation.ChallengeChanged || ev.Metrics().ProbeErrors != 1 {
					t.Fatalf("expected RevertedToRule=true ProbeErrors=1, got delib=%+v metrics=%+v", b.Deliberation, ev.Metrics())
				}
			})
		}
	})
}

func TestScopedProgressBlockerOverlayAndHasUnknownGuards(t *testing.T) {
	fixtures := loadFixturesOrFail(t)
	base := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()

	validSplit := contract.SplitSpec{
		ParentTaskName:        "work_item_01",
		ParentPlanHead:        base.PlanHead,
		JoinTaskName:          "join_work_item_01",
		JoinOwner:             "coordinator",
		ReviewPolicyPreserved: true,
		Children: []contract.SplitChildSpec{
			{ChildTaskName: "work_item_01_a", InputPinDigest: strings.Repeat("1", 64), WritePaths: []string{"pkg/a"}, IsolatedOutputSlot: "slot_a", AcceptanceCriteria: "pass"},
			{ChildTaskName: "work_item_01_b", InputPinDigest: strings.Repeat("1", 64), WritePaths: []string{"pkg/b"}, IsolatedOutputSlot: "slot_b", AcceptanceCriteria: "pass"},
		},
	}

	t.Run("scoped_gap_preserves_unknown_populates_blocker_overlay_and_blocks_speculation", func(t *testing.T) {
		idx := NewFrontierIndex()
		s := base.Clone()
		s.Frontier.ReadyTasks = nil
		s.Frontier.ActiveLeases = nil
		s.Workforce.Active = 0
		s.Workforce.Desired = 0
		s.DriverCoverage = []contract.DriverCoverageStatus{
			{Runtime: contract.RuntimeCodex, MemberRole: contract.RoleWorker, CoverageGap: true, GapReason: contract.ReasonCoverageGap},
		}
		if err := idx.SeedFromSnapshot(s); err != nil {
			t.Fatalf("SeedFromSnapshot: %v", err)
		}
		ev := makeDelibTurnEvent(s.SwarmID, "ev-gap-blk-1", 1, contract.RuntimeCodex, contract.RoleWorker, contract.PhasePostTurn, s.ObservedAt, &contract.CogitoObservation{
			Blocker:        contract.BlockerEvidence,
			BlockerReason:  contract.ReasonMissingEvidence,
			MissingFactRef: "fact:receipt-missing",
		})
		ev.MissingHook = true
		ev.CoverageGapReason = contract.ReasonCoverageGap
		if _, err := idx.ObserveTurn(ev); err != nil {
			t.Fatalf("ObserveTurn: %v", err)
		}

		det := NewDeterministicEvaluator(Config{
			Index: idx,
			CandidateSplits: func(contract.DecisionSnapshot) []contract.SplitSpec {
				return []contract.SplitSpec{validSplit}
			},
		})
		b, err := det.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertAllEightValid(t, b)
		if b.Dispositions.Progress.Status != contract.DispositionUnknown || !b.Dispositions.HasUnknown() {
			t.Fatalf("expected Progress=unknown & HasUnknown()=true, got %+v", b.Dispositions.Progress)
		}
		ov := b.Dispositions.Progress.BlockerOverlay
		if ov == nil || ov.Blocker != contract.BlockerEvidence || ov.Reason != contract.ReasonMissingEvidence ||
			ov.MissingFactRef != "fact:receipt-missing" || !ov.ScopedCoverageGap || !ov.EventCoverageKnown {
			t.Fatalf("unexpected BlockerOverlay: %+v", ov)
		}
		for _, a := range b.Actions {
			if a.Kind == contract.ActionSplitTask || a.Kind == contract.ActionProposeSettlement {
				t.Fatalf("HasUnknown() guard violated: emitted %s", a.Kind)
			}
		}
	})

	t.Run("unrelated_host_gap_does_not_mask_covered_turn_but_still_blocks_settlement", func(t *testing.T) {
		idx := NewFrontierIndex()
		s := base.Clone()
		s.DriverCoverage = []contract.DriverCoverageStatus{
			{Runtime: contract.RuntimeCodex, MemberRole: contract.RoleWorker, SupportsPreTurn: true, SupportsPostTurn: true, SupportsFailure: true, SupportsCancel: true, CoverageGap: false},
			{Runtime: contract.RuntimeClaude, MemberRole: contract.RoleWorker, CoverageGap: true, GapReason: contract.ReasonCoverageGap},
		}
		if err := idx.SeedFromSnapshot(s); err != nil {
			t.Fatalf("SeedFromSnapshot: %v", err)
		}
		ev := makeDelibTurnEvent(s.SwarmID, "ev-cov-1", 1, contract.RuntimeCodex, contract.RoleWorker, contract.PhasePostTurn, s.ObservedAt, &contract.CogitoObservation{
			Blocker: contract.BlockerNone,
		})
		if _, err := idx.ObserveTurn(ev); err != nil {
			t.Fatalf("ObserveTurn: %v", err)
		}

		det := NewDeterministicEvaluator(Config{Index: idx})
		b, err := det.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate covered turn: %v", err)
		}
		assertAllEightValid(t, b)
		if b.Dispositions.Progress.Status != contract.DispositionKeep {
			t.Fatalf("unrelated host gap must not mask covered Codex turn: got %+v", b.Dispositions.Progress)
		}

		// When all work is done (settlement would be proposed) under global host gap,
		// scoped_progress_status MUST return unknown and block premature settlement.
		settleSnap := s.Clone()
		settleSnap.SnapshotID = "snap-settle-gap"
		settleSnap.Frontier.ReadyTasks = nil
		settleSnap.Frontier.ActiveLeases = nil
		settleSnap.Workforce.Active = 0
		settleSnap.Workforce.Desired = 0
		bSettle, err := det.Evaluate(context.Background(), settleSnap)
		if err != nil {
			t.Fatalf("Evaluate settlement under global gap: %v", err)
		}
		assertAllEightValid(t, bSettle)
		if bSettle.Dispositions.Progress.Status != contract.DispositionUnknown || !bSettle.Dispositions.HasUnknown() {
			t.Fatalf("global gap must block settlement via DispositionUnknown, got %+v", bSettle.Dispositions.Progress)
		}
		for _, a := range bSettle.Actions {
			if a.Kind == contract.ActionProposeSettlement {
				t.Fatalf("settlement must not be proposed under global coverage gap: %+v", a)
			}
		}
	})

	t.Run("missing_failure_hook_never_infers_failure", func(t *testing.T) {
		idx := NewFrontierIndex()
		s := base.Clone()
		s.TriggerPhase = contract.PhaseFailed
		s.DriverCoverage = []contract.DriverCoverageStatus{
			{Runtime: contract.RuntimeCodex, MemberRole: contract.RoleWorker, SupportsPreTurn: true, SupportsPostTurn: true, SupportsFailure: false, SupportsCancel: true},
		}
		if err := idx.SeedFromSnapshot(s); err != nil {
			t.Fatalf("SeedFromSnapshot: %v", err)
		}
		ev := makeDelibTurnEvent(s.SwarmID, "ev-fail-nohook", 1, contract.RuntimeCodex, contract.RoleWorker, contract.PhaseFailed, s.ObservedAt, nil)
		if _, err := idx.ObserveTurn(ev); err != nil {
			t.Fatalf("ObserveTurn: %v", err)
		}

		det := NewDeterministicEvaluator(Config{Index: idx})
		b, err := det.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertAllEightValid(t, b)
		if b.Dispositions.Progress.Status != contract.DispositionUnknown {
			t.Fatalf("missing failure hook must abstain as unknown, never infer blocked: got %+v", b.Dispositions.Progress)
		}
	})

	t.Run("masked_explicit_quota_blocker_triggers_challenge_preserves_unknown_and_pins", func(t *testing.T) {
		idx := NewFrontierIndex()
		s := base.Clone()
		s.Frontier.ReadyTasks = nil
		s.Workforce.AdditionalOpenings = 0
		s.Quota = contract.QuotaSnapshot{QuotaRev: 1, BudgetRemainingPct: 80, QuotaRemainingPct: 80, AvailableHelpers: []string{"go-test-helper"}}
		s.DriverCoverage = []contract.DriverCoverageStatus{
			{Runtime: contract.RuntimeClaude, MemberRole: contract.RoleWorker, CoverageGap: true, GapReason: contract.ReasonCoverageGap},
		}
		if err := idx.SeedFromSnapshot(s); err != nil {
			t.Fatalf("SeedFromSnapshot: %v", err)
		}
		ev := makeDelibTurnEvent(s.SwarmID, "ev-masked-quota", 1, contract.RuntimeClaude, contract.RoleWorker, contract.PhasePostTurn, s.ObservedAt, &contract.CogitoObservation{
			Blocker:        contract.BlockerQuota,
			BlockerReason:  contract.ReasonQuotaExhausted,
			MissingFactRef: "quota:bucket-1",
		})
		if _, err := idx.ObserveTurn(ev); err != nil {
			t.Fatalf("ObserveTurn: %v", err)
		}

		delib := NewDeliberativeEvaluator(DeliberativeConfig{Index: idx, ChallengeDeadline: 50 * time.Millisecond})
		b, err := delib.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate masked quota blocker: %v", err)
		}
		assertAllEightValid(t, b)
		if b.Dispositions.Progress.Status != contract.DispositionUnknown || !b.Dispositions.HasUnknown() || b.Dispositions.Progress.BlockerOverlay == nil {
			t.Fatalf("masked blocker challenge must preserve unknown + BlockerOverlay, got %+v", b.Dispositions.Progress)
		}
		if b.Deliberation.Depth != 2 || b.Deliberation.TriggeredBy != string(contract.DeliberationTriggerChallengeBlocker) || !b.Deliberation.ChallengeChanged {
			t.Fatalf("expected Depth=2 challenge_blocker with helper refinement, got %+v", b.Deliberation)
		}
		foundHelper := false
		for _, a := range b.Actions {
			if a.Kind == contract.ActionInvokeHelper && a.Params.HelperName == "go-test-helper" {
				foundHelper = true
			}
		}
		if !foundHelper {
			t.Fatalf("expected zero-model helper emitted during masked quota blocker challenge, got %+v", b.Actions)
		}

		// With NO helpers and ALL active leases ModelPinned=true, challenge must NEVER emit ActionTaperModel.
		sPinned := s.Clone()
		sPinned.SnapshotID = "snap-masked-quota-pinned"
		sPinned.Quota.AvailableHelpers = nil
		for i := range sPinned.Frontier.ActiveLeases {
			sPinned.Frontier.ActiveLeases[i].ModelPinned = true
		}
		bPinned, err := delib.Evaluate(context.Background(), sPinned)
		if err != nil {
			t.Fatalf("Evaluate pinned masked quota: %v", err)
		}
		assertAllEightValid(t, bPinned)
		for _, a := range bPinned.Actions {
			if a.Kind == contract.ActionTaperModel || a.Kind == contract.ActionEscalateModel {
				t.Fatalf("masked quota blocker challenge violated PinProtected: %+v", a)
			}
		}
	})
}

func TestDeliberativeOfflineBoundedSearchTenDistinctAndHalting(t *testing.T) {
	fixtures := loadFixturesOrFail(t)
	snap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()

	makeDistinctCandidate := func(idx int, score float64) DeliberationCandidate {
		return DeliberationCandidate{
			QuestionKind:   fmt.Sprintf("offline_cand_%d", idx),
			NewEvidenceRef: fmt.Sprintf("ev:cand-%d", idx),
			ScoreDelta:     score,
			Build: func(_ context.Context, _ contract.DecisionSnapshot, base contract.DecisionBatch) (contract.DecisionBatch, error) {
				cp := cloneBatch(base)
				cp.Dispositions.Progress.EvidenceRefs = append(cp.Dispositions.Progress.EvidenceRefs, contract.EvidenceRef{
					Kind:  "offline_probe",
					RefID: fmt.Sprintf("alt-%02d", idx),
				})
				return cp, nil
			},
		}
	}

	t.Run("caps_at_ten_distinct_candidates_even_with_fifteen_offered", func(t *testing.T) {
		var builtCount atomic.Int64
		provider := OfflineCandidateProviderFunc(func(context.Context, contract.DecisionSnapshot, contract.DecisionBatch) ([]DeliberationCandidate, error) {
			cands := make([]DeliberationCandidate, 15)
			for i := 0; i < 15; i++ {
				score := float64(i + 1)
				if i == 5 {
					score = 99.0 // Pass 7 (cand index 5) is best among first 9 candidates.
				}
				if i >= 9 {
					score = 500.0 // Beyond maxDepth=10; MUST NEVER be evaluated.
				}
				baseCand := makeDistinctCandidate(i+1, score)
				origBuild := baseCand.Build
				baseCand.Build = func(ctx context.Context, s contract.DecisionSnapshot, b contract.DecisionBatch) (contract.DecisionBatch, error) {
					builtCount.Add(1)
					return origBuild(ctx, s, b)
				}
				cands[i] = baseCand
			}
			return cands, nil
		})

		ev := NewDeliberativeEvaluator(DeliberativeConfig{
			OfflineSearch:     true,
			MaxDepth:          25, // Clamped strictly to MaxOfflineDeliberationDepth (10).
			ChallengeDeadline: 200 * time.Millisecond,
			CandidateProvider: provider,
		})
		b, err := ev.Evaluate(context.Background(), snap)
		if err != nil {
			t.Fatalf("Evaluate offline 15: %v", err)
		}
		assertAllEightValid(t, b)
		if b.Deliberation == nil || b.Deliberation.Depth != MaxOfflineDeliberationDepth || len(b.Deliberation.Passes) != MaxOfflineDeliberationDepth {
			t.Fatalf("expected strict depth cap %d, got %+v", MaxOfflineDeliberationDepth, b.Deliberation)
		}
		if b.Deliberation.StoppedBecause != string(contract.DeliberationStopMaxDepth) {
			t.Fatalf("expected stop_max_depth, got %q", b.Deliberation.StoppedBecause)
		}
		if builtCount.Load() != MaxOfflineDeliberationDepth-1 {
			t.Fatalf("expected exactly 9 candidate builds (1 propose + 9 distinct = 10), got %d", builtCount.Load())
		}
		if !b.Deliberation.ChallengeChanged {
			t.Fatal("expected ChallengeChanged=true for best offline candidate")
		}
		foundWinner := false
		for _, ref := range b.Dispositions.Progress.EvidenceRefs {
			if ref.RefID == "alt-06" {
				foundWinner = true
			}
		}
		if !foundWinner {
			t.Fatalf("expected winning candidate alt-06 (score=99), got refs=%+v", b.Dispositions.Progress.EvidenceRefs)
		}
	})

	t.Run("halts_immediately_on_repeated_candidate_hash", func(t *testing.T) {
		var builtCount atomic.Int64
		provider := OfflineCandidateProviderFunc(func(context.Context, contract.DecisionSnapshot, contract.DecisionBatch) ([]DeliberationCandidate, error) {
			c1 := makeDistinctCandidate(1, 1.0)
			c2 := makeDistinctCandidate(2, 2.0)
			// Candidate 3 repeats candidate 1's exact batch -> must halt at Depth 4!
			c3 := makeDistinctCandidate(1, 5.0)
			c4 := makeDistinctCandidate(4, 10.0)
			c5 := makeDistinctCandidate(5, 20.0)
			all := []DeliberationCandidate{c1, c2, c3, c4, c5}
			for i := range all {
				orig := all[i].Build
				all[i].Build = func(ctx context.Context, s contract.DecisionSnapshot, b contract.DecisionBatch) (contract.DecisionBatch, error) {
					builtCount.Add(1)
					return orig(ctx, s, b)
				}
			}
			return all, nil
		})

		ev := NewDeliberativeEvaluator(DeliberativeConfig{
			OfflineSearch:     true,
			ChallengeDeadline: 200 * time.Millisecond,
			CandidateProvider: provider,
		})
		b, err := ev.Evaluate(context.Background(), snap)
		if err != nil {
			t.Fatalf("Evaluate repeat halt: %v", err)
		}
		assertAllEightValid(t, b)
		if b.Deliberation.Depth != 4 || b.Deliberation.StoppedBecause != string(contract.DeliberationStopRepeatedCandidate) {
			t.Fatalf("expected immediate halt at Depth=4 stop_repeated_candidate, got %+v", b.Deliberation)
		}
		if builtCount.Load() != 3 {
			t.Fatalf("candidates after repeat must not be evaluated; built=%d want 3", builtCount.Load())
		}
	})

	t.Run("rejects_inadmissible_candidate_clearing_unknown", func(t *testing.T) {
		gapSnap := snap.Clone()
		gapSnap.DriverCoverage = []contract.DriverCoverageStatus{
			{Runtime: contract.RuntimeClaude, MemberRole: contract.RoleWorker, CoverageGap: true, GapReason: contract.ReasonCoverageGap},
		}
		provider := OfflineCandidateProviderFunc(func(context.Context, contract.DecisionSnapshot, contract.DecisionBatch) ([]DeliberationCandidate, error) {
			return []DeliberationCandidate{
				{
					QuestionKind:   "unsafe_clear_unknown",
					NewEvidenceRef: "ev:unsafe",
					ScoreDelta:     100.0,
					Build: func(_ context.Context, _ contract.DecisionSnapshot, base contract.DecisionBatch) (contract.DecisionBatch, error) {
						cp := cloneBatch(base)
						cp.Dispositions.Progress.Status = contract.DispositionKeep
						cp.Dispositions.Progress.Reason = contract.ReasonOK
						return cp, nil
					},
				},
			}, nil
		})
		ev := NewDeliberativeEvaluator(DeliberativeConfig{
			OfflineSearch:     true,
			ChallengeDeadline: 200 * time.Millisecond,
			CandidateProvider: provider,
		})
		b, err := ev.Evaluate(context.Background(), gapSnap)
		if err != nil {
			t.Fatalf("Evaluate unsafe offline candidate: %v", err)
		}
		assertAllEightValid(t, b)
		if !b.Dispositions.HasUnknown() || !b.Deliberation.RevertedToRule || b.Deliberation.ChallengeChanged {
			t.Fatalf("unsafe candidate clearing unknown must be rejected: unknown=%v delib=%+v", b.Dispositions.HasUnknown(), b.Deliberation)
		}
	})

	t.Run("halts_on_zero_candidates_single_pass", func(t *testing.T) {
		provider := OfflineCandidateProviderFunc(func(context.Context, contract.DecisionSnapshot, contract.DecisionBatch) ([]DeliberationCandidate, error) {
			return nil, nil
		})
		ev := NewDeliberativeEvaluator(DeliberativeConfig{
			OfflineSearch:     true,
			CandidateProvider: provider,
		})
		b, err := ev.Evaluate(context.Background(), snap)
		if err != nil {
			t.Fatalf("Evaluate 0 candidates: %v", err)
		}
		assertAllEightValid(t, b)
		if b.Deliberation.Depth != 1 {
			t.Fatalf("0 candidates must stop at Depth=1, got %+v", b.Deliberation)
		}
	})

	t.Run("halts_on_explicit_pass_budget_and_deadline", func(t *testing.T) {
		provider := OfflineCandidateProviderFunc(func(context.Context, contract.DecisionSnapshot, contract.DecisionBatch) ([]DeliberationCandidate, error) {
			cands := make([]DeliberationCandidate, 8)
			for i := range cands {
				cands[i] = makeDistinctCandidate(i+1, float64(i+1))
			}
			return cands, nil
		})
		evBudget := NewDeliberativeEvaluator(DeliberativeConfig{
			OfflineSearch:     true,
			MaxDepth:          10,
			MaxPassBudget:     4,
			ChallengeDeadline: 200 * time.Millisecond,
			CandidateProvider: provider,
		})
		bBud, err := evBudget.Evaluate(context.Background(), snap)
		if err != nil {
			t.Fatalf("Evaluate budget cap: %v", err)
		}
		assertAllEightValid(t, bBud)
		if bBud.Deliberation.Depth != 4 || bBud.Deliberation.StoppedBecause != string(contract.DeliberationStopBudget) {
			t.Fatalf("expected Depth=4 stop_budget, got %+v", bBud.Deliberation)
		}

		var slowCalls, secondCalls atomic.Int64
		slowProvider := OfflineCandidateProviderFunc(func(context.Context, contract.DecisionSnapshot, contract.DecisionBatch) ([]DeliberationCandidate, error) {
			c1 := makeDistinctCandidate(1, 50.0)
			orig := c1.Build
			c1.Build = func(ctx context.Context, s contract.DecisionSnapshot, b contract.DecisionBatch) (contract.DecisionBatch, error) {
				slowCalls.Add(1)
				// Ignore ctx and return a valid higher-scoring result AFTER cCtx expires.
				time.Sleep(35 * time.Millisecond)
				return orig(ctx, s, b)
			}
			c2 := makeDistinctCandidate(2, 100.0)
			orig2 := c2.Build
			c2.Build = func(ctx context.Context, s contract.DecisionSnapshot, b contract.DecisionBatch) (contract.DecisionBatch, error) {
				secondCalls.Add(1)
				return orig2(ctx, s, b)
			}
			return []DeliberationCandidate{c1, c2}, nil
		})
		evDead := NewDeliberativeEvaluator(DeliberativeConfig{
			OfflineSearch:     true,
			ChallengeDeadline: 20 * time.Millisecond,
			CandidateProvider: slowProvider,
		})
		bDead, err := evDead.Evaluate(context.Background(), snap)
		if err != nil {
			t.Fatalf("Evaluate deadline halt: %v", err)
		}
		assertAllEightValid(t, bDead)
		if bDead.Deliberation.Depth != 2 || bDead.Deliberation.StoppedBecause != string(contract.DeliberationStopDeadline) {
			t.Fatalf("expected Depth=2 stop_deadline, got %+v", bDead.Deliberation)
		}
		if bDead.Deliberation.ChallengeChanged || !bDead.Deliberation.RevertedToRule {
			t.Fatalf("expired higher-scoring candidate must NEVER be accepted: %+v", bDead.Deliberation)
		}
		for _, ref := range bDead.Dispositions.Progress.EvidenceRefs {
			if ref.Kind == "offline_probe" {
				t.Fatalf("expired candidate evidence leaked into committed batch: %+v", ref)
			}
		}
		if slowCalls.Load() != 1 || secondCalls.Load() != 0 {
			t.Fatalf("unexpected build counts on deadline expiry: slow=%d second=%d", slowCalls.Load(), secondCalls.Load())
		}

		// Valid first candidate followed by an expired higher-scoring second candidate
		// must keep the first candidate and reject the expired one.
		var firstOkCalls, expiredHighCalls atomic.Int64
		mixedDeadProvider := OfflineCandidateProviderFunc(func(context.Context, contract.DecisionSnapshot, contract.DecisionBatch) ([]DeliberationCandidate, error) {
			c1 := makeDistinctCandidate(1, 5.0)
			orig1 := c1.Build
			c1.Build = func(ctx context.Context, s contract.DecisionSnapshot, b contract.DecisionBatch) (contract.DecisionBatch, error) {
				firstOkCalls.Add(1)
				return orig1(ctx, s, b)
			}
			c2 := makeDistinctCandidate(2, 999.0)
			orig2 := c2.Build
			c2.Build = func(ctx context.Context, s contract.DecisionSnapshot, b contract.DecisionBatch) (contract.DecisionBatch, error) {
				expiredHighCalls.Add(1)
				time.Sleep(40 * time.Millisecond)
				return orig2(ctx, s, b)
			}
			return []DeliberationCandidate{c1, c2}, nil
		})
		evMixedDead := NewDeliberativeEvaluator(DeliberativeConfig{
			OfflineSearch:     true,
			ChallengeDeadline: 25 * time.Millisecond,
			CandidateProvider: mixedDeadProvider,
		})
		bMixedDead, err := evMixedDead.Evaluate(context.Background(), snap)
		if err != nil {
			t.Fatalf("Evaluate mixed deadline: %v", err)
		}
		assertAllEightValid(t, bMixedDead)
		if bMixedDead.Deliberation.Depth != 3 || bMixedDead.Deliberation.StoppedBecause != string(contract.DeliberationStopDeadline) || !bMixedDead.Deliberation.ChallengeChanged {
			t.Fatalf("expected Depth=3 stop_deadline with c1 retained, got %+v", bMixedDead.Deliberation)
		}
		hasAlt1, hasAlt2 := false, false
		for _, ref := range bMixedDead.Dispositions.Progress.EvidenceRefs {
			if ref.RefID == "alt-01" {
				hasAlt1 = true
			}
			if ref.RefID == "alt-02" {
				hasAlt2 = true
			}
		}
		if !hasAlt1 || hasAlt2 {
			t.Fatalf("expected alt-01 retained and expired higher-scoring alt-02 rejected, got refs=%+v", bMixedDead.Dispositions.Progress.EvidenceRefs)
		}
		if firstOkCalls.Load() != 1 || expiredHighCalls.Load() != 1 {
			t.Fatalf("unexpected mixed deadline call counts: c1=%d c2=%d", firstOkCalls.Load(), expiredHighCalls.Load())
		}
	})

	t.Run("charges_errors_and_invalid_batches_against_budget_and_ten_cap", func(t *testing.T) {
		// 1. MaxPassBudget=2 with distinct evidence refs and first builder returning error:
		// second builder MUST NOT be called (proposal + 1 failed attempt = 2).
		var errBuildCalls [2]atomic.Int64
		errProvider := OfflineCandidateProviderFunc(func(context.Context, contract.DecisionSnapshot, contract.DecisionBatch) ([]DeliberationCandidate, error) {
			return []DeliberationCandidate{
				{
					QuestionKind:   "failing_cand_1",
					NewEvidenceRef: "ev:err-1",
					ScoreDelta:     10.0,
					Build: func(context.Context, contract.DecisionSnapshot, contract.DecisionBatch) (contract.DecisionBatch, error) {
						errBuildCalls[0].Add(1)
						return contract.DecisionBatch{}, errors.New("builder failure")
					},
				},
				{
					QuestionKind:   "valid_cand_2",
					NewEvidenceRef: "ev:ok-2",
					ScoreDelta:     20.0,
					Build: func(ctx context.Context, s contract.DecisionSnapshot, b contract.DecisionBatch) (contract.DecisionBatch, error) {
						errBuildCalls[1].Add(1)
						return makeDistinctCandidate(2, 20.0).Build(ctx, s, b)
					},
				},
			}, nil
		})
		evErrBudget := NewDeliberativeEvaluator(DeliberativeConfig{
			OfflineSearch:     true,
			MaxDepth:          10,
			MaxPassBudget:     2,
			ChallengeDeadline: 200 * time.Millisecond,
			CandidateProvider: errProvider,
		})
		bErr, err := evErrBudget.Evaluate(context.Background(), snap)
		if err != nil {
			t.Fatalf("Evaluate error budget: %v", err)
		}
		assertAllEightValid(t, bErr)
		if errBuildCalls[0].Load() != 1 || errBuildCalls[1].Load() != 0 {
			t.Fatalf("MaxPassBudget=2 must halt after proposal + 1 error attempt; spy calls=%d,%d",
				errBuildCalls[0].Load(), errBuildCalls[1].Load())
		}
		if bErr.Deliberation.Depth != 2 || bErr.Deliberation.StoppedBecause != string(contract.DeliberationStopBudget) || !bErr.Deliberation.RevertedToRule || bErr.Deliberation.ChallengeChanged {
			t.Fatalf("unexpected deliberation summary on error budget exhaust: %+v", bErr.Deliberation)
		}

		// 2. MaxPassBudget=2 with first builder returning an invalid batch:
		// second builder MUST NOT be called.
		var invBuildCalls [2]atomic.Int64
		invProvider := OfflineCandidateProviderFunc(func(context.Context, contract.DecisionSnapshot, contract.DecisionBatch) ([]DeliberationCandidate, error) {
			return []DeliberationCandidate{
				{
					QuestionKind:   "invalid_cand_1",
					NewEvidenceRef: "ev:inv-1",
					ScoreDelta:     10.0,
					Build: func(_ context.Context, _ contract.DecisionSnapshot, b contract.DecisionBatch) (contract.DecisionBatch, error) {
						invBuildCalls[0].Add(1)
						cp := cloneBatch(b)
						cp.TargetActive = -1 // fails DecisionBatch.Validate()
						return cp, nil
					},
				},
				{
					QuestionKind:   "valid_cand_2",
					NewEvidenceRef: "ev:ok-2",
					ScoreDelta:     20.0,
					Build: func(ctx context.Context, s contract.DecisionSnapshot, b contract.DecisionBatch) (contract.DecisionBatch, error) {
						invBuildCalls[1].Add(1)
						return makeDistinctCandidate(2, 20.0).Build(ctx, s, b)
					},
				},
			}, nil
		})
		evInvBudget := NewDeliberativeEvaluator(DeliberativeConfig{
			OfflineSearch:     true,
			MaxDepth:          10,
			MaxPassBudget:     2,
			ChallengeDeadline: 200 * time.Millisecond,
			CandidateProvider: invProvider,
		})
		bInv, err := evInvBudget.Evaluate(context.Background(), snap)
		if err != nil {
			t.Fatalf("Evaluate invalid budget: %v", err)
		}
		assertAllEightValid(t, bInv)
		if invBuildCalls[0].Load() != 1 || invBuildCalls[1].Load() != 0 {
			t.Fatalf("MaxPassBudget=2 must halt after proposal + 1 invalid attempt; spy calls=%d,%d",
				invBuildCalls[0].Load(), invBuildCalls[1].Load())
		}
		if bInv.Deliberation.Depth != 2 || bInv.Deliberation.StoppedBecause != string(contract.DeliberationStopBudget) || !bInv.Deliberation.RevertedToRule {
			t.Fatalf("unexpected deliberation summary on invalid budget exhaust: %+v", bInv.Deliberation)
		}

		// 3. 15 invalid/erroring candidates + valid ones after index 9 must NEVER
		// exceed 9 candidate builds (1 propose + 9 attempts = MaxOfflineDeliberationDepth 10).
		var totalSpyCalls atomic.Int64
		var beyondCapCalls atomic.Int64
		manyInvalidProvider := OfflineCandidateProviderFunc(func(context.Context, contract.DecisionSnapshot, contract.DecisionBatch) ([]DeliberationCandidate, error) {
			cands := make([]DeliberationCandidate, 15)
			for i := 0; i < 15; i++ {
				idx := i
				cands[i] = DeliberationCandidate{
					QuestionKind:   fmt.Sprintf("bad_cand_%d", idx),
					NewEvidenceRef: fmt.Sprintf("ev:bad-%d", idx),
					ScoreDelta:     float64(idx + 1),
					Build: func(ctx context.Context, s contract.DecisionSnapshot, b contract.DecisionBatch) (contract.DecisionBatch, error) {
						totalSpyCalls.Add(1)
						if idx >= MaxOfflineDeliberationDepth-1 {
							beyondCapCalls.Add(1)
						}
						if idx%2 == 0 {
							return contract.DecisionBatch{}, errors.New("candidate error")
						}
						cp := cloneBatch(b)
						cp.SnapshotDigest = "not-valid-hex" // invalid batch
						return cp, nil
					},
				}
			}
			return cands, nil
		})
		evCap := NewDeliberativeEvaluator(DeliberativeConfig{
			OfflineSearch:     true,
			MaxDepth:          MaxOfflineDeliberationDepth,
			ChallengeDeadline: 200 * time.Millisecond,
			CandidateProvider: manyInvalidProvider,
		})
		bCap, err := evCap.Evaluate(context.Background(), snap)
		if err != nil {
			t.Fatalf("Evaluate 15 invalid cap: %v", err)
		}
		assertAllEightValid(t, bCap)
		if totalSpyCalls.Load() != MaxOfflineDeliberationDepth-1 || beyondCapCalls.Load() != 0 {
			t.Fatalf("invalid/erroring candidates exceeded 10-pass cap: totalBuilds=%d beyondCap=%d",
				totalSpyCalls.Load(), beyondCapCalls.Load())
		}
		if bCap.Deliberation.Depth != MaxOfflineDeliberationDepth || bCap.Deliberation.StoppedBecause != string(contract.DeliberationStopMaxDepth) || !bCap.Deliberation.RevertedToRule {
			t.Fatalf("unexpected deliberation summary on 15-invalid cap: %+v", bCap.Deliberation)
		}
	})
}

func TestCogitamusStarterMemoriaFailClosedAndStrictEvidenceSeparation(t *testing.T) {
	fixtures := loadFixturesOrFail(t)
	baseSnap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	// Timestamp inside starter_bundle_v1.json validity window (created 1797724800, expires 1805500800).
	validNow := time.Unix(1797910700, 0).UTC()
	baseSnap.ObservedAt = validNow

	embedded, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatalf("LoadEmbeddedStarterBundle: %v", err)
	}

	baselineEval := NewCogitamusEvaluator(CogitamusConfig{})
	baselineBatch, err := baselineEval.Evaluate(context.Background(), baseSnap)
	if err != nil {
		t.Fatalf("baseline Evaluate: %v", err)
	}

	t.Run("embedded_active_and_strict_local_evidence_separation", func(t *testing.T) {
		// Cold start with MaxPriorWeight (24.0): LocalEvidenceCount MUST remain 0,
		// and MeetsMinEvidence(24) MUST be false!
		maxCfg := startermemoria.DefaultBlendConfig()
		maxCfg.PriorWeight = startermemoria.MaxPriorWeight

		evCold := NewCogitamusEvaluator(CogitamusConfig{
			StarterBundle:      embedded,
			StarterBlendConfig: &maxCfg,
		})
		bCold, err := evCold.Evaluate(context.Background(), baseSnap)
		if err != nil {
			t.Fatalf("Evaluate with embedded starter: %v", err)
		}
		assertAllEightValid(t, bCold)
		advCold := evCold.EvaluateStarterAdvisory(baseSnap, validNow)
		if !advCold.Active || advCold.Abstained || !advCold.TaperCache.UsedStarter {
			t.Fatalf("expected active embedded starter advisory, got %+v", advCold)
		}
		if advCold.TaperCache.LocalEvidenceCount != 0 || advCold.TaperCache.MeetsMinEvidence(24) {
			t.Fatalf("starter PriorWeight must NEVER inflate LocalEvidenceCount: count=%d meets24=%v",
				advCold.TaperCache.LocalEvidenceCount, advCold.TaperCache.MeetsMinEvidence(24))
		}
		if m := evCold.Metrics(); m.StarterUsedCount != 1 || m.StarterAbstainCount != 0 || m.ExtraProviderCalls != 0 {
			t.Fatalf("unexpected starter metrics: %+v", m)
		}

		// 23 local observations + PriorWeight=24 still fails MeetsMinEvidence(24);
		// 24 local observations passes MeetsMinEvidence(24).
		ev23 := NewCogitamusEvaluator(CogitamusConfig{
			StarterBundle:      embedded,
			StarterBlendConfig: &maxCfg,
			StarterLocalCounts: func(_ contract.DecisionSnapshot, spec startermemoria.SpecialistID, _ int) []float64 {
				if spec == startermemoria.SpecialistDuration {
					return []float64{10, 8, 5}
				}
				return []float64{11, 12} // sum = 23
			},
		})
		adv23 := ev23.EvaluateStarterAdvisory(baseSnap, validNow)
		if adv23.TaperCache.LocalEvidenceCount != 23 || adv23.TaperCache.MeetsMinEvidence(24) {
			t.Fatalf("23 local obs must NOT meet min evidence 24: %+v", adv23.TaperCache)
		}

		ev24 := NewCogitamusEvaluator(CogitamusConfig{
			StarterBundle:      embedded,
			StarterBlendConfig: &maxCfg,
			StarterLocalCounts: func(_ contract.DecisionSnapshot, spec startermemoria.SpecialistID, _ int) []float64 {
				if spec == startermemoria.SpecialistDuration {
					return []float64{10, 8, 6}
				}
				return []float64{12, 12} // sum = 24
			},
		})
		adv24 := ev24.EvaluateStarterAdvisory(baseSnap, validNow)
		if adv24.TaperCache.LocalEvidenceCount != 24 || !adv24.TaperCache.MeetsMinEvidence(24) {
			t.Fatalf("24 real local obs must meet min evidence 24: %+v", adv24.TaperCache)
		}
	})

	t.Run("all_six_fail_closed_abstention_reasons_match_baseline", func(t *testing.T) {
		// Build an Ed25519 key pair for signed replacement tests.
		seed := make([]byte, ed25519.SeedSize)
		for i := range seed {
			seed[i] = byte(17 + i)
		}
		priv := ed25519.NewKeyFromSeed(seed)
		pub := priv.Public().(ed25519.PublicKey)

		tampered := *embedded
		tampered.TaperCache[0] = [2]float64{0.99, 0.01} // mutated without digest update

		untrustedRep := *embedded
		untrustedRep.Source = startermemoria.SourceSignedLocal
		if err := untrustedRep.Sign(priv, "k1"); err != nil {
			t.Fatalf("Sign untrustedRep: %v", err)
		}

		tiedRep := *embedded
		tiedRep.Source = startermemoria.SourceSignedLocal
		for i := range tiedRep.TaperCache {
			tiedRep.TaperCache[i] = [2]float64{0.5, 0.5}
		}
		if err := tiedRep.Sign(priv, "k1"); err != nil {
			t.Fatalf("Sign tiedRep: %v", err)
		}
		trustedCfg := startermemoria.DefaultBlendConfig()
		trustedCfg.Trust = startermemoria.TrustAnchor{
			TrustedKeys: map[string]ed25519.PublicKey{"k1": pub},
		}

		wrongEnv := startermemoria.DefaultCompatEnv()
		wrongEnv.ProtocolFamily = "other-protocol-v9"

		expiredSnap := baseSnap.Clone()
		expiredSnap.ObservedAt = time.Unix(embedded.ExpiresAtUnix+3600, 0).UTC()

		cases := []struct {
			name       string
			snap       contract.DecisionSnapshot
			cfg        CogitamusConfig
			wantReason startermemoria.AbstainReason
		}{
			{
				name:       "nil_bundle_digest_mismatch",
				snap:       baseSnap,
				cfg:        CogitamusConfig{StarterEnabled: true, StarterBundle: nil},
				wantReason: startermemoria.AbstainDigestMismatch,
			},
			{
				name:       "tampered_bundle_digest_mismatch",
				snap:       baseSnap,
				cfg:        CogitamusConfig{StarterBundle: &tampered},
				wantReason: startermemoria.AbstainDigestMismatch,
			},
			{
				name: "bad_local_arity_schema_mismatch",
				snap: baseSnap,
				cfg: CogitamusConfig{
					StarterBundle: embedded,
					StarterLocalCounts: func(contract.DecisionSnapshot, startermemoria.SpecialistID, int) []float64 {
						return []float64{1, 2, 3, 4} // wrong arity for all specialists
					},
				},
				wantReason: startermemoria.AbstainSchemaMismatch,
			},
			{
				name:       "untrusted_replacement_without_anchor",
				snap:       baseSnap,
				cfg:        CogitamusConfig{StarterBundle: &untrustedRep},
				wantReason: startermemoria.AbstainUntrustedSource,
			},
			{
				name:       "env_mismatch",
				snap:       baseSnap,
				cfg:        CogitamusConfig{StarterBundle: embedded, StarterEnv: &wrongEnv},
				wantReason: startermemoria.AbstainEnvMismatch,
			},
			{
				name:       "expired_or_stale",
				snap:       expiredSnap,
				cfg:        CogitamusConfig{StarterBundle: embedded},
				wantReason: startermemoria.AbstainExpiredOrStale,
			},
			{
				name:       "tied_posterior",
				snap:       baseSnap,
				cfg:        CogitamusConfig{StarterBundle: &tiedRep, StarterBlendConfig: &trustedCfg},
				wantReason: startermemoria.AbstainTiedPosterior,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				ev := NewCogitamusEvaluator(tc.cfg)
				b, err := ev.Evaluate(context.Background(), tc.snap)
				if err != nil {
					t.Fatalf("Evaluate %s: %v", tc.name, err)
				}
				assertAllEightValid(t, b)
				adv := ev.EvaluateStarterAdvisory(tc.snap, tc.snap.ObservedAt)
				if !adv.Abstained || adv.Active || adv.AbstainReason != tc.wantReason {
					t.Fatalf("%s: got abstained=%v active=%v reason=%q, want reason=%q",
						tc.name, adv.Abstained, adv.Active, adv.AbstainReason, tc.wantReason)
				}
				if b.TargetActive != baselineBatch.TargetActive || len(b.Actions) != len(baselineBatch.Actions) {
					t.Fatalf("%s: abstained starter altered live decision: target=%d/%d actions=%d/%d",
						tc.name, b.TargetActive, baselineBatch.TargetActive, len(b.Actions), len(baselineBatch.Actions))
				}
				if ev.Metrics().StarterAbstainCount != 1 || ev.Metrics().StarterUsedCount != 0 {
					t.Fatalf("%s: unexpected metrics %+v", tc.name, ev.Metrics())
				}
			})
		}
	})

	t.Run("signed_replacement_zero_authority_never_overrides_pins_or_cordon", func(t *testing.T) {
		seed := make([]byte, ed25519.SeedSize)
		for i := range seed {
			seed[i] = byte(42 + i)
		}
		priv := ed25519.NewKeyFromSeed(seed)
		pub := priv.Public().(ed25519.PublicKey)

		rep := *embedded
		rep.Source = startermemoria.SourceSignedLocal
		for i := range rep.TaperCache {
			rep.TaperCache[i] = [2]float64{0.99, 0.01} // extreme taper suggestion
		}
		if err := rep.Sign(priv, "signed-k1"); err != nil {
			t.Fatalf("Sign: %v", err)
		}
		blendCfg := startermemoria.DefaultBlendConfig()
		blendCfg.Trust = startermemoria.TrustAnchor{
			TrustedKeys: map[string]ed25519.PublicKey{"signed-k1": pub},
		}

		ev := NewCogitamusEvaluator(CogitamusConfig{
			StarterBundle:      &rep,
			StarterBlendConfig: &blendCfg,
		})

		// Explicit model pins MUST remain protected even with tight quota + extreme starter prior.
		sPinned := baseSnap.Clone()
		sPinned.Frontier.ReadyTasks = nil
		sPinned.Quota = contract.QuotaSnapshot{QuotaRev: 2, BudgetRemainingPct: 15, QuotaRemainingPct: 15, PinnedMembers: []string{"worker-01"}}
		for i := range sPinned.Frontier.ActiveLeases {
			sPinned.Frontier.ActiveLeases[i].ModelPinned = true
		}
		bPinned, err := ev.Evaluate(context.Background(), sPinned)
		if err != nil {
			t.Fatalf("Evaluate pinned: %v", err)
		}
		assertAllEightValid(t, bPinned)
		if bPinned.Dispositions.Models.Reason != contract.ReasonPinProtected {
			t.Fatalf("starter prior must never override PinProtected, got %+v", bPinned.Dispositions.Models)
		}
		for _, a := range bPinned.Actions {
			if a.Kind == contract.ActionTaperModel {
				t.Fatalf("starter prior bypassed PinProtected: %+v", a)
			}
		}
		if ev.Metrics().StarterUsedCount != 1 {
			t.Fatalf("expected signed trusted replacement active, got metrics %+v", ev.Metrics())
		}
	})
}

// TestDeliberativeCommitVisibilityBoundaryInterruption verifies the state
// visibility invariant on BOTH sides of CommitCoordinator's atomic visibility
// point when running DeliberativeEvaluator (Propose -> Challenge -> Single Commit):
//   - Interruption BEFORE visibility point leaves zero pending launches and
//     unchanged revisions; retry executes cleanly once.
//   - Interruption AFTER visibility point (lost reply) leaves durable state
//     visible; retry recovers idempotently with zero duplicate probe calls and
//     zero duplicate launches, converging to one identical final state.
func TestDeliberativeCommitVisibilityBoundaryInterruption(t *testing.T) {
	fixtures := loadFixturesOrFail(t)
	s := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	s.SnapshotID = "snap-vis-delib"
	s.TriggerEventID = "ev-vis-delib"
	s.Workforce.Active = 2
	s.Workforce.Desired = 2
	s.Workforce.Admitted = 2
	s.Workforce.Parked = 2
	s.Workforce.AdditionalOpenings = 4
	s.Workforce.MaxMemberSlots = 8
	s.Frontier.ActiveLeases = s.Frontier.ActiveLeases[:2]
	s.Frontier.ReadyTasks = []contract.ReadyTaskView{
		{TaskName: "t_a", Generation: 1, RequiredRole: contract.RoleWorker, ProfileID: "profile-std-1c2g", Vector: contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 2048}},
		{TaskName: "t_b", Generation: 1, RequiredRole: contract.RoleWorker, ProfileID: "profile-std-1c2g", Vector: contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 2048}},
	}
	s.TaskGenerations = map[string]uint64{"t_a": 1, "t_b": 1}

	errCrash := errors.New("simulated crash at visibility boundary")
	mkProber := func() *stubEligibilityProber {
		return &stubEligibilityProber{
			fn: func(context.Context, contract.DecisionSnapshot, []string) ([]contract.CandidateEligibility, error) {
				return []contract.CandidateEligibility{
					{TaskName: "t_a", TaskGen: 1, EligibleWorkers: []string{"w1"}},
					{TaskName: "t_b", TaskGen: 1, RaceWonElsewhere: true},
				}, nil
			},
		}
	}
	mkIndex := func(t *testing.T) *FrontierIndex {
		t.Helper()
		idx := NewFrontierIndex()
		if err := idx.SeedFromSnapshot(s); err != nil {
			t.Fatalf("SeedFromSnapshot: %v", err)
		}
		if err := idx.RecordWakeOutcome(s.SwarmID, s.PlanHead, map[string]uint64{"t_a": 1, "t_b": 1}, contract.ActionResult{
			DecisionID:         "dec-zero",
			ActionID:           "wake-zero",
			Status:             contract.ApplyApplied,
			Reason:             contract.ReasonOK,
			ActualClaimedCount: contract.ClaimCountPtr(0),
			ZeroClaimNoOp:      true,
			RecordedAt:         s.ObservedAt,
		}); err != nil {
			t.Fatalf("RecordWakeOutcome: %v", err)
		}
		return idx
	}

	// Side 1: Crash BEFORE visibility boundary.
	idxBefore := mkIndex(t)
	proberBefore := mkProber()
	evBefore := NewDeliberativeEvaluator(DeliberativeConfig{Index: idxBefore, Prober: proberBefore, ChallengeDeadline: 50 * time.Millisecond})
	coordBefore := NewCommitCoordinator(idxBefore, evBefore, nil)

	if _, err := coordBefore.EvaluateAndCommit(context.Background(), s, CommitHooks{
		BeforeVisible: func(contract.DecisionBatch) error { return errCrash },
	}); !errors.Is(err, errCrash) {
		t.Fatalf("expected pre-visibility crash, got %v", err)
	}
	stPre, _ := idxBefore.Summary(s.SwarmID)
	if stPre.PendingLaunches != 0 || stPre.LiveRevisions.WorkforceRev != s.WorkforceRev {
		t.Fatalf("pre-visibility crash leaked state: %+v", stPre)
	}
	resBefore, err := coordBefore.EvaluateAndCommit(context.Background(), s, CommitHooks{})
	if err != nil || resBefore.Status != CommitCommitted || resBefore.Record.PendingAdded != 1 {
		t.Fatalf("retry after pre-visibility crash failed: res=%+v err=%v", resBefore, err)
	}

	// Side 2: Crash AFTER visibility boundary (lost reply).
	idxAfter := mkIndex(t)
	proberAfter := mkProber()
	evAfter := NewDeliberativeEvaluator(DeliberativeConfig{Index: idxAfter, Prober: proberAfter, ChallengeDeadline: 50 * time.Millisecond})
	coordAfter := NewCommitCoordinator(idxAfter, evAfter, nil)

	if _, err := coordAfter.EvaluateAndCommit(context.Background(), s, CommitHooks{
		AfterVisible: func(CommittedDecisionRecord) error { return errCrash },
	}); !errors.Is(err, errCrash) {
		t.Fatalf("expected post-visibility crash, got %v", err)
	}
	probesAtCrash := proberAfter.calls.Load()
	if probesAtCrash != 1 {
		t.Fatalf("expected 1 probe call before lost reply, got %d", probesAtCrash)
	}
	resAfter, err := coordAfter.EvaluateAndCommit(context.Background(), s, CommitHooks{})
	if err != nil || resAfter.Status != CommitRecoveredIdempotent {
		t.Fatalf("post-visibility recovery failed: res=%+v err=%v", resAfter, err)
	}
	if proberAfter.calls.Load() != probesAtCrash {
		t.Fatalf("idempotent recovery must not re-run probe: got %d want %d", proberAfter.calls.Load(), probesAtCrash)
	}

	// Verify BOTH sides converged to one identical consistent state.
	finalBefore, _ := idxBefore.Summary(s.SwarmID)
	finalAfter, _ := idxAfter.Summary(s.SwarmID)
	if resBefore.Record.DecisionID != resAfter.Record.DecisionID ||
		resBefore.Record.PendingAdded != resAfter.Record.PendingAdded ||
		finalBefore.PendingLaunches != 1 || finalAfter.PendingLaunches != 1 ||
		finalBefore.LiveRevisions.WorkforceRev != finalAfter.LiveRevisions.WorkforceRev ||
		resAfter.Record.Batch.Deliberation == nil || !resAfter.Record.Batch.Deliberation.ChallengeChanged {
		t.Fatalf("recovery divergence:\nbefore=%+v (%+v)\nafter=%+v (%+v)",
			finalBefore, resBefore.Record.Batch.Deliberation, finalAfter, resAfter.Record.Batch.Deliberation)
	}
}

func TestDeliberativeConcurrentRaceSafety(t *testing.T) {
	fixtures := loadFixturesOrFail(t)
	base := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	base.ObservedAt = time.Unix(1797910700, 0).UTC()

	embedded, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatalf("LoadEmbeddedStarterBundle: %v", err)
	}
	idx := NewFrontierIndex()
	if err := idx.SeedFromSnapshot(base); err != nil {
		t.Fatalf("SeedFromSnapshot: %v", err)
	}

	prober := &stubEligibilityProber{
		fn: func(_ context.Context, _ contract.DecisionSnapshot, taskNames []string) ([]contract.CandidateEligibility, error) {
			out := make([]contract.CandidateEligibility, 0, len(taskNames))
			for i, tn := range taskNames {
				if i%2 == 0 {
					out = append(out, contract.CandidateEligibility{TaskName: tn, TaskGen: 1, EligibleWorkers: []string{"w1"}})
				} else {
					out = append(out, contract.CandidateEligibility{
						TaskName:      tn,
						TaskGen:       1,
						RejectedPairs: []contract.PairRejection{{TaskName: tn, MemberName: "w1", Reason: contract.EligibilityRejectRoleMismatch}},
					})
				}
			}
			return out, nil
		},
	}

	ev := NewDeliberativeEvaluator(DeliberativeConfig{
		Index:             idx,
		Prober:            prober,
		ChallengeDeadline: 200 * time.Millisecond,
		Cogitamus: CogitamusConfig{
			Config:           Config{Index: idx},
			StarterBundle:    embedded,
			InferenceTimeout: 100 * time.Millisecond,
		},
	})

	const goroutines = 12
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < 5; iter++ {
				s := base.Clone()
				s.SnapshotID = fmt.Sprintf("snap-conc-%d-%d", id, iter)
				s.TriggerEventID = fmt.Sprintf("ev-conc-%d-%d", id, iter)
				s.Frontier.ReadyTasks = s.Frontier.ReadyTasks[:2]
				s.Workforce.Parked = 2

				if iter%2 == 0 {
					_ = idx.RecordWakeOutcome(s.SwarmID, s.PlanHead, map[string]uint64{
						s.Frontier.ReadyTasks[0].TaskName: 1,
						s.Frontier.ReadyTasks[1].TaskName: 1,
					}, contract.ActionResult{
						DecisionID:         fmt.Sprintf("dec-%d-%d", id, iter),
						ActionID:           fmt.Sprintf("act-%d-%d", id, iter),
						Status:             contract.ApplyApplied,
						Reason:             contract.ReasonOK,
						ActualClaimedCount: contract.ClaimCountPtr(0),
						ZeroClaimNoOp:      true,
						RecordedAt:         s.ObservedAt,
					})
				} else {
					_, _ = idx.ObserveTurn(makeDelibTurnEvent(
						s.SwarmID,
						fmt.Sprintf("ev-obs-%d-%d", id, iter),
						uint64(id*10+iter+1),
						contract.RuntimeCodex,
						contract.RoleWorker,
						contract.PhasePostTurn,
						s.ObservedAt,
						&contract.CogitoObservation{Blocker: contract.BlockerNone},
					))
				}

				b, err := ev.Evaluate(context.Background(), s)
				if err != nil {
					t.Errorf("goroutine %d iter %d Evaluate: %v", id, iter, err)
					return
				}
				if err := b.Validate(); err != nil {
					t.Errorf("goroutine %d iter %d invalid batch: %v", id, iter, err)
					return
				}
				if b.Deliberation == nil {
					t.Errorf("goroutine %d iter %d missing DeliberationSummary", id, iter)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	if m := ev.Metrics(); m.ExtraProviderCalls != 0 || m.TotalEvaluations != goroutines*5 {
		t.Fatalf("unexpected concurrent metrics: %+v", m)
	}
}

// TestDeliberativeHotPathLatencyBudget65Active verifies Criterion 5:
// non-race 65-active hot-path latency target p95 <= 5ms for DeliberativeEvaluator
// (both default fast-path and with verified embedded Starter Memoria enabled).
func TestDeliberativeHotPathLatencyBudget65Active(t *testing.T) {
	fixtures := loadFixturesOrFail(t)
	snap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	snap.ObservedAt = time.Unix(1797910700, 0).UTC()
	snap.Workforce.Desired = 65
	snap.Workforce.Admitted = 65
	snap.Workforce.Active = 65
	snap.Workforce.MaxMemberSlots = 128
	snap.Workforce.AdditionalOpenings = 60
	snap.Frontier.ActiveLeases = make([]contract.ActiveLeaseView, 65)
	for i := 0; i < 65; i++ {
		snap.Frontier.ActiveLeases[i] = contract.ActiveLeaseView{
			TaskName:   fmt.Sprintf("active_%02d", i+1),
			Generation: 1,
			MemberName: fmt.Sprintf("worker-%02d", i+1),
			MemberRole: contract.RoleWorker,
			Elapsed:    10 * time.Second,
		}
	}

	embedded, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatalf("LoadEmbeddedStarterBundle: %v", err)
	}

	modes := []struct {
		name   string
		bundle *startermemoria.StarterBundle
	}{
		{name: "deliberative_fast_path", bundle: nil},
		{name: "deliberative_with_starter_memoria", bundle: embedded},
	}

	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			cogCfg := CogitamusConfig{StarterBundle: mode.bundle}
			maxP95 := 5 * time.Millisecond
			if raceDetectorEnabled {
				cogCfg.InferenceTimeout = 50 * time.Millisecond
				maxP95 = 150 * time.Millisecond
			}
			prober := &stubEligibilityProber{}
			ev := NewDeliberativeEvaluator(DeliberativeConfig{
				Prober:    prober,
				Cogitamus: cogCfg,
			})

			// Warmup one call outside sample window.
			if _, err := ev.Evaluate(context.Background(), snap.Clone()); err != nil {
				t.Fatalf("warmup Evaluate: %v", err)
			}

			const samples = 100
			latencies := make([]time.Duration, samples)
			for i := 0; i < samples; i++ {
				s := snap.Clone()
				s.SnapshotID = fmt.Sprintf("snap-delib-lat-%03d", i)
				s.TriggerEventID = fmt.Sprintf("ev-delib-lat-%03d", i)
				t0 := time.Now()
				b, err := ev.Evaluate(context.Background(), s)
				latencies[i] = time.Since(t0)
				if err != nil {
					t.Fatalf("Evaluate[%d]: %v", i, err)
				}
				if b.Fallback {
					t.Fatalf("unexpected fallback at sample %d: %s", i, b.FallbackReason)
				}
				if b.Deliberation == nil || b.Deliberation.Depth != 1 {
					t.Fatalf("expected 1-pass fast path on healthy 65-active turn, got %+v", b.Deliberation)
				}
			}

			slices.Sort(latencies)
			p50 := percentileDuration(latencies, 50)
			p95 := percentileDuration(latencies, 95)
			p99 := percentileDuration(latencies, 99)
			t.Logf("%s 65-active latency (n=%d, race=%t): p50=%s p95=%s p99=%s",
				mode.name, samples, raceDetectorEnabled, p50, p95, p99)

			if prober.calls.Load() != 0 {
				t.Fatalf("healthy 65-active hot path invoked %d probes, want 0", prober.calls.Load())
			}
			if p95 > maxP95 {
				t.Fatalf("p95 latency %s exceeded target %s", p95, maxP95)
			}
		})
	}
}
