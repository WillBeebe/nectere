package collective

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

type stubInferenceModel struct {
	version string
	fn      func(ctx context.Context, f CollectiveFeatures) (InferenceAdvice, error)
}

func (s stubInferenceModel) ModelVersion() string { return s.version }
func (s stubInferenceModel) Infer(ctx context.Context, f CollectiveFeatures) (InferenceAdvice, error) {
	return s.fn(ctx, f)
}

func TestDegradedInferenceFallbackModes(t *testing.T) {
	fixtures := loadFixturesOrFail(t)
	snapMixed := fixtures.FivePlusSixty.Cases[1].Snapshot // 19 workers + 6 reviews

	// Provide a valid split candidate to prove degraded fallback STRIPS graph splits
	// while preserving valid ready-task and independent review dispatch!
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

	faultCases := []struct {
		name  string
		model InferenceModel
	}{
		{
			name: "inference_error",
			model: stubInferenceModel{version: "fault-err/v1", fn: func(context.Context, CollectiveFeatures) (InferenceAdvice, error) {
				return InferenceAdvice{}, errors.New("corrupt checkpoint weights")
			}},
		},
		{
			name: "inference_panic_recovered",
			model: stubInferenceModel{version: "fault-panic/v1", fn: func(context.Context, CollectiveFeatures) (InferenceAdvice, error) {
				panic("unexpected matrix dimension mismatch")
			}},
		},
		{
			name: "inference_nan_confidence",
			model: stubInferenceModel{version: "fault-nan/v1", fn: func(context.Context, CollectiveFeatures) (InferenceAdvice, error) {
				return InferenceAdvice{Confidence: math.NaN()}, nil
			}},
		},
		{
			name: "inference_low_confidence",
			model: stubInferenceModel{version: "fault-low/v1", fn: func(context.Context, CollectiveFeatures) (InferenceAdvice, error) {
				return InferenceAdvice{Confidence: 0.25}, nil
			}},
		},
		{
			name: "inference_timeout_ctx_aware",
			model: stubInferenceModel{version: "fault-timeout/v1", fn: func(ctx context.Context, _ CollectiveFeatures) (InferenceAdvice, error) {
				<-ctx.Done()
				return InferenceAdvice{}, ctx.Err()
			}},
		},
		{
			name: "inference_timeout_slow_return",
			model: stubInferenceModel{version: "fault-slow/v1", fn: func(context.Context, CollectiveFeatures) (InferenceAdvice, error) {
				time.Sleep(5 * time.Millisecond)
				return InferenceAdvice{Confidence: 0.99}, nil
			}},
		},
	}

	for _, fc := range faultCases {
		t.Run(fc.name, func(t *testing.T) {
			ev := NewCogitamusEvaluator(CogitamusConfig{
				Config: Config{
					CandidateSplits: func(contract.DecisionSnapshot) []contract.SplitSpec {
						return []contract.SplitSpec{validSplit}
					},
				},
				Model:            fc.model,
				InferenceTimeout: 1 * time.Millisecond,
			})

			batch, err := ev.Evaluate(context.Background(), snapMixed)
			if err != nil {
				t.Fatalf("degraded inference must fall back cleanly, got err=%v", err)
			}
			assertAllEightValid(t, batch)
			if !batch.Fallback || batch.FallbackReason != contract.ReasonFallbackDeterministic {
				t.Fatalf("expected Fallback=true (fallback_deterministic), got fallback=%v reason=%q", batch.Fallback, batch.FallbackReason)
			}
			// Valid ready work & independent reviews must still be dispatched!
			if batch.TargetActive != 30 {
				t.Fatalf("degraded fallback must preserve valid dispatch (target=30), got %d", batch.TargetActive)
			}
			// Speculative / graph splits / settlement proposals MUST be stripped!
			for _, a := range batch.Actions {
				if a.Kind == contract.ActionSplitTask || a.Kind == contract.ActionMergeTasks ||
					a.Kind == contract.ActionProposeSettlement || a.Params.Speculation != nil {
					t.Fatalf("degraded fallback must strip %s", a.Kind)
				}
			}
			m := ev.Metrics()
			if m.FallbackCount != 1 || m.InferenceSuccessCount != 0 || m.ExtraProviderCalls != 0 {
				t.Fatalf("unexpected fallback metrics: %+v", m)
			}
		})
	}
}

func TestMemoriaPinFailClosedAbstention(t *testing.T) {
	fixtures := loadFixturesOrFail(t)
	base := fixtures.FivePlusSixty.Cases[0].Snapshot
	now := base.ObservedAt

	ev := NewCogitamusEvaluator(CogitamusConfig{})
	baseline, err := ev.Evaluate(context.Background(), base)
	if err != nil {
		t.Fatalf("baseline evaluate: %v", err)
	}

	pins := map[string]*contract.MemoriaPin{
		"nil":       nil,
		"untrusted": {Room: "room-1", VersionSHA256: strings.Repeat("b", 64), ObservedAt: now.Add(-time.Minute), MaxAge: time.Hour, Trusted: false},
		"stale":     {Room: "room-1", VersionSHA256: strings.Repeat("b", 64), ObservedAt: now.Add(-2 * time.Hour), MaxAge: time.Hour, Trusted: true},
		"tied":      {Room: "room-1", VersionSHA256: strings.Repeat("b", 64), ObservedAt: now.Add(-time.Minute), MaxAge: time.Hour, Trusted: true, Tied: true},
		"bad_hash":  {Room: "room-1", VersionSHA256: "not-hex", ObservedAt: now.Add(-time.Minute), MaxAge: time.Hour, Trusted: true},
	}

	for name, pin := range pins {
		s := base.Clone()
		s.MemoryPin = pin
		b, err := ev.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("pin %s evaluate: %v", name, err)
		}
		if b.TargetActive != baseline.TargetActive || len(b.Actions) != len(baseline.Actions) {
			t.Fatalf("abstaining MemoriaPin %q altered live scheduling: got target=%d actions=%d, want %d/%d",
				name, b.TargetActive, len(b.Actions), baseline.TargetActive, len(baseline.Actions))
		}
	}
	if m := ev.Metrics(); m.MemoriaAbstainCount < uint64(len(pins)) || m.ExtraProviderCalls != 0 {
		t.Fatalf("expected all invalid/stale/tied pins counted as abstained with 0 provider calls: %+v", m)
	}
}

type fakeWorkforceArbitrator struct {
	called bool
	plan   contract.WorkforcePlan
	err    error
}

func (f *fakeWorkforceArbitrator) PlanWorkforce(_ contract.DecisionSnapshot, _ contract.ContentionPolicy) (contract.WorkforcePlan, error) {
	f.called = true
	return f.plan, f.err
}

func (f *fakeWorkforceArbitrator) RankEligibleRequests(_ contract.PoolCapacitySnapshot, cands []contract.AdmissionCandidate, _ contract.ContentionPolicy, _ time.Duration) []contract.AdmissionCandidate {
	return cands
}

type fakeGraphValidator struct {
	splitCalls int
	mergeCalls int
	splitErr   error
	mergeErr   error
}

func (g *fakeGraphValidator) ValidateSplit(_ contract.DecisionSnapshot, _ contract.SplitSpec) error {
	g.splitCalls++
	return g.splitErr
}

func (g *fakeGraphValidator) ValidateMerge(_ contract.DecisionSnapshot, _ contract.MergeSpec) error {
	g.mergeCalls++
	return g.mergeErr
}

func TestWorkforceArbitratorAndGraphValidatorIntegration(t *testing.T) {
	fixtures := loadFixturesOrFail(t)
	snap := fixtures.FivePlusSixty.Cases[1].Snapshot // 19 ready + 6 reviews

	// Package E style WorkforceArbitrator using "elastic-*" ActionIDs and workers-main/reviewers-main.
	arb := &fakeWorkforceArbitrator{
		plan: contract.WorkforcePlan{
			TargetActive:          30,
			SpawnMissingWorkers:   19,
			SpawnMissingReviewers: 6,
			Actions: []contract.Action{
				{
					ActionID:      "elastic-verify-snap-5p60-1b",
					Kind:          contract.ActionStartVerification,
					Dimension:     contract.DimVerification,
					Subject:       contract.ActionSubject{GroupID: "reviewers-main"},
					AuthorityMode: contract.AuthorityAutoApply,
					Preconditions: contract.ActionPreconditions{ExpectedWorkforceRev: snap.WorkforceRev, ExpectedDemandRev: snap.DemandRev, ExpectedPoolRev: snap.PoolRev},
					Reason:        contract.ReasonOK,
					Params:        contract.ActionParams{SpawnBatchCount: 6, ReviewTaskNames: []string{"reported_task_01", "reported_task_02", "reported_task_03", "reported_task_04", "reported_task_05", "reported_task_06"}},
				},
				{
					ActionID:      "elastic-expand-snap-5p60-1b",
					Kind:          contract.ActionExpand,
					Dimension:     contract.DimWorkforce,
					Subject:       contract.ActionSubject{GroupID: "workers-main"},
					AuthorityMode: contract.AuthorityAutoApply,
					Preconditions: contract.ActionPreconditions{ExpectedWorkforceRev: snap.WorkforceRev, ExpectedDemandRev: snap.DemandRev, ExpectedPoolRev: snap.PoolRev},
					Reason:        contract.ReasonOK,
					Params:        contract.ActionParams{TargetSlots: 30, DeltaSlots: 25, SpawnBatchCount: 19, ProfileID: "profile-std-1c2g"},
				},
			},
			UnusedSlotsExplanation: "35 openings unused per arbitrator",
		},
	}
	gv := &fakeGraphValidator{}

	validSplit := contract.SplitSpec{
		ParentTaskName:        "work_item_01",
		ParentPlanHead:        snap.PlanHead,
		JoinTaskName:          "join_work_item_01",
		JoinOwner:             "coordinator",
		ReviewPolicyPreserved: true,
		Children: []contract.SplitChildSpec{
			{ChildTaskName: "work_item_01_a", InputPinDigest: strings.Repeat("1", 64), WritePaths: []string{"pkg/a"}, IsolatedOutputSlot: "slot_a", AcceptanceCriteria: "pass"},
			{ChildTaskName: "work_item_01_b", InputPinDigest: strings.Repeat("1", 64), WritePaths: []string{"pkg/b"}, IsolatedOutputSlot: "slot_b", AcceptanceCriteria: "pass"},
		},
	}

	ev := NewDeterministicEvaluator(Config{
		WorkforceArbitrator: arb,
		GraphValidator:      gv,
		CandidateSplits: func(contract.DecisionSnapshot) []contract.SplitSpec {
			return []contract.SplitSpec{validSplit}
		},
	})

	batch, err := ev.Evaluate(context.Background(), snap)
	if err != nil {
		t.Fatalf("Evaluate with E + d_graph: %v", err)
	}
	assertAllEightValid(t, batch)
	if !arb.called || gv.splitCalls != 1 {
		t.Fatalf("expected both WorkforceArbitrator (called=%v) and GraphMutationValidator (splitCalls=%d) invoked", arb.called, gv.splitCalls)
	}
	// Phase order MUST be: Phase 2 split_task -> Phase 3 start_verification -> Phase 5 expand!
	if len(batch.Actions) != 3 ||
		batch.Actions[0].Kind != contract.ActionSplitTask ||
		batch.Actions[1].Kind != contract.ActionStartVerification ||
		batch.Actions[2].Kind != contract.ActionExpand {
		t.Fatalf("expected [split_task, start_verification, expand], got %+v", batch.Actions)
	}
	// Split children MUST NOT be counted in TargetActive before commit!
	if batch.TargetActive != 30 {
		t.Fatalf("uncommitted split children inflated TargetActive=%d, want 30", batch.TargetActive)
	}

	// Rejected graph split MUST NOT block unrelated eligible workforce/review expansion!
	gvReject := &fakeGraphValidator{splitErr: contract.ErrActiveLeaseRewrite}
	evReject := NewDeterministicEvaluator(Config{
		WorkforceArbitrator: arb,
		GraphValidator:      gvReject,
		CandidateSplits: func(contract.DecisionSnapshot) []contract.SplitSpec {
			return []contract.SplitSpec{validSplit}
		},
	})
	snapNoHints := snap.Clone()
	snapNoHints.Frontier.SplitCandidates = nil
	batchReject, err := evReject.Evaluate(context.Background(), snapNoHints)
	if err != nil {
		t.Fatalf("Evaluate with rejected split: %v", err)
	}
	assertAllEightValid(t, batchReject)
	if batchReject.TargetActive != 30 || len(batchReject.Actions) != 2 {
		t.Fatalf("rejected split blocked unrelated ready expansion: target=%d actions=%d", batchReject.TargetActive, len(batchReject.Actions))
	}
	if batchReject.Dispositions.Graph.Status != contract.DispositionBlocked {
		t.Fatalf("expected Graph=blocked on rejected split, got %+v", batchReject.Dispositions.Graph)
	}

	// Cordoned pool MUST override even a WorkforceArbitrator returning ActionExpand!
	cordSnap := snap.Clone()
	cordSnap.Pool.Cordoned = true
	batchCord, err := ev.Evaluate(context.Background(), cordSnap)
	if err != nil {
		t.Fatalf("Evaluate cordoned with arbitrator: %v", err)
	}
	assertAllEightValid(t, batchCord)
	if batchCord.TargetActive != 5 {
		t.Fatalf("cordoned pool must block arbitrator expansion: target=%d", batchCord.TargetActive)
	}
	for _, a := range batchCord.Actions {
		if a.Kind == contract.ActionExpand || a.Kind == contract.ActionStartVerification {
			t.Fatalf("cordoned pool allowed physical launch action %s", a.Kind)
		}
	}
}

// TestWorkforceArbitratorContractionPrecedence verifies Gen 3 fixes in
// integrateWorkforcePlan:
//  1. When WorkforceArbitrator returns ActionContract alongside fitting
//     EligibleReviews, integrateWorkforcePlan MUST NOT append
//     ActionStartVerification (keeping Actions, TargetActive, Verification
//     disposition, and CommitCoordinator pending accounting consistent).
//  2. When WorkforceArbitrator returns ActionContract under Pool.Cordoned == true
//     with ReadyTasks, contraction takes precedence over poolBlocked so
//     TargetActive remains 10 and Workforce disposition is Act ("contract").
func TestWorkforceArbitratorContractionPrecedence(t *testing.T) {
	fixtures := loadFixturesOrFail(t)
	base := fixtures.FivePlusSixty.Cases[1].Snapshot // has 6 fitting reviews and 19 ready tasks

	contractArb := &fakeWorkforceArbitrator{
		plan: contract.WorkforcePlan{
			TargetActive:          10,
			SpawnMissingReviewers: 0,
			DrainExcessCount:      54,
			Actions: []contract.Action{
				{
					ActionID:      "elastic-contract-64-10",
					Kind:          contract.ActionContract,
					Dimension:     contract.DimWorkforce,
					Subject:       contract.ActionSubject{GroupID: "workers-main"},
					AuthorityMode: contract.AuthorityAutoApply,
					Preconditions: contract.ActionPreconditions{
						ExpectedWorkforceRev: base.WorkforceRev,
						ExpectedDemandRev:    base.DemandRev,
					},
					Reason: contract.ReasonOK,
					Params: contract.ActionParams{
						TargetSlots: 10,
						DeltaSlots:  -54,
					},
				},
			},
		},
	}

	t.Run("contract_suppresses_supplementary_verification_launch", func(t *testing.T) {
		s := base.Clone()
		s.Workforce.Desired = 10
		s.Workforce.Active = 64
		s.Workforce.AdditionalOpenings = 5
		s.Workforce.MaxMemberSlots = 128
		s.Frontier.ReadyTasks = nil
		s.Frontier.EligibleReviews = s.Frontier.EligibleReviews[:1]

		idx := NewFrontierIndex()
		if err := idx.SeedFromSnapshot(s); err != nil {
			t.Fatalf("SeedFromSnapshot: %v", err)
		}
		ev := NewDeterministicEvaluator(Config{
			Index:               idx,
			WorkforceArbitrator: contractArb,
		})
		coord := NewCommitCoordinator(idx, ev, nil)

		res, err := coord.EvaluateAndCommit(context.Background(), s, CommitHooks{})
		if err != nil {
			t.Fatalf("EvaluateAndCommit: %v", err)
		}
		b := res.Record.Batch
		assertAllEightValid(t, b)
		if b.TargetActive != 10 {
			t.Fatalf("TargetActive = %d, want 10", b.TargetActive)
		}
		if len(b.Actions) != 1 || b.Actions[0].Kind != contract.ActionContract {
			t.Fatalf("expected ONLY ActionContract (no supplementary ActionStartVerification), got %+v", b.Actions)
		}
		if b.Dispositions.Workforce.Status != contract.DispositionAct {
			t.Fatalf("expected Workforce=act during contraction, got %+v", b.Dispositions.Workforce)
		}
		if b.Dispositions.Verification.Status != contract.DispositionKeep || !strings.Contains(b.Dispositions.Verification.Summary, "contraction active") {
			t.Fatalf("expected Verification=keep deferring during contraction, got %+v", b.Dispositions.Verification)
		}
		if res.Record.PendingAdded != 0 {
			t.Fatalf("expected 0 pending launches added during contraction, got %d", res.Record.PendingAdded)
		}
	})

	t.Run("contract_takes_precedence_over_pool_cordon_and_ready_tasks", func(t *testing.T) {
		s := base.Clone()
		s.Workforce.Desired = 10
		s.Workforce.Active = 64
		s.Workforce.AdditionalOpenings = 0
		s.Workforce.MaxMemberSlots = 64
		s.Frontier.ReadyTasks = s.Frontier.ReadyTasks[:1]
		s.Frontier.EligibleReviews = nil
		s.Pool.Cordoned = true
		s.Pool.CordonReason = contract.ReasonPoolCordoned

		ev := NewCogitamusEvaluator(CogitamusConfig{
			Config: Config{WorkforceArbitrator: contractArb},
		})
		b, err := ev.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertAllEightValid(t, b)
		if b.TargetActive != 10 {
			t.Fatalf("TargetActive = %d, want 10 (contraction must not be reset to 64 by cordon)", b.TargetActive)
		}
		if len(b.Actions) != 1 || b.Actions[0].Kind != contract.ActionContract || b.Actions[0].Params.TargetSlots != 10 {
			t.Fatalf("expected ActionContract{TargetSlots:10}, got %+v", b.Actions)
		}
		if b.Dispositions.Workforce.Status != contract.DispositionAct || !strings.Contains(b.Dispositions.Workforce.Summary, "contract target from 64 to 10") {
			t.Fatalf("expected Workforce=act contraction disposition under cordon, got %+v", b.Dispositions.Workforce)
		}
		if b.Dispositions.Resources.Status != contract.DispositionBlocked || b.Dispositions.Resources.Reason != contract.ReasonPoolCordoned {
			t.Fatalf("expected Resources=blocked (pool_cordoned), got %+v", b.Dispositions.Resources)
		}
	})

	t.Run("cordoned_expand_preserves_occupied_with_starting_pending", func(t *testing.T) {
		expandArb := &fakeWorkforceArbitrator{
			plan: contract.WorkforcePlan{
				TargetActive: 20,
				Actions: []contract.Action{
					{
						ActionID:      "elastic-expand-blocked",
						Kind:          contract.ActionExpand,
						Dimension:     contract.DimWorkforce,
						Subject:       contract.ActionSubject{GroupID: "workers-main"},
						AuthorityMode: contract.AuthorityAutoApply,
						Reason:        contract.ReasonOK,
						Params:        contract.ActionParams{TargetSlots: 20, DeltaSlots: 5, SpawnBatchCount: 5},
					},
				},
			},
		}
		s := base.Clone()
		s.Workforce.Desired = 15
		s.Workforce.Active = 5
		s.Workforce.Starting = 10
		s.Frontier.PendingLaunches = 10
		s.Pool.Cordoned = true
		ev := NewDeterministicEvaluator(Config{WorkforceArbitrator: expandArb})
		b, err := ev.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertAllEightValid(t, b)
		if b.TargetActive != 15 || len(b.Actions) != 0 {
			t.Fatalf("cordoned non-contract must hold occupied=15 with 0 actions, got target=%d actions=%+v", b.TargetActive, b.Actions)
		}
	})
}

// TestVisibilityBoundaryInterruptionBeforeAndAfter verifies the state
// visibility invariant on BOTH sides of the atomic CommitCoordinator commit:
//  1. Interruption BEFORE visibility point leaves prior revision untouched; retry commits cleanly once.
//  2. Interruption AFTER visibility point (lost reply) leaves durable state visible;
//     retry recovers idempotently with zero duplicate launches and one consistent final state.
func TestVisibilityBoundaryInterruptionBeforeAndAfter(t *testing.T) {
	fixtures := loadFixturesOrFail(t)
	snap := fixtures.FivePlusSixty.Cases[0].Snapshot
	errInjected := errors.New("simulated crash at boundary")

	// --- Side 1: Crash BEFORE visibility point ---
	idxBefore := NewFrontierIndex()
	if err := idxBefore.SeedFromSnapshot(snap); err != nil {
		t.Fatalf("SeedFromSnapshot: %v", err)
	}
	coordBefore := NewCommitCoordinator(idxBefore, NewDeterministicEvaluator(Config{Index: idxBefore}), nil)

	_, err := coordBefore.EvaluateAndCommit(context.Background(), snap, CommitHooks{
		BeforeVisible: func(contract.DecisionBatch) error { return errInjected },
	})
	if !errors.Is(err, errInjected) {
		t.Fatalf("expected injected pre-commit error, got %v", err)
	}
	statsPre, _ := idxBefore.Summary(snap.SwarmID)
	if statsPre.PendingLaunches != 0 || statsPre.LiveRevisions.WorkforceRev != snap.WorkforceRev {
		t.Fatalf("pre-visibility crash leaked state: %+v", statsPre)
	}
	// Recovery retry commits cleanly once.
	recBefore, err := coordBefore.EvaluateAndCommit(context.Background(), snap, CommitHooks{})
	if err != nil || recBefore.Status != CommitCommitted || recBefore.Record.PendingAdded != 60 {
		t.Fatalf("recovery after pre-visibility crash failed: res=%+v err=%v", recBefore, err)
	}

	// --- Side 2: Crash AFTER visibility point (lost reply) ---
	idxAfter := NewFrontierIndex()
	if err := idxAfter.SeedFromSnapshot(snap); err != nil {
		t.Fatalf("SeedFromSnapshot: %v", err)
	}
	coordAfter := NewCommitCoordinator(idxAfter, NewDeterministicEvaluator(Config{Index: idxAfter}), nil)

	_, err = coordAfter.EvaluateAndCommit(context.Background(), snap, CommitHooks{
		AfterVisible: func(CommittedDecisionRecord) error { return errInjected },
	})
	if !errors.Is(err, errInjected) {
		t.Fatalf("expected injected post-commit lost-reply error, got %v", err)
	}
	statsPostCrash, _ := idxAfter.Summary(snap.SwarmID)
	if statsPostCrash.PendingLaunches != 60 || statsPostCrash.LiveRevisions.WorkforceRev != snap.WorkforceRev+1 {
		t.Fatalf("post-visibility state should already be durably visible: %+v", statsPostCrash)
	}
	// Recovery retry with SAME TriggerEventID recovers exact record idempotently (ZERO duplicate launches!).
	recAfter, err := coordAfter.EvaluateAndCommit(context.Background(), snap, CommitHooks{})
	if err != nil || recAfter.Status != CommitRecoveredIdempotent || recAfter.Record.DecisionID != recBefore.Record.DecisionID {
		t.Fatalf("recovery after post-visibility crash failed: res=%+v err=%v", recAfter, err)
	}

	// Verify BOTH sides converged to one identical consistent state!
	finalBefore, _ := idxBefore.Summary(snap.SwarmID)
	finalAfter, _ := idxAfter.Summary(snap.SwarmID)
	if finalBefore.PendingLaunches != 60 || finalAfter.PendingLaunches != 60 ||
		finalBefore.LiveRevisions.WorkforceRev != finalAfter.LiveRevisions.WorkforceRev ||
		finalBefore.LiveRevisions.DemandRev != finalAfter.LiveRevisions.DemandRev ||
		finalBefore.LiveRevisions.PoolRev != finalAfter.LiveRevisions.PoolRev {
		t.Fatalf("recovery divergence across visibility boundary:\nbefore=%+v\nafter=%+v", finalBefore, finalAfter)
	}
}

func TestReplayCompareDeterminismAndPolicySuperiority(t *testing.T) {
	fixtures := loadFixturesOrFail(t)
	snaps := make([]contract.DecisionSnapshot, len(fixtures.FivePlusSixty.Cases))
	for i, tc := range fixtures.FivePlusSixty.Cases {
		snaps[i] = tc.Snapshot
	}

	fixed := NewFixedPlanEvaluator(Config{})
	det := NewDeterministicEvaluator(Config{})
	cog := NewCogitamusEvaluator(CogitamusConfig{})

	run1, err := ReplayCompare(context.Background(), snaps, fixed, det, cog)
	if err != nil {
		t.Fatalf("ReplayCompare run 1: %v", err)
	}
	run2, err := ReplayCompare(context.Background(), snaps, fixed, det, cog)
	if err != nil {
		t.Fatalf("ReplayCompare run 2: %v", err)
	}

	if len(run1) != 3 {
		t.Fatalf("expected 3 policy summaries, got %d", len(run1))
	}
	// Deterministic reproducibility across identical runs.
	for p := range run1 {
		if run1[p].TotalTargetActive != run2[p].TotalTargetActive ||
			run1[p].TotalPlannedStarts != run2[p].TotalPlannedStarts ||
			run1[p].TotalActions != run2[p].TotalActions {
			t.Fatalf("non-deterministic replay for %s: %+v vs %+v", run1[p].PolicyVersion, run1[p], run2[p])
		}
		for i := range run1[p].Batches {
			if run1[p].Batches[i].DecisionID != run2[p].Batches[i].DecisionID ||
				run1[p].Batches[i].TargetActive != run2[p].Batches[i].TargetActive {
				t.Fatalf("batch[%d] drifted for %s", i, run1[p].PolicyVersion)
			}
		}
	}

	// Deterministic elastic and Cogitamus policies MUST beat FixedPlan on parallel fixtures
	// while matching exact restraint on serial fixture (case 2).
	fixedSum, detSum, cogSum := run1[0], run1[1], run1[2]
	if detSum.TotalPlannedStarts <= fixedSum.TotalPlannedStarts || cogSum.TotalPlannedStarts <= fixedSum.TotalPlannedStarts {
		t.Fatalf("elastic/cogitamus should unlock more parallelism than fixed-plan: fixed=%d det=%d cog=%d",
			fixedSum.TotalPlannedStarts, detSum.TotalPlannedStarts, cogSum.TotalPlannedStarts)
	}
	if detSum.Batches[2].TargetActive != 5 || cogSum.Batches[2].TargetActive != 5 || fixedSum.Batches[2].TargetActive != 5 {
		t.Fatalf("all policies must hold at 5 on serial restraint")
	}
	if cog.Metrics().ExtraProviderCalls != 0 {
		t.Fatalf("ExtraProviderCalls = %d, want 0", cog.Metrics().ExtraProviderCalls)
	}
}
