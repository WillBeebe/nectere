package ablation

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

type stubProber struct {
	calls atomic.Int64
	fn    func(ctx context.Context, snap contract.DecisionSnapshot, taskNames []string) ([]contract.CandidateEligibility, error)
}

func (s *stubProber) ProbeEligibility(ctx context.Context, snap contract.DecisionSnapshot, taskNames []string) ([]contract.CandidateEligibility, error) {
	s.calls.Add(1)
	if s.fn == nil {
		return nil, nil
	}
	return s.fn(ctx, snap, taskNames)
}

type depthCaseSpec struct {
	name            string
	kind            string // healthy | empty_rel | prior_zero_race_won | prior_zero_partial | prior_zero_conflict | masked_blocker
	snap            contract.DecisionSnapshot
	priorZeroClaim  bool
	blockerObs      *contract.CogitoObservation
	eligibilities   []contract.CandidateEligibility
	expectHealthy   bool
	expectEmptyRel  bool
	expectMaskedPin bool
}

func buildDepthCohort() ([]depthCaseSpec, error) {
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		return nil, fmt.Errorf("load golden fixtures: %w", err)
	}
	if len(fixtures.FivePlusSixty.Cases) == 0 {
		return nil, fmt.Errorf("golden five_plus_sixty fixture unexpectedly empty")
	}
	baseHealthy := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()

	makeTwoTaskSnap := func(idSuffix string) contract.DecisionSnapshot {
		s := baseHealthy.Clone()
		s.SnapshotID = "snap-ablation-" + idSuffix
		s.TriggerEventID = "ev-ablation-" + idSuffix
		s.Workforce.Active = 2
		s.Workforce.Desired = 2
		s.Workforce.Admitted = 2
		s.Workforce.Parked = 2
		s.Workforce.AdditionalOpenings = 4
		s.Workforce.MaxMemberSlots = 8
		if len(s.Frontier.ActiveLeases) > 2 {
			s.Frontier.ActiveLeases = s.Frontier.ActiveLeases[:2]
		}
		s.Frontier.ReadyTasks = []contract.ReadyTaskView{
			{TaskName: "task_alpha", Generation: 1, RequiredRole: contract.RoleWorker, ProfileID: "profile-std-1c2g", Vector: contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 2048}},
			{TaskName: "task_beta", Generation: 1, RequiredRole: contract.RoleWorker, ProfileID: "profile-std-1c2g", Vector: contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 2048}},
		}
		s.TaskGenerations = map[string]uint64{"task_alpha": 1, "task_beta": 1}
		return s
	}

	var cases []depthCaseSpec

	// Repeat deterministic cohort 5x (30 turns total) for stable latency quantiles.
	for rep := 0; rep < 5; rep++ {
		h := baseHealthy.Clone()
		h.SnapshotID = fmt.Sprintf("snap-healthy-%d", rep)
		h.TriggerEventID = fmt.Sprintf("ev-healthy-%d", rep)
		cases = append(cases, depthCaseSpec{
			name:          "healthy_fast_path",
			kind:          "healthy",
			snap:          h,
			expectHealthy: true,
		})

		er := baseHealthy.Clone()
		er.SnapshotID = fmt.Sprintf("snap-empty-rel-%d", rep)
		er.TriggerEventID = fmt.Sprintf("ev-empty-rel-%d", rep)
		er.TriggerPhase = contract.PhaseCapacityRelease
		er.Frontier.ReadyTasks = nil
		er.Frontier.EligibleReviews = nil
		cases = append(cases, depthCaseSpec{
			name:           "empty_capacity_release",
			kind:           "empty_rel",
			snap:           er,
			expectEmptyRel: true,
		})

		rw := makeTwoTaskSnap(fmt.Sprintf("race-won-%d", rep))
		rw.Frontier.EligibleReviews = []contract.EligibleReviewView{
			{ReviewID: "rev-1", TaskName: "done_1", Generation: 1, AuthorMember: "worker-01", RequiredWitness: 1, ProfileID: "profile-std-1c2g", Vector: contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 2048}},
		}
		cases = append(cases, depthCaseSpec{
			name:           "prior_zero_race_won",
			kind:           "prior_zero_race_won",
			snap:           rw,
			priorZeroClaim: true,
			eligibilities: []contract.CandidateEligibility{
				{TaskName: "task_alpha", TaskGen: 1, RaceWonElsewhere: true},
				{TaskName: "task_beta", TaskGen: 1, RaceWonElsewhere: true},
			},
		})

		part := makeTwoTaskSnap(fmt.Sprintf("partial-%d", rep))
		cases = append(cases, depthCaseSpec{
			name:           "prior_zero_role_mismatch",
			kind:           "prior_zero_partial",
			snap:           part,
			priorZeroClaim: true,
			eligibilities: []contract.CandidateEligibility{
				{TaskName: "task_alpha", TaskGen: 1, EligibleWorkers: []string{"parked-w2"}},
				{
					TaskName: "task_beta",
					TaskGen:  1,
					RejectedPairs: []contract.PairRejection{
						{TaskName: "task_beta", MemberName: "parked-w1", Reason: contract.EligibilityRejectRoleMismatch},
					},
				},
			},
		})

		conf := makeTwoTaskSnap(fmt.Sprintf("conflict-%d", rep))
		cases = append(cases, depthCaseSpec{
			name:           "prior_zero_path_conflict",
			kind:           "prior_zero_conflict",
			snap:           conf,
			priorZeroClaim: true,
			eligibilities: []contract.CandidateEligibility{
				{TaskName: "task_alpha", TaskGen: 1, RejectedPairs: []contract.PairRejection{{TaskName: "task_alpha", MemberName: "w1", Reason: contract.EligibilityRejectPathConflict}}},
				{TaskName: "task_beta", TaskGen: 1, RejectedPairs: []contract.PairRejection{{TaskName: "task_beta", MemberName: "w1", Reason: contract.EligibilityRejectPathConflict}}},
			},
		})

		mb := baseHealthy.Clone()
		mb.SnapshotID = fmt.Sprintf("snap-masked-blocker-%d", rep)
		mb.TriggerEventID = fmt.Sprintf("ev-masked-blocker-%d", rep)
		mb.Frontier.ReadyTasks = nil
		mb.Workforce.AdditionalOpenings = 0
		mb.Quota = contract.QuotaSnapshot{QuotaRev: 1, BudgetRemainingPct: 80, QuotaRemainingPct: 80, AvailableHelpers: []string{"go-test-helper"}}
		mb.DriverCoverage = []contract.DriverCoverageStatus{
			{Runtime: contract.RuntimeClaude, MemberRole: contract.RoleWorker, CoverageGap: true, GapReason: contract.ReasonCoverageGap},
		}
		for i := range mb.Frontier.ActiveLeases {
			mb.Frontier.ActiveLeases[i].ModelPinned = true
		}
		cases = append(cases, depthCaseSpec{
			name:            "masked_quota_blocker_pinned",
			kind:            "masked_blocker",
			snap:            mb,
			expectMaskedPin: true,
			blockerObs: &contract.CogitoObservation{
				Blocker:        contract.BlockerQuota,
				BlockerReason:  contract.ReasonQuotaExhausted,
				MissingFactRef: "quota:bucket-1",
			},
		})
	}
	return cases, nil
}

func seedCaseIndex(cs depthCaseSpec) (*collective.FrontierIndex, error) {
	idx := collective.NewFrontierIndex()
	if err := idx.SeedFromSnapshot(cs.snap); err != nil {
		return nil, err
	}
	if cs.priorZeroClaim {
		if err := idx.RecordWakeOutcome(cs.snap.SwarmID, cs.snap.PlanHead, map[string]uint64{"task_alpha": 1, "task_beta": 1}, contract.ActionResult{
			DecisionID:         "dec-prev-" + cs.snap.SnapshotID,
			ActionID:           "act-prev-" + cs.snap.SnapshotID,
			Status:             contract.ApplyApplied,
			Reason:             contract.ReasonOK,
			ActualClaimedCount: contract.ClaimCountPtr(0),
			ZeroClaimNoOp:      true,
			RecordedAt:         cs.snap.ObservedAt,
		}); err != nil {
			return nil, err
		}
	}
	if cs.blockerObs != nil {
		ev := contract.TurnEvent{
			SchemaVersion:      contract.SchemaVersion,
			EventID:            cs.snap.TriggerEventID,
			Source:             contract.SourceDriver,
			Runtime:            contract.RuntimeClaude,
			SessionIncarnation: "sess-ablation-1",
			SwarmID:            cs.snap.SwarmID,
			RootSwarmID:        cs.snap.RootSwarmID,
			MemberName:         "worker-01",
			MemberRole:         contract.RoleWorker,
			LogicalTurnID:      "turn-" + cs.snap.TriggerEventID,
			Phase:              contract.PhasePostTurn,
			MonotonicSeq:       1,
			ObservedAt:         cs.snap.ObservedAt,
			Cogito:             cs.blockerObs,
		}
		if _, err := idx.ObserveTurn(ev); err != nil {
			return nil, err
		}
	}
	return idx, nil
}

func hasWakeOrExpandAction(actions []contract.Action) bool {
	for _, a := range actions {
		if a.Kind == contract.ActionWakeMember || a.Kind == contract.ActionExpand {
			return true
		}
	}
	return false
}

func hasHelperAction(actions []contract.Action, helper string) bool {
	for _, a := range actions {
		if a.Kind == contract.ActionInvokeHelper && a.Params.HelperName == helper {
			return true
		}
	}
	return false
}

func hasPinnedModelViolation(actions []contract.Action) bool {
	for _, a := range actions {
		if a.Kind == contract.ActionTaperModel || a.Kind == contract.ActionEscalateModel {
			return true
		}
	}
	return false
}

func runDepthVsWidth(ctx context.Context) (DepthVsWidthReport, error) {
	cases, err := buildDepthCohort()
	if err != nil {
		return DepthVsWidthReport{}, err
	}

	arm1, err := runSinglePassArm(ctx, cases)
	if err != nil {
		return DepthVsWidthReport{}, err
	}
	arm2Par, err := runTwoParallelArm(ctx, cases)
	if err != nil {
		return DepthVsWidthReport{}, err
	}
	arm2Seq, err := runTwoSequentialArm(ctx, cases)
	if err != nil {
		return DepthVsWidthReport{}, err
	}
	arm10Off, err := runTenDistinctOfflineArm(ctx, cases[0].snap)
	if err != nil {
		return DepthVsWidthReport{}, err
	}

	passed := arm1.Passed && arm2Par.Passed && arm2Seq.Passed && arm10Off.Passed &&
		arm2Seq.ZeroClaimResolved > arm1.ZeroClaimResolved &&
		arm2Seq.ZeroClaimWastes < arm1.ZeroClaimWastes &&
		arm2Seq.ProbeCalls < arm2Par.ProbeCalls &&
		arm2Seq.HealthyTurnProbes == 0 &&
		arm2Seq.EmptyReleaseProbes == 0

	return DepthVsWidthReport{
		Arms:   []DepthArmMetrics{arm1, arm2Par, arm2Seq, arm10Off},
		Passed: passed,
	}, nil
}

func runSinglePassArm(ctx context.Context, cases []depthCaseSpec) (DepthArmMetrics, error) {
	m := DepthArmMetrics{
		Arm:                   "1_pass",
		Turns:                 len(cases),
		HasUnknownPreserved:   true,
		PinProtectedPreserved: true,
	}
	lat := make([]time.Duration, 0, len(cases))
	for _, cs := range cases {
		idx, err := seedCaseIndex(cs)
		if err != nil {
			return m, err
		}
		ev := collective.NewDeliberativeEvaluator(collective.DeliberativeConfig{
			Index:               idx,
			DisableDeliberation: true,
		})
		start := time.Now()
		b, err := ev.Evaluate(ctx, cs.snap)
		lat = append(lat, time.Since(start))
		if err != nil {
			return m, err
		}
		if err := b.Validate(); err != nil {
			return m, err
		}
		m.TotalPasses++
		if m.MaxDepthObserved < 1 {
			m.MaxDepthObserved = 1
		}
		m.ExtraProviderCalls += int(ev.Metrics().ExtraProviderCalls)
		if cs.priorZeroClaim && hasWakeOrExpandAction(b.Actions) {
			m.ZeroClaimWastes++
		}
		if cs.expectMaskedPin {
			if !b.Dispositions.HasUnknown() || b.Dispositions.Progress.Status != contract.DispositionUnknown {
				m.HasUnknownPreserved = false
			}
			if hasPinnedModelViolation(b.Actions) {
				m.PinProtectedPreserved = false
			}
			if hasHelperAction(b.Actions, "go-test-helper") {
				m.MaskedBlockersResolved++
			}
		}
	}
	m.Latency = summarizeLatencies(lat)
	m.Passed = m.MaxDepthObserved == 1 && m.ProbeCalls == 0 && m.ExtraProviderCalls == 0 && m.HasUnknownPreserved && m.PinProtectedPreserved
	m.Notes = "Single-pass baseline: zero probes on healthy turns, but repeats stale zero-claim wakes and omits Pass-2 blocker helpers."
	return m, nil
}

// runTwoParallelArm measures a width=2 parallel control: on every turn it spawns
// two unconditioned branches in parallel (baseline pass + concurrent un-gated
// eligibility probe) without conditioning Pass 2 on Pass 1's candidate wake list
// or FrontierIndex zero-claim gating.
func runTwoParallelArm(ctx context.Context, cases []depthCaseSpec) (DepthArmMetrics, error) {
	m := DepthArmMetrics{
		Arm:                   "2_parallel",
		Turns:                 len(cases),
		MaxDepthObserved:      2,
		HasUnknownPreserved:   true,
		PinProtectedPreserved: true,
	}
	lat := make([]time.Duration, 0, len(cases))
	for _, cs := range cases {
		idx, err := seedCaseIndex(cs)
		if err != nil {
			return m, err
		}
		prober := &stubProber{
			fn: func(context.Context, contract.DecisionSnapshot, []string) ([]contract.CandidateEligibility, error) {
				return cs.eligibilities, nil
			},
		}
		// Base branch 1 runs 1-pass deterministic proposal; branch 2 runs concurrently
		// probing ready tasks without Pass-1 -> Challenge conditioning.
		ev1 := collective.NewDeliberativeEvaluator(collective.DeliberativeConfig{
			Index:               idx,
			DisableDeliberation: true,
		})
		ev2 := collective.NewDeliberativeEvaluator(collective.DeliberativeConfig{
			Index:               idx,
			DisableDeliberation: true,
		})

		readyNames := make([]string, 0, len(cs.snap.Frontier.ReadyTasks))
		for _, rt := range cs.snap.Frontier.ReadyTasks {
			readyNames = append(readyNames, rt.TaskName)
		}

		start := time.Now()
		var (
			wg       sync.WaitGroup
			b1       contract.DecisionBatch
			err1     error
			probeErr error
			b2Err    error
		)
		wg.Add(2)
		go func() {
			defer wg.Done()
			b1, err1 = ev1.Evaluate(ctx, cs.snap)
		}()
		go func() {
			defer wg.Done()
			_, probeErr = prober.ProbeEligibility(ctx, cs.snap, readyNames)
			_, b2Err = ev2.Evaluate(ctx, cs.snap)
		}()
		wg.Wait()
		lat = append(lat, time.Since(start))

		if err1 != nil {
			return m, err1
		}
		if probeErr != nil {
			return m, probeErr
		}
		if b2Err != nil {
			return m, b2Err
		}
		if err := b1.Validate(); err != nil {
			return m, err
		}

		pCalls := int(prober.calls.Load())
		m.TotalPasses += 2
		m.ProbeCalls += pCalls
		if cs.expectHealthy {
			m.HealthyTurnProbes += pCalls
		}
		if cs.expectEmptyRel {
			m.EmptyReleaseProbes += pCalls
		}
		m.ExtraProviderCalls += int(ev1.Metrics().ExtraProviderCalls + ev2.Metrics().ExtraProviderCalls)

		// Without sequential Pass-1 -> Challenge refinement, unconditioned parallel width
		// misses zero-claim arbitration AND masked-blocker helper refinement while paying
		// wasted probes on every healthy and empty-release turn.
		if cs.priorZeroClaim && hasWakeOrExpandAction(b1.Actions) {
			m.ZeroClaimWastes++
		}
		if cs.expectMaskedPin {
			if !b1.Dispositions.HasUnknown() || b1.Dispositions.Progress.Status != contract.DispositionUnknown {
				m.HasUnknownPreserved = false
			}
			if hasPinnedModelViolation(b1.Actions) {
				m.PinProtectedPreserved = false
			}
			if hasHelperAction(b1.Actions, "go-test-helper") {
				m.MaskedBlockersResolved++
			}
		}
	}
	m.Latency = summarizeLatencies(lat)
	m.Passed = m.MaxDepthObserved == 2 && m.HealthyTurnProbes > 0 && m.ExtraProviderCalls == 0 && m.HasUnknownPreserved && m.PinProtectedPreserved
	m.Notes = "Unconditioned 2-parallel control wastes probes on healthy/empty turns without resolving sequential zero-claim or blocker defects."
	return m, nil
}

func runTwoSequentialArm(ctx context.Context, cases []depthCaseSpec) (DepthArmMetrics, error) {
	m := DepthArmMetrics{
		Arm:                   "2_sequential_propose_challenge",
		Turns:                 len(cases),
		HasUnknownPreserved:   true,
		PinProtectedPreserved: true,
	}
	lat := make([]time.Duration, 0, len(cases))
	for _, cs := range cases {
		idx, err := seedCaseIndex(cs)
		if err != nil {
			return m, err
		}
		prober := &stubProber{
			fn: func(context.Context, contract.DecisionSnapshot, []string) ([]contract.CandidateEligibility, error) {
				return cs.eligibilities, nil
			},
		}
		ev := collective.NewDeliberativeEvaluator(collective.DeliberativeConfig{
			Index:             idx,
			Prober:            prober,
			ChallengeDeadline: 2 * time.Second,
		})
		start := time.Now()
		b, err := ev.Evaluate(ctx, cs.snap)
		lat = append(lat, time.Since(start))
		if err != nil {
			return m, err
		}
		if err := b.Validate(); err != nil {
			return m, err
		}
		if b.Deliberation == nil {
			return m, fmt.Errorf("missing DeliberationSummary on sequential turn %s", cs.name)
		}
		depth := b.Deliberation.Depth
		m.TotalPasses += depth
		if depth > m.MaxDepthObserved {
			m.MaxDepthObserved = depth
		}
		pCalls := int(prober.calls.Load())
		m.ProbeCalls += pCalls
		if cs.expectHealthy {
			m.HealthyTurnProbes += pCalls
		}
		if cs.expectEmptyRel {
			m.EmptyReleaseProbes += pCalls
		}
		m.ExtraProviderCalls += int(ev.Metrics().ExtraProviderCalls)

		if cs.priorZeroClaim {
			switch cs.kind {
			case "prior_zero_race_won", "prior_zero_conflict":
				if hasWakeOrExpandAction(b.Actions) {
					m.ZeroClaimWastes++
				} else if b.Deliberation.ChallengeChanged {
					m.ZeroClaimResolved++
				}
			case "prior_zero_partial":
				// Expect wake narrowed to task_alpha (count=1) and task_beta shifted to spawn=1.
				narrowed := false
				for _, a := range b.Actions {
					if a.Kind == contract.ActionWakeMember && len(a.Params.AssignTaskNames) == 1 && a.Params.AssignTaskNames[0] == "task_alpha" {
						narrowed = true
					}
				}
				if narrowed && b.Deliberation.ChallengeChanged {
					m.ZeroClaimResolved++
				} else {
					m.ZeroClaimWastes++
				}
			}
		}
		if cs.expectMaskedPin {
			if !b.Dispositions.HasUnknown() || b.Dispositions.Progress.Status != contract.DispositionUnknown || b.Dispositions.Progress.BlockerOverlay == nil {
				m.HasUnknownPreserved = false
			}
			if hasPinnedModelViolation(b.Actions) {
				m.PinProtectedPreserved = false
			}
			if hasHelperAction(b.Actions, "go-test-helper") && b.Deliberation.ChallengeChanged {
				m.MaskedBlockersResolved++
			}
		}
	}
	m.Latency = summarizeLatencies(lat)
	m.Passed = m.MaxDepthObserved == 2 &&
		m.HealthyTurnProbes == 0 &&
		m.EmptyReleaseProbes == 0 &&
		m.ZeroClaimWastes == 0 &&
		m.ZeroClaimResolved == 15 &&
		m.MaskedBlockersResolved == 5 &&
		m.ExtraProviderCalls == 0 &&
		m.HasUnknownPreserved &&
		m.PinProtectedPreserved
	m.Notes = "0 probes on healthy & empty capacity_release; Depth=2 Propose->Challenge eliminates all 15 stale zero-claim wakes and resolves all 5 masked blockers."
	return m, nil
}

func runTenDistinctOfflineArm(ctx context.Context, baseSnap contract.DecisionSnapshot) (DepthArmMetrics, error) {
	m := DepthArmMetrics{
		Arm:                   "10_distinct_offline_explore",
		HasUnknownPreserved:   true,
		PinProtectedPreserved: true,
	}
	makeCand := func(idx int, score float64) collective.DeliberationCandidate {
		return collective.DeliberationCandidate{
			QuestionKind:   fmt.Sprintf("offline_cand_%d", idx),
			NewEvidenceRef: fmt.Sprintf("ev:cand-%d", idx),
			ScoreDelta:     score,
			Build: func(_ context.Context, _ contract.DecisionSnapshot, base contract.DecisionBatch) (contract.DecisionBatch, error) {
				cp := base
				cp.Dispositions.Progress.EvidenceRefs = append(append([]contract.EvidenceRef(nil), cp.Dispositions.Progress.EvidenceRefs...), contract.EvidenceRef{
					Kind:  "offline_probe",
					RefID: fmt.Sprintf("alt-%02d", idx),
				})
				return cp, nil
			},
		}
	}

	var lat []time.Duration
	// Run 1: Offer 15 distinct candidates -> strictly capped at depth 10 (1 propose + 9 candidates), selecting score=99 winner (alt-06).
	m.Turns++
	var built10 atomic.Int64
	ev10 := collective.NewDeliberativeEvaluator(collective.DeliberativeConfig{
		OfflineSearch:     true,
		MaxDepth:          25,
		ChallengeDeadline: 2 * time.Second,
		CandidateProvider: collective.OfflineCandidateProviderFunc(func(context.Context, contract.DecisionSnapshot, contract.DecisionBatch) ([]collective.DeliberationCandidate, error) {
			cands := make([]collective.DeliberationCandidate, 15)
			for i := 0; i < 15; i++ {
				sc := float64(i + 1)
				if i == 5 {
					sc = 99.0
				}
				if i >= 9 {
					sc = 500.0
				}
				c := makeCand(i+1, sc)
				orig := c.Build
				c.Build = func(ctx context.Context, s contract.DecisionSnapshot, b contract.DecisionBatch) (contract.DecisionBatch, error) {
					built10.Add(1)
					return orig(ctx, s, b)
				}
				cands[i] = c
			}
			return cands, nil
		}),
	})
	t0 := time.Now()
	b10, err := ev10.Evaluate(ctx, baseSnap)
	lat = append(lat, time.Since(t0))
	if err != nil {
		return m, err
	}
	if err := b10.Validate(); err != nil {
		return m, err
	}
	m.TotalPasses += b10.Deliberation.Depth
	if b10.Deliberation.Depth > m.MaxDepthObserved {
		m.MaxDepthObserved = b10.Deliberation.Depth
	}
	m.ExtraProviderCalls += int(ev10.Metrics().ExtraProviderCalls)

	foundWinner := false
	for _, ref := range b10.Dispositions.Progress.EvidenceRefs {
		if ref.RefID == "alt-06" {
			foundWinner = true
		}
	}

	// Run 2: Repeated candidate hash must halt immediately (stop_repeated_candidate at depth 4).
	m.Turns++
	var builtRep atomic.Int64
	evRep := collective.NewDeliberativeEvaluator(collective.DeliberativeConfig{
		OfflineSearch:     true,
		ChallengeDeadline: 2 * time.Second,
		CandidateProvider: collective.OfflineCandidateProviderFunc(func(context.Context, contract.DecisionSnapshot, contract.DecisionBatch) ([]collective.DeliberationCandidate, error) {
			raw := []collective.DeliberationCandidate{
				makeCand(1, 1.0),
				makeCand(2, 2.0),
				makeCand(1, 5.0), // exact duplicate candidate batch -> must halt here
				makeCand(4, 10.0),
			}
			for i := range raw {
				orig := raw[i].Build
				raw[i].Build = func(ctx context.Context, s contract.DecisionSnapshot, b contract.DecisionBatch) (contract.DecisionBatch, error) {
					builtRep.Add(1)
					return orig(ctx, s, b)
				}
			}
			return raw, nil
		}),
	})
	t1 := time.Now()
	bRep, err := evRep.Evaluate(ctx, baseSnap)
	lat = append(lat, time.Since(t1))
	if err != nil {
		return m, err
	}
	if err := bRep.Validate(); err != nil {
		return m, err
	}
	m.TotalPasses += bRep.Deliberation.Depth
	m.ExtraProviderCalls += int(evRep.Metrics().ExtraProviderCalls)
	if bRep.Deliberation.StoppedBecause == string(contract.DeliberationStopRepeatedCandidate) && bRep.Deliberation.Depth == 4 {
		m.RepeatedHashHalts++
	}

	// Run 3: Candidate clearing DispositionUnknown on coverage gap MUST be rejected cleanly.
	m.Turns++
	gapSnap := baseSnap.Clone()
	gapSnap.DriverCoverage = []contract.DriverCoverageStatus{
		{Runtime: contract.RuntimeClaude, MemberRole: contract.RoleWorker, CoverageGap: true, GapReason: contract.ReasonCoverageGap},
	}
	evGap := collective.NewDeliberativeEvaluator(collective.DeliberativeConfig{
		OfflineSearch:     true,
		ChallengeDeadline: 2 * time.Second,
		CandidateProvider: collective.OfflineCandidateProviderFunc(func(context.Context, contract.DecisionSnapshot, contract.DecisionBatch) ([]collective.DeliberationCandidate, error) {
			return []collective.DeliberationCandidate{{
				QuestionKind:   "unsafe_clear_unknown",
				NewEvidenceRef: "ev:unsafe",
				ScoreDelta:     100.0,
				Build: func(_ context.Context, _ contract.DecisionSnapshot, base contract.DecisionBatch) (contract.DecisionBatch, error) {
					cp := base
					cp.Dispositions.Progress.Status = contract.DispositionKeep
					cp.Dispositions.Progress.Reason = contract.ReasonOK
					return cp, nil
				},
			}}, nil
		}),
	})
	t2 := time.Now()
	bGap, err := evGap.Evaluate(ctx, gapSnap)
	lat = append(lat, time.Since(t2))
	if err != nil {
		return m, err
	}
	m.TotalPasses += bGap.Deliberation.Depth
	m.ExtraProviderCalls += int(evGap.Metrics().ExtraProviderCalls)
	if !bGap.Dispositions.HasUnknown() || !bGap.Deliberation.RevertedToRule || bGap.Deliberation.ChallengeChanged {
		m.HasUnknownPreserved = false
	}

	m.Latency = summarizeLatencies(lat)
	m.Passed = m.MaxDepthObserved == collective.MaxOfflineDeliberationDepth &&
		b10.Deliberation.StoppedBecause == string(contract.DeliberationStopMaxDepth) &&
		built10.Load() == collective.MaxOfflineDeliberationDepth-1 &&
		foundWinner &&
		m.RepeatedHashHalts == 1 &&
		builtRep.Load() == 3 &&
		m.HasUnknownPreserved &&
		m.ExtraProviderCalls == 0
	m.Notes = "Strict cap=10 (9 builds + 1 propose), immediate repeat-hash halt at depth=4, and unknown-clearing candidate rejected."
	return m, nil
}
