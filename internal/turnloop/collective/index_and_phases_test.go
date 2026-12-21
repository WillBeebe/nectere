package collective

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func TestPlanningAndExecutionPhasesAllEightDispositions(t *testing.T) {
	fixtures := loadFixturesOrFail(t)
	base := fixtures.FivePlusSixty.Cases[1].Snapshot

	eval := NewDeterministicEvaluator(Config{})
	phases := []contract.TurnPhase{
		contract.PhaseStartup,
		contract.PhasePreTurn,
		contract.PhaseCheckpoint,
		contract.PhasePostTurn,
		contract.PhaseFailed,
		contract.PhaseInterrupted,
		contract.PhaseCapacityRelease,
		contract.PhaseDemandChange,
		contract.PhaseDeadlineAging,
		contract.PhasePressureChange,
		contract.PhaseCancellation,
	}

	for _, ph := range phases {
		snap := base.Clone()
		snap.SnapshotID = "snap-phase-" + string(ph)
		snap.TriggerEventID = "ev-phase-" + string(ph)
		snap.TriggerPhase = ph

		batch, err := eval.Evaluate(context.Background(), snap)
		if err != nil {
			t.Fatalf("phase %s evaluate failed: %v", ph, err)
		}
		assertAllEightValid(t, batch)
		if (ph == contract.PhaseFailed || ph == contract.PhaseInterrupted) && batch.Dispositions.Progress.Status != contract.DispositionBlocked {
			t.Fatalf("phase %s should flag progress blocked without verified progress, got %+v", ph, batch.Dispositions.Progress)
		}
	}
}

func TestIncrementalIndexReadyBlockerProgressAndDimensionReuse(t *testing.T) {
	idx := NewFrontierIndex()
	baseUTC := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	planHead := strings.Repeat("a", 64)
	wRev, dRev, pRev := uint64(1), uint64(1), uint64(1)

	// Incremental delta 1: add 3 ready tasks (2 sharing an OwnedPathsDigest conflict),
	// 3 blocked tasks (2 dependency, 1 workspace conflict), 2 reviews, 1 active lease.
	stats, err := idx.ApplyDelta("swarm-inc", FrontierDelta{
		PlanHead:     planHead,
		WorkforceRev: &wRev,
		DemandRev:    &dRev,
		PoolRev:      &pRev,
		UpsertReady: []contract.ReadyTaskView{
			{TaskName: "t_unlock", Generation: 1, RequiredRole: contract.RoleWorker, DependencyUnlocking: true, CriticalPathWeight: 20, OwnedPathsDigest: "path-shared", Vector: contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 2048}},
			{TaskName: "t_conflict", Generation: 1, RequiredRole: contract.RoleWorker, CriticalPathWeight: 10, OwnedPathsDigest: "path-shared", Vector: contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 2048}},
			{TaskName: "t_exec", Generation: 1, RequiredRole: contract.RoleExec, CriticalPathWeight: 5, OwnedPathsDigest: "path-other", Vector: contract.ResourceVector{CPUMilli: 500, MemoryMiB: 1024}},
		},
		UpsertBlocked: []contract.BlockedTaskView{
			{TaskName: "b_dep_1", Blocker: contract.BlockerDependency, Reason: contract.ReasonWaitingDependency},
			{TaskName: "b_dep_2", Blocker: contract.BlockerDependency, Reason: contract.ReasonWaitingDependency},
			{TaskName: "b_ws_1", Blocker: contract.BlockerWorkspaceConflict, Reason: contract.ReasonWorkspaceConflict},
		},
		UpsertActive: []contract.ActiveLeaseView{
			{TaskName: "a_1", Generation: 1, MemberName: "worker-1", MemberRole: contract.RoleWorker, SafeYieldPoint: true},
		},
		UpsertReviews: []contract.EligibleReviewView{
			{ReviewID: "rev-1", TaskName: "done_1", Generation: 1, AuthorMember: "worker-1", RequiredWitness: 2, Vector: contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 2048}},
			{ReviewID: "rev-2", TaskName: "done_2", Generation: 1, AuthorMember: "worker-1", RequiredWitness: 2, Vector: contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 2048}},
		},
	})
	if err != nil {
		t.Fatalf("ApplyDelta 1: %v", err)
	}
	if stats.ReadyCount != 3 || stats.DependencyUnlockCount != 1 || stats.OwnerConflictCount != 1 ||
		stats.BlockedCount != 3 || stats.BlockerByReason[contract.ReasonWaitingDependency] != 2 ||
		stats.BlockerByReason[contract.ReasonWorkspaceConflict] != 1 || stats.EligibleReviewCount != 2 ||
		stats.ActiveLeaseCount != 1 || stats.SafeYieldLeaseCount != 1 || stats.ReadyByRole[contract.RoleExec] != 1 {
		t.Fatalf("unexpected incremental stats after delta 1: %+v", stats)
	}

	// Incremental delta 2: transition t_conflict from Ready -> Active and b_dep_1 from Blocked -> Ready.
	wRev2 := uint64(2)
	stats2, err := idx.ApplyDelta("swarm-inc", FrontierDelta{
		WorkforceRev: &wRev2,
		UpsertActive: []contract.ActiveLeaseView{
			{TaskName: "t_conflict", Generation: 1, MemberName: "worker-2", MemberRole: contract.RoleWorker},
		},
		UpsertReady: []contract.ReadyTaskView{
			{TaskName: "b_dep_1", Generation: 1, RequiredRole: contract.RoleWorker, OwnedPathsDigest: "path-clean", Vector: contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 2048}},
		},
		RemoveReviews: []string{"rev-1"},
	})
	if err != nil {
		t.Fatalf("ApplyDelta 2: %v", err)
	}
	if stats2.ReadyCount != 3 || stats2.BlockedCount != 2 || stats2.ActiveLeaseCount != 2 ||
		stats2.OwnerConflictCount != 0 || stats2.EligibleReviewCount != 1 ||
		stats2.BlockerByReason[contract.ReasonWaitingDependency] != 1 {
		t.Fatalf("unexpected incremental stats after delta 2: %+v", stats2)
	}

	// Monotonic revision guard rejects stale workforce rev without partial mutation.
	staleRev := uint64(1)
	if _, err := idx.ApplyDelta("swarm-inc", FrontierDelta{
		WorkforceRev:         &staleRev,
		RequireMonotonicRevs: true,
		RemoveTasks:          []string{"t_exec"},
	}); err == nil {
		t.Fatal("expected monotonic revision rejection")
	}
	afterReject, _ := idx.Summary("swarm-inc")
	if afterReject.ReadyCount != 3 {
		t.Fatalf("failed delta must not mutate index; ReadyCount=%d", afterReject.ReadyCount)
	}

	// TurnEvent deduplication, gap detection, and chatter vs verified progress.
	mkEv := func(id string, seq uint64, prog contract.ProgressDelta) contract.TurnEvent {
		return contract.TurnEvent{
			SchemaVersion:      contract.SchemaVersion,
			EventID:            id,
			Source:             contract.SourceDriver,
			Runtime:            contract.RuntimeCodex,
			SessionIncarnation: "sess-inc-1",
			SwarmID:            "swarm-inc",
			RootSwarmID:        "swarm-inc",
			MemberName:         "worker-1",
			MemberRole:         contract.RoleWorker,
			LogicalTurnID:      "turn-" + id,
			Phase:              contract.PhasePostTurn,
			MonotonicSeq:       seq,
			ObservedAt:         baseUTC.Add(time.Duration(seq) * time.Second),
			BootElapsed:        time.Duration(seq) * time.Second,
			Progress:           prog,
		}
	}
	// Three turns of chatter/retries without verified progress -> TurnsSinceProgress = 3 (stall).
	for i := uint64(1); i <= 3; i++ {
		res, err := idx.ObserveTurn(mkEv("ev-chat-"+string(rune('0'+i)), i, contract.ProgressDelta{Messages: 5, Heartbeats: 3, Retries: 1}))
		if err != nil || res.Duplicate {
			t.Fatalf("observe chatter %d failed: %+v %v", i, res, err)
		}
	}
	// Duplicate delivery is idempotent.
	if dup, err := idx.ObserveTurn(mkEv("ev-chat-1", 1, contract.ProgressDelta{Messages: 5})); err != nil || !dup.Duplicate {
		t.Fatalf("expected duplicate detection, got %+v %v", dup, err)
	}
	stChat, _ := idx.Summary("swarm-inc")
	if stChat.TurnsSinceProgress != 3 {
		t.Fatalf("TurnsSinceProgress = %d, want 3 (chatter is not progress)", stChat.TurnsSinceProgress)
	}

	// BuildSnapshot from incremental index and verify Progress flags stall!
	snapMeta := SnapshotMeta{
		SnapshotID:     "snap-inc-1",
		TriggerEventID: "ev-chat-3",
		TriggerPhase:   contract.PhasePostTurn,
		ObservedAt:     baseUTC.Add(4 * time.Second),
		BootID:         "boot-1",
		BootElapsed:    4 * time.Second,
		PolicyVersion:  DefaultDeterministicPolicyVersion,
		Workforce:      contract.WorkforceCounts{Desired: 2, Admitted: 2, Active: 2, AdditionalOpenings: 10, MaxMemberSlots: 12},
		Pool: contract.PoolCapacitySnapshot{
			PoolID: "pool-1", PoolIncarnation: "inc-1", OwnerEpoch: 1,
			Envelope: contract.ResourceVector{CPUMilli: 16000, MemoryMiB: 32768},
			Used:     contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096},
			Free:     contract.ResourceVector{CPUMilli: 14000, MemoryMiB: 28672},
		},
		Quota: contract.QuotaSnapshot{QuotaRev: 1, BudgetRemainingPct: 85, QuotaRemainingPct: 85},
	}
	snap1, err := idx.BuildSnapshot("swarm-inc", snapMeta)
	if err != nil {
		t.Fatalf("BuildSnapshot: %v", err)
	}
	eval := NewDeterministicEvaluator(Config{Index: idx})
	batch1, err := eval.Evaluate(context.Background(), snap1)
	if err != nil {
		t.Fatalf("Evaluate snap1: %v", err)
	}
	assertAllEightValid(t, batch1)
	if batch1.Dispositions.Progress.Status != contract.DispositionBlocked {
		t.Fatalf("expected Progress=blocked on chatter stall, got %+v", batch1.Dispositions.Progress)
	}

	// Next turn has a sequence gap (seq 6 -> missing 4,5) AND verified progress -> resets stall!
	gapRes, err := idx.ObserveTurn(mkEv("ev-progress-6", 6, contract.ProgressDelta{VerifiedCheckpoints: 1}))
	if err != nil || !gapRes.GapDetected || gapRes.MissingCount != 2 {
		t.Fatalf("expected gap of 2, got %+v %v", gapRes, err)
	}
	snapMeta2 := snapMeta
	snapMeta2.SnapshotID = "snap-inc-2"
	snapMeta2.TriggerEventID = "ev-progress-6"
	snap2, err := idx.BuildSnapshot("swarm-inc", snapMeta2)
	if err != nil {
		t.Fatalf("BuildSnapshot 2: %v", err)
	}
	batch2, err := eval.Evaluate(context.Background(), snap2)
	if err != nil {
		t.Fatalf("Evaluate snap2: %v", err)
	}
	assertAllEightValid(t, batch2)
	if batch2.Dispositions.Progress.Status != contract.DispositionKeep {
		t.Fatalf("expected Progress=keep after verified checkpoint, got %+v", batch2.Dispositions.Progress)
	}
	// Unchanged dimensions (Models, Cooperation, Graph) must report ReusedFromSnapshotID == "snap-inc-1"
	// without skipping any dimension (Revision 5 §1.2).
	if batch2.Dispositions.Models.ReusedFromSnapshotID != "snap-inc-1" {
		t.Fatalf("expected Models to reuse validated calculation from snap-inc-1, got %+v", batch2.Dispositions.Models)
	}
	if batch2.Dispositions.Graph.ReusedFromSnapshotID != "snap-inc-1" {
		t.Fatalf("expected Graph to reuse validated calculation from snap-inc-1, got %+v", batch2.Dispositions.Graph)
	}
}

func TestBlockersAcceleratorsAndNoFutureWithholding(t *testing.T) {
	fixtures := loadFixturesOrFail(t)
	base := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	eval := NewDeterministicEvaluator(Config{})

	t.Run("pool_cordoned_stops_launches", func(t *testing.T) {
		s := base.Clone()
		s.Pool.Cordoned = true
		s.Pool.CordonReason = contract.ReasonPoolCordoned
		b, err := eval.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertAllEightValid(t, b)
		if len(b.Actions) != 0 || b.Dispositions.Resources.Status != contract.DispositionBlocked || b.NoChangeReason != contract.ReasonPoolCordoned {
			t.Fatalf("expected cordoned block with 0 actions, got actions=%d res=%+v why=%s", len(b.Actions), b.Dispositions.Resources, b.NoChangeReason)
		}
	})

	t.Run("pressure_pause_stops_launches", func(t *testing.T) {
		s := base.Clone()
		s.Pool.Pressure.PauseStarts = true
		b, err := eval.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertAllEightValid(t, b)
		if len(b.Actions) != 0 || b.Dispositions.Resources.LimitingDimension != "pressure_pause" {
			t.Fatalf("expected pressure_pause block, got %+v", b.Dispositions.Resources)
		}
	})

	t.Run("no_future_withholding_smaller_job_runs_while_larger_waits_memory", func(t *testing.T) {
		// Mirror Revision 5 §3:171 / ParkedReviewer fixture: 4c/4GiB free; 4c/6GiB waits on memory_mib while 2c/4GiB fits.
		s := base.Clone()
		s.Workforce.Parked = 0
		s.Pool.Envelope = contract.ResourceVector{CPUMilli: 16000, MemoryMiB: 32768}
		s.Pool.Used = contract.ResourceVector{CPUMilli: 12000, MemoryMiB: 28672}
		s.Pool.Free = contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096}
		s.Frontier.ReadyTasks = []contract.ReadyTaskView{
			{TaskName: "large_test", Generation: 1, RequiredRole: contract.RoleWorker, DependencyUnlocking: true, Vector: contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 6144}},
			{TaskName: "small_check", Generation: 1, RequiredRole: contract.RoleWorker, Vector: contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096}},
		}
		b, err := eval.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertAllEightValid(t, b)
		if totalPlannedStarts(b.Actions) != 1 || b.TargetActive != 6 {
			t.Fatalf("expected smaller job to start now (target=6, starts=1), got target=%d starts=%d", b.TargetActive, totalPlannedStarts(b.Actions))
		}
		if b.Dispositions.Resources.LimitingDimension != "memory_mib" {
			t.Fatalf("expected memory_mib limiting dimension for deferred large job, got %+v", b.Dispositions.Resources)
		}
	})

	t.Run("wildcard_and_exact_accelerator_packing", func(t *testing.T) {
		s := base.Clone()
		s.Workforce.Parked = 0
		s.Pool.Envelope = contract.ResourceVector{
			CPUMilli: 32000, MemoryMiB: 65536,
			Accelerators: []contract.AcceleratorReq{
				{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576},
				{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920},
			},
		}
		s.Pool.Free = s.Pool.Envelope.Clone()
		s.Frontier.ReadyTasks = []contract.ReadyTaskView{
			{TaskName: "gpu_wild_1", Generation: 1, RequiredRole: contract.RoleWorker, Vector: contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096, Accelerators: []contract.AcceleratorReq{{Count: 1, MinVRAMMiB: 16384}}}},
			{TaskName: "gpu_exact_a100", Generation: 1, RequiredRole: contract.RoleWorker, Vector: contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096, Accelerators: []contract.AcceleratorReq{{Model: "nvidia-a100", Count: 1}}}},
			{TaskName: "gpu_overflow", Generation: 1, RequiredRole: contract.RoleWorker, Vector: contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096, Accelerators: []contract.AcceleratorReq{{Count: 1, MinVRAMMiB: 16384}}}},
		}
		b, err := eval.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertAllEightValid(t, b)
		if totalPlannedStarts(b.Actions) != 2 {
			t.Fatalf("expected 2 GPU jobs to pack (l4 + a100) and 3rd deferred, got starts=%d", totalPlannedStarts(b.Actions))
		}
		if b.Dispositions.Resources.Reason != contract.ReasonWaitingAccelerator {
			t.Fatalf("expected waiting_accelerator on 3rd GPU job, got %+v", b.Dispositions.Resources)
		}
	})

	t.Run("impossible_profile_exceeding_envelope", func(t *testing.T) {
		s := base.Clone()
		s.Workforce.Parked = 0
		s.Frontier.ReadyTasks = []contract.ReadyTaskView{
			{TaskName: "huge_job", Generation: 1, RequiredRole: contract.RoleWorker, Vector: contract.ResourceVector{CPUMilli: 999000, MemoryMiB: 2048}},
		}
		b, err := eval.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertAllEightValid(t, b)
		if len(b.Actions) != 0 || b.Dispositions.Resources.Reason != contract.ReasonImpossibleProfile {
			t.Fatalf("expected impossible_profile block, got %+v", b.Dispositions.Resources)
		}
	})

	t.Run("budget_exhausted_routes_to_zero_model_helper_or_blocks", func(t *testing.T) {
		s := base.Clone()
		s.Quota = contract.QuotaSnapshot{QuotaRev: 2, BudgetRemainingPct: 0, QuotaRemainingPct: 50}
		b, err := eval.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertAllEightValid(t, b)
		if b.Dispositions.Models.Status != contract.DispositionBlocked || b.Dispositions.Models.Reason != contract.ReasonBudgetExhausted {
			t.Fatalf("expected Models blocked on budget_exhausted, got %+v", b.Dispositions.Models)
		}

		// With an available zero-model helper, Models recommends ActionInvokeHelper.
		s.Quota.AvailableHelpers = []string{"go-test-runner"}
		bHelp, err := eval.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate with helper: %v", err)
		}
		assertAllEightValid(t, bHelp)
		foundHelper := false
		for _, a := range bHelp.Actions {
			if a.Kind == contract.ActionInvokeHelper && a.Params.HelperName == "go-test-runner" {
				foundHelper = true
			}
		}
		if !foundHelper {
			t.Fatalf("expected ActionInvokeHelper when helper available, got %+v", bHelp.Actions)
		}
	})

	t.Run("explicit_model_pin_never_overridden", func(t *testing.T) {
		s := base.Clone()
		s.Frontier.ReadyTasks = nil
		s.Quota = contract.QuotaSnapshot{QuotaRev: 2, BudgetRemainingPct: 10, QuotaRemainingPct: 10, PinnedMembers: []string{"worker-01"}}
		for i := range s.Frontier.ActiveLeases {
			s.Frontier.ActiveLeases[i].ModelPinned = true
		}
		b, err := eval.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertAllEightValid(t, b)
		if b.Dispositions.Models.Reason != contract.ReasonPinProtected {
			t.Fatalf("expected pin_protected, got %+v", b.Dispositions.Models)
		}
		for _, a := range b.Actions {
			if a.Kind == contract.ActionTaperModel || a.Kind == contract.ActionEscalateModel {
				t.Fatalf("must not emit model switch for pinned members: %+v", a)
			}
		}
	})

	t.Run("coverage_gap_maps_to_unknown_and_strips_settlement", func(t *testing.T) {
		s := base.Clone()
		s.Frontier.ReadyTasks = nil
		s.Frontier.ActiveLeases = nil
		s.Workforce.Active = 0
		s.Workforce.Desired = 0
		s.DriverCoverage = []contract.DriverCoverageStatus{
			{Runtime: contract.RuntimeClaude, MemberRole: contract.RoleWorker, CoverageGap: true, GapReason: contract.ReasonCoverageGap},
		}
		b, err := eval.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertAllEightValid(t, b)
		if b.Dispositions.Progress.Status != contract.DispositionUnknown || b.Dispositions.Progress.Reason != contract.ReasonCoverageGap {
			t.Fatalf("expected Progress=unknown (coverage_gap), got %+v", b.Dispositions.Progress)
		}
		for _, a := range b.Actions {
			if a.Kind == contract.ActionProposeSettlement || a.Kind == contract.ActionSplitTask || a.Kind == contract.ActionMergeTasks {
				t.Fatalf("forbidden action %s emitted with unknown disposition", a.Kind)
			}
		}
	})
}

func TestObservedNoChangeContractionYieldSettlementAndDamping(t *testing.T) {
	fixtures := loadFixturesOrFail(t)
	base := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	eval := NewDeterministicEvaluator(Config{})

	t.Run("observed_no_change_when_aligned", func(t *testing.T) {
		s := base.Clone()
		s.Frontier.ReadyTasks = nil
		s.Frontier.SerialFrontier = false
		s.Workforce.AdditionalOpenings = 0
		b, err := eval.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertAllEightValid(t, b)
		if len(b.Actions) != 0 || b.NoChangeReason == "" || b.NoChangeExplanation == "" {
			t.Fatalf("expected observed no-change with explanation, got actions=%d reason=%q expl=%q", len(b.Actions), b.NoChangeReason, b.NoChangeExplanation)
		}
	})

	t.Run("elastic_contraction_64_to_10", func(t *testing.T) {
		s := base.Clone()
		s.Frontier.ReadyTasks = nil
		s.Workforce.Desired = 10
		s.Workforce.Active = 64
		s.Workforce.Starting = 0
		s.Workforce.MaxMemberSlots = 64
		s.Workforce.AdditionalOpenings = 0
		s.Frontier.ActiveLeases = make([]contract.ActiveLeaseView, 10)
		for i := range s.Frontier.ActiveLeases {
			s.Frontier.ActiveLeases[i] = contract.ActiveLeaseView{
				TaskName: "keep_" + string(rune('a'+i)), Generation: 1,
				MemberName: "worker-" + string(rune('a'+i)), MemberRole: contract.RoleWorker,
			}
		}
		b, err := eval.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		assertAllEightValid(t, b)
		if b.TargetActive != 10 {
			t.Fatalf("TargetActive = %d, want 10", b.TargetActive)
		}
		if len(b.Actions) != 1 || b.Actions[0].Kind != contract.ActionContract || b.Actions[0].Params.DeltaSlots != -54 {
			t.Fatalf("expected ActionContract DeltaSlots=-54, got %+v", b.Actions)
		}
	})

	t.Run("cooperation_voluntary_yield_and_starvation_warning", func(t *testing.T) {
		s := base.Clone()
		s.Frontier.ReadyTasks = nil
		s.Frontier.ActiveLeases[0].SafeYieldPoint = true
		s.Pool.Contention = contract.DemandPressureSummary{
			WaitingSwarmCount:  1,
			BlockedSwarmCount:  1,
			OldestEligibleWait: 45 * time.Second,
			HighestWaitingBand: contract.PriorityHigh,
		}
		b, err := eval.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate yield: %v", err)
		}
		assertAllEightValid(t, b)
		if b.Dispositions.Cooperation.Status != contract.DispositionAct || len(b.Actions) != 1 || b.Actions[0].Kind != contract.ActionYield {
			t.Fatalf("expected voluntary ActionYield, got disp=%+v actions=%+v", b.Dispositions.Cooperation, b.Actions)
		}

		// Without safe yield and wait > 60s -> explicit starvation risk reported.
		s.Frontier.ActiveLeases[0].SafeYieldPoint = false
		s.Pool.Contention.OldestEligibleWait = 90 * time.Second
		bStarve, err := eval.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate starvation: %v", err)
		}
		assertAllEightValid(t, bStarve)
		if bStarve.Dispositions.Cooperation.Reason != contract.ReasonStarvationRisk {
			t.Fatalf("expected starvation_risk disposition, got %+v", bStarve.Dispositions.Cooperation)
		}
	})

	t.Run("coordinator_propose_settlement_vs_worker_denied", func(t *testing.T) {
		s := base.Clone()
		s.Frontier.ReadyTasks = nil
		s.Frontier.ActiveLeases = nil
		s.Workforce.Active = 0
		s.Workforce.Desired = 0
		s.Workforce.AdditionalOpenings = 0

		bCoord, err := eval.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate coordinator settlement: %v", err)
		}
		assertAllEightValid(t, bCoord)
		if len(bCoord.Actions) != 1 || bCoord.Actions[0].Kind != contract.ActionProposeSettlement || bCoord.Actions[0].AuthorityMode != contract.AuthorityProposalOnly {
			t.Fatalf("expected proposal_only ActionProposeSettlement, got %+v", bCoord.Actions)
		}

		workerEval := NewDeterministicEvaluator(Config{ActorRole: contract.RoleWorker})
		bWorker, err := workerEval.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate worker settlement: %v", err)
		}
		assertAllEightValid(t, bWorker)
		if len(bWorker.Actions) != 0 || bWorker.Dispositions.Completion.Reason != contract.ReasonAuthorityExceeded {
			t.Fatalf("worker must not emit propose_settlement: disp=%+v actions=%+v", bWorker.Dispositions.Completion, bWorker.Actions)
		}
	})

	t.Run("damping_prevents_self_trigger_unchanged_but_never_blocks_genuine_opening", func(t *testing.T) {
		idx := NewFrontierIndex()
		s := base.Clone()
		if err := idx.SeedFromSnapshot(s); err != nil {
			t.Fatalf("SeedFromSnapshot: %v", err)
		}
		dampedEval := NewDeterministicEvaluator(Config{Index: idx, DisableCoalescing: true})

		// Record that an expand was committed at this exact unchanged material state.
		idx.RecordCommittedDirection(s.SwarmID, "expand", s)

		// Unchanged state must dampen recursive self-triggering expand.
		bDamped, err := dampedEval.Evaluate(context.Background(), s)
		if err != nil {
			t.Fatalf("Evaluate damped: %v", err)
		}
		assertAllEightValid(t, bDamped)
		if len(bDamped.Actions) != 0 {
			t.Fatalf("expected recursive self-trigger expand to be dampened under unchanged state, got %+v", bDamped.Actions)
		}

		// Material change (genuine new PoolRev opening) MUST NOT be dampened!
		sOpen := s.Clone()
		sOpen.SnapshotID = "snap-genuine-opening"
		sOpen.PoolRev++
		bOpen, err := dampedEval.Evaluate(context.Background(), sOpen)
		if err != nil {
			t.Fatalf("Evaluate genuine opening: %v", err)
		}
		assertAllEightValid(t, bOpen)
		if bOpen.TargetActive != 65 || len(bOpen.Actions) == 0 {
			t.Fatalf("genuine new opening must NEVER be dampened, got target=%d actions=%d", bOpen.TargetActive, len(bOpen.Actions))
		}
	})
}
