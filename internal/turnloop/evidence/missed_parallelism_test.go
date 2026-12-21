package evidence

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func TestMissedParallelismGoldenFixtures_350_120_0(t *testing.T) {
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	if len(fixtures.MissedParallelism.Cases) != 3 {
		t.Fatalf("expected 3 missed parallelism golden cases, got %d", len(fixtures.MissedParallelism.Cases))
	}

	wantSeconds := []float64{350, 120, 0}
	store := NewStore(Config{})
	ctx := context.Background()

	for i, tc := range fixtures.MissedParallelism.Cases {
		got, err := tc.Sample.ComputeMissedTaskSeconds()
		if err != nil {
			t.Fatalf("case[%d] %s ComputeMissedTaskSeconds: %v", i, tc.Name, err)
		}
		if math.Abs(got-tc.ExpectedTaskSecs) > 1e-6 || math.Abs(got-wantSeconds[i]) > 1e-6 {
			t.Fatalf("case[%d] %s: got %.2f task-seconds, want %.2f (golden %.2f)",
				i, tc.Name, got, wantSeconds[i], tc.ExpectedTaskSecs)
		}
		if err := store.RecordMissedParallelism(ctx, tc.Sample); err != nil {
			t.Fatalf("case[%d] %s RecordMissedParallelism: %v", i, tc.Name, err)
		}
	}

	snap := store.MissedParallelismSnapshot()
	if math.Abs(snap.TotalMissedTaskSeconds-470) > 1e-6 {
		t.Fatalf("total missed task-seconds = %.2f, want 470", snap.TotalMissedTaskSeconds)
	}
	if math.Abs(snap.ExactMissedTaskSeconds-470) > 1e-6 {
		t.Fatalf("exact missed task-seconds = %.2f, want 470", snap.ExactMissedTaskSeconds)
	}
	if snap.LowerBoundMissedTaskSeconds != 0 || snap.ContainsLowerBound {
		t.Fatalf("unexpected lower bound flag: %+v", snap)
	}
	if snap.KnownIntervalCount != 3 || snap.UnknownIntervalCount != 0 {
		t.Fatalf("interval counts known=%d unknown=%d, want 3/0", snap.KnownIntervalCount, snap.UnknownIntervalCount)
	}
	if snap.BlockersByReason[contract.ReasonWaitingMemory] != 23 {
		t.Fatalf("waiting_memory blocker count = %d, want 23", snap.BlockersByReason[contract.ReasonWaitingMemory])
	}
}

func TestMissedParallelismEventIndexed_350_120_0(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 20, 4, 0, 0, 0, time.UTC)
	unitVec := contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024}

	makeCandidates := func(n int, pending int) []RunnableCandidate {
		out := make([]RunnableCandidate, n)
		for i := 0; i < n; i++ {
			out[i] = RunnableCandidate{
				CandidateID:   fmt.Sprintf("task-%02d", i+1),
				Vector:        unitVec,
				PendingLaunch: i < pending,
			}
		}
		return out
	}

	// Case 1: 40 ready (5 running, 35 unassigned), pool fits all 35 -> 10s * 35 = 350 task-seconds.
	t.Run("350_task_seconds_full_fit", func(t *testing.T) {
		store := NewStore(Config{})
		_, fit0, err := store.ObservePoolState(ctx, PoolStateEvent{
			EventID:    "ev-1",
			ObservedAt: t0,
			PoolFree:   contract.ResourceVector{CPUMilli: 40000, MemoryMiB: 40960},
			Swarms: []SwarmPoolState{{
				SwarmID:      "swm-case-350",
				RunningCount: 5,
				Candidates:   makeCandidates(35, 0),
			}},
		})
		if err != nil {
			t.Fatalf("ObservePoolState t0: %v", err)
		}
		if fit0.ReadyTotal != 40 || fit0.JointlyFeasibleExtra != 35 || fit0.IsLowerBound {
			t.Fatalf("unexpected fit0: %+v", fit0)
		}
		closed, _, err := store.ObservePoolState(ctx, PoolStateEvent{
			EventID:    "ev-2",
			ObservedAt: t0.Add(10 * time.Second),
			PoolFree:   contract.ResourceVector{CPUMilli: 5000, MemoryMiB: 5120},
			Swarms: []SwarmPoolState{{
				SwarmID:      "swm-case-350",
				RunningCount: 40,
			}},
		})
		if err != nil {
			t.Fatalf("ObservePoolState t1: %v", err)
		}
		if closed == nil || math.Abs(closed.MissedTaskSeconds-350) > 1e-6 || closed.IsLowerBound {
			t.Fatalf("closed sample = %+v, want 350 exact", closed)
		}
	})

	// Case 2: 40 ready (5 running, 35 unassigned), shared pool memory fits only 12 -> 10s * 12 = 120 task-seconds.
	t.Run("120_task_seconds_memory_limited", func(t *testing.T) {
		store := NewStore(Config{})
		_, fit0, err := store.ObservePoolState(ctx, PoolStateEvent{
			EventID:    "ev-1",
			ObservedAt: t0,
			PoolFree:   contract.ResourceVector{CPUMilli: 40000, MemoryMiB: 12 * 1024},
			Swarms: []SwarmPoolState{{
				SwarmID:      "swm-case-120",
				RunningCount: 5,
				Candidates:   makeCandidates(35, 0),
			}},
		})
		if err != nil {
			t.Fatalf("ObservePoolState t0: %v", err)
		}
		if fit0.JointlyFeasibleExtra != 12 || fit0.BlockersByReason[contract.ReasonWaitingMemory] != 23 {
			t.Fatalf("unexpected fit0: %+v", fit0)
		}
		closed, _, err := store.ObservePoolState(ctx, PoolStateEvent{
			EventID:    "ev-2",
			ObservedAt: t0.Add(10 * time.Second),
			PoolFree:   contract.ResourceVector{CPUMilli: 28000, MemoryMiB: 0},
			Swarms: []SwarmPoolState{{
				SwarmID:      "swm-case-120",
				RunningCount: 17,
			}},
		})
		if err != nil {
			t.Fatalf("ObservePoolState t1: %v", err)
		}
		if closed == nil || math.Abs(closed.MissedTaskSeconds-120) > 1e-6 || closed.IsLowerBound {
			t.Fatalf("closed sample = %+v, want 120 exact", closed)
		}
	})

	// Case 3: 40 ready (5 running, 35 pending launches) -> 0 task-seconds (tested both via candidate flags and SwarmPoolState count).
	t.Run("0_task_seconds_pending_starts_excluded", func(t *testing.T) {
		for _, mode := range []string{"per_candidate_flag", "swarm_pending_count"} {
			t.Run(mode, func(t *testing.T) {
				store := NewStore(Config{})
				sw := SwarmPoolState{
					SwarmID:      "swm-case-0",
					RunningCount: 5,
				}
				if mode == "per_candidate_flag" {
					sw.Candidates = makeCandidates(35, 35)
				} else {
					sw.PendingLaunchCount = 35
					sw.Candidates = makeCandidates(35, 0)
				}
				_, fit0, err := store.ObservePoolState(ctx, PoolStateEvent{
					EventID:    "ev-1",
					ObservedAt: t0,
					PoolFree:   contract.ResourceVector{CPUMilli: 40000, MemoryMiB: 40960},
					Swarms:     []SwarmPoolState{sw},
				})
				if err != nil {
					t.Fatalf("ObservePoolState t0: %v", err)
				}
				if fit0.PendingLaunchCount != 35 || fit0.JointlyFeasibleExtra != 0 {
					t.Fatalf("mode %s fit0 = %+v, want pending=35 feasible=0", mode, fit0)
				}
				closed, _, err := store.ObservePoolState(ctx, PoolStateEvent{
					EventID:    "ev-2",
					ObservedAt: t0.Add(10 * time.Second),
					PoolFree:   contract.ResourceVector{CPUMilli: 5000, MemoryMiB: 5120},
					Swarms: []SwarmPoolState{{
						SwarmID:      "swm-case-0",
						RunningCount: 40,
					}},
				})
				if err != nil {
					t.Fatalf("ObservePoolState t1: %v", err)
				}
				if closed == nil || closed.MissedTaskSeconds != 0 || closed.PendingLaunchCount != 35 {
					t.Fatalf("mode %s closed = %+v, want 0 task-seconds", mode, closed)
				}
			})
		}
	})
}

func TestMissedParallelismSharedPoolNoDoubleCounting(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 20, 4, 10, 0, 0, time.UTC)

	t.Run("shared_cpu_and_memory_across_two_swarms", func(t *testing.T) {
		store := NewStore(Config{})
		vec := contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096}
		mk := func(prefix string, n int) []RunnableCandidate {
			out := make([]RunnableCandidate, n)
			for i := 0; i < n; i++ {
				out[i] = RunnableCandidate{CandidateID: fmt.Sprintf("%s-%d", prefix, i), Vector: vec}
			}
			return out
		}
		// Pool free = 8000m CPU, 16384 MiB RAM -> fits ONLY 4 tasks TOTAL across BOTH swarms,
		// even though Swarm A alone could fit 4 and Swarm B alone could fit 4.
		_, fit, err := store.ObservePoolState(ctx, PoolStateEvent{
			EventID:    "shared-1",
			ObservedAt: t0,
			PoolFree:   contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 16384},
			Swarms: []SwarmPoolState{
				{SwarmID: "swm-20261220-alpha", RunningCount: 1, Candidates: mk("a", 6)},
				{SwarmID: "swm-20261220-beta", RunningCount: 1, Candidates: mk("b", 6)},
			},
		})
		if err != nil {
			t.Fatalf("ObservePoolState: %v", err)
		}
		if fit.JointlyFeasibleExtra != 4 {
			t.Fatalf("jointly feasible = %d, want 4 (no double counting across swarms)", fit.JointlyFeasibleExtra)
		}
		sumPerSwarm := 0
		for _, sw := range fit.PerSwarm {
			sumPerSwarm += sw.JointlyPackedExtra
			if strings.Contains(sw.SwarmCohort, "swm-") || !strings.HasPrefix(sw.SwarmCohort, "cohort-") {
				t.Fatalf("expected opaque cohort key, got %q", sw.SwarmCohort)
			}
		}
		if sumPerSwarm != 4 {
			t.Fatalf("sum(PerSwarm.JointlyPackedExtra) = %d, want 4", sumPerSwarm)
		}

		closed, _, err := store.ObservePoolState(ctx, PoolStateEvent{
			EventID:    "shared-2",
			ObservedAt: t0.Add(10 * time.Second),
			PoolFree:   contract.ResourceVector{},
			Swarms:     []SwarmPoolState{{SwarmID: "swm-20261220-alpha", RunningCount: 5}},
		})
		if err != nil {
			t.Fatalf("ObservePoolState t1: %v", err)
		}
		if math.Abs(closed.MissedTaskSeconds-40) > 1e-6 {
			t.Fatalf("missed task-seconds = %.2f, want 40 (not 80)", closed.MissedTaskSeconds)
		}
		if err := store.AuditAllPublicViews(); err != nil {
			t.Fatalf("AuditAllPublicViews failed: %v", err)
		}
	})

	t.Run("shared_exact_and_wildcard_accelerators", func(t *testing.T) {
		poolFree := contract.ResourceVector{
			CPUMilli:  64000,
			MemoryMiB: 256000,
			Accelerators: []contract.AcceleratorReq{
				{Model: "H100", Count: 2, MinVRAMMiB: 81920},
				{Model: "L4", Count: 1, MinVRAMMiB: 24576},
			},
		}
		ev := PoolStateEvent{
			EventID:    "accel-1",
			ObservedAt: t0,
			PoolFree:   poolFree,
			Swarms: []SwarmPoolState{
				{
					SwarmID: "swm-accel-a",
					Candidates: []RunnableCandidate{
						{CandidateID: "a1", Vector: contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 16384, Accelerators: []contract.AcceleratorReq{{Model: "H100", Count: 1, MinVRAMMiB: 81920}}}},
						{CandidateID: "a2", Vector: contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 16384, Accelerators: []contract.AcceleratorReq{{Model: "H100", Count: 1, MinVRAMMiB: 81920}}}},
					},
				},
				{
					SwarmID: "swm-accel-b",
					Candidates: []RunnableCandidate{
						{CandidateID: "b1", Vector: contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 16384, Accelerators: []contract.AcceleratorReq{{Count: 1, MinVRAMMiB: 24576}}}},
						{CandidateID: "b2", Vector: contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 16384, Accelerators: []contract.AcceleratorReq{{Count: 1, MinVRAMMiB: 24576}}}},
					},
				},
			},
		}
		fit, err := EvaluateJointFit(ev, DefaultExactPackingLimit)
		if err != nil {
			t.Fatalf("EvaluateJointFit: %v", err)
		}
		if fit.JointlyFeasibleExtra != 3 {
			t.Fatalf("jointly feasible accel tasks = %d, want 3 (2 H100 + 1 L4)", fit.JointlyFeasibleExtra)
		}
		if fit.BlockersByReason[contract.ReasonWaitingAccelerator] != 1 {
			t.Fatalf("waiting_accelerator = %d, want 1", fit.BlockersByReason[contract.ReasonWaitingAccelerator])
		}
	})
}

func TestMissedParallelismHeterogeneousExactVsLowerBound(t *testing.T) {
	t0 := time.Date(2026, 12, 20, 4, 20, 0, 0, time.UTC)

	// Small heterogeneous set where exact branch-and-bound finds optimal 3 items
	// while naive weight-sorted greedy would pick a different subset or tie.
	t.Run("small_heterogeneous_exact", func(t *testing.T) {
		ev := PoolStateEvent{
			EventID:    "het-exact",
			ObservedAt: t0,
			PoolFree:   contract.ResourceVector{CPUMilli: 6000, MemoryMiB: 6000},
			Swarms: []SwarmPoolState{{
				SwarmID: "swm-het-1",
				Candidates: []RunnableCandidate{
					{CandidateID: "c1", Vector: contract.ResourceVector{CPUMilli: 4500, MemoryMiB: 500}},
					{CandidateID: "c2", Vector: contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 2000}},
					{CandidateID: "c3", Vector: contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 2000}},
					{CandidateID: "c4", Vector: contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 2000}},
				},
			}},
		}
		fit, err := EvaluateJointFit(ev, 16)
		if err != nil {
			t.Fatalf("EvaluateJointFit: %v", err)
		}
		if fit.JointlyFeasibleExtra != 3 || fit.IsLowerBound {
			t.Fatalf("exact heterogeneous fit = %d lowerBound=%v, want 3 exact", fit.JointlyFeasibleExtra, fit.IsLowerBound)
		}
	})

	// Larger heterogeneous set exceeding ExactPackingLimit -> bounded greedy flagged IsLowerBound=true.
	t.Run("large_heterogeneous_lower_bound", func(t *testing.T) {
		store := NewStore(Config{ExactPackingLimit: 4})
		cands := make([]RunnableCandidate, 0, 12)
		for i := 0; i < 6; i++ {
			// CPU-heavy / RAM-light
			cands = append(cands, RunnableCandidate{
				CandidateID: fmt.Sprintf("cpu-%d", i),
				Vector:      contract.ResourceVector{CPUMilli: 3000, MemoryMiB: 512},
			})
			// CPU-light / RAM-heavy
			cands = append(cands, RunnableCandidate{
				CandidateID: fmt.Sprintf("mem-%d", i),
				Vector:      contract.ResourceVector{CPUMilli: 500, MemoryMiB: 3000},
			})
		}
		_, fit0, err := store.ObservePoolState(context.Background(), PoolStateEvent{
			EventID:    "lb-1",
			ObservedAt: t0,
			PoolFree:   contract.ResourceVector{CPUMilli: 7000, MemoryMiB: 7000},
			Swarms:     []SwarmPoolState{{SwarmID: "swm-lb", Candidates: cands}},
		})
		if err != nil {
			t.Fatalf("ObservePoolState: %v", err)
		}
		if !fit0.IsLowerBound || fit0.JointlyFeasibleExtra == 0 {
			t.Fatalf("expected IsLowerBound=true and positive count, got %+v", fit0)
		}
		closed, _, err := store.ObservePoolState(context.Background(), PoolStateEvent{
			EventID:    "lb-2",
			ObservedAt: t0.Add(5 * time.Second),
			PoolFree:   contract.ResourceVector{},
		})
		if err != nil {
			t.Fatalf("ObservePoolState t1: %v", err)
		}
		if closed == nil || !closed.IsLowerBound {
			t.Fatalf("expected closed lower-bound sample, got %+v", closed)
		}
		summary := store.MissedParallelismSnapshot()
		if !summary.ContainsLowerBound || summary.LowerBoundMissedTaskSeconds <= 0 || summary.ExactMissedTaskSeconds != 0 {
			t.Fatalf("expected lower-bound separation in summary, got %+v", summary)
		}
	})
}

func TestMissedParallelismUnknownGapsAndLatentSplits(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 20, 4, 30, 0, 0, time.UTC)
	store := NewStore(Config{MaxKnownGap: 30 * time.Second})
	unit := contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024}

	// Event 1: 2 ready tasks + 5 unapproved latent split candidates (must NOT inflate ready/missed).
	_, fit1, err := store.ObservePoolState(ctx, PoolStateEvent{
		EventID:    "u1",
		ObservedAt: t0,
		PoolFree:   contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 8192},
		Swarms: []SwarmPoolState{{
			SwarmID:          "swm-u",
			RunningCount:     1,
			LatentSplitCount: 5,
			Candidates: []RunnableCandidate{
				{CandidateID: "r1", Vector: unit},
				{CandidateID: "r2", Vector: unit},
			},
		}},
	})
	if err != nil {
		t.Fatalf("u1: %v", err)
	}
	if fit1.JointlyFeasibleExtra != 2 || fit1.LatentSplitCount != 5 {
		t.Fatalf("fit1 = %+v, want feasible=2 latent=5", fit1)
	}

	// Event 2 (+10s): closes known interval = 2 * 10 = 20 task-seconds; enters UnknownGap=true state.
	s1, _, err := store.ObservePoolState(ctx, PoolStateEvent{
		EventID:    "u2",
		ObservedAt: t0.Add(10 * time.Second),
		PoolFree:   contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 8192},
		UnknownGap: true,
		Swarms:     []SwarmPoolState{{SwarmID: "swm-u", LatentSplitCount: 7}},
	})
	if err != nil || s1 == nil || s1.UnknownInterval || math.Abs(s1.MissedTaskSeconds-20) > 1e-6 {
		t.Fatalf("u2 closed = %+v err=%v, want 20 known", s1, err)
	}

	// Event 3 (+25s): closes 15s unknown interval because u2 had UnknownGap=true.
	s2, _, err := store.ObservePoolState(ctx, PoolStateEvent{
		EventID:    "u3",
		ObservedAt: t0.Add(25 * time.Second),
		PoolFree:   contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 8192},
		Swarms:     []SwarmPoolState{{SwarmID: "swm-u", Candidates: []RunnableCandidate{{CandidateID: "r3", Vector: unit}}}},
	})
	if err != nil || s2 == nil || !s2.UnknownInterval || s2.MissedTaskSeconds != 0 {
		t.Fatalf("u3 closed = %+v err=%v, want 15s unknown", s2, err)
	}

	// Event 4 (+35s): closes 10s interval explicitly marked unknown via MarkPrecedingGapUnknown.
	s3, _, err := store.ObservePoolState(ctx, PoolStateEvent{
		EventID:                 "u4",
		ObservedAt:              t0.Add(35 * time.Second),
		PoolFree:                contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 8192},
		MarkPrecedingGapUnknown: true,
		Swarms:                  []SwarmPoolState{{SwarmID: "swm-u", Candidates: []RunnableCandidate{{CandidateID: "r4", Vector: unit}}}},
	})
	if err != nil || s3 == nil || !s3.UnknownInterval || s3.MissedTaskSeconds != 0 {
		t.Fatalf("u4 closed = %+v err=%v, want 10s unknown", s3, err)
	}

	// Event 5 (+95s, dt=60s > MaxKnownGap=30s): telemetry outage -> unknown interval (60s).
	s4, _, err := store.ObservePoolState(ctx, PoolStateEvent{
		EventID:    "u5",
		ObservedAt: t0.Add(95 * time.Second),
		PoolFree:   contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 8192},
		Swarms:     []SwarmPoolState{{SwarmID: "swm-u", LatentSplitCount: 2}},
	})
	if err != nil || s4 == nil || !s4.UnknownInterval || s4.MissedTaskSeconds != 0 {
		t.Fatalf("u5 closed = %+v err=%v, want 60s unknown", s4, err)
	}

	summary := store.MissedParallelismSnapshot()
	if math.Abs(summary.TotalMissedTaskSeconds-20) > 1e-6 {
		t.Fatalf("TotalMissedTaskSeconds = %.2f, want 20", summary.TotalMissedTaskSeconds)
	}
	if summary.KnownIntervalCount != 1 || math.Abs(summary.KnownIntervalSeconds-10) > 1e-6 {
		t.Fatalf("known count/sec = %d/%.2f, want 1/10", summary.KnownIntervalCount, summary.KnownIntervalSeconds)
	}
	if summary.UnknownIntervalCount != 3 || math.Abs(summary.UnknownIntervalSeconds-85) > 1e-6 {
		t.Fatalf("unknown count/sec = %d/%.2f, want 3/85", summary.UnknownIntervalCount, summary.UnknownIntervalSeconds)
	}
	if summary.MaxLatentSplitCount != 7 || summary.CurrentLatentSplitCount != 2 {
		t.Fatalf("latent splits current=%d max=%d, want 2/7", summary.CurrentLatentSplitCount, summary.MaxLatentSplitCount)
	}
}

func TestMissedParallelismBlockerTaxonomyIdempotencyAndOrder(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 20, 4, 40, 0, 0, time.UTC)
	unit := contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024}
	store := NewStore(Config{})

	ev1 := PoolStateEvent{
		EventID:    "blk-1",
		ObservedAt: t0,
		PoolFree:   contract.ResourceVector{CPUMilli: 10000, MemoryMiB: 10240},
		Swarms: []SwarmPoolState{{
			SwarmID:            "swm-blk",
			AdditionalOpenings: 1,
			EnforceOpeningsCap: true,
			Candidates: []RunnableCandidate{
				{CandidateID: "ok-1", Vector: unit},
				{CandidateID: "cap-overflow", Vector: unit},
				{CandidateID: "too-big-cpu", Vector: contract.ResourceVector{CPUMilli: 12000, MemoryMiB: 1024}},
				{CandidateID: "dep", Vector: unit, DependencyBlock: true},
				{CandidateID: "inp", Vector: unit, InputBlock: true},
				{CandidateID: "ws", Vector: unit, WorkspaceBlock: true},
				{CandidateID: "perm", Vector: unit, PermissionBlock: true},
				{CandidateID: "quota", Vector: unit, QuotaBlock: true},
				{CandidateID: "budget", Vector: unit, BudgetBlock: true},
				{CandidateID: "cap", Vector: unit, CapabilityBlock: true},
			},
		}},
	}
	_, fit, err := store.ObservePoolState(ctx, ev1)
	if err != nil {
		t.Fatalf("ObservePoolState ev1: %v", err)
	}
	if fit.JointlyFeasibleExtra != 1 {
		t.Fatalf("feasible = %d, want 1", fit.JointlyFeasibleExtra)
	}
	wantBlockers := map[contract.ReasonCode]int{
		contract.ReasonWaitingCapacity:   1,
		contract.ReasonWaitingCPU:        1,
		contract.ReasonWaitingDependency: 1,
		contract.ReasonWaitingInput:      1,
		contract.ReasonWorkspaceConflict: 1,
		contract.ReasonAuthorityExceeded: 1,
		contract.ReasonQuotaExhausted:    1,
		contract.ReasonBudgetExhausted:   1,
		contract.ReasonImpossibleProfile: 1,
	}
	for rc, want := range wantBlockers {
		if fit.BlockersByReason[rc] != want {
			t.Fatalf("blocker %s = %d, want %d (all=%+v)", rc, fit.BlockersByReason[rc], want, fit.BlockersByReason)
		}
	}
	// Total blocked count on swarm must equal 9 (no double counting).
	if fit.PerSwarm[0].BlockedCount != 9 {
		t.Fatalf("swarm blocked count = %d, want 9", fit.PerSwarm[0].BlockedCount)
	}

	// Duplicate EventID is idempotent no-op.
	if _, _, err := store.ObservePoolState(ctx, ev1); err != nil {
		t.Fatalf("duplicate event failed: %v", err)
	}

	// Out-of-order timestamp is rejected without mutating tracker.
	_, _, err = store.ObservePoolState(ctx, PoolStateEvent{
		EventID:    "blk-ooo",
		ObservedAt: t0.Add(-1 * time.Second),
		PoolFree:   contract.ResourceVector{CPUMilli: 10000, MemoryMiB: 10240},
	})
	if !errors.Is(err, ErrOutOfOrderTimestamp) {
		t.Fatalf("expected ErrOutOfOrderTimestamp, got %v", err)
	}

	// Pool cordoned / pressure pause blocks all candidates cleanly.
	fitCordoned, err := EvaluateJointFit(PoolStateEvent{
		EventID:      "cordoned",
		ObservedAt:   t0.Add(5 * time.Second),
		PoolFree:     contract.ResourceVector{CPUMilli: 10000, MemoryMiB: 10240},
		PoolCordoned: true,
		Swarms:       []SwarmPoolState{{SwarmID: "swm-c", Candidates: []RunnableCandidate{{CandidateID: "x", Vector: unit}}}},
	}, 16)
	if err != nil || fitCordoned.JointlyFeasibleExtra != 0 || fitCordoned.BlockersByReason[contract.ReasonPoolCordoned] != 1 {
		t.Fatalf("cordoned fit = %+v err=%v", fitCordoned, err)
	}
	fitPressure, err := EvaluateJointFit(PoolStateEvent{
		EventID:    "pressure",
		ObservedAt: t0.Add(6 * time.Second),
		PoolFree:   contract.ResourceVector{CPUMilli: 10000, MemoryMiB: 10240},
		Pressure:   contract.ResourcePressure{MemoryPressureHigh: true, PauseStarts: true},
		Swarms:     []SwarmPoolState{{SwarmID: "swm-p", Candidates: []RunnableCandidate{{CandidateID: "x", Vector: unit}}}},
	}, 16)
	if err != nil || fitPressure.JointlyFeasibleExtra != 0 || fitPressure.BlockersByReason[contract.ReasonWaitingMemory] != 1 {
		t.Fatalf("pressure fit = %+v err=%v", fitPressure, err)
	}
}
