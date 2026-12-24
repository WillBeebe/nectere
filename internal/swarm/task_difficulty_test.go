package swarm

import (
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/difficulty"
)

func TestTaskDifficultyAssessmentAndSplitProposal(t *testing.T) {
	t.Parallel()

	ro := AssessTaskDifficulty(TaskDifficultyInput{
		OwnedPaths: []string{"internal/swarm/a.go", "internal/swarm/b.go", "go.mod", "internal/decisions/c.go"},
		ReadOnly:   true,
	})
	if ro.PredictedCompileHeavy || ro.SplitCandidate || ro.FallbackUsed {
		t.Fatalf("expected read_only assessment to suppress heavy/split cleanly: %+v", ro)
	}
	if ShouldProposeSplitFromDifficulty(ro, 3) {
		t.Fatal("ShouldProposeSplitFromDifficulty must return false when ReadOnly=true")
	}

	complexTask := AssessTaskDifficulty(TaskDifficultyInput{
		OwnedPaths: []string{
			"internal/swarm/a.go",
			"internal/swarm/a_test.go",
			"internal/decisions/b.go",
			"internal/cogitamus/c.go",
			"internal/routing/d.fari",
			"go.mod",
		},
		ReadOnly:              false,
		EstimatedLOCBucket:    4,
		DepFanIn:              3,
		DepFanOut:             5,
		IsArticulationPoint:   true,
		GraphDepth:            3,
		GraphDifficultyPrior:  2,
		RepoMedianCompileMS:   60000,
		RepoReworkRate:        0.45,
		PathChurnRate:         0.55,
		PeerDirtyOverlapCount: 2,
		WitnessCount:          2,
	})
	if !complexTask.PredictedCompileHeavy || !complexTask.SplitCandidate {
		t.Fatalf("expected complex multi-package task to predict compile-heavy & split candidate: %+v", complexTask)
	}
	if complexTask.Tier != difficulty.TierComplex && complexTask.Tier != difficulty.TierCritical {
		t.Fatalf("expected complex/critical tier, got %q", complexTask.Tier)
	}
	if !ShouldProposeSplitFromDifficulty(complexTask, 2) {
		t.Fatal("expected ShouldProposeSplitFromDifficulty=true with parallelDeficit=2")
	}
	if ShouldProposeSplitFromDifficulty(complexTask, 0) {
		t.Fatal("expected ShouldProposeSplitFromDifficulty=false when parallelDeficit=0")
	}
}

func TestCreateTasksBatchAdvisoryHeavyComputePreservesExplicit(t *testing.T) {
	h := newFastHarness(t)
	sw := h.initSwarm("conv-coord-diff", "Difficulty advisory", "Verify advisory heavyCompute wiring", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtrTest(false)
	})

	explicitFalse := false
	explicitTrue := true
	sw.tasks(
		CreateTaskRequest{
			SwarmID:      sw.id,
			CallerConvID: sw.coordConv,
			Name:         "docs_explicit_true",
			Purpose:      "Review markdown formatting",
			OwnedPaths:   []string{"docs/guide.md"},
			HeavyCompute: &explicitTrue,
		},
		CreateTaskRequest{
			SwarmID:      sw.id,
			CallerConvID: sw.coordConv,
			Name:         "go_explicit_false",
			Purpose:      "Edit tiny constant",
			OwnedPaths:   []string{"internal/swarm/const_a.go", "internal/decisions/const_b.go"},
			HeavyCompute: &explicitFalse,
		},
		CreateTaskRequest{
			SwarmID:      sw.id,
			CallerConvID: sw.coordConv,
			Name:         "heavy_inferred_nil",
			Purpose:      "Refactor handler modules",
			OwnedPaths:   []string{"internal/swarm/h1.go", "internal/decisions/h2.go", "internal/cogitamus/h3.go", "internal/swarm/h1_test.go"},
		},
		CreateTaskRequest{
			SwarmID:      sw.id,
			CallerConvID: sw.coordConv,
			Name:         "ro_multi_go",
			Purpose:      "Audit code structure",
			ReadPaths:    []string{"internal/swarm/h1.go", "internal/decisions/h2.go"},
			ReadOnly:     true,
		},
	)

	st := sw.state()
	if r := st.Tasks["docs_explicit_true"]; r == nil || !r.HeavyCompute || !r.HeavyComputeExplicit {
		t.Fatalf("explicit true not preserved: %+v", r)
	}
	if r := st.Tasks["go_explicit_false"]; r == nil || r.HeavyCompute || !r.HeavyComputeExplicit {
		t.Fatalf("explicit false must not be overridden: %+v", r)
	}
	if r := st.Tasks["heavy_inferred_nil"]; r == nil || !r.HeavyCompute || r.HeavyComputeExplicit {
		t.Fatalf("expected inferred heavy_compute=true with HeavyComputeExplicit=false: %+v", r)
	}
	if r := st.Tasks["ro_multi_go"]; r == nil || r.HeavyCompute || r.HeavyComputeExplicit {
		t.Fatalf("expected read_only task to remain heavy_compute=false: %+v", r)
	}
}

func TestResolveModelWithCascadeDifficultyAdvisoryBounds(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 24, 6, 0, 0, 0, time.UTC)
	models := makeFullCascadeTestCatalog(now)
	setBucketQuota(models, synthBucketProNext, 90.0, now.Add(16*time.Hour))
	setBucketQuota(models, synthBucketAlpha, 90.0, now.Add(16*time.Hour))
	setBucketQuota(models, synthBucketFlashNext, 90.0, now.Add(16*time.Hour))
	setBucketQuota(models, synthBucketBetaWTU, 90.0, now.Add(16*time.Hour))
	bc := newBucketCtrlAt(now, models)

	// 1. Empty OwnedPaths must match baseline behavior completely.
	decEmpty, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested:   "auto",
		IsAuto:      true,
		Role:        RoleWorker,
		CostTier:    CostTierStandard,
		WorkerWidth: 2,
		Buckets:     bc,
		Now:         now,
	})
	noErr(t, err, "empty owned paths cascade")
	wantTrue(t, decEmpty.Resolved.Enum != "", "expected resolved enum")

	// 2. StrictPin must never be overridden even with complex multi-path OwnedPaths.
	decPinned, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested:      synthCodeFlashNext,
		StrictPin:      true,
		AllowSpillover: false,
		Role:           RoleWorker,
		OwnedPaths:     []string{"internal/a/1.go", "internal/b/2.go", "internal/c/3.go", "internal/d/4.go", "go.mod", "internal/a/1_test.go"},
		Buckets:        bc,
		Now:            now,
	})
	noErr(t, err, "strict pin cascade")
	wantEq(t, decPinned.Operator, "pinned", "StrictPin must never be overridden")

	// 3. Explicit DeclaredCostTier=complex must never be downgraded to trivial/standard.
	decNoDowngrade, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested:        "auto",
		IsAuto:           true,
		Role:             RoleWorker,
		CostTier:         CostTierComplex,
		DeclaredCostTier: CostTierComplex,
		TaskPurpose:      "Review README",
		OwnedPaths:       []string{"README.md"},
		Buckets:          bc,
		Now:              now,
	})
	noErr(t, err, "no downgrade below DeclaredCostTier")
	wantTrue(t, InferModelCostRank(decNoDowngrade.Resolved.Label, decNoDowngrade.Resolved.Enum, decNoDowngrade.Alias) >= 3,
		"explicit DeclaredCostTier=complex must not downgrade (got %s)", decNoDowngrade.Resolved.Enum)

	// 4. MidTaskTaper bypasses difficulty lift cleanly.
	decMid, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested:    "auto",
		IsAuto:       true,
		Role:         RoleWorker,
		MidTaskTaper: true,
		CostTier:     CostTierStandard,
		WorkerWidth:  8,
		OwnedPaths:   []string{"internal/a/1.go", "internal/b/2.go", "internal/c/3.go", "internal/d/4.go", "go.mod", "internal/a/1_test.go"},
		Buckets:      bc,
		Now:          now,
	})
	noErr(t, err, "mid_task_taper bypasses difficulty lift")
	wantTrue(t, decMid.Resolved.Enum != "", "mid taper resolved enum")

	// 5. Trivial CostTier with 2 Go/test files (!startComp.HasStrongComplexitySignals) lifts above lite (rank >= 2).
	decLift, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested:   "auto",
		IsAuto:      true,
		Role:        RoleWorker,
		CostTier:    CostTierTrivial,
		TaskPurpose: "Update handler tests",
		OwnedPaths:  []string{"internal/swarm/handler.go", "internal/swarm/handler_test.go"},
		Buckets:     bc,
		Now:         now,
	})
	noErr(t, err, "advisory lift from trivial on Go+test files")
	wantTrue(t, InferModelCostRank(decLift.Resolved.Label, decLift.Resolved.Enum, decLift.Alias) >= 2,
		"expected difficulty lift out of trivial lite tier for Go+test edit (got %s)", decLift.Resolved.Enum)
}
