package swarm

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
)

func TestPlanLint_WidthAndCutVertexDetection(t *testing.T) {
	t.Run("BottleneckCutVertexAndNarrowLayersEmitSplitAdvisories", func(t *testing.T) {
		bctx := jevBatchContext{
			swarmID:     "swm-lint-bottleneck",
			goalPurpose: "Build schema, handlers, and docs without cut-vertex stalls",
			allDeps: map[string][]string{
				"t06": {"t01"},
				"t07": {"t06"},
				"t08": {"t06"},
				"t09": {"t06"},
			},
		}
		tasks := []jevTaskCreateItem{
			{name: "t01", purpose: "Define root config", acceptance: "config loads", ownedPaths: []string{"pkg/cfg/cfg.go"}},
			{name: "t06", purpose: "Implement schema contract, API docs, and tests", acceptance: "tests and docs pass", explicitCostTier: CostTierComplex, ownedPaths: []string{"pkg/api/schema.go", "pkg/api/schema_test.go", "docs/api.md"}},
			{name: "t07", purpose: "Build worker handler", acceptance: "handler compiles", ownedPaths: []string{"pkg/worker/handler.go"}, depCount: 1},
			{name: "t08", purpose: "Build verifier client", acceptance: "client compiles", ownedPaths: []string{"pkg/verifier/client.go"}, depCount: 1},
			{name: "t09", purpose: "Wire integration suite", acceptance: "suite passes", ownedPaths: []string{"pkg/e2e/suite.go"}, depCount: 1},
		}

		res := AnalyzeDAGWidthAndBottlenecks(bctx, tasks)
		wantTrue(t, !res.HasCycle, "acyclic DAG must not report cycle")
		wantEq(t, len(res.Bottlenecks), 1, "expected 1 cut-vertex bottleneck (t06)")
		wantEq(t, res.Bottlenecks[0].TaskName, "t06", "bottleneck task name")
		wantEq(t, res.Bottlenecks[0].DownstreamCount, 3, "t06 downstream count")
		wantTrue(t, res.Bottlenecks[0].IsArticulation, "t06 is undirected articulation point")
		wantTrue(t, strings.Contains(res.Bottlenecks[0].SplitAdvisory, "t06a") && strings.Contains(res.Bottlenecks[0].SplitAdvisory, "t06b"),
			"split advisory must suggest t06a/t06b split: %q", res.Bottlenecks[0].SplitAdvisory)
		wantTrue(t, len(res.NarrowLayers) >= 1, "expected non-terminal layer widths < 2 reported: %+v", res.NarrowLayers)
		wantTrue(t, strings.Contains(res.WidthSummary, "bottlenecks=t06(down=3)"), "width summary should include t06: %q", res.WidthSummary)
	})

	t.Run("CutVertexCaughtEvenWhenParallelSiblingSatisfiesLayerWidth", func(t *testing.T) {
		bctx := jevBatchContext{
			swarmID:     "swm-lint-parallel-sibling",
			goalPurpose: "Ensure cut-vertex funnel >= 3 downstream caught even when layer width >= 2",
			allDeps: map[string][]string{
				"d1": {"t06"},
				"d2": {"t06"},
				"d3": {"t06"},
			},
		}
		tasks := []jevTaskCreateItem{
			{name: "t05_parallel", purpose: "Independent root work", acceptance: "passes", ownedPaths: []string{"pkg/other/other.go"}},
			{name: "t06", purpose: "Heavy interface contract + docs + tests", acceptance: "all pass", ownedPaths: []string{"pkg/iface/api.go", "pkg/iface/api_test.go"}},
			{name: "d1", purpose: "Consumer 1", acceptance: "ok", ownedPaths: []string{"pkg/c1/c1.go"}, depCount: 1},
			{name: "d2", purpose: "Consumer 2", acceptance: "ok", ownedPaths: []string{"pkg/c2/c2.go"}, depCount: 1},
			{name: "d3", purpose: "Consumer 3", acceptance: "ok", ownedPaths: []string{"pkg/c3/c3.go"}, depCount: 1},
		}
		res := AnalyzeDAGWidthAndBottlenecks(bctx, tasks)
		wantEq(t, len(res.NarrowLayers), 0, "layer 0 width is 2 so NarrowLayers should be empty")
		wantEq(t, len(res.Bottlenecks), 1, "t06 funnels >=3 downstream tasks so bottleneck still fires")
		wantEq(t, res.Bottlenecks[0].TaskName, "t06", "bottleneck should be t06")
		wantTrue(t, strings.Contains(res.SplitAdvisories, "t06a") && strings.Contains(res.SplitAdvisories, "t06b"),
			"expected crisp split advisory on t06: %q", res.SplitAdvisories)
	})

	t.Run("WideNonTerminalLayersAndTerminalFanInProduceZeroWarnings", func(t *testing.T) {
		bctx := jevBatchContext{
			swarmID:     "swm-lint-wide",
			goalPurpose: "Parallel tracks converge at terminal leaf",
			allDeps: map[string][]string{
				"t_final": {"t_a", "t_b"},
			},
		}
		tasks := []jevTaskCreateItem{
			{name: "t_a", purpose: "Track A", acceptance: "A passes", ownedPaths: []string{"pkg/a/a.go"}},
			{name: "t_b", purpose: "Track B", acceptance: "B passes", ownedPaths: []string{"pkg/b/b.go"}},
			{name: "t_final", purpose: "Final merge verification", acceptance: "all pass", ownedPaths: []string{"pkg/final/final.go"}, depCount: 2},
		}
		res := AnalyzeDAGWidthAndBottlenecks(bctx, tasks)
		wantEq(t, len(res.Warnings), 0, "layer 0 has width 2 and layer 1 is terminal; expected 0 warnings")
		wantEq(t, len(res.Bottlenecks), 0, "expected 0 bottlenecks")
		wantEq(t, len(res.NarrowLayers), 0, "expected 0 narrow layers")
	})

	t.Run("EnvMinWidthExperimentOverride", func(t *testing.T) {
		bctx := jevBatchContext{
			swarmID:     "swm-lint-env",
			goalPurpose: "Linear 2-task sequence controlled by NECTERE_PLAN_LINT_MIN_WIDTH",
			allDeps: map[string][]string{
				"t2": {"t1"},
			},
		}
		tasks := []jevTaskCreateItem{
			{name: "t1", purpose: "Step 1", acceptance: "step 1 ok", ownedPaths: []string{"pkg/step1.go"}},
			{name: "t2", purpose: "Step 2", acceptance: "step 2 ok", ownedPaths: []string{"pkg/step2.go"}, depCount: 1},
		}

		t.Setenv(EnvPlanLintMinWidth, "")
		defRes := AnalyzeDAGWidthAndBottlenecks(bctx, tasks)
		wantEq(t, defRes.MinWidth, 2, "default minWidth should be 2")
		wantEq(t, len(defRes.NarrowLayers), 1, "layer 0 width 1 < 2 should be flagged")
		wantTrue(t, len(defRes.Warnings) >= 1, "default minWidth=2 should warn on width-1 non-terminal layer")

		t.Setenv(EnvPlanLintMinWidth, "1")
		offRes := AnalyzeDAGWidthAndBottlenecks(bctx, tasks)
		wantEq(t, offRes.MinWidth, 1, "env override minWidth=1")
		wantEq(t, len(offRes.NarrowLayers), 0, "minWidth<=1 disables narrow non-terminal layer check")
		wantEq(t, len(offRes.Warnings), 0, "minWidth=1 yields 0 warnings without cut-vertex")
	})

	t.Run("WiredIntoJevEvaluationAndPlanLintPrompt", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		var mu sync.Mutex
		var seenReqs []decisions.CreateDecisionRequest
		runner := newTestJevRunner(t, defaultJevAnswerTransport(&mu, &seenReqs))
		defer func() { _ = runner.Close() }()

		h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
		defer h.mgr.Close()
		h.mgr.SetJevRunner(runner)

		f := h.initSwarm("conv-coord-width-lint", "DAG Width Lint Integration", "Verify cut-vertex advisory flows into plan_lint prompt")
		f.tasks(
			CreateTaskRequest{
				Name: "t06", Purpose: "Implement interface contract, docs, and tests", AcceptanceCriteria: "contracts and tests pass",
				CostTier: CostTierComplex, OwnedPaths: []string{"pkg/c/contract.go", "pkg/c/contract_test.go"},
			},
			CreateTaskRequest{Name: "t07", Purpose: "Consumer 1", AcceptanceCriteria: "ok", OwnedPaths: []string{"pkg/d1.go"}, DependsOn: []PendingTaskDep{{TaskName: "t06"}}},
			CreateTaskRequest{Name: "t08", Purpose: "Consumer 2", AcceptanceCriteria: "ok", OwnedPaths: []string{"pkg/d2.go"}, DependsOn: []PendingTaskDep{{TaskName: "t06"}}},
			CreateTaskRequest{Name: "t09", Purpose: "Consumer 3", AcceptanceCriteria: "ok", OwnedPaths: []string{"pkg/d3.go"}, DependsOn: []PendingTaskDep{{TaskName: "t06"}}},
		)

		noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks")
		noErr(t, runner.Flush(ctx), "runner.Flush")

		var foundPrompt string
		mu.Lock()
		for _, req := range seenReqs {
			if _, ok := req.Questions["plan_sound"]; ok && len(req.Input) > 0 && req.Input[0].Text != nil {
				foundPrompt = req.Input[0].Text.Text
			}
		}
		mu.Unlock()
		wantTrue(t, foundPrompt != "", "expected HookPlanLint prompt captured")
		wantContains(t, foundPrompt, "cut-vertex bottleneck t06 funnels 3 downstream tasks", "plan_lint warnings must carry cut-vertex warning")
		wantContains(t, foundPrompt, "dag_width: min_width=2", "plan_lint prompt must carry dag_width field")
		wantContains(t, foundPrompt, "split_advisories:", "plan_lint prompt must carry split_advisories field")

		evals, err := runner.Store().ListJoinedEvaluations(ctx, decisions.ScorecardFilter{Hook: decisions.HookPlanLint})
		noErr(t, err, "ListJoinedEvaluations")
		wantTrue(t, len(evals) == 1 && evals[0].Outcome != nil && evals[0].Outcome.BaselineLabel == "false",
			"cut-vertex/narrow-layer batch must mark plan_lint BaselineLabel=false: %+v", evals)
	})
}

func TestPlanLintWidthSplitProposalsActionable(t *testing.T) {
	bctx := jevBatchContext{
		swarmID: "swm-lint-proposals",
		allDeps: map[string][]string{
			"t_prep":     {"t_root"},
			"t_monolith": {"t_prep", "t_prep_b"},
			"t_verify_a": {"t_monolith"},
			"t_verify_b": {"t_monolith"},
			"t_verify_c": {"t_monolith"},
		},
	}
	items := []jevTaskCreateItem{
		{
			name:       "t_root",
			purpose:    "Load initial manifest",
			readOnly:   true,
			ownedPaths: []string{"internal/root/r.go"},
		},
		{
			name:       "t_prep",
			purpose:    "Prepare baseline fixtures",
			readOnly:   true,
			depCount:   1,
			ownedPaths: []string{"internal/prep/p.go"},
		},
		{
			name:       "t_prep_b",
			purpose:    "Prepare secondary fixtures",
			readOnly:   true,
			ownedPaths: []string{"internal/prepb/p2.go"},
		},
		{
			name:          "t_monolith",
			purpose:       "Implement multi-package feature, Fari rules, and coordinator wiring",
			acceptance:    "All unit and race tests pass across modules",
			ownedPaths:    []string{"internal/alpha/a.go", "internal/alpha/a_test.go", "internal/beta/b.fari", "internal/beta/b.go", "internal/gamma/c.go", "go.mod"},
			depCount:      2,
			witnessCount:  2,
			heavyCompute:  true,
			readOnly:      false,
			requiredAgent: "nexum-worker",
		},
		{
			name:       "t_verify_a",
			purpose:    "Verify module integration A",
			readOnly:   true,
			depCount:   1,
			ownedPaths: nil,
		},
		{
			name:       "t_verify_b",
			purpose:    "Verify module integration B",
			readOnly:   true,
			depCount:   1,
			ownedPaths: nil,
		},
		{
			name:       "t_verify_c",
			purpose:    "Verify module integration C",
			readOnly:   true,
			depCount:   1,
			ownedPaths: nil,
		},
	}
	budget := DAGComputeBudget{
		LocalMax:          4,
		LocalFree:         4,
		MeshFree:          4,
		TotalAvailable:    8,
		ComputeFraction:   0.75,
		TargetParallelism: 6,
	}
	res := AnalyzeDAGWidthAndBottlenecksWithCompute(bctx, items, budget)
	if res.ParallelDeficit <= 0 {
		t.Fatalf("expected positive ParallelDeficit, got %d (maxWidth=%d target=%d)", res.ParallelDeficit, res.MaxLayerWidth, res.TargetParallelism)
	}
	if len(res.SplitProposals) == 0 {
		t.Fatalf("expected structured SplitProposals when ParallelDeficit=%d and bottleneck spans >=6 paths / 3+ subpackages", res.ParallelDeficit)
	}

	var prop *SplitProposal
	for i := range res.SplitProposals {
		if res.SplitProposals[i].ParentTaskName == "t_monolith" {
			prop = &res.SplitProposals[i]
			break
		}
	}
	if prop == nil {
		t.Fatalf("expected SplitProposal for t_monolith, got %+v", res.SplitProposals)
	}
	if prop.OwnedPathsCount != 6 || !prop.ScopeBroadSignal {
		t.Fatalf("expected OwnedPathsCount=6 and ScopeBroadSignal=true, got %+v", prop)
	}
	if prop.DistinctSubpackages < 3 || !prop.SubpackageSignal {
		t.Fatalf("expected DistinctSubpackages>=3 and SubpackageSignal=true, got %+v", prop)
	}
	if !prop.FariComplexitySignal || !prop.IsBottleneck {
		t.Fatalf("expected FariComplexitySignal && IsBottleneck, got %+v", prop)
	}
	if !prop.DifficultySplitSignal || prop.DifficultyTier == "" || prop.SplitProb <= 0 {
		t.Fatalf("expected Phase 3 difficulty split hook to populate DifficultySplitSignal/Tier/Prob, got %+v", prop)
	}
	if len(prop.Children) < 2 {
		t.Fatalf("expected >=2 split proposal children, got %+v", prop.Children)
	}

	seenPaths := make(map[string]int, 6)
	for ci, ch := range prop.Children {
		if ch.ChildTaskName == "" || ch.IsolatedOutputSlot == "" || ch.InputPinDigest == "" {
			t.Fatalf("child %d missing required fields: %+v", ci, ch)
		}
		for _, wp := range ch.WritePaths {
			if prev, dup := seenPaths[wp]; dup {
				t.Fatalf("duplicate WritePath %q assigned to child %d and child %d", wp, prev, ci)
			}
			seenPaths[wp] = ci
		}
	}
	if len(seenPaths) != 6 {
		t.Fatalf("expected all 6 owned paths distributed across children, got %d (%v)", len(seenPaths), seenPaths)
	}

	spec, ok := prop.ToContractSplitSpec("plan-head-lint", "coordinator")
	if !ok {
		t.Fatalf("expected ToContractSplitSpec to succeed for %+v", prop)
	}
	if err := spec.Validate(); err != nil {
		t.Fatalf("expected validated contract.SplitSpec, got err: %v (%+v)", err, spec)
	}

	hint := prop.ToSplitCandidateHint()
	if hint.CandidateID != "t_monolith" || hint.EstimatedChildren != len(prop.Children) || !hint.HasIsolatedOutputsAndJoin || !hint.IsParallelSafe() {
		t.Fatalf("unexpected SplitCandidateHint: %+v", hint)
	}

	// BuildActionableSplitSpecsFromLint only emits unclaimed, non-split, non-readonly tasks.
	tasks := map[string]*TaskRecord{
		"t_monolith": {
			Name:           "t_monolith",
			Status:         TaskStatusUnclaimed,
			PlanRegistered: true,
			OwnedPaths:     []string{"internal/alpha/a.go", "internal/alpha/a_test.go", "internal/beta/b.fari", "internal/beta/b.go", "internal/gamma/c.go", "go.mod"},
		},
		"t_already": {
			Name:           "t_already",
			Status:         TaskStatusUnclaimed,
			PlanRegistered: true,
			SupersededFrom: "t_root",
			OwnedPaths:     []string{"internal/x/1.go", "internal/y/2.go", "internal/z/3.go", "internal/w/4.go"},
		},
		"t_ro": {
			Name:           "t_ro",
			Status:         TaskStatusUnclaimed,
			PlanRegistered: true,
			ReadOnly:       true,
			OwnedPaths:     []string{"internal/r/1.go", "internal/s/2.go", "internal/t/3.go", "internal/u/4.go"},
		},
	}
	specs := BuildActionableSplitSpecsFromLint(res, "plan-head-lint", "coordinator", tasks)
	if len(specs) != 1 || specs[0].ParentTaskName != "t_monolith" {
		t.Fatalf("expected single actionable SplitSpec for t_monolith, got %+v", specs)
	}
}

func TestPlanLintWidthSplitProposalsSuppressedWhenNoDeficitOrReadOnly(t *testing.T) {
	bctx := jevBatchContext{
		swarmID: "swm-lint-suppress",
		allDeps: map[string][]string{
			"t_join": {"t_ro"},
		},
	}
	items := []jevTaskCreateItem{
		{
			name:         "t_ro",
			purpose:      "Inspect repositories read-only",
			readOnly:     true,
			ownedPaths:   []string{"pkg/a/1.go", "pkg/b/2.go", "pkg/c/3.go", "pkg/d/4.go"},
			witnessCount: 1,
		},
		{
			name:       "t_join",
			purpose:    "Summarize inspections",
			readOnly:   true,
			depCount:   1,
			ownedPaths: nil,
		},
	}

	// Zero ParallelDeficit suppresses all SplitProposals even for wide-owned-path tasks.
	noDeficitRes := AnalyzeDAGWidthAndBottlenecksWithCompute(bctx, []jevTaskCreateItem{
		{
			name:         "t_mut",
			purpose:      "Edit 4 files",
			ownedPaths:   []string{"pkg/a/1.go", "pkg/b/2.go", "pkg/c/3.go", "pkg/d/4.go"},
			heavyCompute: true,
		},
	}, DAGComputeBudget{})
	if noDeficitRes.ParallelDeficit != 0 || len(noDeficitRes.SplitProposals) != 0 {
		t.Fatalf("expected zero SplitProposals when ParallelDeficit==0, got deficit=%d proposals=%+v",
			noDeficitRes.ParallelDeficit, noDeficitRes.SplitProposals)
	}

	// Read-only task is never proposed for write-sharding even when ParallelDeficit > 0.
	roRes := AnalyzeDAGWidthAndBottlenecksWithCompute(bctx, items, DAGComputeBudget{
		LocalMax:          6,
		LocalFree:         6,
		TotalAvailable:    6,
		ComputeFraction:   0.75,
		TargetParallelism: 4,
	})
	if roRes.ParallelDeficit <= 0 {
		t.Fatalf("expected positive deficit for serial read-only chain, got %d", roRes.ParallelDeficit)
	}
	if len(roRes.SplitProposals) != 0 {
		t.Fatalf("expected no SplitProposals for ReadOnly tasks, got %+v", roRes.SplitProposals)
	}
}
