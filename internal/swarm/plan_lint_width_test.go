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
