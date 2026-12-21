package swarm

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
)

func TestGreedyParallelTarget(t *testing.T) {
	t.Setenv(EnvDAGPlanComputeFraction, "")
	for _, tc := range []struct {
		available int
		want      int
	}{
		{0, 1},
		{1, 1},
		{2, 1},
		{4, 2},
		{8, 4},
		{15, 7},
		{64, 32},
	} {
		wantEq(t, GreedyParallelTarget(tc.available), tc.want, fmt.Sprintf("available=%d", tc.available))
	}

	t.Setenv(EnvDAGPlanComputeFraction, "0.25")
	wantEq(t, GreedyParallelTarget(16), 4, "quarter override")
	t.Setenv(EnvDAGPlanComputeFraction, "2.5")
	wantEq(t, GreedyParallelTarget(10), 10, "clamped to 1.0")
	t.Setenv(EnvDAGPlanComputeFraction, "invalid")
	wantEq(t, GreedyParallelTarget(16), 8, "invalid falls back to 0.5")
}

func TestManagerDAGComputeBudget(t *testing.T) {
	t.Setenv(EnvDAGPlanComputeFraction, "")
	h := newTestHarness(t)
	h.mgr.SetMaxLocalActiveForTests(20)

	budget := h.mgr.DAGComputeBudget(context.Background())
	wantEq(t, budget.LocalMax, 20, "local max")
	wantEq(t, budget.LocalFree, 20, "local free")
	wantEq(t, budget.TotalAvailable, 20, "total available")
	wantEq(t, budget.TargetParallelism, 10, "half of available compute")
	wantTrue(t, strings.Contains(budget.Summary(), "greedy_target=10 parallel tasks (50% of available)"),
		"unexpected summary: %q", budget.Summary())
}

func TestAnalyzeDAGWidthWithComputeBudget(t *testing.T) {
	bctx := jevBatchContext{
		swarmID:     "swm-greedy-width",
		goalPurpose: "Decompose work across half of available compute",
		allDeps: map[string][]string{
			"t_final": {"t_a", "t_b"},
		},
	}
	tasks := []jevTaskCreateItem{
		{name: "t_a", purpose: "Track A", acceptance: "A passes", ownedPaths: []string{"pkg/a/a.go"}},
		{name: "t_b", purpose: "Track B", acceptance: "B passes", ownedPaths: []string{"pkg/b/b.go"}},
		{name: "t_final", purpose: "Final join", acceptance: "all pass", ownedPaths: []string{"pkg/final/final.go"}, depCount: 2},
	}
	budget := DAGComputeBudget{TotalAvailable: 16, TargetParallelism: 8, ComputeFraction: 0.5}
	res := AnalyzeDAGWidthAndBottlenecksWithCompute(bctx, tasks, budget)
	wantEq(t, res.MaxLayerWidth, 2, "max layer width")
	wantEq(t, res.TargetParallelism, 8, "target parallelism")
	wantEq(t, res.ParallelDeficit, 6, "parallel deficit")
	wantEq(t, len(res.Warnings), 0, "no structural defects on wide-2 DAG")
	wantTrue(t, strings.Contains(res.WidthSummary, "target_parallelism=8/16"), "width summary: %q", res.WidthSummary)
	wantTrue(t, strings.Contains(res.SplitAdvisories, "greedy compute target 8 parallel tasks (half of 16 available slots) exceeds DAG max width 2"),
		"split advisory: %q", res.SplitAdvisories)
}

func TestCogitamusRefinementGreedyParallelBatch(t *testing.T) {
	t.Setenv(EnvDAGPlanComputeFraction, "")
	var observed struct {
		AvailableCompute  int `json:"available_compute"`
		TargetParallelism int `json:"target_parallelism"`
		CurrentMaxWidth   int `json:"current_max_width"`
		ParallelDeficit   int `json:"parallel_deficit"`
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []struct{ Content string }
			Format   json.RawMessage
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Messages) != 2 {
			http.Error(w, "bad request", 400)
			return
		}
		var base struct {
			Head              string               `json:"base_head"`
			Tasks             []cogitamus.PlanTask `json:"tasks"`
			AvailableCompute  int                  `json:"available_compute"`
			TargetParallelism int                  `json:"target_parallelism"`
			CurrentMaxWidth   int                  `json:"current_max_width"`
			ParallelDeficit   int                  `json:"parallel_deficit"`
		}
		if err := json.Unmarshal([]byte(req.Messages[1].Content), &base); err != nil {
			http.Error(w, "bad payload", 400)
			return
		}
		observed.AvailableCompute = base.AvailableCompute
		observed.TargetParallelism = base.TargetParallelism
		observed.CurrentMaxWidth = base.CurrentMaxWidth
		observed.ParallelDeficit = base.ParallelDeficit

		// Return 6 independent parallel root tasks (depends_on: []) in one pass (verifying cap > 4 up to 64).
		add := []cogitamus.PlanTask{
			{Name: "extra_1_perf_profile", Purpose: "Profile peak throughput bottlenecks across workers", Acceptance: "Report measured throughput profile", DependsOn: []string{}},
			{Name: "extra_1_fault_matrix", Purpose: "Map failure modes under sudden power interruption", Acceptance: "List fault states and recovery checks", DependsOn: []string{}},
			{Name: "extra_1_memory_bounds", Purpose: "Audit peak memory allocation during parallel execution", Acceptance: "State peak heap bounds and evidence", DependsOn: []string{}},
			{Name: "extra_1_disk_durability", Purpose: "Verify storage flush ordering on removable media", Acceptance: "Report write durability verification", DependsOn: []string{}},
			{Name: "extra_1_clock_drift", Purpose: "Measure oscillator time drift across temperature shifts", Acceptance: "Report drift bounds and evidence", DependsOn: []string{}},
			{Name: "extra_1_noise_floor", Purpose: "Characterize ambient acoustic noise floor rejection", Acceptance: "State signal separation criteria", DependsOn: []string{}},
		}
		raw, _ := json.Marshal(map[string]any{"base_head": base.Head, "add": add})
		fmt.Fprintf(w, `{"model":"local","done":true,"done_reason":"stop","prompt_eval_count":200,"eval_count":90,"message":{"role":"assistant","content":%q}}`, raw)
	}))
	defer server.Close()

	t.Setenv("NECTERE_COGITAMUS_REFINER_MODEL", "local")
	t.Setenv("NECTERE_COGITAMUS_REFINER_PORT", strings.TrimPrefix(server.URL, "http://127.0.0.1:"))
	t.Setenv("NECTERE_JEV_SOURCE", "")

	h := newTestHarness(t)
	h.mgr.SetMaxLocalActiveForTests(160) // half = 80 parallel target -> capped at 64 additions per pass
	one := 1
	f := h.initSwarm("coord-greedy", "Greedy Recorder", "Design a field recorder", func(r *InitSwarmRequest) {
		r.Planner = PlannerCogitamus
		r.RefinePlan = true
		r.RefinementPasses = &one
	})
	h.mgr.asyncWG.Wait()

	wantEq(t, observed.AvailableCompute, 160, "available compute forwarded to refiner")
	wantEq(t, observed.TargetParallelism, 80, "half available compute forwarded to refiner")
	wantTrue(t, observed.ParallelDeficit > 0, "expected positive parallel deficit")

	events := refinementEvents(t, f)
	wantEq(t, len(events), 1, "one pass event")
	wantEq(t, events[0].Meta["outcome"], "applied", "batch applied")
	wantEq(t, events[0].Meta["added_count"], "6", "6 parallel tasks added")
	wantEq(t, events[0].Meta["available_compute"], "160", "board records available compute")
	wantEq(t, events[0].Meta["target_parallelism"], "80", "board records target parallelism")

	s := f.state()
	wantEq(t, len(s.Tasks), len(f.snap.Tasks)+6, "6 parallel tasks committed")
	for _, name := range []string{
		"extra_1_perf_profile", "extra_1_fault_matrix", "extra_1_memory_bounds",
		"extra_1_disk_durability", "extra_1_clock_drift", "extra_1_noise_floor",
	} {
		task := s.Tasks[name]
		wantTrue(t, task != nil && task.PlanRegistered && len(task.PendingDeps) == 0 && task.Status == TaskStatusUnclaimed,
			"expected root parallel task %s unclaimed/ready: %+v", name, task)
	}
	wantTrue(t, f.verifyProofs(false).AllVerified, "signed proofs valid after multi-task parallel refinement")
}
