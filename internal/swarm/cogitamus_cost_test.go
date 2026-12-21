package swarm

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
)

func TestCogitamusCostStandalone(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_COST_ROUTER", "")
	h := newTestHarness(t, withStoppedPromptSupervisor())
	defer h.mgr.Close()
	var called atomic.Bool
	h.mgr.SetRemoteDecisionEvaluator(&mockRemoteDecisionEval{fn: func(context.Context, string, decisions.PromptSpec, decisions.ShadowMeta) (decisions.SyncDecisionResult, string, error) {
		called.Store(true)
		return decisions.SyncDecisionResult{}, "", decisions.ErrDecisionsUnavailable
	}})
	in := decisions.CostRouterInput{Purpose: "Audit authorization and signature enforcement", CurrentTier: CostTierStandard}
	got := h.mgr.EvaluateCostTier(t.Context(), "live", in)
	if !got.Applied || got.CostTier != CostTierCritical || got.Source != "cogitamus" || got.UsedModel != cogitamus.CostModelID() || got.DecisionID == "" {
		t.Fatal(got)
	}
	for _, purpose := range []string{"unknown jargon", "Coordinate multiple package changes"} {
		req := in
		req.Purpose = purpose
		d := h.mgr.EvaluateCostTier(t.Context(), "live", req)
		if d.Applied || d.CostTier != CostTierStandard {
			t.Fatal("unsupported/weak advice applied", d)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if d := h.mgr.EvaluateCostTier(ctx, "live", in); d.Applied || d.Source != "fail_open" {
		t.Fatal("cancellation", d)
	}
	h.mgr.SetSwarmDecisionSource("isolated", DecisionTrafficSourceReplay)
	if d := h.mgr.EvaluateCostTier(t.Context(), "isolated", in); d.Applied || d.Source != "isolated:replay" {
		t.Fatal("isolated", d)
	}
	t.Setenv("NECTERE_COGITAMUS_COST_ROUTER", "typo")
	if d := h.mgr.EvaluateCostTier(t.Context(), "live", in); d.Applied || d.Source != "shadow_only" || d.UsedModel != cogitamus.CostModelID() {
		t.Fatal("malformed setting should only observe locally", d)
	}
	if called.Load() {
		t.Fatal("external cost call")
	}
}

func TestCogitamusCostPlannerFloor(t *testing.T) {
	for _, mode := range []string{"", "shadow", "1", "0", "typo"} {
		t.Run("mode_"+mode, func(t *testing.T) {
			t.Setenv("NECTERE_COGITAMUS_COST_ROUTER", mode)
			h := newTestHarness(t, withStoppedPromptSupervisor())
			defer h.mgr.Close()
			policy := DefaultDynamicModelPolicy()
			policy.Mode = TaperModeOff
			h.mgr.SetDynamicModelPolicy(&policy)
			f := h.initSwarm("coord", "Resident cost", "Review work", func(req *InitSwarmRequest) {
				req.Recursion = &RecursionPolicy{MaxDepth: 3, MaxChildrenPerNode: 4, MaxActiveSwarms: 8, MaxTreeMembers: 24, MaxConcurrentActive: 6, MaxCostTierRank: 3}
			})
			const high = "Audit authentication and cryptographic signature enforcement"
			got, err := h.mgr.commitPlan(f.snap, []cogitamus.PlanTask{
				{Name: "boundary", Purpose: high, Acceptance: "Show evidence"},
				{Name: "files", Purpose: "List files in directory", Acceptance: "Enumerate file names"},
				{Name: "unknown", Purpose: "Reticulate splines", Acceptance: "OK"},
			})
			noErr(t, err, "plan")
			want := CostTierStandard
			active := mode == "" || mode == "1"
			if active {
				want = CostTierComplex
			}
			wantEq(t, got.Tasks["boundary"].CostTier, want, "planner cap and shadow")
			for _, task := range []string{"files", "unknown"} {
				wantEq(t, got.Tasks[task].CostTier, CostTierStandard, "planner floor")
			}
			wantEq(t, h.mgr.CanJevRouteCostTier(f.id), active, "routing available")
			if mode == "shadow" || mode == "typo" {
				counters := h.mgr.DecisionsTelemetry().BySourceHook[DecisionTrafficSourceLive][decisions.HookCostRouter]
				if counters.Evaluated == 0 || counters.Applied != 0 {
					t.Fatalf("missing standalone shadow evidence %+v", counters)
				}
			}
			out := f.tasks(CreateTaskRequest{Name: "explicit", Purpose: high, CostTier: CostTierStandard}, CreateTaskRequest{Name: "auto", Purpose: high})
			wantEq(t, out[0].CostTier, CostTierStandard, "user tier")
			if !active {
				want = ""
			}
			wantEq(t, out[1].CostTier, want, "automatic cap")
		})
	}
}

func TestCogitamusCostSharedObservation(t *testing.T) {
	for _, gate := range []string{"active", "shadow", "inactive", "accuracy"} {
		t.Run(gate, func(t *testing.T) {
			t.Setenv("NECTERE_COGITAMUS_COST_ROUTER", "")
			if gate == "shadow" {
				t.Setenv("NECTERE_COGITAMUS_COST_ROUTER", "shadow")
			}
			var external atomic.Int32
			runner := newTestDecisionRunner(t, &mockDecisionTransport{fn: func(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
				if _, ok := req.Questions["cost_tier"]; ok {
					external.Add(1)
				}
				return defaultJevAnswerTransport(nil, nil).CreateDecision(ctx, req)
			}}, func(cfg *decisions.Config) {
				cfg.DBPath = filepath.Join(t.TempDir(), decisions.ShadowDBFileName)
				cfg.ActiveHooksSet = true
				cfg.ActiveHooks = []string{decisions.HookCostRouter}
				if gate == "inactive" {
					cfg.ActiveHooks = []string{decisions.HookDAGReflex}
				}
				cfg.CostRouterGateMinSamples = 1
			})
			if gate == "accuracy" {
				noErr(t, runner.Store().RecordObservation(t.Context(), decisions.Observation{
					DecisionID: "miss", Hook: decisions.HookCostRouter, QuestionID: "cost_tier", QuestionType: string(decisions.QuestionTypeChoice), Model: decisions.DefaultModel,
					PredictedLabel: CostTierTrivial, CreatedAt: time.Now().Add(-time.Hour),
				}), "miss")
				noErr(t, runner.RecordOutcome(t.Context(), decisions.Outcome{DecisionID: "miss", Hook: decisions.HookCostRouter, ActualLabel: CostTierCritical}), "miss outcome")
			}
			h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
			defer h.mgr.Close()
			h.mgr.SetDecisionsRunner(runner)
			h.mgr.SetJevRunner(runner)
			policy := DefaultDynamicModelPolicy()
			policy.Mode = TaperModeOff
			h.mgr.SetDynamicModelPolicy(&policy)
			f := h.initSwarm("coord", "Cost routing", "Match a measurement")
			tasks := f.tasks(CreateTaskRequest{Name: "worker", Purpose: "Debug intermittent worker race during shutdown"}, CreateTaskRequest{Name: "manual", Purpose: "List files", CostTier: CostTierStandard})
			want := ""
			if gate == "active" {
				want = CostTierComplex
			}
			wantEq(t, tasks[0].CostTier, want, "gate")
			if gate == "active" {
				worker := f.spawn("w1", RoleWorker, "pro")
				verifier := f.spawn("v1", RoleVerifier, "flash-next")
				f.claim("worker", worker.Name)
				f.complete("worker", worker.Name, verifier.Name, "verified shutdown")
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			noErr(t, h.mgr.flushJevHooks(ctx), "hooks")
			noErr(t, runner.Flush(ctx), "flush observations")
			rows, err := runner.Store().ListJoinedEvaluations(ctx, decisions.ScorecardFilter{Hook: decisions.HookCostRouter, Since: time.Now().Add(-time.Minute)})
			noErr(t, err, "read cost decisions")
			if external.Load() != 0 || len(rows) != 1 || rows[0].Observation.Model != cogitamus.CostModelID() || rows[0].Observation.NodeID != "worker" || rows[0].Observation.RunID != f.id {
				t.Fatalf("cost requests %d rows %+v", external.Load(), rows)
			}
			if gate == "active" && (rows[0].Outcome == nil || rows[0].Outcome.OutcomeSuccess == nil || !*rows[0].Outcome.OutcomeSuccess) {
				t.Fatal("verified work missing from resident scorecard")
			}
		})
	}
}
