package swarm

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
)

func TestUpwardCostTierOverride_Matrix(t *testing.T) {
	cases := []struct {
		name      string
		baseline  string
		predicted string
		want      string
	}{
		// Empty baseline (unclassified / complex-keyword tasks): never downgrade to trivial; allow standard+.
		{name: "empty_to_trivial_blocked", baseline: "", predicted: CostTierTrivial, want: ""},
		{name: "empty_to_standard_applied", baseline: "", predicted: CostTierStandard, want: CostTierStandard},
		{name: "empty_to_complex_applied", baseline: "", predicted: CostTierComplex, want: CostTierComplex},
		{name: "empty_to_critical_applied", baseline: "", predicted: CostTierCritical, want: CostTierCritical},

		// Trivial baseline (read-only / scout): same rank ignored, higher tiers applied.
		{name: "trivial_to_trivial_ignored", baseline: CostTierTrivial, predicted: CostTierTrivial, want: ""},
		{name: "trivial_to_standard_applied", baseline: CostTierTrivial, predicted: CostTierStandard, want: CostTierStandard},
		{name: "trivial_to_complex_applied", baseline: CostTierTrivial, predicted: CostTierComplex, want: CostTierComplex},
		{name: "trivial_to_critical_applied", baseline: CostTierTrivial, predicted: CostTierCritical, want: CostTierCritical},

		// Standard baseline: downgrade and equal ignored, complex/critical applied.
		{name: "standard_to_trivial_blocked", baseline: CostTierStandard, predicted: CostTierTrivial, want: ""},
		{name: "standard_to_standard_ignored", baseline: CostTierStandard, predicted: CostTierStandard, want: ""},
		{name: "standard_to_complex_applied", baseline: CostTierStandard, predicted: CostTierComplex, want: CostTierComplex},
		{name: "standard_to_critical_applied", baseline: CostTierStandard, predicted: CostTierCritical, want: CostTierCritical},

		// Complex baseline (multi-file concurrency floor): only critical applied.
		{name: "complex_to_trivial_blocked", baseline: CostTierComplex, predicted: CostTierTrivial, want: ""},
		{name: "complex_to_standard_blocked", baseline: CostTierComplex, predicted: CostTierStandard, want: ""},
		{name: "complex_to_complex_ignored", baseline: CostTierComplex, predicted: CostTierComplex, want: ""},
		{name: "complex_to_critical_applied", baseline: CostTierComplex, predicted: CostTierCritical, want: CostTierCritical},

		// Critical baseline & non-canonical predictions.
		{name: "critical_to_critical_ignored", baseline: CostTierCritical, predicted: CostTierCritical, want: ""},
		{name: "empty_prediction_ignored", baseline: CostTierTrivial, predicted: "", want: ""},
		{name: "auto_prediction_ignored", baseline: CostTierTrivial, predicted: "auto", want: ""},
		{name: "unknown_prediction_ignored", baseline: CostTierTrivial, predicted: "galaxy_brain", want: ""},
		{name: "non_canonical_alias_ignored", baseline: CostTierTrivial, predicted: "high", want: ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wantEq(t, upwardCostTierOverride(tc.baseline, tc.predicted), tc.want, tc.name)
		})
	}
}

func TestCreateTasksBatch_UntaggedCostRoutingStrictlyUpwardOnly(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_COST_ROUTER", "0") // Exercise the transport backend.
	predictions := map[string]string{
		"t_std_down":     CostTierTrivial,
		"t_std_eq":       CostTierStandard,
		"t_std_up":       CostTierComplex,
		"t_std_crit":     CostTierCritical,
		"scan_eq":        CostTierTrivial,
		"scan_up":        CostTierStandard,
		"t_unclass_down": CostTierTrivial,
		"t_unclass_std":  CostTierStandard,
		"t_unclass_up":   CostTierCritical,
		"t_conc_down":    CostTierStandard,
		"t_conc_triv":    CostTierTrivial,
		"t_conc_eq":      CostTierComplex,
		"t_conc_up":      CostTierCritical,
		"t_auto_down":    CostTierTrivial,
		"t_auto_up":      CostTierComplex,
		"t_single_down":  CostTierTrivial,
		"t_single_up":    CostTierComplex,
	}

	resolvePrediction := func(taskText string) string {
		for name, tier := range predictions {
			if strings.Contains(taskText, "task_name: "+name) || taskText == name {
				return tier
			}
		}
		return CostTierCritical
	}

	modes := []string{"local_runner", "remote_evaluator", "local_fail_remote_fallback"}
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			var calls atomic.Int32
			h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
			defer h.mgr.Close()

			switch mode {
			case "local_runner":
				runner := newTestDecisionRunner(t, &mockDecisionTransport{
					fn: func(_ context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
						calls.Add(1)
						txt := ""
						if len(req.Input) > 0 && req.Input[0].Text != nil {
							txt = req.Input[0].Text.Text
						}
						return choiceResp("cost_tier", resolvePrediction(txt), 0.93, nil), nil
					},
				}, func(cfg *decisions.Config) {
					cfg.ActiveHooksSet = true
					cfg.ActiveHooks = []string{decisions.HookCostRouter}
				})
				h.mgr.SetDecisionsRunner(runner)
			case "remote_evaluator":
				h.mgr.SetRemoteDecisionEvaluator(&mockRemoteDecisionEval{
					fn: func(_ context.Context, _ string, _ decisions.PromptSpec, meta decisions.ShadowMeta) (decisions.SyncDecisionResult, string, error) {
						n := calls.Add(1)
						tier := resolvePrediction(meta.TaskName)
						return decisions.SyncDecisionResult{
							Response:   choiceResp("cost_tier", tier, 0.91, nil),
							DecisionID: fmt.Sprintf("rem-upward-%d", n),
							UsedModel:  decisions.DefaultModel,
						}, "peer-remote", nil
					},
				})
			case "local_fail_remote_fallback":
				failRunner := newTestDecisionRunner(t, &mockDecisionTransport{
					fn: func(context.Context, decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
						return decisions.CreateDecisionResponse{}, decisions.ErrDecisionsUnavailable
					},
				}, func(cfg *decisions.Config) {
					cfg.ActiveHooksSet = true
					cfg.ActiveHooks = []string{decisions.HookCostRouter}
				})
				h.mgr.SetDecisionsRunner(failRunner)
				h.mgr.SetRemoteDecisionEvaluator(&mockRemoteDecisionEval{
					fn: func(_ context.Context, _ string, _ decisions.PromptSpec, meta decisions.ShadowMeta) (decisions.SyncDecisionResult, string, error) {
						n := calls.Add(1)
						tier := resolvePrediction(meta.TaskName)
						return decisions.SyncDecisionResult{
							Response:   choiceResp("cost_tier", tier, 0.89, nil),
							DecisionID: fmt.Sprintf("rem-fb-%d", n),
							UsedModel:  decisions.DefaultModel,
						}, "peer-fallback", nil
					},
				})
			}

			// Ensure dynamic start-routing taper is off so synchronous cost_router runs.
			offPol := DefaultDynamicModelPolicy()
			offPol.Mode = TaperModeOff
			h.mgr.SetDynamicModelPolicy(&offPol)

			f := h.initSwarm("conv-coord-upward-"+mode, "Upward Cost Routing "+mode, "Verify strictly upward-only untagged cost routing")

			reqs := []CreateTaskRequest{
				// Standard baseline ("Small helper update" / "Add unit tests")
				{Name: "t_std_down", Purpose: "Small helper update"},
				{Name: "t_std_eq", Purpose: "Add unit tests"},
				{Name: "t_std_up", Purpose: "Small helper update"},
				{Name: "t_std_crit", Purpose: "Patch formatting helper"},
				// Trivial baseline (ReadOnly)
				{Name: "scan_eq", Purpose: "List files in repo", ReadOnly: true},
				{Name: "scan_up", Purpose: "Inspect auth boundary", ReadOnly: true},
				// Empty baseline (complex keywords without multi-file owned scope)
				{Name: "t_unclass_down", Purpose: "Refactor distributed scheduler lock ordering"},
				{Name: "t_unclass_std", Purpose: "Refactor distributed scheduler lock ordering"},
				{Name: "t_unclass_up", Purpose: "Redesign consensus proof invariants"},
				// Multi-file concurrency floor baseline (complex)
				{Name: "t_conc_down", Purpose: "Fix race condition in scheduler", OwnedPaths: []string{"internal/swarm/**"}},
				{Name: "t_conc_triv", Purpose: "Fix atomic race in scheduler", OwnedPaths: []string{"internal/swarm/**"}},
				{Name: "t_conc_eq", Purpose: "Fix mutex contention in scheduler", OwnedPaths: []string{"internal/swarm/**"}},
				{Name: "t_conc_up", Purpose: "Fix deadlock in scheduler", OwnedPaths: []string{"internal/swarm/**"}},
				// Explicit "auto" treated as untagged
				{Name: "t_auto_down", Purpose: "Small helper update", CostTier: "auto"},
				{Name: "t_auto_up", Purpose: "Small helper update", CostTier: "AUTO"},
				// Explicit tags must be preserved and skip cost_router evaluation
				{Name: "t_exp_trivial", Purpose: "Redesign consensus proof invariants", CostTier: CostTierTrivial},
				{Name: "t_exp_alias", Purpose: "Fix race condition in scheduler", OwnedPaths: []string{"internal/swarm/**"}, CostTier: "low"},
				{Name: "t_exp_standard", Purpose: "Redesign consensus proof invariants", CostTier: CostTierStandard},
				{Name: "t_exp_complex", Purpose: "List files in repo", ReadOnly: true, CostTier: CostTierComplex},
				{Name: "t_exp_critical", Purpose: "Small doc typo", CostTier: CostTierCritical},
			}

			// Sanity-check baselines used in this batch.
			wantEq(t, SuggestAutoTaskCostTier("t_std_down", "Small helper update", false), CostTierStandard, "baseline t_std_down")
			wantEq(t, SuggestAutoTaskCostTier("scan_eq", "List files in repo", true), CostTierTrivial, "baseline scan_eq")
			wantEq(t, SuggestAutoTaskCostTier("t_unclass_down", "Refactor distributed scheduler lock ordering", false), "", "baseline t_unclass_down")

			created, err := h.mgr.CreateTasksBatch(f.id, f.coordConv, reqs)
			noErr(t, err, "CreateTasksBatch upward-only")

			wantByName := map[string]string{
				"t_std_down":     "",
				"t_std_eq":       "",
				"t_std_up":       CostTierComplex,
				"t_std_crit":     CostTierCritical,
				"scan_eq":        "",
				"scan_up":        CostTierStandard,
				"t_unclass_down": "",
				"t_unclass_std":  CostTierStandard,
				"t_unclass_up":   CostTierCritical,
				"t_conc_down":    CostTierComplex,
				"t_conc_triv":    CostTierComplex,
				"t_conc_eq":      CostTierComplex,
				"t_conc_up":      CostTierCritical,
				"t_auto_down":    "",
				"t_auto_up":      CostTierComplex,
				"t_exp_trivial":  CostTierTrivial,
				"t_exp_alias":    CostTierTrivial,
				"t_exp_standard": CostTierStandard,
				"t_exp_complex":  CostTierComplex,
				"t_exp_critical": CostTierCritical,
			}
			for _, rec := range created {
				wantEq(t, rec.CostTier, wantByName[rec.Name], "task "+rec.Name)
			}
			// 15 untagged/auto tasks evaluated; 5 explicit-tier tasks skipped.
			wantEq(t, calls.Load(), int32(15), "sync cost_router call count")
			wantEq(t, reqs[0].CostTier, "", "caller slice not mutated for untagged task")
			wantEq(t, reqs[13].CostTier, "auto", "caller slice not mutated for auto task")

			// Single CreateTask path also enforces upward-only routing.
			singleDown, err := h.mgr.CreateTask(CreateTaskRequest{
				SwarmID:      f.id,
				CallerConvID: f.coordConv,
				Name:         "t_single_down",
				Purpose:      "Small helper update",
			})
			noErr(t, err, "CreateTask downgrade")
			wantEq(t, singleDown.CostTier, "", "single CreateTask rejects downgrade below standard baseline")

			singleUp, err := h.mgr.CreateTask(CreateTaskRequest{
				SwarmID:      f.id,
				CallerConvID: f.coordConv,
				Name:         "t_single_up",
				Purpose:      "Small helper update",
			})
			noErr(t, err, "CreateTask upgrade")
			wantEq(t, singleUp.CostTier, CostTierComplex, "single CreateTask applies upward prediction")
			wantEq(t, calls.Load(), int32(17), "total cost_router call count after single CreateTask calls")
		})
	}
}

func TestCreateTasksBatch_UntaggedCostRoutingPreservesModesAndEvaluateCostTierAPI(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_COST_ROUTER", "0") // Exercise the transport backend.
	t.Run("disabled_mode", func(t *testing.T) {
		h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
		defer h.mgr.Close()
		f := h.initSwarm("conv-coord-cr-disabled", "Cost Routing Disabled", "Verify disabled mode behavior")

		created, err := h.mgr.CreateTasksBatch(f.id, f.coordConv, []CreateTaskRequest{
			{Name: "t_plain", Purpose: "Small helper update"},
			{Name: "t_conc", Purpose: "Fix race condition in scheduler", OwnedPaths: []string{"internal/swarm/**"}},
			{Name: "t_explicit", Purpose: "Small helper update", CostTier: CostTierTrivial},
		})
		noErr(t, err, "CreateTasksBatch disabled")
		wantEq(t, created[0].CostTier, "", "disabled leaves untagged standard task empty")
		wantEq(t, created[1].CostTier, CostTierComplex, "disabled preserves concurrency floor")
		wantEq(t, created[2].CostTier, CostTierTrivial, "disabled preserves explicit tag")
	})

	t.Run("shadow_only_mode", func(t *testing.T) {
		var transportCalls atomic.Int32
		shadowRunner := newTestDecisionRunner(t, &mockDecisionTransport{
			fn: func(context.Context, decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
				transportCalls.Add(1)
				return choiceResp("cost_tier", CostTierCritical, 0.96, nil), nil
			},
		}, func(cfg *decisions.Config) {
			cfg.ActiveHooksSet = true
			cfg.ActiveHooks = []string{decisions.HookDAGReflex}
		})

		h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
		defer h.mgr.Close()
		h.mgr.SetDecisionsRunner(shadowRunner)
		offPol := DefaultDynamicModelPolicy()
		offPol.Mode = TaperModeOff
		h.mgr.SetDynamicModelPolicy(&offPol)
		f := h.initSwarm("conv-coord-cr-shadow", "Cost Routing Shadow Only", "Verify shadow-only mode does not apply tier")

		created, err := h.mgr.CreateTasksBatch(f.id, f.coordConv, []CreateTaskRequest{
			{Name: "t_shadow_plain", Purpose: "Small helper update"},
			{Name: "t_shadow_explicit", Purpose: "Small helper update", CostTier: CostTierStandard},
		})
		noErr(t, err, "CreateTasksBatch shadow_only")
		wantEq(t, created[0].CostTier, "", "shadow_only must not apply upward tier")
		wantEq(t, created[1].CostTier, CostTierStandard, "shadow_only preserves explicit tag")

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		noErr(t, shadowRunner.Flush(ctx), "shadowRunner.Flush")
		wantEq(t, transportCalls.Load(), int32(1), "shadow_only still records async observation for untagged task")
	})

	t.Run("evaluate_cost_tier_api_unchanged", func(t *testing.T) {
		runner := newTestDecisionRunner(t, &mockDecisionTransport{
			fn: func(context.Context, decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
				return choiceResp("cost_tier", CostTierTrivial, 0.94, nil), nil
			},
		}, func(cfg *decisions.Config) {
			cfg.ActiveHooksSet = true
			cfg.ActiveHooks = []string{decisions.HookCostRouter}
		})
		h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
		defer h.mgr.Close()
		h.mgr.SetDecisionsRunner(runner)

		// Direct EvaluateCostTier callers still receive the raw applied classification.
		dec := h.mgr.EvaluateCostTier(context.Background(), "sw-direct-api", decisions.CostRouterInput{
			TaskName:    "t_direct",
			Purpose:     "Small helper update",
			CurrentTier: CostTierStandard,
		})
		wantTrue(t, dec.Applied && dec.CostTier == CostTierTrivial && dec.Source == "decisions",
			"EvaluateCostTier API must remain unchanged, got %+v", dec)
	})
}

func TestCreateTasksBatch_SharedCostRouterCorrelatesOnce(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_COST_ROUTER", "0") // Exercise the transport backend.
	for _, tc := range []struct {
		name, source  string
		shadow, gated bool
	}{
		{"active", DecisionTrafficSourceLive, false, false},
		{"shadow", DecisionTrafficSourceLive, true, false},
		{"accuracy_gate", DecisionTrafficSourceLive, false, true},
		{"isolated", DecisionTrafficSourceStress, false, false},
		{"isolated_shadow", DecisionTrafficSourceReplay, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls, liveCalls atomic.Int32
			runner := newTestDecisionRunner(t, &mockDecisionTransport{
				fn: func(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
					if _, ok := req.Questions["cost_tier"]; ok {
						calls.Add(1)
						return choiceResp("cost_tier", CostTierComplex, 0.91, nil), nil
					}
					return defaultJevAnswerTransport(nil, nil).CreateDecision(ctx, req)
				},
			}, func(cfg *decisions.Config) {
				cfg.DBPath = filepath.Join(t.TempDir(), decisions.ShadowDBFileName)
				cfg.ActiveHooksSet = true
				cfg.CostRouterGateMinSamples = 1
				if tc.shadow {
					cfg.ActiveHooks = []string{decisions.HookDAGReflex}
				} else {
					cfg.ActiveHooks = []string{decisions.HookCostRouter}
				}
			})
			if tc.gated {
				// One historical miss closes the configured one-sample accuracy gate.
				noErr(t, runner.Store().RecordObservation(t.Context(), decisions.Observation{
					DecisionID: "miss", Hook: decisions.HookCostRouter, QuestionID: "cost_tier",
					QuestionType: string(decisions.QuestionTypeChoice), Model: decisions.DefaultModel,
					PredictedLabel: CostTierTrivial, CreatedAt: time.Now().Add(-time.Hour),
				}), "seed cost observation")
				noErr(t, runner.RecordOutcome(t.Context(), decisions.Outcome{
					DecisionID: "miss", Hook: decisions.HookCostRouter, ActualLabel: CostTierCritical,
				}), "seed cost outcome")
			}
			h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
			defer h.mgr.Close()
			live := runner
			if isNonLiveDecisionSource(tc.source) {
				h.mgr.SetIsolatedDecisionsRunner(runner)
				live = newTestDecisionRunner(t, &mockDecisionTransport{
					fn: func(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
						liveCalls.Add(1)
						return decisions.CreateDecisionResponse{}, nil
					},
				}, nil)
			}
			h.mgr.SetDecisionsRunner(live)
			h.mgr.SetJevRunner(live)
			pol := DefaultDynamicModelPolicy()
			pol.Mode = TaperModeOff
			h.mgr.SetDynamicModelPolicy(&pol)
			f := h.initSwarm("conv-coord-shared", "["+tc.source+"] shared cost test", "Route each task once", func(r *InitSwarmRequest) {
				r.Recursion = &RecursionPolicy{MaxDepth: 3, MaxChildrenPerNode: 4, MaxActiveSwarms: 8, MaxTreeMembers: 24, MaxConcurrentActive: 6, MaxCostTierRank: 3}
			})
			w := f.spawn("w1", RoleWorker, "pro")
			v := f.spawn("v1", RoleVerifier, "flash-next")
			tasks := f.tasks(
				CreateTaskRequest{Name: "t_auto", Purpose: "Small helper update"},
				CreateTaskRequest{Name: "t_explicit", Purpose: "Small helper update", CostTier: CostTierCritical},
				CreateTaskRequest{Name: "scan_files", Purpose: "List files in repo", ReadOnly: true},
			)
			wantTier := CostTierComplex
			wantShadow := uint64(1) // explicit tier only
			if tc.shadow || tc.gated {
				wantTier = ""
				wantShadow = 3
			}
			wantEq(t, tasks[0].CostTier, wantTier, "automatic tier")
			wantEq(t, tasks[1].CostTier, CostTierCritical, "explicit tier")
			wantEq(t, tasks[2].CostTier, wantTier, "automatic scout tier")
			f.claim("t_auto", w.Name)
			f.complete("t_auto", w.Name, v.Name, "verified change")

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			noErr(t, h.mgr.flushJevHooks(ctx), "flush hooks")
			noErr(t, runner.Flush(ctx), "flush runner")
			noErr(t, live.Flush(ctx), "flush live runner")
			wantEq(t, liveCalls.Load(), int32(0), "isolated task stayed off live runner")
			wantEq(t, calls.Load(), int32(3), "one cost request per task")
			counters := h.mgr.DecisionsTelemetry().BySourceHook[tc.source][decisions.HookCostRouter]
			wantEq(t, counters.Eligible, uint64(3), "eligible")
			wantEq(t, counters.Submitted, uint64(3), "submitted")
			wantEq(t, counters.Evaluated, uint64(3), "evaluated")
			wantEq(t, counters.ShadowOnly, wantShadow, "shadow-only")
			wantEq(t, counters.Applied, 3-wantShadow, "applied")
			wantEq(t, counters.Labeled, uint64(1), "accepted task labeled once")
			if isNonLiveDecisionSource(tc.source) {
				wantEq(t, counters.Isolated, uint64(3), "isolated")
			}
			rows, err := runner.Store().ListJoinedEvaluations(ctx, decisions.ScorecardFilter{Hook: decisions.HookCostRouter, Since: time.Now().Add(-time.Minute)})
			noErr(t, err, "joined costs")
			wantEq(t, len(rows), 3, "one observation per task")
			baselines := map[string]string{"t_auto": CostTierStandard, "t_explicit": CostTierComplex, "scan_files": CostTierTrivial}
			for _, row := range rows {
				name := row.Observation.TaskName
				wantEq(t, row.Observation.NodeID, name, "node id")
				wantEq(t, row.Observation.RunID, f.id, "run id")
				wantTrue(t, row.Outcome != nil, "missing outcome for %s", name)
				wantEq(t, row.Outcome.BaselineLabel, baselines[name], "clamped pre-upgrade baseline for "+name)
				delete(baselines, name)
				if name == "t_auto" {
					wantTrue(t, row.Outcome.OutcomeSuccess != nil && *row.Outcome.OutcomeSuccess && row.Outcome.ActualLabel != "", "missing finalized outcome: %+v", row.Outcome)
				}
			}
			wantEq(t, len(baselines), 0, "all tasks joined")
		})
	}
}
