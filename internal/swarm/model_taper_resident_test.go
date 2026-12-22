package swarm

import (
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

// Backend selection is separate from permission to switch. Exercise both
// planner defaults and both cost settings through the live manager lookup.
func TestResidentTaperOverrides(t *testing.T) {
	h, _, _ := newTaperTestHarness(t, nil)
	for _, planner := range []string{"", PlannerCogitamus} {
		f := h.initSwarm("override-"+planner, "Local routing", "Build a field recorder", func(r *InitSwarmRequest) {
			r.Planner = planner
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy()
		})
		ls, err := h.mgr.getLiveShallow(f.id)
		if err != nil || ls == nil {
			t.Fatal(err)
		}
		for cost, costMode := range map[string]string{"": "1", "1": "1", "shadow": "shadow", "0": ""} {
			t.Setenv("NECTERE_COGITAMUS_COST_ROUTER", cost)
			for _, tc := range []struct {
				controller, taper string
				resident, shadow  bool
			}{
				{"", "", true, false},
				{"", "typo", true, false},
				{"0", "", false, false},
				{"", "1", true, false},
				{"0", "shadow", true, true},
				{"1", "0", false, false},
				{"shadow", "1", true, true},
				{"shadow", "false", false, true},
				{"1", "typo", true, false},
				{"", "off", false, false},
			} {
				t.Setenv("NECTERE_COGITAMUS_CONTROLLER", tc.controller)
				t.Setenv("NECTERE_COGITAMUS_TAPER", tc.taper)
				ls.mu.RLock()
				backend, _ := h.mgr.taperBackendLocked(ls)
				policy := h.mgr.dynamicModel.effectivePolicyLocked(ls)
				ls.mu.RUnlock()
				if backend.Resident != tc.resident || (policy.Mode == TaperModeShadow) != tc.shadow ||
					!policy.StartRoutingEnabled || h.mgr.costRouterSuppressedByTaper(f.id) != !tc.shadow ||
					decisions.CogitamusCostMode() != costMode || decisions.CogitamusShadowOnly() != (tc.controller == "shadow") ||
					decisions.CogitamusEnabled() != (tc.controller == "1" || tc.controller == "shadow") {
					t.Fatalf("planner=%q cost=%q %+v: resident=%t mode=%s startRouting=%t suppressed=%t", planner, cost, tc, backend.Resident, policy.Mode, policy.StartRoutingEnabled, h.mgr.costRouterSuppressedByTaper(f.id))
				}
			}
		}
	}
}

func TestResidentTaperShadowAndFailure(t *testing.T) {
	for _, tc := range []struct {
		name, controller, taper, policy string
		invalid                         bool
	}{
		{"taper only", "", "shadow", TaperModeActive, false},
		{"controller ceiling", "shadow", "1", TaperModeActive, false},
		{"policy ceiling", "", "1", TaperModeShadow, false},
		{"bad telemetry", "", "1", TaperModeActive, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("NECTERE_COGITAMUS_CONTROLLER", tc.controller)
			t.Setenv("NECTERE_COGITAMUS_TAPER", tc.taper)
			t.Setenv("NECTERE_COGITAMUS_COST_ROUTER", "")
			tr := &taperTestTransport{}
			h, tls, runner := newTaperTestHarness(t, tr)
			f := h.initSwarm("taper-guard", "Resident guard", "Keep the current model", func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
					p.Mode = tc.policy
					p.CheckIntervalSteps = 20
				})
			})
			w := spawnTaperable(f, "w", "pro-next")
			spawnParked(f, "v", RoleVerifier, "opus-high")
			f.task("edit", "Apply an edit")
			claimAndWake(f, "edit", w.Name)
			conv := f.conv(w.Name)
			seedWatchdogTaperBaseline(t, h, tls, f.id, w.Name, conv, 6)
			ss := lsclient.SessionState{Status: "CASCADE_RUN_STATUS_RUNNING", StepCount: 12, EditSteps: 2, CommandSteps: 2,
				Usage: &lsclient.TokenUsage{ModelCalls: 4, InputTokens: 2000, OutputTokens: 500}}
			if tc.invalid {
				ss.RecentErrors = -1
			}
			tls.setSessionState(conv, ss)
			before := f.state().Members[w.Name].ModelEnum
			switched, action, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "edit", w.Name)
			if switched || (err != nil) != tc.invalid || len(tls.cancelFlagsSnapshot()) != 0 || f.state().Members[w.Name].ModelEnum != before ||
				len(tr.snapshotReqs(decisions.HookModelTaper)) != 0 {
				t.Fatalf("switch=%t action=%q err=%v", switched, action, err)
			}
			noErr(t, runner.Flush(h.ctx))
			rows, err := runner.Store().ListJoinedEvaluations(h.ctx, decisions.ScorecardFilter{Hook: decisions.HookModelTaper})
			noErr(t, err)
			if tc.invalid {
				if action != "" || len(rows) != 0 {
					t.Fatal("malformed observation produced a decision")
				}
			} else if action != "taper_model" || len(rows) != 1 || rows[0].Observation.PredictedLabel != action || rows[0].Observation.DecisionID == "" {
				t.Fatalf("missing shadow advice, action=%q rows=%d", action, len(rows))
			}
		})
	}
}
