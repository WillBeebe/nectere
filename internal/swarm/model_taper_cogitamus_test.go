package swarm

import (
	"slices"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestCogitamusSwitchesLocally(t *testing.T) {
	t.Run("optional store", func(t *testing.T) { exerciseLocalTaper(t, true) })
	t.Run("standalone", func(t *testing.T) { exerciseLocalTaper(t, false) })
}

func exerciseLocalTaper(t *testing.T, store bool) {
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "")
	tr := &taperTestTransport{}
	var transport decisions.Transport
	if store {
		transport = tr
	}
	h, tls, runner := newTaperTestHarness(t, transport)
	if store {
		h.mgr.SetResidentTaperDefault(true)
	}
	f := h.initSwarm("conv-cogitamus", "Local listener", "Evaluate a taper", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.StartRoutingEnabled = false
			p.CheckIntervalSteps = 20
		})
	})
	w := spawnTaperable(f, "w1", "pro-next")
	spawnParked(f, "v1", RoleVerifier, "opus-high")
	source := spawnParked(f, "source", RoleWorker, "pro-next")
	f.task("schema", "Publish a schema")
	f.task("contract", "Verify the schema", func(r *CreateTaskRequest) { r.DependsOn = []PendingTaskDep{{TaskName: "schema"}} })
	f.task("second", "Review the other endpoint")
	f.task("t_local", "Apply and verify an edit", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/m.go"}
		r.DependsOn = []PendingTaskDep{{TaskName: "contract"}, {TaskName: "second"}}
	})
	for _, name := range []string{"schema", "contract", "second"} {
		f.claim(name, source.Name)
		f.complete(name, source.Name, "v1", "verified")
	}
	claimAndWake(f, "t_local", w.Name)
	conv := f.conv(w.Name)
	seedWatchdogTaperBaseline(t, h, tls, f.id, w.Name, conv, 6)
	tls.setSessionState(conv, lsclient.SessionState{
		Status: "CASCADE_RUN_STATUS_RUNNING", StepCount: 12, EditSteps: 2, CommandSteps: 2,
		Usage: &lsclient.TokenUsage{ModelCalls: 4, InputTokens: 2000, OutputTokens: 500},
	})
	before := cogitamus.Stats().SwarmGraph
	sw, act, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_local", w.Name)
	if err != nil || !sw || act != "taper_model" {
		t.Fatalf("switch=%t action=%q err=%v", sw, act, err)
	}
	controller := h.mgr.dynamicModel
	controller.mu.Lock()
	trial := controller.trials[taperTaskKey{swarmID: f.id, taskName: "t_local"}]
	explored := trial != nil && slices.Contains(trial.GraphMemory.Seen, "schema")
	controller.mu.Unlock()
	if after := cogitamus.Stats().SwarmGraph; after.SettledPairs <= before.SettledPairs {
		t.Fatalf("missing verified reader pair: before=%+v after=%+v", before, after)
	}
	if !explored {
		t.Fatal("graph readers did not visit the declared dependency")
	}
	if reqs := tr.snapshotReqs(decisions.HookModelTaper); len(reqs) != 0 {
		t.Fatalf("%d remote taper calls", len(reqs))
	}
	if runner == nil {
		if store {
			t.Fatal("missing observation store")
		}
		f.complete("t_local", w.Name, "v1", "verified")
		controller.mu.Lock()
		finalized := trial.Finalized
		controller.mu.Unlock()
		if !finalized {
			t.Fatal("standalone trial not finalized")
		}
		return
	}
	if err := runner.Flush(h.ctx); err != nil {
		t.Fatal(err)
	}
	rows, err := runner.Store().ListJoinedEvaluations(h.ctx, decisions.ScorecardFilter{Hook: decisions.HookModelTaper})
	if err != nil || len(rows) != 1 {
		t.Fatalf("taper observations=%d, err=%v", len(rows), err)
	}
	obs := rows[0].Observation
	if obs.Model != cogitamus.TaperV2ModelID() || obs.PredictedLabel != act || obs.TaskName != "t_local" || obs.InputTokens != 0 || obs.InputDigest == "" {
		t.Fatalf("unexpected observation %+v", obs)
	}
}

func TestCogitamusStartRouting(t *testing.T) {
	for _, tc := range []struct {
		name, controller    string
		planner, store, off bool
	}{
		{"daemon default", "", false, true, false},
		{"planner default", "", true, false, false},
		{"standalone", "1", false, false, false},
		{"shadow", "shadow", false, true, false},
		{"disabled", "shadow", false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("NECTERE_COGITAMUS_CONTROLLER", tc.controller)
			tr := &taperTestTransport{}
			var transport decisions.Transport
			if tc.store {
				transport = tr
			}
			h, _, runner := newTaperTestHarness(t, transport)
			h.mgr.SetResidentTaperDefault(!tc.planner && tc.controller == "")
			f := h.initSwarm("coord-router", "Embedded start router", "Design a field recorder", func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				if tc.planner {
					r.Planner = PlannerCogitamus
				}
				r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
					p.StartRoutingEnabled = true
					if tc.off {
						p.Mode = TaperModeOff
					}
				})
			})
			w := spawnTaperable(f, "w", "pro-next")
			spawnParked(f, "v", RoleVerifier, "opus-high")
			task := "inspect"
			if tc.planner {
				task = f.snap.TaskOrder[0]
			} else {
				f.task(task, "Inspect the recorder")
			}
			f.claim(task, w.Name)
			c := h.mgr.dynamicModel
			c.mu.Lock()
			trial := c.trials[taperTaskKey{swarmID: f.id, taskName: task}]
			observed := trial != nil && trial.StartDecisionID != "" && trial.StartProfile != ""
			shadow := trial != nil && trial.Mode == TaperModeShadow && !trial.StartSwitched
			c.mu.Unlock()
			if observed == tc.off || (tc.controller == "shadow" && !tc.off && !shadow) {
				t.Fatalf("observed=%t shadow=%t", observed, shadow)
			}
			if len(tr.snapshotReqs(decisions.HookTaskStartRouter)) != 0 {
				t.Fatal("external start routing")
			}
			if runner != nil {
				noErr(t, runner.Flush(h.ctx))
				rows, err := runner.Store().ListJoinedEvaluations(h.ctx, decisions.ScorecardFilter{Hook: decisions.HookTaskStartRouter})
				noErr(t, err)
				if len(rows) != 1 || rows[0].Observation.Model != cogitamus.StartV2ModelID() || rows[0].Observation.InputTokens != 0 {
					t.Fatalf("unexpected start observations %+v", rows)
				}
			}
		})
	}
}
