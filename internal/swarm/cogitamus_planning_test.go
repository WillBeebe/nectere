package swarm

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
)

func TestCogitamusRetry(t *testing.T) {
	h := newTestHarness(t)
	req := InitSwarmRequest{Planner: PlannerCogitamus, CoordinatorConvID: "coord", GoalPurpose: "Design a timeline viewer " + strings.Repeat("世界", 50)}
	var wg sync.WaitGroup
	var heads sync.Map
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s, err := h.mgr.InitSwarm(context.Background(), req)
			if err != nil || len(s.Tasks) < 2 || s.NexumGoalID == s.NexumPlanHead {
				t.Errorf("incomplete plan on retry, err %v", err)
				return
			}
			heads.Store(s.NexumPlanHead, true)
		}()
	}
	wg.Wait()
	s, err := h.reopen().InitSwarm(context.Background(), req)
	noErr(t, err, "reopen")
	heads.Delete(s.NexumPlanHead)
	heads.Range(func(k, v any) bool {
		t.Fatalf("two different heads %v, %v", k, s.NexumPlanHead)
		return false
	})
	proofs, err := h.mgr.VerifySwarmProofs(s.SwarmID, false)
	noErr(t, err, "replay")
	wantTrue(t, proofs.GoalPlanVerified && len(s.Tasks) >= 2 && s.Planner == PlannerCogitamus, "missing plan on reload")
	req.GoalPurpose = "Different request"
	_, err = h.mgr.InitSwarm(context.Background(), req)
	wantErr(t, err, "different goal")
}

func TestCogitamusScope(t *testing.T) {
	h := newTestHarness(t)
	zero, tooMany, one := 0, MaxRefinementPasses+1, 1
	for _, req := range []InitSwarmRequest{
		{Planner: "unknown"}, {RefinePlan: true}, {Planner: PlannerCogitamus, CoordinatorPeer: "peer"},
		{Planner: PlannerCogitamus, GoalPurpose: strings.Repeat("x", 4097)},
		{Planner: PlannerCogitamus, RefinePlan: true, RefinementPasses: &zero},
		{Planner: PlannerCogitamus, RefinePlan: true, RefinementPasses: &tooMany},
		{Planner: PlannerCogitamus, RefinementPasses: &one},
	} {
		req.CoordinatorConvID = "coord"
		if req.GoalPurpose == "" {
			req.GoalPurpose = "Plan a field study"
		}
		_, err := h.mgr.InitSwarm(context.Background(), req)
		wantTrue(t, err != nil, "expected init rejection")
	}
	if _, _, ok := h.mgr.ResolveByConversation("coord"); ok {
		t.Fatal("invalid request left a root behind")
	}
	f := h.initSwarm("coord", "Default", "Plan a field study")
	wantTrue(t, len(f.snap.Tasks) == 0 && f.snap.Planner == "", "manual init changed")
	_, err := h.mgr.InitSwarm(context.Background(), InitSwarmRequest{
		Planner: PlannerCogitamus, CoordinatorConvID: "coord", GoalPurpose: f.snap.GoalPurpose,
	})
	wantErr(t, err, "different goal")
}

func refinementEvents(t *testing.T, f *swarmFixture) []BoardEntry {
	t.Helper()
	entries, _, err := f.mgr.ReadBoard(f.id, f.coordConv, 0, "", "", "", 100)
	noErr(t, err, "read refinement outcome")
	var results []BoardEntry
	expectedHead := f.snap.NexumPlanHead
	for _, e := range entries {
		if e.Action == "plan_refinement" {
			results = append(results, e)
			wantEq(t, e.Meta["pass"], strconv.Itoa(len(results)), "pass number")
			wantEq(t, e.Meta["pass_limit"], strconv.Itoa(f.snap.RefinementPasses), "pass limit")
			wantEq(t, e.Meta["remaining_passes"], strconv.Itoa(f.snap.RefinementPasses-len(results)), "remaining passes")
			wantEq(t, e.Meta["base_head"], expectedHead, "proposal base")
			wantEq(t, e.Head != expectedHead, e.Meta["outcome"] == "applied", "revision changed")
			expectedHead = e.Head
		}
	}
	wantTrue(t, len(results) > 0 && len(results) <= f.snap.RefinementPasses, "unexpected pass count %d", len(results))
	return results
}

func TestCogitamusRefinement(t *testing.T) {
	for _, scenario := range []string{"applied", "stale", "isolated", "unconfigured", "unavailable_or_invalid"} {
		t.Run(scenario, func(t *testing.T) {
			var calls atomic.Int32
			gate := make(chan struct{})
			started := make(chan struct{})
			release := sync.OnceFunc(func() { close(gate) })
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) == 1 {
					close(started)
				}
				var req struct{ Messages []struct{ Content string } }
				var base struct {
					Head  string `json:"base_head"`
					Tasks []cogitamus.PlanTask
				}
				if json.NewDecoder(r.Body).Decode(&req) != nil || len(req.Messages) != 2 ||
					json.Unmarshal([]byte(req.Messages[1].Content), &base) != nil || len(base.Tasks) < 2 {
					t.Error("malformed model input")
					return
				}
				select {
				case <-gate:
				case <-time.After(5 * time.Second):
					t.Error("init waited for model")
					return
				}
				if scenario == "unavailable_or_invalid" {
					w.WriteHeader(503)
					return
				}
				out := fmt.Sprintf(`{"base_head":%q,"add":[{"name":"extra_check","purpose":"Assess error bounds","acceptance":"Report interval","depends_on":[%q]}]}`, base.Head, base.Tasks[0].Name)
				fmt.Fprintf(w, `{"model":"local","done":true,"done_reason":"stop","message":{"role":"assistant","content":%q}}`, out)
			}))
			defer server.Close()
			defer release()
			t.Setenv("NECTERE_COGITAMUS_REFINER_PORT", strings.TrimPrefix(server.URL, "http://127.0.0.1:"))
			t.Setenv("NECTERE_COGITAMUS_REFINER_MODEL", "local")
			t.Setenv("NECTERE_JEV_SOURCE", "")
			if scenario == "isolated" {
				t.Setenv("NECTERE_JEV_SOURCE", "benchmark")
			}
			if scenario == "unconfigured" {
				t.Setenv("NECTERE_COGITAMUS_REFINER_MODEL", "")
			}
			h := newTestHarness(t)
			f := h.initSwarm("coord", "River samples", "Measure rainfall, then explain seasonal changes", func(r *InitSwarmRequest) {
				r.Planner, r.RefinePlan, r.GuidedReview = PlannerCogitamus, true, true
				one := 1
				r.RefinementPasses = &one
			})
			wantTrue(t, f.snap.Tasks["extra_check"] == nil && f.snap.NexumGoalID != f.snap.NexumPlanHead, "initial plan")
			before := f.snap.NexumPlanHead
			root := f.snap.TaskOrder[0]
			switch scenario {
			case "stale":
				select {
				case <-started:
				case <-time.After(5 * time.Second):
					t.Fatal("refinement request did not start")
				}
				_, err := h.mgr.CreateTask(CreateTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, Name: "manual", Purpose: "Other work", ReadOnly: true})
				noErr(t, err, "concurrent coordinator edit")
				before = f.state().NexumPlanHead
			case "applied":
				f.spawn("observer", RoleWorker, "")
				f.spawn("reviewer", RoleVerifier, "")
				f.selfClaim(root, "observer")
			}
			release()
			h.mgr.asyncWG.Wait()
			wantEq(t, refinementEvents(t, f)[0].Meta["outcome"], scenario, "outcome")
			s := f.state()
			if scenario == "applied" {
				added := s.Tasks["extra_check"]
				wantTrue(t, added != nil && added.PlanRegistered && added.ReadOnly && len(added.OwnedPaths) == 0 && len(added.PendingDeps) == 1 &&
					added.PendingDeps[0].TaskName == root && added.Status == TaskStatusWaitingDeps && s.NexumPlanHead != before, "invalid addition")
				wantEq(t, s.Tasks[root].Status, TaskStatusActive, "active lease")
				wantEq(t, s.Tasks[root].TaskID, f.snap.Tasks[root].TaskID, "original signed task")
			} else {
				wantTrue(t, s.Tasks["extra_check"] == nil && s.NexumPlanHead == before, "changed graph")
			}
			wantCalls := int32(1)
			if scenario == "isolated" || scenario == "unconfigured" {
				wantCalls = 0
			}
			wantEq(t, calls.Load(), wantCalls, "model calls")
			wantTrue(t, f.verifyProofs(false).AllVerified, "invalid plan after refinement")
		})
	}
}

// This opt-in trial sends only a synthetic goal to the configured model.
func TestCogitamusLocalModel(t *testing.T) {
	if os.Getenv("NECTERE_TEST_PLAN_REFINER") != "1" {
		t.Skip("requires an explicitly configured local model")
	}
	const goal = "Design an offline field recorder for bird calls. Compare local storage options, then draft a field test."
	var passes *int
	if raw := os.Getenv("NECTERE_TEST_REFINEMENT_PASSES"); raw != "" {
		n, err := strconv.Atoi(raw)
		noErr(t, err, "invalid NECTERE_TEST_REFINEMENT_PASSES")
		passes = &n
	}
	h := newTestHarness(t)
	started := time.Now()
	f := h.initSwarm("coord-field", "Field recorder", goal, func(r *InitSwarmRequest) {
		r.Planner, r.RefinePlan, r.GuidedReview = PlannerCogitamus, true, true
		r.RefinementPasses = passes
		r.Constraints = "Account for sudden battery loss and interrupted writes on a removable card. Support recovery without a network."
	})
	initial := time.Since(started)
	ready, err := h.mgr.ReadyTasks(f.id)
	noErr(t, err, "ready tasks")
	wantTrue(t, len(ready) > 0, "no initial work")
	f.spawn("observer", RoleWorker, "")
	f.spawn("reviewer", RoleVerifier, "")
	f.selfClaim(ready[0], "observer")
	h.mgr.asyncWG.Wait()
	s := f.state()
	elapsed := time.Since(started)
	events := refinementEvents(t, f)
	additions := 0
	for _, event := range events {
		meta, err := json.Marshal(event.Meta)
		noErr(t, err)
		t.Logf("plan_refinement head=%s %s", event.Head, meta)
		if event.Meta["outcome"] == "applied" {
			additions++
		}
	}
	last := events[len(events)-1]
	outcome := last.Meta["outcome"]
	t.Logf("initial=%v elapsed=%v result=%s initial_tasks=%d final_tasks=%d ready=%v", initial, elapsed, outcome, len(f.snap.Tasks), len(s.Tasks), ready)
	for _, name := range s.TaskOrder {
		task := s.Tasks[name]
		t.Logf("%s %s %s acceptance=%q %v", name, task.Status, task.Purpose, task.AcceptanceCriteria, task.PendingDeps)
	}
	wantEq(t, len(s.Tasks), len(f.snap.Tasks)+additions, "signed task count")
	wantEq(t, s.NexumPlanHead, last.Head, "final plan")
	wantEq(t, s.Tasks[ready[0]].Status, TaskStatusActive, "first lease")
	wantTrue(t, f.verifyProofs(false).AllVerified, "unverified final plan")
	wantTrue(t, outcome == "applied" || outcome == "unchanged", "refiner stopped with %s after %d accepted additions", outcome, additions)
}

// A local model fixture checks each request against the last accepted head.
// No network model or timer-based waiting is needed to replay this sequence.
func TestCogitamusPassSequence(t *testing.T) {
	five := 5
	for _, tc := range []struct {
		name         string
		limit        *int
		calls, added int
		last         string
	}{
		{"default", nil, 3, 3, "applied"},
		{"maximum", &five, 5, 5, "applied"},
		{"converged", &five, 5, 1, "unchanged"},
		{"repeated", &five, 5, 4, "applied"},
		{"invalid", &five, 2, 1, "unavailable_or_invalid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newTestHarness(t)
			var calls atomic.Int32
			type input struct {
				Head  string `json:"base_head"`
				Tasks []cogitamus.PlanTask
			}
			observed := make(chan input, MaxRefinementPasses)
			purposes := []string{
				"Estimate loss of samples during power interruption.",
				"Check storage capacity during a week without maintenance.",
				"Define noise rejection criteria for microphone placement.",
				"Assess time drift from clock oscillator error.",
				"Specify controls for weather exposure and moisture.",
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := int(calls.Add(1))
				var req struct{ Messages []struct{ Content string } }
				var in input
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Messages) != 2 ||
					json.Unmarshal([]byte(req.Messages[1].Content), &in) != nil || len(in.Tasks) == 0 || n > len(purposes) {
					t.Errorf("bad pass request %d", n)
					http.Error(w, "bad request", 400)
					return
				}
				observed <- in
				task := cogitamus.PlanTask{
					Name: fmt.Sprintf("extra_check_%d", n), Purpose: purposes[n-1],
					Acceptance: "Report the measured value, evidence and pass threshold.", DependsOn: []string{in.Tasks[0].Name},
				}
				add := []cogitamus.PlanTask{task}
				if n == 2 || (n > 2 && tc.name == "converged") {
					switch tc.name {
					case "converged":
						add = add[:0]
					case "repeated":
						add[0].Purpose = purposes[0]
					case "invalid":
						in.Head = "not-the-signed-head"
					}
				}
				raw, _ := json.Marshal(map[string]any{"base_head": in.Head, "add": add})
				fmt.Fprintf(w, `{"model":"local","done":true,"done_reason":"stop","prompt_eval_count":123,"eval_count":48,"message":{"role":"assistant","content":%q}}`, raw)
			}))
			defer server.Close()
			t.Setenv("NECTERE_COGITAMUS_REFINER_MODEL", "local")
			t.Setenv("NECTERE_COGITAMUS_REFINER_PORT", strings.TrimPrefix(server.URL, "http://127.0.0.1:"))
			t.Setenv("NECTERE_JEV_SOURCE", "")
			f := h.initSwarm("coord", "Field recorder", "Design a field recorder", func(r *InitSwarmRequest) {
				r.Planner, r.RefinePlan, r.RefinementPasses = PlannerCogitamus, true, tc.limit
			})
			h.mgr.asyncWG.Wait()
			events := refinementEvents(t, f)
			s := f.state()
			wantEq(t, len(events), tc.calls, "pass records")
			wantEq(t, len(s.Tasks), len(f.snap.Tasks)+tc.added, "signed additions")
			wantEq(t, events[len(events)-1].Meta["outcome"], tc.last, "last pass")
			wantEq(t, events[len(events)-1].Head, s.NexumPlanHead, "final signed head")
			wantEq(t, len(observed), len(events), "model calls")
			added := 0
			for i, e := range events {
				in := <-observed
				wantEq(t, in.Head, e.Meta["base_head"], "inference on the prior signed head")
				wantEq(t, len(in.Tasks), len(f.snap.Tasks)+added, "previous additions in model input")
				wantEq(t, e.Meta["input_tokens"], "123", "model input cost")
				wantEq(t, e.Meta["output_tokens"], "48", "model output cost")
				if i > 0 && events[i-1].Meta["outcome"] == "applied" {
					wantEq(t, in.Tasks[len(in.Tasks)-1].Name, events[i-1].TaskName, "last signed task")
				}
				if e.Meta["outcome"] == "applied" {
					added++
					wantEq(t, e.Meta["task_name"], e.TaskName)
					wantEq(t, e.Meta["dependency_count"], "1")
					wantEq(t, e.Meta["task_id"], s.Tasks[e.TaskName].TaskID)
				}
			}
			wantEq(t, added, tc.added, "applied records")
			if tc.name == "repeated" {
				wantEq(t, events[1].Meta["filtered"], "1")
			}
			wantTrue(t, f.verifyProofs(false).AllVerified, "verify signed revisions")
			exerciseRefinementBridge(t, f, s, tc.added)
			if tc.name == "maximum" {
				req := InitSwarmRequest{
					Planner: PlannerCogitamus, RefinePlan: true, RefinementPasses: &five,
					CoordinatorConvID: f.coordConv, GoalPurpose: s.GoalPurpose,
				}
				reloaded, err := h.reopen().InitSwarm(context.Background(), req)
				noErr(t, err, "reload completed refinement")
				wantEq(t, reloaded.NexumPlanHead, s.NexumPlanHead)
				wantEq(t, reloaded.RefinementPasses, 5)
				two := 2
				req.RefinementPasses = &two
				_, err = h.mgr.InitSwarm(context.Background(), req)
				wantErr(t, err, "planner configuration")
				h.mgr.asyncWG.Wait()
			}
			wantEq(t, int(calls.Load()), tc.calls, "no extra pass on reopen")
		})
	}
}

func TestCogitamusRefinementPause(t *testing.T) {
	t.Setenv("NECTERE_JEV_SOURCE", "")
	t.Setenv("NECTERE_COGITAMUS_REFINER_MODEL", "local")
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.Error(w, "invoked while paused", 500)
	}))
	defer server.Close()
	t.Setenv("NECTERE_COGITAMUS_REFINER_PORT", strings.TrimPrefix(server.URL, "http://127.0.0.1:"))
	f := newTestHarness(t).initSwarm("coord", "Reservoir", "Compare water levels", func(r *InitSwarmRequest) {
		r.Planner = PlannerCogitamus
	})
	_, err := f.mgr.SetSwarmPaused(f.id, f.coordConv, true, "Hold changes")
	noErr(t, err)
	next, _, _, outcome := f.mgr.refinePlanOnce(t.Context(), f.snap, 2)
	wantTrue(t, next == nil && outcome == "stale" && calls.Load() == 0, "obsolete head spent a model call")
}

func TestDefaultPlanStaysLocal(t *testing.T) {
	for _, mode := range []string{"", "0", "1", "shadow"} {
		t.Run("cost_"+mode, func(t *testing.T) {
			t.Setenv("NECTERE_COGITAMUS_COST_ROUTER", mode)
			var mu sync.Mutex
			var requests []decisions.CreateDecisionRequest
			runner := newTestJevRunner(t, defaultJevAnswerTransport(&mu, &requests))
			defer runner.Close()
			h := newTestHarness(t, withStoppedPromptSupervisor())
			defer h.mgr.Close()
			h.mgr.SetJevRunner(runner)
			h.mgr.SetDecisionsRunner(runner)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			countCalls := func() int {
				t.Helper()
				noErr(t, h.mgr.flushJevHooks(ctx), "queued hooks")
				noErr(t, runner.Flush(ctx), "observations")
				mu.Lock()
				defer mu.Unlock()
				return len(requests)
			}
			// Q8 enables StartRoutingEnabled by default (which suppresses cost_router);
			// disable start-routing here so this test exercises local cogitamus cost_router observations.
			req := InitSwarmRequest{
				CoordinatorConvID:  "default-local",
				GoalPurpose:        "Audit authorization and signature enforcement",
				DefaultPlanner:     true,
				DynamicModelPolicy: testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = false }),
			}
			s, err := h.mgr.InitSwarm(ctx, req)
			noErr(t, err, "default root")
			if n := countCalls(); n != 0 || len(s.Tasks) < 2 || len(s.Members) != 1 || s.AutoDispatch {
				t.Fatalf("default spawned work or submitted a paid hook: %d requests, %d tasks, %d members", n, len(s.Tasks), len(s.Members))
			}
			if mode != "0" {
				rows, err := runner.Store().ListJoinedEvaluations(ctx, decisions.ScorecardFilter{Hook: decisions.HookCostRouter})
				noErr(t, err, "read local observations")
				if len(rows) == 0 || rows[0].Observation.Model != cogitamus.CostModelID() {
					t.Fatal("missing local cost observation")
				}
			}
			// A positive control proves a configured hook was actually wired.
			req.CoordinatorConvID = "explicit-plan"
			req.DefaultPlanner = false
			req.Planner = PlannerCogitamus
			_, err = h.mgr.InitSwarm(ctx, req)
			noErr(t, err, "explicit root")
			if countCalls() == 0 {
				t.Fatal("explicit plan lost its configured shadow hooks")
			}
		})
	}
}
