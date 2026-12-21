package swarm

import (
	"context"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
)

func newActiveReviewTestRunner(t *testing.T, tr decisions.Transport) *decisions.ShadowRunner {
	t.Helper()
	cfg := decisions.DefaultConfig(t.TempDir())
	cfg.Mode = decisions.ModeShadow
	cfg.DBPath = filepath.Join(t.TempDir(), decisions.ShadowDBFileName)
	cfg.Transport = tr
	cfg.ActiveHooks = []string{decisions.HookCostRouter, decisions.HookDAGReflex, decisions.HookDissentTriage}
	cfg.ActiveHooksSet = true
	cfg.MaxQPS = -1
	cfg.MaxConcurrency = 2
	cfg.QueueCap = 512
	cfg.ABSampleRate = 0
	cfg.CallTimeout = 2 * time.Second
	r, err := decisions.NewShadowRunner(cfg)
	if err != nil {
		t.Fatalf("NewShadowRunner: %v", err)
	}
	return r
}

func TestReviewDecisionDedup_JevRunnerSuppressesDuplicateDissentTriage(t *testing.T) {
	t.Setenv(decisions.EnvActiveHooks, "cost_router,dag_reflex,dissent_triage")
	var dissentCalls atomic.Int32
	var reflexCalls atomic.Int32
	var remoteCalls atomic.Int32

	tr := &mockDecisionTransport{
		fn: func(_ context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			if _, ok := req.Questions["triage_action"]; ok {
				dissentCalls.Add(1)
				return choiceResp("triage_action", "reject_or_abort", 0.85, map[string]decisions.Answer{
					"is_blocking_defect": {Confidence: 0.85, Noul: &decisions.NoulAnswer{Value: true, Noul: 0.85}},
					"severity":           {Confidence: 0.85, Score: &decisions.ScoreAnswer{Score: 3, MostLikelyLevel: 3}},
				}), nil
			}
			if _, ok := req.Questions["action"]; ok {
				reflexCalls.Add(1)
				return choiceResp("action", "rewire", 0.82, nil), nil
			}
			return decisions.CreateDecisionResponse{Answers: map[string]decisions.Answer{}}, nil
		},
	}

	runner := newActiveReviewTestRunner(t, tr)
	defer func() { _ = runner.Close() }()

	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()

	// Attach the same runner to both Jev hooks and Decisions bridge, plus a remote fallback.
	h.mgr.SetJevRunner(runner)
	h.mgr.SetDecisionsRunner(runner)
	h.mgr.SetRemoteDecisionEvaluator(&mockRemoteDecisionEval{
		fn: func(_ context.Context, _ string, _ decisions.PromptSpec, _ decisions.ShadowMeta) (decisions.SyncDecisionResult, string, error) {
			remoteCalls.Add(1)
			return decisions.SyncDecisionResult{}, "", nil
		},
	})

	f := h.initSwarm("conv-coord-dedup", "Dedup Swarm", "Verify dissent_triage and dag_reflex dedup")
	w := f.spawn("w1", RoleWorker, "")
	v := f.spawn("v1", RoleVerifier, "")
	f.task("t1", "Verify auth check")
	f.claim("t1", w.Name)

	_, err := h.mgr.ReportWork(ReportWorkRequest{
		SwarmID: f.id, CallerConvID: w.ConversationID, TaskName: "t1",
		Content: "implemented handler", Summary: "implemented handler",
	})
	noErr(t, err, "ReportWork")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks after ReportWork")
	noErr(t, h.mgr.flushJevAdvisories(ctx), "flushJevAdvisories after ReportWork")
	wantEq(t, int(reflexCalls.Load()), 1, "expected ReportWork jev_hooks to fire dag_reflex once")

	_, err = h.mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: f.id, CallerConvID: v.ConversationID, TaskName: "t1",
		Dissent: true, Assessment: "missing auth check",
	})
	noErr(t, err, "WitnessReview blocking dissent")

	noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks after WitnessReview")
	noErr(t, h.mgr.flushJevAdvisories(ctx), "flushJevAdvisories after WitnessReview")
	h.mgr.asyncWG.Wait()

	// Confirm jev_hooks emitted exactly 1 correlated dissent_triage and 1 dag_reflex advisory,
	// while dispatchReviewDecisionEvents suppressed both bridge advisories because JevRunner != nil.
	wantEq(t, int(dissentCalls.Load()), 1, "expected exactly 1 dissent_triage observation with JevRunner attached")
	wantEq(t, int(reflexCalls.Load()), 1, "expected dag_reflex to fire once total (no duplicate from WitnessReview when JevRunner attached)")
	wantEq(t, int(remoteCalls.Load()), 0, "expected no remote fallback calls when local runner succeeds")

	board, _, err := h.mgr.ReadBoard(f.id, f.coordConv, 0, "", "", "", 200)
	noErr(t, err, "ReadBoard")
	var jevDissentCount, bridgeDissentCount, jevReflexCount, bridgeReflexCount int
	for _, e := range board {
		switch {
		case e.Action == jevAdvisoryAction && e.Meta["hook"] == decisions.HookDissentTriage:
			jevDissentCount++
		case e.Action == DecisionAdvisoryAction && e.Meta["hook"] == decisions.HookDissentTriage:
			bridgeDissentCount++
		case e.Action == jevAdvisoryAction && e.Meta["hook"] == decisions.HookDAGReflex:
			jevReflexCount++
		case e.Action == DecisionAdvisoryAction && e.Meta["hook"] == decisions.HookDAGReflex:
			bridgeReflexCount++
		}
	}
	wantEq(t, jevDissentCount, 1, "expected 1 jev_advisory dissent_triage")
	wantEq(t, bridgeDissentCount, 0, "expected 0 duplicate decision_advisory dissent_triage")
	wantEq(t, jevReflexCount, 1, "expected 1 jev_advisory dag_reflex")
	wantEq(t, bridgeReflexCount, 0, "expected 0 duplicate decision_advisory dag_reflex")
}

func TestReviewDecisionDedup_RemoteOnlyFallbackWhenJevRunnerNil(t *testing.T) {
	t.Setenv(decisions.EnvActiveHooks, "cost_router,dag_reflex,dissent_triage")
	var remoteDissentCalls atomic.Int32
	var remoteReflexCalls atomic.Int32

	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()

	// JevRunner == nil, DecisionsRunner == nil, RemoteDecisionEvaluator != nil.
	h.mgr.SetRemoteDecisionEvaluator(&mockRemoteDecisionEval{
		fn: func(_ context.Context, _ string, spec decisions.PromptSpec, _ decisions.ShadowMeta) (decisions.SyncDecisionResult, string, error) {
			switch spec.Hook {
			case decisions.HookDissentTriage:
				remoteDissentCalls.Add(1)
				return decisions.SyncDecisionResult{
					Response: choiceResp("triage_action", "reject_or_abort", 0.88, map[string]decisions.Answer{
						"is_blocking_defect": {Confidence: 0.88, Noul: &decisions.NoulAnswer{Value: true, Noul: 0.88}},
						"severity":           {Confidence: 0.88, Score: &decisions.ScoreAnswer{Score: 3, MostLikelyLevel: 3}},
					}),
					DecisionID: "rem-dissent-1",
					UsedModel:  decisions.DefaultModel,
				}, "peer-dissent", nil
			case decisions.HookDAGReflex:
				remoteReflexCalls.Add(1)
				return decisions.SyncDecisionResult{
					Response:   choiceResp("action", "rewire", 0.86, nil),
					DecisionID: "rem-reflex-1",
					UsedModel:  decisions.DefaultModel,
				}, "peer-reflex", nil
			default:
				return decisions.SyncDecisionResult{}, "peer-other", nil
			}
		},
	})

	f := h.initSwarm("conv-coord-remote-dedup", "Remote Dedup Swarm", "Verify remote fallback")
	w := f.spawn("w1", RoleWorker, "")
	v := f.spawn("v1", RoleVerifier, "")
	f.task("t_rem", "Remote fallback task")
	f.claim("t_rem", w.Name)

	_, err := h.mgr.ReportWork(ReportWorkRequest{
		SwarmID: f.id, CallerConvID: w.ConversationID, TaskName: "t_rem",
		Content: "done", Summary: "done",
	})
	noErr(t, err, "ReportWork")

	_, err = h.mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: f.id, CallerConvID: v.ConversationID, TaskName: "t_rem",
		Dissent: true, Assessment: "remote review defect",
	})
	noErr(t, err, "WitnessReview blocking dissent")

	dissentEntry := waitForAdvisory(t, f, "[decision:dissent_triage]", 2*time.Second)
	wantContains(t, dissentEntry.Text, "source=remote:peer-dissent", "remote dissent source")
	wantContains(t, dissentEntry.Text, "action=reject_or_abort", "remote dissent action")

	reflexEntry := waitForAdvisory(t, f, "[decision:dag_reflex]", 2*time.Second)
	wantContains(t, reflexEntry.Text, "source=remote:peer-reflex", "remote reflex source")
	wantContains(t, reflexEntry.Text, "trigger=witness_dissent", "remote reflex trigger")

	wantEq(t, int(remoteDissentCalls.Load()), 1, "expected 1 remote dissent_triage call when JevRunner is nil")
	wantEq(t, int(remoteReflexCalls.Load()), 1, "expected 1 remote dag_reflex call when JevRunner is nil")
}

func TestReviewDecisionDedup_LocalDecisionsFallbackWhenJevRunnerNil(t *testing.T) {
	t.Setenv(decisions.EnvActiveHooks, "cost_router,dag_reflex,dissent_triage")
	var dissentCalls atomic.Int32
	var reflexCalls atomic.Int32

	tr := &mockDecisionTransport{
		fn: func(_ context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			if _, ok := req.Questions["triage_action"]; ok {
				dissentCalls.Add(1)
				return choiceResp("triage_action", "reject_or_abort", 0.85, nil), nil
			}
			if _, ok := req.Questions["action"]; ok {
				reflexCalls.Add(1)
				return choiceResp("action", "rewire", 0.84, nil), nil
			}
			return decisions.CreateDecisionResponse{Answers: map[string]decisions.Answer{}}, nil
		},
	}

	runner := newActiveReviewTestRunner(t, tr)
	defer func() { _ = runner.Close() }()

	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()

	// JevRunner == nil, DecisionsRunner != nil: WitnessReview must fall back to TriggerDAGReflexAsync & TriggerDissentTriageAsync.
	h.mgr.SetDecisionsRunner(runner)

	f := h.initSwarm("conv-coord-local-fallback", "Local Fallback Swarm", "Verify local DecisionsRunner fallback")
	w := f.spawn("w1", RoleWorker, "")
	v := f.spawn("v1", RoleVerifier, "")
	f.task("t_loc", "Local fallback task")
	f.claim("t_loc", w.Name)

	_, err := h.mgr.ReportWork(ReportWorkRequest{
		SwarmID: f.id, CallerConvID: w.ConversationID, TaskName: "t_loc",
		Content: "done", Summary: "done",
	})
	noErr(t, err, "ReportWork")
	wantEq(t, int(reflexCalls.Load()), 0, "expected 0 ReportWork dag_reflex calls when JevRunner is nil")

	_, err = h.mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: f.id, CallerConvID: v.ConversationID, TaskName: "t_loc",
		Dissent: true, Assessment: "local review defect",
	})
	noErr(t, err, "WitnessReview blocking dissent")
	h.mgr.asyncWG.Wait()

	reflexEntry := waitForAdvisory(t, f, "[decision:dag_reflex]", 2*time.Second)
	wantContains(t, reflexEntry.Text, "task=t_loc", "dag_reflex task")
	wantContains(t, reflexEntry.Text, "trigger=witness_dissent", "dag_reflex trigger")

	dissentEntry := waitForAdvisory(t, f, "[decision:dissent_triage]", 2*time.Second)
	wantContains(t, dissentEntry.Text, "task=t_loc", "dissent_triage task")

	wantEq(t, int(dissentCalls.Load()), 1, "expected 1 local dissent_triage fallback call when JevRunner is nil")
	wantEq(t, int(reflexCalls.Load()), 1, "expected 1 local dag_reflex fallback call when JevRunner is nil")
}

func TestReviewDecisionDedup_BatchSuppressesDuplicateDissentTriage(t *testing.T) {
	t.Setenv(decisions.EnvActiveHooks, "cost_router,dag_reflex,dissent_triage")
	var dissentCalls atomic.Int32
	var reflexCalls atomic.Int32

	tr := &mockDecisionTransport{
		fn: func(_ context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			if _, ok := req.Questions["triage_action"]; ok {
				dissentCalls.Add(1)
				return choiceResp("triage_action", "reject_or_abort", 0.80, nil), nil
			}
			if _, ok := req.Questions["action"]; ok {
				reflexCalls.Add(1)
				return choiceResp("action", "rewire", 0.80, nil), nil
			}
			return decisions.CreateDecisionResponse{Answers: map[string]decisions.Answer{}}, nil
		},
	}

	runner := newActiveReviewTestRunner(t, tr)
	defer func() { _ = runner.Close() }()

	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()
	h.mgr.SetJevRunner(runner)
	h.mgr.SetDecisionsRunner(runner)

	f := h.initSwarm("conv-coord-batch-dedup", "Batch Dedup Swarm", "Verify batch dissent_triage and dag_reflex dedup")
	w := f.spawn("w1", RoleWorker, "")
	v := f.spawn("v1", RoleVerifier, "")
	f.task("tb1", "Batch task 1")
	f.task("tb2", "Batch task 2")
	f.claim("tb1", w.Name)
	f.claim("tb2", w.Name, func(r *ClaimTaskRequest) { r.AllowMultiLease = true })

	for _, tn := range []string{"tb1", "tb2"} {
		_, err := h.mgr.ReportWork(ReportWorkRequest{
			SwarmID: f.id, CallerConvID: w.ConversationID, TaskName: tn,
			Content: "out " + tn, Summary: "out " + tn,
		})
		noErr(t, err, "ReportWork "+tn)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks after ReportWork")
	noErr(t, h.mgr.flushJevAdvisories(ctx), "flushJevAdvisories after ReportWork")
	wantEq(t, int(reflexCalls.Load()), 2, "expected 1 dag_reflex per reported batch task")

	res, err := h.mgr.WitnessReviewBatch(WitnessReviewBatchRequest{
		SwarmID:      f.id,
		CallerConvID: v.ConversationID,
		Reviews: []WitnessReviewRequest{
			{TaskName: "tb1", Dissent: true, Assessment: "batch dissent 1"},
			{TaskName: "tb2", Dissent: true, Assessment: "batch dissent 2"},
		},
	})
	noErr(t, err, "WitnessReviewBatch")
	wantEq(t, len(res.Reviewed), 2, "expected 2 reviewed tasks")

	noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks after batch")
	noErr(t, h.mgr.flushJevAdvisories(ctx), "flushJevAdvisories after batch")
	h.mgr.asyncWG.Wait()

	wantEq(t, int(dissentCalls.Load()), 2, "expected exactly 1 dissent_triage call per task in batch with JevRunner attached")
	wantEq(t, int(reflexCalls.Load()), 2, "expected dag_reflex to fire once per task total (0 duplicates on WitnessReviewBatch)")

	board, _, err := h.mgr.ReadBoard(f.id, f.coordConv, 0, "", "", "", 200)
	noErr(t, err, "ReadBoard")
	var jevReflex, bridgeReflex, jevDissent, bridgeDissent int
	for _, e := range board {
		switch {
		case e.Action == jevAdvisoryAction && e.Meta["hook"] == decisions.HookDAGReflex:
			jevReflex++
		case e.Action == DecisionAdvisoryAction && e.Meta["hook"] == decisions.HookDAGReflex:
			bridgeReflex++
		case e.Action == jevAdvisoryAction && e.Meta["hook"] == decisions.HookDissentTriage:
			jevDissent++
		case e.Action == DecisionAdvisoryAction && e.Meta["hook"] == decisions.HookDissentTriage:
			bridgeDissent++
		}
	}
	wantEq(t, jevReflex, 2, "expected 2 jev_advisory dag_reflex entries")
	wantEq(t, bridgeReflex, 0, "expected 0 duplicate decision_advisory dag_reflex entries")
	wantEq(t, jevDissent, 2, "expected 2 jev_advisory dissent_triage entries")
	wantEq(t, bridgeDissent, 0, "expected 0 duplicate decision_advisory dissent_triage entries")
}

func TestReviewDecisionDedup_BatchFallbackWhenJevRunnerNil(t *testing.T) {
	t.Setenv(decisions.EnvActiveHooks, "cost_router,dag_reflex,dissent_triage")
	var dissentCalls atomic.Int32
	var reflexCalls atomic.Int32

	tr := &mockDecisionTransport{
		fn: func(_ context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			if _, ok := req.Questions["triage_action"]; ok {
				dissentCalls.Add(1)
				return choiceResp("triage_action", "reject_or_abort", 0.85, nil), nil
			}
			if _, ok := req.Questions["action"]; ok {
				reflexCalls.Add(1)
				return choiceResp("action", "rewire", 0.83, nil), nil
			}
			return decisions.CreateDecisionResponse{Answers: map[string]decisions.Answer{}}, nil
		},
	}

	runner := newActiveReviewTestRunner(t, tr)
	defer func() { _ = runner.Close() }()

	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()
	// JevRunner == nil, DecisionsRunner != nil.
	h.mgr.SetDecisionsRunner(runner)

	f := h.initSwarm("conv-coord-batch-fallback", "Batch Fallback Swarm", "Verify batch fallback when JevRunner is nil")
	w := f.spawn("w1", RoleWorker, "")
	v := f.spawn("v1", RoleVerifier, "")
	f.task("tbf1", "Batch fallback task 1")
	f.task("tbf2", "Batch fallback task 2")
	f.claim("tbf1", w.Name)
	f.claim("tbf2", w.Name, func(r *ClaimTaskRequest) { r.AllowMultiLease = true })

	for _, tn := range []string{"tbf1", "tbf2"} {
		_, err := h.mgr.ReportWork(ReportWorkRequest{
			SwarmID: f.id, CallerConvID: w.ConversationID, TaskName: tn,
			Content: "out " + tn, Summary: "out " + tn,
		})
		noErr(t, err, "ReportWork "+tn)
	}

	res, err := h.mgr.WitnessReviewBatch(WitnessReviewBatchRequest{
		SwarmID:      f.id,
		CallerConvID: v.ConversationID,
		Reviews: []WitnessReviewRequest{
			{TaskName: "tbf1", Dissent: true, Assessment: "batch fallback dissent 1"},
			{TaskName: "tbf2", Dissent: true, Assessment: "batch fallback dissent 2"},
		},
	})
	noErr(t, err, "WitnessReviewBatch")
	wantEq(t, len(res.Reviewed), 2, "expected 2 reviewed tasks")
	h.mgr.asyncWG.Wait()

	wantEq(t, int(dissentCalls.Load()), 2, "expected 2 dissent_triage fallback calls in batch when JevRunner is nil")
	wantEq(t, int(reflexCalls.Load()), 2, "expected 2 dag_reflex fallback calls in batch when JevRunner is nil")

	board, _, err := h.mgr.ReadBoard(f.id, f.coordConv, 0, "", "", "", 200)
	noErr(t, err, "ReadBoard")
	var seenReflexTasks, seenDissentTasks int
	for _, e := range board {
		if e.Action == DecisionAdvisoryAction && e.Meta["hook"] == decisions.HookDAGReflex && strings.HasPrefix(e.TaskName, "tbf") {
			seenReflexTasks++
		}
		if e.Action == DecisionAdvisoryAction && e.Meta["hook"] == decisions.HookDissentTriage && strings.HasPrefix(e.TaskName, "tbf") {
			seenDissentTasks++
		}
	}
	wantEq(t, seenReflexTasks, 2, "expected 2 decision_advisory dag_reflex entries in batch fallback")
	wantEq(t, seenDissentTasks, 2, "expected 2 decision_advisory dissent_triage entries in batch fallback")
}
