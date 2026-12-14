package swarm

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/decisions"
)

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

	runner := newTestJevRunner(t, tr)
	defer func() { _ = runner.Close() }()

	h := newTestHarness(t, withStoppedWatchdog(), withIdleWait(true))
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

	f := h.initSwarm("conv-coord-dedup", "Dedup Swarm", "Verify dissent_triage dedup")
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

	// Reset reflex counter after ReportWork so we isolate WitnessReview behavior.
	reflexCalls.Store(0)
	dissentCalls.Store(0)

	_, err = h.mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: f.id, CallerConvID: v.ConversationID, TaskName: "t1",
		Dissent: true, Assessment: "missing auth check",
	})
	noErr(t, err, "WitnessReview blocking dissent")

	noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks after WitnessReview")
	noErr(t, h.mgr.flushJevAdvisories(ctx), "flushJevAdvisories after WitnessReview")

	// Wait for the non-duplicated dag_reflex advisory from dispatchReviewDecisionEvents.
	reflexEntry := waitForAdvisory(t, f, "[decision:dag_reflex]", 2*time.Second)
	wantContains(t, reflexEntry.Text, "trigger=witness_dissent", "dag_reflex trigger")
	wantContains(t, reflexEntry.Text, "action=rewire", "dag_reflex action")

	// Confirm jev_hooks emitted exactly 1 correlated dissent_triage advisory and decisions_bridge emitted 0.
	wantEq(t, int(dissentCalls.Load()), 1, "expected exactly 1 dissent_triage observation with JevRunner attached")
	wantEq(t, int(reflexCalls.Load()), 1, "expected WitnessReview dag_reflex to still fire once (not duplicated by jev_hooks)")
	wantEq(t, int(remoteCalls.Load()), 0, "expected no remote fallback calls when local runner succeeds")

	board, _, err := h.mgr.ReadBoard(f.id, f.coordConv, 0, "", "", "", 200)
	noErr(t, err, "ReadBoard")
	var jevDissentCount, bridgeDissentCount int
	for _, e := range board {
		if e.Action == jevAdvisoryAction && e.Meta["hook"] == decisions.HookDissentTriage {
			jevDissentCount++
		}
		if e.Action == DecisionAdvisoryAction && e.Meta["hook"] == decisions.HookDissentTriage {
			bridgeDissentCount++
		}
	}
	wantEq(t, jevDissentCount, 1, "expected 1 jev_advisory dissent_triage")
	wantEq(t, bridgeDissentCount, 0, "expected 0 duplicate decision_advisory dissent_triage")
}

func TestReviewDecisionDedup_RemoteOnlyFallbackWhenJevRunnerNil(t *testing.T) {
	t.Setenv(decisions.EnvActiveHooks, "cost_router,dag_reflex,dissent_triage")
	var remoteDissentCalls atomic.Int32
	var remoteReflexCalls atomic.Int32

	h := newTestHarness(t, withStoppedWatchdog(), withIdleWait(true))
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

func TestReviewDecisionDedup_BatchSuppressesDuplicateDissentTriage(t *testing.T) {
	t.Setenv(decisions.EnvActiveHooks, "cost_router,dag_reflex,dissent_triage")
	var dissentCalls atomic.Int32
	var reflexCalls atomic.Int32

	tr := &mockDecisionTransport{
		fn: func(_ context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			if _, ok := req.Questions["triage_action"]; ok {
				dissentCalls.Add(1)
				return choiceResp("triage_action", "rework", 0.80, nil), nil
			}
			if _, ok := req.Questions["action"]; ok {
				reflexCalls.Add(1)
				return choiceResp("action", "rewire", 0.80, nil), nil
			}
			return decisions.CreateDecisionResponse{Answers: map[string]decisions.Answer{}}, nil
		},
	}

	runner := newTestJevRunner(t, tr)
	defer func() { _ = runner.Close() }()

	h := newTestHarness(t, withStoppedWatchdog(), withIdleWait(true))
	defer h.mgr.Close()
	h.mgr.SetJevRunner(runner)
	h.mgr.SetDecisionsRunner(runner)

	f := h.initSwarm("conv-coord-batch-dedup", "Batch Dedup Swarm", "Verify batch dissent_triage dedup")
	w := f.spawn("w1", RoleWorker, "")
	v := f.spawn("v1", RoleVerifier, "")
	f.task("tb1", "Batch task 1")
	f.claim("tb1", w.Name)

	_, err := h.mgr.ReportWork(ReportWorkRequest{
		SwarmID: f.id, CallerConvID: w.ConversationID, TaskName: "tb1",
		Content: "out", Summary: "out",
	})
	noErr(t, err, "ReportWork")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks after ReportWork")
	noErr(t, h.mgr.flushJevAdvisories(ctx), "flushJevAdvisories after ReportWork")

	dissentCalls.Store(0)
	reflexCalls.Store(0)

	res, err := h.mgr.WitnessReviewBatch(WitnessReviewBatchRequest{
		SwarmID:      f.id,
		CallerConvID: v.ConversationID,
		Reviews: []WitnessReviewRequest{
			{TaskName: "tb1", Dissent: true, Assessment: "batch dissent"},
		},
	})
	noErr(t, err, "WitnessReviewBatch")
	wantEq(t, len(res.Reviewed), 1, "expected 1 reviewed task")

	noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks after batch")
	noErr(t, h.mgr.flushJevAdvisories(ctx), "flushJevAdvisories after batch")

	entry := waitForAdvisory(t, f, "[decision:dag_reflex]", 2*time.Second)
	if !strings.Contains(entry.Text, "task=tb1") {
		t.Fatalf("expected dag_reflex advisory for tb1, got %q", entry.Text)
	}

	wantEq(t, int(dissentCalls.Load()), 1, "expected exactly 1 dissent_triage call in batch with JevRunner attached")
	wantEq(t, int(reflexCalls.Load()), 1, "expected 1 dag_reflex call in batch")
}
