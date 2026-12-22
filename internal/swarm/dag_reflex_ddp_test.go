package swarm

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
)

func TestDAGReflex_ReportWorkWitnessReviewAndBlackboard_PopulatesKahnDepthAndDDPPrior(t *testing.T) {
	t.Setenv(EnvTaperMode, "")
	t.Setenv(EnvTaperStartRoutingEnabled, "")
	t.Setenv(EnvTaperGraphPropagationEnabled, "")

	var reqMu sync.Mutex
	var reflexInputs []string
	var reflexCalls atomic.Int32

	tr := &mockDecisionTransport{
		fn: func(_ context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			if _, ok := req.Questions["triage_action"]; ok {
				return choiceResp("triage_action", "rework", 0.80, nil), nil
			}
			if _, ok := req.Questions["action"]; ok {
				if len(req.Input) > 0 && req.Input[0].Text != nil {
					reqMu.Lock()
					reflexInputs = append(reflexInputs, req.Input[0].Text.Text)
					reqMu.Unlock()
				}
				reflexCalls.Add(1)
				return choiceResp("action", "rewire", 0.86, map[string]decisions.Answer{
					"should_mutate": {Confidence: 0.86, Noul: &decisions.NoulAnswer{Value: true, Noul: 0.86}},
					"edit_urgency":  {Confidence: 0.86, Score: &decisions.ScoreAnswer{Score: 2, MostLikelyLevel: 2}},
				}), nil
			}
			return decisions.CreateDecisionResponse{Answers: map[string]decisions.Answer{}}, nil
		},
	}

	runner := newTestDecisionRunner(t, tr, func(c *decisions.Config) {
		c.ActiveHooksSet = true
		c.ActiveHooks = []string{decisions.HookCostRouter, decisions.HookDAGReflex}
	})
	defer func() { _ = runner.Close() }()

	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()
	h.mgr.SetJevRunner(runner)
	h.mgr.SetDecisionsRunner(runner)

	pol := DefaultDynamicModelPolicy()
	pol.Mode = TaperModeShadow
	pol.StartRoutingEnabled = false
	pol.GraphPropagationEnabled = true

	// Root swarm (lineage depth = 0) with a 3-hop dependency chain: t1 -> t2 -> t3.
	// True Kahn topological depth is 3, strictly distinct from lineage depth (0).
	f := h.initSwarm("conv-coord-kahn-root", "Kahn Root Swarm", "Verify KahnDepth and DDP prior", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoEscalate = boolPtr(false)
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = &pol
	})
	w := f.spawn("w1", RoleWorker, "")
	v := f.spawn("v1", RoleVerifier, "")

	f.tasks(
		CreateTaskRequest{Name: "t1", Purpose: "Stage 1 root", Witnesses: []string{v.Name}},
		CreateTaskRequest{
			Name:      "t2",
			Purpose:   "Stage 2 middle",
			DependsOn: []PendingTaskDep{{TaskName: "t1"}},
			Witnesses: []string{v.Name},
		},
		CreateTaskRequest{
			Name:      "t3",
			Purpose:   "Stage 3 leaf",
			DependsOn: []PendingTaskDep{{TaskName: "t2"}},
			Witnesses: []string{v.Name},
		},
	)

	// Blocking dissent on t1 drives autonomous kernel DDP: t2.GraphDifficultyPrior -> +1.
	f.claim("t1", w.Name)
	f.report(w.Name, "t1", "initial t1 attempt")
	f.review(v.Name, "t1", true, "t1 missing validation")
	wantEq(t, f.state().Tasks["t2"].GraphDifficultyPrior, 1, "blocking dissent on t1 sets t2 DDP prior=+1")

	// Settle t1 on gen 2 so t2 becomes claimable while retaining t2.GraphDifficultyPrior == +1.
	f.report(w.Name, "t1", "fixed t1 validation")
	f.review(v.Name, "t1", false, "t1 approved")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks after t1")
	noErr(t, h.mgr.flushJevAdvisories(ctx), "flushJevAdvisories after t1")

	// Clear captured inputs before exercising t2 across ReportWork, BlackboardPut, and WitnessReview.
	reqMu.Lock()
	reflexInputs = nil
	reqMu.Unlock()
	reflexCalls.Store(0)

	f.claim("t2", w.Name)
	_, err := h.mgr.PutBlackboardEntry(ctx, PutBlackboardRequest{
		SwarmID:      f.id,
		CallerConvID: w.ConversationID,
		Kind:         BlackboardKindHazard,
		Domain:       "dag",
		Title:        "Contract mismatch",
		Body:         "Downstream edge requires schema update",
	})
	noErr(t, err, "PutBlackboardEntry hazard")

	_, err = h.mgr.ReportWork(ReportWorkRequest{
		SwarmID:      f.id,
		CallerConvID: w.ConversationID,
		TaskName:     "t2",
		Content:      "t2 work output",
		Summary:      "t2 work summary",
	})
	noErr(t, err, "ReportWork t2")

	noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks after t2 report")
	noErr(t, h.mgr.flushJevAdvisories(ctx), "flushJevAdvisories after t2 report")

	// Clear JevRunner before WitnessReview so Path B TriggerDAGReflexAsync fires
	// (1714ca3 intentionally suppresses Path B dag_reflex when JevRunner != nil).
	h.mgr.SetJevRunner(nil)
	reflexCalls.Store(0)

	_, err = h.mgr.WitnessReview(WitnessReviewRequest{
		SwarmID:      f.id,
		CallerConvID: v.ConversationID,
		TaskName:     "t2",
		Dissent:      true,
		Assessment:   "t2 needs edge rework",
	})
	noErr(t, err, "WitnessReview t2 dissent")

	advisory := waitForAdvisory(t, f, "task=t2", 2*time.Second)
	wantContains(t, advisory.Text, "[decision:dag_reflex]", "dag_reflex advisory prefix")
	wantContains(t, advisory.Text, "trigger=witness_dissent", "witness_dissent trigger")
	wantContains(t, advisory.Text, "should_mutate=true", "should_mutate annotation")
	wantEq(t, int(reflexCalls.Load()), 1, "WitnessReview dag_reflex must fire once when JevRunner == nil")

	h.mgr.asyncWG.Wait()
	noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks after t2 review")
	noErr(t, h.mgr.flushJevAdvisories(ctx), "flushJevAdvisories after t2 review")

	reqMu.Lock()
	captured := append([]string(nil), reflexInputs...)
	reqMu.Unlock()

	var sawBlackboard, sawReport, sawWitness bool
	for _, txt := range captured {
		switch {
		case strings.Contains(txt, "trigger: blackboard_hazard"):
			sawBlackboard = true
			wantContains(t, txt, "depth=0 kahn_depth=3", "blackboard kahn_depth != lineage depth")
			wantContains(t, txt, "ddp_prior: +1", "blackboard ddp_prior")
		case strings.Contains(txt, "trigger: work_reported") && strings.Contains(txt, "node_id: t2"):
			sawReport = true
			wantContains(t, txt, "depth=0 kahn_depth=3", "work_reported kahn_depth != lineage depth")
			wantContains(t, txt, "ddp_prior: +1", "work_reported ddp_prior")
		case strings.Contains(txt, "trigger: witness_dissent") && strings.Contains(txt, "node_id: t2"):
			sawWitness = true
			wantContains(t, txt, "depth=0 kahn_depth=3", "witness_dissent kahn_depth != lineage depth")
			wantContains(t, txt, "ddp_prior: +1", "witness_dissent ddp_prior")
		}
	}
	wantTrue(t, sawBlackboard, "expected blackboard_hazard dag_reflex prompt, got %v", captured)
	wantTrue(t, sawReport, "expected work_reported dag_reflex prompt for t2, got %v", captured)
	wantTrue(t, sawWitness, "expected witness_dissent dag_reflex prompt for t2, got %v", captured)
}

func TestDAGReflex_ChildSwarmKahnDepthDistinctFromLineageDepth(t *testing.T) {
	var reqMu sync.Mutex
	var reflexInputs []string

	tr := &mockDecisionTransport{
		fn: func(_ context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			if _, ok := req.Questions["action"]; ok {
				if len(req.Input) > 0 && req.Input[0].Text != nil {
					reqMu.Lock()
					reflexInputs = append(reflexInputs, req.Input[0].Text.Text)
					reqMu.Unlock()
				}
				return choiceResp("action", "rewire", 0.84, map[string]decisions.Answer{
					"should_mutate": {Confidence: 0.84, Noul: &decisions.NoulAnswer{Value: true, Noul: 0.84}},
				}), nil
			}
			return decisions.CreateDecisionResponse{Answers: map[string]decisions.Answer{}}, nil
		},
	}

	runner := newTestDecisionRunner(t, tr, func(c *decisions.Config) {
		c.ActiveHooksSet = true
		c.ActiveHooks = []string{decisions.HookCostRouter, decisions.HookDAGReflex}
	})
	defer func() { _ = runner.Close() }()

	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()
	h.mgr.SetJevRunner(runner)
	h.mgr.SetDecisionsRunner(runner)

	parent := h.initSwarm("conv-coord-kahn-parent", "Parent Swarm", "Sprout child with 4-hop DAG")
	pw := parent.spawn("pw", RoleWorker, "")
	parent.task("pt", "Delegate child swarm")
	parent.claim("pt", pw.Name)

	// Child swarm has lineage depth = 1 and a 4-hop DAG: c1 -> c2 -> c3 -> c4 (kahn_depth = 4).
	child := parent.sprout(pw.Name, "pt", "Child 4-hop Swarm", func(r *InitSwarmRequest) {
		r.AutoSettle = false
	})
	cw := child.spawn("cw", RoleWorker, "")
	cv := child.spawn("cv", RoleVerifier, "")
	child.tasks(
		CreateTaskRequest{Name: "c1", Purpose: "Hop 1", ReadOnly: true, Witnesses: []string{cv.Name}},
		CreateTaskRequest{Name: "c2", Purpose: "Hop 2", ReadOnly: true, DependsOn: []PendingTaskDep{{TaskName: "c1"}}, Witnesses: []string{cv.Name}},
		CreateTaskRequest{Name: "c3", Purpose: "Hop 3", ReadOnly: true, DependsOn: []PendingTaskDep{{TaskName: "c2"}}, Witnesses: []string{cv.Name}},
		CreateTaskRequest{Name: "c4", Purpose: "Hop 4", ReadOnly: true, DependsOn: []PendingTaskDep{{TaskName: "c3"}}, Witnesses: []string{cv.Name}},
	)

	lsChild := child.live()
	lsChild.mu.Lock()
	lsChild.aggregate.SetTaskGraphDifficultyPrior("c1", -1, time.Now().UTC())
	lsChild.mu.Unlock()

	child.claim("c1", cw.Name)
	child.report(cw.Name, "c1", "hop 1 deliverable")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks after child report")
	noErr(t, h.mgr.flushJevAdvisories(ctx), "flushJevAdvisories after child report")

	// Clear JevRunner before WitnessReview so Path B TriggerDAGReflexAsync fires (1714ca3 !hasJev guard).
	h.mgr.SetJevRunner(nil)
	child.review(cv.Name, "c1", true, "hop 1 defect")

	_ = waitForAdvisory(t, child, "task=c1", 2*time.Second)

	h.mgr.asyncWG.Wait()

	reqMu.Lock()
	captured := append([]string(nil), reflexInputs...)
	reqMu.Unlock()

	var sawReport, sawWitness bool
	for _, txt := range captured {
		if strings.Contains(txt, "trigger: work_reported") && strings.Contains(txt, "node_id: c1") {
			sawReport = true
			wantContains(t, txt, "depth=1 kahn_depth=4", "child work_reported kahn_depth=4 vs depth=1")
			wantContains(t, txt, "ddp_prior: -1", "child work_reported ddp_prior=-1")
		}
		if strings.Contains(txt, "trigger: witness_dissent") && strings.Contains(txt, "node_id: c1") {
			sawWitness = true
			wantContains(t, txt, "depth=1 kahn_depth=4", "child witness_dissent kahn_depth=4 vs depth=1")
			wantContains(t, txt, "ddp_prior: -1", "child witness_dissent ddp_prior=-1")
		}
	}
	wantTrue(t, sawReport, "expected child work_reported dag_reflex prompt, got %v", captured)
	wantTrue(t, sawWitness, "expected child witness_dissent dag_reflex prompt, got %v", captured)
}

func TestDAGReflex_ShouldMutateGating_SuppressesFalseAllowsTrueAndOmitted(t *testing.T) {
	h := newTestHarness(t, withTiming(15*time.Millisecond, 10*time.Millisecond))
	f := h.initSwarm("conv-coord-should-mutate", "Mutate Gate Swarm", "Test should_mutate gating")
	w := f.spawn("w1", RoleWorker, "")
	v := f.spawn("v1", RoleVerifier, "")
	f.task("t_gate", "Verify should_mutate gate")

	type respMode int
	const (
		modeMutateFalse respMode = iota
		modeMutateTrue
		modeMutateOmitted
	)

	var mode atomic.Int32
	done := make(chan string, 16)
	var reflexCalls atomic.Int32

	r := newTestDecisionRunner(t, &mockDecisionTransport{
		fn: func(_ context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			if _, ok := req.Questions["triage_action"]; ok {
				return choiceResp("triage_action", "rework", 0.80, nil), nil
			}
			if _, ok := req.Questions["action"]; !ok {
				return decisions.CreateDecisionResponse{Answers: map[string]decisions.Answer{}}, nil
			}
			reflexCalls.Add(1)
			defer func() { done <- "called" }()
			switch respMode(mode.Load()) {
			case modeMutateFalse:
				return choiceResp("action", "rewire", 0.91, map[string]decisions.Answer{
					"should_mutate": {Confidence: 0.91, Noul: &decisions.NoulAnswer{Value: false, Noul: 0.12}},
					"edit_urgency":  {Confidence: 0.91, Score: &decisions.ScoreAnswer{Score: 1, MostLikelyLevel: 1}},
				}), nil
			case modeMutateTrue:
				return choiceResp("action", "rewire", 0.89, map[string]decisions.Answer{
					"should_mutate": {Confidence: 0.89, Noul: &decisions.NoulAnswer{Value: true, Noul: 0.89}},
					"edit_urgency":  {Confidence: 0.89, Score: &decisions.ScoreAnswer{Score: 2, MostLikelyLevel: 2}},
				}), nil
			default:
				return choiceResp("action", "split_task", 0.88, nil), nil
			}
		},
	}, func(c *decisions.Config) {
		c.ActiveHooksSet = true
		c.ActiveHooks = []string{decisions.HookDAGReflex}
		c.DAGReflexMinConf = 0.70
	})
	f.mgr.SetDecisionsRunner(r)

	// 1. should_mutate=false suppresses posting even when action="rewire" and conf=0.91 >= minConf.
	mode.Store(int32(modeMutateFalse))
	wantTrue(t, f.mgr.TriggerDAGReflexAsync(f.id, decisions.DAGReflexInput{
		NodeID:       "t_false",
		TriggerEvent: "work_reported",
		KahnDepth:    3,
	}), "expected launch for should_mutate=false")
	<-done
	h.mgr.asyncWG.Wait()
	wantEq(t, countAdvisories(t, f), 0, "expected advisory suppressed when should_mutate=false")

	// 2. Concurrent should_mutate=false bursts stay race-free and suppressed.
	var wg sync.WaitGroup
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if f.mgr.TriggerDAGReflexAsync(f.id, decisions.DAGReflexInput{
				NodeID:       "t_false_race",
				TriggerEvent: "work_reported",
			}) {
				<-done
			}
		}()
	}
	wg.Wait()
	h.mgr.asyncWG.Wait()
	wantEq(t, countAdvisories(t, f), 0, "expected 0 advisories after concurrent should_mutate=false bursts")

	// 3. should_mutate=true emits [decision:dag_reflex] advisory.
	mode.Store(int32(modeMutateTrue))
	wantTrue(t, f.mgr.TriggerDAGReflexAsync(f.id, decisions.DAGReflexInput{
		NodeID:       "t_true",
		TriggerEvent: "witness_dissent",
	}), "expected launch for should_mutate=true")
	<-done
	eTrue := waitForAdvisory(t, f, "task=t_true", 2*time.Second)
	wantContains(t, eTrue.Text, "should_mutate=true", "should_mutate=true in advisory text")
	wantEq(t, eTrue.Meta["should_mutate"], "true", "should_mutate meta")

	// 4. Omitted should_mutate preserves existing advisory posting.
	mode.Store(int32(modeMutateOmitted))
	wantTrue(t, f.mgr.TriggerDAGReflexAsync(f.id, decisions.DAGReflexInput{
		NodeID:       "t_omitted",
		TriggerEvent: "finding",
	}), "expected launch for omitted should_mutate")
	<-done
	eOmitted := waitForAdvisory(t, f, "task=t_omitted", 2*time.Second)
	wantContains(t, eOmitted.Text, "action=split_task", "omitted should_mutate emits action")
	wantEq(t, eOmitted.Meta["should_mutate"], "", "omitted should_mutate leaves meta empty")

	// 5. WitnessReview with JevRunner == nil fires Path B TriggerDAGReflexAsync once,
	//    and should_mutate=false suppresses the board advisory cleanly.
	f.mgr.SetJevRunner(nil)
	f.claim("t_gate", w.Name)
	f.report(w.Name, "t_gate", "work output")
	for len(done) > 0 {
		<-done
	}
	reflexCalls.Store(0)
	beforeCount := countAdvisories(t, f)

	mode.Store(int32(modeMutateFalse))
	_, err := h.mgr.WitnessReview(WitnessReviewRequest{
		SwarmID:      f.id,
		CallerConvID: v.ConversationID,
		TaskName:     "t_gate",
		Dissent:      true,
		Assessment:   "minor fix needed",
	})
	noErr(t, err, "WitnessReview dissent")
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for WitnessReview dag_reflex call when JevRunner == nil")
	}
	h.mgr.asyncWG.Wait()
	wantEq(t, int(reflexCalls.Load()), 1, "expected WitnessReview dag_reflex to fire once when JevRunner == nil")
	wantEq(t, countAdvisories(t, f), beforeCount, "expected should_mutate=false to suppress WitnessReview dag_reflex advisory")
}
