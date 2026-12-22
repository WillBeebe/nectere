package swarm

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nexum/v3/nex"
)

type jevMockTransport struct {
	fn func(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error)
}

func (m *jevMockTransport) Name() string { return "jev-mock" }
func (m *jevMockTransport) CreateDecision(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
	return m.fn(ctx, req)
}

func newTestJevRunner(t *testing.T, tr decisions.Transport) *decisions.ShadowRunner {
	t.Helper()
	cfg := decisions.DefaultConfig(t.TempDir())
	cfg.Mode = decisions.ModeShadow
	cfg.DBPath = filepath.Join(t.TempDir(), decisions.ShadowDBFileName)
	cfg.Transport = tr
	cfg.MaxQPS = -1
	cfg.MaxConcurrency = 2
	cfg.QueueCap = 512
	cfg.ABSampleRate = 0.20
	cfg.CallTimeout = 2 * time.Second
	r, err := decisions.NewShadowRunner(cfg)
	if err != nil {
		t.Fatalf("NewShadowRunner: %v", err)
	}
	return r
}

func defaultJevAnswerTransport(mu *sync.Mutex, seenReqs *[]decisions.CreateDecisionRequest) decisions.Transport {
	return &jevMockTransport{
		fn: func(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			if mu != nil && seenReqs != nil {
				mu.Lock()
				*seenReqs = append(*seenReqs, req)
				mu.Unlock()
			}
			answers := make(map[string]decisions.Answer, len(req.Questions))
			for qid, q := range req.Questions {
				switch q.Type() {
				case decisions.QuestionTypeNoul:
					answers[qid] = decisions.Answer{
						Confidence:    0.88,
						Applicability: 1.0,
						Noul: &decisions.NoulAnswer{
							Value:            true,
							Noul:             0.88,
							TrueProbability:  0.88,
							FalseProbability: 0.12,
						},
					}
				case decisions.QuestionTypeChoice:
					choice := ""
					if len(q.Choice.OrderedIDs) > 0 {
						choice = q.Choice.OrderedIDs[0]
					} else {
						for k := range q.Choice.Criteria {
							choice = k
							break
						}
					}
					answers[qid] = decisions.Answer{
						Confidence:    0.85,
						Applicability: 1.0,
						Choice: &decisions.ChoiceAnswer{
							Choice:        choice,
							Probabilities: map[string]float64{choice: 0.85},
						},
					}
				case decisions.QuestionTypeScore:
					answers[qid] = decisions.Answer{
						Confidence:    0.80,
						Applicability: 1.0,
						Score: &decisions.ScoreAnswer{
							Score:           1.0,
							MostLikelyLevel: 1,
						},
					}
				}
			}
			return decisions.CreateDecisionResponse{
				Answers: answers,
				Usage:   &decisions.Usage{TotalInputTokens: 64},
			}, nil
		},
	}
}

func TestJev_SetJevRunnerLifecycleAndZeroAllocWhenNil(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()

	wantTrue(t, h.mgr.JevRunner() == nil, "expected JevRunner() nil by default")
	wantTrue(t, h.mgr.jevState.Load() == nil, "expected jevState nil with no goroutines when disabled")

	f := h.initSwarm("conv-coord-jev-nil", "Nil Runner Zero Alloc", "Verify zero allocations when disabled")
	w := f.spawn("w1", RoleWorker, "")
	v := f.spawn("v1", RoleVerifier, "")
	f.task("t1", "Work unit")
	f.claim("t1", w.Name)
	f.complete("t1", w.Name, v.Name, "clean output")
	f.finish(SwarmStatusCompleted, true)
	wantTrue(t, h.mgr.jevState.Load() == nil, "expected jevState still nil after full lifecycle")

	r := newTestJevRunner(t, defaultJevAnswerTransport(nil, nil))
	defer func() { _ = r.Close() }()

	h.mgr.SetJevRunner(r)
	wantTrue(t, h.mgr.JevRunner() == r, "expected SetJevRunner to attach runner")
	wantTrue(t, h.mgr.jevState.Load() != nil, "expected non-nil jevState after SetJevRunner")

	// Clear runner dynamically -> stops jevState cleanly without stopping injected runner.
	h.mgr.SetJevRunner(nil)
	wantTrue(t, h.mgr.JevRunner() == nil, "expected SetJevRunner(nil) to clear runner")
	wantTrue(t, h.mgr.jevState.Load() == nil, "expected jevState nil after SetJevRunner(nil)")

	// Re-attach then verify Manager.Close() tears down jevState while caller runner remains usable.
	h.mgr.SetJevRunner(r)
	h.mgr.Close()
	wantTrue(t, h.mgr.JevRunner() == nil, "expected Close() to clear JevRunner")
	wantTrue(t, h.mgr.jevState.Load() == nil, "expected Close() to clear jevState")
}

func TestJev_AutoPausePolicyToolNameTypoFixed(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()

	f := h.initSwarm(
		"conv-coord-jev-ap", "AutoPause Tool Fix", "Verify nex_task_mutate instead of nex_dag_surgery",
		func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(true)
			r.AutoPausePolicy = &AutoPausePolicy{MaxFailedTasks: 1}
		},
	)
	f.spawn("v1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
	w := f.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) { r.StartParked = true })
	f.task("t_fail", "Fail task")
	f.task("t_wait", "Blocked task")
	f.claim("t_fail", w.Name)

	ls := f.live()
	ls.mu.Lock()
	mutateTaskForTest(ls, "t_fail", func(task *TaskRecord) {
		task.Status = TaskStatusRejected
	})
	wakes := f.mgr.autoDispatchUnlockedLocked(ls, false)
	ls.mu.Unlock()

	wantTrue(t, len(wakes) == 1 && wakes[0].memberName == RoleCoordinator, "expected coordinator wake on auto-pause")
	wantTrue(t, strings.Contains(wakes[0].actionPrompt, "nex_task_mutate("), "wake actionPrompt must use nex_task_mutate, got %q", wakes[0].actionPrompt)
	wantTrue(t, !strings.Contains(wakes[0].actionPrompt, "nex_dag_surgery"), "wake actionPrompt must NOT contain nex_dag_surgery, got %q", wakes[0].actionPrompt)

	boardRes, err := f.mgr.ReadBoardWithOptions(ReadBoardOptions{
		SwarmID: f.id, CallerConvID: f.coordConv, Channel: DefaultChannelHazards, Limit: 20,
	})
	noErr(t, err, "ReadBoardWithOptions #hazards")
	var found bool
	for _, e := range boardRes.Entries {
		if e.Action == "auto_paused" {
			found = true
			wantTrue(t, strings.Contains(e.Text, "nex_task_mutate("), "board post must use nex_task_mutate, got %q", e.Text)
			wantTrue(t, !strings.Contains(e.Text, "nex_dag_surgery"), "board post must NOT contain nex_dag_surgery, got %q", e.Text)
		}
	}
	wantTrue(t, found, "expected auto_paused board entry")
}

func TestJev_SwarmSurfacesAndCorrelation(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_COST_ROUTER", "0") // Exercise the transport backend.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var trMu sync.Mutex
	var seenReqs []decisions.CreateDecisionRequest
	runner := newTestJevRunner(t, defaultJevAnswerTransport(&trMu, &seenReqs))
	defer func() { _ = runner.Close() }()

	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()
	h.mgr.SetJevRunner(runner)

	// 1. Main AutoSettle + Annealing + Rework + Model Escalation swarm.
	f := h.initSwarm("conv-coord-jev-all", "All Kept Jev Surfaces", "Exercise kept swarm hooks & outcome correlation", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoEscalate = boolPtr(true)
		r.AnnealingMode = "balanced"
		r.AutoDepthDecay = boolPtr(true)
		r.PermissionPolicy = schema.PermissionPolicyBoundedResearch
		r.Recursion = &RecursionPolicy{MaxDepth: 3, MaxChildrenPerNode: 4, MaxActiveSwarms: 8, MaxTreeMembers: 24, MaxConcurrentActive: 6, MaxCostTierRank: 3}
	})

	wLite := f.spawn("w_lite", RoleWorker, "flash-lite", func(r *SpawnMemberRequest) {
		r.PermissionPolicy = schema.PermissionPolicyBoundedResearch
	})
	wStrict := f.spawn("w_strict", RoleWorker, "flash-next", func(r *SpawnMemberRequest) {
		r.PermissionPolicy = schema.PermissionPolicyStrict
	})
	v1 := f.spawn("v1", RoleVerifier, "flash-next")
	v2 := f.spawn("v2", RoleVerifier, "pro")

	// plan_lint + cost_router (SuggestAutoTaskCostTier trivial for scan_files, explicit critical clamped to complex by MaxCostTierRank=3).
	f.tasks(
		CreateTaskRequest{
			Name:     "scan_files",
			Purpose:  "Read-only repo symbol index lookup",
			ReadOnly: true,
		},
		CreateTaskRequest{
			Name:      "t_rework",
			Purpose:   "Implement feature module",
			CostTier:  CostTierCritical, // clamped to MaxCostTierRank=3 ("complex")
			Witnesses: []string{v1.Name},
		},
		CreateTaskRequest{
			Name:      "t_reject",
			Purpose:   "Failing task rejected",
			Witnesses: []string{v1.Name},
		},
		CreateTaskRequest{
			Name:      "t_incomplete",
			Purpose:   "Incomplete task",
			Witnesses: []string{v1.Name},
		},
		CreateTaskRequest{
			Name:      "t_skip",
			Purpose:   "Skippable task",
			Witnesses: []string{v1.Name},
		},
		CreateTaskRequest{
			Name:          "t_bypassed",
			Purpose:       "Downstream blocked when t_skip fails/cancels",
			DependsOn:     []PendingTaskDep{{TaskName: "t_skip"}},
			RequiredAgent: "",
		},
		CreateTaskRequest{
			Name:      "t_cancel",
			Purpose:   "Cancellable task",
			Witnesses: []string{v1.Name},
		},
		CreateTaskRequest{
			Name:      "t_split",
			Purpose:   "Mid-flight splittable task",
			Witnesses: []string{v1.Name},
		},
		CreateTaskRequest{
			Name:      "t_rewire_target",
			Purpose:   "Downstream task for RewireTask test",
			DependsOn: []PendingTaskDep{{TaskName: "scan_files"}},
			Witnesses: []string{v1.Name},
		},
	)

	// 2. BlackboardPut: hazard, contract -> dag_reflex (interface_reservation & wake_router pruned).
	_, err := h.mgr.PutBlackboardEntry(ctx, PutBlackboardRequest{
		SwarmID: f.id, CallerConvID: wLite.ConversationID,
		Kind: BlackboardKindHazard, Domain: "auth", Title: "Token race hazard", Body: "Concurrent refresh hazard",
	})
	noErr(t, err, "PutBlackboard hazard")
	_, err = h.mgr.PutBlackboardEntry(ctx, PutBlackboardRequest{
		SwarmID: f.id, CallerConvID: wStrict.ConversationID,
		Kind: BlackboardKindInterfaceReservation, Domain: "auth", Files: []string{"auth.go"}, Title: "Lock auth.go interface", Body: "Reserving AuthToken struct",
	})
	noErr(t, err, "PutBlackboard interface_reservation")
	_, err = h.mgr.PutBlackboardEntry(ctx, PutBlackboardRequest{
		SwarmID: f.id, CallerConvID: wLite.ConversationID,
		Kind: BlackboardKindContract, Domain: "auth", Title: "Resolved token race", Body: "Added mutex guard contract",
	})
	noErr(t, err, "PutBlackboard contract")

	// 3. ReportWork attempted -> dag_reflex, then blocking dissent -> dissent_triage + AutoRework/escalate -> gen2 complete + AutoSettle accept!
	f.claim("t_rework", wLite.Name)
	f.report(wLite.Name, "t_rework", "Partial attempt hitting issue", func(r *ReportWorkRequest) {
		r.Outcome = nex.WorkAttempted
		r.Summary = "First attempt encountered flaky lock"
	})
	// Blocking dissent before AutoRework & model escalation.
	f.review(v1.Name, "t_rework", true, "Missing mutex protection; fix concurrency race")
	// Worker (auto-reclaimed gen 2) now finishes cleanly with SpeculativeGroup + StreamingCheckpoints!
	_, err = h.mgr.ReportWork(ReportWorkRequest{
		SwarmID: f.id, CallerConvID: wLite.ConversationID, TaskName: "t_rework",
		Content: "Fixed mutex race cleanly", Summary: "Resolved in gen 2",
		ProtocolVersion: ProtocolVersionV3, SpeculativeGroup: "sg-rework", SpeculativeAttemptID: "att-1", SpeculativeWinner: true,
		StreamingSealSigned: true,
		StreamingCheckpoints: []ReportStreamingChunkInput{
			{Content: "step 1", Summary: "patch"},
			{Content: "step 2", Summary: "verify"},
		},
	})
	noErr(t, err, "ReportWork gen 2 t_rework")
	// AutoSettle accept settles t_rework & correlates dag_reflex + dissent_triage + branch_prune + cost_router.
	for _, wn := range f.state().Tasks["t_rework"].RequiredWitnesses {
		f.review(wn, "t_rework", false, "All tests and race checks pass now")
	}

	// 4. Mid-flight task addition + SplitTask + RewireTask (mid-flight mutation).
	f.tasks(CreateTaskRequest{
		Name: "t_midflight_added", Purpose: "Mid-flight check", ReadOnly: true, Witnesses: []string{v2.Name},
	})
	_, err = h.mgr.SplitTask(SplitTaskRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_split", Reason: "Decompose cleanly",
		Subtasks: []CreateTaskRequest{
			{Name: "t_split_a", Purpose: "Part A", ReadOnly: true, Witnesses: []string{v1.Name}},
			{Name: "t_split_b", Purpose: "Part B", ReadOnly: true, Witnesses: []string{v1.Name}},
		},
	})
	noErr(t, err, "SplitTask t_split")
	_, err = h.mgr.RewireTask(RewireTaskRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_rewire_target",
		DependsOn: []PendingTaskDep{{TaskName: "t_split_a"}}, Reason: "Rewire onto split subtask",
	})
	noErr(t, err, "RewireTask t_rewire_target")

	// 5. Exercise remaining finalize outcomes: accept, AutoSettle degraded accept, incomplete, skip (+ bypass downstream), cancel.
	f.claim("scan_files", wStrict.Name)
	f.report(wStrict.Name, "scan_files", "symbol list")
	for _, wn := range f.state().Tasks["scan_files"].RequiredWitnesses {
		f.review(wn, "scan_files", false, "verified")
	}

	f.claim("t_reject", wStrict.Name)
	f.report(wStrict.Name, "t_reject", "degraded safe output", func(r *ReportWorkRequest) { r.Outcome = nex.WorkFailedSafely })
	for _, wn := range f.state().Tasks["t_reject"].RequiredWitnesses {
		f.review(wn, "t_reject", false, "degraded output acceptable under AutoSettle")
	}

	f.claim("t_incomplete", wStrict.Name)
	f.resolve("t_incomplete", "incomplete", "timed out")

	_, err = h.mgr.SkipTask(SkipTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_skip", Reason: "not needed", Cascade: true})
	noErr(t, err, "SkipTask t_skip")

	_, err = h.mgr.CancelTask(CancelTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_cancel", Reason: "aborted by coordinator"})
	noErr(t, err, "CancelTask t_cancel")

	// Also test a manual-settle swarm with dissent_triage + explicit ResolveTask("reject") + manual rework->accept.
	fMan := h.initSwarm("conv-coord-jev-man", "Manual Dissent Triage", "Test rework and reject", func(r *InitSwarmRequest) {
		r.AutoSettle = false
	})
	wm := fMan.spawn("wm", RoleWorker, "")
	vm := fMan.spawn("vm", RoleVerifier, "")
	fMan.task("tm_rework", "Manual rework", func(r *CreateTaskRequest) { r.Witnesses = []string{vm.Name} })
	fMan.task("tm_reject", "Hard reject", func(r *CreateTaskRequest) { r.Witnesses = []string{vm.Name} })
	fMan.claim("tm_rework", wm.Name)
	fMan.report(wm.Name, "tm_rework", "initial implementation")
	fMan.review(vm.Name, "tm_rework", true, "needs edge case guard")
	fMan.resolve("tm_rework", "reject", "rework requested", func(r *ResolveTaskRequest) { r.AutoReclaim = true })
	fMan.report(wm.Name, "tm_rework", "added edge case guard")
	fMan.review(vm.Name, "tm_rework", false, "verified fixed")
	fMan.resolve("tm_rework", "accept", "accepted after manual rework")

	fMan.claim("tm_reject", wm.Name)
	fMan.report(wm.Name, "tm_reject", "spec_defect encountered", func(r *ReportWorkRequest) { r.Outcome = nex.WorkSpecDefect })
	fMan.review(vm.Name, "tm_reject", true, "confirmed impossible constraint")
	fMan.resolve("tm_reject", "reject", "rejected due to confirmed defect")

	// 6. Child swarm mid-flight reports + FinishSwarm(completed) + PruneChildSwarm -> branch_prune + plan_lint!
	fChildParent := h.initSwarm("conv-coord-jev-childp", "Child Parent Branching", "Parent swarm for child branch_prune", func(r *InitSwarmRequest) {
		r.AutoDepthDecay = boolPtr(false)
	})
	wp1 := fChildParent.spawn("wp1", RoleWorker, "")
	wp2 := fChildParent.spawn("wp2", RoleWorker, "")
	fChildParent.task("tp_1", "Parent branch 1")
	fChildParent.task("tp_2", "Parent branch 2")
	fChildParent.claim("tp_1", wp1.Name)
	fChildParent.claim("tp_2", wp2.Name)
	cWin := fChildParent.sprout(wp1.Name, "tp_1", "Child Winner Branch")
	cLose := fChildParent.sprout(wp2.Name, "tp_2", "Child Loser Branch")
	cw1 := cWin.spawn("cw1", RoleWorker, "flash-lite")
	cv1 := cWin.spawn("cv1", RoleVerifier, "pro")
	cWin.task("ct_1", "Child winner subtask", func(r *CreateTaskRequest) {
		r.Witnesses = []string{cv1.Name}
		r.ReadOnly = true
	})
	cWin.claim("ct_1", cw1.Name)
	cWin.report(cw1.Name, "ct_1", "mid-flight child winner deliverable")
	cWin.review(cv1.Name, "ct_1", false, "verified child")
	cWin.resolve("ct_1", "accept", "accepted child")
	cWin.finish(SwarmStatusCompleted, true)

	cw2 := cLose.spawn("cw2", RoleWorker, "flash-lite")
	cv2 := cLose.spawn("cv2", RoleVerifier, "pro")
	cLose.task("ct_2", "Child loser subtask", func(r *CreateTaskRequest) {
		r.Witnesses = []string{cv2.Name}
		r.ReadOnly = true
	})
	cLose.claim("ct_2", cw2.Name)
	cLose.report(cw2.Name, "ct_2", "mid-flight competing attempt", func(r *ReportWorkRequest) { r.Outcome = nex.WorkAttempted })
	_, err = h.mgr.PruneChildSwarmWithDisposition(ctx, fChildParent.coordConv, cLose.id, "superseded by winning branch", "prune_lost", false)
	noErr(t, err, "PruneChildSwarmWithDisposition")

	// 7. Prompt supervisor ask_question & permission handling still work live while emitting zero pruned shadow hooks.
	wd := newSwarmPromptSupervisor(h.mgr, h.ls, h.mgr.executionHost(), 25*time.Millisecond)
	defer wd.Stop()

	// Seed wildcard supervisor reply for ask_question!
	h.ls.enqueueReplies("*", `{"answers":[{"question_index":0,"selected_option_ids":["opt safe"]}]}`)
	h.ls.setStatus(wLite.ConversationID, "CASCADE_RUN_STATUS_RUNNING")
	h.ls.setStatus(wStrict.ConversationID, "CASCADE_RUN_STATUS_RUNNING")
	h.ls.setWaitingSteps(wLite.ConversationID,
		lsclient.WaitingStep{
			ConversationID: wLite.ConversationID,
			TrajectoryID:   "traj-br-1",
			StepIndex:      10,
			Kind:           "permission",
			PermissionSpec: map[string]any{"command": "go test ./internal/swarm"},
		},
		lsclient.WaitingStep{
			ConversationID: wLite.ConversationID,
			TrajectoryID:   "traj-br-1",
			StepIndex:      11,
			Kind:           "ask_question",
			Questions: []lsclient.AskQuestionEntry{{
				Question: "Which strategy should we use?",
				Options: []lsclient.AskQuestionOption{
					{ID: "opt fast", Text: "Fast bounded path"},
					{ID: "opt safe", Text: "Safe fallback path"},
				},
			}},
		},
	)
	h.ls.setWaitingSteps(wStrict.ConversationID,
		lsclient.WaitingStep{
			ConversationID: wStrict.ConversationID,
			TrajectoryID:   "traj-st-1",
			StepIndex:      20,
			Kind:           "permission",
			PermissionSpec: map[string]any{"command": "git status"}, // strict read-only auto-allow (must emit ONCE)
		},
		lsclient.WaitingStep{
			ConversationID: wStrict.ConversationID,
			TrajectoryID:   "traj-st-1",
			StepIndex:      21,
			Kind:           "permission",
			PermissionSpec: map[string]any{"command": "rm -rf /tmp/danger"}, // strict -> pending manual
		},
	)
	wd.tick()
	wd.Wait()

	// Resolve strict manual permission via ResolvePendingAttention (no pruned perm_triage emitted).
	pendingStepKey := fmt.Sprintf("%s:%d", wStrict.ConversationID, 21)
	noErr(t, h.mgr.ResolvePendingAttention(ctx, f.id, pendingStepKey, true, "approved by user"), "ResolvePendingAttention manual perm")

	// Flush Jev hook worker & ShadowRunner SQLite writer!
	noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks")
	noErr(t, runner.Flush(ctx), "runner.Flush")

	evals, err := runner.Store().ListJoinedEvaluations(ctx, decisions.ScorecardFilter{})
	noErr(t, err, "ListJoinedEvaluations")

	obsByHook := make(map[string]int)
	outcomesByHook := make(map[string]int)
	var foundBypass, foundChildPrune, foundEscalationCost bool
	for _, ev := range evals {
		obsByHook[ev.Observation.Hook]++
		if ev.Outcome != nil {
			outcomesByHook[ev.Observation.Hook]++
			switch ev.Observation.Hook {
			case decisions.HookCostRouter:
				if strings.Contains(ev.Outcome.Notes, "outcome=bypass") && ev.Outcome.OutcomeSuccess != nil && !*ev.Outcome.OutcomeSuccess {
					foundBypass = true
				}
				if strings.Contains(ev.Outcome.Notes, "model_escalated") || (ev.Observation.TaskName == "t_rework" && ev.Outcome.ActualLabel != "") {
					foundEscalationCost = true
				}
			case decisions.HookBranchPrune:
				if ev.Outcome.ActualLabel == "prune_lost" && ev.Observation.SwarmID == cLose.id {
					foundChildPrune = true
				}
			}
		}
	}

	requiredHooks := []string{
		decisions.HookPlanLint,
		decisions.HookCostRouter,
		decisions.HookDAGReflex,
		decisions.HookDissentTriage,
		decisions.HookBranchPrune,
	}
	for _, hk := range requiredHooks {
		if obsByHook[hk] == 0 {
			t.Fatalf("expected >0 observations for hook %s, got map=%v", hk, obsByHook)
		}
		if outcomesByHook[hk] == 0 {
			t.Fatalf("expected >0 correlated outcomes for hook %s, got map=%v", hk, outcomesByHook)
		}
	}
	for _, pruned := range []string{"wake_router", "ask_question", "goal_gate", "perm_triage"} {
		if obsByHook[pruned] != 0 || outcomesByHook[pruned] != 0 {
			t.Fatalf("pruned hook %s must emit 0 observations/outcomes, got obs=%d outcomes=%d", pruned, obsByHook[pruned], outcomesByHook[pruned])
		}
	}
	wantTrue(t, foundBypass, "expected cost_router delayed correlation for bypassed task t_bypassed")
	wantTrue(t, foundChildPrune, "expected child swarm branch_prune correlated with prune_lost for %s", cLose.id)
	wantTrue(t, foundEscalationCost, "expected cost_router escalation/rework correlation for t_rework")

	// Sanity check SuggestAutoTaskCostTier trivial & MaxCostTierRank clamp recorded cleanly.
	var foundTrivialScan, foundClampedCritical bool
	for _, ev := range evals {
		if ev.Observation.Hook != decisions.HookCostRouter || ev.Outcome == nil {
			continue
		}
		if ev.Observation.TaskName == "scan_files" && ev.Outcome.BaselineLabel == CostTierTrivial {
			foundTrivialScan = true
		}
		if ev.Observation.TaskName == "t_rework" && ev.Outcome.BaselineLabel == CostTierComplex {
			foundClampedCritical = true
		}
	}
	wantTrue(t, foundTrivialScan, "expected SuggestAutoTaskCostTier to assign trivial baseline to scan_files")
	wantTrue(t, foundClampedCritical, "expected MaxCostTierRank=3 annealing clamp to cap t_rework baseline from critical -> complex")
}

func TestJev_StrictShadowInvariantHangingAndFailingTransport(t *testing.T) {
	t.Run("HangingTransportNeverBlocksSwarmOrClose", func(t *testing.T) {
		var calls atomic.Int64
		hangTr := &jevMockTransport{
			fn: func(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
				calls.Add(1)
				<-ctx.Done()
				return decisions.CreateDecisionResponse{}, ctx.Err()
			},
		}
		runner := newTestJevRunner(t, hangTr)
		defer func() { _ = runner.Close() }()

		h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
		h.mgr.SetJevRunner(runner)

		start := time.Now()
		f := h.initSwarm("conv-coord-jev-hang", "Hanging Jev Transport", "Swarm must not block when transport hangs")
		w := f.spawn("w1", RoleWorker, "")
		v := f.spawn("v1", RoleVerifier, "")
		f.task("t1", "Execute normal work")
		f.claim("t1", w.Name)
		f.complete("t1", w.Name, v.Name, "deliverable")
		_, _ = h.mgr.PutBlackboardEntry(context.Background(), PutBlackboardRequest{
			SwarmID: f.id, CallerConvID: w.ConversationID,
			Kind: BlackboardKindHazard, Domain: "io", Title: "Slow peer", Body: "Testing fail-open",
		})
		f.finish(SwarmStatusCompleted, true)

		flushCtx, flushCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer flushCancel()
		noErr(t, h.mgr.flushJevHooks(flushCtx), "flushJevHooks must not block on hanging transport")
		h.mgr.Close()
		elapsed := time.Since(start)
		if elapsed > 5*time.Second {
			t.Fatalf("swarm lifecycle + Close took too long (%v) with hanging transport", elapsed)
		}
		if calls.Load() == 0 {
			t.Fatalf("expected hanging transport to receive async calls")
		}
		st := f.mgr // ensure no panics; snapshot was already verified completed in f.finish
		_ = st
	})

	t.Run("FailingTransportZeroStateMutation", func(t *testing.T) {
		errTr := &jevMockTransport{
			fn: func(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
				return decisions.CreateDecisionResponse{}, errors.New("simulated transport outage")
			},
		}
		runner := newTestJevRunner(t, errTr)
		defer func() { _ = runner.Close() }()

		h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
		defer h.mgr.Close()
		h.mgr.SetJevRunner(runner)

		f := h.initSwarm("conv-coord-jev-err", "Failing Jev Transport", "Swarm succeeds unaffected by Jev errors")
		w := f.spawn("w1", RoleWorker, "")
		v := f.spawn("v1", RoleVerifier, "")
		f.task("t1", "Execute normal work")
		f.claim("t1", w.Name)
		f.complete("t1", w.Name, v.Name, "deliverable")
		snap := f.finish(SwarmStatusCompleted, true)
		wantEq(t, snap.Status, SwarmStatusCompleted, "swarm status unaffected")
		wantEq(t, snap.Tasks["t1"].Status, TaskStatusAccepted, "task status unaffected")

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks")
		noErr(t, runner.Flush(ctx), "runner.Flush")
		st := runner.Stats()
		if st.Errors == 0 {
			t.Fatalf("expected recorded errors in ShadowRunner stats, got %+v", st)
		}
	})
}

func TestJevRouteCostTiers_ActiveFallbackSlowSkipAndTaperCoexistence(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_COST_ROUTER", "0") // Exercise the transport backend.
	t.Setenv(EnvTaperMode, "")
	t.Setenv(EnvTaperStartRoutingEnabled, "")
	// 1. Active cost_router routes untagged tasks via fast transport on CreateTasksBatch
	//    and preserves explicit tiers without mutating the caller's slice.
	var calls atomic.Int32
	tr := &jevMockTransport{
		fn: func(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			if _, ok := req.Questions["cost_tier"]; ok {
				calls.Add(1)
			}
			txt := req.Input[0].Text.Text
			choice := CostTierComplex
			if strings.Contains(txt, "t_crit") {
				choice = CostTierCritical
			}
			return decisions.CreateDecisionResponse{
				Answers: map[string]decisions.Answer{
					"cost_tier": {
						Confidence:    0.91,
						Applicability: 1.0,
						Choice:        &decisions.ChoiceAnswer{Choice: choice, Probabilities: map[string]float64{choice: 0.91}},
					},
				},
			}, nil
		},
	}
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
	runner, err := decisions.NewShadowRunner(cfg)
	noErr(t, err, "NewShadowRunner")
	defer func() { _ = runner.Close() }()
	// Keep async Jev hook telemetry on a separate runner so background SubmitPrompt
	// calls from jevOnCreateTasksBatch cannot race with synchronous calls counting.
	jevRunner := newTestDecisionRunner(t, defaultJevAnswerTransport(nil, nil), func(c *decisions.Config) {
		c.ActiveHooksSet = true
		c.ActiveHooks = []string{decisions.HookCostRouter, decisions.HookDAGReflex}
	})
	defer func() { _ = jevRunner.Close() }()

	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()
	h.mgr.SetDecisionsRunner(runner)
	h.mgr.SetJevRunner(jevRunner)
	taperOff := DefaultDynamicModelPolicy()
	taperOff.Mode = TaperModeOff
	taperOff.StartRoutingEnabled = false
	h.mgr.SetDynamicModelPolicy(&taperOff)
	f := h.initSwarm("conv-coord-cr", "Active Cost Router", "Test active cost_router routing")
	wantTrue(t, h.mgr.CanJevRouteCostTier(f.id), "CanJevRouteCostTier true when taper off")

	reqs := []CreateTaskRequest{
		{Name: "t_auto", Purpose: "Refactor distributed scheduler lock ordering"},
		{Name: "t_explicit", Purpose: "Small doc typo", CostTier: CostTierCritical},
		{Name: "t_crit", Purpose: "Redesign consensus proof invariants"},
	}
	created, err := h.mgr.CreateTasksBatch(f.id, f.coordConv, reqs)
	noErr(t, err, "CreateTasksBatch active cost_router")
	wantEq(t, created[0].CostTier, CostTierComplex, "untagged task routed by decisions")
	wantEq(t, created[1].CostTier, CostTierCritical, "explicit tier preserved")
	wantEq(t, created[2].CostTier, CostTierCritical, "critical task routed by decisions")
	wantEq(t, calls.Load(), int32(2), "explicit tier skipped sync cost_router call")
	wantEq(t, reqs[0].CostTier, "", "caller slice not mutated in place")

	// 2. Skip actuation when DynamicModelPolicy is active/ab with StartRoutingEnabled=true,
	//    and leave shadow or StartRoutingEnabled=false unaffected.
	activePol := DefaultDynamicModelPolicy()
	activePol.Mode = TaperModeActive
	activePol.StartRoutingEnabled = true
	h.mgr.SetDynamicModelPolicy(&activePol)
	wantTrue(t, !h.mgr.CanJevRouteCostTier(f.id), "CanJevRouteCostTier false when dynamic taper start routing active")
	calls.Store(0)
	skipped, err := h.mgr.CreateTasksBatch(f.id, f.coordConv, []CreateTaskRequest{
		{Name: "t_taper_skip", Purpose: "Refactor distributed scheduler lock ordering"},
	})
	noErr(t, err, "CreateTasksBatch taper skipped")
	wantEq(t, skipped[0].CostTier, "", "skipped when dynamic taper start routing active")
	wantEq(t, calls.Load(), int32(0), "zero cost_router calls when dynamic taper start routing active")

	abPol := DefaultDynamicModelPolicy()
	abPol.Mode = TaperModeAB
	abPol.StartRoutingEnabled = true
	h.mgr.SetDynamicModelPolicy(&abPol)
	wantTrue(t, !h.mgr.CanJevRouteCostTier(f.id), "CanJevRouteCostTier false when dynamic taper ab start routing active")

	shadowPol := DefaultDynamicModelPolicy()
	shadowPol.Mode = TaperModeShadow
	shadowPol.StartRoutingEnabled = true
	h.mgr.SetDynamicModelPolicy(&shadowPol)
	wantTrue(t, h.mgr.CanJevRouteCostTier(f.id), "CanJevRouteCostTier true when taper mode is shadow")

	abNoStartPol := DefaultDynamicModelPolicy()
	abNoStartPol.Mode = TaperModeAB
	abNoStartPol.StartRoutingEnabled = false
	h.mgr.SetDynamicModelPolicy(&abNoStartPol)
	wantTrue(t, h.mgr.CanJevRouteCostTier(f.id), "CanJevRouteCostTier true when StartRoutingEnabled=false")

	h.mgr.SetDynamicModelPolicy(nil)
	// Q8: default DynamicModelPolicy has Mode=active and StartRoutingEnabled=true,
	// so clearing back to defaults suppresses external cost_router.
	wantTrue(t, !h.mgr.CanJevRouteCostTier(f.id), "CanJevRouteCostTier false under Q8 default StartRoutingEnabled=true")
	h.mgr.SetDynamicModelPolicy(&taperOff)
	wantTrue(t, h.mgr.CanJevRouteCostTier(f.id), "CanJevRouteCostTier true when taper explicitly off")

	// 3. Slow transport (stubby without FallbackDecider) skips blocking sync calls.
	slowRunner := newTestDecisionRunner(t, decisions.NewStubbyTransport(decisions.StubbyConfig{StubbyBin: "/nonexistent-stubby"}), func(c *decisions.Config) {
		c.ActiveHooksSet = true
		c.ActiveHooks = []string{decisions.HookCostRouter}
	})
	defer func() { _ = slowRunner.Close() }()
	h.mgr.SetJevRunner(slowRunner)
	wantTrue(t, !h.mgr.CanJevRouteCostTier(f.id), "CanJevRouteCostTier false for slow transport without fallback")
	slowRunner.SetFallbackDecider(decisions.FallbackDeciderFunc{
		Label: "slow-fb",
		Fn: func(ctx context.Context, spec decisions.PromptSpec, cause error) (decisions.CreateDecisionResponse, error) {
			return decisions.CreateDecisionResponse{}, decisions.ErrDecisionsUnavailable
		},
	})
	wantTrue(t, h.mgr.CanJevRouteCostTier(f.id), "CanJevRouteCostTier true for slow transport with fallback")
	slowRunner.SetFallbackDecider(nil)
	h.mgr.SetJevRunner(jevRunner)

	h.mgr.SetDecisionsRunner(slowRunner)
	slowCreated, err := h.mgr.CreateTasksBatch(f.id, f.coordConv, []CreateTaskRequest{
		{Name: "t_slow_skip", Purpose: "Refactor distributed scheduler lock ordering"},
	})
	noErr(t, err, "CreateTasksBatch slow transport")
	wantEq(t, slowCreated[0].CostTier, "", "slow transport drops to shadow_only without sync override")
	flushCtx, flushCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer flushCancel()
	noErr(t, slowRunner.Flush(flushCtx), "slowRunner.Flush")
	wantTrue(t, slowRunner.Stats().Enqueued >= 1, "slow transport still submits async shadow prompt")

	// 4. Fail open to FallbackDecider when primary transport fails.
	var fallbackCalls atomic.Int32
	cfgFB := decisions.DefaultConfig(t.TempDir())
	cfgFB.Mode = decisions.ModeShadow
	cfgFB.ActiveHooksSet = true
	cfgFB.ActiveHooks = []string{decisions.HookCostRouter}
	cfgFB.DBPath = filepath.Join(t.TempDir(), decisions.ShadowDBFileName)
	cfgFB.ABSampleRate = 0
	cfgFB.FallbackModel = cfgFB.Model
	cfgFB.CallTimeout = 2 * time.Second
	cfgFB.Transport = &jevMockTransport{
		fn: func(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			return decisions.CreateDecisionResponse{}, decisions.ErrDecisionsUnavailable
		},
	}
	cfgFB.FallbackDecider = decisions.FallbackDeciderFunc{
		Label: "llm-router",
		Fn: func(ctx context.Context, spec decisions.PromptSpec, cause error) (decisions.CreateDecisionResponse, error) {
			fallbackCalls.Add(1)
			return decisions.CreateDecisionResponse{
				Answers: map[string]decisions.Answer{
					"cost_tier": {Confidence: 0.80, Choice: &decisions.ChoiceAnswer{Choice: CostTierStandard}},
				},
			}, nil
		},
	}
	cfgFB.MaxQPS = -1
	fbRunner, err := decisions.NewShadowRunner(cfgFB)
	noErr(t, err, "NewShadowRunner fallback")
	defer func() { _ = fbRunner.Close() }()
	h.mgr.SetDecisionsRunner(fbRunner)
	fbCreated, err := h.mgr.CreateTasksBatch(f.id, f.coordConv, []CreateTaskRequest{
		{Name: "t_fb", Purpose: "Refactor distributed scheduler lock ordering"},
	})
	noErr(t, err, "CreateTasksBatch fallback decider")
	wantEq(t, fbCreated[0].CostTier, CostTierStandard, "fallback decider tier applied")
	wantEq(t, fallbackCalls.Load(), int32(1), "fallback decider invoked once")

	// 5. Fail open to heuristic baseline when both primary and fallback are unavailable.
	fbRunner.SetFallbackDecider(nil)
	foCreated, err := h.mgr.CreateTasksBatch(f.id, f.coordConv, []CreateTaskRequest{
		{Name: "scan_repo", Purpose: "List files in repo", ReadOnly: true},
		{Name: "t_conc_fo", Purpose: "Fix race condition in scheduler", OwnedPaths: []string{"internal/swarm/**"}},
	})
	noErr(t, err, "CreateTasksBatch fail-open")
	wantEq(t, foCreated[0].CostTier, "", "fail-open leaves readonly untagged task auto")
	wantEq(t, SuggestAutoTaskCostTier(foCreated[0].Name, foCreated[0].Purpose, foCreated[0].ReadOnly), CostTierTrivial, "keyword heuristic remains trivial on fail-open")
	wantEq(t, foCreated[1].CostTier, CostTierComplex, "concurrency heuristic applied on fail-open")
}

func TestJevLiveAdvisories_DAGReflexAndDissentTriage(t *testing.T) {
	t.Setenv(decisions.EnvActiveHooks, "cost_router,dag_reflex,dissent_triage")
	tr := &jevMockTransport{
		fn: func(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			if _, ok := req.Questions["triage_action"]; ok {
				choice := "reject_or_abort"
				conf := 0.62
				if strings.Contains(req.Input[0].Text.Text, "minor nit") {
					choice = "override_accept"
					conf = 0.95
				}
				return decisions.CreateDecisionResponse{
					Answers: map[string]decisions.Answer{
						"triage_action": {Confidence: conf, Choice: &decisions.ChoiceAnswer{Choice: choice, Probabilities: map[string]float64{choice: conf}}},
					},
				}, nil
			}
			if _, ok := req.Questions["action"]; ok {
				choice := "rewire"
				conf := 0.86
				if strings.Contains(req.Input[0].Text.Text, "low_conf") {
					conf = 0.48
				}
				return decisions.CreateDecisionResponse{
					Answers: map[string]decisions.Answer{
						"action": {Confidence: conf, Choice: &decisions.ChoiceAnswer{Choice: choice, Probabilities: map[string]float64{choice: conf}}},
					},
				}, nil
			}
			return decisions.CreateDecisionResponse{
				Answers: map[string]decisions.Answer{},
			}, nil
		},
	}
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
	runner, err := decisions.NewShadowRunner(cfg)
	noErr(t, err, "NewShadowRunner")
	defer func() { _ = runner.Close() }()

	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()
	h.mgr.SetJevRunner(runner)

	f := h.initSwarm("conv-coord-adv", "Live Advisories", "Verify dag_reflex and dissent_triage advisories")
	w := f.spawn("w1", RoleWorker, "")
	v := f.spawn("v1", RoleVerifier, "")
	f.task("t_hi", "Task missing prerequisite")
	f.task("t_low", "Task low_conf steady")
	f.claim("t_hi", w.Name)
	_, err = h.mgr.ReportWork(ReportWorkRequest{
		SwarmID: f.id, CallerConvID: w.ConversationID, TaskName: "t_hi",
		Content: "blocked on missing pkg", Summary: "missing prerequisite package",
	})
	noErr(t, err, "ReportWork t_hi")
	// Dissent predicting reject_or_abort (0.62 >= 0.50) should emit advisory.
	_, err = h.mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: f.id, CallerConvID: v.ConversationID, TaskName: "t_hi",
		Dissent: true, Assessment: "impossible spec without prerequisite package",
	})
	noErr(t, err, "WitnessReview t_hi reject_or_abort")

	// Low-confidence dag_reflex (0.48 < 0.70) and override_accept (0.95) must NOT emit advisories.
	f.claim("t_low", w.Name)
	_, err = h.mgr.ReportWork(ReportWorkRequest{
		SwarmID: f.id, CallerConvID: w.ConversationID, TaskName: "t_low",
		Content: "low_conf steady output", Summary: "low_conf ok",
	})
	noErr(t, err, "ReportWork t_low")
	_, err = h.mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: f.id, CallerConvID: v.ConversationID, TaskName: "t_low",
		Dissent: true, Assessment: "minor nit on naming",
	})
	noErr(t, err, "WitnessReview t_low override_accept")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks")
	noErr(t, h.mgr.flushJevAdvisories(ctx), "flushJevAdvisories")

	board, _, err := h.mgr.ReadBoard(f.id, f.coordConv, 0, "", "", "", 200)
	noErr(t, err, "ReadBoard")
	var advisories []BoardEntry
	for _, e := range board {
		if e.Action == jevAdvisoryAction {
			advisories = append(advisories, e)
		}
	}

	var sawReflexHi, sawDissentHi bool
	for _, a := range advisories {
		if a.TaskName == "t_low" {
			t.Fatalf("unexpected advisory for t_low: %+v", a)
		}
		if a.Meta["hook"] == decisions.HookDAGReflex && a.Meta["action"] == "rewire" && a.TaskName == "t_hi" {
			sawReflexHi = true
		}
		if a.Meta["hook"] == decisions.HookDissentTriage && a.Meta["action"] == "reject_or_abort" && a.TaskName == "t_hi" {
			sawDissentHi = true
		}
	}
	wantTrue(t, sawReflexHi, "expected live dag_reflex rewire advisory for t_hi, got %+v", advisories)
	wantTrue(t, sawDissentHi, "expected live dissent_triage reject_or_abort advisory for t_hi, got %+v", advisories)
	wantEq(t, len(advisories), 2, "expected exactly 2 advisories (deduped, filtered)")
}

func TestPlanLint_SkipsInitSwarmWhenNodeCountZero(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var mu sync.Mutex
	var seenReqs []decisions.CreateDecisionRequest
	runner := newTestJevRunner(t, defaultJevAnswerTransport(&mu, &seenReqs))
	defer func() { _ = runner.Close() }()

	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()
	h.mgr.SetJevRunner(runner)

	// InitSwarm declares 0 tasks (nodeCount==0) -> plan_lint MUST NOT emit.
	f := h.initSwarm("conv-coord-pl-init0", "Init Zero Nodes", "Goal with zero initial tasks")
	noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks after InitSwarm")
	noErr(t, runner.Flush(ctx), "runner.Flush after InitSwarm")

	evals, err := runner.Store().ListJoinedEvaluations(ctx, decisions.ScorecardFilter{Hook: decisions.HookPlanLint})
	noErr(t, err, "ListJoinedEvaluations")
	wantEq(t, len(evals), 0, "expected 0 plan_lint observations on InitSwarm with nodeCount==0")

	// Direct handleInitSwarm with nodeCount>0 DOES emit plan_lint with structural baseline.
	st := h.mgr.jevState.Load()
	st.enqueue(jevAsyncEvent{
		kind: jevEvInitSwarm,
		initSwarm: &jevInitSwarmPayload{
			swarmID:     f.id + "-nonempty-ok",
			title:       "Populated Init",
			goalPurpose: "Concrete goal",
			nodeCount:   2,
		},
	})
	st.enqueue(jevAsyncEvent{
		kind: jevEvInitSwarm,
		initSwarm: &jevInitSwarmPayload{
			swarmID:     f.id + "-nonempty-nogoal",
			title:       "Populated No Goal",
			goalPurpose: "",
			nodeCount:   2,
		},
	})
	noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks after non-empty init")
	noErr(t, runner.Flush(ctx), "runner.Flush after non-empty init")

	evals, err = runner.Store().ListJoinedEvaluations(ctx, decisions.ScorecardFilter{Hook: decisions.HookPlanLint})
	noErr(t, err, "ListJoinedEvaluations non-empty")
	wantEq(t, len(evals), 2, "expected 2 plan_lint observations when nodeCount>0")
	var sawGoalTrue, sawNoGoalFalse bool
	for _, ev := range evals {
		if ev.Observation.SwarmID == f.id+"-nonempty-ok" && ev.Outcome != nil && ev.Outcome.BaselineLabel == "true" && ev.Outcome.BaselineBool != nil && *ev.Outcome.BaselineBool {
			sawGoalTrue = true
		}
		if ev.Observation.SwarmID == f.id+"-nonempty-nogoal" && ev.Outcome != nil && ev.Outcome.BaselineLabel == "false" && ev.Outcome.BaselineBool != nil && !*ev.Outcome.BaselineBool {
			sawNoGoalFalse = true
		}
	}
	wantTrue(t, sawGoalTrue, "expected nodeCount>0 with goal to have BaselineLabel=true")
	wantTrue(t, sawNoGoalFalse, "expected nodeCount>0 without goal to have BaselineLabel=false")
}

func TestPlanLint_BenignMidFlightAdditionNotConflatedWithFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var mu sync.Mutex
	var seenReqs []decisions.CreateDecisionRequest
	runner := newTestJevRunner(t, defaultJevAnswerTransport(&mu, &seenReqs))
	defer func() { _ = runner.Close() }()

	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()
	h.mgr.SetJevRunner(runner)

	f := h.initSwarm("conv-coord-pl-midflight", "Benign Mid-Flight Swarm", "Verify additive mid-flight tasks do not poison plan_lint")
	w := f.spawn("w1", RoleWorker, "")
	v := f.spawn("v1", RoleVerifier, "")

	// Batch 1: disjoint mutating task t1.
	f.tasks(CreateTaskRequest{
		Name: "t1", Purpose: "Implement module A", OwnedPaths: []string{"internal/a/mod.go"},
	})
	f.claim("t1", w.Name)

	// Mid-flight Batch 2: benign additive disjoint follow-up task t2 while t1 is active.
	f.tasks(CreateTaskRequest{
		Name: "t2", Purpose: "Implement independent module B", OwnedPaths: []string{"internal/b/mod.go"},
	})

	// Both tasks complete and are accepted cleanly.
	f.complete("t1", w.Name, v.Name, "module A done")
	f.claim("t2", w.Name)
	f.complete("t2", w.Name, v.Name, "module B done")
	f.finish(SwarmStatusCompleted, true)

	noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks")
	noErr(t, runner.Flush(ctx), "runner.Flush")

	evals, err := runner.Store().ListJoinedEvaluations(ctx, decisions.ScorecardFilter{Hook: decisions.HookPlanLint})
	noErr(t, err, "ListJoinedEvaluations")
	wantEq(t, len(evals), 2, "expected 2 plan_lint evals (batch 1 + batch 2, 0 from InitSwarm)")

	for _, ev := range evals {
		wantTrue(t, ev.Outcome != nil, "expected correlated outcome for %s", ev.Observation.DecisionID)
		wantTrue(t, ev.Outcome.BaselineLabel == "true", "clean disjoint batch baseline must be true (task=%s got=%q)", ev.Observation.TaskName, ev.Outcome.BaselineLabel)
		wantTrue(t, ev.Outcome.BaselineBool != nil && *ev.Outcome.BaselineBool, "expected BaselineBool=true")
		wantTrue(t, ev.Outcome.ActualLabel == "true", "benign mid-flight addition must NOT mark batch unsound (task=%s got=%q notes=%s)", ev.Observation.TaskName, ev.Outcome.ActualLabel, ev.Outcome.Notes)
		wantTrue(t, ev.Outcome.ActualBool != nil && *ev.Outcome.ActualBool, "expected ActualBool=true")
		wantTrue(t, ev.Outcome.OutcomeSuccess != nil && *ev.Outcome.OutcomeSuccess, "expected OutcomeSuccess=true")
	}

	mu.Lock()
	for _, req := range seenReqs {
		if _, isPlanLint := req.Questions["plan_sound"]; !isPlanLint {
			continue
		}
		txt := req.Input[0].Text.Text
		wantTrue(t, !strings.Contains(txt, "mid_flight_task_creation"), "benign mid-flight batch must not emit mid_flight_task_creation warning: %s", txt)
		wantTrue(t, strings.Contains(txt, "\nwarnings: none\n"), "clean disjoint batches must emit zero warnings: %s", txt)
	}
	mu.Unlock()
}

func TestPlanLint_UnsoundOnFailureRejectionReworkExhaustedAndCorrectiveSurgery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	t.Run("TaskRejectionMarksUnsound", func(t *testing.T) {
		runner := newTestJevRunner(t, defaultJevAnswerTransport(nil, nil))
		defer func() { _ = runner.Close() }()
		h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
		defer h.mgr.Close()
		h.mgr.SetJevRunner(runner)

		f := h.initSwarm("conv-coord-pl-rej", "Reject Swarm", "Task rejection marks plan unsound")
		w := f.spawn("w1", RoleWorker, "")
		v := f.spawn("v1", RoleVerifier, "")
		f.tasks(CreateTaskRequest{Name: "t_rej", Purpose: "Will fail", OwnedPaths: []string{"pkg/fail.go"}, Witnesses: []string{v.Name}})
		f.claim("t_rej", w.Name)
		f.report(w.Name, "t_rej", "broken attempt")
		f.review(v.Name, "t_rej", true, "unfixable error")
		f.resolve("t_rej", "reject", "hard reject")

		noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks")
		noErr(t, runner.Flush(ctx), "runner.Flush")
		evals, err := runner.Store().ListJoinedEvaluations(ctx, decisions.ScorecardFilter{Hook: decisions.HookPlanLint})
		noErr(t, err, "ListJoinedEvaluations")
		wantEq(t, len(evals), 1, "expected 1 plan_lint eval")
		wantTrue(t, evals[0].Outcome != nil && evals[0].Outcome.ActualLabel == "false" && evals[0].Outcome.ActualBool != nil && !*evals[0].Outcome.ActualBool,
			"expected rejected task to mark plan unsound, got %+v", evals[0].Outcome)
	})

	t.Run("ReworkExhaustedMarksUnsound", func(t *testing.T) {
		runner := newTestJevRunner(t, defaultJevAnswerTransport(nil, nil))
		defer func() { _ = runner.Close() }()
		h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
		defer h.mgr.Close()
		h.mgr.SetJevRunner(runner)

		f := h.initSwarm("conv-coord-pl-exh", "Exhaust Swarm", "Rework exhaustion marks plan unsound", func(r *InitSwarmRequest) {
			r.AutoSettle = true
			r.MaxAutoRework = 1
		})
		w := f.spawn("w1", RoleWorker, "")
		v := f.spawn("v1", RoleVerifier, "")
		f.tasks(CreateTaskRequest{Name: "t_exh", Purpose: "Exhaust rework", OwnedPaths: []string{"pkg/exh.go"}, Witnesses: []string{v.Name}})
		f.claim("t_exh", w.Name)
		// Gen 1 dissent -> AutoRework to gen 2.
		f.report(w.Name, "t_exh", "gen 1 broken")
		f.review(v.Name, "t_exh", true, "still broken gen 1")
		// Gen 2 dissent -> exceeds max_auto_rework=1 -> Settlement == Exhausted.
		f.report(w.Name, "t_exh", "gen 2 still broken")
		f.review(v.Name, "t_exh", true, "still broken gen 2")

		noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks")
		noErr(t, runner.Flush(ctx), "runner.Flush")
		evals, err := runner.Store().ListJoinedEvaluations(ctx, decisions.ScorecardFilter{Hook: decisions.HookPlanLint})
		noErr(t, err, "ListJoinedEvaluations")
		wantEq(t, len(evals), 1, "expected 1 plan_lint eval")
		wantTrue(t, evals[0].Outcome != nil && evals[0].Outcome.ActualLabel == "false" && evals[0].Outcome.ActualBool != nil && !*evals[0].Outcome.ActualBool &&
			strings.Contains(evals[0].Outcome.Notes, "rework_exhausted"),
			"expected rework_exhausted to mark plan unsound, got %+v", evals[0].Outcome)
	})

	t.Run("CorrectiveSurgeryMarksUnsound", func(t *testing.T) {
		runner := newTestJevRunner(t, defaultJevAnswerTransport(nil, nil))
		defer func() { _ = runner.Close() }()
		h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
		defer h.mgr.Close()
		h.mgr.SetJevRunner(runner)

		f := h.initSwarm("conv-coord-pl-surg", "Surgery Swarm", "Corrective split marks plan unsound")
		v := f.spawn("v1", RoleVerifier, "")
		f.tasks(CreateTaskRequest{Name: "t_big", Purpose: "Overloaded task", OwnedPaths: []string{"pkg/big.go"}, Witnesses: []string{v.Name}})
		_, err := h.mgr.SplitTask(SplitTaskRequest{
			SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_big", Reason: "Too wide",
			Subtasks: []CreateTaskRequest{
				{Name: "t_big_1", Purpose: "Part 1", OwnedPaths: []string{"pkg/big_1.go"}, Witnesses: []string{v.Name}},
				{Name: "t_big_2", Purpose: "Part 2", OwnedPaths: []string{"pkg/big_2.go"}, Witnesses: []string{v.Name}},
			},
		})
		noErr(t, err, "SplitTask")

		noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks")
		noErr(t, runner.Flush(ctx), "runner.Flush")
		evals, err := runner.Store().ListJoinedEvaluations(ctx, decisions.ScorecardFilter{Hook: decisions.HookPlanLint})
		noErr(t, err, "ListJoinedEvaluations")
		var sawSplitUnsound bool
		for _, ev := range evals {
			if ev.Observation.TaskName == "t_big" && ev.Outcome != nil &&
				ev.Outcome.ActualLabel == "false" && ev.Outcome.ActualBool != nil && !*ev.Outcome.ActualBool &&
				strings.Contains(ev.Outcome.Notes, "task_split") {
				sawSplitUnsound = true
			}
		}
		wantTrue(t, sawSplitUnsound, "expected SplitTask corrective surgery to mark initial plan unsound, evals=%+v", evals)
	})
}

func TestPlanLint_StructuralHeuristicBaselineAndNoFalseAlarmWarnings(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var mu sync.Mutex
	var planLintPrompts []string
	tr := &jevMockTransport{
		fn: func(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			if _, ok := req.Questions["plan_sound"]; ok && len(req.Input) > 0 && req.Input[0].Text != nil {
				mu.Lock()
				planLintPrompts = append(planLintPrompts, req.Input[0].Text.Text)
				mu.Unlock()
			}
			return defaultJevAnswerTransport(nil, nil).CreateDecision(ctx, req)
		},
	}
	runner := newTestJevRunner(t, tr)
	defer func() { _ = runner.Close() }()

	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()
	h.mgr.SetJevRunner(runner)

	// 1. Read-only tasks (even sharing read_paths, under default yolo, no explicit witnesses) -> zero warnings, BaselineLabel="true".
	fRO := h.initSwarm("conv-coord-pl-ro", "ReadOnly Swarm", "Inspect shared files read-only")
	fRO.tasks(
		CreateTaskRequest{Name: "ro_a", Purpose: "Inspect A", ReadOnly: true, ReadPaths: []string{"internal/shared.go"}},
		CreateTaskRequest{Name: "ro_b", Purpose: "Inspect B", ReadOnly: true, ReadPaths: []string{"internal/shared.go"}},
	)
	fRO.finish(SwarmStatusCancelled, true)

	// 2. Disjoint mutating tasks + dep-ordered overlapping tasks -> zero warnings, BaselineLabel="true".
	fClean := h.initSwarm("conv-coord-pl-clean", "Disjoint Swarm", "Clean disjoint and dep-ordered mutations")
	fClean.tasks(
		CreateTaskRequest{Name: "mut_a", Purpose: "Edit pkg a", OwnedPaths: []string{"pkg/a/main.go"}},
		CreateTaskRequest{Name: "mut_b", Purpose: "Edit pkg b", OwnedPaths: []string{"pkg/b/main.go"}},
		CreateTaskRequest{Name: "mut_a2", Purpose: "Follow-up edit pkg a", OwnedPaths: []string{"pkg/a/main.go"}, DependsOn: []PendingTaskDep{{TaskName: "mut_a"}}},
	)
	fClean.finish(SwarmStatusCancelled, true)

	// 3. Concurrent overlapping mutating tasks (no dep edge) -> structural warning, BaselineLabel="false" preserved in Outcome!
	fOverlap := h.initSwarm("conv-coord-pl-ov", "Overlap Swarm", "Conflicting concurrent writers")
	fOverlap.tasks(
		CreateTaskRequest{Name: "ov_1", Purpose: "Write shared dir", OwnedPaths: []string{"pkg/shared/**"}},
		CreateTaskRequest{Name: "ov_2", Purpose: "Write shared file concurrently", OwnedPaths: []string{"pkg/shared/file.go"}},
	)
	fOverlap.finish(SwarmStatusCancelled, true)

	// 4. Mutating task with non-blocking dissent_policy="record" -> structural warning, BaselineLabel="false" preserved in Outcome!
	fRec := h.initSwarm("conv-coord-pl-rec", "Record Policy Swarm", "Unprotected mutating write")
	fRec.tasks(
		CreateTaskRequest{Name: "rec_1", Purpose: "Write without blocking review", OwnedPaths: []string{"pkg/risky.go"}, DissentPolicy: "record"},
	)
	fRec.finish(SwarmStatusCancelled, true)

	noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks")
	noErr(t, runner.Flush(ctx), "runner.Flush")

	evals, err := runner.Store().ListJoinedEvaluations(ctx, decisions.ScorecardFilter{Hook: decisions.HookPlanLint})
	noErr(t, err, "ListJoinedEvaluations")
	wantEq(t, len(evals), 4, "expected 4 batch plan_lint evals across 4 swarms")

	bySwarm := make(map[string]decisions.JoinedEvaluation, 4)
	for _, ev := range evals {
		bySwarm[ev.Observation.SwarmID] = ev
	}

	for _, tc := range []struct {
		name     string
		swarmID  string
		wantBase string
	}{
		{"read_only", fRO.id, "true"},
		{"disjoint_and_ordered", fClean.id, "true"},
		{"concurrent_overlap", fOverlap.id, "false"},
		{"non_blocking_record", fRec.id, "false"},
	} {
		ev, ok := bySwarm[tc.swarmID]
		wantTrue(t, ok, "missing plan_lint eval for %s", tc.name)
		wantTrue(t, ev.Outcome != nil, "missing outcome for %s", tc.name)
		wantTrue(t, ev.Outcome.BaselineLabel == tc.wantBase, "unexpected structural baseline for %s: got=%q want=%q (outcome=%+v)", tc.name, ev.Outcome.BaselineLabel, tc.wantBase, ev.Outcome)
		wantBool := tc.wantBase == "true"
		wantTrue(t, ev.Outcome.BaselineBool != nil && *ev.Outcome.BaselineBool == wantBool, "unexpected BaselineBool for %s", tc.name)
	}

	mu.Lock()
	defer mu.Unlock()
	wantEq(t, len(planLintPrompts), 4, "expected 4 plan_lint prompts")
	for _, prompt := range planLintPrompts {
		switch {
		case strings.Contains(prompt, "ReadOnly Swarm") || strings.Contains(prompt, "Disjoint Swarm"):
			wantTrue(t, strings.Contains(prompt, "\nwarnings: none\n"), "disjoint/read-only prompt must have no warnings: %s", prompt)
			wantTrue(t, !strings.Contains(prompt, "default witnesses"), "must not emit default witnesses false alarm: %s", prompt)
			wantTrue(t, !strings.Contains(prompt, "permission_policy=yolo"), "must not emit yolo false alarm: %s", prompt)
		case strings.Contains(prompt, "Overlap Swarm"):
			wantContains(t, prompt, "concurrent owned_paths overlap between ov_1 and ov_2", "overlap prompt warning")
		case strings.Contains(prompt, "Record Policy Swarm"):
			wantContains(t, prompt, "non-blocking dissent_policy=record", "record policy warning")
		}
	}
}
