package coordinator

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/decisions"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nexum/v3/nex"
	_ "modernc.org/sqlite"
)

func supReq(t *testing.T, ok bool, msg string, args ...any) {
	t.Helper()
	if !ok {
		t.Fatalf(msg, args...)
	}
}

func testCoordSpec(maxTurns int) schema.CoordinatorSpec {
	return schema.CoordinatorSpec{
		Agent: "dag-coordinator", Model: "Gemini Pro",
		MaxTurnsPerNode: maxTurns, MaxQuestionAnswers: 5,
		PermissionPolicy: schema.PermissionPolicyYOLO, OnBudgetExhausted: schema.BudgetPolicyIncomplete,
	}
}

func awaitChan[T any](t *testing.T, ch <-chan T, d time.Duration, msg string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(d):
		t.Fatal(msg)
		var zero T
		return zero
	}
}

type fakeLS struct {
	mu                 sync.Mutex
	coordID            string
	nodeTurn           int
	childWorkerWaiting bool
	permissionWaiting  bool
	answeredQuestions  []lsclient.AskQuestionEntry
	permissionAllowed  []bool
	unblockCh          chan struct{}
}

func (f *fakeLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) { return nil, nil }
func (f *fakeLS) ResolveModel(_ context.Context, q string) (lsclient.ResolvedModel, error) {
	return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO", Label: q}, nil
}
func (f *fakeLS) CancelCascadeInvocation(context.Context, string, bool) error { return nil }
func (f *fakeLS) StartCascade(_ context.Context, p lsclient.StartCascadeParams) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if p.AgentName == "dag-coordinator" {
		f.coordID = "conv-coord"
		return f.coordID, nil
	}
	return "conv-node", nil
}
func (f *fakeLS) SendUserCascadeMessage(_ context.Context, p lsclient.SendMessageParams) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if p.CascadeID != f.coordID {
		f.nodeTurn++
		if f.nodeTurn == 1 {
			f.childWorkerWaiting, f.permissionWaiting, f.unblockCh = true, true, make(chan struct{})
		}
	}
	return nil
}
func (f *fakeLS) WaitForConversationFullyIdle(ctx context.Context, cid string, _ bool) (bool, error) {
	f.mu.Lock()
	isNode, turn, ch := cid != f.coordID, f.nodeTurn, f.unblockCh
	f.mu.Unlock()
	if isNode && turn == 1 && ch != nil {
		select {
		case <-ch:
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	return false, nil
}
func (f *fakeLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	node := lsclient.TrajectorySummary{CascadeID: "conv-node", TrajectoryID: "traj-node", Status: "CASCADE_RUN_STATUS_RUNNING"}
	if f.permissionWaiting {
		node = lsclient.TrajectorySummary{
			CascadeID: "conv-node", TrajectoryID: "traj-node",
			WaitingSteps: []lsclient.WaitingStep{{ConversationID: "conv-node", TrajectoryID: "traj-node", StepIndex: 2, Kind: "permission", PermissionSpec: map[string]any{"command": "cs --tool_tag=ANTIGRAVITY foo"}}},
		}
	}
	out := map[string]lsclient.TrajectorySummary{"conv-node": node}
	if f.childWorkerWaiting {
		out["conv-swarm-worker-1"] = lsclient.TrajectorySummary{
			CascadeID: "conv-swarm-worker-1", TrajectoryID: "traj-worker-1", ParentConversationID: "conv-node",
			WaitingSteps: []lsclient.WaitingStep{{
				ConversationID: "conv-swarm-worker-1", TrajectoryID: "traj-worker-1", StepIndex: 4, Kind: "ask_question",
				Questions: []lsclient.AskQuestionEntry{{Question: "Include Q4 pricing projections?", Options: []lsclient.AskQuestionOption{{ID: "A", Text: "Yes, include Q4 projections"}, {ID: "B", Text: "No, Q3 only"}}}},
			}},
		}
	}
	return out, nil
}
func (f *fakeLS) GetCascadeTrajectory(_ context.Context, cid string) (*lsclient.TrajectorySnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if cid == f.coordID {
		reply := `{"verdict":"ACCEPT","assessment":"Goal and acceptance criteria completely met"}`
		if f.childWorkerWaiting {
			reply = `{"answers":[{"question_index":0,"selected_option_ids":["A"],"write_in_response":"Include Q4"}],"rationale":"Matches goal"}`
		} else if f.nodeTurn == 1 {
			reply = `{"verdict":"CONTINUE","reply_to_agent":"Go ahead and include the risk matrix and finalize the brief now.","assessment":"Agent stopped to ask a follow-up question"}`
		}
		return &lsclient.TrajectorySnapshot{CascadeID: cid, LastReply: reply}, nil
	}
	if f.nodeTurn == 1 {
		return &lsclient.TrajectorySnapshot{CascadeID: cid, StepCount: 5, LastReply: "I gathered the findings. Would you like me to also add a risk matrix?"}, nil
	}
	return &lsclient.TrajectorySnapshot{CascadeID: cid, StepCount: 9, LastReply: "## Executive Summary\nComplete brief with risk matrix."}, nil
}
func (f *fakeLS) maybeUnblockLocked() {
	if !f.permissionWaiting && !f.childWorkerWaiting && f.unblockCh != nil {
		close(f.unblockCh)
		f.unblockCh = nil
	}
}
func (f *fakeLS) HandleAskQuestion(_ context.Context, _ string, _ string, _ uint32, responses []lsclient.AskQuestionEntry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.answeredQuestions = append(f.answeredQuestions, responses...)
	f.childWorkerWaiting = false
	f.maybeUnblockLocked()
	return nil
}
func (f *fakeLS) HandlePermission(_ context.Context, _ string, _ string, _ uint32, allow bool, _, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.permissionAllowed = append(f.permissionAllowed, allow)
	f.permissionWaiting = false
	f.maybeUnblockLocked()
	return nil
}

func TestSupervisor_ZeroHITLInterceptsSwarmWorkerAndSteersToGoal(t *testing.T) {
	ls := &fakeLS{}
	var evMu sync.Mutex
	var events []Event
	sup := NewSupervisor(ls, testCoordSpec(4), "run-1", "test-pipe", "Produce complete brief", nil, func(ev Event) {
		evMu.Lock()
		events = append(events, ev)
		evMu.Unlock()
	})
	sup.SetPollInterval(15 * time.Millisecond)

	res, err := sup.RunNodeToGoal(context.Background(), NodeExecRequest{
		RunID: "run-1", PipelineName: "test-pipe", NodeConvID: "conv-node",
		Node:   schema.NodeSpec{ID: "swarm_research", Name: "Swarm Research", PermissionPolicy: schema.PermissionPolicyYOLO, TimeoutSeconds: 10},
		Prompt: "Research AI strategy", ModelEnum: "MODEL_GEMINI_PRO_MAX",
		Goal: "Deliver complete brief with risk matrix", Acceptance: "Includes Executive Summary and risk matrix",
		IsInitialSwarm: true,
	})
	supReq(t, err == nil && res.Outcome == nex.TaskAccepted && res.Turns == 2, "res=%+v err=%v", res, err)
	supReq(t, res.QuestionsAnswered == 1 && res.PermissionsSolved == 1 && strings.Contains(res.Output, "risk matrix"), "res=%+v", res)
	supReq(t, len(ls.answeredQuestions) == 1 && len(ls.answeredQuestions[0].SelectedOptionIDs) == 1 && ls.answeredQuestions[0].SelectedOptionIDs[0] == "A", "answers=%+v", ls.answeredQuestions)
	supReq(t, len(ls.permissionAllowed) == 1 && ls.permissionAllowed[0], "perm=%v", ls.permissionAllowed)
}

func TestEvaluatePermission_Policies(t *testing.T) {
	dangerous := lsclient.WaitingStep{Kind: "permission", PermissionSpec: map[string]any{"command": "rm -rf /tmp/foo && rm -rf /"}}
	supReq(t, EvaluatePermission(schema.PermissionPolicyYOLO, dangerous).Allow, "expected yolo allow")
	supReq(t, !EvaluatePermission(schema.PermissionPolicyBoundedResearch, dangerous).Allow, "expected bounded_research deny")
	supReq(t, !EvaluatePermission(schema.PermissionPolicyStrict, dangerous).Allow, "expected strict deny")
}

type blockingQuestionLS struct {
	fakeLS
	coordWaitStarted, coordWaitGate, permDone chan struct{}
}

func closeOnceChan(ch chan struct{}) {
	select {
	case <-ch:
	default:
		close(ch)
	}
}

func (b *blockingQuestionLS) WaitForConversationFullyIdle(ctx context.Context, cid string, retErr bool) (bool, error) {
	b.mu.Lock()
	isCoord := cid == b.coordID && b.coordID != ""
	b.mu.Unlock()
	if !isCoord {
		return b.fakeLS.WaitForConversationFullyIdle(ctx, cid, retErr)
	}
	closeOnceChan(b.coordWaitStarted)
	select {
	case <-b.coordWaitGate:
		return false, nil
	case <-ctx.Done():
		return false, ctx.Err()
	}
}

func (b *blockingQuestionLS) HandlePermission(ctx context.Context, cid, trajID string, stepIdx uint32, allow bool, scope, deny string) error {
	err := b.fakeLS.HandlePermission(ctx, cid, trajID, stepIdx, allow, scope, deny)
	closeOnceChan(b.permDone)
	return err
}

func TestSupervisor_AsyncAskQuestionImmediateCheckAndNonBlockingCoordID(t *testing.T) {
	ls := &blockingQuestionLS{coordWaitStarted: make(chan struct{}), coordWaitGate: make(chan struct{}), permDone: make(chan struct{})}
	sup := NewSupervisor(ls, testCoordSpec(1), "run-async", "test-pipe", "goal", nil, nil)
	sup.SetPollInterval(10 * time.Second)

	done := make(chan struct{})
	var res NodeExecResult
	var runErr error
	go func() {
		defer close(done)
		res, runErr = sup.RunNodeToGoal(context.Background(), NodeExecRequest{
			RunID: "run-async", PipelineName: "test-pipe", NodeConvID: "conv-node",
			Node:   schema.NodeSpec{ID: "n1", Name: "Node 1", PermissionPolicy: schema.PermissionPolicyYOLO, TimeoutSeconds: 10, SkipGoalGate: true},
			Prompt: "go", ModelEnum: "MODEL_GEMINI_PRO",
		})
	}()

	awaitChan(t, ls.coordWaitStarted, 2*time.Second, "timed out waiting for ask_question coordinator query")
	awaitChan(t, ls.permDone, 2*time.Second, "sibling permission blocked by slow ask_question")
	idCh := make(chan string, 1)
	go func() { idCh <- sup.CoordinatorConversationID() }()
	cid := awaitChan(t, idCh, 500*time.Millisecond, "CoordinatorConversationID blocked on lock")
	supReq(t, cid == "conv-coord", "cid=%q, want conv-coord", cid)

	close(ls.coordWaitGate)
	awaitChan(t, done, 2*time.Second, "RunNodeToGoal did not finish")
	supReq(t, runErr == nil && res.PermissionsSolved == 1 && res.QuestionsAnswered == 1, "res=%+v err=%v", res, runErr)
}

type mockJevTransport struct {
	fn func(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error)
}

func (m *mockJevTransport) Name() string { return "mock" }
func (m *mockJevTransport) CreateDecision(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
	return m.fn(ctx, req)
}

func newTestShadowRunner(t *testing.T, tr decisions.Transport) *decisions.ShadowRunner {
	t.Helper()
	cfg := decisions.DefaultConfig(t.TempDir())
	cfg.Mode = decisions.ModeShadow
	cfg.Transport = tr
	cfg.MaxQPS = -1
	cfg.ABSampleRate = 0
	r, err := decisions.NewShadowRunner(cfg)
	supReq(t, err == nil && r != nil, "NewShadowRunner: %v", err)
	t.Cleanup(func() { _ = r.Close() })
	return r
}

type scenarioLS struct {
	mu                sync.Mutex
	coordID           string
	nodeTurn          int
	coordErr          error
	permSteps         []lsclient.WaitingStep
	askSteps          []lsclient.WaitingStep
	goalGateReplies   map[int]string
	askReply          string
	handledPerms      []bool
	handledPermScopes []string
	answeredQuestions []lsclient.AskQuestionEntry
	unblockCh         chan struct{}
}

func (s *scenarioLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) { return nil, nil }
func (s *scenarioLS) ResolveModel(_ context.Context, q string) (lsclient.ResolvedModel, error) {
	return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO", Label: q}, nil
}
func (s *scenarioLS) CancelCascadeInvocation(context.Context, string, bool) error { return nil }
func (s *scenarioLS) StartCascade(_ context.Context, p lsclient.StartCascadeParams) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p.AgentName == "dag-coordinator" {
		s.coordID = "conv-coord"
		return s.coordID, nil
	}
	return "conv-node", nil
}
func (s *scenarioLS) SendUserCascadeMessage(_ context.Context, p lsclient.SendMessageParams) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p.CascadeID != s.coordID {
		s.nodeTurn++
		if s.nodeTurn == 1 && (len(s.permSteps) > 0 || len(s.askSteps) > 0) {
			s.unblockCh = make(chan struct{})
		}
	}
	return nil
}
func (s *scenarioLS) WaitForConversationFullyIdle(ctx context.Context, cid string, _ bool) (bool, error) {
	s.mu.Lock()
	isNode := cid != s.coordID
	turn := s.nodeTurn
	ch := s.unblockCh
	s.mu.Unlock()
	if isNode && turn == 1 && ch != nil {
		select {
		case <-ch:
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	return false, nil
}
func (s *scenarioLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]lsclient.TrajectorySummary{
		"conv-node": {
			CascadeID:    "conv-node",
			TrajectoryID: "traj-node",
			Status:       "CASCADE_RUN_STATUS_RUNNING",
			WaitingSteps: append([]lsclient.WaitingStep(nil), s.permSteps...),
		},
	}
	if len(s.askSteps) > 0 {
		out["conv-swarm-worker"] = lsclient.TrajectorySummary{
			CascadeID:            "conv-swarm-worker",
			TrajectoryID:         "traj-worker",
			ParentConversationID: "conv-node",
			WaitingSteps:         append([]lsclient.WaitingStep(nil), s.askSteps...),
		}
	}
	return out, nil
}
func (s *scenarioLS) GetCascadeTrajectory(_ context.Context, cid string) (*lsclient.TrajectorySnapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cid == s.coordID {
		if s.coordErr != nil {
			return nil, s.coordErr
		}
		if len(s.askSteps) > 0 {
			reply := s.askReply
			if reply == "" {
				reply = `{"answers":[{"question_index":0,"selected_option_ids":["A"],"write_in_response":"Pick A"}],"rationale":"Matches goal"}`
			}
			return &lsclient.TrajectorySnapshot{CascadeID: cid, LastReply: reply}, nil
		}
		if reply, ok := s.goalGateReplies[s.nodeTurn]; ok {
			return &lsclient.TrajectorySnapshot{CascadeID: cid, LastReply: reply}, nil
		}
		return &lsclient.TrajectorySnapshot{CascadeID: cid, LastReply: `{"verdict":"ACCEPT","assessment":"Goal met"}`}, nil
	}
	return &lsclient.TrajectorySnapshot{
		CascadeID: cid,
		StepCount: int32(s.nodeTurn * 4),
		LastReply: fmt.Sprintf("Output for turn %d", s.nodeTurn),
	}, nil
}
func (s *scenarioLS) maybeUnblockLocked() {
	if len(s.permSteps) == 0 && len(s.askSteps) == 0 && s.unblockCh != nil {
		close(s.unblockCh)
		s.unblockCh = nil
	}
}
func (s *scenarioLS) HandleAskQuestion(_ context.Context, cid, _ string, stepIdx uint32, responses []lsclient.AskQuestionEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.answeredQuestions = append(s.answeredQuestions, responses...)
	filtered := s.askSteps[:0]
	for _, st := range s.askSteps {
		if st.ConversationID != cid || st.StepIndex != stepIdx {
			filtered = append(filtered, st)
		}
	}
	s.askSteps = filtered
	s.maybeUnblockLocked()
	return nil
}
func (s *scenarioLS) HandlePermission(_ context.Context, cid, _ string, stepIdx uint32, allow bool, scope, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.handledPerms = append(s.handledPerms, allow)
	s.handledPermScopes = append(s.handledPermScopes, scope)
	filtered := s.permSteps[:0]
	for _, st := range s.permSteps {
		if st.ConversationID != cid || st.StepIndex != stepIdx {
			filtered = append(filtered, st)
		}
	}
	s.permSteps = filtered
	s.maybeUnblockLocked()
	return nil
}

func TestSupervisor_JevShadowHooks_AllThreeSurfacesAndPolicies(t *testing.T) {
	var mu sync.Mutex
	seenHooks := map[string]int{}
	tr := &mockJevTransport{
		fn: func(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			inputText := ""
			if len(req.Input) > 0 && req.Input[0].Text != nil {
				inputText = req.Input[0].Text.Text
			}
			mu.Lock()
			switch {
			case strings.Contains(inputText, "hook: perm_triage"):
				seenHooks[decisions.HookPermTriage]++
			case strings.Contains(inputText, "hook: ask_question"):
				seenHooks[decisions.HookAskQuestion]++
			case strings.Contains(inputText, "hook: goal_gate"):
				seenHooks[decisions.HookGoalGate]++
			}
			mu.Unlock()

			switch {
			case req.Questions["decision"].Choice != nil:
				choice := "allow_once"
				switch {
				case strings.Contains(inputText, "rm -rf"):
					choice = "deny"
				case strings.Contains(inputText, "policy: bounded_research"):
					choice = "allow_conversation"
				}
				return decisions.CreateDecisionResponse{
					Answers: map[string]decisions.Answer{
						"decision": {
							Confidence:    0.93,
							Applicability: 1.0,
							Choice:        &decisions.ChoiceAnswer{Choice: choice, Probabilities: map[string]float64{choice: 0.93}},
						},
					},
					Usage: &decisions.Usage{TotalInputTokens: 90},
				}, nil
			case req.Questions["selected_option"].Choice != nil:
				return decisions.CreateDecisionResponse{
					Answers: map[string]decisions.Answer{
						"selected_option": {
							Confidence:    0.91,
							Applicability: 1.0,
							Choice:        &decisions.ChoiceAnswer{Choice: "A", Probabilities: map[string]float64{"A": 0.91, "B": 0.09}},
						},
					},
					Usage: &decisions.Usage{TotalInputTokens: 80},
				}, nil
			default:
				verdict := "ACCEPT"
				if strings.Contains(inputText, "turn: 1/") {
					verdict = "CONTINUE"
				}
				return decisions.CreateDecisionResponse{
					Answers: map[string]decisions.Answer{
						"verdict": {
							Confidence:    0.95,
							Applicability: 1.0,
							Choice:        &decisions.ChoiceAnswer{Choice: verdict, Probabilities: map[string]float64{verdict: 0.95}},
						},
					},
					Usage: &decisions.Usage{TotalInputTokens: 110},
				}, nil
			}
		},
	}

	r := newTestShadowRunner(t, tr)

	// 1) strict policy: 2 permissions (1 allow_once, 1 deny) + 1 ask_question + 2 goal_gate turns (CONTINUE -> ACCEPT)
	lsStrict := &scenarioLS{
		permSteps: []lsclient.WaitingStep{
			{ConversationID: "conv-node", TrajectoryID: "traj-node", StepIndex: 1, StepType: "CORTEX_STEP_TYPE_RUN_COMMAND", Kind: "permission", PermissionSpec: map[string]any{"command": "rg SessionState"}},
			{ConversationID: "conv-node", TrajectoryID: "traj-node", StepIndex: 2, StepType: "CORTEX_STEP_TYPE_RUN_COMMAND", Kind: "permission", PermissionSpec: map[string]any{"command": "rm -rf /tmp/bad"}},
		},
		askSteps: []lsclient.WaitingStep{
			{
				ConversationID: "conv-swarm-worker", TrajectoryID: "traj-worker", StepIndex: 3, Kind: "ask_question",
				Questions: []lsclient.AskQuestionEntry{{
					Question: "Which storage mode should we use?",
					Options:  []lsclient.AskQuestionOption{{ID: "A", Text: "SQLite WAL"}, {ID: "B", Text: "JSON flat file"}},
				}},
			},
		},
		goalGateReplies: map[int]string{
			1: `{"verdict":"CONTINUE","reply_to_agent":"Add tests","assessment":"Missing tests"}`,
			2: `{"verdict":"ACCEPT","assessment":"Verified complete"}`,
		},
	}
	supStrict := NewSupervisor(lsStrict, testCoordSpec(4), "run-strict", "pipe-strict", "Ship safely", nil, nil)
	supStrict.SetPollInterval(10 * time.Millisecond)
	supStrict.SetJevRunner(r)
	supReq(t, supStrict.JevRunner() == r, "expected JevRunner getter to return attached runner")

	res, err := supStrict.RunNodeToGoal(context.Background(), NodeExecRequest{
		RunID: "run-strict", PipelineName: "pipe-strict", NodeConvID: "conv-node",
		Node:   schema.NodeSpec{ID: "n_strict", Name: "Strict Node", PermissionPolicy: schema.PermissionPolicyStrict, TimeoutSeconds: 10},
		Prompt: "Run strict", ModelEnum: "MODEL_GEMINI_FLASH",
		Goal: "Safe read-only analysis", Acceptance: "Tests pass",
	})
	supReq(t, err == nil && res.Outcome == nex.TaskAccepted && res.Turns == 2, "res=%+v err=%v", res, err)
	supReq(t, res.PermissionsSolved == 2 && res.QuestionsAnswered == 1, "res=%+v", res)
	supReq(t, len(lsStrict.handledPerms) == 2 && lsStrict.handledPerms[0] && !lsStrict.handledPerms[1], "perms=%v", lsStrict.handledPerms)

	// 2) bounded_research policy: non-destructive -> allow_conversation; destructive -> deny
	lsBounded := &scenarioLS{
		permSteps: []lsclient.WaitingStep{
			{ConversationID: "conv-node", TrajectoryID: "traj-node", StepIndex: 1, Kind: "permission", PermissionSpec: map[string]any{"command": "go test ./internal/coordinator"}},
			{ConversationID: "conv-node", TrajectoryID: "traj-node", StepIndex: 2, Kind: "permission", PermissionSpec: map[string]any{"command": "rm -rf /tmp/oops"}},
		},
	}
	supBounded := NewSupervisor(lsBounded, testCoordSpec(2), "run-bounded", "pipe-bounded", "Research", nil, nil)
	supBounded.SetPollInterval(10 * time.Millisecond)
	supBounded.SetJevRunner(r)
	resB, err := supBounded.RunNodeToGoal(context.Background(), NodeExecRequest{
		RunID: "run-bounded", PipelineName: "pipe-bounded", NodeConvID: "conv-node",
		Node:   schema.NodeSpec{ID: "n_bounded", Name: "Bounded Node", PermissionPolicy: schema.PermissionPolicyBoundedResearch, TimeoutSeconds: 10, SkipGoalGate: true},
		Prompt: "Run bounded", ModelEnum: "MODEL_GEMINI_FLASH",
	})
	supReq(t, err == nil && resB.PermissionsSolved == 2, "resB=%+v err=%v", resB, err)
	supReq(t, len(lsBounded.handledPerms) == 2 && lsBounded.handledPerms[0] && !lsBounded.handledPerms[1], "bounded perms=%v", lsBounded.handledPerms)

	// 3) yolo policy: perm_triage MUST NOT fire for yolo!
	lsYolo := &scenarioLS{
		permSteps: []lsclient.WaitingStep{
			{ConversationID: "conv-node", TrajectoryID: "traj-node", StepIndex: 1, Kind: "permission", PermissionSpec: map[string]any{"command": "echo hi"}},
		},
	}
	supYolo := NewSupervisor(lsYolo, testCoordSpec(1), "run-yolo", "pipe-yolo", "Fast", nil, nil)
	supYolo.SetPollInterval(10 * time.Millisecond)
	supYolo.SetJevRunner(r)
	resY, err := supYolo.RunNodeToGoal(context.Background(), NodeExecRequest{
		RunID: "run-yolo", PipelineName: "pipe-yolo", NodeConvID: "conv-node",
		Node:   schema.NodeSpec{ID: "n_yolo", Name: "Yolo Node", PermissionPolicy: schema.PermissionPolicyYOLO, TimeoutSeconds: 10, SkipGoalGate: true},
		Prompt: "Run yolo", ModelEnum: "MODEL_GEMINI_FLASH",
	})
	supReq(t, err == nil && resY.PermissionsSolved == 1, "resY=%+v err=%v", resY, err)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	supReq(t, r.Flush(ctx) == nil, "Flush failed")

	evals, err := r.Store().ListJoinedEvaluations(ctx, decisions.ScorecardFilter{})
	supReq(t, err == nil, "ListJoinedEvaluations: %v", err)

	counts := map[string]int{}
	permTargets := map[string]bool{}
	goalVerdicts := map[string]bool{}
	var askOutcome string
	for _, ev := range evals {
		counts[ev.Observation.Hook]++
		supReq(t, ev.Outcome != nil, "missing Outcome correlation for %s (%s)", ev.Observation.DecisionID, ev.Observation.Hook)
		supReq(t, strings.Contains(ev.Outcome.Notes, "live_latency_ms="), "expected live_latency_ms in Notes, got %q", ev.Outcome.Notes)
		supReq(t, ev.Outcome.OutcomeSuccess != nil && *ev.Outcome.OutcomeSuccess, "expected OutcomeSuccess=true, got %+v", ev.Outcome)
		switch ev.Observation.Hook {
		case decisions.HookPermTriage:
			permTargets[ev.Outcome.ActualLabel] = true
			supReq(t, ev.Outcome.BaselineLabel == ev.Outcome.ActualLabel, "perm baseline/actual mismatch: %+v", ev.Outcome)
		case decisions.HookAskQuestion:
			askOutcome = ev.Outcome.ActualLabel
			supReq(t, ev.Outcome.BaselineLabel == "A" && ev.Outcome.ActualLabel == "A", "ask outcome=%+v", ev.Outcome)
		case decisions.HookGoalGate:
			goalVerdicts[ev.Outcome.ActualLabel] = true
			supReq(t, ev.Outcome.BaselineLabel == ev.Outcome.ActualLabel, "goal_gate baseline/actual mismatch: %+v", ev.Outcome)
		}
	}

	supReq(t, counts[decisions.HookPermTriage] == 4, "expected 4 perm_triage evals (2 strict + 2 bounded_research, 0 yolo), got %d (counts=%v)", counts[decisions.HookPermTriage], counts)
	supReq(t, counts[decisions.HookAskQuestion] == 1 && askOutcome == "A", "expected 1 ask_question=A, got count=%d label=%q", counts[decisions.HookAskQuestion], askOutcome)
	supReq(t, counts[decisions.HookGoalGate] == 2, "expected 2 goal_gate evals, got %d", counts[decisions.HookGoalGate])
	supReq(t, permTargets["allow_once"] && permTargets["allow_conversation"] && permTargets["deny"], "permTargets=%v", permTargets)
	supReq(t, goalVerdicts["CONTINUE"] && goalVerdicts["ACCEPT"], "goalVerdicts=%v", goalVerdicts)

	// Verify 100% agreement across all 3 surfaces in Scorecard.
	for _, hook := range []string{decisions.HookPermTriage, decisions.HookAskQuestion, decisions.HookGoalGate} {
		sc, err := r.Scorecard(ctx, decisions.ScorecardFilter{Hook: hook})
		supReq(t, err == nil && sc.AgreementPct == 100 && sc.OutcomeAccuracyPct == 100, "hook=%s scorecard=%+v err=%v", hook, sc, err)
	}
	mu.Lock()
	supReq(t, seenHooks[decisions.HookPermTriage] == 4 && seenHooks[decisions.HookAskQuestion] == 1 && seenHooks[decisions.HookGoalGate] == 2, "seenHooks=%v", seenHooks)
	mu.Unlock()
}

func TestSupervisor_JevShadow_ZeroImpactOnHangErrorsAndClosedRunner(t *testing.T) {
	// 1) Hanging transport + queue saturation: RunNodeToGoal must finish rapidly without blocking or altering live outcomes.
	releaseHang := make(chan struct{})
	var closeHangOnce sync.Once
	cleanupHang := func() {
		closeHangOnce.Do(func() { close(releaseHang) })
	}
	t.Cleanup(cleanupHang)

	hangingTr := &mockJevTransport{
		fn: func(ctx context.Context, _ decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			select {
			case <-releaseHang:
				return decisions.CreateDecisionResponse{}, errors.New("released")
			case <-ctx.Done():
				return decisions.CreateDecisionResponse{}, ctx.Err()
			}
		},
	}
	hangCfg := decisions.DefaultConfig(t.TempDir())
	hangCfg.Mode = decisions.ModeShadow
	hangCfg.Transport = hangingTr
	hangCfg.MaxQPS = -1
	hangRunner, err := decisions.NewShadowRunner(hangCfg)
	supReq(t, err == nil, "NewShadowRunner hang: %v", err)
	t.Cleanup(func() {
		cleanupHang()
		_ = hangRunner.Close()
	})

	// Saturate all 4 workers + 128 queue capacity so Supervisor hits drop-newest immediately!
	dummySpec := decisions.BuildPermTriagePrompt(decisions.PermTriageInput{Policy: "strict", Command: "ls"})
	for i := 0; i < decisions.DefaultMaxConcurrency+decisions.DefaultQueueCap; i++ {
		_ = hangRunner.SubmitPrompt(dummySpec, decisions.ShadowMeta{})
	}

	lsHang := &scenarioLS{
		permSteps: []lsclient.WaitingStep{
			{ConversationID: "conv-node", TrajectoryID: "traj-node", StepIndex: 1, Kind: "permission", PermissionSpec: map[string]any{"command": "ls -la"}},
		},
		askSteps: []lsclient.WaitingStep{
			{
				ConversationID: "conv-swarm-worker", TrajectoryID: "traj-worker", StepIndex: 2, Kind: "ask_question",
				Questions: []lsclient.AskQuestionEntry{{
					Question: "Proceed with option B?",
					Options:  []lsclient.AskQuestionOption{{ID: "A", Text: "Alpha"}, {ID: "B", Text: "Beta"}},
				}},
			},
		},
		askReply: `{"answers":[{"question_index":0,"selected_option_ids":["B"]}]}`,
		goalGateReplies: map[int]string{
			1: `{"verdict":"ACCEPT","assessment":"Live coordinator accepted despite hanging Jev"}`,
		},
	}
	supHang := NewSupervisor(lsHang, testCoordSpec(2), "run-hang", "pipe-hang", "Survive hang", nil, nil)
	supHang.SetPollInterval(10 * time.Millisecond)
	supHang.SetJevRunner(hangRunner)

	start := time.Now()
	resHang, err := supHang.RunNodeToGoal(context.Background(), NodeExecRequest{
		RunID: "run-hang", PipelineName: "pipe-hang", NodeConvID: "conv-node",
		Node:   schema.NodeSpec{ID: "n_hang", Name: "Hang Node", PermissionPolicy: schema.PermissionPolicyStrict, TimeoutSeconds: 5},
		Prompt: "go", ModelEnum: "MODEL_GEMINI_FLASH",
	})
	elapsed := time.Since(start)
	supReq(t, err == nil && resHang.Outcome == nex.TaskAccepted && resHang.PermissionsSolved == 1 && resHang.QuestionsAnswered == 1, "resHang=%+v err=%v", resHang, err)
	supReq(t, elapsed < 1500*time.Millisecond, "Supervisor blocked on hanging Jev transport: elapsed=%v", elapsed)
	supReq(t, len(lsHang.answeredQuestions) == 1 && lsHang.answeredQuestions[0].SelectedOptionIDs[0] == "B", "answers=%+v", lsHang.answeredQuestions)

	// 2) Transport erroring on every call: live outcomes unaffected, outcomes still persisted.
	errRunner := newTestShadowRunner(t, &mockJevTransport{
		fn: func(context.Context, decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			return decisions.CreateDecisionResponse{}, errors.New("simulated gateway 503 error")
		},
	})
	lsErr := &scenarioLS{
		permSteps: []lsclient.WaitingStep{
			{ConversationID: "conv-node", TrajectoryID: "traj-node", StepIndex: 1, Kind: "permission", PermissionSpec: map[string]any{"command": "git status"}},
		},
		goalGateReplies: map[int]string{
			1: `{"verdict":"REJECT","assessment":"Deliberate live reject"}`,
		},
	}
	supErr := NewSupervisor(lsErr, testCoordSpec(2), "run-err", "pipe-err", "Verify err isolation", nil, nil)
	supErr.SetPollInterval(10 * time.Millisecond)
	supErr.SetJevRunner(errRunner)

	resErr, err := supErr.RunNodeToGoal(context.Background(), NodeExecRequest{
		RunID: "run-err", PipelineName: "pipe-err", NodeConvID: "conv-node",
		Node:   schema.NodeSpec{ID: "n_err", Name: "Err Node", PermissionPolicy: schema.PermissionPolicyStrict, TimeoutSeconds: 5},
		Prompt: "go", ModelEnum: "MODEL_GEMINI_FLASH",
	})
	supReq(t, err == nil && resErr.Outcome == nex.TaskRejected && resErr.PermissionsSolved == 1, "resErr=%+v err=%v", resErr, err)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	supReq(t, errRunner.Flush(ctx) == nil, "errRunner.Flush failed")
	evals, err := errRunner.Store().ListJoinedEvaluations(ctx, decisions.ScorecardFilter{})
	supReq(t, err == nil && len(evals) == 2, "expected 2 error-mode evals, got %d err=%v", len(evals), err)
	for _, ev := range evals {
		supReq(t, strings.Contains(ev.Observation.ErrorText, "simulated gateway 503 error"), "missing ErrorText: %+v", ev.Observation)
		supReq(t, ev.Outcome != nil && ev.Outcome.ActualLabel != "", "expected live outcome persisted despite transport error: %+v", ev.Outcome)
	}

	// 3) Nil Supervisor & closed runner safety + concurrent SetJevRunner race freedom.
	var nilSup *Supervisor
	nilSup.SetJevRunner(errRunner)
	supReq(t, nilSup.JevRunner() == nil, "nil Supervisor should return nil JevRunner")

	closedRunner := newTestShadowRunner(t, &mockJevTransport{
		fn: func(context.Context, decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			return decisions.CreateDecisionResponse{}, nil
		},
	})
	supReq(t, closedRunner.Close() == nil, "Close failed")

	var stopSet atomic.Bool
	var setWG sync.WaitGroup
	setWG.Add(1)
	go func() {
		defer setWG.Done()
		for !stopSet.Load() {
			supErr.SetJevRunner(closedRunner)
			_ = supErr.JevRunner()
			supErr.SetJevRunner(nil)
		}
	}()

	// Trigger ask_question + goal_gate while SetJevRunner toggles concurrently and verify safe no-op.
	resClosed := supErr.answerQuestions(context.Background(), NodeExecRequest{RunID: "run-closed", Node: schema.NodeSpec{ID: "n_c"}}, lsclient.WaitingStep{
		StepIndex: 7,
		Questions: []lsclient.AskQuestionEntry{{Question: "Open-ended?", Options: nil}},
	})
	stopSet.Store(true)
	setWG.Wait()
	supReq(t, len(resClosed) == 1 && resClosed[0].WriteInResponse != "", "expected fallback answer on closed runner: %+v", resClosed)
}

func TestSupervisor_JevAskQuestionOpenEndedAndFallbackOutcomeRecording(t *testing.T) {
	tr := &mockJevTransport{
		fn: func(_ context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			if req.Questions["selected_option"].Choice != nil {
				return decisions.CreateDecisionResponse{
					Answers: map[string]decisions.Answer{
						"selected_option": {
							Confidence:    0.89,
							Applicability: 1.0,
							Choice:        &decisions.ChoiceAnswer{Choice: "clarify_with_goal_context", Probabilities: map[string]float64{"clarify_with_goal_context": 0.89}},
						},
					},
				}, nil
			}
			return decisions.CreateDecisionResponse{
				Answers: map[string]decisions.Answer{
					"verdict": {
						Confidence:    0.88,
						Applicability: 1.0,
						Choice:        &decisions.ChoiceAnswer{Choice: "ACCEPT", Probabilities: map[string]float64{"ACCEPT": 0.88}},
					},
				},
			}, nil
		},
	}
	r := newTestShadowRunner(t, tr)

	// Open-ended ask_question answered by coordinator write-in -> "clarify_with_goal_context".
	lsOpen := &scenarioLS{
		askSteps: []lsclient.WaitingStep{{ConversationID: "conv-w", TrajectoryID: "traj-w", StepIndex: 1, Kind: "ask_question"}},
		askReply: `{"answers":[{"question_index":0,"write_in_response":"Use strict WAL mode"}],"rationale":"Matches goal"}`,
	}
	supOpen := NewSupervisor(lsOpen, testCoordSpec(1), "run-open", "pipe-open", "Open goal", nil, nil)
	supOpen.SetJevRunner(r)
	ans := supOpen.answerQuestions(context.Background(), NodeExecRequest{
		RunID: "run-open", PipelineName: "pipe-open", Node: schema.NodeSpec{ID: "n_open", Name: "Open"},
	}, lsclient.WaitingStep{
		ConversationID: "conv-w", StepIndex: 1,
		Questions: []lsclient.AskQuestionEntry{{Question: "Which mode should I use?"}},
	})
	supReq(t, len(ans) == 1 && ans[0].WriteInResponse == "Use strict WAL mode", "ans=%+v", ans)

	// Coordinator error during ask_question and goal_gate -> records OutcomeSuccess=false & fallback label.
	lsCoordErr := &scenarioLS{
		askSteps: []lsclient.WaitingStep{{ConversationID: "conv-w2", TrajectoryID: "traj-w2", StepIndex: 2, Kind: "ask_question"}},
		coordErr: errors.New("coordinator RPC timeout"),
	}
	supFail := NewSupervisor(lsCoordErr, testCoordSpec(1), "run-fail", "pipe-fail", "Fail goal", nil, nil)
	supFail.SetJevRunner(r)
	ansFail := supFail.answerQuestions(context.Background(), NodeExecRequest{
		RunID: "run-fail", PipelineName: "pipe-fail", Node: schema.NodeSpec{ID: "n_fail", Name: "Fail"},
	}, lsclient.WaitingStep{
		ConversationID: "conv-w2", StepIndex: 2,
		Questions: []lsclient.AskQuestionEntry{{
			Question: "Pick fallback?",
			Options:  []lsclient.AskQuestionOption{{ID: "A", Text: "First"}, {ID: "B", Text: "Second"}},
		}},
	})
	supReq(t, len(ansFail) == 1 && len(ansFail[0].SelectedOptionIDs) == 1 && ansFail[0].SelectedOptionIDs[0] == "A", "ansFail=%+v", ansFail)

	_, ggErr := supFail.judgeGoalGate(context.Background(), NodeExecRequest{
		RunID: "run-fail", PipelineName: "pipe-fail", Node: schema.NodeSpec{ID: "n_fail", Name: "Fail"},
	}, 1, 3, "partial output")
	supReq(t, ggErr != nil, "expected coordinator error from judgeGoalGate")

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	supReq(t, r.Flush(ctx) == nil, "Flush failed")

	evals, err := r.Store().ListJoinedEvaluations(ctx, decisions.ScorecardFilter{})
	supReq(t, err == nil && len(evals) == 3, "expected 3 evals, got %d err=%v", len(evals), err)

	var sawOpen, sawAskErr, sawGoalErr bool
	for _, ev := range evals {
		supReq(t, ev.Outcome != nil && ev.Outcome.OutcomeSuccess != nil, "missing OutcomeSuccess on %+v", ev)
		switch {
		case ev.Observation.Hook == decisions.HookAskQuestion && ev.Observation.NodeID == "n_open":
			sawOpen = true
			supReq(t, *ev.Outcome.OutcomeSuccess && ev.Outcome.ActualLabel == "clarify_with_goal_context", "open outcome=%+v", ev.Outcome)
		case ev.Observation.Hook == decisions.HookAskQuestion && ev.Observation.NodeID == "n_fail":
			sawAskErr = true
			supReq(t, !*ev.Outcome.OutcomeSuccess && ev.Outcome.ActualLabel == "A" && strings.Contains(ev.Outcome.Notes, "source=fallback_error"), "askErr outcome=%+v", ev.Outcome)
		case ev.Observation.Hook == decisions.HookGoalGate && ev.Observation.NodeID == "n_fail":
			sawGoalErr = true
			supReq(t, !*ev.Outcome.OutcomeSuccess && strings.Contains(ev.Outcome.Notes, "live_latency_ms="), "goalErr outcome=%+v", ev.Outcome)
		}
	}
	supReq(t, sawOpen && sawAskErr && sawGoalErr, "missing cases: open=%v askErr=%v goalErr=%v", sawOpen, sawAskErr, sawGoalErr)
}
