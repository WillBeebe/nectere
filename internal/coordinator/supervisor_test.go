package coordinator

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nexum/v3/nex"
)

type fakeLS struct {
	mu                 sync.Mutex
	nextID             int
	coordID            string
	nodeTurn           int
	childWorkerWaiting bool
	permissionWaiting  bool
	answeredQuestions  []lsclient.AskQuestionEntry
	permissionAllowed  []bool
	nodePrompts        []string
	unblockCh          chan struct{}
}

func (f *fakeLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) { return nil, nil }
func (f *fakeLS) ResolveModel(_ context.Context, q string) (lsclient.ResolvedModel, error) {
	return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_4_HYDROGEN_HIGH", Label: q}, nil
}
func (f *fakeLS) StartCascade(_ context.Context, p lsclient.StartCascadeParams) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextID++
	id := "conv-coord"
	if p.AgentName == "dag-coordinator" {
		f.coordID = id
	} else {
		id = "conv-node"
	}
	return id, nil
}
func (f *fakeLS) SendUserCascadeMessage(_ context.Context, p lsclient.SendMessageParams) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if p.CascadeID != f.coordID {
		f.nodeTurn++
		f.nodePrompts = append(f.nodePrompts, p.Prompt)
		if f.nodeTurn == 1 {
			f.childWorkerWaiting = true
			f.permissionWaiting = true
			f.unblockCh = make(chan struct{})
		}
	}
	return nil
}
func (f *fakeLS) WaitForConversationFullyIdle(ctx context.Context, cid string, _ bool) (bool, error) {
	f.mu.Lock()
	isNode := cid != f.coordID
	turn := f.nodeTurn
	ch := f.unblockCh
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
	out := map[string]lsclient.TrajectorySummary{
		"conv-node": {CascadeID: "conv-node", TrajectoryID: "traj-node", Status: "CASCADE_RUN_STATUS_RUNNING"},
	}
	if f.permissionWaiting {
		out["conv-node"] = lsclient.TrajectorySummary{
			CascadeID:    "conv-node",
			TrajectoryID: "traj-node",
			WaitingSteps: []lsclient.WaitingStep{{
				ConversationID: "conv-node",
				TrajectoryID:   "traj-node",
				StepIndex:      2,
				Kind:           "permission",
				PermissionSpec: map[string]any{"command": "cs --tool_tag=ANTIGRAVITY foo"},
			}},
		}
	}
	if f.childWorkerWaiting {
		out["conv-swarm-worker-1"] = lsclient.TrajectorySummary{
			CascadeID:            "conv-swarm-worker-1",
			TrajectoryID:         "traj-worker-1",
			ParentConversationID: "conv-node",
			WaitingSteps: []lsclient.WaitingStep{{
				ConversationID: "conv-swarm-worker-1",
				TrajectoryID:   "traj-worker-1",
				StepIndex:      4,
				Kind:           "ask_question",
				Questions: []lsclient.AskQuestionEntry{{
					Question: "Include Q4 pricing projections?",
					Options: []lsclient.AskQuestionOption{
						{ID: "A", Text: "Yes, include Q4 projections"},
						{ID: "B", Text: "No, Q3 only"},
					},
				}},
			}},
		}
	}
	return out, nil
}
func (f *fakeLS) GetCascadeTrajectory(_ context.Context, cid string) (*lsclient.TrajectorySnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if cid == f.coordID {
		// Coordinator either answers ask_question or judges Goal-Gate.
		if f.childWorkerWaiting {
			return &lsclient.TrajectorySnapshot{
				CascadeID: cid,
				LastReply: `{"answers":[{"question_index":0,"selected_option_ids":["A"],"write_in_response":"Include Q4"}],"rationale":"Matches goal"}`,
			}, nil
		}
		if f.nodeTurn == 1 {
			return &lsclient.TrajectorySnapshot{
				CascadeID: cid,
				LastReply: `{"verdict":"CONTINUE","reply_to_agent":"Go ahead and include the risk matrix and finalize the brief now.","assessment":"Agent stopped to ask a follow-up question"}`,
			}, nil
		}
		return &lsclient.TrajectorySnapshot{
			CascadeID: cid,
			LastReply: `{"verdict":"ACCEPT","assessment":"Goal and acceptance criteria completely met"}`,
		}, nil
	}
	if f.nodeTurn == 1 {
		return &lsclient.TrajectorySnapshot{
			CascadeID: cid,
			StepCount: 5,
			LastReply: "I gathered the findings. Would you like me to also add a risk matrix?",
		}, nil
	}
	return &lsclient.TrajectorySnapshot{
		CascadeID: cid,
		StepCount: 9,
		LastReply: "## Executive Summary\nComplete brief with risk matrix.",
	}, nil
}
func (f *fakeLS) HandleAskQuestion(_ context.Context, _ string, _ string, _ uint32, responses []lsclient.AskQuestionEntry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.answeredQuestions = append(f.answeredQuestions, responses...)
	f.childWorkerWaiting = false
	if !f.permissionWaiting && f.unblockCh != nil {
		close(f.unblockCh)
		f.unblockCh = nil
	}
	return nil
}
func (f *fakeLS) HandlePermission(_ context.Context, _ string, _ string, _ uint32, allow bool, _ string, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.permissionAllowed = append(f.permissionAllowed, allow)
	f.permissionWaiting = false
	if !f.childWorkerWaiting && f.unblockCh != nil {
		close(f.unblockCh)
		f.unblockCh = nil
	}
	return nil
}
func (f *fakeLS) CancelCascadeInvocation(context.Context, string, bool) error { return nil }

func TestSupervisor_ZeroHITLInterceptsSwarmWorkerAndSteersToGoal(t *testing.T) {
	ls := &fakeLS{}
	var events []Event
	var evMu sync.Mutex

	sup := NewSupervisor(ls, schema.CoordinatorSpec{
		Agent:              "dag-coordinator",
		Model:              "Gemini 4 Hydrogen (High)",
		MaxTurnsPerNode:    4,
		MaxQuestionAnswers: 5,
		PermissionPolicy:   schema.PermissionPolicyYOLO,
		OnBudgetExhausted:  schema.BudgetPolicyIncomplete,
	}, "run-1", "test-pipe", "Produce complete brief", nil, func(ev Event) {
		evMu.Lock()
		events = append(events, ev)
		evMu.Unlock()
	})
	sup.SetPollInterval(15 * time.Millisecond)

	res, err := sup.RunNodeToGoal(context.Background(), NodeExecRequest{
		RunID:        "run-1",
		PipelineName: "test-pipe",
		Node: schema.NodeSpec{
			ID:               "swarm_research",
			Name:             "Swarm Research",
			PermissionPolicy: schema.PermissionPolicyYOLO,
			TimeoutSeconds:   10,
		},
		NodeConvID:     "conv-node",
		Prompt:         "Research AI strategy",
		ModelEnum:      "MODEL_GEMINI_4_NEON_XHIGH",
		Goal:           "Deliver complete brief with risk matrix",
		Acceptance:     "Includes Executive Summary and risk matrix",
		IsInitialSwarm: true,
	})
	if err != nil {
		t.Fatalf("RunNodeToGoal failed: %v", err)
	}
	if res.Outcome != nex.TaskAccepted {
		t.Fatalf("expected TaskAccepted, got %s", res.Outcome)
	}
	if res.Turns != 2 {
		t.Fatalf("expected 2 turns (initial + coordinator steer), got %d", res.Turns)
	}
	if res.QuestionsAnswered != 1 || res.PermissionsSolved != 1 {
		t.Fatalf("expected 1 question + 1 permission solved, got q=%d p=%d", res.QuestionsAnswered, res.PermissionsSolved)
	}
	if !strings.Contains(res.Output, "risk matrix") {
		t.Fatalf("expected steered final output, got %q", res.Output)
	}
	if len(ls.answeredQuestions) != 1 || len(ls.answeredQuestions[0].SelectedOptionIDs) != 1 || ls.answeredQuestions[0].SelectedOptionIDs[0] != "A" {
		t.Fatalf("unexpected answered questions: %+v", ls.answeredQuestions)
	}
	if len(ls.permissionAllowed) != 1 || !ls.permissionAllowed[0] {
		t.Fatalf("expected YOLO permission auto-allow, got %v", ls.permissionAllowed)
	}
}

func TestEvaluatePermission_Policies(t *testing.T) {
	dangerous := lsclient.WaitingStep{
		Kind:           "permission",
		PermissionSpec: map[string]any{"command": "rm -rf /tmp/foo && rm -rf /"},
	}
	if dec := EvaluatePermission(schema.PermissionPolicyYOLO, dangerous); !dec.Allow {
		t.Fatalf("expected yolo to allow, got %+v", dec)
	}
	if dec := EvaluatePermission(schema.PermissionPolicyBoundedResearch, dangerous); dec.Allow {
		t.Fatalf("expected bounded_research to deny destructive command, got %+v", dec)
	}
	if dec := EvaluatePermission(schema.PermissionPolicyStrict, dangerous); dec.Allow {
		t.Fatalf("expected strict to deny non-read command, got %+v", dec)
	}
}

type blockingQuestionLS struct {
	fakeLS
	coordWaitStarted chan struct{}
	coordWaitGate    chan struct{}
	permDone         chan struct{}
}

func (b *blockingQuestionLS) WaitForConversationFullyIdle(ctx context.Context, cid string, retErr bool) (bool, error) {
	b.mu.Lock()
	isCoord := cid == b.coordID && b.coordID != ""
	b.mu.Unlock()
	if isCoord {
		select {
		case <-b.coordWaitStarted:
		default:
			close(b.coordWaitStarted)
		}
		select {
		case <-b.coordWaitGate:
		case <-ctx.Done():
			return false, ctx.Err()
		}
		return false, nil
	}
	return b.fakeLS.WaitForConversationFullyIdle(ctx, cid, retErr)
}

func (b *blockingQuestionLS) HandlePermission(ctx context.Context, cid, trajID string, stepIdx uint32, allow bool, scope, deny string) error {
	err := b.fakeLS.HandlePermission(ctx, cid, trajID, stepIdx, allow, scope, deny)
	select {
	case <-b.permDone:
	default:
		close(b.permDone)
	}
	return err
}

func TestSupervisor_AsyncAskQuestionImmediateCheckAndNonBlockingCoordID(t *testing.T) {
	ls := &blockingQuestionLS{
		coordWaitStarted: make(chan struct{}),
		coordWaitGate:    make(chan struct{}),
		permDone:         make(chan struct{}),
	}
	sup := NewSupervisor(ls, schema.CoordinatorSpec{
		Agent:              "dag-coordinator",
		Model:              "Gemini 4 Hydrogen (High)",
		MaxTurnsPerNode:    1,
		MaxQuestionAnswers: 5,
		PermissionPolicy:   schema.PermissionPolicyYOLO,
		OnBudgetExhausted:  schema.BudgetPolicyIncomplete,
	}, "run-async", "test-pipe", "goal", nil, nil)
	// Very long poll interval proves the immediate post-send checkOnce() runs without waiting for ticker.
	sup.SetPollInterval(10 * time.Second)

	done := make(chan struct{})
	var res NodeExecResult
	var runErr error
	go func() {
		defer close(done)
		res, runErr = sup.RunNodeToGoal(context.Background(), NodeExecRequest{
			RunID:        "run-async",
			PipelineName: "test-pipe",
			Node: schema.NodeSpec{
				ID:               "n1",
				Name:             "Node 1",
				PermissionPolicy: schema.PermissionPolicyYOLO,
				TimeoutSeconds:   10,
				SkipGoalGate:     true,
			},
			NodeConvID: "conv-node",
			Prompt:     "go",
			ModelEnum:  "MODEL_GEMINI_4_NEON_HIGH",
		})
	}()

	// 1. Both immediate permission AND ask_question start right away (well before 10s pollInterval).
	select {
	case <-ls.coordWaitStarted:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for immediate checkOnce to start ask_question coordinator query")
	}

	// 2. Permission on sibling step MUST resolve while ask_question is still blocked in WaitForConversationFullyIdle!
	select {
	case <-ls.permDone:
	case <-time.After(2 * time.Second):
		t.Fatalf("sibling permission was blocked by slow ask_question")
	}

	// 3. CoordinatorConversationID MUST NOT block while queryCoordinator is inside WaitForConversationFullyIdle!
	idCh := make(chan string, 1)
	go func() {
		idCh <- sup.CoordinatorConversationID()
	}()
	select {
	case cid := <-idCh:
		if cid != "conv-coord" {
			t.Fatalf("expected conv-coord, got %q", cid)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("CoordinatorConversationID blocked while s.mu should not be held across WaitForConversationFullyIdle")
	}

	// Unblock coordinator wait and verify clean completion.
	close(ls.coordWaitGate)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("RunNodeToGoal did not finish after unblocking coordinator")
	}
	if runErr != nil {
		t.Fatalf("RunNodeToGoal error: %v", runErr)
	}
	if res.PermissionsSolved != 1 || res.QuestionsAnswered != 1 {
		t.Fatalf("expected 1 permission and 1 question solved, got p=%d q=%d", res.PermissionsSolved, res.QuestionsAnswered)
	}
}
