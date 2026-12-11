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

func supReq(t *testing.T, ok bool, msg string, args ...any) {
	t.Helper()
	if !ok {
		t.Fatalf(msg, args...)
	}
}

func testCoordSpec(maxTurns int) schema.CoordinatorSpec {
	return schema.CoordinatorSpec{
		Agent: "dag-coordinator", Model: "Gemini 4 Hydrogen (High)",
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
	return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_4_HYDROGEN_HIGH", Label: q}, nil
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
		Prompt: "Research AI strategy", ModelEnum: "MODEL_GEMINI_4_NEON_XHIGH",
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
			Prompt: "go", ModelEnum: "MODEL_GEMINI_4_NEON_HIGH",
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
