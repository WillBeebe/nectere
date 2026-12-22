package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func engReq(t *testing.T, ok bool, msg string, args ...any) {
	t.Helper()
	if !ok {
		t.Fatalf(msg, args...)
	}
}

type mockLS struct {
	mu               sync.Mutex
	seq              int
	models           []lsclient.ModelInfo
	modelsErr        error
	resolveCalls     []string
	convAgents       map[string]string
	convForked       map[string]string
	sentMessages     []lsclient.SendMessageParams
	replies          map[string]string
	failFirstAttempt bool
	attemptCount     int
	force429OnSend   error
	onSend           func(lsclient.SendMessageParams)
}

func newMockLS(models ...lsclient.ModelInfo) *mockLS {
	return &mockLS{
		models:     models,
		convAgents: make(map[string]string),
		convForked: make(map[string]string),
		replies:    make(map[string]string),
	}
}

func (m *mockLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.modelsErr != nil {
		return nil, m.modelsErr
	}
	return append([]lsclient.ModelInfo(nil), m.models...), nil
}
func (m *mockLS) ResolveModel(_ context.Context, q string) (lsclient.ResolvedModel, error) {
	m.mu.Lock()
	m.resolveCalls = append(m.resolveCalls, q)
	m.mu.Unlock()
	if cEnum, cLabel, _, _, ok := swarm.CanonicalModelSpec(q); ok {
		return lsclient.ResolvedModel{Enum: cEnum, Label: cLabel}, nil
	}
	low := strings.ToLower(q)
	switch {
	case strings.Contains(low, "pro-max"), strings.Contains(low, "pro max"), strings.Contains(low, "pro-next"), strings.Contains(low, "pro next"):
		return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO_MAX", Label: "Gemini Pro Max"}, nil
	case strings.Contains(low, "opus"):
		return lsclient.ResolvedModel{Enum: "MODEL_CLAUDE_OPUS_HIGH", Label: "Claude Opus (High)"}, nil
	case strings.Contains(low, "lite"):
		return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_FLASH_LITE", Label: "Gemini Flash Lite"}, nil
	case strings.Contains(low, "flash"):
		return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_FLASH", Label: "Gemini Flash"}, nil
	default:
		return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO", Label: "Gemini Pro"}, nil
	}
}
func (m *mockLS) StartCascade(_ context.Context, p lsclient.StartCascadeParams) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.seq++
	cid := fmt.Sprintf("conv-%d-%s", m.seq, p.AgentName)
	m.convAgents[cid] = p.AgentName
	if p.ForkFromID != "" {
		m.convForked[cid] = p.ForkFromID
	}
	return cid, nil
}
func (m *mockLS) SendUserCascadeMessage(_ context.Context, p lsclient.SendMessageParams) error {
	m.mu.Lock()
	m.sentMessages = append(m.sentMessages, p)
	if m.force429OnSend != nil {
		err := m.force429OnSend
		m.force429OnSend = nil
		m.mu.Unlock()
		return err
	}
	agent, cb := m.convAgents[p.CascadeID], m.onSend
	switch {
	case agent == "dag-coordinator":
		m.replies[p.CascadeID] = `{"verdict":"ACCEPT","assessment":"Verified"}`
		m.mu.Unlock()
		return nil
	case m.failFirstAttempt && m.attemptCount == 0:
		m.attemptCount++
		m.mu.Unlock()
		return errors.New("simulated transient failure on attempt 0")
	case strings.Contains(p.Prompt, "ACCORD_VOTE"):
		m.replies[p.CascadeID] = "ACCORD_VOTE: approve\nAll claims verified."
		m.mu.Unlock()
		return nil
	default:
		m.attemptCount++
		m.replies[p.CascadeID] = fmt.Sprintf("ok:%s on model %s", p.CascadeID, p.PlanModel)
	}
	m.mu.Unlock()
	if cb != nil {
		cb(p)
	}
	return nil
}
func (m *mockLS) WaitForConversationFullyIdle(context.Context, string, bool) (bool, error) {
	return false, nil
}
func (m *mockLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return map[string]lsclient.TrajectorySummary{}, nil
}
func (m *mockLS) GetCascadeTrajectory(_ context.Context, cid string) (*lsclient.TrajectorySnapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return &lsclient.TrajectorySnapshot{CascadeID: cid, StepCount: 4, LastReply: m.replies[cid]}, nil
}
func (m *mockLS) HandleAskQuestion(context.Context, string, string, uint32, []lsclient.AskQuestionEntry) error {
	return nil
}
func (m *mockLS) HandlePermission(context.Context, string, string, uint32, bool, string, string) error {
	return nil
}
func (m *mockLS) CancelCascadeInvocation(context.Context, string, bool) error { return nil }

func (m *mockLS) countCoordinatorCalls() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, msg := range m.sentMessages {
		if m.convAgents[msg.CascadeID] == "dag-coordinator" {
			n++
		}
	}
	return n
}

func newTestEngineMgr(t *testing.T, ls *mockLS, withSwarm bool) (*Manager, *swarm.Manager) {
	t.Helper()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir)
	engReq(t, err == nil, "NewManager: %v", err)
	mgr.SetPollInterval(10 * time.Millisecond)
	if !withSwarm {
		t.Cleanup(mgr.WaitAll)
		return mgr, nil
	}
	sm, err := swarm.NewManager(ls, dir, dir, nil)
	engReq(t, err == nil, "swarm.NewManager: %v", err)
	t.Cleanup(func() { mgr.WaitAll(); sm.Close() })
	sm.SetTimingForTests(15*time.Millisecond, 10*time.Millisecond)
	mgr.SetSwarmManager(sm)
	return mgr, sm
}

func runTestYAML(t *testing.T, mgr *Manager, rawYAML string, inputs map[string]string) *RunState {
	t.Helper()
	plan, err := schema.ParseAndValidate([]byte(rawYAML), "")
	engReq(t, err == nil, "ParseAndValidate: %v", err)
	st, err := mgr.StartRun(context.Background(), plan, inputs, nil)
	engReq(t, err == nil, "StartRun: %v", err)
	mgr.WaitAll()
	final, ok := mgr.GetRun(st.RunID)
	engReq(t, ok, "GetRun missing %s", st.RunID)
	return final
}

func TestManager_SwarmThenContinueModelSwitch(t *testing.T) {
	ls := newMockLS()
	mgr, _ := newTestEngineMgr(t, ls, false)
	final := runTestYAML(t, mgr, `
version: 1
name: pro-max-swarm-to-pro-continue
inputs:
  topic:
    required: true
nodes:
  - id: swarm_step
    agent: swarm-researcher
    model: Gemini Pro Max
    swarm: true
    prompt: "Swarm research on {{inputs.topic}}"
  - id: continue_step
    depends_on: [swarm_step]
    session_mode: continue_session
    session_from: swarm_step
    model: Gemini Pro
    prompt: "Continue on Pro using digest {{nodes.swarm_step.handoff_digest}}"
`, map[string]string{"topic": "PANW AI"})

	engReq(t, final.Status == RunStatusCompleted, "status=%s err=%s", final.Status, final.Error)
	n1, n2 := final.Nodes["swarm_step"], final.Nodes["continue_step"]
	engReq(t, n1.ConversationID != "" && n1.ConversationID == n2.ConversationID && n1.HandoffDigest != "" && n2.HandoffDigest != "", "n1=%+v n2=%+v", n1, n2)
	var nodeMsgs []lsclient.SendMessageParams
	for _, msg := range ls.sentMessages {
		if msg.CascadeID == n1.ConversationID {
			nodeMsgs = append(nodeMsgs, msg)
		}
	}
	engReq(t, len(nodeMsgs) == 2 && nodeMsgs[0].PlanModel == n1.ModelEnum && nodeMsgs[1].PlanModel == n2.ModelEnum && n1.ModelEnum != "" && n2.ModelEnum != "" && n1.ModelEnum != n2.ModelEnum && !nodeMsgs[0].Swarm && strings.Contains(nodeMsgs[0].Prompt, "<nectere_nexum_swarm_mode") && !nodeMsgs[1].Swarm && strings.Contains(nodeMsgs[1].Prompt, n1.HandoffDigest), "nodeMsgs=%+v", nodeMsgs)
}

func TestManager_ParallelForkWithNexumAccordGateBranching(t *testing.T) {
	ls := newMockLS()
	mgr, _ := newTestEngineMgr(t, ls, false)
	final := runTestYAML(t, mgr, `
version: 1
name: fork-accord-test
gates:
  - id: review_accord
    voters: [rev_a, rev_b]
    options: [approve, revise]
    allow_veto: true
    quorum: 2
nodes:
  - id: swarm_root
    agent: swarm-researcher
    model: Gemini Pro Max
    swarm: true
    prompt: "Initial swarm"
  - id: rev_a
    depends_on: [swarm_root]
    session_mode: fork_session
    session_from: swarm_root
    model: Gemini Pro
    prompt: "Emit ACCORD_VOTE"
  - id: rev_b
    depends_on: [swarm_root]
    session_mode: fork_session
    session_from: swarm_root
    model: Claude Opus (High)
    prompt: "Emit ACCORD_VOTE"
  - id: approved_branch
    depends_on: [rev_a, rev_b]
    gate_dependencies: [{gate: review_accord, required_phase: decided, option: approve}]
    agent: synthesizer
    model: Gemini Pro
    prompt: "Synthesize"
  - id: revise_branch
    depends_on: [rev_a, rev_b]
    gate_dependencies: [{gate: review_accord, required_phase: decided, option: revise}]
    agent: swarm-researcher
    model: Gemini Pro Max
    prompt: "Remediate"
`, nil)
	engReq(t, final.Status == RunStatusCompleted && final.Gates["review_accord"].WinningOption == "approve", "status=%s gates=%+v", final.Status, final.Gates)
	engReq(t, final.Nodes["approved_branch"].Status == NodeStatusCompleted && final.Nodes["revise_branch"].Status == NodeStatusSkipped, "branches=%+v", final.Nodes)
	rootConv := final.Nodes["swarm_root"].ConversationID
	engReq(t, ls.convForked[final.Nodes["rev_a"].ConversationID] == rootConv && ls.convForked[final.Nodes["rev_b"].ConversationID] == rootConv, "convForked=%v", ls.convForked)
}

func TestManager_VoiceAndUXPipelineEndToEnd(t *testing.T) {
	mgr, _ := newTestEngineMgr(t, newMockLS(), false)
	plan, err := schema.LoadFile("../../pipelines/voice_and_ux.yaml")
	engReq(t, err == nil && len(plan.Warnings) == 0, "LoadFile err=%v warnings=%v", err, plan.Warnings)
	st, err := mgr.StartRun(context.Background(), plan, map[string]string{"documents": "https://docs.google.com/document/d/EXAMPLE_DOC_ID/edit"}, nil)
	engReq(t, err == nil, "StartRun: %v", err)
	mgr.WaitAll()
	final, _ := mgr.GetRun(st.RunID)
	engReq(t, final.Status == RunStatusCompleted && final.NotifyStatus == "", "status=%s notify=%q", final.Status, final.NotifyStatus)
	engReq(t, final.Gates["quality_gate__accord"] != nil && final.Gates["quality_gate__accord"].WinningOption == "approve", "accord=%+v", final.Gates["quality_gate__accord"])
	engReq(t, final.Nodes["quality_gate__final_handoff"].Status == NodeStatusCompleted && final.Nodes["voice_rewrite_swarm"].SwarmMode == schema.SwarmModeNexum && final.Nodes["ux_visual_rework_swarm"].SwarmMode == schema.SwarmModeNexum, "unexpected node states")
	for _, id := range []string{"voice_incomplete_recovery", "ux_incomplete_recovery", "quality_gate__revise_polish", "quality_gate__split_polish"} {
		engReq(t, final.Nodes[id].Status == NodeStatusSkipped, "%s status=%s, want skipped", id, final.Nodes[id].Status)
	}
}

func TestManager_NexumSwarmNodeSettlement(t *testing.T) {
	ls := newMockLS()
	mgr, swarmMgr := newTestEngineMgr(t, ls, true)
	var mu sync.Mutex
	var sawDir, sawNative bool
	var createdSID string
	ls.onSend = func(p lsclient.SendMessageParams) {
		if !strings.Contains(p.Prompt, "<nectere_nexum_swarm_mode") {
			return
		}
		snap, err := swarmMgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{Title: "YAML Nexum Swarm", GoalPurpose: "Verify async settlement", CoordinatorConvID: p.CascadeID})
		if err != nil {
			t.Errorf("InitSwarm: %v", err)
			return
		}
		mu.Lock()
		sawDir, sawNative, createdSID = true, p.Swarm, snap.SwarmID
		mu.Unlock()
		_, _ = swarmMgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: p.CascadeID, Name: "worker-1", Role: swarm.RoleWorker, Brief: "Run parallel task"})
		_, _ = swarmMgr.MarkWait(snap.SwarmID, p.CascadeID, "mentions")
		go func(sid, cid string) {
			time.Sleep(60 * time.Millisecond)
			ls.mu.Lock()
			ls.replies[cid] = "Settled Nexum Swarm output"
			ls.mu.Unlock()
			_, _ = swarmMgr.FinishSwarm(sid, cid, swarm.SwarmStatusCompleted)
		}(snap.SwarmID, p.CascadeID)
	}
	final := runTestYAML(t, mgr, "version: 1\nname: nexum-swarm-settle\nnodes:\n  - id: n1\n    agent: nexum-worker\n    swarm_mode: nexum\n    prompt: \"Execute via Nexum Swarm\"\n", nil)
	mu.Lock()
	defer mu.Unlock()
	engReq(t, final.Status == RunStatusCompleted && sawDir && !sawNative && createdSID != "", "status=%s dir=%v native=%v sid=%q", final.Status, sawDir, sawNative, createdSID)
	n1 := final.Nodes["n1"]
	engReq(t, n1.NexumSwarmID == createdSID && n1.Output == "Settled Nexum Swarm output", "n1=%+v sid=%q", n1, createdSID)
}

func TestNexumSwarmDirective_Upgrades(t *testing.T) {
	dir := nexumSwarmDirective("demo-pipe", schema.NodeSpec{ID: "stage1"}, "Ship cleanly")
	engReq(t, !strings.Contains(dir, "required_witnesses") && !strings.Contains(dir, "%!"), "bad directive: %s", dir)
	for _, want := range []string{
		"`title`=\"demo-pipe / stage1\"",
		"witnesses", "start_parked: true", "nex_task_create(tasks=[...])", `annealing_mode: "balanced"`, `auto_depth_decay: true`,
		"pro", "pro-max", "opus-medium", "flash-lite -> flash -> pro -> pro-max",
		"flash", "flash-lite", "<=200 lines",
	} {
		engReq(t, strings.Contains(dir, want), "nexumSwarmDirective missing %q", want)
	}
}

func TestBrainstormSwarmTitle(t *testing.T) {
	for _, id := range []string{"research_audit_synthesize", "swarm_then_continue", "swarm_fork_accord"} {
		plan, err := schema.LoadFile("../../pipelines/" + id + ".yaml")
		engReq(t, err == nil, "%s: %v", id, err)
		node := plan.NodesByID["swarm_research"]
		dir := nexumSwarmDirective(plan.Pipeline.Name, node, node.Goal)
		engReq(t, strings.Contains(dir, `node="swarm_research"`), "%s lost its research node ID", id)
		engReq(t, strings.Contains(dir, "`title`=\""+plan.Pipeline.Name+" / Brainstorm Swarm\""), "%s missing research title", id)
	}
}

func TestManager_NexumGoalGateFastPathAndFallbacks(t *testing.T) {
	initAndAccept := func(t *testing.T, sm *swarm.Manager, coordConv string) (string, string, string) {
		t.Helper()
		snap, err := sm.InitSwarm(context.Background(), swarm.InitSwarmRequest{Title: "Verified Swarm", GoalPurpose: "Test fast-path goal gate", CoordinatorConvID: coordConv})
		engReq(t, err == nil, "InitSwarm: %v", err)
		ver, err := sm.SpawnMember(context.Background(), swarm.SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver-1", Role: swarm.RoleVerifier, Brief: "Verifier", StartParked: true})
		engReq(t, err == nil, "Spawn verifier: %v", err)
		wrk, err := sm.SpawnMember(context.Background(), swarm.SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "wrk-1", Role: swarm.RoleWorker, Brief: "Worker"})
		engReq(t, err == nil, "Spawn worker: %v", err)
		_, err = sm.CreateTask(swarm.CreateTaskRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "task_a", Purpose: "Deliver", Witnesses: []string{"ver-1"}})
		engReq(t, err == nil, "CreateTask: %v", err)
		_, err = sm.ClaimTask(swarm.ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: wrk.ConversationID, TaskName: "task_a"})
		engReq(t, err == nil, "ClaimTask: %v", err)
		_, err = sm.ReportWork(swarm.ReportWorkRequest{SwarmID: snap.SwarmID, CallerConvID: wrk.ConversationID, TaskName: "task_a", Content: "Verified", Summary: "Done"})
		engReq(t, err == nil, "ReportWork: %v", err)
		_, err = sm.WitnessReview(swarm.WitnessReviewRequest{SwarmID: snap.SwarmID, CallerConvID: ver.ConversationID, TaskName: "task_a", Dissent: false, Assessment: "Verified"})
		engReq(t, err == nil, "WitnessReview: %v", err)
		_, err = sm.ResolveTask(swarm.ResolveTaskRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "task_a", Outcome: "accept", Reason: "Approved"})
		engReq(t, err == nil, "ResolveTask: %v", err)
		return snap.SwarmID, wrk.ConversationID, ver.ConversationID
	}
	openShipAccord := func(t *testing.T, sm *swarm.Manager, sid, coordConv, gateID string) {
		t.Helper()
		_, err := sm.OpenAccord(swarm.OpenAccordRequest{
			SwarmID: sid, CallerConvID: coordConv, GateID: gateID, Purpose: "Gate", Voters: []string{"wrk-1", "ver-1"},
			Options: []swarm.AccordOptionSpec{{ID: "ship", Title: "Ship"}, {ID: "hold", Title: "Hold"}},
		})
		engReq(t, err == nil, "OpenAccord(%s): %v", gateID, err)
	}

	const fastYAML = "version: 1\nname: nexum-fastpath-test\nnodes:\n  - id: n1\n    agent: nexum-worker\n    swarm_mode: nexum\n    goal: \"Complete verified swarm\"\n    acceptance_criteria: \"All swarm tasks verified and accepted\"\n    prompt: \"Run Nexum swarm\"\n"
	for _, tc := range []struct {
		name     string
		forceLLM bool
		wantCo   int
		wantAss  string
		setup    func(t *testing.T, sm *swarm.Manager, coordConv string)
	}{
		{"fast_path_accepts_without_cold_booting_coordinator", false, 0, "Nexum cryptographic Goal-Gate fast-path accepted", func(t *testing.T, sm *swarm.Manager, coordConv string) {
			sid, _, _ := initAndAccept(t, sm, coordConv)
			_, err := sm.FinishSwarmWithOptions(context.Background(), sid, coordConv, swarm.SwarmStatusCompleted, true)
			engReq(t, err == nil, "FinishSwarm: %v", err)
		}},
		{"fallback_when_task_incomplete", false, 1, "", func(t *testing.T, sm *swarm.Manager, coordConv string) {
			sid, wrkConv, _ := initAndAccept(t, sm, coordConv)
			_, err := sm.CreateTask(swarm.CreateTaskRequest{SwarmID: sid, CallerConvID: coordConv, Name: "task_b", Purpose: "Incomplete", Witnesses: []string{"ver-1"}})
			engReq(t, err == nil, "CreateTask b: %v", err)
			_, err = sm.ClaimTask(swarm.ClaimTaskRequest{SwarmID: sid, CallerConvID: wrkConv, TaskName: "task_b"})
			engReq(t, err == nil, "ClaimTask b: %v", err)
			_, err = sm.ResolveTask(swarm.ResolveTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "task_b", Outcome: "incomplete", Reason: "Timeout", PartialNote: "partial"})
			engReq(t, err == nil, "ResolveTask b: %v", err)
			_, err = sm.FinishSwarmWithOptions(context.Background(), sid, coordConv, swarm.SwarmStatusCompleted, true)
			engReq(t, err == nil, "FinishSwarm: %v", err)
		}},
		{"fallback_when_accord_is_open", false, 1, "", func(t *testing.T, sm *swarm.Manager, coordConv string) {
			sid, _, _ := initAndAccept(t, sm, coordConv)
			openShipAccord(t, sm, sid, coordConv, "unresolved_gate")
			_, err := sm.FinishSwarmWithForce(context.Background(), sid, coordConv, swarm.SwarmStatusCompleted, true, true, true)
			engReq(t, err == nil, "FinishSwarmWithForce: %v", err)
		}},
		{"fallback_when_force_llm_goal_gate_enabled", true, 1, "", func(t *testing.T, sm *swarm.Manager, coordConv string) {
			sid, _, _ := initAndAccept(t, sm, coordConv)
			_, err := sm.FinishSwarmWithOptions(context.Background(), sid, coordConv, swarm.SwarmStatusCompleted, true)
			engReq(t, err == nil, "FinishSwarm: %v", err)
		}},
		{"fast_path_accepts_with_decided_accord", false, 0, "accords=1 decided", func(t *testing.T, sm *swarm.Manager, coordConv string) {
			sid, wrkConv, verConv := initAndAccept(t, sm, coordConv)
			openShipAccord(t, sm, sid, coordConv, "release_gate")
			for _, cid := range []string{wrkConv, verConv} {
				_, err := sm.CastAccordBallot(swarm.CastBallotRequest{SwarmID: sid, CallerConvID: cid, GateID: "release_gate", OptionID: "ship", Rationale: "Verified"})
				engReq(t, err == nil, "CastAccordBallot: %v", err)
			}
			_, err := sm.FinishSwarmWithOptions(context.Background(), sid, coordConv, swarm.SwarmStatusCompleted, true)
			engReq(t, err == nil, "FinishSwarm: %v", err)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ls := newMockLS()
			mgr, sm := newTestEngineMgr(t, ls, true)
			mgr.SetForceLLMGoalGate(tc.forceLLM)
			ls.onSend = func(p lsclient.SendMessageParams) {
				if strings.Contains(p.Prompt, "<nectere_nexum_swarm_mode") {
					tc.setup(t, sm, p.CascadeID)
					ls.mu.Lock()
					ls.replies[p.CascadeID] = "Final Nexum stage deliverable for " + tc.name
					ls.mu.Unlock()
				}
			}
			final := runTestYAML(t, mgr, fastYAML, nil)
			coordCalls := ls.countCoordinatorCalls()
			engReq(t, final.Status == RunStatusCompleted && coordCalls == tc.wantCo, "status=%s err=%s coordCalls=%d want=%d", final.Status, final.Error, coordCalls, tc.wantCo)
			engReq(t, tc.wantCo != 0 || final.CoordinatorConvID == "", "expected empty CoordinatorConvID, got %q", final.CoordinatorConvID)
			engReq(t, tc.wantAss == "" || strings.Contains(final.Nodes["n1"].Assessment, tc.wantAss), "assessment=%q want=%q", final.Nodes["n1"].Assessment, tc.wantAss)
		})
	}
}

func TestManager_EvaluateReadiness_OutcomeAnySkippedAndCancelled(t *testing.T) {
	t.Run("skipped_optional_upstream_outcome_any_unlocks_downstream", func(t *testing.T) {
		mgr, _ := newTestEngineMgr(t, newMockLS(), false)
		final := runTestYAML(t, mgr, `
version: 1
name: skipped-outcome-any-test
inputs:
  run_opt:
    default: "no"
nodes:
  - id: opt_step
    condition: "{{inputs.run_opt}} == 'yes'"
    prompt: "Optional step"
  - id: downstream_any
    depends_on:
      - node: opt_step
        outcome: any
    prompt: "Runs even if opt_step skipped"
`, nil)
		engReq(t, final.Status == RunStatusCompleted, "status=%s err=%s", final.Status, final.Error)
		engReq(t, final.Nodes["opt_step"].Status == NodeStatusSkipped, "opt_step=%s", final.Nodes["opt_step"].Status)
		engReq(t, final.Nodes["downstream_any"].Status == NodeStatusCompleted, "downstream_any=%s", final.Nodes["downstream_any"].Status)
	})

	t.Run("skipped_upstream_default_outcome_accepted_marks_downstream_impossible", func(t *testing.T) {
		mgr, _ := newTestEngineMgr(t, newMockLS(), false)
		final := runTestYAML(t, mgr, `
version: 1
name: skipped-default-accepted-test
inputs:
  run_opt:
    default: "no"
nodes:
  - id: opt_step
    condition: "{{inputs.run_opt}} == 'yes'"
    prompt: "Optional step"
  - id: downstream_default
    depends_on: [opt_step]
    prompt: "Requires accepted"
`, nil)
		engReq(t, final.Status == RunStatusCompleted, "status=%s err=%s", final.Status, final.Error)
		engReq(t, final.Nodes["opt_step"].Status == NodeStatusSkipped, "opt_step=%s", final.Nodes["opt_step"].Status)
		engReq(t, final.Nodes["downstream_default"].Status == NodeStatusSkipped, "downstream_default=%s", final.Nodes["downstream_default"].Status)
	})

	t.Run("cancelled_upstream_stays_blocked_under_fail_fast", func(t *testing.T) {
		ls := newMockLS()
		ls.failFirstAttempt = true
		mgr, _ := newTestEngineMgr(t, ls, false)
		st := &RunState{
			Nodes: map[string]*NodeRunState{
				"up_skipped":   {Status: NodeStatusSkipped},
				"up_cancelled": {Status: NodeStatusCancelled},
			},
		}
		engReq(t, mgr.evaluateReadinessLocked(st, schema.NodeSpec{
			DependsOn: []schema.DependencySpec{{Node: "up_skipped", Outcome: schema.OutcomeAny}},
		}) == "ready", "expected skipped + OutcomeAny to be ready")
		engReq(t, mgr.evaluateReadinessLocked(st, schema.NodeSpec{
			DependsOn: []schema.DependencySpec{{Node: "up_skipped", Outcome: schema.OutcomeAccepted}},
		}) == "impossible", "expected skipped + OutcomeAccepted to be impossible")
		engReq(t, mgr.evaluateReadinessLocked(st, schema.NodeSpec{
			DependsOn: []schema.DependencySpec{{Node: "up_cancelled", Outcome: schema.OutcomeAny}},
		}) == "impossible", "expected cancelled + OutcomeAny to be impossible")

		final := runTestYAML(t, mgr, `
version: 1
name: fail-fast-cancelled-upstream-test
nodes:
  - id: fail_trigger
    on_failure: fail_fast
    prompt: "Triggers fail_fast via mock LS error"
  - id: cancelled_up
    depends_on:
      - node: fail_trigger
        outcome: accepted
    prompt: "Cancelled by fail_fast"
  - id: downstream_any
    depends_on:
      - node: cancelled_up
        outcome: any
    prompt: "Must stay cancelled under fail_fast"
`, nil)
		engReq(t, final.Status == RunStatusFailed, "status=%s err=%s", final.Status, final.Error)
		engReq(t, final.Nodes["fail_trigger"].Status == NodeStatusFailed, "fail_trigger=%s", final.Nodes["fail_trigger"].Status)
		engReq(t, final.Nodes["cancelled_up"].Status == NodeStatusCancelled, "cancelled_up=%s", final.Nodes["cancelled_up"].Status)
		engReq(t, final.Nodes["downstream_any"].Status == NodeStatusCancelled, "downstream_any=%s", final.Nodes["downstream_any"].Status)
	})
}
