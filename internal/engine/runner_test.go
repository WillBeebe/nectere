package engine

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nectere/internal/swarm"
)

type mockLS struct {
	mu           sync.Mutex
	seq          int
	convAgents   map[string]string
	convForked   map[string]string
	sentMessages []lsclient.SendMessageParams
	replies      map[string]string
	onSend       func(lsclient.SendMessageParams)
}

func newMockLS() *mockLS {
	return &mockLS{
		convAgents: make(map[string]string),
		convForked: make(map[string]string),
		replies:    make(map[string]string),
	}
}

func (m *mockLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) { return nil, nil }
func (m *mockLS) ResolveModel(_ context.Context, q string) (lsclient.ResolvedModel, error) {
	switch {
	case strings.Contains(strings.ToLower(q), "neon"):
		return lsclient.ResolvedModel{Enum: "MODEL_TEST_NEON_XHIGH", Label: "Gemini 4 Neon (XHigh)"}, nil
	case strings.Contains(strings.ToLower(q), "opus"):
		return lsclient.ResolvedModel{Enum: "MODEL_TEST_OPUS_HIGH", Label: "Claude Opus 5.5 (High)"}, nil
	case strings.Contains(strings.ToLower(q), "lite"):
		return lsclient.ResolvedModel{Enum: "MODEL_TEST_FLASH_LITE", Label: "Gemini Flash Lite"}, nil
	default:
		return lsclient.ResolvedModel{Enum: "MODEL_TEST_HYDROGEN_HIGH", Label: "Gemini 4 Hydrogen (High)"}, nil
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
	agent := m.convAgents[p.CascadeID]
	cb := m.onSend
	if agent == "dag-coordinator" {
		m.replies[p.CascadeID] = `{"verdict":"ACCEPT","assessment":"Verified"}`
		m.mu.Unlock()
		return nil
	}
	if strings.Contains(p.Prompt, "ACCORD_VOTE") {
		m.replies[p.CascadeID] = "ACCORD_VOTE: approve\nAll claims verified."
		m.mu.Unlock()
		return nil
	}
	m.replies[p.CascadeID] = fmt.Sprintf("Output from %s on model %s", p.CascadeID, p.PlanModel)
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
	return &lsclient.TrajectorySnapshot{
		CascadeID: cid,
		StepCount: 4,
		LastReply: m.replies[cid],
	}, nil
}
func (m *mockLS) HandleAskQuestion(context.Context, string, string, uint32, []lsclient.AskQuestionEntry) error {
	return nil
}
func (m *mockLS) HandlePermission(context.Context, string, string, uint32, bool, string, string) error {
	return nil
}
func (m *mockLS) CancelCascadeInvocation(context.Context, string, bool) error { return nil }

func TestManager_SwarmThenContinueModelSwitch(t *testing.T) {
	ls := newMockLS()
	mgr, err := NewManager(ls, t.TempDir())
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}
	mgr.SetPollInterval(10 * time.Millisecond)

	raw := []byte(`
version: 1
name: neon-swarm-to-hydrogen-continue
inputs:
  topic:
    required: true
nodes:
  - id: swarm_step
    agent: swarm-researcher
    model: Gemini 4 Neon (XHigh)
    swarm: true
    prompt: "Swarm research on {{inputs.topic}}"
  - id: continue_step
    depends_on: [swarm_step]
    session_mode: continue_session
    session_from: swarm_step
    model: Gemini 4 Hydrogen (High)
    prompt: "Continue on Hydrogen using digest {{nodes.swarm_step.handoff_digest}}"
`)
	plan, err := schema.ParseAndValidate(raw, "")
	if err != nil {
		t.Fatalf("ParseAndValidate failed: %v", err)
	}
	st, err := mgr.StartRun(context.Background(), plan, map[string]string{"topic": "Distributed caching architecture"}, nil)
	if err != nil {
		t.Fatalf("StartRun failed: %v", err)
	}
	mgr.WaitAll()

	final, ok := mgr.GetRun(st.RunID)
	if !ok {
		t.Fatalf("GetRun missing %s", st.RunID)
	}
	if final.Status != RunStatusCompleted {
		t.Fatalf("expected completed, got status=%s err=%s", final.Status, final.Error)
	}
	n1 := final.Nodes["swarm_step"]
	n2 := final.Nodes["continue_step"]
	if n1.ConversationID == "" || n1.ConversationID != n2.ConversationID {
		t.Fatalf("expected continue_step to reuse swarm_step conversation ID: n1=%q n2=%q", n1.ConversationID, n2.ConversationID)
	}
	if n1.HandoffDigest == "" || n2.HandoffDigest == "" {
		t.Fatalf("expected non-empty Nexum SHA-256 handoff digests: n1=%q n2=%q", n1.HandoffDigest, n2.HandoffDigest)
	}
	// Verify Turn 1 defaulted swarm: true -> Nectere Nexum Swarm (Swarm=false, <nectere_nexum_swarm_mode> injected)
	// on Neon XHigh (MODEL_TEST_NEON_XHIGH), and Turn 2 continued SAME conv on Hydrogen High (MODEL_TEST_HYDROGEN_HIGH).
	var nodeMsgs []lsclient.SendMessageParams
	for _, msg := range ls.sentMessages {
		if msg.CascadeID == n1.ConversationID {
			nodeMsgs = append(nodeMsgs, msg)
		}
	}
	if len(nodeMsgs) != 2 {
		t.Fatalf("expected 2 turns on %s, got %d", n1.ConversationID, len(nodeMsgs))
	}
	if nodeMsgs[0].PlanModel != "MODEL_TEST_NEON_XHIGH" || nodeMsgs[0].Swarm || !strings.Contains(nodeMsgs[0].Prompt, "<nectere_nexum_swarm_mode") {
		t.Fatalf("turn 1 mismatch (expected Nectere Nexum default): %+v", nodeMsgs[0])
	}
	if nodeMsgs[1].PlanModel != "MODEL_TEST_HYDROGEN_HIGH" || nodeMsgs[1].Swarm {
		t.Fatalf("turn 2 mismatch: %+v", nodeMsgs[1])
	}
	if !strings.Contains(nodeMsgs[1].Prompt, n1.HandoffDigest) {
		t.Fatalf("expected turn 2 prompt to contain turn 1 Nexum digest %s, got %q", n1.HandoffDigest, nodeMsgs[1].Prompt)
	}
}

func TestManager_ParallelForkWithNexumAccordGateBranching(t *testing.T) {
	ls := newMockLS()
	mgr, err := NewManager(ls, t.TempDir())
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}
	mgr.SetPollInterval(10 * time.Millisecond)

	raw := []byte(`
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
    model: Gemini 4 Neon (XHigh)
    swarm: true
    prompt: "Initial swarm"
  - id: rev_a
    depends_on: [swarm_root]
    session_mode: fork_session
    session_from: swarm_root
    model: Gemini 4 Hydrogen (High)
    prompt: "Emit ACCORD_VOTE"
  - id: rev_b
    depends_on: [swarm_root]
    session_mode: fork_session
    session_from: swarm_root
    model: Claude Opus 5.5 (High)
    prompt: "Emit ACCORD_VOTE"
  - id: approved_branch
    depends_on: [rev_a, rev_b]
    gate_dependencies:
      - gate: review_accord
        required_phase: decided
        option: approve
    agent: synthesizer
    model: Gemini 4 Hydrogen (High)
    prompt: "Synthesize"
  - id: revise_branch
    depends_on: [rev_a, rev_b]
    gate_dependencies:
      - gate: review_accord
        required_phase: decided
        option: revise
    agent: swarm-researcher
    model: Gemini 4 Neon (XHigh)
    prompt: "Remediate"
`)
	plan, err := schema.ParseAndValidate(raw, "")
	if err != nil {
		t.Fatalf("ParseAndValidate failed: %v", err)
	}
	st, err := mgr.StartRun(context.Background(), plan, nil, nil)
	if err != nil {
		t.Fatalf("StartRun failed: %v", err)
	}
	mgr.WaitAll()

	final, _ := mgr.GetRun(st.RunID)
	if final.Status != RunStatusCompleted {
		t.Fatalf("expected completed, got %s (%s)", final.Status, final.Error)
	}
	if final.Gates["review_accord"].WinningOption != "approve" {
		t.Fatalf("expected review_accord=approve, got %+v", final.Gates["review_accord"])
	}
	if final.Nodes["approved_branch"].Status != NodeStatusCompleted {
		t.Fatalf("expected approved_branch completed, got %s", final.Nodes["approved_branch"].Status)
	}
	if final.Nodes["revise_branch"].Status != NodeStatusSkipped {
		t.Fatalf("expected revise_branch skipped, got %s", final.Nodes["revise_branch"].Status)
	}
	// Verify both forked reviewers forked from swarm_root.
	rootConv := final.Nodes["swarm_root"].ConversationID
	if ls.convForked[final.Nodes["rev_a"].ConversationID] != rootConv || ls.convForked[final.Nodes["rev_b"].ConversationID] != rootConv {
		t.Fatalf("expected both reviewers to fork from %s, got map=%v", rootConv, ls.convForked)
	}
}

func TestManager_ShippedPipelinesEndToEnd(t *testing.T) {
	t.Run("research_audit_synthesize_subdag", func(t *testing.T) {
		ls := newMockLS()
		mgr, err := NewManager(ls, t.TempDir())
		if err != nil {
			t.Fatalf("NewManager failed: %v", err)
		}
		mgr.SetPollInterval(10 * time.Millisecond)

		plan, err := schema.LoadFile("../../pipelines/research_audit_synthesize.yaml")
		if err != nil {
			t.Fatalf("LoadFile research_audit_synthesize.yaml failed: %v", err)
		}
		if len(plan.Warnings) != 0 {
			t.Fatalf("expected zero validation warnings for research_audit_synthesize.yaml, got %v", plan.Warnings)
		}

		st, err := mgr.StartRun(context.Background(), plan, map[string]string{
			"topic": "Distributed caching architecture",
		}, nil)
		if err != nil {
			t.Fatalf("StartRun failed: %v", err)
		}
		mgr.WaitAll()

		final, _ := mgr.GetRun(st.RunID)
		if final.Status != RunStatusCompleted {
			t.Fatalf("expected completed, got %s (%s)", final.Status, final.Error)
		}
		if final.NotifyStatus != "" {
			t.Fatalf("expected empty NotifyStatus when comlink_contact is unset, got %q", final.NotifyStatus)
		}
		if final.Nodes["swarm_research"].SwarmMode != schema.SwarmModeNexum {
			t.Fatalf("expected swarm_research to use swarm_mode=nexum, got %q", final.Nodes["swarm_research"].SwarmMode)
		}
		if final.Nodes["audit_and_deliver__red_team_audit"] == nil ||
			final.Nodes["audit_and_deliver__executive_brief"] == nil ||
			final.Nodes["audit_and_deliver__red_team_audit"].Status != NodeStatusCompleted ||
			final.Nodes["audit_and_deliver__executive_brief"].Status != NodeStatusCompleted {
			t.Fatalf("expected sub-DAG audit_and_deliver nodes completed, got audit=%v synthesize=%v",
				final.Nodes["audit_and_deliver__red_team_audit"], final.Nodes["audit_and_deliver__executive_brief"])
		}
		if final.Nodes["incomplete_recovery"].Status != NodeStatusSkipped {
			t.Fatalf("expected incomplete_recovery skipped, got %s", final.Nodes["incomplete_recovery"].Status)
		}
	})

	t.Run("swarm_fork_accord_gate", func(t *testing.T) {
		ls := newMockLS()
		mgr, err := NewManager(ls, t.TempDir())
		if err != nil {
			t.Fatalf("NewManager failed: %v", err)
		}
		mgr.SetPollInterval(10 * time.Millisecond)

		plan, err := schema.LoadFile("../../pipelines/swarm_fork_accord.yaml")
		if err != nil {
			t.Fatalf("LoadFile swarm_fork_accord.yaml failed: %v", err)
		}
		if len(plan.Warnings) != 0 {
			t.Fatalf("expected zero validation warnings for swarm_fork_accord.yaml, got %v", plan.Warnings)
		}

		st, err := mgr.StartRun(context.Background(), plan, map[string]string{
			"topic": "Distributed caching architecture",
		}, nil)
		if err != nil {
			t.Fatalf("StartRun failed: %v", err)
		}
		mgr.WaitAll()

		final, _ := mgr.GetRun(st.RunID)
		if final.Status != RunStatusCompleted {
			t.Fatalf("expected completed, got %s (%s)", final.Status, final.Error)
		}
		if final.NotifyStatus != "" {
			t.Fatalf("expected empty NotifyStatus when comlink_contact is unset, got %q", final.NotifyStatus)
		}
		if g := final.Gates["review_accord"]; g == nil || g.WinningOption != "approve" {
			t.Fatalf("expected review_accord=approve, got %+v", g)
		}
		if final.Nodes["final_synthesis"].Status != NodeStatusCompleted {
			t.Fatalf("expected final_synthesis completed, got %s", final.Nodes["final_synthesis"].Status)
		}
		if final.Nodes["remediation_pass"].Status != NodeStatusSkipped {
			t.Fatalf("expected remediation_pass skipped, got %s", final.Nodes["remediation_pass"].Status)
		}
		if final.Nodes["swarm_research"].SwarmMode != schema.SwarmModeNexum {
			t.Fatalf("expected swarm_research to use swarm_mode=nexum, got %q", final.Nodes["swarm_research"].SwarmMode)
		}
	})
}

func TestManager_NexumSwarmNodeSettlement(t *testing.T) {
	ls := newMockLS()
	dataDir := t.TempDir()
	mgr, err := NewManager(ls, dataDir)
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}
	mgr.SetPollInterval(15 * time.Millisecond)

	swarmMgr, err := swarm.NewManager(ls, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager failed: %v", err)
	}
	defer swarmMgr.Close()
	swarmMgr.SetTimingForTests(15*time.Millisecond, 10*time.Millisecond)
	mgr.SetSwarmManager(swarmMgr)

	var (
		mu             sync.Mutex
		sawDirective   bool
		sawNativeSwarm bool
		createdSwarmID string
	)
	ls.onSend = func(p lsclient.SendMessageParams) {
		if !strings.Contains(p.Prompt, "<nectere_nexum_swarm_mode") {
			return
		}
		mu.Lock()
		sawDirective = true
		sawNativeSwarm = p.Swarm
		mu.Unlock()

		snap, err := swarmMgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
			Title:             "YAML Nexum Swarm",
			GoalPurpose:       "Verify async settlement",
			CoordinatorConvID: p.CascadeID,
		})
		if err != nil {
			t.Errorf("InitSwarm failed: %v", err)
			return
		}
		mu.Lock()
		createdSwarmID = snap.SwarmID
		mu.Unlock()

		_, _ = swarmMgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: p.CascadeID,
			Name:         "worker-1",
			Role:         swarm.RoleWorker,
			Brief:        "Run parallel task",
		})
		_, _ = swarmMgr.MarkWait(snap.SwarmID, p.CascadeID, "mentions")

		go func(sid, cid string) {
			time.Sleep(60 * time.Millisecond)
			ls.mu.Lock()
			ls.replies[cid] = "Settled Nexum Swarm output"
			ls.mu.Unlock()
			_, _ = swarmMgr.FinishSwarm(sid, cid, swarm.SwarmStatusCompleted)
		}(snap.SwarmID, p.CascadeID)
	}

	plan, err := schema.ParseAndValidate([]byte(`
version: 1
name: nexum-swarm-settle
nodes:
  - id: n1
    agent: nexum-worker
    swarm_mode: nexum
    prompt: "Execute via Nexum Swarm"
`), "")
	if err != nil {
		t.Fatalf("ParseAndValidate failed: %v", err)
	}

	st, err := mgr.StartRun(context.Background(), plan, nil, nil)
	if err != nil {
		t.Fatalf("StartRun failed: %v", err)
	}
	mgr.WaitAll()

	final, _ := mgr.GetRun(st.RunID)
	if final.Status != RunStatusCompleted {
		t.Fatalf("expected completed, got %s (%s)", final.Status, final.Error)
	}
	mu.Lock()
	gotDir, gotNative, gotSID := sawDirective, sawNativeSwarm, createdSwarmID
	mu.Unlock()
	if !gotDir {
		t.Fatalf("expected <nectere_nexum_swarm_mode> directive injected into node prompt")
	}
	if gotNative {
		t.Fatalf("swarm_mode=nexum must NOT attach native /swarm flag")
	}
	n1 := final.Nodes["n1"]
	if n1.NexumSwarmID != gotSID || gotSID == "" {
		t.Fatalf("expected node NexumSwarmID=%q, got %q", gotSID, n1.NexumSwarmID)
	}
	if n1.Output != "Settled Nexum Swarm output" {
		t.Fatalf("expected engine to wait for Nexum Swarm settlement before reading final output; got %q", n1.Output)
	}
}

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

func TestNexumSwarmDirective_Upgrades(t *testing.T) {
	dir := nexumSwarmDirective("demo-pipe", "stage1", "Ship cleanly")
	if strings.Contains(dir, "required_witnesses") {
		t.Fatalf("directive must use witnesses, not required_witnesses: %s", dir)
	}
	for _, want := range []string{
		"nectere_nectere",
		"Antigravity",
		"witnesses",
		"start_parked: true",
		"nex_task_create(tasks=[...])",
		"flash-lite",
		"hydrogen-medium",
		"hydrogen-high",
		"neon-high",
		"neon-xhigh",
		"<=200 lines",
	} {
		if !strings.Contains(dir, want) {
			t.Fatalf("nexumSwarmDirective missing %q:\n%s", want, dir)
		}
	}
}

func TestManager_NexumGoalGateFastPathAndFallbacks(t *testing.T) {
	runCase := func(t *testing.T, name string, yamlOverride string, forceLLM bool, setupSwarm func(t *testing.T, sm *swarm.Manager, coordConv string)) (*RunState, int) {
		t.Helper()
		ls := newMockLS()
		dataDir := t.TempDir()
		mgr, err := NewManager(ls, dataDir)
		if err != nil {
			t.Fatalf("NewManager failed: %v", err)
		}
		mgr.SetPollInterval(15 * time.Millisecond)
		mgr.SetForceLLMGoalGate(forceLLM)

		swarmMgr, err := swarm.NewManager(ls, dataDir, dataDir, nil)
		if err != nil {
			t.Fatalf("swarm.NewManager failed: %v", err)
		}
		defer swarmMgr.Close()
		swarmMgr.SetTimingForTests(15*time.Millisecond, 10*time.Millisecond)
		mgr.SetSwarmManager(swarmMgr)

		ls.onSend = func(p lsclient.SendMessageParams) {
			if !strings.Contains(p.Prompt, "<nectere_nexum_swarm_mode") {
				return
			}
			setupSwarm(t, swarmMgr, p.CascadeID)
			ls.mu.Lock()
			ls.replies[p.CascadeID] = "Final Nexum stage deliverable for " + name
			ls.mu.Unlock()
		}

		rawYAML := yamlOverride
		if rawYAML == "" {
			rawYAML = `
version: 1
name: nexum-fastpath-test
nodes:
  - id: n1
    agent: nexum-worker
    swarm_mode: nexum
    goal: "Complete verified swarm"
    acceptance_criteria: "All swarm tasks verified and accepted"
    prompt: "Run Nexum swarm"
`
		}
		plan, err := schema.ParseAndValidate([]byte(rawYAML), "")
		if err != nil {
			t.Fatalf("ParseAndValidate failed: %v", err)
		}
		st, err := mgr.StartRun(context.Background(), plan, nil, nil)
		if err != nil {
			t.Fatalf("StartRun failed: %v", err)
		}
		mgr.WaitAll()
		final, ok := mgr.GetRun(st.RunID)
		if !ok {
			t.Fatalf("GetRun missing %s", st.RunID)
		}
		return final, ls.countCoordinatorCalls()
	}

	// Helper that creates a swarm with 1 worker + 1 verifier and runs task_a through
	// full cryptographic claim -> report -> witness review -> accept.
	initAndAcceptTask := func(t *testing.T, sm *swarm.Manager, coordConv string) (swarmID, workerConv, verifierConv string) {
		t.Helper()
		snap, err := sm.InitSwarm(context.Background(), swarm.InitSwarmRequest{
			Title:             "Verified Swarm",
			GoalPurpose:       "Test fast-path goal gate",
			CoordinatorConvID: coordConv,
		})
		if err != nil {
			t.Fatalf("InitSwarm: %v", err)
		}
		ver, err := sm.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coordConv,
			Name:         "ver-1",
			Role:         swarm.RoleVerifier,
			Brief:        "Independent witness verifier",
			StartParked:  true,
		})
		if err != nil {
			t.Fatalf("Spawn verifier: %v", err)
		}
		wrk, err := sm.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coordConv,
			Name:         "wrk-1",
			Role:         swarm.RoleWorker,
			Brief:        "Execute task_a",
		})
		if err != nil {
			t.Fatalf("Spawn worker: %v", err)
		}
		if _, err := sm.CreateTask(swarm.CreateTaskRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coordConv,
			Name:         "task_a",
			Purpose:      "Deliver verified output",
			Witnesses:    []string{"ver-1"},
		}); err != nil {
			t.Fatalf("CreateTask: %v", err)
		}
		if _, err := sm.ClaimTask(swarm.ClaimTaskRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: wrk.ConversationID,
			TaskName:     "task_a",
		}); err != nil {
			t.Fatalf("ClaimTask: %v", err)
		}
		if _, err := sm.ReportWork(swarm.ReportWorkRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: wrk.ConversationID,
			TaskName:     "task_a",
			Content:      "Verified deliverable content",
			Summary:      "Completed task_a",
		}); err != nil {
			t.Fatalf("ReportWork: %v", err)
		}
		if _, err := sm.WitnessReview(swarm.WitnessReviewRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: ver.ConversationID,
			TaskName:     "task_a",
			Dissent:      false,
			Assessment:   "Independently verified",
		}); err != nil {
			t.Fatalf("WitnessReview: %v", err)
		}
		if _, err := sm.ResolveTask(swarm.ResolveTaskRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coordConv,
			TaskName:     "task_a",
			Outcome:      "accept",
			Reason:       "Clean witness approval",
		}); err != nil {
			t.Fatalf("ResolveTask: %v", err)
		}
		return snap.SwarmID, wrk.ConversationID, ver.ConversationID
	}

	t.Run("fast_path_accepts_without_cold_booting_coordinator", func(t *testing.T) {
		final, coordCalls := runCase(t, "fast_path", "", false, func(t *testing.T, sm *swarm.Manager, coordConv string) {
			sid, _, _ := initAndAcceptTask(t, sm, coordConv)
			if _, err := sm.FinishSwarmWithOptions(context.Background(), sid, coordConv, swarm.SwarmStatusCompleted, true); err != nil {
				t.Fatalf("FinishSwarm: %v", err)
			}
		})
		if final.Status != RunStatusCompleted {
			t.Fatalf("expected completed, got %s (%s)", final.Status, final.Error)
		}
		if coordCalls != 0 {
			t.Fatalf("expected 0 dag-coordinator LLM calls on cryptographic fast-path, got %d", coordCalls)
		}
		if final.CoordinatorConvID != "" {
			t.Fatalf("expected no dag-coordinator conversation cold-booted, got %q", final.CoordinatorConvID)
		}
		if !strings.Contains(final.Nodes["n1"].Assessment, "Nexum cryptographic Goal-Gate fast-path accepted") {
			t.Fatalf("expected fast-path assessment, got %q", final.Nodes["n1"].Assessment)
		}
	})

	t.Run("fallback_when_task_incomplete", func(t *testing.T) {
		final, coordCalls := runCase(t, "incomplete_task", "", false, func(t *testing.T, sm *swarm.Manager, coordConv string) {
			sid, wrkConv, _ := initAndAcceptTask(t, sm, coordConv)
			if _, err := sm.CreateTask(swarm.CreateTaskRequest{
				SwarmID:      sid,
				CallerConvID: coordConv,
				Name:         "task_b",
				Purpose:      "Second task closed incomplete",
				Witnesses:    []string{"ver-1"},
			}); err != nil {
				t.Fatalf("CreateTask task_b: %v", err)
			}
			if _, err := sm.ClaimTask(swarm.ClaimTaskRequest{
				SwarmID:      sid,
				CallerConvID: wrkConv,
				TaskName:     "task_b",
			}); err != nil {
				t.Fatalf("ClaimTask task_b: %v", err)
			}
			if _, err := sm.ResolveTask(swarm.ResolveTaskRequest{
				SwarmID:      sid,
				CallerConvID: coordConv,
				TaskName:     "task_b",
				Outcome:      "incomplete",
				Reason:       "Timed out",
				PartialNote:  "partial state",
			}); err != nil {
				t.Fatalf("ResolveTask incomplete: %v", err)
			}
			if _, err := sm.FinishSwarmWithOptions(context.Background(), sid, coordConv, swarm.SwarmStatusCompleted, true); err != nil {
				t.Fatalf("FinishSwarm: %v", err)
			}
		})
		if final.Status != RunStatusCompleted {
			t.Fatalf("expected completed via fallback judge, got %s (%s)", final.Status, final.Error)
		}
		if coordCalls != 1 {
			t.Fatalf("expected fallback to dag-coordinator (1 call) when a task is incomplete, got %d", coordCalls)
		}
	})

	t.Run("fallback_when_accord_is_open", func(t *testing.T) {
		final, coordCalls := runCase(t, "open_accord", "", false, func(t *testing.T, sm *swarm.Manager, coordConv string) {
			sid, _, _ := initAndAcceptTask(t, sm, coordConv)
			if _, err := sm.OpenAccord(swarm.OpenAccordRequest{
				SwarmID:      sid,
				CallerConvID: coordConv,
				GateID:       "unresolved_gate",
				Purpose:      "Must be decided before fast-path",
				Voters:       []string{"wrk-1", "ver-1"},
				Options: []swarm.AccordOptionSpec{
					{ID: "ship", Title: "Ship"},
					{ID: "hold", Title: "Hold"},
				},
			}); err != nil {
				t.Fatalf("OpenAccord: %v", err)
			}
			if _, err := sm.FinishSwarmWithOptions(context.Background(), sid, coordConv, swarm.SwarmStatusCompleted, true); err != nil {
				t.Fatalf("FinishSwarm: %v", err)
			}
		})
		if final.Status != RunStatusCompleted {
			t.Fatalf("expected completed via fallback judge, got %s (%s)", final.Status, final.Error)
		}
		if coordCalls != 1 {
			t.Fatalf("expected fallback to dag-coordinator (1 call) when an Accord remains open, got %d", coordCalls)
		}
	})

	t.Run("fallback_when_force_llm_goal_gate_enabled", func(t *testing.T) {
		final, coordCalls := runCase(t, "force_llm", "", true, func(t *testing.T, sm *swarm.Manager, coordConv string) {
			sid, _, _ := initAndAcceptTask(t, sm, coordConv)
			if _, err := sm.FinishSwarmWithOptions(context.Background(), sid, coordConv, swarm.SwarmStatusCompleted, true); err != nil {
				t.Fatalf("FinishSwarm: %v", err)
			}
		})
		if final.Status != RunStatusCompleted {
			t.Fatalf("expected completed via forced LLM judge, got %s (%s)", final.Status, final.Error)
		}
		if coordCalls != 1 {
			t.Fatalf("expected fallback to dag-coordinator (1 call) when force_llm_goal_gate is enabled, got %d", coordCalls)
		}
	})

	t.Run("fast_path_accepts_with_decided_accord", func(t *testing.T) {
		final, coordCalls := runCase(t, "decided_accord", "", false, func(t *testing.T, sm *swarm.Manager, coordConv string) {
			sid, wrkConv, verConv := initAndAcceptTask(t, sm, coordConv)
			if _, err := sm.OpenAccord(swarm.OpenAccordRequest{
				SwarmID:      sid,
				CallerConvID: coordConv,
				GateID:       "release_gate",
				Purpose:      "Approve release",
				Voters:       []string{"wrk-1", "ver-1"},
				Options: []swarm.AccordOptionSpec{
					{ID: "ship", Title: "Ship"},
					{ID: "hold", Title: "Hold"},
				},
			}); err != nil {
				t.Fatalf("OpenAccord: %v", err)
			}
			if _, err := sm.CastAccordBallot(swarm.CastBallotRequest{
				SwarmID:      sid,
				CallerConvID: wrkConv,
				GateID:       "release_gate",
				OptionID:     "ship",
				Rationale:    "Verified",
			}); err != nil {
				t.Fatalf("CastAccordBallot wrk-1: %v", err)
			}
			if _, err := sm.CastAccordBallot(swarm.CastBallotRequest{
				SwarmID:      sid,
				CallerConvID: verConv,
				GateID:       "release_gate",
				OptionID:     "ship",
				Rationale:    "Independently verified",
			}); err != nil {
				t.Fatalf("CastAccordBallot ver-1: %v", err)
			}
			if _, err := sm.FinishSwarmWithOptions(context.Background(), sid, coordConv, swarm.SwarmStatusCompleted, true); err != nil {
				t.Fatalf("FinishSwarm: %v", err)
			}
		})
		if final.Status != RunStatusCompleted {
			t.Fatalf("expected completed, got %s (%s)", final.Status, final.Error)
		}
		if coordCalls != 0 {
			t.Fatalf("expected 0 dag-coordinator LLM calls with all tasks accepted and accord decided, got %d", coordCalls)
		}
		if !strings.Contains(final.Nodes["n1"].Assessment, "accords=1 decided") {
			t.Fatalf("expected fast-path assessment citing decided accord, got %q", final.Nodes["n1"].Assessment)
		}
	})
}
