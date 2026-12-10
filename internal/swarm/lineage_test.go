package swarm

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nexum/v3/nex"
)

// lineageFakeLS is a thread-safe, race-clean lsclient.API + TokenUsageProvider double
// supporting >10 conversations, configurable StartCascade failures, StepCount updates,
// token usage counters, cancellation tracking, and deterministic ClientMessageID capture.
type lineageFakeLS struct {
	mu               sync.Mutex
	nextID           int
	failStartCascade bool
	nextStartConvID  string
	started          map[string]lsclient.StartCascadeParams
	sent             []lsclient.SendMessageParams
	statuses         map[string]string
	stepCounts       map[string]uint32
	killed           map[string]bool
	waitingSteps     map[string][]lsclient.WaitingStep
	cancelled        []string
	usageByConv      map[string]*lsclient.TokenUsage
	models           []lsclient.ModelInfo
	replyQueue       map[string][]string
}

func newLineageFakeLS() *lineageFakeLS {
	return &lineageFakeLS{
		started:      make(map[string]lsclient.StartCascadeParams),
		statuses:     make(map[string]string),
		stepCounts:   make(map[string]uint32),
		killed:       make(map[string]bool),
		waitingSteps: make(map[string][]lsclient.WaitingStep),
		usageByConv:  make(map[string]*lsclient.TokenUsage),
		replyQueue:   make(map[string][]string),
	}
}

func (f *lineageFakeLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.models != nil {
		return slices.Clone(f.models), nil
	}
	return []lsclient.ModelInfo{
		{Label: "Gemini 4 Flash Lite", ModelEnum: "MODEL_GEMINI_FLASH_LITE"},
		{Label: "Gemini Flash Next", ModelEnum: "MODEL_GEMINI_FLASH_NEXT"},
		{Label: "Gemini 4 Hydrogen (Low)", ModelEnum: "MODEL_GEMINI_4_HYDROGEN_LOW"},
		{Label: "Gemini 4 Hydrogen (Medium)", ModelEnum: "MODEL_GEMINI_4_HYDROGEN_MEDIUM"},
		{Label: "Gemini 4 Hydrogen (High)", ModelEnum: "MODEL_GEMINI_4_HYDROGEN_HIGH", IsDefault: true},
		{Label: "Gemini 4 Hydrogen (XHigh)", ModelEnum: "MODEL_GEMINI_4_HYDROGEN_XHIGH"},
		{Label: "Gemini 4 Neon (High)", ModelEnum: "MODEL_GEMINI_4_NEON_HIGH"},
		{Label: "Gemini 4 Neon (XHigh)", ModelEnum: "MODEL_GEMINI_4_NEON_XHIGH"},
		{Label: "Claude Opus 5.5 (Low)", ModelEnum: "MODEL_CLAUDE_OPUS_5_5_LOW"},
		{Label: "Claude Opus 5.5 (Medium)", ModelEnum: "MODEL_CLAUDE_OPUS_5_5_MEDIUM"},
		{Label: "Claude Opus 5.5 (High)", ModelEnum: "MODEL_CLAUDE_OPUS_5_5_HIGH"},
	}, nil
}

func (f *lineageFakeLS) ResolveModel(_ context.Context, q string) (lsclient.ResolvedModel, error) {
	low := strings.ToLower(strings.TrimSpace(q))
	switch {
	case low == "lite" || strings.Contains(low, "flash-lite") || strings.Contains(low, "flash lite"):
		return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_FLASH_LITE", Label: "Gemini 4 Flash Lite"}, nil
	case strings.Contains(low, "flash"):
		return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_FLASH_NEXT", Label: "Gemini Flash Next"}, nil
	case strings.Contains(low, "hydrogen-low") || strings.Contains(low, "hydrogen (low)"):
		return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_4_HYDROGEN_LOW", Label: "Gemini 4 Hydrogen (Low)"}, nil
	case strings.Contains(low, "hydrogen-medium") || strings.Contains(low, "hydrogen (medium)"):
		return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_4_HYDROGEN_MEDIUM", Label: "Gemini 4 Hydrogen (Medium)"}, nil
	case strings.Contains(low, "hydrogen-xhigh") || strings.Contains(low, "hydrogen (xhigh)"):
		return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_4_HYDROGEN_XHIGH", Label: "Gemini 4 Hydrogen (XHigh)"}, nil
	case strings.Contains(low, "opus-low") || strings.Contains(low, "opus 5.5 (low)"):
		return lsclient.ResolvedModel{Enum: "MODEL_CLAUDE_OPUS_5_5_LOW", Label: "Claude Opus 5.5 (Low)"}, nil
	case strings.Contains(low, "opus-medium") || strings.Contains(low, "opus 5.5 (medium)"):
		return lsclient.ResolvedModel{Enum: "MODEL_CLAUDE_OPUS_5_5_MEDIUM", Label: "Claude Opus 5.5 (Medium)"}, nil
	case strings.Contains(low, "opus") || strings.Contains(low, "claude"):
		return lsclient.ResolvedModel{Enum: "MODEL_CLAUDE_OPUS_5_5_HIGH", Label: "Claude Opus 5.5 (High)"}, nil
	case strings.Contains(low, "neon-high") || strings.Contains(low, "neon (high)"):
		return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_4_NEON_HIGH", Label: "Gemini 4 Neon (High)"}, nil
	case strings.Contains(low, "neon"):
		return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_4_NEON_XHIGH", Label: "Gemini 4 Neon (XHigh)"}, nil
	default:
		return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_4_HYDROGEN_HIGH", Label: "Gemini 4 Hydrogen (High)"}, nil
	}
}

func (f *lineageFakeLS) StartCascade(_ context.Context, p lsclient.StartCascadeParams) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failStartCascade {
		return "", errors.New("simulated StartCascade failure")
	}
	f.nextID++
	cid := f.nextStartConvID
	f.nextStartConvID = ""
	if cid == "" {
		cid = fmt.Sprintf("lconv-%s-%d", sanitizeName(p.AgentName), f.nextID)
	}
	f.started[cid] = p
	f.statuses[cid] = "CASCADE_RUN_STATUS_IDLE"
	f.stepCounts[cid] = 1
	return cid, nil
}

func (f *lineageFakeLS) SendUserCascadeMessage(_ context.Context, p lsclient.SendMessageParams) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sent = append(f.sent, p)
	return nil
}

func (f *lineageFakeLS) WaitForConversationFullyIdle(context.Context, string, bool) (bool, error) {
	return true, nil
}

func (f *lineageFakeLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]lsclient.TrajectorySummary, len(f.statuses))
	for cid, st := range f.statuses {
		out[cid] = lsclient.TrajectorySummary{
			CascadeID:    cid,
			TrajectoryID: "traj-" + cid,
			Status:       st,
			StepCount:    f.stepCounts[cid],
			Killed:       f.killed[cid],
			WaitingSteps: slices.Clone(f.waitingSteps[cid]),
		}
	}
	return out, nil
}

func (f *lineageFakeLS) GetCascadeTrajectory(_ context.Context, cid string) (*lsclient.TrajectorySnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	reply := `{"answers":[{"question_index":0,"selected_option_ids":["opt1"],"write_in_response":"Proceed"}]}`
	if q := f.replyQueue[cid]; len(q) > 0 {
		reply = q[0]
		f.replyQueue[cid] = q[1:]
	} else if q := f.replyQueue["*"]; len(q) > 0 {
		reply = q[0]
		f.replyQueue["*"] = q[1:]
	}
	return &lsclient.TrajectorySnapshot{
		CascadeID: cid,
		StepCount: int32(f.stepCounts[cid]),
		LastReply: reply,
	}, nil
}

func (f *lineageFakeLS) HandleAskQuestion(context.Context, string, string, uint32, []lsclient.AskQuestionEntry) error {
	return nil
}

func (f *lineageFakeLS) HandlePermission(context.Context, string, string, uint32, bool, string, string) error {
	return nil
}

func (f *lineageFakeLS) CancelCascadeInvocation(_ context.Context, cascadeID string, _ bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancelled = append(f.cancelled, cascadeID)
	f.killed[cascadeID] = true
	return nil
}

func (f *lineageFakeLS) GetCascadeTokenUsage(_ context.Context, cascadeID string) (*lsclient.TokenUsage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if u, ok := f.usageByConv[cascadeID]; ok && u != nil {
		cp := *u
		return &cp, nil
	}
	return &lsclient.TokenUsage{}, nil
}

func (f *lineageFakeLS) setUsage(convID string, input, output int64) {
	f.mu.Lock()
	f.usageByConv[convID] = &lsclient.TokenUsage{InputTokens: input, OutputTokens: output, ModelCalls: 1}
	f.stepCounts[convID]++
	f.mu.Unlock()
}

func (f *lineageFakeLS) setStepCount(convID string, steps uint32) {
	f.mu.Lock()
	f.stepCounts[convID] = steps
	if _, ok := f.statuses[convID]; !ok {
		f.statuses[convID] = "CASCADE_RUN_STATUS_RUNNING"
	}
	f.mu.Unlock()
}

func (f *lineageFakeLS) sentFor(convID string) []lsclient.SendMessageParams {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []lsclient.SendMessageParams
	for _, s := range f.sent {
		if s.CascadeID == convID {
			out = append(out, s)
		}
	}
	return out
}

func (f *lineageFakeLS) cancelledList() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.cancelled)
}

type lineageFakeFed struct {
	mu         sync.Mutex
	registered []string
	closed     []string
	dispatched []string
}

func (d *lineageFakeFed) RegisterRemoteMember(_ context.Context, swarmID string, mem *MemberRecord) (string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.registered = append(d.registered, swarmID+":"+mem.Name)
	return "call-" + mem.Name, nil
}

func (d *lineageFakeFed) DispatchRemoteTask(_ context.Context, swarmID string, mem *MemberRecord, task *TaskRecord, _ []string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.dispatched = append(d.dispatched, swarmID+":"+mem.Name+":"+task.Name)
	return nil
}

func (d *lineageFakeFed) DispatchRemoteReview(_ context.Context, swarmID string, mem *MemberRecord, task *TaskRecord, _ string, _ []byte) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.dispatched = append(d.dispatched, "review:"+swarmID+":"+mem.Name+":"+task.Name)
	return nil
}

func (d *lineageFakeFed) CloseRemoteMember(_ context.Context, swarmID string, mem *MemberRecord) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.closed = append(d.closed, swarmID+":"+mem.Name)
	return nil
}

func (d *lineageFakeFed) closedList() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.closed)
}

func newLineageTestManager(t *testing.T) (*Manager, *lineageFakeLS, string) {
	t.Helper()
	dir := t.TempDir()
	ls := newLineageFakeLS()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.SetTimingForTests(50*time.Millisecond, 10*time.Millisecond)
	t.Cleanup(func() { mgr.Close() })
	return mgr, ls, dir
}

func boolPtr(b bool) *bool { return &b }

// Helper to spawn standard dual-family verifiers on a root swarm.
func spawnDualVerifiers(t *testing.T, mgr *Manager, swarmID, coordConv string) (*MemberRecord, *MemberRecord) {
	t.Helper()
	ctx := context.Background()
	va, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      swarmID,
		CallerConvID: coordConv,
		Name:         "ver-opus",
		Role:         RoleVerifier,
		Model:        "opus-high",
		StartParked:  true,
		Brief:        "Anthropic verifier",
	})
	if err != nil {
		t.Fatalf("spawn ver-opus: %v", err)
	}
	vg, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      swarmID,
		CallerConvID: coordConv,
		Name:         "ver-hydro",
		Role:         RoleVerifier,
		Model:        "hydrogen-high",
		StartParked:  true,
		Brief:        "Google verifier",
	})
	if err != nil {
		t.Fatalf("spawn ver-hydro: %v", err)
	}
	return va, vg
}

// 1. TestFinishSwarm_AllowsAncestorCoordinator
func TestFinishSwarm_AllowsAncestorCoordinator(t *testing.T) {
	mgr, _, _ := newLineageTestManager(t)
	ctx := context.Background()
	rootCoord := "conv-root-coord"

	s0, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Root S0",
		GoalPurpose:       "Root goal",
		CoordinatorConvID: rootCoord,
		WorkspaceURIs:     []string{"file:///tmp/ws"},
	})
	if err != nil {
		t.Fatalf("InitSwarm S0: %v", err)
	}
	spawnDualVerifiers(t, mgr, s0.SwarmID, rootCoord)

	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      s0.SwarmID,
		CallerConvID: rootCoord,
		Name:         "w1",
		Role:         RoleWorker,
		Brief:        "Parent worker",
	})
	if err != nil {
		t.Fatalf("spawn w1: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:      s0.SwarmID,
		CallerConvID: rootCoord,
		Name:         "t1",
		Purpose:      "Delegate to S1",
		OwnedPaths:   []string{"pkg/**"},
	}); err != nil {
		t.Fatalf("CreateTask t1: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      s0.SwarmID,
		CallerConvID: rootCoord,
		TaskName:     "t1",
		Assignee:     "w1",
	}); err != nil {
		t.Fatalf("ClaimTask t1: %v", err)
	}

	s1, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Child S1",
		GoalPurpose:       "Child S1 goal",
		CoordinatorConvID: w1.ConversationID,
	})
	if err != nil {
		t.Fatalf("InitSwarm S1: %v", err)
	}
	w2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      s1.SwarmID,
		CallerConvID: w1.ConversationID,
		Name:         "w2",
		Role:         RoleWorker,
		Brief:        "Child worker",
	})
	if err != nil {
		t.Fatalf("spawn w2: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:      s1.SwarmID,
		CallerConvID: w1.ConversationID,
		Name:         "c1",
		Purpose:      "Delegate to S2",
		OwnedPaths:   []string{"pkg/sub/**"},
	}); err != nil {
		t.Fatalf("CreateTask c1: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      s1.SwarmID,
		CallerConvID: w1.ConversationID,
		TaskName:     "c1",
		Assignee:     "w2",
	}); err != nil {
		t.Fatalf("ClaimTask c1: %v", err)
	}

	s2, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Grandchild S2",
		GoalPurpose:       "Grandchild S2 goal",
		CoordinatorConvID: w2.ConversationID,
	})
	if err != nil {
		t.Fatalf("InitSwarm S2: %v", err)
	}

	// Unrelated conversation must be rejected.
	if _, err := mgr.FinishSwarmWithOptions(ctx, s2.SwarmID, "conv-stranger", SwarmStatusCancelled, true); err == nil {
		t.Fatalf("expected non-ancestor stranger to be rejected from finishing S2")
	}

	// Root @coordinator (depth 0) must be allowed to finish S1 (and cascade-prune S2) AND close child DB handles!
	finS1, err := mgr.FinishSwarmWithOptions(ctx, s1.SwarmID, rootCoord, SwarmStatusCancelled, true)
	if err != nil {
		t.Fatalf("expected ancestor root coordinator to finish S1, got: %v", err)
	}
	if finS1.Status != SwarmStatusCancelled {
		t.Fatalf("expected S1 status cancelled, got %s", finS1.Status)
	}
	s2Snap, ok := mgr.GetSwarm(s2.SwarmID)
	if !ok || s2Snap.Status != SwarmStatusPruned {
		t.Fatalf("expected S2 to be cascade-pruned when ancestor finished S1, got %+v", s2Snap)
	}
	// Verify child DB handles closed cleanly once inFlight==0.
	for _, cid := range []string{s1.SwarmID, s2.SwarmID} {
		ls, err := mgr.getLiveShallow(cid)
		if err != nil {
			t.Fatalf("getLiveShallow(%s): %v", cid, err)
		}
		ls.storesMu.Lock()
		isNil := ls.stores == nil
		ls.storesMu.Unlock()
		if !isNil {
			t.Fatalf("expected terminal child swarm %s stores to be closed (nil)", cid)
		}
	}
}

// 2. TestNestedChildSwarm
func TestNestedChildSwarm(t *testing.T) {
	mgr, _, tmpDir := newLineageTestManager(t)
	ctx := context.Background()

	// Create a real temp git repository to also verify MergeChildWorktree end-to-end.
	repoDir := filepath.Join(tmpDir, "repo")
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatalf("mkdir repo: %v", err)
	}
	runGit := func(dir string, args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=test", "GIT_AUTHOR_EMAIL=test@example.com", "GIT_COMMITTER_NAME=test", "GIT_COMMITTER_EMAIL=test@example.com")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, string(out))
		}
	}
	runGit(repoDir, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("root\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(repoDir, "add", "README.md")
	runGit(repoDir, "commit", "-m", "initial")

	rootCoord := "conv-nested-root"
	s0, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:                  "Parent Swarm",
		GoalPurpose:            "Implement feature with nested child swarm",
		CoordinatorConvID:      rootCoord,
		DefaultWitnessStrategy: "cross_family",
		DefaultWitnessCount:    2,
		WorkspaceURIs:          []string{"file://" + repoDir},
	})
	if err != nil {
		t.Fatalf("InitSwarm S0: %v", err)
	}
	va, vg := spawnDualVerifiers(t, mgr, s0.SwarmID, rootCoord)

	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      s0.SwarmID,
		CallerConvID: rootCoord,
		Name:         "w1",
		Role:         RoleWorker,
		Workspace:    WorkspaceWorktree,
		Brief:        "Work on pkg/a and delegate subwork",
	})
	if err != nil {
		t.Fatalf("spawn w1: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:      s0.SwarmID,
		CallerConvID: rootCoord,
		Name:         "t1",
		Purpose:      "Build pkg/a",
		OwnedPaths:   []string{"pkg/a/**"},
	}); err != nil {
		t.Fatalf("CreateTask t1: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      s0.SwarmID,
		CallerConvID: rootCoord,
		TaskName:     "t1",
		Assignee:     "w1",
	}); err != nil {
		t.Fatalf("ClaimTask t1: %v", err)
	}

	// w1 sprouts S1 WITHOUT explicit parent_swarm_id or parent_task_name -> auto-inferred!
	s1, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Child Swarm S1",
		GoalPurpose:       "Implement pkg/a sub-module",
		CoordinatorConvID: w1.ConversationID,
	})
	if err != nil {
		t.Fatalf("InitSwarm S1: %v", err)
	}
	if s1.Lineage == nil || s1.Lineage.ParentSwarmID != s0.SwarmID || s1.Lineage.ParentTaskName != "t1" || s1.Lineage.Depth != 1 {
		t.Fatalf("unexpected child lineage: %+v", s1.Lineage)
	}

	// Verify 1:N byConv stack sorted by (Depth asc, SwarmID asc).
	mems := mgr.MembershipsForConversation(w1.ConversationID)
	if len(mems) != 2 || mems[0].SwarmID != s0.SwarmID || mems[0].Depth != 0 || mems[1].SwarmID != s1.SwarmID || mems[1].Depth != 1 {
		t.Fatalf("expected deterministic [S0(d=0), S1(d=1)] memberships, got %+v", mems)
	}

	// Test ResolveTargetSwarm all 4 precedence steps!
	// Step 1: explicit swarm_id (enrolled, read-only, ancestor coordinator, reject non-enrolled non-ancestor).
	if got, err := mgr.ResolveTargetSwarm(w1.ConversationID, s0.SwarmID, "nex_board_post", "", "", ""); err != nil || got != s0.SwarmID {
		t.Fatalf("Step 1 enrolled explicit failed: got=%q err=%v", got, err)
	}
	if got, err := mgr.ResolveTargetSwarm("conv-observer", s1.SwarmID, "nex_swarm_status", "", "", ""); err != nil || got != s1.SwarmID {
		t.Fatalf("Step 1 read-only explicit failed: got=%q err=%v", got, err)
	}
	if got, err := mgr.ResolveTargetSwarm(rootCoord, s1.SwarmID, "nex_worker_manage", "prune", "", ""); err != nil || got != s1.SwarmID {
		t.Fatalf("Step 1 ancestor prune failed: got=%q err=%v", got, err)
	}
	if _, err := mgr.ResolveTargetSwarm("conv-stranger", s1.SwarmID, "nex_worker_manage", "prune", "", ""); err == nil {
		t.Fatalf("Step 1 expected stranger write rejected")
	}

	// Create child task c1 + shared-name task "shared_t" in both swarms to test Step 2!
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:      s1.SwarmID,
		CallerConvID: w1.ConversationID,
		Name:         "c1",
		Purpose:      "Implement sub.go",
		OwnedPaths:   []string{"pkg/a/sub.go"},
	}); err != nil {
		t.Fatalf("CreateTask c1: %v", err)
	}
	// Step 2: unique task_name match.
	if got, err := mgr.ResolveTargetSwarm(w1.ConversationID, "", "nex_board_post", "", "c1", ""); err != nil || got != s1.SwarmID {
		t.Fatalf("Step 2 unique task c1 failed: got=%q err=%v", got, err)
	}
	if got, err := mgr.ResolveTargetSwarm(w1.ConversationID, "", "nex_board_post", "", "t1", ""); err != nil || got != s0.SwarmID {
		t.Fatalf("Step 2 unique task t1 failed: got=%q err=%v", got, err)
	}
	// Step 3: coordinator-only tool routes to S1; nex_work_report routes to S0!
	if got, err := mgr.ResolveTargetSwarm(w1.ConversationID, "", "nex_task_create", "", "", ""); err != nil || got != s1.SwarmID {
		t.Fatalf("Step 3 coordinator-only tool failed: got=%q err=%v", got, err)
	}
	if got, err := mgr.ResolveTargetSwarm(w1.ConversationID, "", "nex_work_report", "", "", ""); err != nil || got != s0.SwarmID {
		t.Fatalf("Step 3 nex_work_report failed: got=%q err=%v", got, err)
	}
	// Step 4: multi-swarm generic tool without disambiguator must fail closed.
	if _, err := mgr.ResolveTargetSwarm(w1.ConversationID, "", "nex_board_post", "", "", ""); err == nil {
		t.Fatalf("Step 4 expected ambiguity error on generic multi-swarm call")
	}
	// Step 4: single-swarm caller routes automatically.
	if got, err := mgr.ResolveTargetSwarm(rootCoord, "", "nex_board_post", "", "", ""); err != nil || got != s0.SwarmID {
		t.Fatalf("Step 4 single active membership failed: got=%q err=%v", got, err)
	}

	// ReportWork on parent t1 while S1 is active MUST be rejected when AutoFinishChildren==false!
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID:      s0.SwarmID,
		CallerConvID: w1.ConversationID,
		TaskName:     "t1",
		Content:      "premature report",
		Summary:      "premature",
	}); err == nil {
		t.Fatalf("expected ReportWork to reject while child swarm S1 is still active")
	}

	// Spawn nested worktree child worker cw1 in S1, commit change, merge back into w1's worktree!
	cw1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      s1.SwarmID,
		CallerConvID: w1.ConversationID,
		Name:         "cw1",
		Role:         RoleWorker,
		Workspace:    WorkspaceWorktree,
		Brief:        "Write sub.go in child worktree",
	})
	if err != nil {
		t.Fatalf("spawn cw1: %v", err)
	}
	if cw1.Worktree == nil {
		t.Fatalf("expected cw1 to have isolated child worktree")
	}
	if err := os.MkdirAll(filepath.Join(cw1.Worktree.Path, "pkg", "a"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cw1.Worktree.Path, "pkg", "a", "sub.go"), []byte("package a\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(cw1.Worktree.Path, "add", "pkg/a/sub.go")
	runGit(cw1.Worktree.Path, "commit", "-m", "add sub.go")

	mergedInfo, err := mgr.MergeChildWorktree(ctx, s1.SwarmID, w1.ConversationID, "cw1", "")
	if err != nil {
		t.Fatalf("MergeChildWorktree: %v", err)
	}
	if mergedInfo.MergedCommit == "" {
		t.Fatalf("expected MergedCommit to be populated on merged worktree info")
	}
	if _, err := os.Stat(filepath.Join(w1.Worktree.Path, "pkg", "a", "sub.go")); err != nil {
		t.Fatalf("expected merged file pkg/a/sub.go in parent worktree %s: %v", w1.Worktree.Path, err)
	}

	// Execute c1 in S1 with lazy inherited cross-family verifiers from S0!
	claimedC1, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      s1.SwarmID,
		CallerConvID: w1.ConversationID,
		TaskName:     "c1",
		Assignee:     "cw1",
	})
	if err != nil {
		t.Fatalf("ClaimTask c1: %v", err)
	}
	if len(claimedC1.RequiredWitnesses) != 2 {
		t.Fatalf("expected 2 lazy cross-family witnesses on c1, got %v", claimedC1.RequiredWitnesses)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID:      s1.SwarmID,
		CallerConvID: cw1.ConversationID,
		TaskName:     "c1",
		Content:      "Implemented pkg/a/sub.go and verified.",
		Summary:      "sub.go done",
	}); err != nil {
		t.Fatalf("ReportWork c1: %v", err)
	}
	for _, wConv := range []string{va.ConversationID, vg.ConversationID} {
		if _, err := mgr.WitnessReview(WitnessReviewRequest{
			SwarmID:      s1.SwarmID,
			CallerConvID: wConv,
			TaskName:     "c1",
			Dissent:      false,
			Assessment:   "Verified sub.go cleanly.",
		}); err != nil {
			t.Fatalf("WitnessReview c1: %v", err)
		}
	}
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID:      s1.SwarmID,
		CallerConvID: w1.ConversationID,
		TaskName:     "c1",
		Outcome:      "accept",
		Reason:       "approved by both families",
	}); err != nil {
		t.Fatalf("ResolveTask c1: %v", err)
	}

	// ReportWork on parent t1 with AutoFinishChildren: true -> finishes S1 outside S0.mu & pins signed rollup!
	repT1, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID:            s0.SwarmID,
		CallerConvID:       w1.ConversationID,
		TaskName:           "t1",
		Content:            "Completed pkg/a via child swarm S1.",
		Summary:            "t1 done with child rollup",
		AutoFinishChildren: true,
	})
	if err != nil {
		t.Fatalf("ReportWork t1 with AutoFinishChildren: %v", err)
	}
	if repT1.ReportAttestation == nil || len(repT1.ReportAttestation.MetadataHash) != 64 {
		t.Fatalf("expected 64-hex child rollup MetadataHash on ReportAttestation, got %+v", repT1.ReportAttestation)
	}
	if len(repT1.ChildRollupDigests) != 1 || repT1.ChildRollupDigests[0] != repT1.ReportAttestation.MetadataHash {
		t.Fatalf("expected ChildRollupDigests to match MetadataHash, got %v vs %s", repT1.ChildRollupDigests, repT1.ReportAttestation.MetadataHash)
	}
	for _, wConv := range []string{va.ConversationID, vg.ConversationID} {
		if _, err := mgr.WitnessReview(WitnessReviewRequest{
			SwarmID:      s0.SwarmID,
			CallerConvID: wConv,
			TaskName:     "t1",
			Dissent:      false,
			Assessment:   "Parent t1 verified with child rollup.",
		}); err != nil {
			t.Fatalf("WitnessReview t1: %v", err)
		}
	}
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID:      s0.SwarmID,
		CallerConvID: rootCoord,
		TaskName:     "t1",
		Outcome:      "accept",
		Reason:       "all verified",
	}); err != nil {
		t.Fatalf("ResolveTask t1: %v", err)
	}

	// VerifySwarmTree + BuildSwarmTreeSummary!
	treeRep, err := mgr.VerifySwarmTree(s0.SwarmID, false)
	if err != nil {
		t.Fatalf("VerifySwarmTree: %v", err)
	}
	if !treeRep.AllVerified || !treeRep.DelegationVerified || !treeRep.CrossTreeIndependent || len(treeRep.Children) != 1 {
		t.Fatalf("expected full verified tree with 1 child, got %+v", treeRep)
	}
	treeNode, err := mgr.BuildSwarmTreeSummary(s0.SwarmID)
	if err != nil {
		t.Fatalf("BuildSwarmTreeSummary: %v", err)
	}
	if treeNode.Summary.Depth != 0 || len(treeNode.Children) != 1 || treeNode.Children[0].Summary.Depth != 1 || treeNode.Children[0].Summary.ParentTaskName != "t1" {
		t.Fatalf("unexpected BuildSwarmTreeSummary: %+v", treeNode)
	}
}

// 3. TestDelegationGrant
func TestDelegationGrant(t *testing.T) {
	mgr, _, _ := newLineageTestManager(t)
	ctx := context.Background()
	rootCoord := "conv-grant-root"

	s0, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Grant Root",
		GoalPurpose:       "Test delegation grants",
		CoordinatorConvID: rootCoord,
		Recursion: &RecursionPolicy{
			MaxDepth:             4,
			MaxChildrenPerNode:   5,
			DefaultChildShareBps: 2500,
			AllowParallelBranch:  true,
		},
		TTLSeconds: 120,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	spawnDualVerifiers(t, mgr, s0.SwarmID, rootCoord)
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w1", Role: RoleWorker, Brief: "w1"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = mgr.CreateTask(CreateTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "t1", Purpose: "p1", OwnedPaths: []string{"src/**"}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = mgr.ClaimTask(ClaimTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t1", Assignee: "w1"})
	if err != nil {
		t.Fatal(err)
	}

	s1, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Grant Child",
		GoalPurpose:       "Child grant check",
		CoordinatorConvID: w1.ConversationID,
		PathEnvelope:      []string{"src/a/**"},
		Recursion: &RecursionPolicy{
			MaxDepth:            10, // Attempt to widen beyond parent's 4 -> must clamp to 4!
			MaxChildrenPerNode:  20, // Attempt to widen beyond parent's 5 -> must clamp to 5!
			AllowParallelBranch: false,
		},
	})
	if err != nil {
		t.Fatalf("InitSwarm S1: %v", err)
	}
	grant := s1.Lineage.DelegationGrant
	if grant == nil {
		t.Fatalf("expected DelegationGrant on S1")
	}
	if len(grant.Nonce) != 32 || grant.IssuedAtUTC == "" || grant.ExpiresAtUTC == "" {
		t.Fatalf("expected 32-hex nonce + timestamps on grant, got %+v", grant)
	}
	if grant.ParentAuthorityPub.ID() != grant.ParentAuthority {
		t.Fatalf("ParentAuthorityPub.ID() mismatch")
	}
	if grant.Policy.MaxDepth != 4 || grant.Policy.MaxChildrenPerNode != 5 || grant.Policy.DefaultChildShareBps != 2500 || grant.Policy.AllowParallelBranch {
		t.Fatalf("expected monotonic narrowed policy, got %+v", grant.Policy)
	}

	// Verify offline with VerifyDelegationGrant & VerifyGrantChain.
	if err := VerifyDelegationGrant(grant, &grant.ParentAuthorityPub, time.Now().UTC()); err != nil {
		t.Fatalf("VerifyDelegationGrant failed: %v", err)
	}
	if err := VerifyGrantChain(s1.Lineage.GrantChain, grant, &grant.ParentAuthorityPub, time.Now().UTC()); err != nil {
		t.Fatalf("VerifyGrantChain failed: %v", err)
	}

	// Verify expiry rejection.
	if err := VerifyDelegationGrant(grant, nil, time.Now().UTC().Add(10*time.Minute)); err == nil {
		t.Fatalf("expected expired DelegationGrant to fail verification")
	}

	// Verify tamper rejection (modifying PathEnvelope breaks Ed25519 signature).
	tampered := *grant
	tampered.PathEnvelope = []string{"**"}
	if err := VerifyDelegationGrant(&tampered, nil, time.Now().UTC()); err == nil {
		t.Fatalf("expected tampered DelegationGrant to fail Ed25519 verification")
	}

	// Verify ConstraintsHash committed into child GoalSpec!
	ls1, err := mgr.getLiveShallow(s1.SwarmID)
	if err != nil {
		t.Fatal(err)
	}
	stores1, _, rel1, err := mgr.acquireSwarmStores(ls1)
	if err != nil {
		t.Fatal(err)
	}
	defer rel1()
	plan1, err := stores1.Goals.View(s1.NexumGoalID)
	if err != nil {
		t.Fatal(err)
	}
	if plan1.Spec.ConstraintsHash != DelegationGrantHash(*grant) {
		t.Fatalf("expected GoalSpec.ConstraintsHash == DelegationGrantHash, got %s vs %s", plan1.Spec.ConstraintsHash, DelegationGrantHash(*grant))
	}
}

// 4. TestCrossTreeWitnessIndependence
func TestCrossTreeWitnessIndependence(t *testing.T) {
	mgr, ls, _ := newLineageTestManager(t)
	ctx := context.Background()
	rootCoord := "conv-indep-root"

	s0, err := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "Indep Root", GoalPurpose: "Cross-tree test", CoordinatorConvID: rootCoord})
	if err != nil {
		t.Fatal(err)
	}
	va, _ := spawnDualVerifiers(t, mgr, s0.SwarmID, rootCoord)
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w1", Role: RoleWorker, Brief: "w1"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = mgr.CreateTask(CreateTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "t1", Purpose: "p1", OwnedPaths: []string{"a/**"}})
	if err != nil {
		t.Fatal(err)
	}
	// Non-coordinator worker forbidden from supplying req.Witness or req.Witnesses!
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      s0.SwarmID,
		CallerConvID: w1.ConversationID,
		TaskName:     "t1",
		Witness:      "ver-opus",
	}); err == nil {
		t.Fatalf("expected worker supplying req.Witness to be rejected")
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      s0.SwarmID,
		CallerConvID: w1.ConversationID,
		TaskName:     "t1",
		Witnesses:    []string{"ver-opus"},
	}); err == nil {
		t.Fatalf("expected worker supplying req.Witnesses to be rejected")
	}

	// Coordinator claims t1 for w1 with ver-opus as required witness.
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      s0.SwarmID,
		CallerConvID: rootCoord,
		TaskName:     "t1",
		Assignee:     "w1",
		Witness:      "ver-opus",
	}); err != nil {
		t.Fatalf("ClaimTask t1: %v", err)
	}

	// Sprout S1 with inherit_verifiers=false to test depth>0 RoleCoordinator rejection!
	s1, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "No-Inherit Child",
		GoalPurpose:       "Test depth>0 witness rules",
		CoordinatorConvID: w1.ConversationID,
		InheritVerifiers:  boolPtr(false),
	})
	if err != nil {
		t.Fatalf("InitSwarm S1: %v", err)
	}
	// Explicitly requesting @coordinator as witness on child CreateTask MUST fail.
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:      s1.SwarmID,
		CallerConvID: w1.ConversationID,
		Name:         "bad_coord_wit",
		Purpose:      "fail",
		OwnedPaths:   []string{"a/x.go"},
		Witnesses:    []string{RoleCoordinator},
	}); err == nil {
		t.Fatalf("expected RoleCoordinator witness on child CreateTask to be rejected")
	}

	cw1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s1.SwarmID, CallerConvID: w1.ConversationID, Name: "cw1", Role: RoleWorker, Brief: "cw1"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = mgr.CreateTask(CreateTaskRequest{SwarmID: s1.SwarmID, CallerConvID: w1.ConversationID, Name: "c1", Purpose: "c1", OwnedPaths: []string{"a/1.go"}})
	if err != nil {
		t.Fatal(err)
	}
	// Default fallback at depth > 0 with zero verifiers MUST fail closed (never fall back to @coordinator)!
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: s1.SwarmID, CallerConvID: w1.ConversationID, TaskName: "c1", Assignee: "cw1"}); err == nil {
		t.Fatalf("expected child ClaimTask with 0 verifiers to fail closed instead of falling back to @coordinator")
	}
	// Explicitly requesting @coordinator at ClaimTask MUST fail!
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: s1.SwarmID, CallerConvID: w1.ConversationID, TaskName: "c1", Assignee: "cw1", Witness: RoleCoordinator}); err == nil {
		t.Fatalf("expected explicit RoleCoordinator witness on child ClaimTask to be rejected")
	}

	// Block AncestorWitnessIDs (ver-opus's ConversationID) from spawning as a worker in descendant S1!
	ls.mu.Lock()
	ls.nextStartConvID = va.ConversationID
	ls.mu.Unlock()
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      s1.SwarmID,
		CallerConvID: w1.ConversationID,
		Name:         "evil-worker",
		Role:         RoleWorker,
		Brief:        "attempt ancestor witness reuse",
	}); err == nil {
		t.Fatalf("expected spawning ancestor witness ConversationID %q as child worker to be blocked", va.ConversationID)
	}

	// ConversationID disjointness even with a FRESH vault PublicID: spawn a verifier that shares cw1's ConversationID!
	ls.mu.Lock()
	ls.nextStartConvID = cw1.ConversationID
	ls.mu.Unlock()
	_, err = mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      s1.SwarmID,
		CallerConvID: w1.ConversationID,
		Name:         "same-conv-ver",
		Role:         RoleVerifier,
		StartParked:  true,
		Brief:        "same conv as cw1",
	})
	if err != nil {
		t.Fatalf("spawn same-conv-ver: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      s1.SwarmID,
		CallerConvID: w1.ConversationID,
		TaskName:     "c1",
		Assignee:     "cw1",
		Witness:      "same-conv-ver",
	}); err == nil {
		t.Fatalf("expected ConversationID overlap between worker cw1 and witness same-conv-ver to be rejected despite distinct PublicIDs")
	}
}

// 5. TestInheritedVerifierNotKilledOnChildFinish
func TestInheritedVerifierNotKilledOnChildFinish(t *testing.T) {
	mgr, ls, dir := newLineageTestManager(t)
	fed := &lineageFakeFed{}
	mgr.SetFederationDispatcher(fed)
	ctx := context.Background()
	rootCoord := "conv-detach-root"

	s0, err := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "Detach Root", GoalPurpose: "Detach test", CoordinatorConvID: rootCoord})
	if err != nil {
		t.Fatal(err)
	}
	va, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "ver-local", Role: RoleVerifier, Model: "opus-high", StartParked: true, Brief: "local ver",
	})
	if err != nil {
		t.Fatal(err)
	}
	vr, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "ver-remote", Role: RoleVerifier, Model: "hydrogen-high", Transport: TransportComlink, ComlinkPeer: "peer-1", StartParked: true, Brief: "remote ver",
	})
	if err != nil {
		t.Fatal(err)
	}
	// Create a fake brain transcript for ver-local to prove archiveMemberTranscript is NOT called on detach.
	brainDir := filepath.Join(dir, "brain")
	mgr.SetBrainDirForTests(brainDir)
	tPath := filepath.Join(brainDir, va.ConversationID, ".system_generated", "logs")
	if err := os.MkdirAll(tPath, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tPath, "transcript.jsonl"), []byte(`{"step":1}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w1", Role: RoleWorker, Brief: "w1"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = mgr.CreateTask(CreateTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "t1", Purpose: "p1", OwnedPaths: []string{"p/**"}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = mgr.ClaimTask(ClaimTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t1", Assignee: "w1"})
	if err != nil {
		t.Fatal(err)
	}

	s1, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:                  "Child Detach",
		GoalPurpose:            "Test shared verifier detach",
		CoordinatorConvID:      w1.ConversationID,
		DefaultWitnessStrategy: "cross_family",
		DefaultWitnessCount:    2,
	})
	if err != nil {
		t.Fatal(err)
	}
	cw1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s1.SwarmID, CallerConvID: w1.ConversationID, Name: "cw1", Role: RoleWorker, Brief: "cw1"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = mgr.CreateTask(CreateTaskRequest{SwarmID: s1.SwarmID, CallerConvID: w1.ConversationID, Name: "c1", Purpose: "c1", OwnedPaths: []string{"p/a.go"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: s1.SwarmID, CallerConvID: w1.ConversationID, TaskName: "c1", Assignee: "cw1"}); err != nil {
		t.Fatal(err)
	}

	// KillMember on S1 for inherited ver-local MUST detach without cancelling/archiving/deleting active_convs!
	kRes, err := mgr.KillMember(ctx, s1.SwarmID, w1.ConversationID, "ver-local", false)
	if err != nil {
		t.Fatalf("KillMember inherited ver-local: %v", err)
	}
	if kRes.ArchivedTranscript != "" {
		t.Fatalf("expected NO transcript archival for detached inherited verifier, got %q", kRes.ArchivedTranscript)
	}
	if slices.Contains(ls.cancelledList(), va.ConversationID) {
		t.Fatalf("inherited ver-local must NOT be cancelled on child KillMember!")
	}
	if _, err := os.Stat(activeconv.ShardPath(dir, va.ConversationID)); err != nil {
		t.Fatalf("expected ver-local active_convs shard to remain alive for S0: %v", err)
	}

	// FinishSwarmWithOptions(killMembers=true) on S1 MUST detach inherited ver-remote without CloseRemoteMember, while killing owned cw1!
	if _, err := mgr.FinishSwarmWithOptions(ctx, s1.SwarmID, w1.ConversationID, SwarmStatusCancelled, true); err != nil {
		t.Fatalf("FinishSwarmWithOptions S1: %v", err)
	}
	if slices.Contains(ls.cancelledList(), va.ConversationID) {
		t.Fatalf("ver-local must NOT be cancelled on child FinishSwarm")
	}
	if !slices.Contains(ls.cancelledList(), cw1.ConversationID) {
		t.Fatalf("owned child worker cw1 SHOULD be cancelled on child FinishSwarm")
	}
	if slices.Contains(fed.closedList(), s1.SwarmID+":"+vr.Name) || slices.Contains(fed.closedList(), s0.SwarmID+":"+vr.Name) {
		t.Fatalf("inherited remote verifier ver-remote must NOT be closed on child FinishSwarm, got %v", fed.closedList())
	}
	// Verify S0's ver-local shard STILL exists and lists S0.
	meta, ok, rErr := activeconv.ReadConvMeta(dir, va.ConversationID)
	if rErr != nil || !ok || len(meta.Swarms) != 1 || meta.Swarms[0].SwarmID != s0.SwarmID {
		t.Fatalf("expected ver-local active_convs to still contain S0 only, got ok=%v err=%v meta=%+v", ok, rErr, meta)
	}

	// Now finish root S0 -> owned ver-local and ver-remote SHOULD be cancelled/closed!
	if _, err := mgr.FinishSwarmWithOptions(ctx, s0.SwarmID, rootCoord, SwarmStatusCancelled, true); err != nil {
		t.Fatalf("FinishSwarmWithOptions S0: %v", err)
	}
	if !slices.Contains(ls.cancelledList(), va.ConversationID) {
		t.Fatalf("expected root S0 finish to cancel owned ver-local")
	}
	if !slices.Contains(fed.closedList(), s0.SwarmID+":"+vr.Name) {
		t.Fatalf("expected root S0 finish to close owned remote ver-remote")
	}
}

// 6. TestLazyVerifierPoolAndAutoScale
func TestLazyVerifierPoolAndAutoScale(t *testing.T) {
	mgr, _, _ := newLineageTestManager(t)
	ctx := context.Background()
	rootCoord := "conv-pool-root"

	s0, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:                  "Pool Root",
		GoalPurpose:            "Lazy verifier pool test",
		CoordinatorConvID:      rootCoord,
		DefaultWitnessStrategy: "cross_family",
		DefaultWitnessCount:    2,
	})
	if err != nil {
		t.Fatal(err)
	}
	va, vg := spawnDualVerifiers(t, mgr, s0.SwarmID, rootCoord)
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w1", Role: RoleWorker, Brief: "w1"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = mgr.CreateTask(CreateTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "t1", Purpose: "p1", OwnedPaths: []string{"x/**"}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = mgr.ClaimTask(ClaimTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t1", Assignee: "w1"})
	if err != nil {
		t.Fatal(err)
	}

	// Sprouting S1 with default inherit_verifiers=true MUST NOT eagerly copy S0's verifiers!
	s1, err := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "Lazy Child", GoalPurpose: "Lazy attach", CoordinatorConvID: w1.ConversationID})
	if err != nil {
		t.Fatal(err)
	}
	if len(s1.Members) != 1 {
		t.Fatalf("expected NO eager verifier copy on child sprout (len(Members)==1), got %d", len(s1.Members))
	}
	if s1.Lineage.VerifierPoolSwarmID != s0.SwarmID {
		t.Fatalf("expected VerifierPoolSwarmID=%s, got %s", s0.SwarmID, s1.Lineage.VerifierPoolSwarmID)
	}

	// Claim 1 task -> lazily attaches va & vg with Inherited=true; child vault MUST NOT have verifier private keys!
	cw1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s1.SwarmID, CallerConvID: w1.ConversationID, Name: "cw1", Role: RoleWorker, Brief: "cw1"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = mgr.CreateTask(CreateTaskRequest{SwarmID: s1.SwarmID, CallerConvID: w1.ConversationID, Name: "c1", Purpose: "c1", OwnedPaths: []string{"x/1.go"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: s1.SwarmID, CallerConvID: w1.ConversationID, TaskName: "c1", Assignee: "cw1"}); err != nil {
		t.Fatalf("ClaimTask c1: %v", err)
	}
	ls1, _ := mgr.getLiveShallow(s1.SwarmID)
	if _, _, hasKey, _ := ls1.vault.Identity(va.Name); hasKey {
		t.Fatalf("child vault MUST NOT hold pool verifier %s private key!", va.Name)
	}
	// Report & review using pool verifier vault!
	if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: s1.SwarmID, CallerConvID: cw1.ConversationID, TaskName: "c1", Content: "done"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: s1.SwarmID, CallerConvID: va.ConversationID, TaskName: "c1", Assessment: "signed via S0 vault"}); err != nil {
		t.Fatalf("pool verifier review via S0 vault failed: %v", err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: s1.SwarmID, CallerConvID: vg.ConversationID, TaskName: "c1", Assessment: "signed via S0 vault"}); err != nil {
		t.Fatalf("pool verifier review via S0 vault failed: %v", err)
	}
	// Verify child proof checks out offline with pool-signed WitnessReviews!
	pr, err := mgr.VerifySwarmProofs(s1.SwarmID, false)
	if err != nil || !pr.AllVerified {
		t.Fatalf("expected pool-signed child proofs verified, err=%v rep=%+v", err, pr)
	}

	// Verify 2:1 Anthropic:Google allocation when Anthropic EMA > 1.8x Google EMA for >=3 auto verifiers.
	mgr.LatencyTracker().Record("anthropic", 3000*time.Millisecond)
	mgr.LatencyTracker().Record("google", 500*time.Millisecond)
	models := []string{
		resolveAutoModelWithLatency(RoleVerifier, 4, 0, 3, "", mgr.LatencyTracker()),
		resolveAutoModelWithLatency(RoleVerifier, 4, 1, 3, "", mgr.LatencyTracker()),
		resolveAutoModelWithLatency(RoleVerifier, 4, 2, 3, "", mgr.LatencyTracker()),
	}
	if models[0] != "opus-high" || models[1] != "opus-high" || models[2] != "flash-next" {
		t.Fatalf("expected 2:1 Anthropic:Google auto verifier ratio, got %v", models)
	}

	// Verify ReviewsCompleted >= 10 sets NeedsRotation=true.
	ls1.mu.Lock()
	ls1.state.Members[va.Name].ReviewsCompleted = VerifierRotationThreshold - 1
	ls1.mu.Unlock()
	_, err = mgr.CreateTask(CreateTaskRequest{SwarmID: s1.SwarmID, CallerConvID: w1.ConversationID, Name: "c2", Purpose: "c2", OwnedPaths: []string{"x/2.go"}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = mgr.ClaimTask(ClaimTaskRequest{SwarmID: s1.SwarmID, CallerConvID: w1.ConversationID, TaskName: "c2", Assignee: "cw1"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = mgr.ReportWork(ReportWorkRequest{SwarmID: s1.SwarmID, CallerConvID: cw1.ConversationID, TaskName: "c2", Content: "done2"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = mgr.WitnessReview(WitnessReviewRequest{SwarmID: s1.SwarmID, CallerConvID: va.ConversationID, TaskName: "c2", Assessment: "10th review"})
	if err != nil {
		t.Fatal(err)
	}
	s1Snap, _ := mgr.GetSwarm(s1.SwarmID)
	if !s1Snap.Members[va.Name].NeedsRotation || s1Snap.Members[va.Name].ReviewsCompleted != VerifierRotationThreshold {
		t.Fatalf("expected NeedsRotation=true at ReviewsCompleted=10, got %+v", s1Snap.Members[va.Name])
	}

	// Test async auto-scale when queue depth > 4 (skipping frozen AIMD family!).
	// Freeze google in AIMD so ONLY anthropic auto-scales!
	mgr.QuotaController().UpdateFromModels([]lsclient.ModelInfo{
		{ModelEnum: "MODEL_GEMINI_4_HYDROGEN_HIGH", Label: "Gemini 4 Hydrogen (High)", QuotaKnown: true, QuotaPct: 1.0, Disabled: true},
		{ModelEnum: "MODEL_CLAUDE_OPUS_5_5_HIGH", Label: "Claude Opus 5.5 (High)", QuotaKnown: true, QuotaPct: 90.0},
	})
	ls0, _ := mgr.getLiveShallow(s0.SwarmID)
	ls0.treeTracker.AdjustPoolVerifierInFlight(s0.SwarmID, va.Name, 6)
	ls0.treeTracker.AdjustPoolVerifierInFlight(s0.SwarmID, vg.Name, 6)
	mgr.autoScalePoolVerifierAsync(s0.SwarmID, "google")    // frozen -> must skip!
	mgr.autoScalePoolVerifierAsync(s0.SwarmID, "anthropic") // unfrozen -> must spawn fresh parked verifier!
	s0After, _ := mgr.GetSwarm(s0.SwarmID)
	anthCount, googCount := 0, 0
	for _, m := range s0After.Members {
		if m != nil && m.Role == RoleVerifier && m.State != MemberStateKilled {
			if m.ModelFamily == "anthropic" {
				anthCount++
			} else if m.ModelFamily == "google" {
				googCount++
			}
		}
	}
	if anthCount != 2 || googCount != 1 {
		t.Fatalf("expected auto-scale to add 1 anthropic verifier and skip frozen google (anth=2, goog=1), got anth=%d goog=%d", anthCount, googCount)
	}
	// Second immediate call within 30s cooldown must be skipped!
	mgr.autoScalePoolVerifierAsync(s0.SwarmID, "anthropic")
	s0After2, _ := mgr.GetSwarm(s0.SwarmID)
	anthCount2 := 0
	for _, m := range s0After2.Members {
		if m != nil && m.Role == RoleVerifier && m.State != MemberStateKilled && m.ModelFamily == "anthropic" {
			anthCount2++
		}
	}
	if anthCount2 != 2 {
		t.Fatalf("expected 30s cooldown to prevent duplicate immediate auto-scale, got %d anthropic verifiers", anthCount2)
	}
}

// 7. TestMultiSwarmMarkWaitAndStopGuard
func TestMultiSwarmMarkWaitAndStopGuard(t *testing.T) {
	mgr, ls, _ := newLineageTestManager(t)
	ctx := context.Background()
	rootCoord := "conv-mw-root"

	s0, err := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "MW Root", GoalPurpose: "Multi-swarm wait test", CoordinatorConvID: rootCoord})
	if err != nil {
		t.Fatal(err)
	}
	va, _ := spawnDualVerifiers(t, mgr, s0.SwarmID, rootCoord)
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w1", Role: RoleWorker, Brief: "w1"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = mgr.CreateTask(CreateTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "t1", Purpose: "p1", OwnedPaths: []string{"m/**"}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = mgr.ClaimTask(ClaimTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t1", Assignee: "w1"})
	if err != nil {
		t.Fatal(err)
	}
	s1, err := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "MW Child", GoalPurpose: "Child MW", CoordinatorConvID: w1.ConversationID})
	if err != nil {
		t.Fatal(err)
	}

	// Unparked w1: CheckStopGuard must exempt delegated t1, yet block because child swarm S1 isn't explicitly parked.
	cont, reason := mgr.CheckStopGuard(w1.ConversationID)
	if !cont || strings.Contains(reason, "TaskLease \"t1\"") {
		t.Fatalf("expected CheckStopGuard to exempt delegated t1 and require child swarm parking, got cont=%v reason=%q", cont, reason)
	}

	// Post unread @w1 mention in S0 -> MarkWaitMulti MUST refuse to park!
	if _, err := mgr.PostBoard(PostBoardRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Text: "@w1 check parent urgent note"}); err != nil {
		t.Fatal(err)
	}
	wRes, err := mgr.MarkWaitMulti(w1.ConversationID, "all", "")
	if err != nil {
		t.Fatalf("MarkWaitMulti: %v", err)
	}
	if wRes.Parked {
		t.Fatalf("expected MarkWaitMulti to refuse parking while S0 has unread @w1 mention")
	}

	// Now that unread mention was surfaced & cursor advanced, second MarkWaitMulti parks S1(events) + S0(mentions)!
	wRes, err = mgr.MarkWaitMulti(w1.ConversationID, "all", "")
	if err != nil || !wRes.Parked {
		t.Fatalf("expected MarkWaitMulti to park cleanly, res=%+v err=%v", wRes, err)
	}
	s0Snap, _ := mgr.GetSwarm(s0.SwarmID)
	s1Snap, _ := mgr.GetSwarm(s1.SwarmID)
	if s0Snap.Members["w1"].WakeMode != WakeModeMentions || !s0Snap.Members["w1"].WaitingExplicit {
		t.Fatalf("expected S0 w1 parked with WakeModeMentions, got %+v", s0Snap.Members["w1"])
	}
	if s1Snap.Members[RoleCoordinator].WakeMode != WakeModeEvents || !s1Snap.Members[RoleCoordinator].WaitingExplicit {
		t.Fatalf("expected S1 @coordinator parked with WakeModeEvents, got %+v", s1Snap.Members[RoleCoordinator])
	}
	if cont, reason := mgr.CheckStopGuard(w1.ConversationID); cont {
		t.Fatalf("expected CheckStopGuard to allow stop when parked across both swarms, got reason=%q", reason)
	}

	// Post-wait targeted mention in S0 -> CheckStopGuard catches it and wakes!
	if _, err := mgr.PostBoard(PostBoardRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Text: "@w1 urgent abort"}); err != nil {
		t.Fatal(err)
	}
	if cont, reason := mgr.CheckStopGuard(w1.ConversationID); !cont || !strings.Contains(reason, "urgent abort") {
		t.Fatalf("expected CheckStopGuard to catch post-wait parent mention, got cont=%v reason=%q", cont, reason)
	}

	// Multi-swarm wake prefix check via wakeRouter!
	time.Sleep(80 * time.Millisecond)
	sentW1 := ls.sentFor(w1.ConversationID)
	foundMultiHeader := false
	for _, msg := range sentW1 {
		if strings.Contains(msg.Prompt, fmt.Sprintf("[Nectere Wake swarm=%s (", s0.SwarmID)) {
			foundMultiHeader = true
			break
		}
	}
	if !foundMultiHeader {
		t.Fatalf("expected multi-swarm wake header [Nectere Wake swarm=%s (... d=0) #...], got %+v", s0.SwarmID, sentW1)
	}

	// BuildPreInvocationDelta ordering: parent (d=0) appears BEFORE child (d=1) and includes explicit swarm_id!
	cw1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s1.SwarmID, CallerConvID: w1.ConversationID, Name: "cw1", Role: RoleWorker, Brief: "cw1"})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = mgr.PostBoard(PostBoardRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Text: "@w1 parent delta first"})
	_, _ = mgr.PostBoard(PostBoardRequest{SwarmID: s1.SwarmID, CallerConvID: cw1.ConversationID, Text: "@coordinator child delta second"})
	delta := mgr.BuildPreInvocationDelta(w1.ConversationID)
	idxParent := strings.Index(delta, fmt.Sprintf("swarm_id=%q", s0.SwarmID))
	idxChild := strings.Index(delta, fmt.Sprintf("swarm_id=%q", s1.SwarmID))
	if idxParent < 0 || idxChild < 0 || idxParent > idxChild {
		t.Fatalf("expected parent delta before child delta, got:\n%s", delta)
	}

	// 8-swarm cap in BuildPreInvocationDelta for a shared verifier enrolled in 10 active swarms!
	for i := 0; i < 10; i++ {
		sub, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:             fmt.Sprintf("Cap Root %d", i),
			GoalPurpose:       "Cap test",
			CoordinatorConvID: fmt.Sprintf("conv-cap-coord-%d", i),
		})
		if err != nil {
			t.Fatal(err)
		}
		lsSub, _ := mgr.getLiveShallow(sub.SwarmID)
		lsSub.mu.Lock()
		lsSub.state.Members[va.Name] = &MemberRecord{
			Name: va.Name, Role: RoleVerifier, ConversationID: va.ConversationID, PublicID: va.PublicID,
			State: MemberStateWaiting, Inherited: true, LastSeenPromptSeq: 0,
		}
		_, _ = lsSub.appendBoardLocked(BoardEntry{Kind: BoardKindChat, Action: "post", Author: RoleCoordinator, Mentions: []string{va.Name}, Text: "@ver-opus ping"})
		lsSub.mu.Unlock()
		mgr.addConvMembership(va.ConversationID, ConvMembership{SwarmID: sub.SwarmID, MemberName: va.Name, Role: RoleVerifier, Depth: 1})
	}
	verDelta := mgr.BuildPreInvocationDelta(va.ConversationID)
	if count := strings.Count(verDelta, "<nectere_board_delta "); count > 8 {
		t.Fatalf("expected BuildPreInvocationDelta capped at <= 8 swarms, got %d blocks", count)
	}
}

// 8. TestWatchdogSkipsDelegatedActiveTask
func TestWatchdogSkipsDelegatedActiveTask(t *testing.T) {
	mgr, ls, _ := newLineageTestManager(t)
	ctx := context.Background()
	rootCoord := "conv-wd-root"

	// Verify lowered witness stall timeout (45s) and preserved 90s escalation threshold.
	if defaultWitnessStallTimeout != 45*time.Second || defaultWitnessEscalateTimeout != 90*time.Second {
		t.Fatalf("expected 45s witness re-wake / 90s escalation defaults, got %v / %v", defaultWitnessStallTimeout, defaultWitnessEscalateTimeout)
	}

	s0, err := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "WD Root", GoalPurpose: "Watchdog delegation test", CoordinatorConvID: rootCoord})
	if err != nil {
		t.Fatal(err)
	}
	spawnDualVerifiers(t, mgr, s0.SwarmID, rootCoord)
	w1, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w1", Role: RoleWorker, Brief: "w1"})
	w2, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w2", Role: RoleWorker, Brief: "w2"})
	_, _ = mgr.CreateTask(CreateTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "t_deleg", Purpose: "delegated", OwnedPaths: []string{"d1/**"}})
	_, _ = mgr.CreateTask(CreateTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "t_plain", Purpose: "plain", OwnedPaths: []string{"d2/**"}})
	_, _ = mgr.ClaimTask(ClaimTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t_deleg", Assignee: "w1"})
	_, _ = mgr.ClaimTask(ClaimTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t_plain", Assignee: "w2"})

	// w1 sprouts active child S1 for t_deleg.
	if _, err := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "WD Child", GoalPurpose: "child", CoordinatorConvID: w1.ConversationID}); err != nil {
		t.Fatal(err)
	}

	// Age both tasks past activeTimeout!
	ls0, _ := mgr.getLiveShallow(s0.SwarmID)
	old := time.Now().UTC().Add(-2 * time.Minute)
	ls0.mu.Lock()
	ls0.state.Tasks["t_deleg"].UpdatedAt = old
	ls0.state.Tasks["t_plain"].UpdatedAt = old
	ls0.state.Members["w1"].LastActiveAt = old
	ls0.state.Members["w2"].LastActiveAt = old
	ls0.mu.Unlock()

	_, _, _, stalledActive := mgr.collectWatchdogState(45*time.Second, 30*time.Second)
	for _, sa := range stalledActive {
		if sa.taskName == "t_deleg" {
			t.Fatalf("watchdog MUST skip stalledActiveTask on delegated parent task t_deleg while child is active!")
		}
	}
	foundPlain := slices.ContainsFunc(stalledActive, func(sa stalledActiveTask) bool { return sa.taskName == "t_plain" })
	if !foundPlain {
		t.Fatalf("expected non-delegated active task t_plain to still be flagged by watchdog, got %+v", stalledActive)
	}

	// Verify deterministic ClientMessageID in answerWorkerQuestions!
	ws := lsclient.WaitingStep{
		ConversationID: w2.ConversationID,
		TrajectoryID:   "traj-w2",
		StepIndex:      7,
		Kind:           "ask_question",
		Questions:      []lsclient.AskQuestionEntry{{Question: "Proceed?", Options: []lsclient.AskQuestionOption{{ID: "opt1", Text: "Yes"}}}},
	}
	mgr.watchdog.answerWorkerQuestions(ctx, watchedMember{swarmID: s0.SwarmID, swarmGoal: "test", memberName: "w2", convID: w2.ConversationID}, ws)
	ls.mu.Lock()
	var supMsgID string
	for _, m := range ls.sent {
		if strings.HasPrefix(m.ClientMessageID, "nectere-supervise-") {
			supMsgID = m.ClientMessageID
		}
	}
	ls.mu.Unlock()
	if supMsgID == "" || !strings.Contains(supMsgID, s0.SwarmID) || !strings.Contains(supMsgID, "-7-") {
		t.Fatalf("expected deterministic ClientMessageID in answerWorkerQuestions, got %q", supMsgID)
	}
}

// 9. TestIdleTTLResetsOnProgressAndPausesWhileQueued
func TestIdleTTLResetsOnProgressAndPausesWhileQueued(t *testing.T) {
	mgr, ls, _ := newLineageTestManager(t)
	ctx := context.Background()

	var clockMu sync.Mutex
	curNow := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	getNow := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return curNow
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		curNow = curNow.Add(d)
		clockMu.Unlock()
	}
	mgr.SetLineageClockForTests(getNow)
	// Stop background watchdog so our test drives CheckChildSwarmTTLs deterministically.
	mgr.watchdog.Stop()

	rootCoord := "conv-ttl-root"
	s0, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "TTL Root",
		GoalPurpose:       "Test idle and hard TTL",
		CoordinatorConvID: rootCoord,
		Recursion:         &RecursionPolicy{AllowParallelBranch: true, IdleTTLSeconds: 60},
	})
	if err != nil {
		t.Fatal(err)
	}
	spawnDualVerifiers(t, mgr, s0.SwarmID, rootCoord)
	w1, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w1", Role: RoleWorker, Brief: "w1"})
	_, _ = mgr.CreateTask(CreateTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "t1", Purpose: "p1", OwnedPaths: []string{"ttl/**"}})
	_, _ = mgr.ClaimTask(ClaimTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t1", Assignee: "w1"})

	// Child S1: IdleTTLSeconds = 60, no hard TTL.
	s1, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Idle Child",
		GoalPurpose:       "Test idle reset + pause",
		CoordinatorConvID: w1.ConversationID,
		IdleTTLSeconds:    60,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Advance 40s -> not expired.
	advance(40 * time.Second)
	if pruned := mgr.CheckChildSwarmTTLs(ctx, getNow()); len(pruned) != 0 {
		t.Fatalf("expected S1 not expired at 40s, got %v", pruned)
	}
	// Progress via StepCount bump / touchSubtreeActivity resets idle accrual to 0!
	ls.setStepCount(w1.ConversationID, 5)
	mgr.touchSubtreeActivity(s1.SwarmID, getNow())
	advance(40 * time.Second)
	if pruned := mgr.CheckChildSwarmTTLs(ctx, getNow()); len(pruned) != 0 {
		t.Fatalf("expected S1 idle timer reset after activity, got pruned=%v", pruned)
	}

	// Put S1 into purely admission-queued state (task in TaskStatusWaitingGate, zero active tasks).
	cwVote, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: s1.SwarmID, CallerConvID: w1.ConversationID, Name: "cw-vote", Role: RoleWorker, StartParked: true, Brief: "voter",
	})
	if err != nil {
		t.Fatalf("spawn cw-vote: %v", err)
	}
	ac, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:      s1.SwarmID,
		CallerConvID: w1.ConversationID,
		GateID:       "g_pause",
		Purpose:      "pause gate",
		Voters:       []string{cwVote.Name},
		Options:      []AccordOptionSpec{{ID: "go", Title: "Go"}, {ID: "stop", Title: "Stop"}},
	})
	if err != nil {
		t.Fatalf("OpenAccord: %v", err)
	}
	_, err = mgr.CreateTask(CreateTaskRequest{
		SwarmID:          s1.SwarmID,
		CallerConvID:     w1.ConversationID,
		Name:             "c_queued",
		Purpose:          "waiting gate",
		OwnedPaths:       []string{"ttl/q.go"},
		GateDependencies: []TaskGateDepSpec{{GateID: ac.GateID, RequiredPhase: nex.AccordPhaseDecided, OptionID: "go"}},
	})
	if err != nil {
		t.Fatalf("CreateTask c_queued: %v", err)
	}
	// Advance 120s (> 60s IdleTTLSeconds) while purely admission-queued -> MUST PAUSE and NOT reap!
	advance(120 * time.Second)
	if pruned := mgr.CheckChildSwarmTTLs(ctx, getNow()); len(pruned) != 0 {
		t.Fatalf("expected IdleTTL to PAUSE while purely admission-queued, got pruned=%v", pruned)
	}

	// Resolve gate so S1 is no longer queued, then sit idle for 65s -> MUST reap with "idle_ttl_expired"!
	_, _ = mgr.CastAccordBallot(CastBallotRequest{SwarmID: s1.SwarmID, CallerConvID: cwVote.ConversationID, GateID: ac.GateID, OptionID: "go", Rationale: "go"})
	_, _ = mgr.ResolveAccord(ResolveAccordRequest{SwarmID: s1.SwarmID, CallerConvID: w1.ConversationID, GateID: ac.GateID})
	mgr.CheckChildSwarmTTLs(ctx, getNow()) // sync lastPollAt after activity
	advance(65 * time.Second)
	pruned := mgr.CheckChildSwarmTTLs(ctx, getNow())
	if !slices.Contains(pruned, s1.SwarmID) {
		t.Fatalf("expected S1 to be reaped after 65s unqueued idle, got pruned=%v", pruned)
	}
	s1Snap, _ := mgr.GetSwarm(s1.SwarmID)
	if s1Snap.Status != SwarmStatusPruned || s1Snap.PruneReason != "idle_ttl_expired" {
		t.Fatalf("expected status=pruned reason=idle_ttl_expired, got status=%s reason=%q", s1Snap.Status, s1Snap.PruneReason)
	}

	// Child S2: hard TTLSeconds = 30 -> even with continuous activity, advancing 35s MUST reap with "ttl_expired"!
	s2, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Hard TTL Child",
		GoalPurpose:       "Test hard deadline",
		CoordinatorConvID: w1.ConversationID,
		TTLSeconds:        30,
		IdleTTLSeconds:    600,
	})
	if err != nil {
		t.Fatalf("InitSwarm S2: %v", err)
	}
	advance(20 * time.Second)
	mgr.touchSubtreeActivity(s2.SwarmID, getNow())
	advance(15 * time.Second) // 35s total > 30s hard deadline
	pruned2 := mgr.CheckChildSwarmTTLs(ctx, getNow())
	if !slices.Contains(pruned2, s2.SwarmID) {
		t.Fatalf("expected S2 reaped by hard TTL deadline, got %v", pruned2)
	}
	s2Snap, _ := mgr.GetSwarm(s2.SwarmID)
	if s2Snap.Status != SwarmStatusPruned || s2Snap.PruneReason != "ttl_expired" {
		t.Fatalf("expected status=pruned reason=ttl_expired, got status=%s reason=%q", s2Snap.Status, s2Snap.PruneReason)
	}
}

// 10. TestSharedRootTreeBudgetNoDepthDecay
func TestSharedRootTreeBudgetNoDepthDecay(t *testing.T) {
	mgr, ls, _ := newLineageTestManager(t)
	mgr.watchdog.Stop()
	ctx := context.Background()
	rootCoord := "conv-bud-root"

	s0, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Budget Root",
		GoalPurpose:       "Shared root budget pool",
		CoordinatorConvID: rootCoord,
		Budget:            &TreeBudget{MaxTokens: 1000, MaxWeightedUnits: 100},
		Recursion:         &RecursionPolicy{AllowParallelBranch: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	spawnDualVerifiers(t, mgr, s0.SwarmID, rootCoord)
	w1, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w1", Role: RoleWorker, Brief: "w1"})
	_, _ = mgr.CreateTask(CreateTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "t1", Purpose: "p1", CostTier: CostTierCritical, OwnedPaths: []string{"b/**"}})
	_, _ = mgr.ClaimTask(ClaimTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t1", Assignee: "w1"})

	// Sprout depth 1 -> 2 -> 3 with BudgetShare=0 (shared root pool, ZERO forced decay!).
	s1, err := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "D1", GoalPurpose: "d1", CoordinatorConvID: w1.ConversationID})
	if err != nil {
		t.Fatal(err)
	}
	w2, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s1.SwarmID, CallerConvID: w1.ConversationID, Name: "w2", Role: RoleWorker, Brief: "w2"})
	_, _ = mgr.CreateTask(CreateTaskRequest{SwarmID: s1.SwarmID, CallerConvID: w1.ConversationID, Name: "t2", Purpose: "p2", CostTier: CostTierStandard, OwnedPaths: []string{"b/2/**"}})
	_, _ = mgr.ClaimTask(ClaimTaskRequest{SwarmID: s1.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t2", Assignee: "w2"})

	s2, err := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "D2", GoalPurpose: "d2", CoordinatorConvID: w2.ConversationID})
	if err != nil {
		t.Fatal(err)
	}
	w3, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s2.SwarmID, CallerConvID: w2.ConversationID, Name: "w3", Role: RoleWorker, Brief: "w3"})
	_, _ = mgr.CreateTask(CreateTaskRequest{SwarmID: s2.SwarmID, CallerConvID: w2.ConversationID, Name: "t3", Purpose: "p3", CostTier: CostTierTrivial, OwnedPaths: []string{"b/2/3/**"}})
	_, _ = mgr.ClaimTask(ClaimTaskRequest{SwarmID: s2.SwarmID, CallerConvID: w2.ConversationID, TaskName: "t3", Assignee: "w3"})

	s3, err := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "D3", GoalPurpose: "d3", CoordinatorConvID: w3.ConversationID})
	if err != nil {
		t.Fatal(err)
	}
	if s3.Budget.OptionalCapTokens != 0 {
		t.Fatalf("expected depth-3 default shared pool (OptionalCapTokens==0, no depth decay), got %d", s3.Budget.OptionalCapTokens)
	}

	// Verify CostTierWeight multipliers accumulated: critical(8) + standard(2) + trivial(1) = 11 units!
	ls0, _ := mgr.getLiveShallow(s0.SwarmID)
	if gotUnits := ls0.treeTracker.BudgetSnapshot().UsedWeightedUnits; gotUnits != 11 {
		t.Fatalf("expected 11 weighted units (8+2+1), got %d", gotUnits)
	}

	// Feed 650 local tokens on w3 + 200 remote tokens = 850/1000 (85% >= 80%) -> one-shot warning!
	ls.setUsage(w3.ConversationID, 500, 150)
	mgr.RecordRemoteTokenUsage(s3.SwarmID, "comlink:remote-1", 200)
	mgr.pollTreeBudgets(ctx)
	mgr.pollTreeBudgets(ctx) // second poll MUST NOT duplicate 80% warning!
	entries, _, _ := mgr.ReadBoard(s0.SwarmID, rootCoord, 0, "", "", "", 100)
	warnCount := 0
	for _, e := range entries {
		if e.Action == "budget_warning_80" {
			warnCount++
		}
	}
	if warnCount != 1 {
		t.Fatalf("expected exactly 1 one-shot budget_warning_80 entry, got %d", warnCount)
	}

	// Exceed root MaxTokens (850 + 200 = 1050 >= 1000) -> gates ClaimTask even on root S0!
	ls.setUsage(w1.ConversationID, 200, 0)
	mgr.pollTreeBudgets(ctx)
	_, _ = mgr.CreateTask(CreateTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "t_over", Purpose: "over", OwnedPaths: []string{"over/**"}})
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t_over", Assignee: "w1"}); err == nil {
		t.Fatalf("expected ClaimTask on S0 to be blocked once root TreeBudget is exceeded")
	}

	// Test optional BudgetShare baseline snapshot on a fresh root!
	rCoord2 := "conv-bud2-root"
	r2, _ := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "Bud2", GoalPurpose: "Baseline test", CoordinatorConvID: rCoord2, Budget: &TreeBudget{MaxTokens: 10000}})
	spawnDualVerifiers(t, mgr, r2.SwarmID, rCoord2)
	wb, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: r2.SwarmID, CallerConvID: rCoord2, Name: "wb", Role: RoleWorker, Brief: "wb"})
	ls.setUsage(wb.ConversationID, 4000, 0) // pre-existing 4000 tokens before sprouting child!
	_ = mgr.UsageTracker().Aggregate(ctx, ls, map[string]string{wb.ConversationID: wb.ConversationID})
	_, _ = mgr.CreateTask(CreateTaskRequest{SwarmID: r2.SwarmID, CallerConvID: rCoord2, Name: "tb", Purpose: "tb", OwnedPaths: []string{"z/**"}})
	_, _ = mgr.ClaimTask(ClaimTaskRequest{SwarmID: r2.SwarmID, CallerConvID: rCoord2, TaskName: "tb", Assignee: "wb"})
	// 10% share of 10,000 = 1,000 tokens ABOVE baseline (4,000), so child is allowed until wb reaches 5,000!
	c2, err := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "CapChild", GoalPurpose: "cap", CoordinatorConvID: wb.ConversationID, BudgetShare: 1000})
	if err != nil {
		t.Fatal(err)
	}
	if c2.Budget.BaselineTokens != 4000 || c2.Budget.OptionalCapTokens != 1000 {
		t.Fatalf("expected BaselineTokens=4000 OptionalCapTokens=1000, got %+v", c2.Budget)
	}
	lsC2, _ := mgr.getLiveShallow(c2.SwarmID)
	if exc, _ := lsC2.treeTracker.IsBudgetExceeded(c2.SwarmID, mgr.UsageTracker()); exc {
		t.Fatalf("expected child NOT exceeded at baseline 4000 tokens")
	}
	ls.setUsage(wb.ConversationID, 5100, 0)
	_ = mgr.UsageTracker().Aggregate(ctx, ls, map[string]string{wb.ConversationID: wb.ConversationID})
	if exc, _ := lsC2.treeTracker.IsBudgetExceeded(c2.SwarmID, mgr.UsageTracker()); !exc {
		t.Fatalf("expected child optional cap exceeded once delta (1100) >= OptionalCapTokens (1000)")
	}
}

// 11. TestUniqueMemberSlotReservationRollback
func TestUniqueMemberSlotReservationRollback(t *testing.T) {
	mgr, ls, _ := newLineageTestManager(t)
	ctx := context.Background()
	rootCoord := "conv-slot-root"

	s0, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Slot Root",
		GoalPurpose:       "Slot reservation rollback test",
		CoordinatorConvID: rootCoord,
		Recursion:         &RecursionPolicy{MaxTreeMembers: 3},
	})
	if err != nil {
		t.Fatal(err)
	}
	ls0, _ := mgr.getLiveShallow(s0.SwarmID)

	// Concurrent failed StartCascade calls MUST all roll back pendingSlots cleanly to 0!
	ls.mu.Lock()
	ls.failStartCascade = true
	ls.mu.Unlock()
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, _ = mgr.SpawnMember(ctx, SpawnMemberRequest{
				SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: fmt.Sprintf("fail-%d", idx), Role: RoleWorker, Brief: "fail",
			})
		}(i)
	}
	wg.Wait()
	if pend := ls0.treeTracker.PendingSlotCount(); pend != 0 {
		t.Fatalf("expected pendingSlots==0 after failed concurrent spawns, got %d", pend)
	}
	if uniq := ls0.treeTracker.UniqueMemberCount(); uniq != 1 {
		t.Fatalf("expected UniqueMemberCount==1 (coord only), got %d", uniq)
	}

	// Re-enable StartCascade: spawn w1 + ver-opus -> reaches 3/3 MaxTreeMembers!
	ls.mu.Lock()
	ls.failStartCascade = false
	ls.mu.Unlock()
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w1", Role: RoleWorker, Brief: "w1"})
	if err != nil {
		t.Fatal(err)
	}
	va, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "ver-opus", Role: RoleVerifier, Model: "opus-high", StartParked: true, Brief: "ver"})
	if err != nil {
		t.Fatal(err)
	}
	if uniq := ls0.treeTracker.UniqueMemberCount(); uniq != 3 {
		t.Fatalf("expected 3 unique members, got %d", uniq)
	}
	// 4th unique member MUST be rejected!
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w2", Role: RoleWorker, Brief: "w2"}); err == nil {
		t.Fatalf("expected 4th member rejected by MaxTreeMembers=3")
	}

	// Inheriting ver-opus into child S1 counts ONCE (stays 3, NOT 4)!
	_, _ = mgr.CreateTask(CreateTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "t1", Purpose: "p1", OwnedPaths: []string{"s/**"}})
	_, _ = mgr.ClaimTask(ClaimTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t1", Assignee: "w1"})
	s1, err := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "Slot Child", GoalPurpose: "child", CoordinatorConvID: w1.ConversationID})
	if err != nil {
		t.Fatal(err)
	}
	ls0.treeTracker.RegisterExistingMember(s1.SwarmID, va.ConversationID)
	if uniq := ls0.treeTracker.UniqueMemberCount(); uniq != 3 {
		t.Fatalf("expected shared verifier counted ONCE (3), got %d", uniq)
	}
	// Detaching from S1 leaves count at 3 (still in S0); killing from S0 drops count to 2!
	ls0.treeTracker.DetachMember(s1.SwarmID, va.ConversationID)
	if uniq := ls0.treeTracker.UniqueMemberCount(); uniq != 3 {
		t.Fatalf("expected verifier still counted while in S0 (3), got %d", uniq)
	}
	if _, err := mgr.KillMember(ctx, s0.SwarmID, rootCoord, "ver-opus", false); err != nil {
		t.Fatal(err)
	}
	if uniq := ls0.treeTracker.UniqueMemberCount(); uniq != 2 {
		t.Fatalf("expected count to drop to 2 after detaching from last swarm, got %d", uniq)
	}
}

// 12. TestRunawayChildBranchBreaker
func TestRunawayChildBranchBreaker(t *testing.T) {
	mgr, _, _ := newLineageTestManager(t)
	mgr.watchdog.Stop()
	ctx := context.Background()

	var clockMu sync.Mutex
	curNow := time.Date(2026, 12, 7, 13, 0, 0, 0, time.UTC)
	getNow := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return curNow
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		curNow = curNow.Add(d)
		clockMu.Unlock()
	}
	mgr.SetLineageClockForTests(getNow)

	rootCoord := "conv-brk-root"
	s0, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Breaker Root",
		GoalPurpose:       "Test token bucket and runaway breaker",
		CoordinatorConvID: rootCoord,
		Recursion:         &RecursionPolicy{MaxChildrenPerNode: 20, AllowParallelBranch: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	spawnDualVerifiers(t, mgr, s0.SwarmID, rootCoord)
	w1, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w1", Role: RoleWorker, Brief: "w1"})
	_, _ = mgr.CreateTask(CreateTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "t1", Purpose: "p1", OwnedPaths: []string{"r/**"}})
	_, _ = mgr.ClaimTask(ClaimTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t1", Assignee: "w1"})

	// 1. Runaway-branch breaker: 10 consecutive 0-completed-task child exits in <10s trips breaker!
	for i := 0; i < RunawayChildFailThreshold; i++ {
		child, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:             fmt.Sprintf("Empty Child %d", i),
			GoalPurpose:       "exit with 0 tasks",
			CoordinatorConvID: w1.ConversationID,
		})
		if err != nil {
			t.Fatalf("InitSwarm empty child %d failed prematurely: %v", i, err)
		}
		if _, err := mgr.FinishSwarmWithOptions(ctx, child.SwarmID, w1.ConversationID, SwarmStatusCancelled, false); err != nil {
			t.Fatalf("FinishSwarm empty child %d: %v", i, err)
		}
	}
	// 11th sprout MUST be rejected by runaway-branch breaker!
	if _, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Blocked Child",
		GoalPurpose:       "should trip breaker",
		CoordinatorConvID: w1.ConversationID,
	}); err == nil || !strings.Contains(err.Error(), "runaway-branch breaker") {
		t.Fatalf("expected runaway-branch breaker error, got %v", err)
	}

	// Recording >= 1 completed task resets the breaker immediately!
	ls0, _ := mgr.getLiveShallow(s0.SwarmID)
	ls0.treeTracker.RecordChildOutcome(s0.SwarmID, 1, getNow())
	if err := ls0.treeTracker.CheckParentBreaker(s0.SwarmID, getNow()); err != nil {
		t.Fatalf("expected breaker reset after child with >=1 completed task, got %v", err)
	}

	// 2. Token bucket burst=20, refill=10/sec: consume remaining 10 tokens (10 already used above) -> 21st rejected!
	for i := 0; i < 10; i++ {
		if err := ls0.treeTracker.AllowChildSpawn(getNow()); err != nil {
			t.Fatalf("expected token %d within burst 20 to succeed, got %v", i+11, err)
		}
	}
	if err := ls0.treeTracker.AllowChildSpawn(getNow()); err == nil {
		t.Fatalf("expected 21st rapid sprout at t=0 to hit rate limit")
	}
	// Advancing 1s refills 10 tokens!
	advance(1 * time.Second)
	for i := 0; i < 10; i++ {
		if err := ls0.treeTracker.AllowChildSpawn(getNow()); err != nil {
			t.Fatalf("expected refilled token %d after 1s to succeed, got %v", i+1, err)
		}
	}
	if err := ls0.treeTracker.AllowChildSpawn(getNow()); err == nil {
		t.Fatalf("expected 11th call after 1s refill to hit rate limit")
	}
}

// 13. TestPruneChildSwarmCascadesAndDrainsRefcount
func TestPruneChildSwarmCascadesAndDrainsRefcount(t *testing.T) {
	mgr, ls, _ := newLineageTestManager(t)
	ctx := context.Background()
	rootCoord := "conv-prune-root"

	s0, err := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "Prune Root", GoalPurpose: "Prune cascade test", CoordinatorConvID: rootCoord})
	if err != nil {
		t.Fatal(err)
	}
	va, _ := spawnDualVerifiers(t, mgr, s0.SwarmID, rootCoord)
	w1, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w1", Role: RoleWorker, Brief: "w1"})
	_, _ = mgr.CreateTask(CreateTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "t1", Purpose: "p1", OwnedPaths: []string{"pr/**"}})
	_, _ = mgr.ClaimTask(ClaimTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t1", Assignee: "w1"})

	s1, err := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "Prune S1", GoalPurpose: "s1", CoordinatorConvID: w1.ConversationID})
	if err != nil {
		t.Fatal(err)
	}
	cw1, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s1.SwarmID, CallerConvID: w1.ConversationID, Name: "cw1", Role: RoleWorker, Brief: "cw1"})
	_, _ = mgr.CreateTask(CreateTaskRequest{SwarmID: s1.SwarmID, CallerConvID: w1.ConversationID, Name: "c1", Purpose: "c1", OwnedPaths: []string{"pr/a/**"}})
	_, _ = mgr.ClaimTask(ClaimTaskRequest{SwarmID: s1.SwarmID, CallerConvID: w1.ConversationID, TaskName: "c1", Assignee: "cw1"})

	s2, err := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "Prune S2", GoalPurpose: "s2", CoordinatorConvID: cw1.ConversationID})
	if err != nil {
		t.Fatal(err)
	}
	gw1, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s2.SwarmID, CallerConvID: cw1.ConversationID, Name: "gw1", Role: RoleWorker, Brief: "gw1"})
	_, _ = mgr.CreateTask(CreateTaskRequest{SwarmID: s2.SwarmID, CallerConvID: cw1.ConversationID, Name: "g1", Purpose: "g1", OwnedPaths: []string{"pr/a/leaf.go"}})
	_, _ = mgr.ClaimTask(ClaimTaskRequest{SwarmID: s2.SwarmID, CallerConvID: cw1.ConversationID, TaskName: "g1", Assignee: "gw1"})

	// Pin an in-flight ref-counted acquireSwarmStores handle on S1 BEFORE pruning!
	ls1, _ := mgr.getLiveShallow(s1.SwarmID)
	pinnedStores, _, releasePinned, err := mgr.acquireSwarmStores(ls1)
	if err != nil || pinnedStores == nil {
		t.Fatalf("acquireSwarmStores(S1): %v", err)
	}

	// Root @coordinator prunes S1 with keepPartial=true -> cascades bottom-up to S2!
	prunedSnap, err := mgr.PruneChildSwarm(ctx, rootCoord, s1.SwarmID, "cancelled_by_root", true)
	if err != nil {
		t.Fatalf("PruneChildSwarm: %v", err)
	}
	if prunedSnap.Status != SwarmStatusPruned || prunedSnap.PruneReason != "cancelled_by_root" {
		t.Fatalf("unexpected pruned S1 state: status=%s reason=%q", prunedSnap.Status, prunedSnap.PruneReason)
	}
	// While pinnedStores is still held (inFlight==1), ls1.stores MUST remain non-nil!
	ls1.storesMu.Lock()
	stillOpen := ls1.stores != nil && ls1.storesClosing && ls1.storesRefs == 1
	ls1.storesMu.Unlock()
	if !stillOpen {
		t.Fatalf("expected ls1.stores to remain open with storesClosing=true while in-flight ref is held")
	}
	// Releasing pinnedStores drains inFlight -> 0 and closes ls1.stores cleanly!
	releasePinned()
	ls1.storesMu.Lock()
	closedAfterRelease := ls1.stores == nil && ls1.storesRefs == 0
	ls1.storesMu.Unlock()
	if !closedAfterRelease {
		t.Fatalf("expected ls1.stores == nil immediately after last ref released")
	}

	// Verify S2 was cascade-pruned, open tasks closed as TaskStatusIncomplete, inherited ver-opus NOT cancelled,
	// parent t1 DelegatedChildSwarmID cleared while ChildSwarmIDs preserved, and parent worker w1 woken!
	s2Snap, _ := mgr.GetSwarm(s2.SwarmID)
	if s2Snap.Status != SwarmStatusPruned || s2Snap.Tasks["g1"].Status != TaskStatusIncomplete {
		t.Fatalf("expected S2 pruned with g1=incomplete, got status=%s g1=%+v", s2Snap.Status, s2Snap.Tasks["g1"])
	}
	if slices.Contains(ls.cancelledList(), va.ConversationID) {
		t.Fatalf("inherited verifier ver-opus MUST NOT be cancelled on PruneChildSwarm")
	}
	if !slices.Contains(ls.cancelledList(), gw1.ConversationID) {
		t.Fatalf("owned grandchild worker gw1 SHOULD be cancelled on PruneChildSwarm")
	}
	s0Snap, _ := mgr.GetSwarm(s0.SwarmID)
	if s0Snap.Tasks["t1"].DelegatedChildSwarmID != "" || !slices.Contains(s0Snap.Tasks["t1"].ChildSwarmIDs, s1.SwarmID) {
		t.Fatalf("expected DelegatedChildSwarmID cleared and ChildSwarmIDs preserved, got %+v", s0Snap.Tasks["t1"])
	}
	time.Sleep(80 * time.Millisecond)
	if len(ls.sentFor(w1.ConversationID)) == 0 {
		t.Fatalf("expected parent worker w1 to be woken after child prune")
	}

	// VerifySwarmProofs on terminal closed S1 lazily reopens via acquireSwarmStores and re-closes cleanly!
	pr1, err := mgr.VerifySwarmProofs(s1.SwarmID, false)
	if err != nil || !pr1.AllVerified {
		t.Fatalf("VerifySwarmProofs on pruned S1 failed: err=%v rep=%+v", err, pr1)
	}
	ls1.storesMu.Lock()
	reclosed := ls1.stores == nil && ls1.storesRefs == 0
	ls1.storesMu.Unlock()
	if !reclosed {
		t.Fatalf("expected S1 stores re-closed immediately after lazy VerifySwarmProofs")
	}
}

// 14. TestVerifySwarmTreeSignedAndRemoteArchive
func TestVerifySwarmTreeSignedAndRemoteArchive(t *testing.T) {
	localMgr, _, _ := newLineageTestManager(t)
	remoteMgr, _, _ := newLineageTestManager(t)
	ctx := context.Background()

	rootCoord := "conv-vt-root"
	s0, err := localMgr.InitSwarm(ctx, InitSwarmRequest{Title: "VT Root", GoalPurpose: "Offline remote verify", CoordinatorConvID: rootCoord})
	if err != nil {
		t.Fatal(err)
	}
	va, vg := spawnDualVerifiers(t, localMgr, s0.SwarmID, rootCoord)
	wRem, _ := localMgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w-rem", Role: RoleWorker, Brief: "remote delegate"})
	_, _ = localMgr.CreateTask(CreateTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "t_rem", Purpose: "remote subwork", OwnedPaths: []string{"rem/**"}})
	tClaimed, err := localMgr.ClaimTask(ClaimTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t_rem", Assignee: "w-rem", Witnesses: []string{va.Name, vg.Name}})
	if err != nil {
		t.Fatal(err)
	}

	// Sign DelegationGrant from localMgr S0 for remote child swarm!
	ls0, _ := localMgr.getLiveShallow(s0.SwarmID)
	wRemID, wRemPub, ok, err := ls0.vault.Identity("w-rem")
	if err != nil || !ok {
		t.Fatal("missing w-rem identity")
	}
	remoteChildID := "swm-remote-child-001"
	grantDraft := DelegationGrant{
		Version:           1,
		RootSwarmID:       s0.SwarmID,
		ParentSwarmID:     s0.SwarmID,
		ParentGoalID:      s0.NexumGoalID,
		ParentTaskID:      tClaimed.TaskID,
		ParentGeneration:  tClaimed.Generation,
		DelegatePubID:     wRemPub.ID(),
		ChildSwarmID:      remoteChildID,
		Depth:             1,
		PathEnvelope:      []string{"rem/**"},
		Policy:            defaultRecursionPolicy(),
		RemoteMemberQuota: 10,
	}
	signedGrant, _, err := signDelegationGrant(ls0.vault, RoleCoordinator, grantDraft)
	if err != nil {
		t.Fatalf("signDelegationGrant: %v", err)
	}

	// Execute remote child swarm completely on isolated remoteMgr!
	remoteCoord := "conv-remote-coord"
	if _, err := remoteMgr.InitRemoteChildSwarm(ctx, InitRemoteChildSwarmRequest{
		Grant:               signedGrant,
		GrantChain:          []DelegationGrant{signedGrant},
		RootAuthorityPub:    &signedGrant.ParentAuthorityPub,
		ParentTaskName:      "t_rem",
		Title:               "Remote Child",
		GoalPurpose:         "Execute remote task",
		CoordinatorConvID:   remoteCoord,
		CoordinatorIdentity: &wRemID,
		AncestorWitnessIDs:  []string{va.ConversationID, va.PublicID, vg.ConversationID, vg.PublicID},
	}); err != nil {
		t.Fatalf("InitRemoteChildSwarm: %v", err)
	}
	rVer, _ := remoteMgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: remoteChildID, CallerConvID: remoteCoord, Name: "r-ver", Role: RoleVerifier, Model: "opus-high", StartParked: true, Brief: "remote ver"})
	rW, _ := remoteMgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: remoteChildID, CallerConvID: remoteCoord, Name: "r-w1", Role: RoleWorker, Brief: "remote worker"})
	_, _ = remoteMgr.CreateTask(CreateTaskRequest{SwarmID: remoteChildID, CallerConvID: remoteCoord, Name: "rc1", Purpose: "remote leaf", OwnedPaths: []string{"rem/leaf.go"}})
	_, err = remoteMgr.ClaimTask(ClaimTaskRequest{SwarmID: remoteChildID, CallerConvID: remoteCoord, TaskName: "rc1", Assignee: "r-w1", Witness: rVer.Name})
	if err != nil {
		t.Fatal(err)
	}
	_, err = remoteMgr.ReportWork(ReportWorkRequest{SwarmID: remoteChildID, CallerConvID: rW.ConversationID, TaskName: "rc1", Content: "remote output"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = remoteMgr.WitnessReview(WitnessReviewRequest{SwarmID: remoteChildID, CallerConvID: rVer.ConversationID, TaskName: "rc1", Assessment: "remote verified"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = remoteMgr.ResolveTask(ResolveTaskRequest{SwarmID: remoteChildID, CallerConvID: remoteCoord, TaskName: "rc1", Outcome: "accept", Reason: "ok"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = remoteMgr.FinishSwarmWithOptions(ctx, remoteChildID, remoteCoord, SwarmStatusCompleted, true)
	if err != nil {
		t.Fatal(err)
	}

	// Export atomic rollup + gzipped RemoteChildProofArchive from remoteMgr, then CLOSE remoteMgr (proving 100% offline!).
	rollupJSON, archGz, _, err := remoteMgr.ExportRemoteChildProofBundle(remoteChildID)
	if err != nil {
		t.Fatalf("ExportRemoteChildProofBundle: %v", err)
	}
	remoteMgr.Close()

	// Attach remote rollup + archive to localMgr S0 task t_rem, report, review, resolve!
	if _, _, err := localMgr.AttachRemoteChildRollup(s0.SwarmID, "t_rem", remoteChildID, rollupJSON, archGz); err != nil {
		t.Fatalf("AttachRemoteChildRollup: %v", err)
	}
	if _, err := localMgr.ReportWork(ReportWorkRequest{
		SwarmID:      s0.SwarmID,
		CallerConvID: wRem.ConversationID,
		TaskName:     "t_rem",
		Content:      "Integrated remote child output",
		Summary:      "remote integrated",
	}); err != nil {
		t.Fatalf("ReportWork t_rem: %v", err)
	}
	for _, wConv := range []string{va.ConversationID, vg.ConversationID} {
		if _, err := localMgr.WitnessReview(WitnessReviewRequest{SwarmID: s0.SwarmID, CallerConvID: wConv, TaskName: "t_rem", Assessment: "ok"}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := localMgr.ResolveTask(ResolveTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t_rem", Outcome: "accept", Reason: "ok"}); err != nil {
		t.Fatal(err)
	}

	// VerifySwarmTree on localMgr verifies remote child 100% offline!
	rep, err := localMgr.VerifySwarmTree(s0.SwarmID, false)
	if err != nil {
		t.Fatalf("VerifySwarmTree offline: %v", err)
	}
	if !rep.AllVerified || !rep.DelegationVerified || !rep.CrossTreeIndependent || len(rep.Children) != 1 || !rep.Children[0].AllVerified {
		t.Fatalf("expected offline remote tree verification to pass, got %+v", rep)
	}

	// Adversarial check: tamper a remote archive copy to overlap parent witness ConversationID -> MUST FAIL!
	arch, err := decodeRemoteChildProofArchive(archGz)
	if err != nil {
		t.Fatal(err)
	}
	arch.Rollup.DescendantWorkerConvIDs = append(arch.Rollup.DescendantWorkerConvIDs, va.ConversationID)
	var tamBuf bytes.Buffer
	gzw := gzip.NewWriter(&tamBuf)
	_ = json.NewEncoder(gzw).Encode(arch)
	_ = gzw.Close()
	tamperedRef, _ := ls0.artifacts.Put(tamBuf.Bytes(), "application/gzip")
	vctx := &treeVerifyContext{
		rootAuthorityPub: &signedGrant.ParentAuthorityPub,
		ancestorWitPubs:  map[string]bool{va.PublicID: true},
		ancestorWitConvs: map[string]bool{va.ConversationID: true},
		visited:          make(map[string]bool),
	}
	tamRep := verifyRemoteChildProofArchiveOffline(remoteChildID, nil, nil, "", tamperedRef.Digest, ls0.artifacts, nil, vctx)
	if tamRep.AllVerified {
		t.Fatalf("expected tampered remote archive with witness ConversationID overlap to FAIL verification")
	}
}

// 15. TestRecursionGuardrailsCycleAndDepth10
func TestRecursionGuardrailsCycleAndDepth10(t *testing.T) {
	mgr, _, _ := newLineageTestManager(t)
	ctx := context.Background()

	// 1. Verify monotonic narrowRecursionPolicy cannot widen any bound!
	parentPol := RecursionPolicy{
		MaxDepth:             5,
		MaxChildrenPerNode:   4,
		MaxActiveSwarms:      50,
		MaxTreeMembers:       200,
		MaxConcurrentActive:  100,
		MaxCostTierRank:      2,
		DefaultChildShareBps: 2500,
		IdleTTLSeconds:       300,
		TTLSeconds:           600,
		AllowParallelBranch:  false,
	}
	wideningReq := RecursionPolicy{
		MaxDepth:             10,
		MaxChildrenPerNode:   20,
		MaxActiveSwarms:      500,
		MaxTreeMembers:       1000,
		MaxConcurrentActive:  1000,
		MaxCostTierRank:      4,
		DefaultChildShareBps: 8000,
		IdleTTLSeconds:       900,
		TTLSeconds:           3600,
		AllowParallelBranch:  true,
	}
	narrowed := narrowRecursionPolicy(parentPol, wideningReq)
	if narrowed.MaxDepth != 5 || narrowed.MaxChildrenPerNode != 4 || narrowed.MaxActiveSwarms != 50 ||
		narrowed.MaxTreeMembers != 200 || narrowed.MaxConcurrentActive != 100 || narrowed.MaxCostTierRank != 2 ||
		narrowed.DefaultChildShareBps != 2500 || narrowed.IdleTTLSeconds != 300 || narrowed.TTLSeconds != 600 ||
		narrowed.AllowParallelBranch {
		t.Fatalf("narrowRecursionPolicy failed to clamp widening request: %+v", narrowed)
	}

	// 2. Full depth-10 fractal chain S0 (d=0) -> S1 (d=1) -> ... -> S10 (d=10), then reject depth 11!
	rootCoord := "conv-d10-root"
	curSwarm, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Depth 0",
		GoalPurpose:       "Fractal depth 10 chain",
		CoordinatorConvID: rootCoord,
		Recursion:         &RecursionPolicy{MaxDepth: HardMaxRecursionDepth, MaxChildrenPerNode: 2, AllowParallelBranch: false},
	})
	if err != nil {
		t.Fatal(err)
	}
	spawnDualVerifiers(t, mgr, curSwarm.SwarmID, rootCoord)

	curCoord := rootCoord
	for depth := 1; depth <= HardMaxRecursionDepth; depth++ {
		wName := fmt.Sprintf("w-d%d", depth)
		w, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: curSwarm.SwarmID, CallerConvID: curCoord, Name: wName, Role: RoleWorker, Brief: "worker",
		})
		if err != nil {
			t.Fatalf("spawn worker at depth %d: %v", depth, err)
		}
		tName := fmt.Sprintf("t-d%d", depth)
		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: curSwarm.SwarmID, CallerConvID: curCoord, Name: tName, Purpose: "go deeper", OwnedPaths: []string{"chain/**"},
		}); err != nil {
			t.Fatalf("CreateTask at depth %d: %v", depth, err)
		}
		if _, err := mgr.ClaimTask(ClaimTaskRequest{
			SwarmID: curSwarm.SwarmID, CallerConvID: curCoord, TaskName: tName, Assignee: wName,
		}); err != nil {
			t.Fatalf("ClaimTask at depth %d: %v", depth, err)
		}
		child, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:             fmt.Sprintf("Depth %d", depth),
			GoalPurpose:       fmt.Sprintf("level %d", depth),
			CoordinatorConvID: w.ConversationID,
		})
		if err != nil {
			t.Fatalf("InitSwarm at depth %d failed: %v", depth, err)
		}
		if child.Lineage.Depth != depth {
			t.Fatalf("expected depth=%d, got %d", depth, child.Lineage.Depth)
		}
		// At depth 1, also check AllowParallelBranch=false rejects second concurrent child on same task,
		// and cycle rejection blocks rootCoord from sprouting under child!
		if depth == 1 {
			if _, err := mgr.InitSwarm(ctx, InitSwarmRequest{
				Title:             "Parallel Rejected",
				GoalPurpose:       "should fail",
				ParentSwarmID:     curSwarm.SwarmID,
				ParentTaskName:    tName,
				CoordinatorConvID: w.ConversationID,
			}); err == nil {
				t.Fatalf("expected second concurrent child on same task to be rejected when AllowParallelBranch=false")
			}
			if _, err := mgr.InitSwarm(ctx, InitSwarmRequest{
				Title:             "Cycle Attempt",
				GoalPurpose:       "cycle",
				ParentSwarmID:     child.SwarmID,
				CoordinatorConvID: rootCoord,
			}); err == nil {
				t.Fatalf("expected cycle attempt by ancestor coordinator to be rejected")
			}
		}
		curSwarm = child
		curCoord = w.ConversationID
	}

	// Depth 11 MUST be rejected!
	w11, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: curSwarm.SwarmID, CallerConvID: curCoord, Name: "w-d11", Role: RoleWorker, Brief: "w11"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = mgr.CreateTask(CreateTaskRequest{SwarmID: curSwarm.SwarmID, CallerConvID: curCoord, Name: "t-d11", Purpose: "too deep", OwnedPaths: []string{"chain/deep.go"}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = mgr.ClaimTask(ClaimTaskRequest{SwarmID: curSwarm.SwarmID, CallerConvID: curCoord, TaskName: "t-d11", Assignee: "w-d11"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Depth 11 Rejected",
		GoalPurpose:       "exceeds max_depth 10",
		CoordinatorConvID: w11.ConversationID,
	}); err == nil || !strings.Contains(err.Error(), "max_depth") {
		t.Fatalf("expected depth 11 to be rejected with max_depth error, got %v", err)
	}
}

// 16. TestLocalActiveCapSeparateFromTreeCap
func TestLocalActiveCapSeparateFromTreeCap(t *testing.T) {
	mgr, ls, _ := newLineageTestManager(t)
	mgr.watchdog.Stop()
	fed := &lineageFakeFed{}
	mgr.SetFederationDispatcher(fed)
	mgr.SetMaxLocalActiveForTests(2)
	ctx := context.Background()

	rootCoord := "conv-localcap-root"
	autoDisp := true
	s0, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Local Cap Root",
		GoalPurpose:       "Separate NECTERE_MAX_LOCAL_ACTIVE from MaxTreeMembers",
		CoordinatorConvID: rootCoord,
		AutoDispatch:      &autoDisp,
		Recursion:         &RecursionPolicy{MaxTreeMembers: 100, MaxConcurrentActive: 100},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Spawn 2 parked verifiers + 3 local workers + 1 remote comlink worker (6 > local cap 2, all allowed under MaxTreeMembers=100!).
	spawnDualVerifiers(t, mgr, s0.SwarmID, rootCoord)
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w1", Role: RoleWorker, Model: "hydrogen-high", Brief: "w1"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w2", Role: RoleWorker, Model: "hydrogen-high", Brief: "w2"})
	if err != nil {
		t.Fatal(err)
	}
	w3, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w3", Role: RoleWorker, Model: "hydrogen-high", StartParked: true, Brief: "w3"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w-comlink", Role: RoleWorker, Transport: TransportComlink, ComlinkPeer: "peer-cap", StartParked: true, Brief: "remote"})
	if err != nil {
		t.Fatal(err)
	}

	for i := 1; i <= 4; i++ {
		if _, err := mgr.CreateTask(CreateTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: fmt.Sprintf("t%d", i), Purpose: "work"}); err != nil {
			t.Fatal(err)
		}
	}
	// Claim 2 local tasks -> fills NECTERE_MAX_LOCAL_ACTIVE (2/2).
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t1", Assignee: "w1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t2", Assignee: "w2"}); err != nil {
		t.Fatal(err)
	}
	// 3rd local worker claim MUST be rejected by NECTERE_MAX_LOCAL_ACTIVE=2!
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t3", Assignee: "w3"}); err == nil || !strings.Contains(err.Error(), EnvMaxLocalActive) {
		t.Fatalf("expected 3rd local active task rejected by %s, got %v", EnvMaxLocalActive, err)
	}
	// Remote comlink worker claim MUST SUCCEED despite local cap full!
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t4", Assignee: "w-comlink"}); err != nil {
		t.Fatalf("expected remote comlink worker to bypass local active cap, got %v", err)
	}

	// Freeze google in LS model catalog + AIMD -> report w1's task to free 1 local slot -> triggerDeferredDispatches MUST spill w3 over to anthropic & dispatch t3!
	frozenModels := []lsclient.ModelInfo{
		{ModelEnum: "MODEL_GEMINI_4_HYDROGEN_HIGH", Label: "Gemini 4 Hydrogen (High)", QuotaKnown: true, QuotaPct: 1.0, Disabled: true},
		{ModelEnum: "MODEL_CLAUDE_OPUS_5_5_HIGH", Label: "Claude Opus 5.5 (High)", QuotaKnown: true, QuotaPct: 95.0},
	}
	ls.mu.Lock()
	ls.models = frozenModels
	ls.mu.Unlock()
	mgr.QuotaController().UpdateFromModels(frozenModels)
	if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: s0.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t1", Content: "t1 done"}); err != nil {
		t.Fatal(err)
	}
	// Trigger deferred dispatch (as watchdog does on tick).
	mgr.triggerDeferredDispatches(ctx)
	snap, _ := mgr.GetSwarm(s0.SwarmID)
	if snap.Tasks["t3"].Status != TaskStatusActive || snap.Tasks["t3"].Assignee != w3.Name {
		t.Fatalf("expected t3 to auto-dispatch to w3 after local slot freed, got status=%s assignee=%s", snap.Tasks["t3"].Status, snap.Tasks["t3"].Assignee)
	}
	if snap.Members[w3.Name].ModelFamily != "anthropic" {
		t.Fatalf("expected AIMD worker-only SpilloverModel to route w3 from frozen google -> anthropic, got %+v", snap.Members[w3.Name])
	}

	// Quick sanity check atomic concurrent reserve/release safety under -race.
	var okCnt atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if mgr.localActive.TryAcquire(s0.SwarmID, fmt.Sprintf("race-conv-%d", idx), "k", 2) {
				okCnt.Add(1)
				mgr.localActive.Release(s0.SwarmID, fmt.Sprintf("race-conv-%d", idx), "k")
			}
		}(i)
	}
	wg.Wait()
	_ = okCnt.Load()
}

func countFilesInDir(t *testing.T, dir string) int {
	t.Helper()
	var count int
	err := filepath.WalkDir(dir, func(_ string, d os.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		if !d.IsDir() {
			count++
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
	return count
}

func TestReportWorkRejectsUnrelatedChildSwarmID(t *testing.T) {
	mgr, _, _ := newLineageTestManager(t)
	ctx := context.Background()

	rootCoord := "conv-root-launder"
	s0, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Root S0",
		GoalPurpose:       "Reject unrelated child_swarm_ids",
		CoordinatorConvID: rootCoord,
		Recursion:         &RecursionPolicy{MaxDepth: 5, MaxChildrenPerNode: 5, MaxActiveSwarms: 20},
	})
	if err != nil {
		t.Fatal(err)
	}
	spawnDualVerifiers(t, mgr, s0.SwarmID, rootCoord)
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w1", Role: RoleWorker, Brief: "worker 1"})
	if err != nil {
		t.Fatal(err)
	}
	w2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w2", Role: RoleWorker, Brief: "worker 2"})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := mgr.CreateTask(CreateTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "t1", Purpose: "task 1", OwnedPaths: []string{"pkg/t1/**"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "t2", Purpose: "task 2", OwnedPaths: []string{"pkg/t2/**"}}); err != nil {
		t.Fatal(err)
	}
	t1Claimed, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t1", Assignee: "w1"})
	if err != nil {
		t.Fatal(err)
	}
	t2Claimed, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t2", Assignee: "w2"})
	if err != nil {
		t.Fatal(err)
	}

	// w2 sprouts a legitimate child swarm S2 under t2, completes a child task, and finishes S2.
	s2, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Legit Child S2",
		GoalPurpose:       "Child of t2",
		CoordinatorConvID: w2.ConversationID,
		ParentSwarmID:     s0.SwarmID,
		ParentTaskName:    "t2",
	})
	if err != nil {
		t.Fatalf("sprout S2 under t2: %v", err)
	}
	cw, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s2.SwarmID, CallerConvID: w2.ConversationID, Name: "cw", Role: RoleWorker, Brief: "child worker"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{SwarmID: s2.SwarmID, CallerConvID: w2.ConversationID, Name: "ct1", Purpose: "child leaf", OwnedPaths: []string{"pkg/t2/leaf.go"}}); err != nil {
		t.Fatal(err)
	}
	ctClaimed, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: s2.SwarmID, CallerConvID: w2.ConversationID, TaskName: "ct1", Assignee: "cw"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: s2.SwarmID, CallerConvID: cw.ConversationID, TaskName: "ct1", Content: "child leaf done"}); err != nil {
		t.Fatal(err)
	}
	s2Snap, _ := mgr.GetSwarm(s2.SwarmID)
	for _, wn := range ctClaimed.RequiredWitnesses {
		wm := s2Snap.Members[wn]
		if _, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: s2.SwarmID, CallerConvID: wm.ConversationID, TaskName: "ct1", Assessment: "ok"}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := mgr.ResolveTask(ResolveTaskRequest{SwarmID: s2.SwarmID, CallerConvID: w2.ConversationID, TaskName: "ct1", Outcome: "accept", Reason: "ok"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.FinishSwarmWithOptions(ctx, s2.SwarmID, w2.ConversationID, SwarmStatusCompleted, true); err != nil {
		t.Fatal(err)
	}

	// Also create and complete an unrelated independent root swarm S_other.
	otherCoord := "conv-other-root"
	sOther, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Unrelated Root",
		GoalPurpose:       "Unrelated swarm",
		CoordinatorConvID: otherCoord,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.FinishSwarmWithOptions(ctx, sOther.SwarmID, otherCoord, SwarmStatusCompleted, true); err != nil {
		t.Fatal(err)
	}

	s0ArtDir := filepath.Join(mgr.dataDir, "swarms", s0.SwarmID, "artifacts")
	artCountBefore := countFilesInDir(t, s0ArtDir)

	// (a)+(d) Reporting t1 with an unrelated sibling child swarm OR an unrelated root swarm MUST fail closed!
	for _, bogusID := range []string{s2.SwarmID, sOther.SwarmID, "swm-nonexistent-999"} {
		if _, err := mgr.ReportWork(ReportWorkRequest{
			SwarmID:       s0.SwarmID,
			CallerConvID:  w1.ConversationID,
			TaskName:      "t1",
			Content:       "attempting rollup laundering",
			ChildSwarmIDs: []string{bogusID},
		}); err == nil {
			t.Fatalf("expected ReportWork on t1 with unrelated child_swarm_id %q to fail closed", bogusID)
		}
	}

	// Verify t1 stayed active, no rollup artifact was linked, and zero artifacts were written to S0's ArtifactStore!
	s0After, _ := mgr.GetSwarm(s0.SwarmID)
	if s0After.Tasks["t1"].Status != TaskStatusActive {
		t.Fatalf("expected t1 to remain active after rejected ReportWork, got %s", s0After.Tasks["t1"].Status)
	}
	if len(s0After.Tasks["t1"].ChildSwarmIDs) != 0 || len(s0After.Tasks["t1"].Artifacts) != 0 {
		t.Fatalf("expected zero children/artifacts attached to t1, got children=%v arts=%v", s0After.Tasks["t1"].ChildSwarmIDs, s0After.Tasks["t1"].Artifacts)
	}
	if got := countFilesInDir(t, s0ArtDir); got != artCountBefore {
		t.Fatalf("expected zero rollup artifacts stored in S0 artifacts dir (before=%d after=%d)", artCountBefore, got)
	}

	// (b) buildChildSwarmProofRollup must fail closed on mismatched parentSwarmID/parentTaskID or root swarm without child lineage!
	if _, _, err := mgr.buildChildSwarmProofRollup(s0.SwarmID, "t1", t1Claimed.TaskID, t1Claimed.Generation, s2.SwarmID); err == nil {
		t.Fatal("expected buildChildSwarmProofRollup with mismatched parentTaskID (t1 vs t2) to fail closed")
	}
	if _, _, err := mgr.buildChildSwarmProofRollup("swm-wrong-parent", "t2", t2Claimed.TaskID, t2Claimed.Generation, s2.SwarmID); err == nil {
		t.Fatal("expected buildChildSwarmProofRollup with mismatched parentSwarmID to fail closed")
	}
	if _, _, err := mgr.buildChildSwarmProofRollup(s0.SwarmID, "t1", t1Claimed.TaskID, t1Claimed.Generation, sOther.SwarmID); err == nil {
		t.Fatal("expected buildChildSwarmProofRollup on root swarm (no child lineage) to fail closed")
	}
	// Legitimate build (with empty args, as ExportRemoteChildProofBundle calls it) takes parent fields exclusively from snap.Lineage.
	legitRollup, legitRollupRaw, err := mgr.buildChildSwarmProofRollup("", "", "", 0, s2.SwarmID)
	if err != nil {
		t.Fatalf("legitimate buildChildSwarmProofRollup failed: %v", err)
	}
	if legitRollup.ParentSwarmID != s0.SwarmID || legitRollup.ParentTaskID != t2Claimed.TaskID || legitRollup.ParentTaskName != "t2" || legitRollup.ParentGeneration != t2Claimed.Generation {
		t.Fatalf("expected rollup parent fields exclusively from snap.Lineage, got %+v", legitRollup)
	}

	// (c) AttachRemoteChildRollup must reject mismatched ParentTaskID or ParentSwarmID BEFORE writing any artifacts!
	if _, _, err := mgr.AttachRemoteChildRollup(s0.SwarmID, "t1", s2.SwarmID, legitRollupRaw, nil); err == nil {
		t.Fatal("expected AttachRemoteChildRollup with mismatched parent task (t1 vs t2) to fail closed")
	}
	wrongParentRollup := *legitRollup
	wrongParentRollup.ParentSwarmID = "swm-wrong-parent"
	wrongParentRaw, _ := json.Marshal(wrongParentRollup)
	if _, _, err := mgr.AttachRemoteChildRollup(s0.SwarmID, "t2", s2.SwarmID, wrongParentRaw, nil); err == nil {
		t.Fatal("expected AttachRemoteChildRollup with mismatched ParentSwarmID to fail closed")
	}
	if got := countFilesInDir(t, s0ArtDir); got != artCountBefore {
		t.Fatalf("expected rejected AttachRemoteChildRollup to store zero artifacts (before=%d after=%d)", artCountBefore, got)
	}

	// (c) ReportWork remote branch must ALSO reject a mismatched remote rollup even if manually planted on task artifacts!
	ls0, err := mgr.getLiveShallow(s0.SwarmID)
	if err != nil {
		t.Fatal(err)
	}
	forgedCID := "swm-remote-forged-001"
	forgedRollup := *legitRollup
	forgedRollup.ChildSwarmID = forgedCID // ParentTaskID is still t2Claimed.TaskID != t1Claimed.TaskID!
	forgedRaw, _ := json.Marshal(forgedRollup)
	forgedRef, err := ls0.artifacts.Put(forgedRaw, "application/json")
	if err != nil {
		t.Fatal(err)
	}
	ls0.mu.Lock()
	ls0.state.Tasks["t1"].ChildSwarmIDs = []string{forgedCID}
	ls0.state.Tasks["t1"].Artifacts["child_rollup:"+forgedCID] = forgedRef
	ls0.mu.Unlock()

	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID:      s0.SwarmID,
		CallerConvID: w1.ConversationID,
		TaskName:     "t1",
		Content:      "attempting remote rollup parent mismatch",
	}); err == nil {
		t.Fatal("expected ReportWork remote branch to reject rollup with mismatched ParentTaskID")
	}
	s0Check, _ := mgr.GetSwarm(s0.SwarmID)
	if s0Check.Tasks["t1"].Status != TaskStatusActive {
		t.Fatalf("expected t1 to stay active after remote rollup mismatch, got %s", s0Check.Tasks["t1"].Status)
	}
}

func TestLineageHardeningGlobEnvelopeRootKeyAndDepth1Grant(t *testing.T) {
	mgr, _, _ := newLineageTestManager(t)
	ctx := context.Background()

	rootCoord := "conv-root-harden"
	s0, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Hardening S0",
		GoalPurpose:       "Test glob owned_paths, nil rootPub fail-closed, depth-1 Parent==Root",
		CoordinatorConvID: rootCoord,
		Recursion:         &RecursionPolicy{MaxDepth: 5, MaxChildrenPerNode: 5, MaxActiveSwarms: 20},
	})
	if err != nil {
		t.Fatal(err)
	}
	spawnDualVerifiers(t, mgr, s0.SwarmID, rootCoord)
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w1", Role: RoleWorker, Brief: "w1"})
	if err != nil {
		t.Fatal(err)
	}
	w2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w2", Role: RoleWorker, Brief: "w2"})
	if err != nil {
		t.Fatal(err)
	}

	// (e) Parent task declared with glob owned_paths ("pkg/*_test.go") sprouts cleanly with canonical prefix envelope "pkg".
	if _, err := mgr.CreateTask(CreateTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "t_glob", Purpose: "glob owned", OwnedPaths: []string{"pkg/*_test.go"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t_glob", Assignee: "w1"}); err != nil {
		t.Fatal(err)
	}
	sGlob1, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Glob Child 1",
		GoalPurpose:       "Child under glob parent task",
		CoordinatorConvID: w1.ConversationID,
		ParentSwarmID:     s0.SwarmID,
		ParentTaskName:    "t_glob",
	})
	if err != nil {
		t.Fatalf("expected child sprout from glob owned_paths task to succeed, got %v", err)
	}
	if !slices.Equal(sGlob1.Lineage.PathEnvelope, []string{"pkg"}) {
		t.Fatalf("expected canonical child PathEnvelope [pkg], got %v", sGlob1.Lineage.PathEnvelope)
	}

	// (e) Legacy/unnormalized raw glob directly in parentTask.OwnedPaths ALSO sprouts cleanly without widening parent envelope!
	if _, err := mgr.CreateTask(CreateTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "t_raw_glob", Purpose: "raw glob", OwnedPaths: []string{"mod/sub"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t_raw_glob", Assignee: "w2"}); err != nil {
		t.Fatal(err)
	}
	ls0, err := mgr.getLiveShallow(s0.SwarmID)
	if err != nil {
		t.Fatal(err)
	}
	ls0.mu.Lock()
	ls0.state.Tasks["t_raw_glob"].OwnedPaths = []string{"mod/sub/*_test.go"}
	ls0.mu.Unlock()

	// Explicit glob in child req.PathEnvelope MUST STILL be rejected!
	if _, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Bad Glob Envelope",
		GoalPurpose:       "Reject glob in child PathEnvelope",
		CoordinatorConvID: w2.ConversationID,
		ParentSwarmID:     s0.SwarmID,
		ParentTaskName:    "t_raw_glob",
		PathEnvelope:      []string{"mod/sub/*.go"},
	}); err == nil {
		t.Fatal("expected explicit non-trailing glob in child PathEnvelope to still be rejected")
	}
	sGlob2, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Glob Child 2",
		GoalPurpose:       "Child under raw-glob parent task",
		CoordinatorConvID: w2.ConversationID,
		ParentSwarmID:     s0.SwarmID,
		ParentTaskName:    "t_raw_glob",
	})
	if err != nil {
		t.Fatalf("expected child sprout from raw-glob parentTask.OwnedPaths to succeed, got %v", err)
	}
	if !slices.Equal(sGlob2.Lineage.PathEnvelope, []string{"mod/sub"}) {
		t.Fatalf("expected child PathEnvelope [mod/sub], got %v", sGlob2.Lineage.PathEnvelope)
	}
	// Verify deriveParentBaseEnvelope never widens parentLineage.PathEnvelope on "*.go" -> ".".
	narrowed, err := deriveParentBaseEnvelope([]string{"*.go"}, []string{"pkg/sub"})
	if err != nil || !slices.Equal(narrowed, []string{"pkg/sub"}) {
		t.Fatalf("expected *.go intersected with [pkg/sub] -> [pkg/sub], got %v err=%v", narrowed, err)
	}

	// (g) Depth-1 DelegationGrant with ParentSwarmID != RootSwarmID MUST fail closed in both VerifyDelegationGrant and VerifyGrantChain!
	_, delPub, ok, err := ls0.vault.Identity("w1")
	if err != nil || !ok {
		t.Fatalf("missing w1 identity: err=%v ok=%v", err, ok)
	}
	badDepth1, _, err := signDelegationGrant(ls0.vault, RoleCoordinator, DelegationGrant{
		Version:          1,
		RootSwarmID:      "swm-root-expected",
		ParentSwarmID:    "swm-parent-different",
		ParentGoalID:     s0.NexumGoalID,
		ParentTaskID:     "task-1",
		ParentGeneration: 1,
		DelegatePubID:    delPub.ID(),
		ChildSwarmID:     "swm-child-bad-d1",
		Depth:            1,
		Policy:           defaultRecursionPolicy(),
	})
	if err != nil {
		t.Fatalf("sign bad depth-1 grant: %v", err)
	}
	if err := VerifyDelegationGrant(&badDepth1, &badDepth1.ParentAuthorityPub, time.Time{}); err == nil {
		t.Fatal("expected VerifyDelegationGrant to reject depth-1 grant with ParentSwarmID != RootSwarmID")
	}
	if err := VerifyGrantChain([]DelegationGrant{badDepth1}, &badDepth1, &badDepth1.ParentAuthorityPub, time.Time{}); err == nil {
		t.Fatal("expected VerifyGrantChain to reject depth-1 grant with ParentSwarmID != RootSwarmID")
	}

	// (f) VerifySwarmTree MUST fail closed when root coordinator public key is missing!
	emptyVault, err := OpenKeyVault(filepath.Join(t.TempDir(), "empty_vault.enc"), s0.SwarmID, mgr.vaultKey)
	if err != nil {
		t.Fatal(err)
	}
	ls0.mu.Lock()
	origVault := ls0.vault
	ls0.vault = emptyVault
	ls0.mu.Unlock()
	if _, err := mgr.VerifySwarmTree(s0.SwarmID, false); err == nil {
		t.Fatal("expected VerifySwarmTree to fail closed when root coordinator public key is missing")
	}
	ls0.mu.Lock()
	ls0.vault = origVault
	ls0.mu.Unlock()
}

// 18. TestAutoScalePoolVerifierNaming
func TestAutoScalePoolVerifierNaming(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"google", "google"},
		{"anthropic", "anthropic"},
		{"openai", "openai"},
		{"other", "other"},
		{"", "other"},
		{"  Google ", "google"},
		{"customfamilyname", "customfami"},
	}
	for _, tc := range cases {
		if got := autoScaleFamilyPrefix(tc.in); got != tc.want {
			t.Fatalf("autoScaleFamilyPrefix(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	mgr, _, _ := newLineageTestManager(t)
	ctx := context.Background()
	rootCoord := "conv-autoscale-name-root"

	s0, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "AutoScale Naming",
		GoalPurpose:       "Verify canonical family prefix and collision bump",
		CoordinatorConvID: rootCoord,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = spawnDualVerifiers(t, mgr, s0.SwarmID, rootCoord)

	// Google family must produce ver-google-auto-2 (not ver-googl-auto-2).
	mgr.autoScalePoolVerifierAsync(s0.SwarmID, "google")
	s0Snap, _ := mgr.GetSwarm(s0.SwarmID)
	if m := s0Snap.Members["ver-google-auto-2"]; m == nil || m.Role != RoleVerifier || m.State == MemberStateKilled {
		t.Fatalf("expected live ver-google-auto-2 verifier, got members=%+v", s0Snap.Members)
	}
	if s0Snap.Members["ver-googl-auto-2"] != nil {
		t.Fatalf("unexpected truncated name ver-googl-auto-2")
	}

	// Pre-occupy ver-anthropic-auto-2 with a live non-anthropic member so famCount stays 1
	// and auto-scaling anthropic bumps index to ver-anthropic-auto-3.
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      s0.SwarmID,
		CallerConvID: rootCoord,
		Name:         "ver-anthropic-auto-2",
		Role:         RoleWorker,
		Brief:        "occupy colliding name",
	}); err != nil {
		t.Fatal(err)
	}
	mgr.autoScalePoolVerifierAsync(s0.SwarmID, "anthropic")
	s0After, _ := mgr.GetSwarm(s0.SwarmID)
	if m := s0After.Members["ver-anthropic-auto-3"]; m == nil || m.Role != RoleVerifier || m.State == MemberStateKilled {
		t.Fatalf("expected collision bump to ver-anthropic-auto-3, got members=%+v", s0After.Members)
	}
}

// 19. TestVerifySwarmTreePrunedUnclaimedChildRollup
func TestVerifySwarmTreePrunedUnclaimedChildRollup(t *testing.T) {
	mgr, _, _ := newLineageTestManager(t)
	ctx := context.Background()
	rootCoord := "conv-prune-rollup-root"

	s0, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Pruned Unclaimed Rollup Root",
		GoalPurpose:       "Verify pruned child with unclaimed task passes and status mismatch fails",
		CoordinatorConvID: rootCoord,
	})
	if err != nil {
		t.Fatal(err)
	}
	va, vg := spawnDualVerifiers(t, mgr, s0.SwarmID, rootCoord)
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      s0.SwarmID,
		CallerConvID: rootCoord,
		Name:         "w1",
		Role:         RoleWorker,
		Brief:        "w1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:      s0.SwarmID,
		CallerConvID: rootCoord,
		Name:         "t1",
		Purpose:      "p1",
		OwnedPaths:   []string{"pkg/**"},
		Witnesses:    []string{va.Name, vg.Name},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      s0.SwarmID,
		CallerConvID: rootCoord,
		TaskName:     "t1",
		Assignee:     "w1",
	}); err != nil {
		t.Fatal(err)
	}

	s1, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Pruned Child",
		GoalPurpose:       "Child with unclaimed task",
		CoordinatorConvID: w1.ConversationID,
		ParentSwarmID:     s0.SwarmID,
		ParentTaskName:    "t1",
	})
	if err != nil {
		t.Fatal(err)
	}
	// Create an unclaimed task in S1 (registered in child GoalPlan, never claimed/handed off).
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:      s1.SwarmID,
		CallerConvID: w1.ConversationID,
		Name:         "c_unclaimed",
		Purpose:      "never claimed",
		OwnedPaths:   []string{"pkg/unclaimed.go"},
	}); err != nil {
		t.Fatal(err)
	}

	// Prune S1 before c_unclaimed is ever claimed.
	prunedSnap, err := mgr.PruneChildSwarm(ctx, rootCoord, s1.SwarmID, "cancelled_by_root", true)
	if err != nil {
		t.Fatalf("PruneChildSwarm: %v", err)
	}
	if prunedSnap.Status != SwarmStatusPruned {
		t.Fatalf("expected s1 status pruned, got %s", prunedSnap.Status)
	}

	// Complete parent task t1 referencing the pruned child.
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID:            s0.SwarmID,
		CallerConvID:       w1.ConversationID,
		TaskName:           "t1",
		Content:            "Parent t1 completed after child prune.",
		Summary:            "t1 done",
		AutoFinishChildren: true,
	}); err != nil {
		t.Fatalf("ReportWork t1: %v", err)
	}
	for _, wConv := range []string{va.ConversationID, vg.ConversationID} {
		if _, err := mgr.WitnessReview(WitnessReviewRequest{
			SwarmID:      s0.SwarmID,
			CallerConvID: wConv,
			TaskName:     "t1",
			Dissent:      false,
			Assessment:   "Verified t1.",
		}); err != nil {
			t.Fatalf("WitnessReview t1: %v", err)
		}
	}
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID:      s0.SwarmID,
		CallerConvID: rootCoord,
		TaskName:     "t1",
		Outcome:      "accept",
		Reason:       "accepted",
	}); err != nil {
		t.Fatalf("ResolveTask t1: %v", err)
	}

	// (1) VerifySwarmTree MUST pass when pruned child has an unclaimed task.
	rep, err := mgr.VerifySwarmTree(s0.SwarmID, false)
	if err != nil {
		t.Fatalf("VerifySwarmTree(pruned unclaimed child): %v", err)
	}
	if !rep.AllVerified || !rep.GoalPlanVerified || !rep.DelegationVerified {
		t.Fatalf("expected VerifySwarmTree to pass for pruned unclaimed child, got %+v", rep)
	}

	// (2) Non-pruned rollup with the same unfinalized task MUST fail closed.
	ls1, err := mgr.getLiveShallow(s1.SwarmID)
	if err != nil {
		t.Fatal(err)
	}
	stores1, _, release1, err := mgr.acquireSwarmStores(ls1)
	if err != nil {
		t.Fatal(err)
	}
	plan1, err := stores1.Goals.View(s1.NexumGoalID)
	release1()
	if err != nil {
		t.Fatal(err)
	}
	if covErr := verifyRollupGoalPlanCoverage(plan1, &ChildSwarmProofRollup{ChildStatus: SwarmStatusCompleted}); covErr == nil {
		t.Fatal("expected verifyRollupGoalPlanCoverage to fail closed for non-pruned unfinalized task")
	}

	// (3) VerifySwarmTree MUST fail closed when expectedRollup.ChildStatus != snap.Status.
	ls1.mu.Lock()
	ls1.state.Status = SwarmStatusCompleted
	ls1.mu.Unlock()
	mismatchRep, err := mgr.VerifySwarmTree(s0.SwarmID, false)
	ls1.mu.Lock()
	ls1.state.Status = SwarmStatusPruned
	ls1.mu.Unlock()
	if err == nil && mismatchRep.AllVerified {
		t.Fatal("expected VerifySwarmTree to fail closed when expectedRollup.ChildStatus != snap.Status")
	}
}
