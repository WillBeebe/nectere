package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func typeContainsPointer(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.String, reflect.Slice, reflect.Map, reflect.Func, reflect.Interface, reflect.Chan, reflect.UnsafePointer:
		return true
	case reflect.Array:
		return typeContainsPointer(t.Elem())
	case reflect.Struct:
		for i := 0; i < t.NumField(); i++ {
			if typeContainsPointer(t.Field(i).Type) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func assertPointerBeforeScalarLayout(t *testing.T, typ reflect.Type) {
	t.Helper()
	seenScalar := false
	prevScalarAlign := 0
	for i := 0; i < typ.NumField(); i++ {
		f := typ.Field(i)
		hasPtr := typeContainsPointer(f.Type)
		if hasPtr {
			if seenScalar {
				t.Fatalf("struct %s breaks pointer-before-scalar layout: pointer field %s (%s) appears after scalar tail", typ.Name(), f.Name, f.Type)
			}
			continue
		}
		seenScalar = true
		align := f.Type.Align()
		if prevScalarAlign > 0 && align > prevScalarAlign {
			t.Fatalf("struct %s scalar tail alignment increases at %s (%s align=%d > prev=%d)", typ.Name(), f.Name, f.Type, align, prevScalarAlign)
		}
		prevScalarAlign = align
	}
}

func TestKnownFederationOpMidTaskTaperAndStructLayout(t *testing.T) {
	wantOps := map[string]string{
		"task_progress":      OpTaskProgress,
		"mid_task_taper":     OpMidTaskTaper,
		"mid_task_taper_ack": OpMidTaskTaperAck,
	}
	for wantStr, gotConst := range wantOps {
		check(t, gotConst == wantStr, "op constant mismatch: got %q want %q", gotConst, wantStr)
		check(t, IsKnownFederationOp(gotConst), "IsKnownFederationOp(%q) = false", gotConst)
		check(t, normalizeNectereOp(gotConst) == gotConst, "normalizeNectereOp(%q) = %q", gotConst, normalizeNectereOp(gotConst))
	}
	check(t, slices.Contains(DefaultFederationCapabilities(), ComlinkCapMidTaskTaper), "DefaultFederationCapabilities missing %s", ComlinkCapMidTaskTaper)

	assertPointerBeforeScalarLayout(t, reflect.TypeOf(RemoteTaskProgress{}))
	assertPointerBeforeScalarLayout(t, reflect.TypeOf(MidTaskTaperRequest{}))
	assertPointerBeforeScalarLayout(t, reflect.TypeOf(MidTaskTaperAck{}))

	// JSON round-trip for remoteOpMessage carrying TaskProgress, MidTaskTaper, MidTaskTaperAck, and UsageDetail.
	orig := remoteOpMessage{
		NectereOp:    OpWorkReport,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "msg-rt-1",
		SwarmID:      "swm-rt",
		MemberName:   "w1",
		TaskName:     "t1",
		Generation:   2,
		TokenUsage:   map[string]uint64{"total": 1850},
		UsageDetail: &lsclient.TokenUsage{
			InputTokens:     1000,
			OutputTokens:    400,
			CacheReadTokens: 300,
			ThinkingTokens:  150,
			ModelCalls:      4,
		},
		TaskProgress: &RemoteTaskProgress{
			SwarmID:               "swm-rt",
			MemberName:            "w1",
			TaskName:              "t1",
			Status:                "CORTEX_STEP_STATUS_RUNNING",
			CurrentModel:          "MODEL_GEMINI_PRO",
			Generation:            2,
			StepCount:             6,
			ReadSteps:             3,
			EditSteps:             2,
			CommandSteps:          1,
			CheckpointCount:       2,
			LastCheckpointStep:    3,
			StepsSinceCheckpoint:  2,
			ActiveMutatingTool:    true,
			ActivePlannerResponse: true,
			Usage: &lsclient.TokenUsage{
				InputTokens:    800,
				OutputTokens:   200,
				ThinkingTokens: 100,
				ModelCalls:     2,
			},
		},
		MidTaskTaper: &MidTaskTaperRequest{
			RequestID:       "taper-abc",
			SwarmID:         "swm-rt",
			MemberName:      "w1",
			TaskName:        "t1",
			Generation:      2,
			TargetModelEnum: "MODEL_GEMINI_FLASH_NEXT",
			CheckpointModel: "MODEL_GEMINI_FLASH_LITE",
			Compact:         true,
		},
		MidTaskTaperAck: &MidTaskTaperAck{
			RequestID:        "taper-abc",
			Switched:         true,
			AppliedModelEnum: "MODEL_GEMINI_FLASH_NEXT",
			Generation:       2,
		},
	}
	raw, err := json.Marshal(orig)
	must(t, err)
	var decoded remoteOpMessage
	must(t, json.Unmarshal(raw, &decoded))
	check(t, decoded.UsageDetail != nil && decoded.UsageDetail.InputTokens == 1000 && decoded.UsageDetail.ThinkingTokens == 150 && decoded.UsageDetail.ModelCalls == 4,
		"UsageDetail round-trip mismatch: %+v", decoded.UsageDetail)
	check(t, decoded.TaskProgress != nil && decoded.TaskProgress.StepCount == 6 && decoded.TaskProgress.EditSteps == 2 && decoded.TaskProgress.ActiveMutatingTool &&
		decoded.TaskProgress.ActivePlannerResponse && decoded.TaskProgress.CheckpointCount == 2 && decoded.TaskProgress.LastCheckpointStep == 3 && decoded.TaskProgress.StepsSinceCheckpoint == 2,
		"TaskProgress round-trip mismatch: %+v", decoded.TaskProgress)
	snap := remoteTaskProgressToSwarmSnapshot("peer-1", *decoded.TaskProgress)
	check(t, snap.ActivePlannerResponse && snap.ActiveMutatingTool, "remoteTaskProgressToSwarmSnapshot must propagate ActivePlannerResponse: %+v", snap)
	check(t, decoded.MidTaskTaper != nil && decoded.MidTaskTaper.TargetModelEnum == "MODEL_GEMINI_FLASH_NEXT" &&
		decoded.MidTaskTaper.CheckpointModel == "MODEL_GEMINI_FLASH_LITE" && decoded.MidTaskTaper.Compact,
		"MidTaskTaper round-trip mismatch: %+v", decoded.MidTaskTaper)
	check(t, decoded.MidTaskTaperAck != nil && decoded.MidTaskTaperAck.Switched && decoded.MidTaskTaperAck.AppliedModelEnum == "MODEL_GEMINI_FLASH_NEXT",
		"MidTaskTaperAck round-trip mismatch: %+v", decoded.MidTaskTaperAck)
}

type recordedCancelCall struct {
	CascadeID           string
	KillBackgroundTasks bool
}

type midTaskCascadeState struct {
	status                string
	stepCount             int
	readSteps             int
	editSteps             int
	commandSteps          int
	mcpSteps              int
	errorSteps            int
	recentErrors          int
	waitingStepCount      int
	checkpointCount       int
	lastCheckpointStep    int
	stepsSinceCheckpoint  int
	activeMutatingTool    bool
	activePlannerResponse bool
	reportingWork         bool
	lastReply             string
	lastError             string
	recentSteps           []lsclient.SessionStepSummary
	usage                 lsclient.TokenUsage
	waitCh                chan struct{}
	waitClosed            bool
	turn                  int
}

// midTaskMockLS implements lsclient.API, lsclient.SessionStateProvider, and lsclient.TokenUsageProvider
// with deterministic pause/IDLE/resume transitions for mid-task tapering tests.
type midTaskMockLS struct {
	mu                     sync.Mutex
	seq                    int
	cascades               map[string]*midTaskCascadeState
	sends                  []lsclient.SendMessageParams
	cancels                []recordedCancelCall
	waitIdleReturnTimedOut bool
	sendSecondErr          error
	sendResumeErrFn        func(cid string, params lsclient.SendMessageParams) error
	onPause                func(cid string, killBG bool)
	onResume               func(cid string, params lsclient.SendMessageParams)
	onPostFinishTokenUsage func(cid string)
	waitEnterCh            chan int
	cancelCh               chan recordedCancelCall
	sendCh                 chan lsclient.SendMessageParams
	compactDisabled        atomic.Bool
}

func (m *midTaskMockLS) SupportsContextCompact(string) bool { return !m.compactDisabled.Load() }

var (
	_ lsclient.API                  = (*midTaskMockLS)(nil)
	_ lsclient.SessionStateProvider = (*midTaskMockLS)(nil)
	_ lsclient.TokenUsageProvider   = (*midTaskMockLS)(nil)
)

func newMidTaskMockLS() *midTaskMockLS {
	return &midTaskMockLS{
		cascades:    make(map[string]*midTaskCascadeState),
		waitEnterCh: make(chan int, 32),
		cancelCh:    make(chan recordedCancelCall, 32),
		sendCh:      make(chan lsclient.SendMessageParams, 32),
	}
}

func (m *midTaskMockLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	return []lsclient.ModelInfo{
		{Label: "Gemini Pro", ModelEnum: "MODEL_GEMINI_PRO", IsDefault: true},
		{Label: "Gemini Flash Next", ModelEnum: "MODEL_GEMINI_FLASH_NEXT"},
	}, nil
}

func (m *midTaskMockLS) ResolveModel(_ context.Context, q string) (lsclient.ResolvedModel, error) {
	switch strings.ToLower(strings.TrimSpace(q)) {
	case "pro", "pro-next", "model_gemini_pro":
		return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO", Label: "Gemini Pro"}, nil
	case "flash-next", "model_gemini_flash_next":
		return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_FLASH_NEXT", Label: "Gemini Flash Next"}, nil
	default:
		return lsclient.ResolvedModel{Enum: q, Label: q}, nil
	}
}

func (m *midTaskMockLS) StartCascade(_ context.Context, _ lsclient.StartCascadeParams) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.seq++
	cid := fmt.Sprintf("conv-taper-%d", m.seq)
	m.cascades[cid] = &midTaskCascadeState{
		status: "CASCADE_RUN_STATUS_RUNNING",
		waitCh: make(chan struct{}),
	}
	return cid, nil
}

func (m *midTaskMockLS) SendUserCascadeMessage(_ context.Context, params lsclient.SendMessageParams) error {
	m.mu.Lock()
	st := m.cascades[params.CascadeID]
	if st != nil && st.turn >= 1 {
		if m.sendResumeErrFn != nil {
			fn := m.sendResumeErrFn
			m.mu.Unlock()
			if err := fn(params.CascadeID, params); err != nil {
				return err
			}
			m.mu.Lock()
			st = m.cascades[params.CascadeID]
		} else if m.sendSecondErr != nil {
			err := m.sendSecondErr
			m.mu.Unlock()
			return err
		}
	}
	m.sends = append(m.sends, params)
	var onResume func(string, lsclient.SendMessageParams)
	if st != nil {
		st.turn++
		if st.turn > 1 {
			st.status = "CASCADE_RUN_STATUS_RUNNING"
			st.waitCh = make(chan struct{})
			st.waitClosed = false
			onResume = m.onResume
		}
	}
	m.mu.Unlock()
	if onResume != nil {
		onResume(params.CascadeID, params)
	}
	select {
	case m.sendCh <- params:
	default:
	}
	return nil
}

func (m *midTaskMockLS) WaitForConversationFullyIdle(ctx context.Context, cascadeID string, _ bool) (bool, error) {
	m.mu.Lock()
	st := m.cascades[cascadeID]
	if st == nil {
		m.mu.Unlock()
		return false, nil
	}
	if m.waitIdleReturnTimedOut && strings.Contains(strings.ToUpper(st.status), "RUNNING") {
		m.mu.Unlock()
		return true, nil
	}
	if strings.Contains(strings.ToUpper(st.status), "IDLE") || strings.Contains(strings.ToUpper(st.status), "DONE") {
		m.mu.Unlock()
		return false, nil
	}
	turn := st.turn
	ch := st.waitCh
	m.mu.Unlock()

	select {
	case m.waitEnterCh <- turn:
	default:
	}

	select {
	case <-ch:
		return false, nil
	case <-ctx.Done():
		return false, ctx.Err()
	}
}

func (m *midTaskMockLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]lsclient.TrajectorySummary, len(m.cascades))
	for cid, st := range m.cascades {
		out[cid] = lsclient.TrajectorySummary{
			CascadeID: cid,
			Status:    st.status,
			StepCount: uint32(st.stepCount),
		}
	}
	return out, nil
}

func (m *midTaskMockLS) GetCascadeTrajectory(_ context.Context, cascadeID string) (*lsclient.TrajectorySnapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st := m.cascades[cascadeID]
	if st == nil {
		return &lsclient.TrajectorySnapshot{CascadeID: cascadeID}, nil
	}
	return &lsclient.TrajectorySnapshot{
		CascadeID: cascadeID,
		Status:    st.status,
		StepCount: int32(st.stepCount),
		LastReply: st.lastReply,
		LastError: st.lastError,
	}, nil
}

func (m *midTaskMockLS) GetCascadeSessionState(_ context.Context, cascadeID string) (*lsclient.SessionState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st := m.cascades[cascadeID]
	if st == nil {
		return &lsclient.SessionState{CascadeID: cascadeID}, nil
	}
	u := st.usage
	return &lsclient.SessionState{
		CascadeID:             cascadeID,
		Status:                st.status,
		LastReplyExcerpt:      st.lastReply,
		LastError:             st.lastError,
		RecentSteps:           slices.Clone(st.recentSteps),
		Usage:                 &u,
		StepCount:             st.stepCount,
		ReadSteps:             st.readSteps,
		EditSteps:             st.editSteps,
		CommandSteps:          st.commandSteps,
		MCPSteps:              st.mcpSteps,
		ErrorSteps:            st.errorSteps,
		RecentErrors:          st.recentErrors,
		WaitingStepCount:      st.waitingStepCount,
		CheckpointCount:       st.checkpointCount,
		LastCheckpointStep:    st.lastCheckpointStep,
		StepsSinceCheckpoint:  st.stepsSinceCheckpoint,
		ActiveMutatingTool:    st.activeMutatingTool,
		ActivePlannerResponse: st.activePlannerResponse,
		ReportingWork:         st.reportingWork,
	}, nil
}

func (m *midTaskMockLS) GetCascadeTokenUsage(_ context.Context, cascadeID string) (*lsclient.TokenUsage, error) {
	m.mu.Lock()
	st := m.cascades[cascadeID]
	var hook func(string)
	if st != nil && strings.Contains(strings.ToUpper(st.status), "IDLE") && m.onPostFinishTokenUsage != nil {
		hook = m.onPostFinishTokenUsage
	}
	var u lsclient.TokenUsage
	if st != nil {
		u = st.usage
	}
	m.mu.Unlock()
	if hook != nil {
		hook(cascadeID)
	}
	return &u, nil
}

func (m *midTaskMockLS) HandleAskQuestion(context.Context, string, string, uint32, []lsclient.AskQuestionEntry) error {
	return nil
}

func (m *midTaskMockLS) HandlePermission(context.Context, string, string, uint32, bool, string, string) error {
	return nil
}

func (m *midTaskMockLS) CancelCascadeInvocation(_ context.Context, cascadeID string, killBackgroundTasks bool) error {
	rec := recordedCancelCall{CascadeID: cascadeID, KillBackgroundTasks: killBackgroundTasks}
	m.mu.Lock()
	m.cancels = append(m.cancels, rec)
	st := m.cascades[cascadeID]
	onPause := m.onPause
	waitTimedOut := m.waitIdleReturnTimedOut
	if st != nil && !waitTimedOut {
		if killBackgroundTasks {
			st.status = "CORTEX_STEP_STATUS_CANCELED"
		} else {
			st.status = "CASCADE_RUN_STATUS_IDLE"
		}
		if st.waitCh != nil && !st.waitClosed {
			st.waitClosed = true
			close(st.waitCh)
		}
	}
	m.mu.Unlock()
	if onPause != nil {
		onPause(cascadeID, killBackgroundTasks)
	}
	select {
	case m.cancelCh <- rec:
	default:
	}
	return nil
}

func (m *midTaskMockLS) updateCascade(cid string, fn func(st *midTaskCascadeState)) {
	m.mu.Lock()
	if st := m.cascades[cid]; st != nil {
		fn(st)
	}
	m.mu.Unlock()
}

func (m *midTaskMockLS) finishCascade(cid, reply string) {
	m.mu.Lock()
	if st := m.cascades[cid]; st != nil {
		// Real LS finishes turns with CASCADE_RUN_STATUS_IDLE (lsclient/client.go).
		st.status = "CASCADE_RUN_STATUS_IDLE"
		st.lastReply = reply
		if st.waitCh != nil && !st.waitClosed {
			st.waitClosed = true
			close(st.waitCh)
		}
	}
	m.mu.Unlock()
}

func (m *midTaskMockLS) cancelCalls() []recordedCancelCall {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.cancels)
}

func (m *midTaskMockLS) sendCalls() []lsclient.SendMessageParams {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.sends)
}

func (m *midTaskMockLS) firstCascadeID() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	for cid := range m.cascades {
		return cid
	}
	return ""
}

type twoPeerMidTaskRig struct {
	parentNum, workerNum         string
	parentPub                    nex.Public
	parentMgr, workerMgr         *swarm.Manager
	parentEP, workerEP           *duplexBridgeEndpoint
	parentBridge, workerBridge   *Bridge
	parentHandler, workerHandler *InboundDaemonHandler
	workerLS                     *midTaskMockLS
	wireMu                       sync.Mutex
	wireFrames                   []struct{ from, to, text string }
}

func setupTwoPeerMidTaskRig(t *testing.T, progressInterval time.Duration) *twoPeerMidTaskRig {
	t.Helper()
	rig := &twoPeerMidTaskRig{
		parentNum: testPeerNum("parentmt", "a"),
		workerNum: testPeerNum("workermt", "b"),
		workerLS:  newMidTaskMockLS(),
	}
	parentDir, workerDir := t.TempDir(), t.TempDir()
	_, rig.parentMgr = newDaemonMgr(t, "parent-mt")
	var err error
	rig.workerMgr, err = swarm.NewManager(rig.workerLS, workerDir, workerDir, nil)
	must(t, err)
	t.Cleanup(rig.workerMgr.Close)

	parentID, parentPub := mustID(t)
	rig.parentPub = parentPub
	workerID, _ := mustID(t)

	rig.parentEP = startDuplexEndpoint(t, rig.parentNum, peerContacts("worker-host", rig.workerNum))
	rig.workerEP = startDuplexEndpoint(t, rig.workerNum, peerContacts("parent-host", rig.parentNum))
	wireDuplexMesh(func(from, to, text string) {
		rig.wireMu.Lock()
		rig.wireFrames = append(rig.wireFrames, struct{ from, to, text string }{from, to, text})
		rig.wireMu.Unlock()
	}, rig.parentEP, rig.workerEP)

	allowed := fmt.Sprintf("%s=%s", rig.parentNum, rig.parentPub.ID())
	rig.parentBridge = startTestBridge(t, rig.parentEP.client, nil, "", rig.parentMgr, FederationOptions{
		DataDir:        parentDir,
		SelfNumber:     rig.parentNum,
		DaemonIdentity: &parentID,
	})
	rig.workerBridge = startTestBridge(t, rig.workerEP.client, nil, "", rig.workerMgr, FederationOptions{
		DataDir:           workerDir,
		SelfNumber:        rig.workerNum,
		DaemonIdentity:    &workerID,
		AllowedParentsRaw: allowed,
	})

	rig.parentHandler, err = AttachInboundDaemonHandler(rig.parentBridge, rig.parentMgr, InboundDaemonOptions{
		DataDir:                parentDir,
		CompletionPollInterval: -1,
	})
	must(t, err)
	t.Cleanup(rig.parentHandler.Close)

	rig.workerHandler, err = AttachInboundDaemonHandler(rig.workerBridge, rig.workerMgr, InboundDaemonOptions{
		DataDir:                workerDir,
		LS:                     rig.workerLS,
		PermissionPolicy:       schema.PermissionPolicyYOLO,
		TaskTimeout:            15 * time.Second,
		WaitPollInterval:       5 * time.Millisecond,
		TaskProgressInterval:   progressInterval,
		CompletionPollInterval: -1,
	})
	must(t, err)
	t.Cleanup(rig.workerHandler.Close)
	return rig
}

func (r *twoPeerMidTaskRig) dispatchTask(t *testing.T, ctx context.Context, taskName string) string {
	t.Helper()
	coord := "conv-mt-coord"
	snap, err := r.parentMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "MidTask Taper Test",
		GoalPurpose:       "Exercise remote progress & mid-task tapering",
		CoordinatorConvID: coord,
		PermissionPolicy:  schema.PermissionPolicyYOLO,
		Budget:            &swarm.TreeBudget{MaxTokens: 200_000},
	})
	must(t, err)
	_, err = r.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coord,
		Name:         "rem-worker",
		Role:         swarm.RoleWorker,
		Transport:    swarm.TransportComlink,
		ComlinkPeer:  "worker-host",
		Model:        "pro-next",
		Brief:        "Execute task",
	})
	must(t, err)
	waitUntil(t, 5*time.Second, "v2 circuit online", func() bool {
		p, okP := r.parentBridge.Federation.CircuitInfo(r.workerNum)
		c, okC := r.workerBridge.Federation.CircuitInfo(r.parentNum)
		return okP && p.State == CircuitOnline && p.ProtoVersion == ComlinkProtoV2 && p.HelloVerified &&
			okC && c.State == CircuitOnline && c.ProtoVersion == ComlinkProtoV2 && c.HelloVerified
	})
	_, err = r.parentMgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID:            snap.SwarmID,
		CallerConvID:       coord,
		Name:               taskName,
		Purpose:            "Run remote work",
		AcceptanceCriteria: "Clean report",
		Outputs:            []string{"output"},
	})
	must(t, err)
	_, err = r.parentMgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coord,
		TaskName:     taskName,
		Assignee:     "rem-worker",
	})
	must(t, err)
	return snap.SwarmID
}

func TestTaskProgressPeriodicAndStepDeltaAndWorkReportUsageDetail(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	rig := setupTwoPeerMidTaskRig(t, 40*time.Millisecond)

	var (
		progMu     sync.Mutex
		progresses []RemoteTaskProgress
		detailCh   = make(chan lsclient.TokenUsage, 4)
	)
	rig.parentHandler.SetOnTaskProgress(func(_ context.Context, _ InboundMessageContext, p RemoteTaskProgress) {
		progMu.Lock()
		progresses = append(progresses, p)
		progMu.Unlock()
	})
	rig.parentHandler.SetOnRemoteTokenUsageDetail(func(_ context.Context, _ InboundMessageContext, _, _, _ string, _ uint64, u lsclient.TokenUsage) {
		select {
		case detailCh <- u:
		default:
		}
	})

	swarmID := rig.dispatchTask(t, ctx, "prog_task")
	turn := mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "initial WaitForConversationFullyIdle")
	check(t, turn == 1, "expected turn 1, got %d", turn)
	cid := rig.workerLS.firstCascadeID()
	check(t, cid != "", "expected active cascadeID")

	// Build 12 recent steps so compaction (cap <= 8) is exercised.
	twelveSteps := make([]lsclient.SessionStepSummary, 12)
	for i := range twelveSteps {
		twelveSteps[i] = lsclient.SessionStepSummary{
			Type:      "CORTEX_STEP_TYPE_RUN_COMMAND",
			Status:    "CORTEX_STEP_STATUS_DONE",
			Category:  "command",
			ToolName:  "run_command",
			Target:    strings.Repeat("x", 220),
			StepIndex: i,
		}
	}

	// Step delta 0 -> 4 with rich session state + split TokenUsage.
	rig.workerLS.updateCascade(cid, func(st *midTaskCascadeState) {
		st.stepCount = 4
		st.readSteps = 2
		st.editSteps = 1
		st.commandSteps = 1
		st.mcpSteps = 1
		st.errorSteps = 1
		st.waitingStepCount = 0
		st.checkpointCount = 1
		st.lastCheckpointStep = 2
		st.stepsSinceCheckpoint = 1
		st.activeMutatingTool = true
		st.lastReply = strings.Repeat("r", 320)
		st.lastError = "lint failed once"
		st.recentSteps = twelveSteps
		st.usage = lsclient.TokenUsage{
			InputTokens:     1200,
			OutputTokens:    350,
			CacheReadTokens: 600,
			ThinkingTokens:  250,
			ModelCalls:      3,
		}
	})

	waitUntil(t, 3*time.Second, "receive step-4 OpTaskProgress", func() bool {
		progMu.Lock()
		defer progMu.Unlock()
		for _, p := range progresses {
			if p.StepCount == 4 {
				return true
			}
		}
		return false
	})

	// Hold stepCount constant at 4 and verify periodic ~40ms re-emission fires with updated usage.
	rig.workerLS.updateCascade(cid, func(st *midTaskCascadeState) {
		st.activeMutatingTool = false
		st.usage.OutputTokens = 500
		st.usage.ModelCalls = 4
	})

	waitUntil(t, 3*time.Second, "receive periodic OpTaskProgress with updated usage", func() bool {
		progMu.Lock()
		defer progMu.Unlock()
		for _, p := range progresses {
			if p.StepCount == 4 && !p.ActiveMutatingTool && p.Usage != nil && p.Usage.OutputTokens == 500 {
				return true
			}
		}
		return false
	})

	// Advance step delta 4 -> 7.
	rig.workerLS.updateCascade(cid, func(st *midTaskCascadeState) {
		st.stepCount = 7
		st.usage = lsclient.TokenUsage{
			InputTokens:     2000,
			OutputTokens:    700,
			CacheReadTokens: 900,
			ThinkingTokens:  400,
			ModelCalls:      6,
		}
	})
	waitUntil(t, 3*time.Second, "receive step-7 OpTaskProgress", func() bool {
		progMu.Lock()
		defer progMu.Unlock()
		for _, p := range progresses {
			if p.StepCount == 7 {
				return true
			}
		}
		return false
	})

	// Inspect captured progress fields.
	progMu.Lock()
	var step4 *RemoteTaskProgress
	for i := range progresses {
		if progresses[i].StepCount == 4 && progresses[i].ActiveMutatingTool {
			cp := progresses[i]
			step4 = &cp
			break
		}
	}
	progMu.Unlock()
	check(t, step4 != nil, "missing step-4 progress snapshot")
	check(t, step4.SwarmID == swarmID && step4.MemberName == "rem-worker" && step4.TaskName == "prog_task" && step4.Generation == 1,
		"progress identity mismatch: %+v", step4)
	check(t, step4.Status == "CASCADE_RUN_STATUS_RUNNING" && step4.ReadSteps == 2 && step4.EditSteps == 1 &&
		step4.CommandSteps == 1 && step4.MCPSteps == 1 && step4.ErrorSteps == 1 && step4.ActiveMutatingTool &&
		step4.CheckpointCount == 1 && step4.LastCheckpointStep == 2 && step4.StepsSinceCheckpoint == 1,
		"progress counters/flags/checkpoints mismatch: %+v", step4)
	check(t, step4.CurrentModel == "MODEL_GEMINI_PRO", "unexpected CurrentModel: %q", step4.CurrentModel)
	check(t, len(step4.RecentSteps) == maxProgressRecentSteps && len(step4.RecentSteps[0].Target) <= maxProgressStepDetail,
		"RecentSteps not compacted: len=%d targetLen=%d", len(step4.RecentSteps), len(step4.RecentSteps[0].Target))
	check(t, len(step4.LastReplyExcerpt) <= maxProgressReplyExcerpt && step4.LastError == "lint failed once",
		"excerpt/error mismatch: replyLen=%d err=%q", len(step4.LastReplyExcerpt), step4.LastError)
	check(t, step4.Usage != nil && step4.Usage.InputTokens == 1200 && step4.Usage.CacheReadTokens == 600 &&
		step4.Usage.ThinkingTokens == 250 && step4.Usage.ModelCalls == 3,
		"split Usage mismatch: %+v", step4.Usage)

	// Spoofed OpTaskProgress for unauthorized member must be dropped fail-closed.
	prevCount := func() int {
		progMu.Lock()
		defer progMu.Unlock()
		return len(progresses)
	}()
	must(t, rig.workerBridge.Federation.SendTaskProgress(ctx, rig.parentNum, RemoteTaskProgress{
		SwarmID:    swarmID,
		MemberName: "spoofed-member",
		TaskName:   "prog_task",
		Generation: 1,
		StepCount:  99,
	}))
	time.Sleep(40 * time.Millisecond)
	progMu.Lock()
	for _, p := range progresses[prevCount:] {
		check(t, p.MemberName != "spoofed-member", "spoofed OpTaskProgress was accepted: %+v", p)
	}
	progMu.Unlock()

	// Complete the cascade and verify OpWorkReport carries BOTH UsageDetail and backward-compatible TokenUsage.
	rig.workerLS.finishCascade(cid, `{"summary":"All progress verified","outcome":"completed","content":"final-deliverable"}`)

	gotDetail := mustRecv(t, detailCh, 5*time.Second, "OnRemoteTokenUsageDetail on OpWorkReport")
	check(t, gotDetail.InputTokens == 2000 && gotDetail.OutputTokens == 700 && gotDetail.CacheReadTokens == 900 &&
		gotDetail.ThinkingTokens == 400 && gotDetail.ModelCalls == 6,
		"OpWorkReport UsageDetail mismatch: %+v", gotDetail)

	waitUntil(t, 5*time.Second, "parent TreeBudget receives backward-compatible TokenUsage total", func() bool {
		tree, err := rig.parentMgr.BuildSwarmTreeSummary(swarmID)
		return err == nil && tree != nil && tree.Budget != nil && tree.Budget.UsedTokens >= 4000
	})
}

func TestMidTaskTaperEndToEndPauseResumeAndLoop(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	rig := setupTwoPeerMidTaskRig(t, 2*time.Second)

	var (
		taperTriggered atomic.Bool
		ackCh          = make(chan MidTaskTaperAck, 1)
		ackErrCh       = make(chan error, 1)
		postSwitchProg = make(chan RemoteTaskProgress, 4)
	)

	rig.parentHandler.SetOnTaskProgress(func(hookCtx context.Context, _ InboundMessageContext, p RemoteTaskProgress) {
		// Trigger SendMidTaskTaper directly inside OnTaskProgress to verify zero event-loop deadlock.
		if p.StepCount >= 4 && taperTriggered.CompareAndSwap(false, true) {
			ack, err := rig.parentHandler.SendMidTaskTaper(hookCtx, rig.workerNum, MidTaskTaperRequest{
				SwarmID:          p.SwarmID,
				MemberName:       p.MemberName,
				TaskName:         p.TaskName,
				Generation:       p.Generation,
				Action:           "taper_model",
				FromModel:        p.CurrentModel,
				TargetModelEnum:  "MODEL_GEMINI_FLASH_NEXT",
				TargetModelLabel: "Gemini Flash Next",
				Reason:           "routine implementation phase",
			})
			ackErrCh <- err
			ackCh <- ack
		}
		if p.CurrentModel == "MODEL_GEMINI_FLASH_NEXT" {
			select {
			case postSwitchProg <- p:
			default:
			}
		}
	})

	swarmID := rig.dispatchTask(t, ctx, "taper_e2e_task")
	turn1 := mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "WaitForConversationFullyIdle turn 1")
	check(t, turn1 == 1, "expected turn 1, got %d", turn1)
	cid := rig.workerLS.firstCascadeID()

	// Advance to step 4 on a safe step (no mutating tool, no waiting steps) to trigger parent taper.
	rig.workerLS.updateCascade(cid, func(st *midTaskCascadeState) {
		st.stepCount = 4
		st.readSteps = 4
		st.usage = lsclient.TokenUsage{
			InputTokens:    1500,
			OutputTokens:   400,
			ThinkingTokens: 300,
			ModelCalls:     3,
		}
	})

	taperErr := mustRecv(t, ackErrCh, 5*time.Second, "SendMidTaskTaper error result")
	must(t, taperErr)
	ack := mustRecv(t, ackCh, 5*time.Second, "SendMidTaskTaper ack")
	check(t, ack.Switched && !ack.Skipped && ack.Error == "", "expected successful mid-task taper ack, got %+v", ack)
	check(t, ack.PreviousModelEnum == "MODEL_GEMINI_PRO" && ack.AppliedModelEnum == "MODEL_GEMINI_FLASH_NEXT",
		"ack model transition mismatch: %+v", ack)
	check(t, ack.Usage != nil && ack.Usage.InputTokens == 1500 && ack.Usage.ThinkingTokens == 300,
		"ack split usage mismatch: %+v", ack.Usage)

	// Verify CancelCascadeInvocation was strictly non-destructive (killBackgroundTasks == false).
	cancels := rig.workerLS.cancelCalls()
	check(t, len(cancels) == 1 && cancels[0].CascadeID == cid && !cancels[0].KillBackgroundTasks,
		"expected single non-destructive cancel (false), got %+v", cancels)

	// Verify continuation SendUserCascadeMessage carried TargetModelEnum.
	sends := rig.workerLS.sendCalls()
	check(t, len(sends) == 2 && sends[1].PlanModel == "MODEL_GEMINI_FLASH_NEXT" &&
		strings.Contains(sends[1].Prompt, "Dynamic Model Transition") &&
		strings.Contains(sends[1].Prompt, "Do NOT call nex_*"),
		"unexpected continuation send params: %+v", sends)

	// Verify driveInboundCascade looped cleanly into turn 2 instead of finishing early on pause.
	turn2 := mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "WaitForConversationFullyIdle turn 2 after pause")
	check(t, turn2 == 2, "expected turn 2 after mid-task switch, got %d", turn2)

	// Ensure zero premature OpWorkReport was emitted during pause.
	cur, ok := rig.parentMgr.GetSwarm(swarmID)
	check(t, ok && cur.Tasks["taper_e2e_task"] != nil && cur.Tasks["taper_e2e_task"].Status == swarm.TaskStatusActive,
		"task finished prematurely during non-destructive pause: %+v", cur.Tasks["taper_e2e_task"])

	// Advance post-taper step and verify OpTaskProgress reports the new CurrentModel.
	rig.workerLS.updateCascade(cid, func(st *midTaskCascadeState) {
		st.stepCount = 6
		st.editSteps = 2
		st.usage = lsclient.TokenUsage{
			InputTokens:    2100,
			OutputTokens:   650,
			ThinkingTokens: 320,
			ModelCalls:     5,
		}
	})
	postP := mustRecv(t, postSwitchProg, 5*time.Second, "post-taper OpTaskProgress")
	check(t, postP.CurrentModel == "MODEL_GEMINI_FLASH_NEXT" && postP.StepCount == 6,
		"post-taper progress mismatch: %+v", postP)

	// Complete turn 2 and verify parent receives final WorkReport.
	rig.workerLS.finishCascade(cid, `{"summary":"Finished cleanly on Flash Next","outcome":"completed","content":"tapered-result-v1"}`)

	waitUntil(t, 5*time.Second, "parent receives final WorkReport after resumed turn", func() bool {
		st, found := rig.parentMgr.GetSwarm(swarmID)
		return found && st.Tasks["taper_e2e_task"] != nil && st.Tasks["taper_e2e_task"].Status == swarm.TaskStatusReported
	})
}

func TestMidTaskTaperSafeStepWaitAndFailClosedGuards(t *testing.T) {
	t.Run("waits_for_active_mutating_tool_then_switches", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		rig := setupTwoPeerMidTaskRig(t, 2*time.Second)
		swarmID := rig.dispatchTask(t, ctx, "safe_wait_task")
		_ = mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 1")
		cid := rig.workerLS.firstCascadeID()

		rig.workerLS.updateCascade(cid, func(st *midTaskCascadeState) {
			st.stepCount = 3
			st.activeMutatingTool = true
		})

		// Clear ActiveMutatingTool after 40ms while HandleMidTaskTaper waits for safe step.
		go func() {
			time.Sleep(40 * time.Millisecond)
			rig.workerLS.updateCascade(cid, func(st *midTaskCascadeState) {
				st.activeMutatingTool = false
			})
		}()

		ack, err := rig.parentHandler.SendMidTaskTaper(ctx, rig.workerNum, MidTaskTaperRequest{
			SwarmID:           swarmID,
			MemberName:        "rem-worker",
			TaskName:          "safe_wait_task",
			Generation:        1,
			TargetModelEnum:   "MODEL_GEMINI_FLASH_NEXT",
			SafeStepTimeoutMs: 1000,
		})
		must(t, err)
		check(t, ack.Switched && ack.AppliedModelEnum == "MODEL_GEMINI_FLASH_NEXT", "expected switch after mutating tool cleared, got %+v", ack)
		rig.workerLS.finishCascade(cid, "done")
	})

	t.Run("unsafe_step_timeout_skips_without_cancel", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		rig := setupTwoPeerMidTaskRig(t, 2*time.Second)
		swarmID := rig.dispatchTask(t, ctx, "unsafe_timeout_task")
		_ = mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 1")
		cid := rig.workerLS.firstCascadeID()

		rig.workerLS.updateCascade(cid, func(st *midTaskCascadeState) {
			st.stepCount = 3
			st.activeMutatingTool = true
		})

		ack, err := rig.parentHandler.SendMidTaskTaper(ctx, rig.workerNum, MidTaskTaperRequest{
			SwarmID:           swarmID,
			MemberName:        "rem-worker",
			TaskName:          "unsafe_timeout_task",
			Generation:        1,
			TargetModelEnum:   "MODEL_GEMINI_FLASH_NEXT",
			SafeStepTimeoutMs: 80,
		})
		must(t, err)
		check(t, !ack.Switched && ack.Skipped && ack.Reason == "unsafe_step_timeout",
			"expected unsafe_step_timeout skip, got %+v", ack)
		check(t, len(rig.workerLS.cancelCalls()) == 0, "must not cancel during unsafe step, got %+v", rig.workerLS.cancelCalls())
		rig.workerLS.finishCascade(cid, "done")
	})

	t.Run("reporting_work_skips_immediately_without_cancel", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		rig := setupTwoPeerMidTaskRig(t, 2*time.Second)
		swarmID := rig.dispatchTask(t, ctx, "reporting_skip_task")
		_ = mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 1")
		cid := rig.workerLS.firstCascadeID()

		rig.workerLS.updateCascade(cid, func(st *midTaskCascadeState) {
			st.stepCount = 5
			st.reportingWork = true
		})

		ack, err := rig.parentHandler.SendMidTaskTaper(ctx, rig.workerNum, MidTaskTaperRequest{
			SwarmID:         swarmID,
			MemberName:      "rem-worker",
			TaskName:        "reporting_skip_task",
			Generation:      1,
			TargetModelEnum: "MODEL_GEMINI_FLASH_NEXT",
		})
		must(t, err)
		check(t, !ack.Switched && ack.Skipped && ack.Reason == "reporting_work",
			"expected reporting_work skip, got %+v", ack)
		check(t, len(rig.workerLS.cancelCalls()) == 0, "must not cancel while reporting work, got %+v", rig.workerLS.cancelCalls())
		rig.workerLS.finishCascade(cid, "done")
	})

	t.Run("waits_for_active_planner_response_then_switches", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		rig := setupTwoPeerMidTaskRig(t, 2*time.Second)
		swarmID := rig.dispatchTask(t, ctx, "planner_wait_task")
		_ = mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 1")
		cid := rig.workerLS.firstCascadeID()

		rig.workerLS.updateCascade(cid, func(st *midTaskCascadeState) {
			st.stepCount = 3
			st.activePlannerResponse = true
		})

		go func() {
			time.Sleep(40 * time.Millisecond)
			rig.workerLS.updateCascade(cid, func(st *midTaskCascadeState) {
				st.activePlannerResponse = false
			})
		}()

		ack, err := rig.parentHandler.SendMidTaskTaper(ctx, rig.workerNum, MidTaskTaperRequest{
			SwarmID:           swarmID,
			MemberName:        "rem-worker",
			TaskName:          "planner_wait_task",
			Generation:        1,
			TargetModelEnum:   "MODEL_GEMINI_FLASH_NEXT",
			SafeStepTimeoutMs: 1000,
		})
		must(t, err)
		check(t, ack.Switched && ack.AppliedModelEnum == "MODEL_GEMINI_FLASH_NEXT", "expected switch after ActivePlannerResponse cleared, got %+v", ack)
		rig.workerLS.finishCascade(cid, "done")
	})

	t.Run("active_planner_response_timeout_skips_without_cancel", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		rig := setupTwoPeerMidTaskRig(t, 2*time.Second)
		swarmID := rig.dispatchTask(t, ctx, "planner_timeout_task")
		_ = mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 1")
		cid := rig.workerLS.firstCascadeID()

		rig.workerLS.updateCascade(cid, func(st *midTaskCascadeState) {
			st.stepCount = 3
			st.activePlannerResponse = true
		})

		ack, err := rig.parentHandler.SendMidTaskTaper(ctx, rig.workerNum, MidTaskTaperRequest{
			SwarmID:           swarmID,
			MemberName:        "rem-worker",
			TaskName:          "planner_timeout_task",
			Generation:        1,
			TargetModelEnum:   "MODEL_GEMINI_FLASH_NEXT",
			SafeStepTimeoutMs: 80,
		})
		must(t, err)
		check(t, !ack.Switched && ack.Skipped && ack.Reason == "unsafe_step_timeout",
			"expected unsafe_step_timeout skip while ActivePlannerResponse=true, got %+v", ack)
		check(t, len(rig.workerLS.cancelCalls()) == 0, "must not cancel during ActivePlannerResponse, got %+v", rig.workerLS.cancelCalls())
		rig.workerLS.finishCascade(cid, "done")
	})

	t.Run("unauthorized_parent_and_generation_mismatch_fail_closed", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		rig := setupTwoPeerMidTaskRig(t, 2*time.Second)
		swarmID := rig.dispatchTask(t, ctx, "auth_guard_task")
		_ = mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 1")
		cid := rig.workerLS.firstCascadeID()

		// Direct call from non-allowlisted peer fails closed with ErrPeerNotAllowed.
		roguePeer := testPeerNum("rogue000", "z")
		err := rig.workerHandler.HandleMidTaskTaper(ctx, InboundMessageContext{
			PeerNumber:   roguePeer,
			ProtoVersion: ComlinkProtoV2,
		}, remoteOpMessage{
			NectereOp: OpMidTaskTaper,
			MidTaskTaper: &MidTaskTaperRequest{
				RequestID:       "rogue-req",
				SwarmID:         swarmID,
				MemberName:      "rem-worker",
				TaskName:        "auth_guard_task",
				Generation:      1,
				TargetModelEnum: "MODEL_GEMINI_FLASH_NEXT",
			},
		})
		check(t, errors.Is(err, ErrPeerNotAllowed), "expected ErrPeerNotAllowed for rogue peer, got %v", err)
		check(t, len(rig.workerLS.cancelCalls()) == 0, "rogue peer must never cancel cascade")

		// Wrong generation (gen 2 vs active gen 1) fails closed with task_not_active.
		ack, err := rig.parentHandler.SendMidTaskTaper(ctx, rig.workerNum, MidTaskTaperRequest{
			SwarmID:         swarmID,
			MemberName:      "rem-worker",
			TaskName:        "auth_guard_task",
			Generation:      2,
			TargetModelEnum: "MODEL_GEMINI_FLASH_NEXT",
		})
		must(t, err)
		check(t, !ack.Switched && ack.Skipped && ack.Reason == "task_not_active",
			"expected task_not_active on wrong generation, got %+v", ack)
		check(t, len(rig.workerLS.cancelCalls()) == 0, "wrong generation must never cancel cascade")

		rig.workerLS.finishCascade(cid, "done")
	})

	t.Run("wait_idle_timeout_fails_closed_without_resume_send", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		rig := setupTwoPeerMidTaskRig(t, 2*time.Second)
		swarmID := rig.dispatchTask(t, ctx, "idle_timeout_task")
		_ = mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 1")
		cid := rig.workerLS.firstCascadeID()

		rig.workerLS.mu.Lock()
		rig.workerLS.waitIdleReturnTimedOut = true
		rig.workerLS.mu.Unlock()

		ack, err := rig.parentHandler.SendMidTaskTaper(ctx, rig.workerNum, MidTaskTaperRequest{
			SwarmID:           swarmID,
			MemberName:        "rem-worker",
			TaskName:          "idle_timeout_task",
			Generation:        1,
			TargetModelEnum:   "MODEL_GEMINI_FLASH_NEXT",
			WaitIdleTimeoutMs: 60,
		})
		must(t, err)
		check(t, !ack.Switched && ack.Skipped && ack.Reason == "wait_idle_timeout",
			"expected wait_idle_timeout skip, got %+v", ack)
		check(t, len(rig.workerLS.sendCalls()) == 1, "must not send continuation message when IDLE wait timed out, got %d sends", len(rig.workerLS.sendCalls()))

		rig.workerLS.mu.Lock()
		rig.workerLS.waitIdleReturnTimedOut = false
		rig.workerLS.mu.Unlock()
		rig.workerLS.finishCascade(cid, "done")
	})

	t.Run("canceled_task_fails_closed_without_resume", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		rig := setupTwoPeerMidTaskRig(t, 2*time.Second)
		swarmID := rig.dispatchTask(t, ctx, "canceled_taper_task")
		_ = mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 1")

		// Cancel the active remote task first.
		must(t, rig.parentBridge.Federation.CancelRemoteTask(ctx, swarm.RemoteTaskCancelRequest{
			SwarmID:    swarmID,
			MemberName: "rem-worker",
			TaskName:   "canceled_taper_task",
			Generation: 1,
			Peer:       rig.workerNum,
			Reason:     "test cancel",
		}))
		_ = mustRecv(t, rig.workerLS.cancelCh, 5*time.Second, "task cancel observed on worker LS")

		ack, err := rig.parentHandler.SendMidTaskTaper(ctx, rig.workerNum, MidTaskTaperRequest{
			SwarmID:         swarmID,
			MemberName:      "rem-worker",
			TaskName:        "canceled_taper_task",
			Generation:      1,
			TargetModelEnum: "MODEL_GEMINI_FLASH_NEXT",
		})
		must(t, err)
		check(t, !ack.Switched && ack.Skipped && ack.Reason == "task_not_active",
			"expected task_not_active after cancel, got %+v", ack)
		check(t, len(rig.workerLS.sendCalls()) == 1, "canceled task must never receive continuation prompt, got %d sends", len(rig.workerLS.sendCalls()))
	})

	t.Run("post_drive_taper_race_on_real_ls_idle_status_fails_closed", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		// 1. Direct check: real LS finished status CASCADE_RUN_STATUS_IDLE is terminal.
		check(t, isTerminalCascadeStatus("CASCADE_RUN_STATUS_IDLE"), "CASCADE_RUN_STATUS_IDLE must be treated as terminal")
		check(t, !isTerminalCascadeStatus("CASCADE_RUN_STATUS_RUNNING"), "CASCADE_RUN_STATUS_RUNNING must not be terminal")

		// 2. While driveInboundCascade is still open, if the cascade already reached CASCADE_RUN_STATUS_IDLE,
		//    HandleMidTaskTaper must skip with cascade_already_finished without canceling or sending resume.
		rigIdle := setupTwoPeerMidTaskRig(t, 2*time.Second)
		swarmIdle := rigIdle.dispatchTask(t, ctx, "already_idle_task")
		_ = mustRecv(t, rigIdle.workerLS.waitEnterCh, 5*time.Second, "turn 1 idle check")
		cidIdle := rigIdle.workerLS.firstCascadeID()
		// Transition status to CASCADE_RUN_STATUS_IDLE without closing waitCh yet (simulating the race
		// right as LS finishes before driveInboundCascade returns).
		rigIdle.workerLS.updateCascade(cidIdle, func(st *midTaskCascadeState) {
			st.status = "CASCADE_RUN_STATUS_IDLE"
			st.stepCount = 6
			st.lastReply = "finished turn"
		})
		ackIdle, err := rigIdle.parentHandler.SendMidTaskTaper(ctx, rigIdle.workerNum, MidTaskTaperRequest{
			SwarmID:         swarmIdle,
			MemberName:      "rem-worker",
			TaskName:        "already_idle_task",
			Generation:      1,
			TargetModelEnum: "MODEL_GEMINI_FLASH_NEXT",
		})
		must(t, err)
		check(t, !ackIdle.Switched && ackIdle.Skipped && ackIdle.Reason == "cascade_already_finished",
			"expected cascade_already_finished on CASCADE_RUN_STATUS_IDLE, got %+v", ackIdle)
		check(t, len(rigIdle.workerLS.cancelCalls()) == 0, "must not cancel already-IDLE cascade, got %+v", rigIdle.workerLS.cancelCalls())
		check(t, len(rigIdle.workerLS.sendCalls()) == 1, "must not send continuation message to already-IDLE cascade, got %d sends", len(rigIdle.workerLS.sendCalls()))
		rigIdle.workerLS.finishCascade(cidIdle, `{"summary":"done","outcome":"completed","content":"ok"}`)
		waitUntil(t, 5*time.Second, "already_idle_task reported", func() bool {
			st, found := rigIdle.parentMgr.GetSwarm(swarmIdle)
			return found && st.Tasks["already_idle_task"] != nil && st.Tasks["already_idle_task"].Status == swarm.TaskStatusReported
		})

		// 3. Post-driveInboundCascade window: handle is still in activeRuns while executeInboundTask
		//    runs post-turn usage/code_sync/worktree-cleanup/SendWorkReport, and LS reports CASCADE_RUN_STATUS_IDLE.
		rig := setupTwoPeerMidTaskRig(t, 2*time.Second)
		inPostDriveCh := make(chan struct{})
		releasePostDriveCh := make(chan struct{})
		var enteredOnce sync.Once
		rig.workerLS.mu.Lock()
		rig.workerLS.onPostFinishTokenUsage = func(_ string) {
			enteredOnce.Do(func() {
				close(inPostDriveCh)
				<-releasePostDriveCh
			})
		}
		rig.workerLS.mu.Unlock()

		swarmID := rig.dispatchTask(t, ctx, "post_drive_race_task")
		_ = mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 1 post-drive race")
		cid := rig.workerLS.firstCascadeID()
		rig.workerLS.finishCascade(cid, `{"summary":"Post-drive race ok","outcome":"completed","content":"final-body"}`)

		select {
		case <-inPostDriveCh:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for executeInboundTask post-driveInboundCascade window")
		}

		// Confirm handle is STILL registered in activeRuns during this post-drive window.
		rig.workerHandler.mu.Lock()
		activeCount := len(rig.workerHandler.activeRuns)
		rig.workerHandler.mu.Unlock()
		check(t, activeCount == 1, "expected handle still in activeRuns during post-drive window, got %d", activeCount)

		lateAck, err := rig.parentHandler.SendMidTaskTaper(ctx, rig.workerNum, MidTaskTaperRequest{
			SwarmID:         swarmID,
			MemberName:      "rem-worker",
			TaskName:        "post_drive_race_task",
			Generation:      1,
			TargetModelEnum: "MODEL_GEMINI_FLASH_NEXT",
		})
		close(releasePostDriveCh)
		must(t, err)
		check(t, !lateAck.Switched && lateAck.Skipped && lateAck.Reason == "task_not_active",
			"late post-drive OpMidTaskTaper must fail closed with task_not_active, got %+v", lateAck)
		check(t, len(rig.workerLS.cancelCalls()) == 0, "late post-drive taper must not cancel cascade, got %+v", rig.workerLS.cancelCalls())
		check(t, len(rig.workerLS.sendCalls()) == 1, "late post-drive taper must not send continuation message, got %d sends", len(rig.workerLS.sendCalls()))

		waitUntil(t, 5*time.Second, "post_drive_race_task completes cleanly", func() bool {
			st, found := rig.parentMgr.GetSwarm(swarmID)
			return found && st.Tasks["post_drive_race_task"] != nil &&
				st.Tasks["post_drive_race_task"].Status == swarm.TaskStatusReported &&
				st.Tasks["post_drive_race_task"].ReportOutcome == nex.WorkCompleted
		})
	})

	t.Run("resume_send_failed_both_primary_and_fallback_reports_failed_safely", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		rig := setupTwoPeerMidTaskRig(t, 2*time.Second)
		swarmID := rig.dispatchTask(t, ctx, "resume_fail_both_task")
		_ = mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 1")
		cid := rig.workerLS.firstCascadeID()

		// Populate a realistic non-empty pre-pause LastReply that MUST NEVER be falsely reported as WorkCompleted.
		rig.workerLS.updateCascade(cid, func(st *midTaskCascadeState) {
			st.stepCount = 4
			st.lastReply = "intermediate progress before pause — NOT a final deliverable"
		})
		rig.workerLS.mu.Lock()
		rig.workerLS.sendSecondErr = errors.New("LS resume unavailable")
		rig.workerLS.mu.Unlock()

		ack, err := rig.parentHandler.SendMidTaskTaper(ctx, rig.workerNum, MidTaskTaperRequest{
			SwarmID:         swarmID,
			MemberName:      "rem-worker",
			TaskName:        "resume_fail_both_task",
			Generation:      1,
			TargetModelEnum: "MODEL_GEMINI_FLASH_NEXT",
		})
		must(t, err)
		check(t, !ack.Switched && !ack.Skipped && ack.Reason == "resume_send_failed",
			"expected resume_send_failed ack, got %+v", ack)
		check(t, len(rig.workerLS.cancelCalls()) == 1 && !rig.workerLS.cancelCalls()[0].KillBackgroundTasks,
			"expected single non-destructive cancel before resume failure, got %+v", rig.workerLS.cancelCalls())

		// Verify executeInboundTask fails safely instead of falsely completing with pre-pause LastReply!
		waitUntil(t, 5*time.Second, "parent receives failed_safely WorkReport on unrecovered resume failure", func() bool {
			st, found := rig.parentMgr.GetSwarm(swarmID)
			return found && st.Tasks["resume_fail_both_task"] != nil && st.Tasks["resume_fail_both_task"].Status == swarm.TaskStatusReported
		})
		st, found := rig.parentMgr.GetSwarm(swarmID)
		check(t, found && st.Tasks["resume_fail_both_task"] != nil, "missing task record")
		taskRec := st.Tasks["resume_fail_both_task"]
		check(t, taskRec.ReportOutcome == nex.WorkFailedSafely,
			"expected WorkFailedSafely when both primary and fallback resume fail, got outcome=%q summary=%q",
			taskRec.ReportOutcome, taskRec.ReportSummary)
		check(t, strings.Contains(taskRec.ReportSummary, "mid-task taper resume failed"),
			"expected taper resume failure summary, got %q", taskRec.ReportSummary)
	})

	t.Run("resume_send_failed_with_fallback_succeeding_continues_and_completes", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		rig := setupTwoPeerMidTaskRig(t, 2*time.Second)
		swarmID := rig.dispatchTask(t, ctx, "resume_fallback_ok_task")
		_ = mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 1")
		cid := rig.workerLS.firstCascadeID()

		rig.workerLS.updateCascade(cid, func(st *midTaskCascadeState) {
			st.stepCount = 4
			st.lastReply = "intermediate pre-pause reply"
		})
		rig.workerLS.mu.Lock()
		rig.workerLS.sendResumeErrFn = func(_ string, params lsclient.SendMessageParams) error {
			if params.PlanModel == "MODEL_GEMINI_FLASH_NEXT" {
				return errors.New("target model quota exhausted")
			}
			return nil
		}
		rig.workerLS.mu.Unlock()

		ack, err := rig.parentHandler.SendMidTaskTaper(ctx, rig.workerNum, MidTaskTaperRequest{
			SwarmID:         swarmID,
			MemberName:      "rem-worker",
			TaskName:        "resume_fallback_ok_task",
			Generation:      1,
			TargetModelEnum: "MODEL_GEMINI_FLASH_NEXT",
		})
		must(t, err)
		check(t, !ack.Switched && !ack.Skipped && ack.Reason == "resume_send_failed",
			"expected resume_send_failed ack on primary failure, got %+v", ack)

		// Fallback resumed on MODEL_GEMINI_PRO -> driveInboundCascade loops into turn 2 cleanly.
		turn2 := mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 2 after fallback resume")
		check(t, turn2 == 2, "expected turn 2 after fallback resume, got %d", turn2)
		sends := rig.workerLS.sendCalls()
		check(t, len(sends) == 2 && sends[1].PlanModel == "MODEL_GEMINI_PRO",
			"expected fallback SendUserCascadeMessage on MODEL_GEMINI_PRO, got %+v", sends)

		// Finish turn 2 and verify clean WorkCompleted report.
		rig.workerLS.finishCascade(cid, `{"summary":"Completed after fallback","outcome":"completed","content":"fallback-final-deliverable"}`)
		waitUntil(t, 5*time.Second, "parent receives WorkCompleted after fallback turn 2", func() bool {
			st, found := rig.parentMgr.GetSwarm(swarmID)
			return found && st.Tasks["resume_fallback_ok_task"] != nil &&
				st.Tasks["resume_fallback_ok_task"].Status == swarm.TaskStatusReported
		})
		st, _ := rig.parentMgr.GetSwarm(swarmID)
		check(t, st.Tasks["resume_fallback_ok_task"].ReportOutcome == nex.WorkCompleted,
			"expected WorkCompleted after fallback turn 2, got %q", st.Tasks["resume_fallback_ok_task"].ReportOutcome)
		check(t, strings.Contains(st.Tasks["resume_fallback_ok_task"].ReportSummary, "Completed after fallback"),
			"expected turn 2 summary, got %q", st.Tasks["resume_fallback_ok_task"].ReportSummary)
	})
}

func TestMidTaskTaperSendFailOpenTimeoutAndUnsupportedPeer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 1. Input validation error returns non-nil error.
	var nilHandler *InboundDaemonHandler
	badAck, badErr := nilHandler.SendMidTaskTaper(ctx, "", MidTaskTaperRequest{SwarmID: "sw-1"})
	check(t, badErr != nil && badAck.Reason == "invalid_request" && !badAck.Switched,
		"expected validation error for missing fields, got ack=%+v err=%v", badAck, badErr)

	// 2. Nil handler / transport unavailable fails open cleanly (err == nil).
	validReq := MidTaskTaperRequest{
		SwarmID:         "sw-fo",
		MemberName:      "w1",
		TaskName:        "t1",
		Generation:      1,
		TargetModelEnum: "MODEL_GEMINI_FLASH_NEXT",
	}
	nilAck, err := nilHandler.SendMidTaskTaper(ctx, testPeerNum("peer0001", "a"), validReq)
	must(t, err)
	check(t, !nilAck.Switched && nilAck.Skipped && nilAck.Reason == "transport_unavailable",
		"nil handler should fail open, got %+v", nilAck)

	// Set up an isolated FederationBridge backed by a fake handset server.
	selfNum := testPeerNum("selfmt00", "a")
	v1Peer := testPeerNum("v1peer00", "b")
	oldV2Peer := testPeerNum("oldv2p00", "c")
	dropPeer := testPeerNum("dropp000", "d")
	otherPeer := testPeerNum("other000", "e")

	client, srv := startRegisteredHandset(t, selfNum, peerContacts("v1", v1Peer, "oldv2", oldV2Peer, "drop", dropPeer, "other", otherPeer), ClientOptions{}, DefaultMaxCalls)
	selfID, _ := mustID(t)
	fed := NewFederationBridgeWithOptions(client, nil, FederationOptions{
		DataDir:        t.TempDir(),
		SelfNumber:     selfNum,
		DaemonIdentity: &selfID,
	})
	t.Cleanup(fed.Close)

	// 3. Offline peer fails open.
	offAck, err := fed.SendMidTaskTaper(ctx, testPeerNum("offline0", "f"), validReq)
	must(t, err)
	check(t, !offAck.Switched && offAck.Skipped && offAck.Reason == "peer_offline",
		"offline peer should fail open, got %+v", offAck)

	// 4. Legacy v1 peer fails open with unsupported_peer and zero outbound wire frames.
	fed.mu.Lock()
	fed.circuits[v1Peer] = &hostCircuit{
		peerNumber:   v1Peer,
		callID:       "call-v1",
		state:        CircuitOnline,
		answered:     true,
		protoVersion: ComlinkProtoV1,
		streams:      make(map[streamKey]*virtualStream),
	}
	fed.callToPeer["call-v1"] = v1Peer
	fed.mu.Unlock()

	v1Ack, err := fed.SendMidTaskTaper(ctx, v1Peer, validReq)
	must(t, err)
	check(t, !v1Ack.Switched && v1Ack.Skipped && v1Ack.Reason == "unsupported_peer",
		"v1 peer should fail open unsupported_peer, got %+v", v1Ack)

	// 5. Unupgraded v2 peer lacking ComlinkCapMidTaskTaper fails open immediately with unsupported_peer.
	fed.mu.Lock()
	fed.circuits[oldV2Peer] = &hostCircuit{
		peerNumber:       oldV2Peer,
		callID:           "call-oldv2",
		state:            CircuitOnline,
		answered:         true,
		helloVerified:    true,
		protoVersion:     ComlinkProtoV2,
		peerCapabilities: []string{"nexum/" + NexumProtocolVersion, ComlinkAgreementV3},
		streams:          make(map[streamKey]*virtualStream),
	}
	fed.callToPeer["call-oldv2"] = oldV2Peer
	fed.mu.Unlock()

	oldAck, err := fed.SendMidTaskTaper(ctx, oldV2Peer, validReq)
	must(t, err)
	check(t, !oldAck.Switched && oldAck.Skipped && oldAck.Reason == "unsupported_peer",
		"unupgraded v2 peer should fail open unsupported_peer, got %+v", oldAck)

	// 6. Upgraded peer that never replies times out cleanly (fail-open) and cleans up midTaskPending,
	//    while cross-peer spoofed acks are ignored fail-closed.
	fed.mu.Lock()
	fed.circuits[dropPeer] = &hostCircuit{
		peerNumber:       dropPeer,
		callID:           "call-drop",
		state:            CircuitOnline,
		answered:         true,
		helloVerified:    true,
		protoVersion:     ComlinkProtoV2,
		peerCapabilities: DefaultFederationCapabilities(),
		streams:          make(map[streamKey]*virtualStream),
	}
	fed.callToPeer["call-drop"] = dropPeer
	fed.circuits[otherPeer] = &hostCircuit{
		peerNumber:       otherPeer,
		callID:           "call-other",
		state:            CircuitOnline,
		answered:         true,
		helloVerified:    true,
		protoVersion:     ComlinkProtoV2,
		peerCapabilities: DefaultFederationCapabilities(),
		streams:          make(map[streamKey]*virtualStream),
	}
	fed.callToPeer["call-other"] = otherPeer
	fed.mu.Unlock()

	spoofReq := validReq
	spoofReq.RequestID = "taper-spoof-check"

	// Inject a spoofed ack from otherPeer as soon as dropPeer's outbound SayFrame arrives.
	go func() {
		select {
		case <-srv.sayCh:
			fed.handleMidTaskTaperAck(otherPeer, remoteOpMessage{
				NectereOp: OpMidTaskTaperAck,
				MsgID:     newMsgID(),
				MidTaskTaperAck: &MidTaskTaperAck{
					RequestID:        spoofReq.RequestID,
					Switched:         true,
					AppliedModelEnum: "MODEL_GEMINI_FLASH_NEXT",
				},
			})
		case <-ctx.Done():
		}
	}()

	shortCtx, shortCancel := context.WithTimeout(ctx, 120*time.Millisecond)
	defer shortCancel()
	toAck, err := fed.SendMidTaskTaper(shortCtx, dropPeer, spoofReq)
	must(t, err)
	check(t, !toAck.Switched && toAck.Skipped && toAck.Reason == "timeout",
		"expected fail-open timeout despite cross-peer spoofed ack, got %+v", toAck)

	fed.midTaskMu.Lock()
	pendingLeft := len(fed.midTaskPending)
	fed.midTaskMu.Unlock()
	check(t, pendingLeft == 0, "midTaskPending leaked %d entries after timeout", pendingLeft)
}

func TestMidTaskTaperParentSwarmGlueEndToEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Nil federation returns nil callback cleanly.
	check(t, NewRemoteMidTaskTaperFunc(nil) == nil, "NewRemoteMidTaskTaperFunc(nil) must return nil")

	rig := setupTwoPeerMidTaskRig(t, 25*time.Millisecond)
	taperFn := NewRemoteMidTaskTaperFunc(rig.parentBridge.Federation)
	check(t, taperFn != nil, "expected non-nil RemoteMidTaskTaperFunc")

	swarmID := rig.dispatchTask(t, ctx, "glue_e2e_task")
	turn := mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 1 WaitForConversationFullyIdle")
	check(t, turn == 1, "expected turn 1, got %d", turn)
	cid := rig.workerLS.firstCascadeID()
	check(t, cid != "", "expected remote cascade ID")

	// Advance remote cascade to safe step 6 with split TokenUsage; HandleTaskProgress
	// must forward directly into parentMgr.RecordRemoteTaskProgress (normalizing the
	// remote cascade UUID onto the parent's comlink:* conversation ID).
	rig.workerLS.updateCascade(cid, func(st *midTaskCascadeState) {
		st.stepCount = 6
		st.readSteps = 4
		st.editSteps = 2
		st.activeMutatingTool = false
		st.usage = lsclient.TokenUsage{
			InputTokens:     4000,
			OutputTokens:    1200,
			CacheReadTokens: 800,
			ThinkingTokens:  300,
			ModelCalls:      3,
		}
	})

	waitUntil(t, 5*time.Second, "parent tree tokens updated from OpTaskProgress glue", func() bool {
		tree, err := rig.parentMgr.BuildSwarmTreeSummary(swarmID)
		return err == nil && tree != nil && tree.Budget != nil && tree.Budget.UsedTokens >= 6000
	})

	// Exercise the decoupled swarm.RemoteMidTaskTaperFunc glue against the live worker peer.
	res, err := taperFn(ctx, swarm.RemoteMidTaskTaperRequest{
		SwarmID:          swarmID,
		Peer:             "worker-host",
		MemberName:       "rem-worker",
		TaskName:         "glue_e2e_task",
		Action:           "taper_model",
		FromModelEnum:    "MODEL_GEMINI_PRO",
		TargetModelEnum:  "MODEL_GEMINI_FLASH_NEXT",
		TargetModelLabel: "Gemini Flash Next",
		ClientMessageID:  "glue-e2e-taper-1",
		Generation:       1,
		SafeStepGate:     true,
	})
	must(t, err)
	check(t, res.Applied, "expected Applied=true from RemoteMidTaskTaperFunc, got %+v", res)
	check(t, res.ActualModelEnum == "MODEL_GEMINI_FLASH_NEXT", "expected MODEL_GEMINI_FLASH_NEXT, got %q", res.ActualModelEnum)
	check(t, res.StepCount >= 6, "expected StepCount >= 6, got %d", res.StepCount)
	check(t, res.Usage != nil && res.Usage.InputTokens >= 4000 && res.Usage.OutputTokens >= 1200,
		"expected split Usage on taper result, got %+v", res.Usage)

	turn2 := mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 2 WaitForConversationFullyIdle")
	check(t, turn2 == 2, "expected turn 2 after glue taper, got %d", turn2)

	// Fail-open check: invalid/offline peer returns Applied=false, err==nil.
	foRes, foErr := taperFn(ctx, swarm.RemoteMidTaskTaperRequest{
		SwarmID:         swarmID,
		Peer:            testPeerNum("offline9", "z"),
		MemberName:      "rem-worker",
		TaskName:        "glue_e2e_task",
		Action:          "taper_model",
		TargetModelEnum: "MODEL_GEMINI_FLASH_NEXT",
		Generation:      1,
	})
	must(t, foErr)
	check(t, !foRes.Applied && foRes.Reason == "peer_offline",
		"expected fail-open peer_offline, got %+v", foRes)

	// Complete turn 2 with higher split usage so OpWorkReport -> HandleRemoteTokenUsageDetail
	// merges monotonically into parentMgr without regressions.
	rig.workerLS.updateCascade(cid, func(st *midTaskCascadeState) {
		st.stepCount = 9
		st.usage = lsclient.TokenUsage{
			InputTokens:     9000,
			OutputTokens:    2500,
			CacheReadTokens: 1500,
			ThinkingTokens:  500,
			ModelCalls:      6,
		}
	})
	rig.workerLS.finishCascade(cid, `{"summary":"Glue verified","outcome":"completed","content":"ok"}`)

	waitUntil(t, 5*time.Second, "parent task completes with final split tokens", func() bool {
		st, found := rig.parentMgr.GetSwarm(swarmID)
		if !found {
			return false
		}
		tr := st.Tasks["glue_e2e_task"]
		if tr == nil || tr.ReportOutcome != nex.WorkCompleted {
			return false
		}
		tree, err := rig.parentMgr.BuildSwarmTreeSummary(swarmID)
		return err == nil && tree != nil && tree.Budget != nil && tree.Budget.UsedTokens >= 13000
	})
}

func TestMidTaskTaperCheckpointAndCompactForwardingAndFallback(t *testing.T) {
	t.Run("unsupported_host_keeps_model_switch_only", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		rig := setupTwoPeerMidTaskRig(t, 2*time.Second)
		rig.workerLS.compactDisabled.Store(true)
		swarmID := rig.dispatchTask(t, ctx, "plain_switch")
		_ = mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 1")
		taperFn := NewRemoteMidTaskTaperFunc(rig.parentBridge.Federation)
		req := swarm.RemoteMidTaskTaperRequest{
			SwarmID: swarmID, MemberName: "rem-worker", Peer: "worker-host", TaskName: "plain_switch",
			Generation: 1, Action: "compact_now", TargetModelEnum: "MODEL_GEMINI_PRO",
			Compact: true, CheckpointModel: "MODEL_GEMINI_FLASH_LITE",
		}
		res, err := taperFn(ctx, req)
		must(t, err)
		check(t, !res.Applied && res.CompactSkipped && res.Reason == "compact_unsupported",
			"expected explicit compact skip, got %+v", res)
		check(t, len(rig.workerLS.cancelCalls()) == 0 && len(rig.workerLS.sendCalls()) == 1,
			"unsupported standalone compaction must not interrupt the worker")

		req.Action = "taper_model"
		req.TargetModelEnum = "MODEL_GEMINI_FLASH_NEXT"
		res, err = taperFn(ctx, req)
		must(t, err)
		check(t, res.Applied && res.CompactSkipped, "expected plain model switch, got %+v", res)
		sends := rig.workerLS.sendCalls()
		check(t, len(sends) == 2 && sends[1].PlanModel == req.TargetModelEnum && !sends[1].Compact &&
			sends[1].CheckpointModel == "", "expected model switch without compaction, got %+v", sends)
		_ = mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 2")
		rig.workerLS.finishCascade(rig.workerLS.firstCascadeID(), `{"summary":"Switched","outcome":"completed","content":"ok"}`)
		waitUntil(t, 5*time.Second, "plain_switch reported", func() bool {
			st, found := rig.parentMgr.GetSwarm(swarmID)
			return found && st.Tasks["plain_switch"] != nil && st.Tasks["plain_switch"].ReportOutcome == nex.WorkCompleted
		})
	})

	t.Run("checkpoint_telemetry_forwarding_and_compact_primary_resume", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		rig := setupTwoPeerMidTaskRig(t, 25*time.Millisecond)
		taperFn := NewRemoteMidTaskTaperFunc(rig.parentBridge.Federation)
		check(t, taperFn != nil, "expected non-nil RemoteMidTaskTaperFunc")

		var (
			progMu   sync.Mutex
			lastProg *RemoteTaskProgress
		)
		rig.parentHandler.SetOnTaskProgress(func(_ context.Context, _ InboundMessageContext, p RemoteTaskProgress) {
			progMu.Lock()
			cp := cloneRemoteTaskProgress(p)
			lastProg = &cp
			progMu.Unlock()
		})

		swarmID := rig.dispatchTask(t, ctx, "ckpt_compact_task")
		_ = mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 1")
		cid := rig.workerLS.firstCascadeID()

		rig.workerLS.updateCascade(cid, func(st *midTaskCascadeState) {
			st.stepCount = 10
			st.checkpointCount = 2
			st.lastCheckpointStep = 5
			st.stepsSinceCheckpoint = 4
			st.usage = lsclient.TokenUsage{InputTokens: 3000, OutputTokens: 800, ModelCalls: 3}
		})

		var captured RemoteTaskProgress
		waitUntil(t, 5*time.Second, "receive checkpoint telemetry in OpTaskProgress", func() bool {
			progMu.Lock()
			defer progMu.Unlock()
			if lastProg == nil || lastProg.CheckpointCount != 2 || lastProg.LastCheckpointStep != 5 || lastProg.StepsSinceCheckpoint != 4 {
				return false
			}
			captured = *lastProg
			return true
		})

		snap := remoteTaskProgressToSwarmSnapshot(rig.workerNum, captured)
		check(t, snap.CheckpointCount == 2 && snap.LastCheckpointStep == 5 && snap.StepsSinceCheckpoint == 4,
			"remoteTaskProgressToSwarmSnapshot checkpoint mismatch: %+v", snap)

		res, err := taperFn(ctx, swarm.RemoteMidTaskTaperRequest{
			SwarmID:          swarmID,
			Peer:             "worker-host",
			MemberName:       "rem-worker",
			TaskName:         "ckpt_compact_task",
			Action:           "taper_model",
			FromModelEnum:    "MODEL_GEMINI_PRO",
			TargetModelEnum:  "MODEL_GEMINI_FLASH_NEXT",
			TargetModelLabel: "Gemini Flash Next",
			CheckpointModel:  "MODEL_GEMINI_FLASH_LITE",
			Compact:          true,
			Generation:       1,
		})
		must(t, err)
		check(t, res.Applied, "expected Applied=true with CheckpointModel+Compact, got %+v", res)

		sends := rig.workerLS.sendCalls()
		check(t, len(sends) == 2 &&
			sends[1].PlanModel == "MODEL_GEMINI_FLASH_NEXT" &&
			sends[1].CheckpointModel == "MODEL_GEMINI_FLASH_LITE" &&
			sends[1].Compact,
			"primary resume must forward CheckpointModel and Compact, got %+v", sends)

		_ = mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 2")
		rig.workerLS.finishCascade(cid, `{"summary":"Compacted","outcome":"completed","content":"ok"}`)
		waitUntil(t, 5*time.Second, "ckpt_compact_task reported", func() bool {
			st, found := rig.parentMgr.GetSwarm(swarmID)
			return found && st.Tasks["ckpt_compact_task"] != nil && st.Tasks["ckpt_compact_task"].ReportOutcome == nex.WorkCompleted
		})
	})

	for _, tc := range []struct {
		name            string
		targetModelEnum string
		wantBanner      string
	}{
		{name: "cross_model_fallback_omits_compact_and_checkpoint_model", targetModelEnum: "MODEL_GEMINI_FLASH_NEXT", wantBanner: "Dynamic Model Transition"},
		{name: "same_model_fallback_omits_compact_and_checkpoint_model", targetModelEnum: "MODEL_GEMINI_PRO", wantBanner: "Context Compaction"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()

			rig := setupTwoPeerMidTaskRig(t, 2*time.Second)
			swarmID := rig.dispatchTask(t, ctx, "fallback_strip_task")
			_ = mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 1")
			cid := rig.workerLS.firstCascadeID()

			var (
				attemptsMu sync.Mutex
				attempts   []lsclient.SendMessageParams
			)
			rig.workerLS.mu.Lock()
			rig.workerLS.sendResumeErrFn = func(_ string, params lsclient.SendMessageParams) error {
				attemptsMu.Lock()
				attempts = append(attempts, params)
				attemptsMu.Unlock()
				if params.Compact || params.CheckpointModel != "" {
					return errors.New("compact/checkpoint offload rejected")
				}
				return nil
			}
			rig.workerLS.mu.Unlock()

			ack, err := rig.parentHandler.SendMidTaskTaper(ctx, rig.workerNum, MidTaskTaperRequest{
				SwarmID:         swarmID,
				MemberName:      "rem-worker",
				TaskName:        "fallback_strip_task",
				Generation:      1,
				TargetModelEnum: tc.targetModelEnum,
				CheckpointModel: "MODEL_GEMINI_FLASH_LITE",
				Compact:         true,
			})
			must(t, err)
			check(t, !ack.Switched && !ack.Skipped && ack.Reason == "resume_send_failed",
				"expected resume_send_failed ack, got %+v", ack)

			turn2 := mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 2 after fallback")
			check(t, turn2 == 2, "expected turn 2 after fallback, got %d", turn2)

			attemptsMu.Lock()
			check(t, len(attempts) == 2, "expected primary + fallback attempts, got %+v", attempts)
			check(t, attempts[0].Compact && attempts[0].CheckpointModel == "MODEL_GEMINI_FLASH_LITE" && strings.Contains(attempts[0].Prompt, tc.wantBanner),
				"primary attempt mismatch: %+v", attempts[0])
			check(t, !attempts[1].Compact && attempts[1].CheckpointModel == "" && attempts[1].PlanModel == "MODEL_GEMINI_PRO",
				"fallback attempt must NOT carry Compact or CheckpointModel: %+v", attempts[1])
			attemptsMu.Unlock()

			rig.workerLS.finishCascade(cid, `{"summary":"Fallback ok","outcome":"completed","content":"ok"}`)
			waitUntil(t, 5*time.Second, "task completes after fallback", func() bool {
				st, found := rig.parentMgr.GetSwarm(swarmID)
				return found && st.Tasks["fallback_strip_task"] != nil && st.Tasks["fallback_strip_task"].ReportOutcome == nex.WorkCompleted
			})
		})
	}
}
