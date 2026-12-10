package comlinkbridge

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

// wireDuplexMesh connects N duplexBridgeEndpoints into an in-memory Comlink mesh
// with zero real network. Optional onSayTap observes raw outbound wire payloads.
func wireDuplexMesh(onSayTap func(fromPeer, toPeer, text string), eps ...*duplexBridgeEndpoint) {
	byNum := make(map[string]*duplexBridgeEndpoint, len(eps))
	for _, ep := range eps {
		byNum[ep.selfNumber] = ep
	}
	for _, ep := range eps {
		src := ep
		src.onRing = func(fromPeer, toPeer, callID string) {
			dst := byNum[toPeer]
			if dst == nil {
				return
			}
			dst.mu.Lock()
			dst.calls[callID] = fromPeer
			dst.peerCalls[fromPeer] = callID
			dst.mu.Unlock()
			dst.emit(Event{Type: "ring", Call: callID, From: fromPeer})
		}
		src.onAnswer = func(fromPeer, callID string) {
			src.mu.Lock()
			toPeer := src.calls[callID]
			src.mu.Unlock()
			if dst := byNum[toPeer]; dst != nil {
				dst.emit(Event{Type: "answer", Call: callID, From: fromPeer})
			}
		}
		src.onSay = func(fromPeer, callID, text string) {
			src.mu.Lock()
			toPeer := src.calls[callID]
			src.mu.Unlock()
			if onSayTap != nil {
				onSayTap(fromPeer, toPeer, text)
			}
			if dst := byNum[toPeer]; dst != nil {
				dst.emit(Event{Type: "say", Call: callID, From: fromPeer, Text: text})
			}
		}
		src.onHangup = func(fromPeer, callID string) {
			src.mu.Lock()
			toPeer := src.calls[callID]
			src.mu.Unlock()
			if dst := byNum[toPeer]; dst != nil {
				dst.emit(Event{Type: "hangup", Call: callID, From: fromPeer})
			}
		}
	}
}

type recordedPermDecision struct {
	CascadeID       string
	TrajectoryID    string
	StepIndex       uint32
	Allow           bool
	Scope           string
	DenyInstruction string
}

type recordedQuestionAnswer struct {
	CascadeID    string
	TrajectoryID string
	StepIndex    uint32
	Responses    []lsclient.AskQuestionEntry
}

type mockCascadeState struct {
	startParams  lsclient.StartCascadeParams
	sendParams   lsclient.SendMessageParams
	status       string
	lastReply    string
	lastError    string
	waitingSteps []lsclient.WaitingStep
	idleReady    chan struct{}
	idleClosed   bool
	blockCh      chan struct{}
	blockClosed  bool
}

// inboundRunnerMockLS is a deterministic, race-safe lsclient.API + TokenUsageProvider double.
type inboundRunnerMockLS struct {
	mu     sync.Mutex
	prefix string
	seq    int

	startErr error
	sendErr  error
	waitErr  error

	blockUntilCancel bool
	pendingPermSpec  map[string]any
	pendingQuestions []lsclient.AskQuestionEntry
	tokenUsage       *lsclient.TokenUsage
	replyFn          func(cascadeID string, start lsclient.StartCascadeParams, send lsclient.SendMessageParams) string

	cascades  map[string]*mockCascadeState
	starts    []lsclient.StartCascadeParams
	sends     []lsclient.SendMessageParams
	perms     []recordedPermDecision
	questions []recordedQuestionAnswer
	cancels   []string

	startedCh   chan string
	sentCh      chan string
	waitEnterCh chan string
	waitExitCh  chan string
	permCh      chan recordedPermDecision
	cancelCh    chan string
}

func newInboundRunnerMockLS(prefix string) *inboundRunnerMockLS {
	return &inboundRunnerMockLS{
		prefix:      prefix,
		cascades:    make(map[string]*mockCascadeState),
		startedCh:   make(chan string, 32),
		sentCh:      make(chan string, 32),
		waitEnterCh: make(chan string, 32),
		waitExitCh:  make(chan string, 32),
		permCh:      make(chan recordedPermDecision, 32),
		cancelCh:    make(chan string, 32),
	}
}

func (m *inboundRunnerMockLS) GetModels(_ context.Context) ([]lsclient.ModelInfo, error) {
	return []lsclient.ModelInfo{
		{Label: "Neon High", ModelEnum: "MODEL_NEON_HIGH", IsDefault: true},
		{Label: "Opus High", ModelEnum: "MODEL_OPUS_HIGH"},
	}, nil
}

func (m *inboundRunnerMockLS) ResolveModel(_ context.Context, query string) (lsclient.ResolvedModel, error) {
	if cEnum, cLabel, _, _, ok := swarm.CanonicalModelSpec(query); ok {
		return lsclient.ResolvedModel{Enum: cEnum, Label: cLabel}, nil
	}
	return lsclient.ResolvedModel{Enum: query, Label: query}, nil
}

func (m *inboundRunnerMockLS) StartCascade(ctx context.Context, params lsclient.StartCascadeParams) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	m.mu.Lock()
	if m.startErr != nil {
		err := m.startErr
		m.mu.Unlock()
		return "", err
	}
	m.seq++
	cid := fmt.Sprintf("conv-%s-%d", m.prefix, m.seq)
	st := &mockCascadeState{
		startParams: params,
		status:      "CORTEX_STEP_STATUS_RUNNING",
	}
	if m.blockUntilCancel {
		st.blockCh = make(chan struct{})
	}
	m.cascades[cid] = st
	m.starts = append(m.starts, params)
	m.mu.Unlock()

	select {
	case m.startedCh <- cid:
	default:
	}
	return cid, nil
}

func (m *inboundRunnerMockLS) SendUserCascadeMessage(ctx context.Context, params lsclient.SendMessageParams) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	if m.sendErr != nil {
		err := m.sendErr
		m.mu.Unlock()
		return err
	}
	m.sends = append(m.sends, params)
	st := m.cascades[params.CascadeID]
	if st != nil {
		st.sendParams = params
		if m.pendingPermSpec != nil {
			specCopy := make(map[string]any, len(m.pendingPermSpec))
			for k, v := range m.pendingPermSpec {
				specCopy[k] = v
			}
			st.status = "CORTEX_STEP_STATUS_WAITING"
			st.idleReady = make(chan struct{})
			st.waitingSteps = []lsclient.WaitingStep{{
				ConversationID: params.CascadeID,
				TrajectoryID:   "traj-" + params.CascadeID,
				StepIndex:      1,
				StepType:       "CORTEX_STEP_TYPE_RUN_COMMAND",
				Kind:           "permission",
				PermissionSpec: specCopy,
			}}
		} else if len(m.pendingQuestions) > 0 {
			st.status = "CORTEX_STEP_STATUS_WAITING"
			st.idleReady = make(chan struct{})
			st.waitingSteps = []lsclient.WaitingStep{{
				ConversationID: params.CascadeID,
				TrajectoryID:   "traj-" + params.CascadeID,
				StepIndex:      2,
				StepType:       "CORTEX_STEP_TYPE_ASK_USER",
				Kind:           "ask_question",
				Questions:      append([]lsclient.AskQuestionEntry(nil), m.pendingQuestions...),
			}}
		} else if !m.blockUntilCancel {
			st.status = "CORTEX_STEP_STATUS_DONE"
		}
		if m.replyFn != nil {
			st.lastReply = m.replyFn(params.CascadeID, st.startParams, params)
		} else {
			st.lastReply = "completed"
		}
	}
	m.mu.Unlock()

	select {
	case m.sentCh <- params.CascadeID:
	default:
	}
	return nil
}

func (m *inboundRunnerMockLS) WaitForConversationFullyIdle(ctx context.Context, cascadeID string, _ bool) (bool, error) {
	m.mu.Lock()
	waitErr := m.waitErr
	st := m.cascades[cascadeID]
	var idleReady, blockCh chan struct{}
	if st != nil {
		idleReady = st.idleReady
		blockCh = st.blockCh
	}
	m.mu.Unlock()

	select {
	case m.waitEnterCh <- cascadeID:
	default:
	}
	defer func() {
		select {
		case m.waitExitCh <- cascadeID:
		default:
		}
	}()

	if waitErr != nil {
		return false, waitErr
	}
	if blockCh != nil {
		select {
		case <-blockCh:
			return false, ctx.Err()
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	if idleReady != nil {
		select {
		case <-idleReady:
			return false, nil
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	return false, nil
}

func (m *inboundRunnerMockLS) GetAllCascadeTrajectories(_ context.Context) (map[string]lsclient.TrajectorySummary, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]lsclient.TrajectorySummary, len(m.cascades))
	for cid, st := range m.cascades {
		out[cid] = lsclient.TrajectorySummary{
			CascadeID:    cid,
			TrajectoryID: "traj-" + cid,
			Status:       st.status,
			WaitingSteps: append([]lsclient.WaitingStep(nil), st.waitingSteps...),
		}
	}
	return out, nil
}

func (m *inboundRunnerMockLS) GetCascadeTrajectory(_ context.Context, cascadeID string) (*lsclient.TrajectorySnapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st := m.cascades[cascadeID]
	if st == nil {
		return &lsclient.TrajectorySnapshot{CascadeID: cascadeID}, nil
	}
	return &lsclient.TrajectorySnapshot{
		CascadeID:    cascadeID,
		TrajectoryID: "traj-" + cascadeID,
		Status:       st.status,
		LastReply:    st.lastReply,
		LastError:    st.lastError,
		WaitingSteps: append([]lsclient.WaitingStep(nil), st.waitingSteps...),
	}, nil
}

func (m *inboundRunnerMockLS) HandleAskQuestion(_ context.Context, cascadeID, trajectoryID string, stepIndex uint32, responses []lsclient.AskQuestionEntry) error {
	rec := recordedQuestionAnswer{
		CascadeID:    cascadeID,
		TrajectoryID: trajectoryID,
		StepIndex:    stepIndex,
		Responses:    append([]lsclient.AskQuestionEntry(nil), responses...),
	}
	m.mu.Lock()
	m.questions = append(m.questions, rec)
	if st := m.cascades[cascadeID]; st != nil {
		st.waitingSteps = nil
		st.status = "CORTEX_STEP_STATUS_DONE"
		if st.idleReady != nil && !st.idleClosed {
			st.idleClosed = true
			close(st.idleReady)
		}
	}
	m.mu.Unlock()
	return nil
}

func (m *inboundRunnerMockLS) HandlePermission(_ context.Context, cascadeID, trajectoryID string, stepIndex uint32, allow bool, scope, denyInstruction string) error {
	rec := recordedPermDecision{
		CascadeID:       cascadeID,
		TrajectoryID:    trajectoryID,
		StepIndex:       stepIndex,
		Allow:           allow,
		Scope:           scope,
		DenyInstruction: denyInstruction,
	}
	m.mu.Lock()
	m.perms = append(m.perms, rec)
	if st := m.cascades[cascadeID]; st != nil {
		st.waitingSteps = nil
		st.status = "CORTEX_STEP_STATUS_DONE"
		if st.idleReady != nil && !st.idleClosed {
			st.idleClosed = true
			close(st.idleReady)
		}
	}
	m.mu.Unlock()

	select {
	case m.permCh <- rec:
	default:
	}
	return nil
}

func (m *inboundRunnerMockLS) CancelCascadeInvocation(_ context.Context, cascadeID string, _ bool) error {
	m.mu.Lock()
	m.cancels = append(m.cancels, cascadeID)
	if st := m.cascades[cascadeID]; st != nil && st.blockCh != nil && !st.blockClosed {
		st.blockClosed = true
		close(st.blockCh)
	}
	m.mu.Unlock()

	select {
	case m.cancelCh <- cascadeID:
	default:
	}
	return nil
}

func (m *inboundRunnerMockLS) GetCascadeTokenUsage(_ context.Context, _ string) (*lsclient.TokenUsage, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.tokenUsage == nil {
		return &lsclient.TokenUsage{}, nil
	}
	cp := *m.tokenUsage
	return &cp, nil
}

func (m *inboundRunnerMockLS) startCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.starts)
}

func (m *inboundRunnerMockLS) sendParamsList() []lsclient.SendMessageParams {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]lsclient.SendMessageParams(nil), m.sends...)
}

func (m *inboundRunnerMockLS) permDecisions() []recordedPermDecision {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]recordedPermDecision(nil), m.perms...)
}

func (m *inboundRunnerMockLS) cancelList() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.cancels...)
}

type threePeerTestRig struct {
	parentNum string
	workerNum string
	verNum    string

	parentPub nex.Public

	parentMgr   *swarm.Manager
	workerMgr   *swarm.Manager
	verifierMgr *swarm.Manager

	parentEP   *duplexBridgeEndpoint
	workerEP   *duplexBridgeEndpoint
	verifierEP *duplexBridgeEndpoint

	parentBridge   *Bridge
	workerBridge   *Bridge
	verifierBridge *Bridge

	parentHandler   *InboundDaemonHandler
	workerHandler   *InboundDaemonHandler
	verifierHandler *InboundDaemonHandler

	workerLS   *inboundRunnerMockLS
	verifierLS *inboundRunnerMockLS

	wireMu     sync.Mutex
	wireFrames []struct{ from, to, text string }
}

func setupThreePeerInboundRig(t *testing.T, workerPolicy, verifierPolicy string) *threePeerTestRig {
	t.Helper()
	ctx := context.Background()

	rig := &threePeerTestRig{
		parentNum:  "parent00" + strings.Repeat("a", 120),
		workerNum:  "worker00" + strings.Repeat("b", 120),
		verNum:     "verif000" + strings.Repeat("c", 120),
		workerLS:   newInboundRunnerMockLS("worker"),
		verifierLS: newInboundRunnerMockLS("verifier"),
	}

	parentDir := t.TempDir()
	workerDir := t.TempDir()
	verDir := t.TempDir()

	var err error
	rig.parentMgr, err = swarm.NewManager(newDaemonTestMockLS("parent"), parentDir, parentDir, nil)
	if err != nil {
		t.Fatalf("NewManager(parent): %v", err)
	}
	t.Cleanup(func() { rig.parentMgr.Close() })

	rig.workerMgr, err = swarm.NewManager(rig.workerLS, workerDir, workerDir, nil)
	if err != nil {
		t.Fatalf("NewManager(worker): %v", err)
	}
	t.Cleanup(func() { rig.workerMgr.Close() })

	rig.verifierMgr, err = swarm.NewManager(rig.verifierLS, verDir, verDir, nil)
	if err != nil {
		t.Fatalf("NewManager(verifier): %v", err)
	}
	t.Cleanup(func() { rig.verifierMgr.Close() })

	parentID, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	rig.parentPub, err = parentID.Public()
	if err != nil {
		t.Fatal(err)
	}
	workerID, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	verID, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}

	rig.parentEP = startDuplexEndpoint(t, rig.parentNum, []Contact{
		{Name: "worker-host", Number: rig.workerNum, CommunicationApproved: true},
		{Name: "verifier-host", Number: rig.verNum, CommunicationApproved: true},
	})
	rig.workerEP = startDuplexEndpoint(t, rig.workerNum, []Contact{
		{Name: "parent-host", Number: rig.parentNum, CommunicationApproved: true},
	})
	rig.verifierEP = startDuplexEndpoint(t, rig.verNum, []Contact{
		{Name: "parent-host", Number: rig.parentNum, CommunicationApproved: true},
	})

	wireDuplexMesh(func(fromPeer, toPeer, text string) {
		rig.wireMu.Lock()
		rig.wireFrames = append(rig.wireFrames, struct{ from, to, text string }{fromPeer, toPeer, text})
		rig.wireMu.Unlock()
	}, rig.parentEP, rig.workerEP, rig.verifierEP)

	rig.parentBridge = StartWithClientOptions(ctx, rig.parentEP.client, nil, "", rig.parentMgr, FederationOptions{
		DataDir:        parentDir,
		SelfNumber:     rig.parentNum,
		DaemonIdentity: &parentID,
	})
	t.Cleanup(func() { rig.parentBridge.Close() })

	allowed := fmt.Sprintf("%s=%s", rig.parentNum, rig.parentPub.ID())
	rig.workerBridge = StartWithClientOptions(ctx, rig.workerEP.client, nil, "", rig.workerMgr, FederationOptions{
		DataDir:           workerDir,
		SelfNumber:        rig.workerNum,
		DaemonIdentity:    &workerID,
		AllowedParentsRaw: allowed,
	})
	t.Cleanup(func() { rig.workerBridge.Close() })

	rig.verifierBridge = StartWithClientOptions(ctx, rig.verifierEP.client, nil, "", rig.verifierMgr, FederationOptions{
		DataDir:           verDir,
		SelfNumber:        rig.verNum,
		DaemonIdentity:    &verID,
		AllowedParentsRaw: allowed,
	})
	t.Cleanup(func() { rig.verifierBridge.Close() })

	rig.parentHandler, err = AttachInboundDaemonHandler(rig.parentBridge, rig.parentMgr, InboundDaemonOptions{
		DataDir:                parentDir,
		CompletionPollInterval: -1,
	})
	if err != nil {
		t.Fatalf("AttachInboundDaemonHandler(parent): %v", err)
	}
	t.Cleanup(func() { rig.parentHandler.Close() })

	rig.workerHandler, err = AttachInboundDaemonHandler(rig.workerBridge, rig.workerMgr, InboundDaemonOptions{
		DataDir:                workerDir,
		LS:                     rig.workerLS,
		PermissionPolicy:       workerPolicy,
		TaskTimeout:            10 * time.Second,
		WaitPollInterval:       5 * time.Millisecond,
		CompletionPollInterval: -1,
	})
	if err != nil {
		t.Fatalf("AttachInboundDaemonHandler(worker): %v", err)
	}
	t.Cleanup(func() { rig.workerHandler.Close() })

	rig.verifierHandler, err = AttachInboundDaemonHandler(rig.verifierBridge, rig.verifierMgr, InboundDaemonOptions{
		DataDir:                verDir,
		LS:                     rig.verifierLS,
		PermissionPolicy:       verifierPolicy,
		TaskTimeout:            10 * time.Second,
		WaitPollInterval:       5 * time.Millisecond,
		CompletionPollInterval: -1,
	})
	if err != nil {
		t.Fatalf("AttachInboundDaemonHandler(verifier): %v", err)
	}
	t.Cleanup(func() { rig.verifierHandler.Close() })

	return rig
}

func (r *threePeerTestRig) waitPeerOnline(t *testing.T, peerNum string, peerBridge *Bridge) {
	t.Helper()
	waitUntil(t, 5*time.Second, fmt.Sprintf("v2 circuit online for %.12s", peerNum), func() bool {
		p, okP := r.parentBridge.Federation.CircuitInfo(peerNum)
		c, okC := peerBridge.Federation.CircuitInfo(r.parentNum)
		return okP && p.State == CircuitOnline && p.ProtoVersion == ComlinkProtoV2 && p.HelloVerified &&
			okC && c.State == CircuitOnline && c.ProtoVersion == ComlinkProtoV2 && c.HelloVerified
	})
}

func (r *threePeerTestRig) waitCircuitsOnline(t *testing.T) {
	t.Helper()
	r.waitPeerOnline(t, r.workerNum, r.workerBridge)
	r.waitPeerOnline(t, r.verNum, r.verifierBridge)
}

func (r *threePeerTestRig) countWireOps(from, to, nectereOp string) int {
	r.wireMu.Lock()
	defer r.wireMu.Unlock()
	count := 0
	for _, wf := range r.wireFrames {
		if (from == "" || wf.from == from) && (to == "" || wf.to == to) {
			var probe struct {
				NectereOp string `json:"nectere_op"`
			}
			if json.Unmarshal([]byte(wf.text), &probe) == nil && probe.NectereOp == nectereOp {
				count++
			}
		}
	}
	return count
}

// Scenario 1: End-to-end 3 linked Bridge instances (parent + remote worker + remote verifier)
// with real swarm.Manager(AutoSettle=true), HandlePermission, ExecutionAttestation, and TokenUsage forwarding.
func TestInboundRunnerEndToEndAutoSettle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	rig := setupThreePeerInboundRig(t, schema.PermissionPolicyYOLO, schema.PermissionPolicyYOLO)

	rig.workerLS.pendingPermSpec = map[string]any{
		"tool":    "run_command",
		"command": "go test ./internal/comlinkbridge",
	}
	rig.workerLS.tokenUsage = &lsclient.TokenUsage{
		InputTokens:    1100,
		OutputTokens:   450,
		ThinkingTokens: 150,
		ModelCalls:     2,
	}
	rig.workerLS.replyFn = func(_ string, _ lsclient.StartCascadeParams, _ lsclient.SendMessageParams) string {
		return `{"summary": "Built remote deliverable cleanly", "outcome": "completed", "content": "verified-remote-artifact-v1"}`
	}
	rig.verifierLS.replyFn = func(_ string, _ lsclient.StartCascadeParams, _ lsclient.SendMessageParams) string {
		return `{"dissent": false, "assessment": "Independently verified SHA-256 and all acceptance criteria."}`
	}

	const coordConv = "conv-parent-coord"
	snap, err := rig.parentMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Inbound Runner E2E",
		GoalPurpose:       "Verify end-to-end Comlink inbound worker and verifier auto-settlement",
		CoordinatorConvID: coordConv,
		AutoSettle:        true,
		PermissionPolicy:  schema.PermissionPolicyYOLO,
		Budget:            &swarm.TreeBudget{MaxTokens: 100_000},
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	rw, err := rig.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "rem-worker",
		Role:         swarm.RoleWorker,
		Transport:    swarm.TransportComlink,
		ComlinkPeer:  "worker-host",
		Model:        "neon-high",
		Brief:        "Execute remote task and return artifact",
	})
	if err != nil || rw.Transport != swarm.TransportComlink {
		t.Fatalf("SpawnMember(rem-worker): %+v err=%v", rw, err)
	}

	rv, err := rig.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "rem-verifier",
		Role:         swarm.RoleVerifier,
		Transport:    swarm.TransportComlink,
		ComlinkPeer:  "verifier-host",
		Model:        "opus-high",
		Brief:        "Independently verify remote artifact",
	})
	if err != nil || rv.Transport != swarm.TransportComlink {
		t.Fatalf("SpawnMember(rem-verifier): %+v err=%v", rv, err)
	}

	rig.waitCircuitsOnline(t)

	if _, err := rig.parentMgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID:            snap.SwarmID,
		CallerConvID:       coordConv,
		Name:               "e2e_task",
		Purpose:            "Run remote worker and verifier",
		AcceptanceCriteria: "Exact artifact content and green check",
		Outputs:            []string{"output"},
		Witnesses:          []string{"rem-verifier"},
		DissentPolicy:      "block_fast",
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := rig.parentMgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		TaskName:     "e2e_task",
		Assignee:     "rem-worker",
		Witnesses:    []string{"rem-verifier"},
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}

	waitUntil(t, 10*time.Second, "e2e_task auto-settled to TaskStatusAccepted", func() bool {
		cur, ok := rig.parentMgr.GetSwarm(snap.SwarmID)
		return ok && cur.Tasks["e2e_task"] != nil && cur.Tasks["e2e_task"].Status == swarm.TaskStatusAccepted
	})

	if got := rig.workerLS.startCount(); got != 1 {
		t.Fatalf("expected worker StartCascade=1, got %d", got)
	}
	perms := rig.workerLS.permDecisions()
	if len(perms) != 1 || !perms[0].Allow {
		t.Fatalf("expected 1 allowed worker HandlePermission call, got %+v", perms)
	}
	if got := rig.verifierLS.startCount(); got != 1 {
		t.Fatalf("expected verifier StartCascade=1, got %d", got)
	}
	verSends := rig.verifierLS.sendParamsList()
	if len(verSends) != 1 || !strings.Contains(verSends[0].Prompt, "verified-remote-artifact-v1") || !strings.Contains(verSends[0].Prompt, "Exact artifact content and green check") {
		t.Fatalf("verifier prompt missing deliverable or acceptance criteria: %+v", verSends)
	}

	proofs, err := rig.parentMgr.VerifySwarmProofs(snap.SwarmID, false)
	if err != nil || !proofs.AllVerified || len(proofs.Items) < 1 {
		t.Fatalf("VerifySwarmProofs failed: %+v err=%v", proofs, err)
	}
	atts := proofs.Items[0].Attestations
	if atts["worker"] == nil || atts["worker"].ProviderFamily != "google" || atts["worker"].ModelID == "" {
		t.Fatalf("expected worker ExecutionAttestation with google family, got %+v", atts["worker"])
	}
	if atts["witness:witness-rem-verifier"] == nil || atts["witness:witness-rem-verifier"].ProviderFamily != "anthropic" || atts["witness:witness-rem-verifier"].ModelID == "" {
		t.Fatalf("expected witness ExecutionAttestation with anthropic family, got %+v", atts["witness:witness-rem-verifier"])
	}

	waitUntil(t, 3*time.Second, "parent TreeBudget records forwarded remote TokenUsage", func() bool {
		tree, tErr := rig.parentMgr.BuildSwarmTreeSummary(snap.SwarmID)
		return tErr == nil && tree != nil && tree.Budget != nil && tree.Budget.UsedTokens >= 1700
	})
}

// Scenario 2: Large (>60 KiB) worker deliverable triggers 40 KiB chunked SendTransfer
// on SendWorkReport, reassembles on parent with SHA-256 verification, and triggers
// chunked DispatchRemoteReview to verifier which approves cleanly.
func TestInboundRunnerLargeDeliverableChunkedTransfer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	rig := setupThreePeerInboundRig(t, schema.PermissionPolicyYOLO, schema.PermissionPolicyBoundedResearch)

	largePayload := strings.Repeat("CHUNKED-DATA-LINE-0123456789ABCDEF\n", 1999) + "CHUNKED-DATA-END" // ~70,000 B > 60 KiB
	if len(largePayload) <= 60*1024 {
		t.Fatalf("test payload too small: %d", len(largePayload))
	}
	expectedSum := sha256.Sum256([]byte(largePayload))
	expectedHex := hex.EncodeToString(expectedSum[:])

	rig.workerLS.replyFn = func(_ string, _ lsclient.StartCascadeParams, _ lsclient.SendMessageParams) string {
		b, _ := json.Marshal(map[string]string{
			"summary": "Large 70KB artifact",
			"outcome": string(nex.WorkCompleted),
			"content": largePayload,
		})
		return string(b)
	}
	rig.verifierLS.replyFn = func(_ string, _ lsclient.StartCascadeParams, send lsclient.SendMessageParams) string {
		if !strings.Contains(send.Prompt, largePayload) || !strings.Contains(send.Prompt, expectedHex) {
			return `{"dissent": true, "assessment": "truncated or checksum mismatch in prompt"}`
		}
		return `{"dissent": false, "assessment": "Verified full 70KB SHA-256 reassembled artifact."}`
	}

	const coordConv = "conv-chunk-coord"
	snap, err := rig.parentMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Large Chunked Comlink",
		GoalPurpose:       "Verify >60KiB chunked SendWorkReport and DispatchRemoteReview",
		CoordinatorConvID: coordConv,
		AutoSettle:        true,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	if _, err := rig.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "rem-worker",
		Role: swarm.RoleWorker, Transport: swarm.TransportComlink, ComlinkPeer: "worker-host", Model: "neon-high",
		Brief: "Produce large chunked deliverable",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := rig.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "rem-verifier",
		Role: swarm.RoleVerifier, Transport: swarm.TransportComlink, ComlinkPeer: "verifier-host", Model: "opus-high",
		Brief: "Verify large chunked deliverable",
	}); err != nil {
		t.Fatal(err)
	}
	rig.waitCircuitsOnline(t)

	if _, err := rig.parentMgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID:            snap.SwarmID,
		CallerConvID:       coordConv,
		Name:               "chunk_task",
		Purpose:            "Produce >60KiB artifact",
		AcceptanceCriteria: "Full un-truncated payload with matching SHA-256",
		Outputs:            []string{"output"},
		Witnesses:          []string{"rem-verifier"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := rig.parentMgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		TaskName:     "chunk_task",
		Assignee:     "rem-worker",
		Witnesses:    []string{"rem-verifier"},
	}); err != nil {
		t.Fatal(err)
	}

	waitUntil(t, 10*time.Second, "chunk_task auto-settled to TaskStatusAccepted", func() bool {
		cur, ok := rig.parentMgr.GetSwarm(snap.SwarmID)
		return ok && cur.Tasks["chunk_task"] != nil && cur.Tasks["chunk_task"].Status == swarm.TaskStatusAccepted
	})

	if chunks := rig.countWireOps(rig.workerNum, rig.parentNum, OpArtifactChunk); chunks < 2 {
		t.Fatalf("expected >=2 artifact_chunk frames worker->parent, got %d", chunks)
	}
	if chunks := rig.countWireOps(rig.parentNum, rig.verNum, OpArtifactChunk); chunks < 2 {
		t.Fatalf("expected >=2 artifact_chunk frames parent->verifier, got %d", chunks)
	}

	cur, _ := rig.parentMgr.GetSwarm(snap.SwarmID)
	artRef := cur.Tasks["chunk_task"].Artifacts["output"]
	if artRef.Digest != expectedHex || artRef.Size != uint64(len(largePayload)) {
		t.Fatalf("parent stored artifact mismatch: got digest=%s size=%d, want digest=%s size=%d",
			artRef.Digest, artRef.Size, expectedHex, len(largePayload))
	}
}

// Scenario 3: Fail-closed review JSON parsing prevents false approval on plain text,
// malformed JSON, missing/non-bool dissent, and multi-block dissenting examples.
func TestInboundRunnerFailClosedReviewParsing(t *testing.T) {
	cases := []struct {
		name           string
		reply          string
		wantDissent    bool
		wantAssessSub  string
	}{
		{
			name:        "empty_reply",
			reply:       "   \n\t  ",
			wantDissent: true,
		},
		{
			name:        "plain_text_approval_fails_closed",
			reply:       "Looks great to me! Approved.",
			wantDissent: true,
		},
		{
			name:        "malformed_json_fails_closed",
			reply:       `{"dissent": false, "assessment": "unterminated`,
			wantDissent: true,
		},
		{
			name:        "missing_dissent_field_fails_closed",
			reply:       `{"assessment": "All good"}`,
			wantDissent: true,
		},
		{
			name:        "null_dissent_fails_closed",
			reply:       `{"dissent": null, "assessment": "All good"}`,
			wantDissent: true,
		},
		{
			name:        "string_dissent_fails_closed",
			reply:       `{"dissent": "false", "assessment": "All good"}`,
			wantDissent: true,
		},
		{
			name:          "quoted_approve_example_then_dissent_true",
			reply:         "A reply like ```json\n{\"dissent\": false, \"assessment\": \"ok\"}\n``` would pass, but criterion 3 fails.\n```json\n{\"dissent\": true, \"assessment\": \"criterion 3 fails\"}\n```",
			wantDissent:   true,
			wantAssessSub: "criterion 3 fails",
		},
		{
			name:          "dissent_true_then_dissent_false",
			reply:         "```json\n{\"dissent\": true, \"assessment\": \"first defect\"}\n```\n```json\n{\"dissent\": false, \"assessment\": \"later\"}\n```",
			wantDissent:   true,
			wantAssessSub: "first defect",
		},
		{
			name:        "approve_fence_plus_malformed_second_fence",
			reply:       "```json\n{\"dissent\": false, \"assessment\": \"ok\"}\n```\n```json\n{\"dissent\": \n```",
			wantDissent: true,
		},
		{
			name:        "approve_fence_plus_unclosed_trailing_fence",
			reply:       "```json\n{\"dissent\": false, \"assessment\": \"ok\"}\n```\n```json\n{\"dissent\": true}",
			wantDissent: true,
		},
		{
			name:          "approve_fence_plus_trailing_inline_dissent",
			reply:         "```json\n{\"dissent\": false, \"assessment\": \"ok\"}\n```\nNote: {\"dissent\": true, \"assessment\": \"inline failure\"}",
			wantDissent:   true,
			wantAssessSub: "inline failure",
		},
		{
			name:        "approve_fence_plus_missing_dissent_object",
			reply:       "```json\n{\"dissent\": false, \"assessment\": \"ok\"}\n```\n{\"assessment\": \"extra\"}",
			wantDissent: true,
		},
		{
			name:          "valid_standalone_approve_json",
			reply:         `{"dissent": false, "assessment": "All 9 criteria verified."}`,
			wantDissent:   false,
			wantAssessSub: "All 9 criteria verified.",
		},
		{
			name:          "valid_fenced_approve_json",
			reply:         "Here is my verdict:\n```json\n{\"dissent\": false, \"assessment\": \"Clean verification.\"}\n```",
			wantDissent:   false,
			wantAssessSub: "Clean verification.",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dissent, assessment := parseReviewVerdictReply(tc.reply)
			if dissent != tc.wantDissent {
				t.Fatalf("parseReviewVerdictReply(%q): got dissent=%v (assessment=%q), want %v",
					tc.reply, dissent, assessment, tc.wantDissent)
			}
			if tc.wantAssessSub != "" && !strings.Contains(assessment, tc.wantAssessSub) {
				t.Fatalf("expected assessment containing %q, got %q", tc.wantAssessSub, assessment)
			}
		})
	}

	// Integration check: verifier returning plain-text non-JSON causes Dissent=true on parent.
	t.Run("integration_plain_text_review_dissents", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		rig := setupThreePeerInboundRig(t, schema.PermissionPolicyYOLO, schema.PermissionPolicyBoundedResearch)
		rig.workerLS.replyFn = func(_ string, _ lsclient.StartCascadeParams, _ lsclient.SendMessageParams) string {
			return "worker output"
		}
		rig.verifierLS.replyFn = func(_ string, _ lsclient.StartCascadeParams, _ lsclient.SendMessageParams) string {
			return "LGTM! Approved without JSON."
		}

		const coordConv = "conv-failclosed-coord"
		snap, err := rig.parentMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
			Title: "FailClosed Review", GoalPurpose: "Ensure non-JSON review dissents", CoordinatorConvID: coordConv, AutoSettle: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rig.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "rem-worker",
			Role: swarm.RoleWorker, Transport: swarm.TransportComlink, ComlinkPeer: "worker-host", Model: "neon-high",
			Brief: "Produce deliverable for fail-closed review",
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := rig.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "rem-verifier",
			Role: swarm.RoleVerifier, Transport: swarm.TransportComlink, ComlinkPeer: "verifier-host", Model: "opus-high",
			Brief: "Return non-JSON review to verify fail-closed dissent",
		}); err != nil {
			t.Fatal(err)
		}
		rig.waitCircuitsOnline(t)

		if _, err := rig.parentMgr.CreateTask(swarm.CreateTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "fc_task",
			Purpose: "test fail closed", Witnesses: []string{"rem-verifier"},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := rig.parentMgr.ClaimTask(swarm.ClaimTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "fc_task",
			Assignee: "rem-worker", Witnesses: []string{"rem-verifier"},
		}); err != nil {
			t.Fatal(err)
		}

		waitUntil(t, 10*time.Second, "fail-closed dissent recorded on parent task", func() bool {
			cur, ok := rig.parentMgr.GetSwarm(snap.SwarmID)
			if !ok || cur.Tasks["fc_task"] == nil {
				return false
			}
			for _, rev := range cur.Tasks["fc_task"].Reviews {
				if rev.Witness == "rem-verifier" && rev.Dissent {
					return true
				}
			}
			return false
		})
		cur, _ := rig.parentMgr.GetSwarm(snap.SwarmID)
		if cur.Tasks["fc_task"].Status == swarm.TaskStatusAccepted {
			t.Fatalf("task must not be accepted when verifier returned non-JSON plain text")
		}
	})
}

// Scenario 4: Permission policy clamping (unit + live HandlePermission enforcement).
func TestInboundRunnerPermissionPolicyClamping(t *testing.T) {
	clampCases := []struct {
		name       string
		requested  string
		host       string
		readOnly   bool
		isVerifier bool
		want       string
	}{
		{"host_bounded_caps_yolo", schema.PermissionPolicyYOLO, schema.PermissionPolicyBoundedResearch, false, false, schema.PermissionPolicyBoundedResearch},
		{"host_strict_caps_yolo", schema.PermissionPolicyYOLO, schema.PermissionPolicyStrict, false, false, schema.PermissionPolicyStrict},
		{"host_unset_defaults_bounded", schema.PermissionPolicyYOLO, "", false, false, schema.PermissionPolicyBoundedResearch},
		{"read_only_caps_yolo_under_yolo_host", schema.PermissionPolicyYOLO, schema.PermissionPolicyYOLO, true, false, schema.PermissionPolicyBoundedResearch},
		{"verifier_always_clamped_le_bounded", schema.PermissionPolicyYOLO, schema.PermissionPolicyYOLO, false, true, schema.PermissionPolicyBoundedResearch},
		{"verifier_under_strict_host_is_strict", schema.PermissionPolicyYOLO, schema.PermissionPolicyStrict, false, true, schema.PermissionPolicyStrict},
		{"unknown_requested_fails_closed_strict", "super_admin", schema.PermissionPolicyYOLO, false, false, schema.PermissionPolicyStrict},
		{"unknown_host_fails_closed_strict", schema.PermissionPolicyYOLO, "weird_host", false, false, schema.PermissionPolicyStrict},
		{"yolo_allowed_when_both_yolo_writable_worker", schema.PermissionPolicyYOLO, schema.PermissionPolicyYOLO, false, false, schema.PermissionPolicyYOLO},
	}
	for _, tc := range clampCases {
		t.Run(tc.name, func(t *testing.T) {
			got := clampInboundPermissionPolicy(tc.requested, tc.host, tc.readOnly, tc.isVerifier)
			if got != tc.want {
				t.Fatalf("clampInboundPermissionPolicy(%q, %q, readOnly=%v, verifier=%v) = %q, want %q",
					tc.requested, tc.host, tc.readOnly, tc.isVerifier, got, tc.want)
			}
		})
	}

	// Integration enforcement: destructive command under verifier requesting yolo
	// is clamped to bounded_research and DENIED via HandlePermission; write under
	// strict host is DENIED via HandlePermission.
	t.Run("live_handle_permission_clamping", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		rig := setupThreePeerInboundRig(t, schema.PermissionPolicyStrict, schema.PermissionPolicyYOLO)

		// Worker has host policy = strict, op requests yolo, LS asks permission for write_file -> MUST deny!
		rig.workerLS.pendingPermSpec = map[string]any{
			"tool": "write_file",
			"path": "/tmp/out.txt",
		}
		rig.workerLS.replyFn = func(_ string, _ lsclient.StartCascadeParams, _ lsclient.SendMessageParams) string {
			return "done"
		}

		// Verifier has host policy = yolo, op requests yolo, LS asks permission for destructive shell -> MUST clamp <= bounded_research and deny!
		rig.verifierLS.pendingPermSpec = map[string]any{
			"tool":    "run_command",
			"command": "rm -rf /",
		}
		rig.verifierLS.replyFn = func(_ string, _ lsclient.StartCascadeParams, _ lsclient.SendMessageParams) string {
			return `{"dissent": false, "assessment": "ok"}`
		}

		meta := InboundMessageContext{
			PeerNumber:   rig.parentNum,
			PeerPubID:    rig.parentPub.ID(),
			ProtoVersion: ComlinkProtoV2,
			MsgID:        "msg-clamp-1",
		}
		if err := rig.workerHandler.HandleTaskDispatch(ctx, meta, remoteOpMessage{
			NectereOp:        OpTaskDispatch,
			SwarmID:          "sw-clamp",
			MemberName:       "w1",
			TaskName:         "t_strict",
			Generation:       1,
			PermissionPolicy: schema.PermissionPolicyYOLO,
		}); err != nil {
			t.Fatalf("HandleTaskDispatch: %v", err)
		}
		select {
		case dec := <-rig.workerLS.permCh:
			if dec.Allow {
				t.Fatalf("expected strict host policy to deny write_file even when op requested yolo, got %+v", dec)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for worker HandlePermission")
		}

		if err := rig.verifierHandler.HandleReviewRequest(ctx, meta, remoteOpMessage{
			NectereOp:        OpReviewRequest,
			SwarmID:          "sw-clamp",
			MemberName:       "v1",
			TaskName:         "t_strict",
			Generation:       1,
			PermissionPolicy: schema.PermissionPolicyYOLO,
			ArtifactPreview:  "artifact",
		}); err != nil {
			t.Fatalf("HandleReviewRequest: %v", err)
		}
		select {
		case dec := <-rig.verifierLS.permCh:
			if dec.Allow {
				t.Fatalf("expected verifier clamped <= bounded_research to deny destructive command even when host & op request yolo, got %+v", dec)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for verifier HandlePermission")
		}
	})
}

// Scenario 5: Unauthorized peer (not in ALLOWED_PARENTS) rejected with zero StartCascade calls.
func TestInboundRunnerUnauthorizedPeerRejected(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	rig := setupThreePeerInboundRig(t, schema.PermissionPolicyBoundedResearch, schema.PermissionPolicyBoundedResearch)
	rogueNum := "rogue000" + strings.Repeat("r", 120)

	if err := rig.workerHandler.HandleTaskDispatch(ctx, InboundMessageContext{
		PeerNumber:   rogueNum,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "rogue-task-1",
	}, remoteOpMessage{
		NectereOp:  OpTaskDispatch,
		SwarmID:    "sw-rogue",
		MemberName: "w1",
		TaskName:   "t1",
		Generation: 1,
	}); !errors.Is(err, ErrPeerNotAllowed) {
		t.Fatalf("expected ErrPeerNotAllowed for rogue task_dispatch, got %v", err)
	}

	if err := rig.verifierHandler.HandleReviewRequest(ctx, InboundMessageContext{
		PeerNumber:   rogueNum,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "rogue-rev-1",
	}, remoteOpMessage{
		NectereOp:  OpReviewRequest,
		SwarmID:    "sw-rogue",
		MemberName: "v1",
		TaskName:   "t1",
		Generation: 1,
	}); !errors.Is(err, ErrPeerNotAllowed) {
		t.Fatalf("expected ErrPeerNotAllowed for rogue review_request, got %v", err)
	}

	// Wrong Ed25519 PeerPubID on otherwise known parentNum must also be rejected!
	otherID, _ := nex.NewIdentity()
	otherPub, _ := otherID.Public()
	if err := rig.workerHandler.HandleTaskDispatch(ctx, InboundMessageContext{
		PeerNumber:   rig.parentNum,
		PeerPubID:    otherPub.ID(),
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "bad-key-task-1",
	}, remoteOpMessage{
		NectereOp:  OpTaskDispatch,
		SwarmID:    "sw-rogue",
		MemberName: "w1",
		TaskName:   "t1",
		Generation: 1,
	}); !errors.Is(err, ErrPeerNotAllowed) {
		t.Fatalf("expected ErrPeerNotAllowed for mismatched PeerPubID, got %v", err)
	}

	if got := rig.workerLS.startCount(); got != 0 {
		t.Fatalf("expected 0 worker StartCascade calls on unauthorized peers, got %d", got)
	}
	if got := rig.verifierLS.startCount(); got != 0 {
		t.Fatalf("expected 0 verifier StartCascade calls on unauthorized peers, got %d", got)
	}
}

// Scenario 6: Duplicate (peer, swarm, member, task, generation) delivery deduplicates
// to exactly 1 StartCascade (both while in-flight and after completion), while a new generation runs.
func TestInboundRunnerDeduplication(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	rig := setupThreePeerInboundRig(t, schema.PermissionPolicyBoundedResearch, schema.PermissionPolicyBoundedResearch)
	// Gate first execution in WaitForConversationFullyIdle until we test concurrent in-flight dedup.
	rig.workerLS.blockUntilCancel = true
	rig.workerLS.replyFn = func(_ string, _ lsclient.StartCascadeParams, _ lsclient.SendMessageParams) string {
		return "dedup-ok"
	}

	meta := InboundMessageContext{
		PeerNumber:   rig.parentNum,
		PeerPubID:    rig.parentPub.ID(),
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "msg-dedup-1",
	}
	opGen1 := remoteOpMessage{
		NectereOp:  OpTaskDispatch,
		SwarmID:    "sw-dedup",
		MemberName: "W1",
		TaskName:   "t_dedup",
		Generation: 1,
	}

	if err := rig.workerHandler.HandleTaskDispatch(ctx, meta, opGen1); err != nil {
		t.Fatalf("first HandleTaskDispatch: %v", err)
	}

	select {
	case <-rig.workerLS.startedCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for first StartCascade")
	}

	var firstCID string
	select {
	case firstCID = <-rig.workerLS.waitEnterCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for first execution to enter WaitForConversationFullyIdle")
	}

	// Deliver duplicate while first execution is STILL in-flight (different MsgID / whitespace-padded case variant).
	meta2 := meta
	meta2.MsgID = "msg-dedup-2"
	opDup := opGen1
	opDup.MemberName = " w1 "
	if err := rig.workerHandler.HandleTaskDispatch(ctx, meta2, opDup); err != nil {
		t.Fatalf("in-flight duplicate HandleTaskDispatch: %v", err)
	}
	if got := rig.workerLS.startCount(); got != 1 {
		t.Fatalf("expected in-flight dedup to keep StartCascade=1, got %d", got)
	}

	// Unblock first execution cleanly by marking DONE and closing its mock blockCh so it finishes & records completedExecs!
	rig.workerLS.mu.Lock()
	rig.workerLS.blockUntilCancel = false
	if st := rig.workerLS.cascades[firstCID]; st != nil {
		st.status = "CORTEX_STEP_STATUS_DONE"
		if st.blockCh != nil && !st.blockClosed {
			st.blockClosed = true
			close(st.blockCh)
		}
	}
	rig.workerLS.mu.Unlock()

	waitUntil(t, 3*time.Second, "first execution recorded in completedExecs", func() bool {
		rig.workerHandler.mu.Lock()
		defer rig.workerHandler.mu.Unlock()
		return len(rig.workerHandler.inFlightExecs) == 0 && len(rig.workerHandler.completedExecs) == 1
	})

	// Deliver duplicate AFTER completion -> still deduplicated to 1 StartCascade!
	meta3 := meta
	meta3.MsgID = "msg-dedup-3"
	if err := rig.workerHandler.HandleTaskDispatch(ctx, meta3, opGen1); err != nil {
		t.Fatalf("post-completion duplicate HandleTaskDispatch: %v", err)
	}
	if got := rig.workerLS.startCount(); got != 1 {
		t.Fatalf("expected post-completion dedup to keep StartCascade=1, got %d", got)
	}

	// Incrementing generation MUST dispatch a new execution.
	opGen2 := opGen1
	opGen2.Generation = 2
	meta4 := meta
	meta4.MsgID = "msg-dedup-4"
	if err := rig.workerHandler.HandleTaskDispatch(ctx, meta4, opGen2); err != nil {
		t.Fatalf("gen-2 HandleTaskDispatch: %v", err)
	}
	select {
	case <-rig.workerLS.startedCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for gen-2 StartCascade")
	}
	if got := rig.workerLS.startCount(); got != 2 {
		t.Fatalf("expected StartCascade=2 after gen=2 dispatch, got %d", got)
	}
}

// Scenario 7: LS error (StartCascade / SendUserCascadeMessage failure) returns
// nex.WorkFailedSafely OpWorkReport promptly instead of hanging (and fails closed for verifier).
func TestInboundRunnerLSErrorReportsFailedSafely(t *testing.T) {
	t.Run("worker_start_cascade_error", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		rig := setupThreePeerInboundRig(t, schema.PermissionPolicyBoundedResearch, schema.PermissionPolicyBoundedResearch)
		rig.workerLS.startErr = errors.New("boom: start cascade unavailable")

		const coordConv = "conv-err-start"
		snap, err := rig.parentMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
			Title: "LS Start Error", GoalPurpose: "Verify WorkFailedSafely on StartCascade error", CoordinatorConvID: coordConv,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rig.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "rem-worker",
			Role: swarm.RoleWorker, Transport: swarm.TransportComlink, ComlinkPeer: "worker-host", Model: "neon-high",
			Brief: "Trigger StartCascade error",
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := rig.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "rem-verifier",
			Role: swarm.RoleVerifier, Transport: swarm.TransportComlink, ComlinkPeer: "verifier-host", Model: "opus-high",
			Brief: "Verify failed report",
		}); err != nil {
			t.Fatal(err)
		}
		rig.waitCircuitsOnline(t)

		if _, err := rig.parentMgr.CreateTask(swarm.CreateTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "err_start_task",
			Purpose: "trigger StartCascade failure", Witnesses: []string{"rem-verifier"},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := rig.parentMgr.ClaimTask(swarm.ClaimTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "err_start_task",
			Assignee: "rem-worker", Witnesses: []string{"rem-verifier"},
		}); err != nil {
			t.Fatal(err)
		}

		waitUntil(t, 5*time.Second, "parent receives WorkFailedSafely on StartCascade error", func() bool {
			cur, ok := rig.parentMgr.GetSwarm(snap.SwarmID)
			if !ok || cur.Tasks["err_start_task"] == nil {
				return false
			}
			st := cur.Tasks["err_start_task"].Status
			return (st == swarm.TaskStatusReported || st == swarm.TaskStatusReviewed) &&
				cur.Tasks["err_start_task"].ReportOutcome == nex.WorkFailedSafely
		})
	})

	t.Run("worker_send_message_error_and_verifier_error", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		rig := setupThreePeerInboundRig(t, schema.PermissionPolicyBoundedResearch, schema.PermissionPolicyBoundedResearch)
		rig.workerLS.sendErr = errors.New("boom: send user message rejected")
		rig.verifierLS.sendErr = errors.New("boom: verifier send user message rejected")

		const coordConv = "conv-err-send"
		snap, err := rig.parentMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
			Title: "LS Send Error", GoalPurpose: "Verify WorkFailedSafely on SendUserCascadeMessage error", CoordinatorConvID: coordConv,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rig.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "rem-worker",
			Role: swarm.RoleWorker, Transport: swarm.TransportComlink, ComlinkPeer: "worker-host", Model: "neon-high",
			Brief: "Trigger SendUserCascadeMessage error",
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := rig.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "rem-verifier",
			Role: swarm.RoleVerifier, Transport: swarm.TransportComlink, ComlinkPeer: "verifier-host", Model: "opus-high",
			Brief: "Trigger verifier SendUserCascadeMessage error",
		}); err != nil {
			t.Fatal(err)
		}
		rig.waitCircuitsOnline(t)

		if _, err := rig.parentMgr.CreateTask(swarm.CreateTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "err_send_task",
			Purpose: "trigger SendUserCascadeMessage failure", Witnesses: []string{"rem-verifier"},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := rig.parentMgr.ClaimTask(swarm.ClaimTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "err_send_task",
			Assignee: "rem-worker", Witnesses: []string{"rem-verifier"},
		}); err != nil {
			t.Fatal(err)
		}

		waitUntil(t, 5*time.Second, "parent receives WorkFailedSafely and fail-closed verifier dissent", func() bool {
			cur, ok := rig.parentMgr.GetSwarm(snap.SwarmID)
			if !ok || cur.Tasks["err_send_task"] == nil {
				return false
			}
			task := cur.Tasks["err_send_task"]
			return task.ReportOutcome == nex.WorkFailedSafely &&
				len(task.Reviews) == 1 && task.Reviews[0].Dissent
		})
	})
}

// Scenario 8: Custom OnInboundTaskDispatch / OnInboundReviewRequest overrides take
// precedence over the default runner (even when LS is non-nil).
func TestInboundRunnerCustomHookOverridesPrecedence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	dir := t.TempDir()
	mockLS := newInboundRunnerMockLS("override")
	mgr, err := swarm.NewManager(mockLS, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	selfNum := "worker00" + strings.Repeat("w", 120)
	parentNum := "parent00" + strings.Repeat("p", 120)
	parentID, _ := nex.NewIdentity()
	parentPub, _ := parentID.Public()

	ep := startDuplexEndpoint(t, selfNum, []Contact{{Name: "parent", Number: parentNum, CommunicationApproved: true}})
	br := StartWithClientOptions(ctx, ep.client, nil, "", mgr, FederationOptions{
		DataDir:           dir,
		SelfNumber:        selfNum,
		AllowedParentsRaw: fmt.Sprintf("%s=%s", parentNum, parentPub.ID()),
	})
	defer br.Close()

	var taskHookCalled atomic.Int32
	var revHookCalled atomic.Int32
	dh, err := AttachInboundDaemonHandler(br, mgr, InboundDaemonOptions{
		DataDir:                dir,
		LS:                     mockLS,
		CompletionPollInterval: -1,
		OnInboundTaskDispatch: func(_ context.Context, _ InboundMessageContext, op remoteOpMessage) error {
			taskHookCalled.Add(1)
			if op.TaskName != "custom_t" {
				return fmt.Errorf("unexpected task %q", op.TaskName)
			}
			return nil
		},
		OnInboundReviewRequest: func(_ context.Context, _ InboundMessageContext, op remoteOpMessage) error {
			revHookCalled.Add(1)
			if op.TaskName != "custom_t" {
				return fmt.Errorf("unexpected review task %q", op.TaskName)
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer dh.Close()

	meta := InboundMessageContext{
		PeerNumber:   parentNum,
		PeerPubID:    parentPub.ID(),
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "override-1",
	}
	if err := dh.HandleTaskDispatch(ctx, meta, remoteOpMessage{
		NectereOp: OpTaskDispatch, SwarmID: "sw-ovr", MemberName: "w1", TaskName: "custom_t", Generation: 1,
	}); err != nil {
		t.Fatalf("HandleTaskDispatch override: %v", err)
	}
	if err := dh.HandleReviewRequest(ctx, meta, remoteOpMessage{
		NectereOp: OpReviewRequest, SwarmID: "sw-ovr", MemberName: "v1", TaskName: "custom_t", Generation: 1,
	}); err != nil {
		t.Fatalf("HandleReviewRequest override: %v", err)
	}

	if taskHookCalled.Load() != 1 || revHookCalled.Load() != 1 {
		t.Fatalf("expected custom overrides called once each, got task=%d review=%d",
			taskHookCalled.Load(), revHookCalled.Load())
	}
	if mockLS.startCount() != 0 {
		t.Fatalf("expected 0 LS StartCascade calls when custom overrides set, got %d", mockLS.startCount())
	}
}

// Scenario 9: Graceful Close() cancels in-flight remote execution cleanly without
// goroutine leak, race, or spurious WorkFailedSafely transmission.
func TestInboundRunnerCloseCancelsInFlightExecution(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	rig := setupThreePeerInboundRig(t, schema.PermissionPolicyBoundedResearch, schema.PermissionPolicyBoundedResearch)
	rig.workerLS.blockUntilCancel = true

	// Establish a live circuit so any spurious WorkFailedSafely would actually show up on parent wire.
	const coordConv = "conv-close-coord"
	snap, err := rig.parentMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title: "Close Cancellation", GoalPurpose: "Verify graceful Close()", CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rig.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "rem-worker",
		Role: swarm.RoleWorker, Transport: swarm.TransportComlink, ComlinkPeer: "worker-host", Model: "neon-high",
		Brief: "Hold active cascade until Close()",
	}); err != nil {
		t.Fatal(err)
	}
	rig.waitPeerOnline(t, rig.workerNum, rig.workerBridge)

	baselineGoroutines := runtime.NumGoroutine()

	if _, err := rig.parentMgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "cancel_task",
		Purpose: "block in WaitForConversationFullyIdle until Close",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := rig.parentMgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "cancel_task",
		Assignee: "rem-worker",
	}); err != nil {
		t.Fatal(err)
	}

	var activeCID string
	select {
	case activeCID = <-rig.workerLS.waitEnterCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for worker execution to enter WaitForConversationFullyIdle")
	}

	closeDone := make(chan struct{})
	go func() {
		rig.workerHandler.Close()
		close(closeDone)
	}()

	select {
	case <-closeDone:
	case <-time.After(5 * time.Second):
		t.Fatal("workerHandler.Close() hung while cancelling in-flight remote execution")
	}

	select {
	case <-rig.workerLS.waitExitCh:
	case <-time.After(2 * time.Second):
		t.Fatal("WaitForConversationFullyIdle goroutine did not exit after Close()")
	}

	cancels := rig.workerLS.cancelList()
	if len(cancels) != 1 || cancels[0] != activeCID {
		t.Fatalf("expected CancelCascadeInvocation(%q), got %v", activeCID, cancels)
	}

	rig.workerHandler.mu.Lock()
	inFlight := len(rig.workerHandler.inFlightExecs)
	active := len(rig.workerHandler.activeCascades)
	rig.workerHandler.mu.Unlock()
	if inFlight != 0 || active != 0 {
		t.Fatalf("expected 0 inFlightExecs and 0 activeCascades after Close(), got inFlight=%d active=%d", inFlight, active)
	}

	if wr := rig.countWireOps(rig.workerNum, rig.parentNum, OpWorkReport); wr != 0 {
		t.Fatalf("expected 0 spurious OpWorkReport frames during Close(), got %d", wr)
	}

	waitUntil(t, 2*time.Second, "goroutines return to pre-execution baseline after Close()", func() bool {
		return runtime.NumGoroutine() <= baselineGoroutines
	})
}
