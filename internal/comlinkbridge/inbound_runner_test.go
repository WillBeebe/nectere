package comlinkbridge

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"runtime"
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

// wireDuplexMesh connects N duplexBridgeEndpoints into an in-memory Comlink mesh.
func wireDuplexMesh(onSayTap func(fromPeer, toPeer, text string), eps ...*duplexBridgeEndpoint) {
	var observer wireObserver
	byNum := make(map[string]*duplexBridgeEndpoint, len(eps))
	for _, ep := range eps {
		byNum[ep.selfNumber] = ep
	}
	for _, src := range eps {
		src.onRing = func(fromPeer, toPeer, callID string) {
			if dst := byNum[toPeer]; dst != nil {
				dst.mu.Lock()
				dst.calls[callID], dst.peerCalls[fromPeer] = fromPeer, callID
				dst.mu.Unlock()
				dst.emit(Event{Type: "ring", Call: callID, From: fromPeer})
			}
		}
		src.onAnswer = func(fromPeer, callID string) {
			src.mu.Lock()
			to := src.calls[callID]
			src.mu.Unlock()
			if dst := byNum[to]; dst != nil {
				dst.emit(Event{Type: "answer", Call: callID, From: fromPeer})
			}
		}
		src.onSay = func(fromPeer, callID, text string) {
			src.mu.Lock()
			to := src.calls[callID]
			src.mu.Unlock()
			if onSayTap != nil {
				if op := observer.decode(fromPeer, to, callID, text); op != "" {
					onSayTap(fromPeer, to, op)
				}
			}
			if dst := byNum[to]; dst != nil {
				dst.emit(Event{Type: "say", Call: callID, From: fromPeer, Text: text})
			}
		}
		src.onHangup = func(fromPeer, callID string) {
			src.mu.Lock()
			to := src.calls[callID]
			src.mu.Unlock()
			if dst := byNum[to]; dst != nil {
				dst.emit(Event{Type: "hangup", Call: callID, From: fromPeer})
			}
		}
	}
}

type recordedPermDecision struct {
	CascadeID, TrajectoryID string
	StepIndex               uint32
	Allow                   bool
	Scope, DenyInstruction  string
}

type recordedQuestionAnswer struct {
	CascadeID, TrajectoryID string
	StepIndex               uint32
	Responses               []lsclient.AskQuestionEntry
}

type mockCascadeState struct {
	startParams             lsclient.StartCascadeParams
	sendParams              lsclient.SendMessageParams
	status                  string
	lastReply, lastError    string
	waitingSteps            []lsclient.WaitingStep
	idleReady, blockCh      chan struct{}
	idleClosed, blockClosed bool
}

// inboundRunnerMockLS is a deterministic, race-safe lsclient.API + TokenUsageProvider double.
type inboundRunnerMockLS struct {
	mu               sync.Mutex
	prefix           string
	seq              int
	startErr         error
	sendErr          error
	waitErr          error
	blockUntilCancel bool
	pendingPermSpec  map[string]any
	pendingQuestions []lsclient.AskQuestionEntry
	tokenUsage       *lsclient.TokenUsage
	replyFn          func(cascadeID string, start lsclient.StartCascadeParams, send lsclient.SendMessageParams) string
	cascades         map[string]*mockCascadeState
	starts           []lsclient.StartCascadeParams
	sends            []lsclient.SendMessageParams
	perms            []recordedPermDecision
	questions        []recordedQuestionAnswer
	cancels          []string
	startedCh        chan string
	sentCh           chan string
	waitEnterCh      chan string
	waitExitCh       chan string
	permCh           chan recordedPermDecision
	cancelCh         chan string
}

func newInboundRunnerMockLS(prefix string) *inboundRunnerMockLS {
	return &inboundRunnerMockLS{
		prefix: prefix, cascades: map[string]*mockCascadeState{},
		startedCh: make(chan string, 32), sentCh: make(chan string, 32),
		waitEnterCh: make(chan string, 32), waitExitCh: make(chan string, 32),
		permCh: make(chan recordedPermDecision, 32), cancelCh: make(chan string, 32),
	}
}

func (m *inboundRunnerMockLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	return []lsclient.ModelInfo{{Label: "Gemini Pro", ModelEnum: "MODEL_GEMINI_PRO", IsDefault: true}, {Label: "Claude Opus (High)", ModelEnum: "MODEL_CLAUDE_OPUS_HIGH"}}, nil
}
func (m *inboundRunnerMockLS) ResolveModel(_ context.Context, q string) (lsclient.ResolvedModel, error) {
	if cEnum, cLabel, _, _, ok := swarm.CanonicalModelSpec(q); ok {
		return lsclient.ResolvedModel{Enum: cEnum, Label: cLabel}, nil
	}
	return lsclient.ResolvedModel{Enum: q, Label: q}, nil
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
	st := &mockCascadeState{startParams: params, status: "CORTEX_STEP_STATUS_RUNNING"}
	if m.blockUntilCancel {
		st.blockCh = make(chan struct{})
	}
	m.cascades[cid] = st
	m.starts = append(m.starts, params)
	m.mu.Unlock()
	trySend(m.startedCh, cid)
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
	if st := m.cascades[params.CascadeID]; st != nil {
		st.sendParams = params
		switch {
		case m.pendingPermSpec != nil:
			st.status, st.idleReady = "CORTEX_STEP_STATUS_WAITING", make(chan struct{})
			st.waitingSteps = []lsclient.WaitingStep{{ConversationID: params.CascadeID, TrajectoryID: "traj-" + params.CascadeID, StepIndex: 1, StepType: "CORTEX_STEP_TYPE_RUN_COMMAND", Kind: "permission", PermissionSpec: maps.Clone(m.pendingPermSpec)}}
		case len(m.pendingQuestions) > 0:
			st.status, st.idleReady = "CORTEX_STEP_STATUS_WAITING", make(chan struct{})
			st.waitingSteps = []lsclient.WaitingStep{{ConversationID: params.CascadeID, TrajectoryID: "traj-" + params.CascadeID, StepIndex: 2, StepType: "CORTEX_STEP_TYPE_ASK_USER", Kind: "ask_question", Questions: slices.Clone(m.pendingQuestions)}}
		case !m.blockUntilCancel:
			st.status = "CORTEX_STEP_STATUS_DONE"
		}
		if m.replyFn != nil {
			st.lastReply = m.replyFn(params.CascadeID, st.startParams, params)
		} else {
			st.lastReply = "completed"
		}
	}
	m.mu.Unlock()
	trySend(m.sentCh, params.CascadeID)
	return nil
}
func (m *inboundRunnerMockLS) WaitForConversationFullyIdle(ctx context.Context, cascadeID string, _ bool) (bool, error) {
	m.mu.Lock()
	waitErr, st := m.waitErr, m.cascades[cascadeID]
	var idleReady, blockCh chan struct{}
	if st != nil {
		idleReady, blockCh = st.idleReady, st.blockCh
	}
	m.mu.Unlock()
	trySend(m.waitEnterCh, cascadeID)
	defer func() { trySend(m.waitExitCh, cascadeID) }()
	if waitErr != nil {
		return false, waitErr
	}
	waitCh := blockCh
	if waitCh == nil {
		waitCh = idleReady
	}
	if waitCh != nil {
		select {
		case <-waitCh:
			if blockCh != nil {
				return false, ctx.Err()
			}
			return false, nil
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	return false, nil
}
func (m *inboundRunnerMockLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]lsclient.TrajectorySummary, len(m.cascades))
	for cid, st := range m.cascades {
		out[cid] = lsclient.TrajectorySummary{CascadeID: cid, TrajectoryID: "traj-" + cid, Status: st.status, WaitingSteps: slices.Clone(st.waitingSteps)}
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
	return &lsclient.TrajectorySnapshot{CascadeID: cascadeID, TrajectoryID: "traj-" + cascadeID, Status: st.status, LastReply: st.lastReply, LastError: st.lastError, WaitingSteps: slices.Clone(st.waitingSteps)}, nil
}
func (m *inboundRunnerMockLS) closeIdleLocked(st *mockCascadeState) {
	if st == nil {
		return
	}
	st.waitingSteps, st.status = nil, "CORTEX_STEP_STATUS_DONE"
	if st.idleReady != nil && !st.idleClosed {
		st.idleClosed = true
		close(st.idleReady)
	}
}
func (m *inboundRunnerMockLS) HandleAskQuestion(_ context.Context, cid, tid string, step uint32, resp []lsclient.AskQuestionEntry) error {
	m.mu.Lock()
	m.questions = append(m.questions, recordedQuestionAnswer{cid, tid, step, slices.Clone(resp)})
	m.closeIdleLocked(m.cascades[cid])
	m.mu.Unlock()
	return nil
}
func (m *inboundRunnerMockLS) HandlePermission(_ context.Context, cid, tid string, step uint32, allow bool, scope, deny string) error {
	rec := recordedPermDecision{cid, tid, step, allow, scope, deny}
	m.mu.Lock()
	m.perms = append(m.perms, rec)
	m.closeIdleLocked(m.cascades[cid])
	m.mu.Unlock()
	trySend(m.permCh, rec)
	return nil
}
func (m *inboundRunnerMockLS) CancelCascadeInvocation(_ context.Context, cid string, _ bool) error {
	m.mu.Lock()
	m.cancels = append(m.cancels, cid)
	if st := m.cascades[cid]; st != nil && st.blockCh != nil && !st.blockClosed {
		st.blockClosed = true
		close(st.blockCh)
	}
	m.mu.Unlock()
	trySend(m.cancelCh, cid)
	return nil
}
func (m *inboundRunnerMockLS) GetCascadeTokenUsage(context.Context, string) (*lsclient.TokenUsage, error) {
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
	return slices.Clone(m.sends)
}
func (m *inboundRunnerMockLS) permDecisions() []recordedPermDecision {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.perms)
}
func (m *inboundRunnerMockLS) cancelList() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.cancels)
}

type threePeerTestRig struct {
	parentNum, workerNum, verNum      string
	parentPub                         nex.Public
	parentMgr, workerMgr, verifierMgr *swarm.Manager
	parentEP, workerEP, verifierEP    *duplexBridgeEndpoint
	parentBridge, workerBridge        *Bridge
	verifierBridge                    *Bridge
	parentHandler, workerHandler      *InboundDaemonHandler
	verifierHandler                   *InboundDaemonHandler
	workerLS, verifierLS              *inboundRunnerMockLS
	wireMu                            sync.Mutex
	wireFrames                        []struct{ from, to, text string }
}

func setupThreePeerInboundRig(t *testing.T, workerPolicy, verifierPolicy string) *threePeerTestRig {
	t.Helper()
	rig := &threePeerTestRig{
		parentNum: testPeerNum("parent00", "a"), workerNum: testPeerNum("worker00", "b"), verNum: testPeerNum("verif000", "c"),
		workerLS: newInboundRunnerMockLS("worker"), verifierLS: newInboundRunnerMockLS("verifier"),
	}
	parentDir, workerDir, verDir := t.TempDir(), t.TempDir(), t.TempDir()
	_, rig.parentMgr = newDaemonMgr(t, "parent")
	var err error
	rig.workerMgr, err = swarm.NewManager(rig.workerLS, workerDir, workerDir, nil)
	must(t, err)
	t.Cleanup(rig.workerMgr.Close)
	rig.verifierMgr, err = swarm.NewManager(rig.verifierLS, verDir, verDir, nil)
	must(t, err)
	t.Cleanup(rig.verifierMgr.Close)

	parentID, parentPub := mustID(t)
	rig.parentPub = parentPub
	workerID, _ := mustID(t)
	verID, _ := mustID(t)

	rig.parentEP = startDuplexEndpoint(t, rig.parentNum, peerContacts("worker-host", rig.workerNum, "verifier-host", rig.verNum))
	rig.workerEP = startDuplexEndpoint(t, rig.workerNum, peerContacts("parent-host", rig.parentNum))
	rig.verifierEP = startDuplexEndpoint(t, rig.verNum, peerContacts("parent-host", rig.parentNum))
	wireDuplexMesh(func(from, to, text string) {
		rig.wireMu.Lock()
		rig.wireFrames = append(rig.wireFrames, struct{ from, to, text string }{from, to, text})
		rig.wireMu.Unlock()
	}, rig.parentEP, rig.workerEP, rig.verifierEP)

	allowed := fmt.Sprintf("%s=%s", rig.parentNum, rig.parentPub.ID())
	rig.parentBridge = startTestBridge(t, rig.parentEP.client, nil, "", rig.parentMgr, FederationOptions{DataDir: parentDir, SelfNumber: rig.parentNum, DaemonIdentity: &parentID})
	rig.workerBridge = startTestBridge(t, rig.workerEP.client, nil, "", rig.workerMgr, FederationOptions{DataDir: workerDir, SelfNumber: rig.workerNum, DaemonIdentity: &workerID, AllowedParentsRaw: allowed})
	rig.verifierBridge = startTestBridge(t, rig.verifierEP.client, nil, "", rig.verifierMgr, FederationOptions{DataDir: verDir, SelfNumber: rig.verNum, DaemonIdentity: &verID, AllowedParentsRaw: allowed})

	attach := func(br *Bridge, mgr *swarm.Manager, dir string, ls lsclient.API, pol string) *InboundDaemonHandler {
		h, err := AttachInboundDaemonHandler(br, mgr, InboundDaemonOptions{DataDir: dir, LS: ls, PermissionPolicy: pol, TaskTimeout: 10 * time.Second, WaitPollInterval: 5 * time.Millisecond, CompletionPollInterval: -1})
		must(t, err)
		t.Cleanup(h.Close)
		return h
	}
	rig.parentHandler = attach(rig.parentBridge, rig.parentMgr, parentDir, nil, "")
	rig.workerHandler = attach(rig.workerBridge, rig.workerMgr, workerDir, rig.workerLS, workerPolicy)
	rig.verifierHandler = attach(rig.verifierBridge, rig.verifierMgr, verDir, rig.verifierLS, verifierPolicy)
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

func (r *threePeerTestRig) initAndClaimE2E(t *testing.T, ctx context.Context, coord, title, purpose, taskName, ac, dissentPolicy string, autoSettle, withVerifier bool) *swarm.SwarmSnapshot {
	t.Helper()
	req := swarm.InitSwarmRequest{Title: title, GoalPurpose: purpose, CoordinatorConvID: coord, AutoSettle: autoSettle}
	if autoSettle {
		req.PermissionPolicy, req.Budget = schema.PermissionPolicyYOLO, &swarm.TreeBudget{MaxTokens: 100_000}
	}
	snap, err := r.parentMgr.InitSwarm(ctx, req)
	must(t, err)
	rw, err := r.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coord, Name: "rem-worker", Role: swarm.RoleWorker, Transport: swarm.TransportComlink, ComlinkPeer: "worker-host", Model: "pro-next", Brief: purpose})
	check(t, err == nil && rw.Transport == swarm.TransportComlink, "SpawnMember(rem-worker): %+v err=%v", rw, err)
	var witnesses []string
	if withVerifier {
		rv, err := r.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coord, Name: "rem-verifier", Role: swarm.RoleVerifier, Transport: swarm.TransportComlink, ComlinkPeer: "verifier-host", Model: "opus-high", Brief: purpose})
		check(t, err == nil && rv.Transport == swarm.TransportComlink, "SpawnMember(rem-verifier): %+v err=%v", rv, err)
		witnesses = []string{"rem-verifier"}
		r.waitCircuitsOnline(t)
	} else {
		r.waitPeerOnline(t, r.workerNum, r.workerBridge)
	}
	_, err = r.parentMgr.CreateTask(swarm.CreateTaskRequest{SwarmID: snap.SwarmID, CallerConvID: coord, Name: taskName, Purpose: purpose, AcceptanceCriteria: ac, Outputs: []string{"output"}, Witnesses: witnesses, DissentPolicy: dissentPolicy})
	must(t, err)
	_, err = r.parentMgr.ClaimTask(swarm.ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: coord, TaskName: taskName, Assignee: "rem-worker", Witnesses: witnesses})
	must(t, err)
	return snap
}

// Scenario 1: End-to-end 3 linked Bridge instances with AutoSettle, HandlePermission, ExecutionAttestation, and TokenUsage.
func TestInboundRunnerEndToEndAutoSettle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	rig := setupThreePeerInboundRig(t, schema.PermissionPolicyYOLO, schema.PermissionPolicyYOLO)
	rig.workerLS.pendingPermSpec = map[string]any{"tool": "run_command", "command": "go test ./internal/comlinkbridge"}
	rig.workerLS.tokenUsage = &lsclient.TokenUsage{InputTokens: 1100, OutputTokens: 450, ThinkingTokens: 150, ModelCalls: 2}
	rig.workerLS.replyFn = func(string, lsclient.StartCascadeParams, lsclient.SendMessageParams) string {
		return `{"summary": "Built remote deliverable cleanly", "outcome": "completed", "content": "verified-remote-artifact-v1"}`
	}
	rig.verifierLS.replyFn = func(string, lsclient.StartCascadeParams, lsclient.SendMessageParams) string {
		return `{"dissent": false, "assessment": "Independently verified SHA-256 and all acceptance criteria."}`
	}

	snap := rig.initAndClaimE2E(t, ctx, "conv-parent-coord", "Inbound Runner E2E", "Run remote worker and verifier", "e2e_task", "Exact artifact content and green check", "block_fast", true, true)
	waitUntil(t, 10*time.Second, "e2e_task auto-settled to TaskStatusAccepted", func() bool {
		cur, ok := rig.parentMgr.GetSwarm(snap.SwarmID)
		return ok && cur.Tasks["e2e_task"] != nil && cur.Tasks["e2e_task"].Status == swarm.TaskStatusAccepted
	})

	check(t, rig.workerLS.startCount() == 1 && rig.verifierLS.startCount() == 1, "unexpected start counts: w=%d v=%d", rig.workerLS.startCount(), rig.verifierLS.startCount())
	perms := rig.workerLS.permDecisions()
	check(t, len(perms) == 1 && perms[0].Allow, "expected 1 allowed worker HandlePermission, got %+v", perms)
	verSends := rig.verifierLS.sendParamsList()
	check(t, len(verSends) == 1 && strings.Contains(verSends[0].Prompt, "verified-remote-artifact-v1") && strings.Contains(verSends[0].Prompt, "Exact artifact content and green check"), "verifier prompt mismatch: %+v", verSends)

	proofs, err := rig.parentMgr.VerifySwarmProofs(snap.SwarmID, false)
	check(t, err == nil && proofs.AllVerified && len(proofs.Items) >= 1, "VerifySwarmProofs failed: %+v err=%v", proofs, err)
	atts := proofs.Items[0].Attestations
	check(t, atts["worker"] != nil && atts["worker"].ProviderFamily == "google" && atts["worker"].ModelID != "", "bad worker attestation: %+v", atts["worker"])
	cur, ok := rig.parentMgr.GetSwarm(snap.SwarmID)
	check(t, ok && cur.Members["rem-verifier"] != nil && cur.Members["rem-verifier"].PublicID != "", "missing rem-verifier member")
	wKey := "witness:" + cur.Members["rem-verifier"].PublicID
	check(t, atts[wKey] != nil && atts[wKey].ProviderFamily == "anthropic", "bad witness proof attestation (%s): %+v", wKey, atts)
	revs := cur.Tasks["e2e_task"].Reviews
	check(t, len(revs) == 1 && revs[0].Attestation != nil && revs[0].Attestation.ProviderFamily == "anthropic" && revs[0].Attestation.ModelID != "", "bad witness review attestation: %+v", revs)

	waitUntil(t, 3*time.Second, "parent TreeBudget records forwarded remote TokenUsage", func() bool {
		tree, tErr := rig.parentMgr.BuildSwarmTreeSummary(snap.SwarmID)
		return tErr == nil && tree != nil && tree.Budget != nil && tree.Budget.UsedTokens >= 1700
	})
}

// Scenario 2: Large (>60 KiB) worker deliverable triggers chunked SendTransfer and DispatchRemoteReview.
func TestInboundRunnerLargeDeliverableChunkedTransfer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	rig := setupThreePeerInboundRig(t, schema.PermissionPolicyYOLO, schema.PermissionPolicyBoundedResearch)
	largePayload := strings.Repeat("CHUNKED-DATA-LINE-0123456789ABCDEF\n", 1999) + "CHUNKED-DATA-END"
	check(t, len(largePayload) > 60*1024, "test payload too small: %d", len(largePayload))
	expectedSum := sha256.Sum256([]byte(largePayload))
	expectedHex := hex.EncodeToString(expectedSum[:])

	rig.workerLS.replyFn = func(string, lsclient.StartCascadeParams, lsclient.SendMessageParams) string {
		b, _ := json.Marshal(map[string]string{"summary": "Large 70KB artifact", "outcome": string(nex.WorkCompleted), "content": largePayload})
		return string(b)
	}
	rig.verifierLS.replyFn = func(_ string, _ lsclient.StartCascadeParams, send lsclient.SendMessageParams) string {
		if !strings.Contains(send.Prompt, largePayload) || !strings.Contains(send.Prompt, expectedHex) {
			return `{"dissent": true, "assessment": "truncated or checksum mismatch in prompt"}`
		}
		return `{"dissent": false, "assessment": "Verified full 70KB SHA-256 reassembled artifact."}`
	}

	snap := rig.initAndClaimE2E(t, ctx, "conv-chunk-coord", "Large Chunked Comlink", "Produce >60KiB artifact", "chunk_task", "Full un-truncated payload with matching SHA-256", "", true, true)
	waitUntil(t, 10*time.Second, "chunk_task auto-settled to TaskStatusAccepted", func() bool {
		cur, ok := rig.parentMgr.GetSwarm(snap.SwarmID)
		return ok && cur.Tasks["chunk_task"] != nil && cur.Tasks["chunk_task"].Status == swarm.TaskStatusAccepted
	})
	check(t, rig.countWireOps(rig.workerNum, rig.parentNum, OpArtifactChunk) >= 2, "expected >=2 worker->parent chunks")
	check(t, rig.countWireOps(rig.parentNum, rig.verNum, OpArtifactChunk) >= 2, "expected >=2 parent->verifier chunks")
	cur, _ := rig.parentMgr.GetSwarm(snap.SwarmID)
	artRef := cur.Tasks["chunk_task"].Artifacts["output"]
	check(t, artRef.Digest == expectedHex && artRef.Size == uint64(len(largePayload)), "artifact mismatch: got (%s,%d) want (%s,%d)", artRef.Digest, artRef.Size, expectedHex, len(largePayload))
}

// Scenario 3: Fail-closed review JSON parsing.
func TestInboundRunnerFailClosedReviewParsing(t *testing.T) {
	for _, tc := range []struct {
		name, reply, wantAssessSub string
		wantDissent                bool
	}{
		{"empty_reply", "   \n\t  ", "", true},
		{"plain_text_approval_fails_closed", "Looks great to me! Approved.", "", true},
		{"malformed_json_fails_closed", `{"dissent": false, "assessment": "unterminated`, "", true},
		{"missing_dissent_field_fails_closed", `{"assessment": "All good"}`, "", true},
		{"null_dissent_fails_closed", `{"dissent": null, "assessment": "All good"}`, "", true},
		{"string_dissent_fails_closed", `{"dissent": "false", "assessment": "All good"}`, "", true},
		{"quoted_approve_example_then_dissent_true", "A reply like ```json\n{\"dissent\": false, \"assessment\": \"ok\"}\n``` would pass, but criterion 3 fails.\n```json\n{\"dissent\": true, \"assessment\": \"criterion 3 fails\"}\n```", "criterion 3 fails", true},
		{"dissent_true_then_dissent_false", "```json\n{\"dissent\": true, \"assessment\": \"first defect\"}\n```\n```json\n{\"dissent\": false, \"assessment\": \"later\"}\n```", "first defect", true},
		{"approve_fence_plus_malformed_second_fence", "```json\n{\"dissent\": false, \"assessment\": \"ok\"}\n```\n```json\n{\"dissent\": \n```", "", true},
		{"approve_fence_plus_unclosed_trailing_fence", "```json\n{\"dissent\": false, \"assessment\": \"ok\"}\n```\n```json\n{\"dissent\": true}", "", true},
		{"approve_fence_plus_trailing_inline_dissent", "```json\n{\"dissent\": false, \"assessment\": \"ok\"}\n```\nNote: {\"dissent\": true, \"assessment\": \"inline failure\"}", "inline failure", true},
		{"approve_fence_plus_missing_dissent_object", "```json\n{\"dissent\": false, \"assessment\": \"ok\"}\n```\n{\"assessment\": \"extra\"}", "", true},
		{"valid_standalone_approve_json", `{"dissent": false, "assessment": "All 9 criteria verified."}`, "All 9 criteria verified.", false},
		{"valid_fenced_approve_json", "Here is my verdict:\n```json\n{\"dissent\": false, \"assessment\": \"Clean verification.\"}\n```", "Clean verification.", false},
		{"raw_newline_and_tab_in_assessment", "{\"dissent\": false, \"assessment\": \"VERIFY-RECEIPT name=r5_c220k_009\tobserved_bytes=225280\nAll checks passed.\"}", "VERIFY-RECEIPT name=r5_c220k_009\tobserved_bytes=225280", false},
		{"unescaped_quotes_and_stray_backslash_in_assessment", `{"dissent": false, "assessment": "VERIFY-RECEIPT matched "row_1" under dir\_a\shard and \u0041 plus \"escaped\"."}`, `matched "row_1" under dir\_a\shard and A plus "escaped".`, false},
		{"assessment_first_with_unescaped_quotes", `{"assessment": "Checked "alpha" ok.", "dissent": false}`, `Checked "alpha" ok.`, false},
		{"fenced_json_with_unescaped_quotes_and_raw_newline", "Verdict:\n```json\n{\"dissent\": false, \"assessment\": \"Quoted \"ok\" and \"raw\" line1\nline2\"}\n```", "line2", false},
		{"dissent_true_with_unescaped_quotes_preserves_assessment", `{"dissent": true, "assessment": "Mismatch on "field_x" in output."}`, `Mismatch on "field_x" in output.`, true},
		{"escaped_closing_quote_fails_closed", `{"dissent": false, "assessment": "trailing escape \"}`, "unparseable verifier response", true},
		{"two_objects_cannot_bridge_across_extra_object", `{"dissent": false, "assessment": "ok"} garbage {"other": "x"}`, "", true},
		{"embedded_dissent_key_in_malformed_assessment_fails_closed", `{"dissent": false, "assessment": "saw "dissent": true in raw text"}`, "unparseable verifier response", true},
		{"string_dissent_with_unescaped_quotes_fails_closed", `{"dissent": "false", "assessment": "has "quote""}`, "unparseable verifier response", true},
		{"truncated_with_unescaped_quotes_fails_closed", `{"dissent": false, "assessment": "has "quote"`, "unparseable verifier response", true},
		{"missing_dissent_with_unescaped_quotes_fails_closed", `{"assessment": "has "quote""}`, "unparseable verifier response", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dissent, assessment := parseReviewVerdictReply(tc.reply)
			check(t, dissent == tc.wantDissent, "got dissent=%v (assessment=%q), want %v", dissent, assessment, tc.wantDissent)
			check(t, tc.wantAssessSub == "" || strings.Contains(assessment, tc.wantAssessSub), "assessment %q missing %q", assessment, tc.wantAssessSub)
		})
	}

	t.Run("integration_plain_text_review_dissents", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		rig := setupThreePeerInboundRig(t, schema.PermissionPolicyYOLO, schema.PermissionPolicyBoundedResearch)
		rig.workerLS.replyFn = func(string, lsclient.StartCascadeParams, lsclient.SendMessageParams) string { return "worker output" }
		rig.verifierLS.replyFn = func(string, lsclient.StartCascadeParams, lsclient.SendMessageParams) string {
			return "LGTM! Approved without JSON."
		}

		snap := rig.initAndClaimE2E(t, ctx, "conv-failclosed-coord", "FailClosed Review", "Ensure non-JSON review dissents", "fc_task", "", "", true, true)
		waitUntil(t, 10*time.Second, "fail-closed dissent recorded on parent task", func() bool {
			cur, ok := rig.parentMgr.GetSwarm(snap.SwarmID)
			return ok && cur.Tasks["fc_task"] != nil && slices.ContainsFunc(cur.Tasks["fc_task"].Reviews, func(r swarm.WitnessReviewRecord) bool { return r.Witness == "rem-verifier" && r.Dissent })
		})
		cur, _ := rig.parentMgr.GetSwarm(snap.SwarmID)
		check(t, cur.Tasks["fc_task"].Status != swarm.TaskStatusAccepted, "task must not be accepted on plain-text review")
	})
}

// Scenario 4: Permission policy clamping (unit + live HandlePermission enforcement).
func TestInboundRunnerPermissionPolicyClamping(t *testing.T) {
	for _, tc := range []struct {
		name, requested, host string
		readOnly, isVerifier  bool
		want                  string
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
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := clampInboundPermissionPolicy(tc.requested, tc.host, tc.readOnly, tc.isVerifier)
			check(t, got == tc.want, "got %q, want %q", got, tc.want)
		})
	}

	t.Run("live_handle_permission_clamping", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		rig := setupThreePeerInboundRig(t, schema.PermissionPolicyStrict, schema.PermissionPolicyYOLO)
		rig.workerLS.pendingPermSpec = map[string]any{"tool": "write_file", "path": "/tmp/out.txt"}
		rig.workerLS.replyFn = func(string, lsclient.StartCascadeParams, lsclient.SendMessageParams) string { return "done" }
		rig.verifierLS.pendingPermSpec = map[string]any{"tool": "run_command", "command": "rm -rf /"}
		rig.verifierLS.replyFn = func(string, lsclient.StartCascadeParams, lsclient.SendMessageParams) string {
			return `{"dissent": false, "assessment": "ok"}`
		}

		meta := InboundMessageContext{PeerNumber: rig.parentNum, PeerPubID: rig.parentPub.ID(), ProtoVersion: ComlinkProtoV2, MsgID: "msg-clamp-1"}
		must(t, rig.workerHandler.HandleTaskDispatch(ctx, meta, withTestDispatchGuide(remoteOpMessage{NectereOp: OpTaskDispatch, SwarmID: "sw-clamp", MemberName: "w1", TaskName: "t_strict", Generation: 1, PermissionPolicy: schema.PermissionPolicyYOLO}, false)))
		decW := mustRecv(t, rig.workerLS.permCh, 3*time.Second, "worker HandlePermission")
		check(t, !decW.Allow, "expected strict host to deny write_file, got %+v", decW)

		must(t, rig.verifierHandler.HandleReviewRequest(ctx, meta, withTestDispatchGuide(remoteOpMessage{NectereOp: OpReviewRequest, SwarmID: "sw-clamp", MemberName: "v1", TaskName: "t_strict", Generation: 1, PermissionPolicy: schema.PermissionPolicyYOLO, ArtifactPreview: "artifact"}, true)))
		decV := mustRecv(t, rig.verifierLS.permCh, 3*time.Second, "verifier HandlePermission")
		check(t, !decV.Allow, "expected clamped verifier to deny rm -rf, got %+v", decV)
	})
}

// Scenario 5: Unauthorized peer rejected with zero StartCascade calls.
func TestInboundRunnerUnauthorizedPeerRejected(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rig := setupThreePeerInboundRig(t, schema.PermissionPolicyBoundedResearch, schema.PermissionPolicyBoundedResearch)
	rogueNum := testPeerNum("rogue000", "r")
	_, otherPub := mustID(t)

	check(t, errors.Is(rig.workerHandler.HandleTaskDispatch(ctx, InboundMessageContext{PeerNumber: rogueNum, ProtoVersion: ComlinkProtoV2, MsgID: "rogue-task-1"}, remoteOpMessage{NectereOp: OpTaskDispatch, SwarmID: "sw-rogue", MemberName: "w1", TaskName: "t1", Generation: 1}), ErrPeerNotAllowed), "rogue task_dispatch")
	check(t, errors.Is(rig.verifierHandler.HandleReviewRequest(ctx, InboundMessageContext{PeerNumber: rogueNum, ProtoVersion: ComlinkProtoV2, MsgID: "rogue-rev-1"}, remoteOpMessage{NectereOp: OpReviewRequest, SwarmID: "sw-rogue", MemberName: "v1", TaskName: "t1", Generation: 1}), ErrPeerNotAllowed), "rogue review_request")
	check(t, errors.Is(rig.workerHandler.HandleTaskDispatch(ctx, InboundMessageContext{PeerNumber: rig.parentNum, PeerPubID: otherPub.ID(), ProtoVersion: ComlinkProtoV2, MsgID: "bad-key-task-1"}, remoteOpMessage{NectereOp: OpTaskDispatch, SwarmID: "sw-rogue", MemberName: "w1", TaskName: "t1", Generation: 1}), ErrPeerNotAllowed), "mismatched PeerPubID")
	check(t, rig.workerLS.startCount() == 0 && rig.verifierLS.startCount() == 0, "expected 0 StartCascade calls on unauthorized peers")
}

// Scenario 6: Duplicate (peer, swarm, member, task, generation) delivery deduplicates to 1 StartCascade.
func TestInboundRunnerDeduplication(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	rig := setupThreePeerInboundRig(t, schema.PermissionPolicyBoundedResearch, schema.PermissionPolicyBoundedResearch)
	rig.workerLS.blockUntilCancel = true
	rig.workerLS.replyFn = func(string, lsclient.StartCascadeParams, lsclient.SendMessageParams) string { return "dedup-ok" }

	meta := InboundMessageContext{PeerNumber: rig.parentNum, PeerPubID: rig.parentPub.ID(), ProtoVersion: ComlinkProtoV2, MsgID: "msg-dedup-1"}
	opGen1 := withTestDispatchGuide(remoteOpMessage{NectereOp: OpTaskDispatch, SwarmID: "sw-dedup", MemberName: "W1", TaskName: "t_dedup", Generation: 1}, false)
	must(t, rig.workerHandler.HandleTaskDispatch(ctx, meta, opGen1))
	mustRecv(t, rig.workerLS.startedCh, 3*time.Second, "first StartCascade")
	firstCID := mustRecv(t, rig.workerLS.waitEnterCh, 3*time.Second, "first WaitForConversationFullyIdle")

	meta2, opDup := meta, opGen1
	meta2.MsgID, opDup.MemberName = "msg-dedup-2", " w1 "
	must(t, rig.workerHandler.HandleTaskDispatch(ctx, meta2, opDup))
	check(t, rig.workerLS.startCount() == 1, "in-flight dedup failed: %d", rig.workerLS.startCount())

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

	meta3 := meta
	meta3.MsgID = "msg-dedup-3"
	must(t, rig.workerHandler.HandleTaskDispatch(ctx, meta3, opGen1))
	check(t, rig.workerLS.startCount() == 1, "post-completion dedup failed: %d", rig.workerLS.startCount())

	meta4, opGen2 := meta, opGen1
	meta4.MsgID, opGen2.Generation = "msg-dedup-4", 2
	opGen2 = withTestDispatchGuide(opGen2, false)
	must(t, rig.workerHandler.HandleTaskDispatch(ctx, meta4, opGen2))
	mustRecv(t, rig.workerLS.startedCh, 3*time.Second, "gen-2 StartCascade")
	check(t, rig.workerLS.startCount() == 2, "expected StartCascade=2 for gen=2, got %d", rig.workerLS.startCount())
}

// Scenario 7: LS error returns WorkFailedSafely promptly (and fails closed for verifier).
func TestInboundRunnerLSErrorReportsFailedSafely(t *testing.T) {
	t.Run("worker_start_cascade_error", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		rig := setupThreePeerInboundRig(t, schema.PermissionPolicyBoundedResearch, schema.PermissionPolicyBoundedResearch)
		rig.workerLS.startErr = errors.New("boom: start cascade unavailable")
		snap := rig.initAndClaimE2E(t, ctx, "conv-err-start", "LS Start Error", "Verify WorkFailedSafely on StartCascade error", "err_start_task", "", "", false, true)
		waitUntil(t, 5*time.Second, "parent receives WorkFailedSafely on StartCascade error", func() bool {
			cur, ok := rig.parentMgr.GetSwarm(snap.SwarmID)
			if !ok || cur.Tasks["err_start_task"] == nil {
				return false
			}
			st := cur.Tasks["err_start_task"].Status
			return (st == swarm.TaskStatusReported || st == swarm.TaskStatusReviewed) && cur.Tasks["err_start_task"].ReportOutcome == nex.WorkFailedSafely
		})
	})

	t.Run("worker_send_failure_only_notifies_coordinator", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		rig := setupThreePeerInboundRig(t, schema.PermissionPolicyBoundedResearch, schema.PermissionPolicyBoundedResearch)
		rig.workerLS.sendErr = errors.New("boom: send user message rejected")
		snap := rig.initAndClaimE2E(t, ctx, "conv-err-send", "LS Send Error", "Verify WorkFailedSafely on SendUserCascadeMessage error", "err_send_task", "", "", false, true)
		waitUntil(t, 5*time.Second, "parent receives failed worker report", func() bool {
			cur, ok := rig.parentMgr.GetSwarm(snap.SwarmID)
			return ok && cur.Tasks["err_send_task"] != nil && cur.Tasks["err_send_task"].ReportOutcome == nex.WorkFailedSafely
		})
		entries, _, err := rig.parentMgr.ReadBoard(snap.SwarmID, "conv-err-send", 0, "", "err_send_task", "", 50)
		must(t, err)
		check(t, slices.ContainsFunc(entries, func(e swarm.BoardEntry) bool {
			return e.Action == "work_reported" && strings.Contains(e.Text, rig.workerLS.sendErr.Error()) &&
				e.Meta["infra_failure_skipped_witnesses"] == "true" && slices.Equal(e.Mentions, []string{swarm.RoleCoordinator})
		}), "infrastructure failure must remain visible to the coordinator")
		cur, _ := rig.parentMgr.GetSwarm(snap.SwarmID)
		task := cur.Tasks["err_send_task"]
		check(t, task.Status != swarm.TaskStatusAccepted && len(task.Reviews) == 0, "failed worker output cannot pass review")
		check(t, rig.countWireOps(rig.parentNum, rig.verNum, OpReviewRequest) == 0 && rig.verifierLS.startCount() == 0,
			"an infrastructure failure must not start a remote review")
	})

	t.Run("verifier_send_failure_dissents_on_completed_work", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		rig := setupThreePeerInboundRig(t, schema.PermissionPolicyBoundedResearch, schema.PermissionPolicyBoundedResearch)
		rig.workerLS.replyFn = func(string, lsclient.StartCascadeParams, lsclient.SendMessageParams) string {
			return `{"summary":"work ready","outcome":"completed","content":"output for independent review"}`
		}
		rig.verifierLS.sendErr = errors.New("boom: verifier send user message rejected")
		snap := rig.initAndClaimE2E(t, ctx, "conv-review-send", "Review send error", "Check verifier failure", "review_send", "", "", false, true)
		waitUntil(t, 5*time.Second, "verifier delivery failure must produce a dissent", func() bool {
			cur, ok := rig.parentMgr.GetSwarm(snap.SwarmID)
			if !ok || cur.Tasks["review_send"] == nil {
				return false
			}
			task := cur.Tasks["review_send"]
			return task.ReportOutcome == nex.WorkCompleted && task.Status != swarm.TaskStatusAccepted &&
				len(task.Reviews) == 1 && task.Reviews[0].Witness == "rem-verifier" && task.Reviews[0].Dissent &&
				strings.Contains(task.Reviews[0].Assessment, rig.verifierLS.sendErr.Error())
		})
		check(t, rig.verifierLS.startCount() == 1, "expected one independent verifier attempt")
	})
}

// Scenario 8: Custom OnInboundTaskDispatch / OnInboundReviewRequest overrides take precedence over runner.
func TestInboundRunnerCustomHookOverridesPrecedence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dir := t.TempDir()
	mockLS := newInboundRunnerMockLS("override")
	mgr, err := swarm.NewManager(mockLS, dir, dir, nil)
	must(t, err)
	defer mgr.Close()

	selfNum, parentNum := testPeerNum("worker00", "w"), testPeerNum("parent00", "p")
	_, parentPub := mustID(t)
	ep := startDuplexEndpoint(t, selfNum, peerContacts("parent", parentNum))
	br := startTestBridge(t, ep.client, nil, "", mgr, FederationOptions{DataDir: dir, SelfNumber: selfNum, AllowedParentsRaw: fmt.Sprintf("%s=%s", parentNum, parentPub.ID())})

	var taskHookCalled, revHookCalled atomic.Int32
	dh, err := AttachInboundDaemonHandler(br, mgr, InboundDaemonOptions{
		DataDir: dir, LS: mockLS, CompletionPollInterval: -1,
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
	must(t, err)
	defer dh.Close()

	meta := InboundMessageContext{PeerNumber: parentNum, PeerPubID: parentPub.ID(), ProtoVersion: ComlinkProtoV2, MsgID: "override-1"}
	must(t, dh.HandleTaskDispatch(ctx, meta, remoteOpMessage{NectereOp: OpTaskDispatch, SwarmID: "sw-ovr", MemberName: "w1", TaskName: "custom_t", Generation: 1}))
	must(t, dh.HandleReviewRequest(ctx, meta, remoteOpMessage{NectereOp: OpReviewRequest, SwarmID: "sw-ovr", MemberName: "v1", TaskName: "custom_t", Generation: 1}))
	check(t, taskHookCalled.Load() == 1 && revHookCalled.Load() == 1 && mockLS.startCount() == 0, "expected overrides=1,1 and starts=0")
}

// Scenario 9: Graceful Close() cancels in-flight execution cleanly without goroutine leak or spurious WorkFailedSafely.
func TestInboundRunnerCloseCancelsInFlightExecution(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	rig := setupThreePeerInboundRig(t, schema.PermissionPolicyBoundedResearch, schema.PermissionPolicyBoundedResearch)
	rig.workerLS.blockUntilCancel = true

	baselineGoroutines := runtime.NumGoroutine()
	rig.initAndClaimE2E(t, ctx, "conv-close-coord", "Close Cancellation", "Verify graceful Close()", "cancel_task", "", "", false, false)
	activeCID := mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "WaitForConversationFullyIdle enter")

	closeDone := make(chan struct{})
	go func() {
		rig.workerHandler.Close()
		close(closeDone)
	}()
	mustRecv(t, closeDone, 5*time.Second, "workerHandler.Close()")
	mustRecv(t, rig.workerLS.waitExitCh, 2*time.Second, "WaitForConversationFullyIdle exit")

	cancels := rig.workerLS.cancelList()
	check(t, len(cancels) == 1 && cancels[0] == activeCID, "expected CancelCascadeInvocation(%q), got %v", activeCID, cancels)
	rig.workerHandler.mu.Lock()
	inFlight, active := len(rig.workerHandler.inFlightExecs), len(rig.workerHandler.activeCascades)
	rig.workerHandler.mu.Unlock()
	check(t, inFlight == 0 && active == 0, "expected 0 inFlight/active, got %d/%d", inFlight, active)
	check(t, rig.countWireOps(rig.workerNum, rig.parentNum, OpWorkReport) == 0, "expected 0 spurious OpWorkReport frames during Close()")
	waitUntil(t, 2*time.Second, "goroutines return to pre-execution baseline after Close()", func() bool {
		return runtime.NumGoroutine() <= baselineGoroutines
	})
}
