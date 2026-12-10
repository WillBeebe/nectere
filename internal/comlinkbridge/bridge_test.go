package comlinkbridge

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

type fakeHandsetServer struct {
	mu             sync.Mutex
	w              io.Writer
	seq            uint64
	calls          map[string]string // callID -> toNumber
	dialCount      int
	says           []struct{ Call, Text string }
	agreementsOpen []map[string]any
	answeredCalls  []string
	rejectedCalls  []string
	hungupCalls    []string
	maxCallsReg    int
	nextCallIdx    int
	selfNumber     string
	contacts       []Contact
	online         map[string]bool
	sayCh          chan struct{ Call, Text string }
	dialCh         chan struct{ Call, To string }
	rejectCh       chan string
	hangupCh       chan string
}

func startFakeHandsetWithOpts(t *testing.T, selfNumber string, contacts []Contact, opts ClientOptions) (*Client, *fakeHandsetServer) {
	t.Helper()
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()

	srv := &fakeHandsetServer{
		w:          s2cW,
		calls:      make(map[string]string),
		selfNumber: selfNumber,
		contacts:   contacts,
		online:     make(map[string]bool),
		sayCh:      make(chan struct{ Call, Text string }, 256),
		dialCh:     make(chan struct{ Call, To string }, 64),
		rejectCh:   make(chan string, 32),
		hangupCh:   make(chan string, 32),
	}
	for _, ct := range contacts {
		srv.online[ct.Number] = true
	}

	go func() {
		defer s2cW.Close()
		sc := bufio.NewScanner(c2sR)
		sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
		for sc.Scan() {
			var req struct {
				ID     *int64          `json:"id"`
				Method string          `json:"method"`
				Params json.RawMessage `json:"params"`
			}
			if json.Unmarshal(sc.Bytes(), &req) != nil || req.ID == nil {
				continue
			}
			switch req.Method {
			case "initialize":
				srv.writeJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      *req.ID,
					"result": map[string]any{
						"protocolVersion": "2025-06-18",
						"capabilities": map[string]any{
							"experimental": map[string]any{
								EventCapability: map[string]int{"version": EventVersion},
							},
						},
					},
				})
			case "tools/call":
				var tc struct {
					Name      string         `json:"name"`
					Arguments map[string]any `json:"arguments"`
				}
				_ = json.Unmarshal(req.Params, &tc)
				srv.handleToolCall(*req.ID, tc.Name, tc.Arguments)
			}
		}
	}()

	client, err := ConnectPipes(context.Background(), s2cR, c2sW, opts)
	if err != nil {
		t.Fatalf("ConnectPipes: %v", err)
	}
	t.Cleanup(func() {
		client.Close()
		_ = c2sR.Close()
	})
	return client, srv
}

func startFakeHandset(t *testing.T, selfNumber string, contacts []Contact) (*Client, chan Event, *fakeHandsetServer) {
	t.Helper()
	events := make(chan Event, MaxEventQueueCap)
	client, srv := startFakeHandsetWithOpts(t, selfNumber, contacts, ClientOptions{
		Events: events,
	})
	return client, events, srv
}

func (s *fakeHandsetServer) writeJSON(v any) {
	raw, _ := json.Marshal(v)
	raw = append(raw, '\n')
	s.mu.Lock()
	_, _ = s.w.Write(raw)
	s.mu.Unlock()
}

func (s *fakeHandsetServer) emitEvent(ev Event) {
	s.mu.Lock()
	s.seq++
	ev.Version = EventVersion
	ev.Seq = s.seq
	s.mu.Unlock()
	s.writeJSON(map[string]any{
		"jsonrpc": "2.0",
		"method":  EventNotification,
		"params":  ev,
	})
}

func (s *fakeHandsetServer) handleToolCall(id int64, name string, args map[string]any) {
	reply := func(structured any) {
		s.writeJSON(map[string]any{
			"jsonrpc": "2.0",
			"id":      id,
			"result":  map[string]any{"structuredContent": structured},
		})
	}
	s.mu.Lock()
	switch name {
	case "register":
		mc := 1
		if v, ok := args["max_calls"].(float64); ok && int(v) > 0 {
			mc = int(v)
		}
		s.maxCallsReg = mc
		num := s.selfNumber
		s.mu.Unlock()
		reply(map[string]any{"number": num, "max_calls": mc})
	case "contacts_list":
		cts := append([]Contact(nil), s.contacts...)
		s.mu.Unlock()
		reply(map[string]any{"contacts": cts})
	case "whois":
		num, _ := args["number"].(string)
		on := s.online[num]
		s.mu.Unlock()
		reply(map[string]any{"online": on})
	case "dial":
		to, _ := args["to"].(string)
		s.nextCallIdx++
		s.dialCount++
		cid := fmt.Sprintf("%064x", s.nextCallIdx)
		s.calls[cid] = to
		s.mu.Unlock()
		reply(map[string]any{"call": cid})
		select {
		case s.dialCh <- struct{ Call, To string }{cid, to}:
		default:
		}
	case "say":
		cid, _ := args["call"].(string)
		txt, _ := args["text"].(string)
		rec := struct{ Call, Text string }{cid, txt}
		s.says = append(s.says, rec)
		s.mu.Unlock()
		select {
		case s.sayCh <- rec:
		default:
		}
		reply(map[string]any{"sent": true})
	case "agreement_open":
		cp := make(map[string]any, len(args))
		for k, v := range args {
			cp[k] = v
		}
		s.agreementsOpen = append(s.agreementsOpen, cp)
		s.mu.Unlock()
		reply(map[string]any{"agreement": map[string]any{"agreement_id": "proto-remote-1", "phase": "proposed"}, "sent": true})
	case "answer":
		cid, _ := args["call"].(string)
		s.answeredCalls = append(s.answeredCalls, cid)
		s.mu.Unlock()
		reply(map[string]any{"ok": true})
	case "reject":
		cid, _ := args["call"].(string)
		s.rejectedCalls = append(s.rejectedCalls, cid)
		s.mu.Unlock()
		select {
		case s.rejectCh <- cid:
		default:
		}
		reply(map[string]any{"ok": true})
	case "hangup":
		cid, _ := args["call"].(string)
		s.hungupCalls = append(s.hungupCalls, cid)
		s.mu.Unlock()
		select {
		case s.hangupCh <- cid:
		default:
		}
		reply(map[string]any{"ok": true})
	default:
		s.mu.Unlock()
		reply(map[string]any{"ok": true})
	}
}

func waitForSayOp(t *testing.T, srv *fakeHandsetServer, wantCall, wantOp string, timeout time.Duration) remoteOpMessage {
	t.Helper()
	deadline := time.After(timeout)
	var skipped []struct{ Call, Text string }
	requeue := func() {
		for _, rec := range skipped {
			select {
			case srv.sayCh <- rec:
			default:
			}
		}
	}
	for {
		select {
		case rec := <-srv.sayCh:
			var op remoteOpMessage
			if (wantCall == "" || rec.Call == wantCall) && json.Unmarshal([]byte(rec.Text), &op) == nil && op.NectereOp == wantOp {
				requeue()
				return op
			}
			skipped = append(skipped, rec)
		case <-deadline:
			requeue()
			t.Fatalf("timed out waiting for say op=%q call=%q", wantOp, wantCall)
		}
	}
}

func buildPeerSignedHello(t *testing.T, peerID nex.Identity, peerNum, targetNum, peerNonce, echoNonce string, cap *HostCapacity) string {
	t.Helper()
	pub, err := peerID.Public()
	if err != nil {
		t.Fatalf("peerID.Public: %v", err)
	}
	sig := nex.Sign(peerID, helloSignDomain, signedHelloPayload{
		SenderNumber: peerNum,
		PeerNumber:   targetNum,
		Nonce:        peerNonce,
		EchoNonce:    echoNonce,
		ProtoVersion: ComlinkProtoV2,
	})
	raw, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostHello,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        newMsgID(),
		DaemonPub:    &pub,
		HelloNonce:   peerNonce,
		EchoNonce:    echoNonce,
		HelloSig:     sig,
		TargetNumber: targetNum,
		Capacity:     cap,
	})
	if err != nil {
		t.Fatalf("marshal hello: %v", err)
	}
	return string(raw)
}

type mockAttentionSwarms struct {
	mu       sync.Mutex
	resolved []struct {
		SwarmID, EventID string
		Allow            bool
		Answer           string
	}
	posts  []swarm.PostBoardRequest
	doneCh chan struct{}
}

func (m *mockAttentionSwarms) ResolvePendingAttention(_ context.Context, swarmID, eventID string, allow bool, answerText string) error {
	m.mu.Lock()
	m.resolved = append(m.resolved, struct {
		SwarmID, EventID string
		Allow            bool
		Answer           string
	}{swarmID, eventID, allow, answerText})
	m.mu.Unlock()
	select {
	case m.doneCh <- struct{}{}:
	default:
	}
	return nil
}

func (m *mockAttentionSwarms) PostBoard(req swarm.PostBoardRequest) (*swarm.BoardEntry, error) {
	m.mu.Lock()
	m.posts = append(m.posts, req)
	m.mu.Unlock()
	select {
	case m.doneCh <- struct{}{}:
	default:
	}
	return &swarm.BoardEntry{Seq: 1}, nil
}

type mockFedSwarms struct {
	mu      sync.Mutex
	reports []struct {
		SwarmID, Member, Task, Content, Summary, Slot string
		Outcome                                       nex.WorkOutcome
	}
	reviews []struct {
		SwarmID, Member, Task, Assessment string
		Dissent                           bool
	}
	reportCh chan struct{}
	reviewCh chan struct{}
}

func (m *mockFedSwarms) SubmitRemoteWorkReport(swarmID, memberName, taskName, content, summary, slot string, outcome nex.WorkOutcome, _ *nex.ExecutionAttestation) (*swarm.TaskRecord, error) {
	m.mu.Lock()
	m.reports = append(m.reports, struct {
		SwarmID, Member, Task, Content, Summary, Slot string
		Outcome                                       nex.WorkOutcome
	}{swarmID, memberName, taskName, content, summary, slot, outcome})
	m.mu.Unlock()
	if m.reportCh != nil {
		select {
		case m.reportCh <- struct{}{}:
		default:
		}
	}
	return &swarm.TaskRecord{Name: taskName}, nil
}

func (m *mockFedSwarms) SubmitRemoteWitnessReview(swarmID, memberName, taskName string, dissent bool, assessment string, _ *nex.ExecutionAttestation) (*swarm.TaskRecord, error) {
	m.mu.Lock()
	m.reviews = append(m.reviews, struct {
		SwarmID, Member, Task, Assessment string
		Dissent                           bool
	}{swarmID, memberName, taskName, assessment, dissent})
	m.mu.Unlock()
	if m.reviewCh != nil {
		select {
		case m.reviewCh <- struct{}{}:
		default:
		}
	}
	return &swarm.TaskRecord{Name: taskName}, nil
}

// --- Existing preserved tests ---

func TestClientRegisterAndEscalationBidirectionalHITL(t *testing.T) {
	selfNum := "mother00" + strings.Repeat("a", 120)
	ownerNum := "mother00" + strings.Repeat("b", 120)
	spoofNum := "mother00" + strings.Repeat("z", 120)

	client, events, srv := startFakeHandset(t, selfNum, []Contact{
		{Name: "will-iphone", Number: ownerNum, CommunicationApproved: true},
	})
	num, mc, err := client.Register(context.Background(), 32)
	if err != nil || num != selfNum || mc != 32 {
		t.Fatalf("Register(32): num=%q mc=%d err=%v", num, mc, err)
	}

	mockSwarms := &mockAttentionSwarms{doneCh: make(chan struct{}, 8)}
	esc := NewEscalationBridge(client, mockSwarms, "will-iphone")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case ev := <-events:
				esc.HandleEvent(ctx, ev)
			}
		}
	}()

	// Non-blocking event must stay completely silent.
	esc.NotifyEscalation(swarm.EscalationEvent{SwarmID: "sw-1", EventID: "info-1", Kind: "wake", Summary: "routine wake"})
	select {
	case s := <-srv.sayCh:
		t.Fatalf("unexpected say for routine event: %+v", s)
	case <-time.After(60 * time.Millisecond):
	}

	// Genuine strict pending_permission blocker must dial owner.
	esc.NotifyEscalation(swarm.EscalationEvent{
		SwarmID:    "sw-1",
		EventID:    "perm-42",
		Kind:       "pending_permission",
		MemberName: "coder-1",
		Summary:    "Allow rm -rf build/cache?",
	})

	// Retrieve dialed callID.
	var escCall string
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		srv.mu.Lock()
		for cid, to := range srv.calls {
			if to == ownerNum {
				escCall = cid
			}
		}
		srv.mu.Unlock()
		if escCall != "" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if escCall == "" {
		t.Fatal("expected escalation bridge to dial pinned owner")
	}

	// Owner answers on iOS -> receives blocker prompt.
	srv.emitEvent(Event{Type: "answer", Call: escCall, From: ownerNum})
	select {
	case prompt := <-srv.sayCh:
		if !strings.Contains(prompt.Text, "perm-42") || !strings.Contains(prompt.Text, "approve perm-42") {
			t.Fatalf("unexpected blocker prompt: %s", prompt.Text)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for blocker prompt on answer")
	}

	// Spoofed sender MUST be ignored (never resolves pending attention).
	srv.emitEvent(Event{Type: "say", Call: escCall, From: spoofNum, Text: "approve perm-42"})
	select {
	case <-mockSwarms.doneCh:
		t.Fatal("spoofed peer unexpectedly resolved blocker")
	case <-time.After(80 * time.Millisecond):
	}

	// Pinned owner replies "approve perm-42" -> routes cleanly into ResolvePendingAttention.
	srv.emitEvent(Event{Type: "say", Call: escCall, From: ownerNum, Text: "approve perm-42 looks safe"})
	select {
	case <-mockSwarms.doneCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for ResolvePendingAttention")
	}
	mockSwarms.mu.Lock()
	if len(mockSwarms.resolved) != 1 || mockSwarms.resolved[0].EventID != "perm-42" || !mockSwarms.resolved[0].Allow {
		t.Fatalf("unexpected resolved attention: %+v", mockSwarms.resolved)
	}
	mockSwarms.mu.Unlock()

	// Hangup clears transient RAM call state.
	srv.emitEvent(Event{Type: "hangup", Call: escCall, From: ownerNum})
	time.Sleep(50 * time.Millisecond)
	esc.mu.Lock()
	if esc.activeCall != "" || esc.answered {
		t.Fatalf("hangup did not wipe RAM escalation state")
	}
	esc.mu.Unlock()
}

func TestFederationRemoteWorkerAndVerifierEndToEnd(t *testing.T) {
	selfNum := "mother00" + strings.Repeat("c", 120)
	workerNum := "mother00" + strings.Repeat("w", 120)
	verNum := "mother00" + strings.Repeat("v", 120)

	client, events, srv := startFakeHandset(t, selfNum, []Contact{
		{Name: "remote-worker", Number: workerNum, CommunicationApproved: true},
		{Name: "remote-verifier", Number: verNum, CommunicationApproved: true},
	})
	if _, _, err := client.Register(context.Background(), 32); err != nil {
		t.Fatalf("Register: %v", err)
	}

	// internal/comlinkbridge intentionally stays zero-SQLite (Plan Locked Decision #1);
	// pin local encrypted backend for this Comlink federation unit test.
	t.Setenv(swarm.EnvStoreBackend, swarm.StoreBackendLocal)
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	bridge := StartWithClient(context.Background(), client, events, "", mgr)
	defer bridge.Close()

	coordConv := "conv-coord-fed"
	yes := true
	snap, err := mgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		CoordinatorConvID: coordConv,
		Title:             "Federated Comlink Swarm",
		GoalPurpose:       "Verify cross-machine transport=comlink worker and verifier",
		AutoSettle:        true,
		AutoEscalate:      &yes,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	// Spawn federated remote worker + remote verifier over concurrent E2EE circuits.
	rw, err := mgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "rem-w1",
		Role:         swarm.RoleWorker,
		Transport:    swarm.TransportComlink,
		ComlinkPeer:  "remote-worker",
		Model:        "flash-next",
		Brief:        "Execute federated task over Comlink",
	})
	if err != nil || rw.Transport != swarm.TransportComlink || rw.ComlinkCallID == "" {
		t.Fatalf("SpawnMember remote worker: %+v err=%v", rw, err)
	}
	rv, err := mgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "rem-v1",
		Role:         swarm.RoleVerifier,
		Transport:    swarm.TransportComlink,
		ComlinkPeer:  "remote-verifier",
		Model:        "opus-high",
		Brief:        "Independently verify federated task over Comlink",
	})
	if err != nil || rv.Transport != swarm.TransportComlink || rv.ComlinkCallID == "" {
		t.Fatalf("SpawnMember remote verifier: %+v err=%v", rv, err)
	}

	// Both remote peers answer their independent E2EE circuits simultaneously!
	srv.emitEvent(Event{Type: "answer", Call: rw.ComlinkCallID, From: workerNum})
	srv.emitEvent(Event{Type: "answer", Call: rv.ComlinkCallID, From: verNum})
	_ = waitForSayOp(t, srv, rw.ComlinkCallID, OpHostHello, 2*time.Second)
	_ = waitForSayOp(t, srv, rv.ComlinkCallID, OpHostHello, 2*time.Second)

	// Create and lease task to remote worker with remote verifier as required witness.
	if _, err := mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID:            snap.SwarmID,
		CallerConvID:       coordConv,
		Name:               "fed_task",
		Purpose:            "Compute federated digest",
		AcceptanceCriteria: "Exact SHA-256 verified output",
		Witnesses:          []string{"rem-v1"},
		DissentPolicy:      "block_fast",
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		TaskName:     "fed_task",
		Assignee:     "rem-w1",
		Witnesses:    []string{"rem-v1"},
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}

	// Wait for deterministic 2s v1 fallback timer -> agreement_open + task_dispatch say on fake handset.
	dispatchOp := waitForSayOp(t, srv, rw.ComlinkCallID, OpTaskDispatch, 5*time.Second)
	if dispatchOp.TaskName != "fed_task" {
		t.Fatalf("unexpected task dispatch op: %+v", dispatchOp)
	}
	srv.mu.Lock()
	if len(srv.agreementsOpen) == 0 {
		srv.mu.Unlock()
		t.Fatal("expected agreement_open for federated task")
	}
	srv.mu.Unlock()

	// Remote worker returns signed work_report with ExecutionAttestation over Comlink circuit.
	workMsg, _ := json.Marshal(map[string]any{
		"nectere_op": "work_report",
		"task_name":  "fed_task",
		"content":    "federated verified deliverable bytes",
		"summary":    "Computed cleanly on remote host",
		"outcome":    nex.WorkCompleted,
		"attestation": nex.ExecutionAttestation{
			ProviderFamily: "google",
			ModelID:        "flash-next",
			CostTier:       "standard",
		},
	})
	srv.emitEvent(Event{Type: "say", Call: rw.ComlinkCallID, From: workerNum, Text: string(workMsg)})

	// Remote verifier should receive review_request dispatch!
	revOp := waitForSayOp(t, srv, rv.ComlinkCallID, OpReviewRequest, 2*time.Second)
	if revOp.TaskName != "fed_task" {
		t.Fatalf("unexpected review request op: %+v", revOp)
	}

	// Remote verifier approves with independent cross-family ExecutionAttestation!
	revMsg, _ := json.Marshal(map[string]any{
		"nectere_op": "witness_review",
		"task_name":  "fed_task",
		"dissent":    false,
		"assessment": "Independently verified SHA-256 and output semantics",
		"attestation": nex.ExecutionAttestation{
			ProviderFamily: "anthropic",
			ModelID:        "opus-high",
			CostTier:       "complex",
		},
	})
	srv.emitEvent(Event{Type: "say", Call: rv.ComlinkCallID, From: verNum, Text: string(revMsg)})

	// AutoSettle should finalize fed_task automatically!
	deadline := time.Now().Add(3 * time.Second)
	var settled bool
	for time.Now().Before(deadline) {
		cur, ok := mgr.GetSwarm(snap.SwarmID)
		if ok && cur.Tasks["fed_task"] != nil && cur.Tasks["fed_task"].Status == swarm.TaskStatusAccepted {
			settled = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !settled {
		t.Fatal("federated task did not auto-settle to accepted")
	}

	// Verify offline cryptographic proofs including verified ExecutionAttestations!
	proofs, err := mgr.VerifySwarmProofs(snap.SwarmID, false)
	if err != nil || !proofs.AllVerified || proofs.TotalChecked < 1 || len(proofs.Items) < 1 {
		t.Fatalf("VerifySwarmProofs failed: %+v err=%v", proofs, err)
	}
	atts := proofs.Items[0].Attestations
	if atts["worker"] == nil || atts["worker"].ModelID != "flash-next" {
		t.Fatalf("expected verified worker ExecutionAttestation, got %+v", atts)
	}
	if atts["witness:witness-rem-v1"] == nil || atts["witness:witness-rem-v1"].ProviderFamily != "anthropic" {
		t.Fatalf("expected verified witness ExecutionAttestation, got %+v", atts)
	}
}

// --- Track 3.6 Comprehensive Test Suites ---

func TestHostMultiplexedFederation(t *testing.T) {
	selfNum := "hosta000" + strings.Repeat("a", 120)
	hostBNum := "hostb000" + strings.Repeat("b", 120)
	hostCNum := "hostc000" + strings.Repeat("c", 120)
	parentNum := "parent00" + strings.Repeat("p", 120)
	unauthNum := "unauth00" + strings.Repeat("u", 120)

	hostBID, _ := nex.NewIdentity()
	hostBPub, _ := hostBID.Public()
	hostCID, _ := nex.NewIdentity()
	parentID, _ := nex.NewIdentity()
	parentPub, _ := parentID.Public()
	rogueID, _ := nex.NewIdentity()

	client, srv := startFakeHandsetWithOpts(t, selfNum, []Contact{
		{Name: "host-b", Number: hostBNum, CommunicationApproved: true},
		{Name: "host-c", Number: hostCNum, CommunicationApproved: true},
	}, ClientOptions{})
	if _, _, err := client.Register(context.Background(), 32); err != nil {
		t.Fatalf("Register: %v", err)
	}

	mockSwarms := &mockFedSwarms{
		reportCh: make(chan struct{}, 8),
		reviewCh: make(chan struct{}, 8),
	}

	var (
		hookMu             sync.Mutex
		gotTokenUsage      map[string]uint64
		gotAccordVotes     int
		gotChildDispatch   bool
		gotBlackboardRaw   json.RawMessage
		gotRollupRaw       json.RawMessage
		gotProofArchive    []byte
		gotPruneChild      string
		callOverlapStart   = make(chan struct{}, 2)
		callOverlapGate    = make(chan struct{})
		concurrentInFlight atomic.Int32
		maxConcurrent      atomic.Int32
	)
	rollupDoneCh := make(chan struct{}, 2)
	voteDoneCh := make(chan struct{}, 4)

	fed := NewFederationBridgeWithOptions(client, mockSwarms, FederationOptions{
		SelfNumber:        selfNum,
		AllowedParentsRaw: fmt.Sprintf("%s=%s", parentNum, parentPub.ID()),
		Hooks: FederationHooks{
			OnHostCapacity: func(_ context.Context, peer string, cap HostCapacity) {
				if peer == hostBNum && len(cap.TokenUsage) > 0 {
					hookMu.Lock()
					gotTokenUsage = cap.TokenUsage
					hookMu.Unlock()
				}
			},
			OnAccordVoteSubmit: func(_ context.Context, _ InboundMessageContext, _, _, _, _, _ string, _ json.RawMessage) error {
				hookMu.Lock()
				gotAccordVotes++
				hookMu.Unlock()
				select {
				case voteDoneCh <- struct{}{}:
				default:
				}
				return nil
			},
			OnChildSwarmDispatch: func(_ context.Context, _ InboundMessageContext, _, _, childID string, grantRaw, seedRaw json.RawMessage, _ *CodeSyncSpec) error {
				hookMu.Lock()
				if childID == "sw-child-1" && len(grantRaw) > 0 && len(seedRaw) > 0 {
					gotChildDispatch = true
				}
				hookMu.Unlock()
				return nil
			},
			OnBlackboardPromote: func(_ context.Context, _ InboundMessageContext, _ string, entryRaw json.RawMessage) error {
				hookMu.Lock()
				gotBlackboardRaw = append([]byte(nil), entryRaw...)
				hookMu.Unlock()
				return nil
			},
			OnChildSwarmPrune: func(_ context.Context, _ InboundMessageContext, _, childID, _ string) error {
				hookMu.Lock()
				gotPruneChild = childID
				hookMu.Unlock()
				return nil
			},
			OnChildRollupReturn: func(_ context.Context, _ InboundMessageContext, _, _, _ string, rollupRaw json.RawMessage, archive []byte, _ *CodeSyncSpec) error {
				hookMu.Lock()
				gotRollupRaw = append([]byte(nil), rollupRaw...)
				gotProofArchive = append([]byte(nil), archive...)
				hookMu.Unlock()
				select {
				case rollupDoneCh <- struct{}{}:
				default:
				}
				return nil
			},
			OnBoardDelta: func(_ context.Context, _ InboundMessageContext, _ string, _ json.RawMessage) error {
				n := concurrentInFlight.Add(1)
				for {
					prev := maxConcurrent.Load()
					if n <= prev || maxConcurrent.CompareAndSwap(prev, n) {
						break
					}
				}
				select {
				case callOverlapStart <- struct{}{}:
				default:
				}
				<-callOverlapGate
				concurrentInFlight.Add(-1)
				return nil
			},
		},
	})

	bridge := &Bridge{
		Client:           client,
		Escalation:       NewEscalationBridge(client, nil, ""),
		Federation:       fed,
		handlerTimeout:   DefaultEventHandlerTimeout,
		restartBaseDelay: DefaultRedialBaseDelay,
		restartMaxDelay:  DefaultRedialMaxDelay,
		done:             make(chan struct{}),
	}
	bridge.ctx, bridge.cancel = context.WithCancel(context.Background())
	bridge.startWorkerPool()
	go bridge.dispatchLoop()
	defer bridge.Close()

	// 1. Register first remote member on host-b -> dials 1 E2EE call.
	cid1, err := fed.RegisterRemoteMember(context.Background(), "sw-1", &swarm.MemberRecord{
		Name: "w1", Role: swarm.RoleWorker, ComlinkPeer: "host-b",
	})
	if err != nil || cid1 == "" {
		t.Fatalf("RegisterRemoteMember w1: cid=%q err=%v", cid1, err)
	}
	srv.emitEvent(Event{Type: "answer", Call: cid1, From: hostBNum})
	hello1 := waitForSayOp(t, srv, cid1, OpHostHello, 2*time.Second)

	// Host B completes signed v2 host_hello challenge with live HostCapacity & TokenUsage.
	bHello := buildPeerSignedHello(t, hostBID, hostBNum, selfNum, generateRandomHex(32), hello1.HelloNonce, &HostCapacity{
		MaxLocalWorkers:      64,
		ActiveWorkers:        4,
		FreeSlots:            60,
		FamilyQuotaPct:       map[string]int{"google": 92, "anthropic": 85},
		Models:               []string{"neon-xhigh", "opus-high"},
		TokenUsage:           map[string]uint64{"google": 42000},
		SupportsGitRefRemote: true,
	})
	srv.emitEvent(Event{Type: "say", Call: cid1, From: hostBNum, Text: bHello})

	// Wait for host-b circuit to reach v2 Online and deliver OnHostCapacity hook.
	deadline := time.Now().Add(2 * time.Second)
	var tokenUsageGoogle uint64
	for time.Now().Before(deadline) {
		info, ok := fed.CircuitInfo(hostBNum)
		hookMu.Lock()
		tokenUsageGoogle = gotTokenUsage["google"]
		hookMu.Unlock()
		if ok && info.ProtoVersion == ComlinkProtoV2 && info.HelloVerified && info.State == CircuitOnline && tokenUsageGoogle == 42000 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	infoB, ok := fed.CircuitInfo(hostBNum)
	if !ok || infoB.ProtoVersion != ComlinkProtoV2 || !infoB.HelloVerified || infoB.PeerPubID != hostBPub.ID() {
		t.Fatalf("expected verified v2 circuit for host-b, got %+v", infoB)
	}
	hookMu.Lock()
	gotUsageSnap := make(map[string]uint64, len(gotTokenUsage))
	for k, v := range gotTokenUsage {
		gotUsageSnap[k] = v
	}
	hookMu.Unlock()
	if gotUsageSnap["google"] != 42000 {
		t.Fatalf("expected OnHostCapacity TokenUsage=42000, got %+v", gotUsageSnap)
	}

	// 2. Multiplex 3 additional members across 2 swarms onto the EXACT SAME host-b callID!
	cid2, err := fed.RegisterRemoteMember(context.Background(), "sw-1", &swarm.MemberRecord{
		Name: "v1", Role: swarm.RoleVerifier, ComlinkPeer: "host-b",
	})
	cid3, err3 := fed.RegisterRemoteMember(context.Background(), "sw-2", &swarm.MemberRecord{
		Name: "w2", Role: swarm.RoleWorker, ComlinkPeer: "host-b",
	})
	if err != nil || err3 != nil || cid2 != cid1 || cid3 != cid1 {
		t.Fatalf("expected multiplexed members to reuse callID %s, got cid2=%s (%v) cid3=%s (%v)", cid1, cid2, err, cid3, err3)
	}
	srv.mu.Lock()
	if srv.dialCount != 1 {
		t.Fatalf("expected exactly 1 Dial for 3 multiplexed members on host-b, got %d", srv.dialCount)
	}
	srv.mu.Unlock()

	// 3. Register host-c with low anthropic quota (5%) and higher google free slots -> verify PickHostForTask.
	cidC, err := fed.RegisterRemoteMember(context.Background(), "sw-1", &swarm.MemberRecord{
		Name: "wc", Role: swarm.RoleWorker, ComlinkPeer: "host-c",
	})
	if err != nil {
		t.Fatalf("RegisterRemoteMember host-c: %v", err)
	}
	srv.emitEvent(Event{Type: "answer", Call: cidC, From: hostCNum})
	helloC := waitForSayOp(t, srv, cidC, OpHostHello, 2*time.Second)
	cHello := buildPeerSignedHello(t, hostCID, hostCNum, selfNum, generateRandomHex(32), helloC.HelloNonce, &HostCapacity{
		MaxLocalWorkers: 128,
		ActiveWorkers:   8,
		FreeSlots:       120,
		FamilyQuotaPct:  map[string]int{"google": 95, "anthropic": 5},
	})
	srv.emitEvent(Event{Type: "say", Call: cidC, From: hostCNum, Text: cHello})
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if info, ok := fed.CircuitInfo(hostCNum); ok && info.State == CircuitOnline {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if bestPeer, _, ok := fed.PickHostForTask("google"); !ok || bestPeer != hostCNum {
		t.Fatalf("PickHostForTask(google) = %q (%v), want host-c", bestPeer, ok)
	}
	if bestPeer, _, ok := fed.PickHostForTask("anthropic"); !ok || bestPeer != hostBNum {
		t.Fatalf("PickHostForTask(anthropic) = %q (%v), want host-b (host-c anthropic quota is 5%%)", bestPeer, ok)
	}

	// Verify SendHeartbeats emits HostCapacity and NO repo_tips.
	fed.SendHeartbeats(context.Background())
	hb := waitForSayOp(t, srv, "", OpHostHeartbeat, 2*time.Second)
	if hb.Capacity == nil || len(hb.RepoTips) != 0 {
		t.Fatalf("expected heartbeat with Capacity and zero RepoTips, got %+v", hb)
	}

	// 4. Verify authorizedStreams rejects unauthorized work_report, witness_review, and accord_vote_submit.
	for _, op := range []remoteOpMessage{
		{NectereOp: OpWorkReport, MsgID: newMsgID(), SwarmID: "sw-1", MemberName: "evil-spoof", TaskName: "t1", Content: "pwn"},
		{NectereOp: OpWitnessReview, MsgID: newMsgID(), SwarmID: "sw-1", MemberName: "evil-ver", TaskName: "t1", Assessment: "pwn"},
		{NectereOp: OpAccordVoteSubmit, MsgID: newMsgID(), SwarmID: "sw-1", MemberName: "evil-voter", GateID: "g1", OptionID: "opt1"},
	} {
		raw, _ := json.Marshal(op)
		srv.emitEvent(Event{Type: "say", Call: cid1, From: hostBNum, Text: string(raw)})
	}
	time.Sleep(100 * time.Millisecond)
	mockSwarms.mu.Lock()
	unauthReports, unauthReviews := len(mockSwarms.reports), len(mockSwarms.reviews)
	mockSwarms.mu.Unlock()
	if unauthReports != 0 || unauthReviews != 0 {
		t.Fatalf("unauthorized stream accepted: reports=%d reviews=%d", unauthReports, unauthReviews)
	}
	hookMu.Lock()
	accordVotesSnap := gotAccordVotes
	hookMu.Unlock()
	if accordVotesSnap != 0 {
		t.Fatalf("unauthorized accord_vote_submit accepted: %d", accordVotesSnap)
	}

	// Authorized streams on the same multiplexed host-b call succeed cleanly!
	authReport, _ := json.Marshal(remoteOpMessage{
		NectereOp: OpWorkReport, MsgID: newMsgID(), SwarmID: "sw-2", MemberName: "w2", TaskName: "t2", Content: "ok", Outcome: nex.WorkCompleted,
	})
	authReview, _ := json.Marshal(remoteOpMessage{
		NectereOp: OpWitnessReview, MsgID: newMsgID(), SwarmID: "sw-1", MemberName: "v1", TaskName: "t1", Assessment: "lgtm",
	})
	authVote, _ := json.Marshal(remoteOpMessage{
		NectereOp: OpAccordVoteSubmit, MsgID: newMsgID(), SwarmID: "sw-1", MemberName: "w1", GateID: "g1", OptionID: "a",
	})
	srv.emitEvent(Event{Type: "say", Call: cid1, From: hostBNum, Text: string(authReport)})
	srv.emitEvent(Event{Type: "say", Call: cid1, From: hostBNum, Text: string(authReview)})
	srv.emitEvent(Event{Type: "say", Call: cid1, From: hostBNum, Text: string(authVote)})
	<-mockSwarms.reportCh
	<-mockSwarms.reviewCh
	<-voteDoneCh

	// 5. Verify NECTERE_COMLINK_ALLOWED_PARENTS fail-closed on inbound ring & Ed25519 key pin!
	unauthCall := fmt.Sprintf("%064x", 9001)
	srv.emitEvent(Event{Type: "ring", Call: unauthCall, From: unauthNum})
	select {
	case rej := <-srv.rejectCh:
		if rej != unauthCall {
			t.Fatalf("expected reject on %s, got %s", unauthCall, rej)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected non-allowlisted inbound ring to be rejected")
	}

	// Allowlisted parent ringing with WRONG Ed25519 key must be hung up!
	badPinCall := fmt.Sprintf("%064x", 9002)
	srv.emitEvent(Event{Type: "ring", Call: badPinCall, From: parentNum})
	parentChallenge := waitForSayOp(t, srv, badPinCall, OpHostHello, 2*time.Second)
	rogueHello := buildPeerSignedHello(t, rogueID, parentNum, selfNum, generateRandomHex(32), parentChallenge.HelloNonce, nil)
	srv.emitEvent(Event{Type: "say", Call: badPinCall, From: parentNum, Text: rogueHello})
	select {
	case hu := <-srv.hangupCh:
		if hu != badPinCall {
			t.Fatalf("expected hangup on mismatched key pin call %s, got %s", badPinCall, hu)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected hangup on Ed25519 key pin mismatch")
	}

	// Allowlisted parent ringing with CORRECT pinned Ed25519 key completes v2 handshake & delivers raw hooks!
	parentCall := fmt.Sprintf("%064x", 9003)
	srv.emitEvent(Event{Type: "ring", Call: parentCall, From: parentNum})
	pChallenge := waitForSayOp(t, srv, parentCall, OpHostHello, 2*time.Second)
	validParentHello := buildPeerSignedHello(t, parentID, parentNum, selfNum, generateRandomHex(32), pChallenge.HelloNonce, nil)
	srv.emitEvent(Event{Type: "say", Call: parentCall, From: parentNum, Text: validParentHello})
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if info, ok := fed.CircuitInfo(parentNum); ok && info.HelloVerified {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	for _, msg := range []remoteOpMessage{
		{
			NectereOp: OpChildSwarmDispatch, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
			SwarmID: "sw-root", ParentTaskName: "t_sub", ChildSwarmID: "sw-child-1",
			DelegationGrantRaw: json.RawMessage(`{"grant_id":"g1"}`),
			BlackboardSeedRaw:  json.RawMessage(`[{"kind":"contract"}]`),
		},
		{
			NectereOp: OpBlackboardPromote, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
			SwarmID: "sw-root", BlackboardEntryRaw: json.RawMessage(`{"id":"bb-1","kind":"hazard"}`),
		},
		{
			NectereOp: OpChildSwarmPrune, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
			SwarmID: "sw-root", ChildSwarmID: "sw-child-1", Reason: "pruned_by_parent",
		},
	} {
		raw, _ := json.Marshal(msg)
		srv.emitEvent(Event{Type: "say", Call: parentCall, From: parentNum, Text: string(raw)})
	}

	// Send chunked proof_archive + child_rollup_return on host-b!
	archiveBytes := bytes.Repeat([]byte("proof-archive-payload-"), 2500) // ~55 KB (>40 KiB -> 2 chunks)
	chunks, archiveSHA, err := SplitIntoChunks("arch-1", ChunkKindProofArchive, archiveBytes, 0)
	if err != nil {
		t.Fatalf("SplitIntoChunks archive: %v", err)
	}
	for i := range chunks {
		cCopy := chunks[i]
		raw, _ := json.Marshal(remoteOpMessage{NectereOp: OpArtifactChunk, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(), Chunk: &cCopy})
		srv.emitEvent(Event{Type: "say", Call: cid1, From: hostBNum, Text: string(raw)})
	}
	rollupRaw, _ := json.Marshal(remoteOpMessage{
		NectereOp: OpChildRollupReturn, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
		SwarmID: "sw-root", ParentTaskName: "t_sub", ChildSwarmID: "sw-child-1",
		RollupRaw:              json.RawMessage(`{"rollup_verified":true}`),
		ProofArchiveTransferID: "arch-1",
		ProofArchiveSHA256:     archiveSHA,
	})
	srv.emitEvent(Event{Type: "say", Call: cid1, From: hostBNum, Text: string(rollupRaw)})
	<-rollupDoneCh

	deadline = time.Now().Add(2 * time.Second)
	var (
		childDispatchSnap bool
		bbRawSnap         json.RawMessage
		pruneChildSnap    string
		rollupRawSnap     json.RawMessage
		proofArchiveSnap  []byte
	)
	for time.Now().Before(deadline) {
		hookMu.Lock()
		childDispatchSnap = gotChildDispatch
		bbRawSnap = gotBlackboardRaw
		pruneChildSnap = gotPruneChild
		rollupRawSnap = gotRollupRaw
		proofArchiveSnap = gotProofArchive
		hookMu.Unlock()
		if childDispatchSnap && len(bbRawSnap) > 0 && pruneChildSnap == "sw-child-1" &&
			len(rollupRawSnap) > 0 && bytes.Equal(proofArchiveSnap, archiveBytes) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !childDispatchSnap || len(bbRawSnap) == 0 || pruneChildSnap != "sw-child-1" ||
		len(rollupRawSnap) == 0 || !bytes.Equal(proofArchiveSnap, archiveBytes) {
		t.Fatalf("raw hooks mismatch: dispatch=%v bb=%s prune=%q rollup=%s archiveLen=%d/%d",
			childDispatchSnap, string(bbRawSnap), pruneChildSnap, string(rollupRawSnap), len(proofArchiveSnap), len(archiveBytes))
	}

	// 6. Verify ev.Call-striped worker pool runs two distinct calls concurrently (NOT serially).
	// Allowlist host-b & host-c for inbound board_delta overlap check, choosing callIDs on different shards.
	_ = fed.SetAllowedParents(fmt.Sprintf("%s=%s,%s,%s", parentNum, parentPub.ID(), hostBNum, hostCNum))
	// Ensure parentCall and cid1 map to different shards (if equal, use cidC).
	callA, peerA := parentCall, parentNum
	callB, peerB := cid1, hostBNum
	if shardForCall(callA, DefaultDispatchWorkers) == shardForCall(callB, DefaultDispatchWorkers) {
		callB, peerB = cidC, hostCNum
	}
	deltaA, _ := json.Marshal(remoteOpMessage{NectereOp: OpBoardDelta, MsgID: newMsgID(), SwarmID: "sw-1", BoardDelta: json.RawMessage(`{"seq":1}`)})
	deltaB, _ := json.Marshal(remoteOpMessage{NectereOp: OpBoardDelta, MsgID: newMsgID(), SwarmID: "sw-1", BoardDelta: json.RawMessage(`{"seq":2}`)})
	srv.emitEvent(Event{Type: "say", Call: callA, From: peerA, Text: string(deltaA)})
	srv.emitEvent(Event{Type: "say", Call: callB, From: peerB, Text: string(deltaB)})
	for i := 0; i < 2; i++ {
		select {
		case <-callOverlapStart:
		case <-time.After(2 * time.Second):
			close(callOverlapGate)
			t.Fatalf("expected concurrent execution across distinct ev.Call shards (got %d overlapping)", i)
		}
	}
	close(callOverlapGate)
	if maxConcurrent.Load() < 2 {
		t.Fatalf("expected >=2 concurrent call handlers, got %d", maxConcurrent.Load())
	}

	// 7. Closing 1 stream on host-b keeps call open; closing last stream hangs up.
	_ = fed.CloseRemoteMember(context.Background(), "sw-1", &swarm.MemberRecord{Name: "w1"})
	_ = fed.CloseRemoteMember(context.Background(), "sw-1", &swarm.MemberRecord{Name: "v1"})
	if info, ok := fed.CircuitInfo(hostBNum); !ok || info.StreamCount != 1 {
		t.Fatalf("expected host-b circuit to stay open with 1 remaining stream, got ok=%v info=%+v", ok, info)
	}
	_ = fed.CloseRemoteMember(context.Background(), "sw-2", &swarm.MemberRecord{Name: "w2"})
	select {
	case hu := <-srv.hangupCh:
		if hu != cid1 {
			t.Fatalf("expected hangup on %s after last stream closed, got %s", cid1, hu)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected hangup after last stream closed on host-b")
	}

	// 8. Two real FederationBridges end-to-end: receiver pins sender's Ed25519 key and sender
	//    queues task_dispatch BEFORE answer -> handshake completes before flush, ZERO dropped frames!
	t.Run("TwoRealBridgesKeyPinnedPreAnswerDispatch", func(t *testing.T) {
		numA := "realpa00" + strings.Repeat("a", 120)
		numB := "realpb00" + strings.Repeat("b", 120)

		clA, srvA := startFakeHandsetWithOpts(t, numA, []Contact{
			{Name: "daemon-b", Number: numB, CommunicationApproved: true},
		}, ClientOptions{})
		clB, srvB := startFakeHandsetWithOpts(t, numB, []Contact{
			{Name: "daemon-a", Number: numA, CommunicationApproved: true},
		}, ClientOptions{})
		if _, _, err := clA.Register(context.Background(), 32); err != nil {
			t.Fatalf("register A: %v", err)
		}
		if _, _, err := clB.Register(context.Background(), 32); err != nil {
			t.Fatalf("register B: %v", err)
		}

		// Router forwarding dial->ring, answer->answer, and say->say between the two real handsets.
		// Track A's dial callID and B's ring callID cleanly.
		routerCtx, routerCancel := context.WithCancel(context.Background())
		defer routerCancel()
		var mapMu sync.Mutex
		aToB := make(map[string]string)
		bToA := make(map[string]string)
		go func() {
			for {
				select {
				case <-routerCtx.Done():
					return
				case d := <-srvA.dialCh:
					if d.To != numB {
						continue
					}
					bCall := fmt.Sprintf("b%063x", 1)
					mapMu.Lock()
					aToB[d.Call] = bCall
					bToA[bCall] = d.Call
					mapMu.Unlock()
					srvB.emitEvent(Event{Type: "ring", Call: bCall, From: numA})
					// Wait until B calls answer(bCall) before delivering answer(d.Call) to A.
					go func(aCall, bc string) {
						dl := time.Now().Add(2 * time.Second)
						for time.Now().Before(dl) {
							srvB.mu.Lock()
							answered := false
							for _, ac := range srvB.answeredCalls {
								if ac == bc {
									answered = true
									break
								}
							}
							srvB.mu.Unlock()
							if answered {
								srvA.emitEvent(Event{Type: "answer", Call: aCall, From: numB})
								return
							}
							time.Sleep(5 * time.Millisecond)
						}
					}(d.Call, bCall)
				case s := <-srvA.sayCh:
					mapMu.Lock()
					bc := aToB[s.Call]
					mapMu.Unlock()
					if bc != "" {
						srvB.emitEvent(Event{Type: "say", Call: bc, From: numA, Text: s.Text})
					}
				case s := <-srvB.sayCh:
					mapMu.Lock()
					ac := bToA[s.Call]
					mapMu.Unlock()
					if ac != "" {
						srvA.emitEvent(Event{Type: "say", Call: ac, From: numB, Text: s.Text})
					}
				}
			}
		}()

		idA, _ := nex.NewIdentity()
		pubA, _ := idA.Public()
		idB, _ := nex.NewIdentity()

		gotTaskCh := make(chan remoteOpMessage, 4)
		bridgeA := StartWithClientOptions(context.Background(), clA, nil, "", nil, FederationOptions{
			SelfNumber:     numA,
			DaemonIdentity: &idA,
		})
		defer bridgeA.Close()
		bridgeB := StartWithClientOptions(context.Background(), clB, nil, "", nil, FederationOptions{
			SelfNumber:        numB,
			DaemonIdentity:    &idB,
			AllowedParentsRaw: fmt.Sprintf("%s=%s", numA, pubA.ID()),
			Hooks: FederationHooks{
				OnTaskDispatch: func(_ context.Context, meta InboundMessageContext, op remoteOpMessage) error {
					if meta.PeerPubID != pubA.ID() {
						t.Errorf("unexpected peer pubID %q, want %q", meta.PeerPubID, pubA.ID())
					}
					select {
					case gotTaskCh <- op:
					default:
					}
					return nil
				},
			},
		})
		defer bridgeB.Close()

		// Sender A registers worker and queues task_dispatch IMMEDIATELY (before answer / handshake!).
		if _, err := bridgeA.Federation.RegisterRemoteMember(context.Background(), "sw-pin", &swarm.MemberRecord{
			Name: "w-pin", Role: swarm.RoleWorker, ComlinkPeer: "daemon-b",
		}); err != nil {
			t.Fatalf("RegisterRemoteMember: %v", err)
		}
		if err := bridgeA.Federation.DispatchRemoteTask(context.Background(), "sw-pin", &swarm.MemberRecord{Name: "w-pin"}, &swarm.TaskRecord{
			Name: "t_pinned_handshake", TaskID: "tid-pin-1", Generation: 1, Purpose: "must not drop during pinned handshake",
		}, nil); err != nil {
			t.Fatalf("DispatchRemoteTask pre-answer: %v", err)
		}

		// Receiver B MUST complete signed host_hello echo and receive task_dispatch intact!
		select {
		case op := <-gotTaskCh:
			if op.TaskName != "t_pinned_handshake" || op.SwarmID != "sw-pin" {
				t.Fatalf("unexpected received task_dispatch: %+v", op)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for key-pinned Bridge B to receive pre-answer task_dispatch")
		}
	})
}

func TestSayFrameRejectsOversizeAnd40KiBChunker(t *testing.T) {
	selfNum := "chunk000" + strings.Repeat("a", 120)
	peerNum := "chunk000" + strings.Repeat("b", 120)

	client, srv := startFakeHandsetWithOpts(t, selfNum, []Contact{
		{Name: "peer", Number: peerNum, CommunicationApproved: true},
	}, ClientOptions{})
	if _, _, err := client.Register(context.Background(), 32); err != nil {
		t.Fatalf("Register: %v", err)
	}

	callID := fmt.Sprintf("%064x", 77)

	// 1. SayFrame accepts exact 65536 B and fails closed on 65537 B with ZERO truncation.
	exactMax := strings.Repeat("x", MaxEventTextBytes)
	if err := client.SayFrame(context.Background(), callID, exactMax); err != nil {
		t.Fatalf("SayFrame(65536) failed: %v", err)
	}
	rec := <-srv.sayCh
	if len(rec.Text) != MaxEventTextBytes {
		t.Fatalf("SayFrame(65536) length mutated: got %d", len(rec.Text))
	}

	overMax := strings.Repeat("x", MaxEventTextBytes+1)
	if err := client.SayFrame(context.Background(), callID, overMax); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("SayFrame(65537) = %v, want ErrFrameTooLarge", err)
	}
	select {
	case unexpected := <-srv.sayCh:
		t.Fatalf("SayFrame(65537) unexpectedly transmitted %d bytes", len(unexpected.Text))
	case <-time.After(40 * time.Millisecond):
	}

	// Say() preserves existing human-readable 60,000 B truncation for EscalationBridge.
	if err := client.Say(context.Background(), callID, overMax); err != nil {
		t.Fatalf("Say(65537) failed: %v", err)
	}
	escRec := <-srv.sayCh
	if !strings.HasSuffix(escRec.Text, "...[truncated]") || len(escRec.Text) > 60100 {
		t.Fatalf("Say() did not preserve human-readable truncation: len=%d", len(escRec.Text))
	}

	// 2. Verify ShouldChunkFrame (>56000 B) and 40 KiB raw -> 54616 B base64 sizing.
	if ShouldChunkFrame(make([]byte, FrameChunkTriggerBytes)) {
		t.Fatalf("ShouldChunkFrame(56000) should be false")
	}
	if !ShouldChunkFrame(make([]byte, FrameChunkTriggerBytes+1)) {
		t.Fatalf("ShouldChunkFrame(56001) should be true")
	}

	payload := make([]byte, 130*1024+777) // > 3 full 40 KiB chunks
	for i := range payload {
		payload[i] = byte((i*31 + (i>>8)*7 + (i>>16)*13 + 17) & 0xff)
	}
	frames, totalSHA, err := SplitIntoChunks("xfer-test-1", ChunkKindArtifact, payload, 0)
	if err != nil {
		t.Fatalf("SplitIntoChunks: %v", err)
	}
	if len(frames) != 4 {
		t.Fatalf("expected 4 chunks for %d bytes, got %d", len(payload), len(frames))
	}
	for i, fr := range frames {
		if len(fr.DataB64) > 54616 {
			t.Fatalf("chunk %d base64 length %d > 54616", i, len(fr.DataB64))
		}
		wireRaw, _ := json.Marshal(remoteOpMessage{
			NectereOp: OpArtifactChunk, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
			SwarmID: "sw-long-name", MemberName: "worker-1", TaskName: "task-1", Chunk: &fr,
		})
		if len(wireRaw) > FrameChunkTriggerBytes {
			t.Fatalf("chunk %d wire JSON length %d exceeds 56000 B budget", i, len(wireRaw))
		}
	}

	// 3. Reassembler: out-of-order delivery, resumable Missing ack, duplicate idempotency, SHA-256 verify.
	now := time.Date(2026, 12, 7, 5, 0, 0, 0, time.UTC)
	re, err := NewChunkReassembler(t.TempDir(), 256*1024, DefaultTransferTTL)
	if err != nil {
		t.Fatalf("NewChunkReassembler: %v", err)
	}
	defer re.Close()
	re.SetNowFunc(func() time.Time { return now })

	ack0, _, done0, err := re.Receive(frames[0])
	if err != nil || done0 || ack0.ReceivedUpTo != 1 || len(ack0.Missing) != 3 {
		t.Fatalf("Receive(0): ack=%+v done=%v err=%v", ack0, done0, err)
	}
	// Deliver chunk 2 and 3 out of order (chunk 1 missing).
	_, _, _, _ = re.Receive(frames[2])
	ack3, _, done3, err := re.Receive(frames[3])
	if err != nil || done3 || ack3.ReceivedUpTo != 1 || len(ack3.Missing) != 1 || ack3.Missing[0] != 1 {
		t.Fatalf("Receive(3) expected ReceivedUpTo=1 Missing=[1], got %+v err=%v", ack3, err)
	}
	// Duplicate chunk 0 is idempotent.
	ackDup, _, doneDup, err := re.Receive(frames[0])
	if err != nil || doneDup || ackDup.ReceivedUpTo != 1 {
		t.Fatalf("duplicate chunk failed: ack=%+v err=%v", ackDup, err)
	}
	// Deliver missing chunk 1 -> completes & verifies SHA-256!
	ackFinal, data, complete, err := re.Receive(frames[1])
	if err != nil || !complete || !ackFinal.Complete || ackFinal.ReceivedUpTo != 4 {
		t.Fatalf("final Receive(1): ack=%+v complete=%v err=%v", ackFinal, complete, err)
	}
	if !bytes.Equal(data, payload) {
		t.Fatalf("reassembled payload mismatch (len %d vs %d)", len(data), len(payload))
	}
	sum := sha256.Sum256(data)
	if hex.EncodeToString(sum[:]) != totalSHA {
		t.Fatalf("SHA256 mismatch")
	}

	// 4. Corrupted chunk triggers ErrTransferChecksumMismatch.
	badFrames := append([]ChunkFrame(nil), frames...)
	badFrames[0].TransferID = "xfer-bad"
	badFrames[1].TransferID = "xfer-bad"
	badFrames[2].TransferID = "xfer-bad"
	badFrames[3].TransferID = "xfer-bad"
	badFrames[2].DataB64 = frames[0].DataB64 // corrupt payload while keeping original TotalSHA256
	for i := 0; i < 3; i++ {
		_, _, _, _ = re.Receive(badFrames[i])
	}
	if _, _, _, err := re.Receive(badFrames[3]); !errors.Is(err, ErrTransferChecksumMismatch) {
		t.Fatalf("expected ErrTransferChecksumMismatch, got %v", err)
	}

	// 5. Max transfer size enforcement.
	if _, _, err := SplitIntoChunks("too-big", ChunkKindArtifact, make([]byte, 300*1024), 256*1024); !errors.Is(err, ErrTransferTooLarge) {
		t.Fatalf("expected ErrTransferTooLarge from SplitIntoChunks, got %v", err)
	}
	// 6. 5-minute TTL eviction removes stale temp dir.
	ttlFrame := frames[0]
	ttlFrame.TransferID = "xfer-ttl"
	if _, _, _, err := re.Receive(ttlFrame); err != nil {
		t.Fatalf("Receive(ttlFrame): %v", err)
	}
	if re.ActiveCount() != 1 {
		t.Fatalf("expected ActiveCount=1, got %d", re.ActiveCount())
	}
	now = now.Add(DefaultTransferTTL + time.Second)
	if evicted := re.EvictExpired(); evicted != 1 || re.ActiveCount() != 0 {
		t.Fatalf("expected 1 expired transfer evicted, got evicted=%d active=%d", evicted, re.ActiveCount())
	}

	// 7. Peer-scoped ReceiveScoped isolation: two peers using identical TransferID do NOT collide!
	peerA := "scopea00" + strings.Repeat("a", 120)
	peerB := "scopeb00" + strings.Repeat("b", 120)
	framesA, _, _ := SplitIntoChunks("same-xfer-id", ChunkKindArtifact, bytes.Repeat([]byte("A"), 50000), 0)
	framesB, _, _ := SplitIntoChunks("same-xfer-id", ChunkKindArtifact, bytes.Repeat([]byte("B"), 50000), 0)
	if _, _, _, err := re.ReceiveScoped(peerA, framesA[0]); err != nil {
		t.Fatalf("ReceiveScoped peerA[0]: %v", err)
	}
	if _, _, _, err := re.ReceiveScoped(peerB, framesB[0]); err != nil {
		t.Fatalf("ReceiveScoped peerB[0] collided with peerA: %v", err)
	}
	_, dataB, doneB, err := re.ReceiveScoped(peerB, framesB[1])
	if err != nil || !doneB || !bytes.Equal(dataB, bytes.Repeat([]byte("B"), 50000)) {
		t.Fatalf("ReceiveScoped peerB[1]: done=%v err=%v", doneB, err)
	}
	_, dataA, doneA, err := re.ReceiveScoped(peerA, framesA[1])
	if err != nil || !doneA || !bytes.Equal(dataA, bytes.Repeat([]byte("A"), 50000)) {
		t.Fatalf("ReceiveScoped peerA[1]: done=%v err=%v", doneA, err)
	}

	// 8. DispatchRemoteReview removes 32,000 B truncation, auto-chunks >56,000 B via SayFrame,
	//    verifies ArtifactSHA256 in handleWorkReport, and excludes queued chunks from comlink_federation.db.
	stateDir := t.TempDir()
	mockSw := &mockFedSwarms{reportCh: make(chan struct{}, 4)}
	peerID, _ := nex.NewIdentity()
	fed := NewFederationBridgeWithOptions(client, mockSw, FederationOptions{
		SelfNumber: selfNum,
		DataDir:    stateDir,
	})
	defer fed.Close()
	cID, err := fed.RegisterRemoteMember(context.Background(), "sw-r", &swarm.MemberRecord{
		Name: "ver1", Role: swarm.RoleVerifier, ComlinkPeer: "peer",
	})
	if err != nil {
		t.Fatalf("RegisterRemoteMember: %v", err)
	}
	// Queue a chunked transfer BEFORE answer -> verify comlink_federation.db excludes ephemeral chunk frames!
	if _, _, err := fed.SendTransfer(context.Background(), peerNum, "sw-r", "ver1", "t_pre", ChunkKindArtifact, bytes.Repeat([]byte("Q"), 90000)); err != nil {
		t.Fatalf("SendTransfer pre-answer: %v", err)
	}
	if fedReader, rErr := newSQLFederationStore(filepath.Join(stateDir, FederationDBFilename), ""); rErr == nil {
		snap, lErr := fedReader.LoadAll()
		_ = fedReader.Close()
		if lErr != nil {
			t.Fatalf("LoadAll %s: %v", FederationDBFilename, lErr)
		}
		for _, pc := range snap.Circuits {
			for _, q := range pc.QueuedOutbound {
				if q.Op == OpArtifactChunk {
					t.Fatalf("ephemeral artifact_chunk frames must not be persisted to %s", FederationDBFilename)
				}
			}
		}
	} else {
		t.Fatalf("open %s: %v", FederationDBFilename, rErr)
	}

	// Complete v2 signed host_hello handshake so circuit is Online (v2).
	fed.HandleEvent(context.Background(), Event{Type: "answer", Call: cID, From: peerNum})
	hello := waitForSayOp(t, srv, cID, OpHostHello, 2*time.Second)
	peerHello := buildPeerSignedHello(t, peerID, peerNum, selfNum, generateRandomHex(32), hello.HelloNonce, nil)
	fed.HandleEvent(context.Background(), Event{Type: "say", Call: cID, From: peerNum, Text: peerHello})
	// Drain queued pre-answer chunks and reply hello.
	for i := 0; i < 4; i++ {
		select {
		case <-srv.sayCh:
		case <-time.After(100 * time.Millisecond):
		}
	}

	// 45,000 B artifact (previously truncated at 32,000 B) arrives completely UNTRUNCATED!
	art45k := strings.Repeat("Z", 45000)
	if err := fed.DispatchRemoteReview(context.Background(), "sw-r", &swarm.MemberRecord{Name: "ver1"}, &swarm.TaskRecord{Name: "t45k"}, "dig45", []byte(art45k)); err != nil {
		t.Fatalf("DispatchRemoteReview 45k: %v", err)
	}
	rev45 := waitForSayOp(t, srv, cID, OpReviewRequest, 2*time.Second)
	if len(rev45.ArtifactPreview) != 45000 || rev45.ArtifactTransferID != "" {
		t.Fatalf("expected untruncated 45000 B review_request, got previewLen=%d transferID=%q", len(rev45.ArtifactPreview), rev45.ArtifactTransferID)
	}

	// 95,000 B artifact (> 56,000 B marshaled) auto-chunks into 3 x 40 KiB chunks + compact review_request!
	art95k := bytes.Repeat([]byte("A\"B\n"), 23750) // 95,000 B with JSON-escaped quotes/newlines
	if err := fed.DispatchRemoteReview(context.Background(), "sw-r", &swarm.MemberRecord{Name: "ver1"}, &swarm.TaskRecord{Name: "t95k"}, "dig95", art95k); err != nil {
		t.Fatalf("DispatchRemoteReview 95k: %v", err)
	}
	var gotChunks []ChunkFrame
	var gotRev95 remoteOpMessage
	deadline := time.After(2 * time.Second)
	for gotRev95.NectereOp == "" {
		select {
		case s := <-srv.sayCh:
			if len(s.Text) > MaxEventTextBytes {
				t.Fatalf("wire frame exceeded MaxEventTextBytes: %d", len(s.Text))
			}
			var op remoteOpMessage
			if json.Unmarshal([]byte(s.Text), &op) == nil {
				if op.NectereOp == OpArtifactChunk && op.Chunk != nil {
					gotChunks = append(gotChunks, *op.Chunk)
				} else if op.NectereOp == OpReviewRequest && op.TaskName == "t95k" {
					gotRev95 = op
				}
			}
		case <-deadline:
			t.Fatalf("timed out waiting for chunked 95k review_request (got %d chunks)", len(gotChunks))
		}
	}
	if len(gotChunks) != 3 || gotRev95.ArtifactTransferID == "" || gotRev95.ArtifactPreview != "" {
		t.Fatalf("expected 3 chunks + transfer ref, got chunks=%d rev=%+v", len(gotChunks), gotRev95)
	}

	// Resumable ack retransmission: tell sender chunk 1 is missing -> sender retransmits ONLY chunk 1!
	ackMsg, _ := json.Marshal(remoteOpMessage{
		NectereOp: OpArtifactAck, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
		Ack: &ChunkAck{TransferID: gotRev95.ArtifactTransferID, ReceivedUpTo: 1, Missing: []int{1}},
	})
	fed.HandleEvent(context.Background(), Event{Type: "say", Call: cID, From: peerNum, Text: string(ackMsg)})
	retx := waitForSayOp(t, srv, cID, OpArtifactChunk, 2*time.Second)
	if retx.Chunk == nil || retx.Chunk.Index != 1 || retx.Chunk.TransferID != gotRev95.ArtifactTransferID {
		t.Fatalf("expected retransmission of chunk 1, got %+v", retx.Chunk)
	}

	// handleWorkReport rejects mismatched ArtifactSHA256 against reassembled chunk digest!
	badWrFrames, _, _ := SplitIntoChunks("wr-bad-sha", ChunkKindArtifact, []byte("legit-bytes"), 0)
	cFrameRaw, _ := json.Marshal(remoteOpMessage{NectereOp: OpArtifactChunk, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(), Chunk: &badWrFrames[0]})
	fed.HandleEvent(context.Background(), Event{Type: "say", Call: cID, From: peerNum, Text: string(cFrameRaw)})
	wrMismatch, _ := json.Marshal(remoteOpMessage{
		NectereOp: OpWorkReport, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
		SwarmID: "sw-r", MemberName: "ver1", TaskName: "t_mismatch",
		ArtifactTransferID: "wr-bad-sha",
		ArtifactSHA256:     strings.Repeat("0", 64),
		Outcome:            nex.WorkCompleted,
	})
	fed.HandleEvent(context.Background(), Event{Type: "say", Call: cID, From: peerNum, Text: string(wrMismatch)})
	mockSw.mu.Lock()
	if len(mockSw.reports) != 0 {
		t.Fatalf("expected work_report with mismatched ArtifactSHA256 to be rejected, got %d reports", len(mockSw.reports))
	}
	mockSw.mu.Unlock()
}

func runTestGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

// isolateComlinkEnv clears host-leaked NECTERE_COMLINK_*, NECTERE_FEDERATION_*,
// and NECTERE_HOST_* env vars for t via t.Setenv, restoring them on cleanup.
func isolateComlinkEnv(t *testing.T) {
	t.Helper()
	for _, kv := range os.Environ() {
		k, _, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		if strings.HasPrefix(k, "NECTERE_COMLINK_") ||
			strings.HasPrefix(k, "NECTERE_FEDERATION_") ||
			strings.HasPrefix(k, "NECTERE_HOST_") {
			t.Setenv(k, "")
		}
	}
}

func TestHybridCodeSyncDisjointRefsEmptyBundleAndHardening(t *testing.T) {
	isolateComlinkEnv(t)
	ctx := context.Background()

	// 1. Strict SHA, RefName, and RemoteName validation.
	if err := ValidateGitSHA(strings.Repeat("a", 40)); err != nil {
		t.Fatalf("valid SHA-1 rejected: %v", err)
	}
	if err := ValidateGitSHA(strings.Repeat("b", 64)); err != nil {
		t.Fatalf("valid SHA-256 rejected: %v", err)
	}
	for _, bad := range []string{"", "ABCDEF" + strings.Repeat("0", 34), "--upload-pack=x", strings.Repeat("a", 39)} {
		if ValidateGitSHA(bad) == nil {
			t.Fatalf("invalid SHA %q unexpectedly accepted", bad)
		}
	}
	if err := ValidateGitRefName("refs/nectere/swm-1/task_a/g1/in"); err != nil {
		t.Fatalf("valid in ref rejected: %v", err)
	}
	if err := ValidateGitRefName("refs/nectere/swm-1/task_a/g2/out"); err != nil {
		t.Fatalf("valid out ref rejected: %v", err)
	}
	for _, bad := range []string{
		"refs/heads/main",
		"refs/nectere/swm-1/task_a/g1",
		"refs/nectere/swm-1/task_a/g1/other",
		"refs/nectere/../evil/g1/in",
	} {
		if ValidateGitRefName(bad) == nil {
			t.Fatalf("invalid ref %q unexpectedly accepted", bad)
		}
	}
	for _, bad := range []string{"", "https://github.com/x/y.git", "ext::sh -c evil", "--upload-pack=sh", "../rel", "a/b"} {
		if ValidateGitRemoteName(bad) == nil {
			t.Fatalf("invalid remote %q unexpectedly accepted", bad)
		}
	}

	// Record EVERY git invocation to prove all 7 RCE -c flags and -- are ALWAYS passed.
	var obsMu sync.Mutex
	var observed [][]string
	testGitArgObserverMu.Lock()
	testGitArgObserver = func(args []string) {
		obsMu.Lock()
		observed = append(observed, args)
		obsMu.Unlock()
	}
	testGitArgObserverMu.Unlock()
	defer func() {
		testGitArgObserverMu.Lock()
		testGitArgObserver = nil
		testGitArgObserverMu.Unlock()
	}()

	// Create bare staging remote + repoA (sender) + repoB (receiver) + repoUnrelated.
	tmp := t.TempDir()
	remoteBare := filepath.Join(tmp, "staging.git")
	repoA := filepath.Join(tmp, "repoA")
	repoB := filepath.Join(tmp, "repoB")
	repoUnrelated := filepath.Join(tmp, "repoUnrelated")

	runTestGit(t, tmp, "init", "--bare", "-b", "main", remoteBare)
	runTestGit(t, tmp, "init", "-b", "main", repoA)
	runTestGit(t, repoA, "config", "user.email", "a@nectere.test")
	runTestGit(t, repoA, "config", "user.name", "Host A")
	runTestGit(t, repoA, "remote", "add", "staging", remoteBare)

	// Create 20 initial commits so RepoTips cap (<= 16) is exercised.
	for i := 1; i <= 20; i++ {
		_ = os.WriteFile(filepath.Join(repoA, "history.txt"), []byte(fmt.Sprintf("commit-%d\n", i)), 0o644)
		runTestGit(t, repoA, "add", "history.txt")
		runTestGit(t, repoA, "commit", "-m", fmt.Sprintf("init %d", i))
	}
	runTestGit(t, repoA, "push", "staging", "HEAD:refs/heads/main")
	runTestGit(t, tmp, "clone", "--origin", "staging", remoteBare, repoB)
	runTestGit(t, repoB, "config", "user.email", "b@nectere.test")
	runTestGit(t, repoB, "config", "user.name", "Host B")

	// Plant a malicious post-checkout hook in repoB to prove -c core.hooksPath=/dev/null neutralizes it!
	pwnSentinel := filepath.Join(tmp, "HOOK_PWNED")
	hookPath := filepath.Join(repoB, ".git", "hooks", "post-checkout")
	_ = os.WriteFile(hookPath, []byte("#!/bin/sh\ntouch "+pwnSentinel+"\n"), 0o755)

	// Unrelated repo for ErrNoCommonGitBase check.
	runTestGit(t, tmp, "init", "-b", "main", repoUnrelated)
	runTestGit(t, repoUnrelated, "config", "user.email", "u@nectere.test")
	runTestGit(t, repoUnrelated, "config", "user.name", "Unrelated")
	_ = os.WriteFile(filepath.Join(repoUnrelated, "u.txt"), []byte("unrelated\n"), 0o644)
	runTestGit(t, repoUnrelated, "add", "u.txt")
	runTestGit(t, repoUnrelated, "commit", "-m", "unrelated")

	// 2. Mode "none" is a pure no-op.
	noneRes, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{Mode: CodeSyncModeNone})
	if err != nil || noneRes.Spec.Mode != CodeSyncModeNone || len(noneRes.BundleBytes) != 0 {
		t.Fatalf("mode=none failed: %+v err=%v", noneRes, err)
	}

	// 3. On-demand RepoTips capped at <= 16 and identical RepoFingerprint across clones.
	fpA, tipsA, err := RepoTips(ctx, repoA, 32)
	if err != nil {
		t.Fatalf("RepoTips A: %v", err)
	}
	fpB, tipsB, err := RepoTips(ctx, repoB, 16)
	if err != nil {
		t.Fatalf("RepoTips B: %v", err)
	}
	if fpA != fpB || len(tipsA) != 16 || len(tipsB) != 16 {
		t.Fatalf("RepoTips mismatch: fpA=%s fpB=%s lenA=%d lenB=%d", fpA, fpB, len(tipsA), len(tipsB))
	}

	// 4. Zero-commit fast-path when commonBase == HEAD (skips git bundle create, TransferID == "").
	zeroRes, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitBundle, RepoDir: repoA, SwarmID: "swm-1", TaskName: "t_zero", Generation: 1, PeerTips: tipsB,
	})
	if err != nil || zeroRes.Spec.TransferID != "" || len(zeroRes.BundleBytes) != 0 || zeroRes.Spec.BaseSHA != zeroRes.Spec.CommitSHA {
		t.Fatalf("zero-commit fast-path failed: %+v err=%v", zeroRes, err)
	}
	if err := ApplyCodeSync(ctx, ApplyCodeSyncRequest{
		RepoDir: repoB, SwarmID: "swm-1", TaskName: "t_zero", Generation: 1, Spec: zeroRes.Spec, TargetBranch: "nectere-zero",
	}); err != nil {
		t.Fatalf("ApplyCodeSync zero-commit failed: %v", err)
	}

	// 5. Dirty worktree fails closed unless AutoCheckpoint=true.
	_ = os.WriteFile(filepath.Join(repoA, "dirty.txt"), []byte("uncommitted\n"), 0o644)
	if _, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitBundle, RepoDir: repoA, SwarmID: "swm-1", TaskName: "t_dirty", Generation: 1, PeerTips: tipsB,
	}); !errors.Is(err, ErrDirtyWorktree) {
		t.Fatalf("expected ErrDirtyWorktree, got %v", err)
	}
	// With AutoCheckpoint=true, stages and commits cleanly.
	if _, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitBundle, RepoDir: repoA, SwarmID: "swm-1", TaskName: "t_dirty", Generation: 1, PeerTips: tipsB, AutoCheckpoint: true,
	}); err != nil {
		t.Fatalf("AutoCheckpoint PrepareCodeSync failed: %v", err)
	}

	// 6. Detached HEAD + incremental git_bundle + isolated ref verification (ignoring poisoned FETCH_HEAD).
	runTestGit(t, repoA, "checkout", "--detach", "HEAD")
	_ = os.WriteFile(filepath.Join(repoA, "feature.txt"), []byte("detached-head-delta-v1\n"), 0o644)
	runTestGit(t, repoA, "add", "feature.txt")
	runTestGit(t, repoA, "commit", "-m", "detached commit")
	detachedSHA := runTestGit(t, repoA, "rev-parse", "HEAD")

	bundleRes, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitBundle, RepoDir: repoA, SwarmID: "swm-1", TaskName: "t_bundle", Generation: 1, PeerTips: tipsB,
	})
	if err != nil || bundleRes.Spec.Mode != CodeSyncModeGitBundle || bundleRes.Spec.CommitSHA != detachedSHA || len(bundleRes.BundleBytes) == 0 {
		t.Fatalf("PrepareCodeSync detached bundle failed: %+v err=%v", bundleRes, err)
	}
	// Poison .git/FETCH_HEAD in repoB to prove ApplyCodeSync never trusts FETCH_HEAD.
	_ = os.WriteFile(filepath.Join(repoB, ".git", "FETCH_HEAD"), []byte(strings.Repeat("0", 40)+"\t\t'bogus'\n"), 0o644)
	if err := ApplyCodeSync(ctx, ApplyCodeSyncRequest{
		RepoDir: repoB, SwarmID: "swm-1", TaskName: "t_bundle", Generation: 1,
		Spec: bundleRes.Spec, BundleBytes: bundleRes.BundleBytes, TargetBranch: "nectere-work-g1",
	}); err != nil {
		t.Fatalf("ApplyCodeSync bundle failed: %v", err)
	}
	if got := runTestGit(t, repoB, "rev-parse", "HEAD"); got != detachedSHA {
		t.Fatalf("repoB HEAD = %s, want %s", got, detachedSHA)
	}
	if _, err := os.Stat(pwnSentinel); err == nil {
		t.Fatal("SECURITY FAILURE: repository post-checkout hook executed despite core.hooksPath=/dev/null")
	}

	// Tampered CommitSHA must fail closed before fetch/checkout.
	tampered := bundleRes.Spec
	tampered.CommitSHA = tipsB[0]
	if err := ApplyCodeSync(ctx, ApplyCodeSyncRequest{
		RepoDir: repoB, SwarmID: "swm-1", TaskName: "t_bundle", Generation: 2,
		Spec: tampered, BundleBytes: bundleRes.BundleBytes,
	}); !errors.Is(err, ErrInvalidGitSpec) {
		t.Fatalf("expected ErrInvalidGitSpec on tampered CommitSHA, got %v", err)
	}

	// 7. Fail-closed ErrBundleTooLarge & ErrNoCommonGitBase when git_ref is NOT opted in on both hosts.
	if _, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitBundle, RepoDir: repoA, SwarmID: "swm-1", TaskName: "t_big", Generation: 1,
		PeerTips: tipsB, MaxBundleBytes: 16, LocalGitRemote: "staging", PeerSupportsGitRefRemote: false,
	}); !errors.Is(err, ErrBundleTooLarge) {
		t.Fatalf("expected ErrBundleTooLarge without dual opt-in, got %v", err)
	}
	_, tipsUnrel, _ := RepoTips(ctx, repoUnrelated, 16)
	if _, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitBundle, RepoDir: repoA, SwarmID: "swm-1", TaskName: "t_unrel", Generation: 1,
		PeerTips: tipsUnrel, LocalGitRemote: "", PeerSupportsGitRefRemote: true,
	}); !errors.Is(err, ErrNoCommonGitBase) {
		t.Fatalf("expected ErrNoCommonGitBase without dual opt-in, got %v", err)
	}

	// 8. Opt-in hybrid git_ref fallback with disjoint generation-scoped refs/nectere/<swarm>/<task>/g<gen>/{in,out}.
	refInRes, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitBundle, RepoDir: repoA, SwarmID: "swm-1", TaskName: "t_ref", Generation: 1,
		Direction: CodeSyncDirectionIn, PeerTips: tipsB, MaxBundleBytes: 16,
		LocalGitRemote: "staging", PeerSupportsGitRefRemote: true,
	})
	if err != nil || refInRes.Spec.Mode != CodeSyncModeGitRef || refInRes.Spec.RefName != "refs/nectere/swm-1/t_ref/g1/in" {
		t.Fatalf("hybrid git_ref in failed: %+v err=%v", refInRes, err)
	}
	if err := ApplyCodeSync(ctx, ApplyCodeSyncRequest{
		RepoDir: repoB, SwarmID: "swm-1", TaskName: "t_ref", Generation: 1,
		Spec: refInRes.Spec, TargetBranch: "nectere-ref-g1", LocalGitRemote: "staging",
	}); err != nil {
		t.Fatalf("ApplyCodeSync git_ref in failed: %v", err)
	}

	// Return direction pushes disjoint g1/out ref (zero D/F collision with g1/in), and gen 2 uses g2/in!
	_ = os.WriteFile(filepath.Join(repoB, "return.txt"), []byte("worker-return-commit\n"), 0o644)
	runTestGit(t, repoB, "add", "return.txt")
	runTestGit(t, repoB, "commit", "-m", "worker return")
	refOutRes, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitRef, RepoDir: repoB, SwarmID: "swm-1", TaskName: "t_ref", Generation: 1,
		Direction: CodeSyncDirectionOut, PeerTips: tipsA, LocalGitRemote: "staging", PeerSupportsGitRefRemote: true,
	})
	if err != nil || refOutRes.Spec.RefName != "refs/nectere/swm-1/t_ref/g1/out" {
		t.Fatalf("git_ref out failed: %+v err=%v", refOutRes, err)
	}
	refGen2Res, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitRef, RepoDir: repoA, SwarmID: "swm-1", TaskName: "t_ref", Generation: 2,
		Direction: CodeSyncDirectionIn, PeerTips: tipsB, LocalGitRemote: "staging", PeerSupportsGitRefRemote: true,
	})
	if err != nil || refGen2Res.Spec.RefName != "refs/nectere/swm-1/t_ref/g2/in" {
		t.Fatalf("git_ref g2/in failed: %+v err=%v", refGen2Res, err)
	}

	// Cleanup & orphan TTL sweeper helpers.
	if err := CleanupGitRef(ctx, repoA, "staging", refInRes.Spec.RefName); err != nil {
		t.Fatalf("CleanupGitRef: %v", err)
	}
	swept, err := SweepOrphanGitRefs(ctx, repoB, "staging", time.Minute, time.Now().Add(2*time.Hour))
	if err != nil || len(swept) == 0 {
		t.Fatalf("SweepOrphanGitRefs expected >=1 swept refs, got %v err=%v", swept, err)
	}

	// 9. Assert EVERY git command observed carried all 7 RCE -c flags AND --.
	obsMu.Lock()
	calls := append([][]string(nil), observed...)
	obsMu.Unlock()
	if len(calls) == 0 {
		t.Fatal("expected observed hardened git commands")
	}
	requiredPairs := []string{
		"core.hooksPath=/dev/null",
		"core.fsmonitor=false",
		"core.symlinks=false",
		"protocol.ext.allow=never",
		"submodule.recurse=false",
		"filter.lfs.smudge=",
		"filter.lfs.process=",
	}
	for i, argv := range calls {
		joined := strings.Join(argv, " ")
		for _, flag := range requiredPairs {
			if !strings.Contains(joined, "-c "+flag) {
				t.Fatalf("git call #%d missing -c %s: %v", i, flag, argv)
			}
		}
		hasSep := false
		for _, tok := range argv {
			if tok == "--" {
				hasSep = true
				break
			}
		}
		if !hasSep {
			t.Fatalf("git call #%d missing -- separator: %v", i, argv)
		}
	}
}

func TestTwoTierRingBackpressureNoReadLoopDeadlock(t *testing.T) {
	selfNum := "ring0000" + strings.Repeat("a", 120)
	peerNum := "ring0000" + strings.Repeat("b", 120)
	callID := fmt.Sprintf("%064x", 55)

	bpCh := make(chan BackpressureSignal, 32)
	client, srv := startFakeHandsetWithOpts(t, selfNum, []Contact{
		{Name: "peer", Number: peerNum, CommunicationApproved: true},
	}, ClientOptions{
		RingCap:              32,
		BackpressureDebounce: 25 * time.Millisecond,
		OnBackpressure: func(sig BackpressureSignal) {
			select {
			case bpCh <- sig:
			default:
			}
		},
	})
	if _, _, err := client.Register(context.Background(), 32); err != nil {
		t.Fatalf("Register: %v", err)
	}

	// Flood 80 telemetry events + 20 non-droppable control events WITHOUT consuming NextEvent().
	hbText, _ := json.Marshal(remoteOpMessage{NectereOp: OpHostHeartbeat, MsgID: "hb"})
	bdText, _ := json.Marshal(remoteOpMessage{NectereOp: OpBoardDelta, MsgID: "bd"})
	wrText, _ := json.Marshal(remoteOpMessage{NectereOp: OpWorkReport, MsgID: "wr", TaskName: "t1"})

	for i := 0; i < 40; i++ {
		srv.emitEvent(Event{Type: "say", Call: callID, From: peerNum, Text: string(hbText)})
		srv.emitEvent(Event{Type: "say", Call: callID, From: peerNum, Text: string(bdText)})
	}
	for i := 0; i < 20; i++ {
		if i%4 == 0 {
			srv.emitEvent(Event{Type: "answer", Call: callID, From: peerNum})
		} else {
			srv.emitEvent(Event{Type: "say", Call: callID, From: peerNum, Text: string(wrText)})
		}
	}

	// 1. Async backpressure worker emits debounced queue_pressure signal AND backpressure frame via SayFrame
	//    with ZERO deadlock on readLoop()!
	var sawDroppedSignal bool
	bpDeadline := time.After(2 * time.Second)
	for !sawDroppedSignal {
		select {
		case sig := <-bpCh:
			if sig.DroppedTelemetry > 0 {
				sawDroppedSignal = true
			}
		case <-bpDeadline:
			t.Fatal("timed out waiting for async BackpressureSignal with DroppedTelemetry > 0")
		}
	}
	bpOp := waitForSayOp(t, srv, callID, OpBackpressure, 2*time.Second)
	if bpOp.QueueDepth < 24 {
		t.Fatalf("expected backpressure frame with QueueDepth >= 24, got %+v", bpOp)
	}

	// 2. While ring is STILL completely saturated & unread, synchronous JSON-RPC calls (Whois + SayFrame)
	//    MUST succeed immediately — proving readLoop() never blocks or self-deadlocks!
	rpcCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	online, err := client.Whois(rpcCtx, peerNum)
	if err != nil || !online {
		t.Fatalf("Whois while ring saturated failed: online=%v err=%v", online, err)
	}
	if err := client.SayFrame(rpcCtx, callID, `{"nectere_op":"host_capacity"}`); err != nil {
		t.Fatalf("SayFrame while ring saturated failed: %v", err)
	}

	// 3. Session did NOT failSession(); all 20 control events are preserved and pop strictly before telemetry!
	select {
	case <-client.Done():
		t.Fatal("client session unexpectedly terminated under queue pressure")
	default:
	}
	waitCtrl := time.Now().Add(2 * time.Second)
	for time.Now().Before(waitCtrl) {
		cLen, _, dr := client.Ring().Stats()
		if cLen == 20 && dr > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	ctrlCount, telCount, dropped := client.Ring().Stats()
	if ctrlCount != 20 || dropped == 0 {
		t.Fatalf("expected 20 preserved control events and >0 dropped telemetry, got ctrl=%d tel=%d dropped=%d", ctrlCount, telCount, dropped)
	}
	for i := 0; i < 20; i++ {
		ev, ok := client.Ring().TryPop()
		if !ok || isTelemetryEvent(ev) {
			t.Fatalf("pop #%d expected non-droppable control event first, got ok=%v ev=%+v", i, ok, ev)
		}
	}

	// 4. Verify ev.From 128-char base36 regex enforcement in readLoop() fails closed on invalid From.
	srv.emitEvent(Event{Type: "say", Call: callID, From: "not-128-chars!", Text: "hi"})
	select {
	case <-client.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("expected readLoop to fail closed on invalid ev.From")
	}
}

func TestV1HelloTimeoutAndBoundedMsgIDDedup(t *testing.T) {
	// Verify production default constants.
	if DefaultHelloTimeout != 2*time.Second {
		t.Fatalf("DefaultHelloTimeout = %s, want 2s", DefaultHelloTimeout)
	}
	if DefaultMsgIDCacheMax != 65536 || DefaultMsgIDCacheTTL != 15*time.Minute || DefaultRemoteLeaseTimeout != 5*time.Minute {
		t.Fatalf("unexpected dedup/lease defaults: max=%d ttl=%s lease=%s", DefaultMsgIDCacheMax, DefaultMsgIDCacheTTL, DefaultRemoteLeaseTimeout)
	}

	// 1. Bounded LRU + TTL MsgID dedup cache unit verification.
	now := time.Date(2026, 12, 7, 5, 0, 0, 0, time.UTC)
	cache := newMsgIDCache(3, 15*time.Minute)
	cache.SetNowFunc(func() time.Time { return now })

	if cache.CheckAndRecord("m1") || cache.CheckAndRecord("m2") || cache.CheckAndRecord("m3") {
		t.Fatal("fresh keys unexpectedly treated as duplicates")
	}
	// Touch m1 -> m2 becomes LRU tail.
	if !cache.CheckAndRecord("m1") {
		t.Fatal("expected m1 to be detected as duplicate")
	}
	// Insert m4 -> evicts m2 (LRU tail), keeps m1 and m3.
	if cache.CheckAndRecord("m4") {
		t.Fatal("m4 should be fresh")
	}
	if cache.Len() != 3 {
		t.Fatalf("cache len = %d, want 3", cache.Len())
	}
	if cache.CheckAndRecord("m2") {
		t.Fatal("evicted LRU entry m2 should be fresh again")
	}
	// Advance past 15m TTL -> all entries expire.
	now = now.Add(16 * time.Minute)
	if cache.CheckAndRecord("m1") || cache.CheckAndRecord("m4") {
		t.Fatal("expired TTL entries should no longer match")
	}

	// 2. Deterministic v1 fallback timer pins protoVersion=1 and refuses >1 multiplexed member.
	selfNum := "v1host00" + strings.Repeat("a", 120)
	v1Peer := "v1peer00" + strings.Repeat("b", 120)
	pinnedPeer := "pinpeer0" + strings.Repeat("p", 120)
	pinnedID, _ := nex.NewIdentity()
	pinnedPub, _ := pinnedID.Public()

	client, srv := startFakeHandsetWithOpts(t, selfNum, []Contact{
		{Name: "legacy-v1", Number: v1Peer, CommunicationApproved: true},
	}, ClientOptions{})
	if _, _, err := client.Register(context.Background(), 32); err != nil {
		t.Fatalf("Register: %v", err)
	}

	mockSwarms := &mockFedSwarms{reportCh: make(chan struct{}, 4)}
	var (
		expiredMu sync.Mutex
		expired   []RemoteDispatchRecord
	)
	expiredCh := make(chan RemoteDispatchRecord, 4)
	fed := NewFederationBridgeWithOptions(client, mockSwarms, FederationOptions{
		SelfNumber:        selfNum,
		AllowedParentsRaw: fmt.Sprintf("%s=%s", pinnedPeer, pinnedPub.ID()),
		HelloTimeout:      80 * time.Millisecond,
		Hooks: FederationHooks{
			OnLeaseExpired: func(rec RemoteDispatchRecord) {
				expiredMu.Lock()
				expired = append(expired, rec)
				expiredMu.Unlock()
				select {
				case expiredCh <- rec:
				default:
				}
			},
		},
	})
	defer fed.Close()

	// Register TWO members optimistically BEFORE answer (within handshake window) and dispatch tasks to both!
	cid, err := fed.RegisterRemoteMember(context.Background(), "sw-v1", &swarm.MemberRecord{
		Name: "w1", Role: swarm.RoleWorker, ComlinkPeer: "legacy-v1",
	})
	if err != nil {
		t.Fatalf("RegisterRemoteMember w1: %v", err)
	}
	time.Sleep(5 * time.Millisecond) // ensure w1.RegisteredAt < w2.RegisteredAt
	cidExtra, err := fed.RegisterRemoteMember(context.Background(), "sw-v1", &swarm.MemberRecord{
		Name: "w2-evict", Role: swarm.RoleWorker, ComlinkPeer: "legacy-v1",
	})
	if err != nil || cidExtra != cid {
		t.Fatalf("RegisterRemoteMember w2-evict pre-answer: cid=%q err=%v", cidExtra, err)
	}
	if err := fed.DispatchRemoteTask(context.Background(), "sw-v1", &swarm.MemberRecord{Name: "w1"}, &swarm.TaskRecord{
		Name: "t_survivor", TaskID: "tid-1", Generation: 1,
	}, nil); err != nil {
		t.Fatalf("DispatchRemoteTask w1: %v", err)
	}
	if err := fed.DispatchRemoteTask(context.Background(), "sw-v1", &swarm.MemberRecord{Name: "w2-evict"}, &swarm.TaskRecord{
		Name: "t_evicted", TaskID: "tid-2", Generation: 1,
	}, nil); err != nil {
		t.Fatalf("DispatchRemoteTask w2-evict: %v", err)
	}

	fed.HandleEvent(context.Background(), Event{Type: "answer", Call: cid, From: v1Peer})
	_ = waitForSayOp(t, srv, cid, OpHostHello, 2*time.Second)

	// Wait for deterministic v1 fallback timer (no host_hello returned):
	// w1 (earliest RegisteredAt) survives and its task_dispatch flushes; w2-evict is evicted & OnLeaseExpired fires!
	select {
	case rec := <-expiredCh:
		if rec.MemberName != "w2-evict" || rec.TaskName != "t_evicted" {
			t.Fatalf("unexpected evicted lease record: %+v", rec)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for OnLeaseExpired on evicted extra v1 stream")
	}

	flushed := waitForSayOp(t, srv, cid, OpTaskDispatch, 2*time.Second)
	if flushed.TaskName != "t_survivor" || flushed.MemberName != "w1" {
		t.Fatalf("expected survivor w1 task_dispatch to flush, got %+v", flushed)
	}
	// Verify evicted stream's task_dispatch was dropped (not sent on wire).
	select {
	case extra := <-srv.sayCh:
		if strings.Contains(extra.Text, "t_evicted") {
			t.Fatalf("evicted v1 stream task_dispatch was unexpectedly sent: %s", extra.Text)
		}
	case <-time.After(60 * time.Millisecond):
	}

	info, ok := fed.CircuitInfo(v1Peer)
	if !ok || info.ProtoVersion != ComlinkProtoV1 || info.StreamCount != 1 || len(info.ActiveStreams) != 1 || info.ActiveStreams[0] != "sw-v1:w1" {
		t.Fatalf("expected v1 fallback keeping only sw-v1:w1, got %+v", info)
	}

	// Multiplexing another member onto a pinned v1 circuit MUST be refused.
	if _, err := fed.RegisterRemoteMember(context.Background(), "sw-v1", &swarm.MemberRecord{
		Name: "w3", Role: swarm.RoleWorker, ComlinkPeer: "legacy-v1",
	}); !errors.Is(err, ErrV1MultiplexUnsupported) {
		t.Fatalf("expected ErrV1MultiplexUnsupported on v1 circuit, got %v", err)
	}

	// Unauthorized work_report from evicted w2-evict MUST be rejected AND MUST NOT poison msgDedup!
	reusedMsgID := "msg-not-poisoned-1"
	unauthMsg, _ := json.Marshal(remoteOpMessage{
		NectereOp: OpWorkReport, MsgID: reusedMsgID, SwarmID: "sw-v1", MemberName: "w2-evict", TaskName: "t_evicted", Content: "spoof", Outcome: nex.WorkCompleted,
	})
	fed.HandleEvent(context.Background(), Event{Type: "say", Call: cid, From: v1Peer, Text: string(unauthMsg)})
	// Now authorized w1 sends with the same MsgID -> MUST succeed because rejected op did not record MsgID!
	authAfterReject, _ := json.Marshal(remoteOpMessage{
		NectereOp: OpWorkReport, MsgID: reusedMsgID, SwarmID: "sw-v1", MemberName: "w1", TaskName: "t_survivor", Content: "ok", Outcome: nex.WorkCompleted,
	})
	fed.HandleEvent(context.Background(), Event{Type: "say", Call: cid, From: v1Peer, Text: string(authAfterReject)})
	<-mockSwarms.reportCh
	mockSwarms.mu.Lock()
	if len(mockSwarms.reports) != 1 || mockSwarms.reports[0].Member != "w1" {
		t.Fatalf("expected authorized work_report after rejected same-MsgID to succeed, got %+v", mockSwarms.reports)
	}
	mockSwarms.mu.Unlock()

	// v2-only parent operations (blackboard_promote / child_swarm_dispatch) MUST return ErrRemoteParentUnsupported on v1.
	if err := fed.PromoteBlackboardRaw(context.Background(), v1Peer, "sw-v1", json.RawMessage(`{"id":"b1"}`)); !errors.Is(err, ErrRemoteParentUnsupported) {
		t.Fatalf("expected ErrRemoteParentUnsupported on v1 PromoteBlackboardRaw, got %v", err)
	}
	if err := fed.DispatchChildSwarmRaw(context.Background(), v1Peer, "sw-v1", "t1", "sw-c1", json.RawMessage(`{}`), nil); !errors.Is(err, ErrRemoteParentUnsupported) {
		t.Fatalf("expected ErrRemoteParentUnsupported on v1 DispatchChildSwarmRaw, got %v", err)
	}

	// Duplicate MsgID delivery over FederationBridge must execute SubmitRemoteWorkReport ONLY ONCE.
	dupMsg, _ := json.Marshal(remoteOpMessage{
		NectereOp: OpWorkReport, MsgID: "msg-fixed-dedup-1", TaskName: "t_dedup", Content: "result", Outcome: nex.WorkCompleted,
	})
	fed.HandleEvent(context.Background(), Event{Type: "say", Call: cid, From: v1Peer, Text: string(dupMsg)})
	fed.HandleEvent(context.Background(), Event{Type: "say", Call: cid, From: v1Peer, Text: string(dupMsg)})
	<-mockSwarms.reportCh
	time.Sleep(40 * time.Millisecond)
	mockSwarms.mu.Lock()
	if len(mockSwarms.reports) != 2 {
		t.Fatalf("expected MsgID dedup to submit work_report exactly once (total 2), got %d", len(mockSwarms.reports))
	}
	mockSwarms.mu.Unlock()

	// Inbound pinned parent that fails to answer v2 host_hello before timeout MUST be hung up (v1 fallback rejected).
	pinCall := fmt.Sprintf("%064x", 8801)
	fed.HandleEvent(context.Background(), Event{Type: "ring", Call: pinCall, From: pinnedPeer})
	select {
	case hu := <-srv.hangupCh:
		if hu != pinCall {
			t.Fatalf("expected hangup on pinned peer v1 timeout %s, got %s", pinCall, hu)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected hangup when pinned inbound parent failed v2 hello timeout")
	}
}

func TestPersistentCircuitRedial(t *testing.T) {
	selfNum := "redial00" + strings.Repeat("a", 120)
	peerNum := "redial00" + strings.Repeat("b", 120)
	peerID, _ := nex.NewIdentity()
	dataDir := t.TempDir()

	// Start handset #1.
	client1, srv1 := startFakeHandsetWithOpts(t, selfNum, []Contact{
		{Name: "worker-host", Number: peerNum, CommunicationApproved: true},
	}, ClientOptions{})
	if _, _, err := client1.Register(context.Background(), 32); err != nil {
		t.Fatalf("Register client1: %v", err)
	}

	var (
		reapedMu sync.Mutex
		reaped   []RemoteDispatchRecord
	)
	bridge := StartWithClientOptions(context.Background(), client1, nil, "", nil, FederationOptions{
		DataDir:            dataDir,
		SelfNumber:         selfNum,
		RedialBaseDelay:    20 * time.Millisecond,
		RedialMaxDelay:     80 * time.Millisecond,
		RemoteLeaseTimeout: 60 * time.Millisecond,
		Hooks: FederationHooks{
			OnLeaseExpired: func(rec RemoteDispatchRecord) {
				reapedMu.Lock()
				reaped = append(reaped, rec)
				reapedMu.Unlock()
			},
		},
	})
	defer bridge.Close()

	// Register worker & dispatch task while dialing -> queued outbound & persisted to comlink_federation.db!
	cid1, err := bridge.Federation.RegisterRemoteMember(context.Background(), "sw-p1", &swarm.MemberRecord{
		Name: "w1", Role: swarm.RoleWorker, ComlinkPeer: "worker-host",
	})
	if err != nil || cid1 == "" {
		t.Fatalf("RegisterRemoteMember: cid=%q err=%v", cid1, err)
	}
	if err := bridge.Federation.DispatchRemoteTask(context.Background(), "sw-p1", &swarm.MemberRecord{Name: "w1"}, &swarm.TaskRecord{
		Name: "t_persist", TaskID: "tid-1", Generation: 1, Purpose: "survive redial",
	}, nil); err != nil {
		t.Fatalf("DispatchRemoteTask: %v", err)
	}

	// Verify atomic daemon-wide <dataDir>/comlink_federation.db persisted cleanly with 0600 mode.
	statePath := filepath.Join(dataDir, FederationDBFilename)
	st, err := os.Stat(statePath)
	if err != nil {
		t.Fatalf("expected %s to exist: %v", statePath, err)
	}
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 permissions on %s, got %o", statePath, st.Mode().Perm())
	}

	// Verify a fresh FederationBridge restores persisted circuit + authorizedStreams + ActiveDispatches from disk!
	restored := NewFederationBridgeWithOptions(nil, nil, FederationOptions{DataDir: dataDir})
	defer restored.Close()
	rInfo, ok := restored.CircuitInfo(peerNum)
	if !ok || rInfo.State != CircuitReconnecting || rInfo.StreamCount != 1 || rInfo.QueuedCount != 1 {
		t.Fatalf("restored circuit mismatch: ok=%v info=%+v", ok, rInfo)
	}

	// Prepare handset #2 for Bridge's restart hook when handset #1 disconnects!
	var client2Mu sync.Mutex
	var srv2 *fakeHandsetServer
	reconnectedCh := make(chan struct{}, 1)
	bridge.SetRestartFunc(func(ctx context.Context) (*Client, string, int, error) {
		cl2, s2 := startFakeHandsetWithOpts(t, selfNum, []Contact{
			{Name: "worker-host", Number: peerNum, CommunicationApproved: true},
		}, ClientOptions{})
		num, mc, err := cl2.Register(ctx, 32)
		if err != nil {
			cl2.Close()
			return nil, "", 0, err
		}
		client2Mu.Lock()
		srv2 = s2
		client2Mu.Unlock()
		select {
		case reconnectedCh <- struct{}{}:
		default:
		}
		return cl2, num, mc, nil
	}, 20*time.Millisecond, 80*time.Millisecond)

	// Kill handset #1 -> Bridge MUST NOT ClearAll() or exit dispatchLoop(); it transitions
	// circuit to reconnecting, restarts handset #2, redials peerNum, completes v2 hello, and replays queued task_dispatch!
	_ = srv1
	client1.Close()

	select {
	case <-reconnectedCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Bridge restart hook after handset disconnect")
	}

	client2Mu.Lock()
	s2 := srv2
	client2Mu.Unlock()

	var redialedCall string
	select {
	case d := <-s2.dialCh:
		if d.To != peerNum {
			t.Fatalf("unexpected redial target %s", d.To)
		}
		redialedCall = d.Call
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for automatic exponential-backoff redial on handset #2")
	}

	// Peer answers redialed call and completes v2 handshake -> queued task_dispatch is replayed!
	s2.emitEvent(Event{Type: "answer", Call: redialedCall, From: peerNum})
	hello := waitForSayOp(t, s2, redialedCall, OpHostHello, 2*time.Second)
	pHello := buildPeerSignedHello(t, peerID, peerNum, selfNum, generateRandomHex(32), hello.HelloNonce, &HostCapacity{
		MaxLocalWorkers: 32, FreeSlots: 32,
	})
	s2.emitEvent(Event{Type: "say", Call: redialedCall, From: peerNum, Text: pHello})

	replayed := waitForSayOp(t, s2, redialedCall, OpTaskDispatch, 2*time.Second)
	if replayed.TaskName != "t_persist" || replayed.MsgID == "" {
		t.Fatalf("expected replayed task_dispatch with preserved MsgID, got %+v", replayed)
	}

	// Drop the call and verify remoteLeaseTimeout reaper reaps unrecovered active dispatches!
	s2.emitEvent(Event{Type: "hangup", Call: redialedCall, From: peerNum})
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if info, ok := bridge.Federation.CircuitInfo(peerNum); ok && info.State == CircuitReconnecting {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	expired := bridge.Federation.ReapExpiredRemoteLeases(time.Now().Add(10 * time.Minute))
	if len(expired) != 1 || expired[0].TaskName != "t_persist" {
		t.Fatalf("expected 1 reaped remote dispatch for t_persist, got %+v", expired)
	}
	reapedMu.Lock()
	if len(reaped) != 1 {
		t.Fatalf("expected OnLeaseExpired callback once, got %d", len(reaped))
	}
	reapedMu.Unlock()

	// Subtest A: Drop and redial AFTER a completed v2 handshake -> fresh host_hello (distinct nonce),
	// Online recovery, and queued frame flush!
	t.Run("RedialAfterCompletedV2Handshake", func(t *testing.T) {
		cl, srv := startFakeHandsetWithOpts(t, selfNum, []Contact{
			{Name: "v2-host", Number: peerNum, CommunicationApproved: true},
		}, ClientOptions{})
		if _, _, err := cl.Register(context.Background(), 32); err != nil {
			t.Fatalf("Register: %v", err)
		}
		br := StartWithClientOptions(context.Background(), cl, nil, "", nil, FederationOptions{
			SelfNumber:      selfNum,
			HelloTimeout:    120 * time.Millisecond,
			RedialBaseDelay: 20 * time.Millisecond,
			RedialMaxDelay:  60 * time.Millisecond,
		})
		defer br.Close()

		call1, err := br.Federation.RegisterRemoteMember(context.Background(), "sw-v2r", &swarm.MemberRecord{
			Name: "w1", Role: swarm.RoleWorker, ComlinkPeer: "v2-host",
		})
		if err != nil {
			t.Fatalf("RegisterRemoteMember: %v", err)
		}
		// Drain initial dial notification from dialCh.
		<-srv.dialCh

		// Complete initial v2 handshake on call1.
		srv.emitEvent(Event{Type: "answer", Call: call1, From: peerNum})
		hello1 := waitForSayOp(t, srv, call1, OpHostHello, 2*time.Second)
		srv.emitEvent(Event{
			Type: "say", Call: call1, From: peerNum,
			Text: buildPeerSignedHello(t, peerID, peerNum, selfNum, generateRandomHex(32), hello1.HelloNonce, nil),
		})
		dl := time.Now().Add(2 * time.Second)
		for time.Now().Before(dl) {
			if info, ok := br.Federation.CircuitInfo(peerNum); ok && info.State == CircuitOnline && info.ProtoVersion == ComlinkProtoV2 && info.HelloVerified {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if info, ok := br.Federation.CircuitInfo(peerNum); !ok || info.State != CircuitOnline || info.ProtoVersion != ComlinkProtoV2 {
			t.Fatalf("initial v2 handshake did not reach Online: ok=%v info=%+v", ok, info)
		}

		// Hangup established v2 call -> transitions to reconnecting & auto-redials call2.
		srv.emitEvent(Event{Type: "hangup", Call: call1, From: peerNum})
		var call2 string
		select {
		case d := <-srv.dialCh:
			call2 = d.Call
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for redial after completed v2 hangup")
		}
		if call2 == call1 {
			t.Fatalf("expected distinct redialed callID, got %s", call2)
		}

		// Queue task_dispatch while call2 is dialing/handshaking.
		if err := br.Federation.DispatchRemoteTask(context.Background(), "sw-v2r", &swarm.MemberRecord{Name: "w1"}, &swarm.TaskRecord{
			Name: "t_after_v2_redial", TaskID: "tid-v2r", Generation: 1,
		}, nil); err != nil {
			t.Fatalf("DispatchRemoteTask after redial: %v", err)
		}

		// Answer call2 -> MUST emit a FRESH host_hello with a distinct nonce (never stall or reuse hello1.HelloNonce!).
		srv.emitEvent(Event{Type: "answer", Call: call2, From: peerNum})
		hello2 := waitForSayOp(t, srv, call2, OpHostHello, 2*time.Second)
		if hello2.HelloNonce == "" || hello2.HelloNonce == hello1.HelloNonce {
			t.Fatalf("expected fresh distinct hello_nonce on redialed call2, got %q (prev %q)", hello2.HelloNonce, hello1.HelloNonce)
		}
		srv.emitEvent(Event{
			Type: "say", Call: call2, From: peerNum,
			Text: buildPeerSignedHello(t, peerID, peerNum, selfNum, generateRandomHex(32), hello2.HelloNonce, nil),
		})
		flushed := waitForSayOp(t, srv, call2, OpTaskDispatch, 2*time.Second)
		if flushed.TaskName != "t_after_v2_redial" {
			t.Fatalf("expected queued task_dispatch flushed on redialed v2 call2, got %+v", flushed)
		}
		if info, ok := br.Federation.CircuitInfo(peerNum); !ok || info.State != CircuitOnline || info.ProtoVersion != ComlinkProtoV2 || !info.HelloVerified {
			t.Fatalf("expected redialed v2 circuit Online & verified, got ok=%v info=%+v", ok, info)
		}
	})

	// Subtest B: Drop and redial AFTER a v1 timeout -> fresh host_hello, fresh v1 timeout -> Online + queue flush!
	t.Run("RedialAfterV1Timeout", func(t *testing.T) {
		cl, srv := startFakeHandsetWithOpts(t, selfNum, []Contact{
			{Name: "v1-host", Number: peerNum, CommunicationApproved: true},
		}, ClientOptions{})
		if _, _, err := cl.Register(context.Background(), 32); err != nil {
			t.Fatalf("Register: %v", err)
		}
		br := StartWithClientOptions(context.Background(), cl, nil, "", nil, FederationOptions{
			SelfNumber:      selfNum,
			HelloTimeout:    80 * time.Millisecond,
			RedialBaseDelay: 20 * time.Millisecond,
			RedialMaxDelay:  60 * time.Millisecond,
		})
		defer br.Close()

		call1, err := br.Federation.RegisterRemoteMember(context.Background(), "sw-v1r", &swarm.MemberRecord{
			Name: "w1", Role: swarm.RoleWorker, ComlinkPeer: "v1-host",
		})
		if err != nil {
			t.Fatalf("RegisterRemoteMember: %v", err)
		}
		<-srv.dialCh

		// Answer call1 and let v1 timeout pin protoVersion=1.
		srv.emitEvent(Event{Type: "answer", Call: call1, From: peerNum})
		hello1 := waitForSayOp(t, srv, call1, OpHostHello, 2*time.Second)
		dl := time.Now().Add(2 * time.Second)
		for time.Now().Before(dl) {
			if info, ok := br.Federation.CircuitInfo(peerNum); ok && info.State == CircuitOnline && info.ProtoVersion == ComlinkProtoV1 {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if info, ok := br.Federation.CircuitInfo(peerNum); !ok || info.State != CircuitOnline || info.ProtoVersion != ComlinkProtoV1 {
			t.Fatalf("initial v1 timeout did not reach Online: ok=%v info=%+v", ok, info)
		}

		// Hangup established v1 call -> auto-redials call2.
		srv.emitEvent(Event{Type: "hangup", Call: call1, From: peerNum})
		var call2 string
		select {
		case d := <-srv.dialCh:
			call2 = d.Call
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for redial after v1 hangup")
		}

		// Queue task_dispatch while reconnecting/dialing call2.
		if err := br.Federation.DispatchRemoteTask(context.Background(), "sw-v1r", &swarm.MemberRecord{Name: "w1"}, &swarm.TaskRecord{
			Name: "t_after_v1_redial", TaskID: "tid-v1r", Generation: 1,
		}, nil); err != nil {
			t.Fatalf("DispatchRemoteTask after v1 redial: %v", err)
		}

		// Answer call2 -> MUST emit fresh host_hello (distinct nonce), then v1 timeout MUST bring circuit
		// back to Online (ProtoVersion=1) and flush queued task_dispatch!
		srv.emitEvent(Event{Type: "answer", Call: call2, From: peerNum})
		hello2 := waitForSayOp(t, srv, call2, OpHostHello, 2*time.Second)
		if hello2.HelloNonce == "" || hello2.HelloNonce == hello1.HelloNonce {
			t.Fatalf("expected fresh distinct hello_nonce on redialed v1 call2, got %q (prev %q)", hello2.HelloNonce, hello1.HelloNonce)
		}
		flushed := waitForSayOp(t, srv, call2, OpTaskDispatch, 2*time.Second)
		if flushed.TaskName != "t_after_v1_redial" {
			t.Fatalf("expected queued task_dispatch flushed after v1 timeout on redialed call2, got %+v", flushed)
		}
		if info, ok := br.Federation.CircuitInfo(peerNum); !ok || info.State != CircuitOnline || info.ProtoVersion != ComlinkProtoV1 {
			t.Fatalf("expected redialed v1 circuit Online (proto=1), got ok=%v info=%+v", ok, info)
		}
	})
}

func TestDaemonIdentityPersistenceAndRestartReconnect(t *testing.T) {
	dataDir := t.TempDir()
	selfNum := "host" + strings.Repeat("1", 124)
	peerNum := "peer" + strings.Repeat("2", 124)

	fed1 := NewFederationBridgeWithOptions(nil, nil, FederationOptions{
		SelfNumber: selfNum,
		DataDir:    dataDir,
	})
	pub1 := fed1.DaemonPublic().ID()
	fed1.Close()
	if pub1 == "" {
		t.Fatal("expected non-empty persisted daemon public ID")
	}
	keyPath := filepath.Join(dataDir, FederationDaemonKeyFilename)
	st, err := os.Stat(keyPath)
	if err != nil {
		t.Fatalf("expected %s to exist: %v", keyPath, err)
	}
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 permissions on %s, got %o", keyPath, st.Mode().Perm())
	}

	fed2 := NewFederationBridgeWithOptions(nil, nil, FederationOptions{
		SelfNumber: selfNum,
		DataDir:    dataDir,
	})
	defer fed2.Close()
	if got := fed2.DaemonPublic().ID(); got != pub1 {
		t.Fatalf("expected persisted DaemonPublic %q across restarts, got %q", pub1, got)
	}

	// Verify an unpinned peer restarting with a new DaemonIdentity reconnects cleanly on a new callID,
	// while changing keys mid-circuit on the SAME callID still fails closed.
	client, _, srv := startFakeHandset(t, selfNum, []Contact{
		{Name: "peer", Number: peerNum, CommunicationApproved: true},
	})
	fed := NewFederationBridgeWithOptions(client, nil, FederationOptions{
		SelfNumber:        selfNum,
		DataDir:           t.TempDir(),
		WorkspacePeersRaw: peerNum,
		RedialBaseDelay:   10 * time.Millisecond,
		RedialMaxDelay:    20 * time.Millisecond,
	})
	defer fed.Close()

	peerID1, _ := nex.NewIdentity()
	peerID2, _ := nex.NewIdentity()
	peerID3, _ := nex.NewIdentity()
	pub2, _ := peerID2.Public()

	call1 := strings.Repeat("a", 64)
	fed.HandleEvent(context.Background(), Event{Type: "ring", Call: call1, From: peerNum})
	hello1 := waitForSayOp(t, srv, call1, OpHostHello, 2*time.Second)
	fed.HandleEvent(context.Background(), Event{
		Type: "say",
		Call: call1,
		From: peerNum,
		Text: buildPeerSignedHello(t, peerID1, peerNum, selfNum, generateRandomHex(32), hello1.HelloNonce, nil),
	})
	waitCondition(t, 2*time.Second, "call1 online", func() bool {
		info, ok := fed.CircuitInfo(peerNum)
		return ok && info.State == CircuitOnline && info.HelloVerified
	})

	// Same callID + different key MUST be rejected mid-circuit and hang up call1.
	fed.HandleEvent(context.Background(), Event{
		Type: "say",
		Call: call1,
		From: peerNum,
		Text: buildPeerSignedHello(t, peerID3, peerNum, selfNum, generateRandomHex(32), hello1.HelloNonce, nil),
	})
	select {
	case hu := <-srv.hangupCh:
		if hu != call1 {
			t.Fatalf("expected hangup on %s after mid-circuit key change, got %s", call1, hu)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for hangup after mid-circuit key change")
	}

	// Simulate peer daemon restarting with peerID2 on a brand-new call2.
	fed.HandleEvent(context.Background(), Event{Type: "hangup", Call: call1, From: peerNum})
	call2 := strings.Repeat("b", 64)
	fed.HandleEvent(context.Background(), Event{Type: "ring", Call: call2, From: peerNum})
	hello2 := waitForSayOp(t, srv, call2, OpHostHello, 2*time.Second)
	fed.HandleEvent(context.Background(), Event{
		Type: "say",
		Call: call2,
		From: peerNum,
		Text: buildPeerSignedHello(t, peerID2, peerNum, selfNum, generateRandomHex(32), hello2.HelloNonce, nil),
	})
	waitCondition(t, 2*time.Second, "call2 online with peerID2", func() bool {
		info, ok := fed.CircuitInfo(peerNum)
		return ok && info.State == CircuitOnline && info.HelloVerified && info.PeerPubID == pub2.ID()
	})
}

func TestOutboundTransferCache_SuppressesAckStorm(t *testing.T) {
	now := time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC)
	cache := newOutboundTransferCache(5 * time.Minute)
	cache.nowFunc = func() time.Time { return now }

	frames := make([]ChunkFrame, 10)
	for i := range frames {
		frames[i] = ChunkFrame{TransferID: "xfer-storm", Index: i, Total: 10, Kind: ChunkKindGitBundle}
	}
	peer := "corp0001peer"
	cache.Put("xfer-storm", &outboundTransfer{
		peerNumber: peer,
		swarmID:    "swm-1",
		memberName: "w1",
		taskName:   "t1",
		kind:       ChunkKindGitBundle,
		totalBytes: 400 * 1024,
		frames:     frames,
	})

	// 1. Before MarkSendDone, per-chunk progress ACKs must emit ZERO retransmits.
	got, _, _, _, ok := cache.TakeRetransmitFrames("xfer-storm", peer, 1, []int{1, 2, 3, 4, 5, 6, 7, 8, 9})
	if !ok || len(got) != 0 {
		t.Fatalf("expected 0 retransmits while sendDone=false, got %d (ok=%v)", len(got), ok)
	}

	// 2. After MarkSendDone, unpatched-peer trailing-suffix ACKs within cooldown must emit ZERO retransmits.
	cache.MarkSendDone("xfer-storm")
	for recvUpTo := 1; recvUpTo < 10; recvUpTo++ {
		var suffix []int
		for j := recvUpTo; j < 10; j++ {
			suffix = append(suffix, j)
		}
		got, _, _, _, ok = cache.TakeRetransmitFrames("xfer-storm", peer, recvUpTo, suffix)
		if !ok || len(got) != 0 {
			t.Fatalf("recvUpTo=%d: expected 0 retransmits on trailing suffix within cooldown, got %d", recvUpTo, len(got))
		}
	}

	// 3. Genuine interior gap (chunk 2 received, chunk 1 missing, [3..9] still in flight) retransmits ONLY chunk 1.
	got, _, _, _, ok = cache.TakeRetransmitFrames("xfer-storm", peer, 1, []int{1, 1, 3, 4, 5, 6, 7, 8, 9})
	if !ok || len(got) != 1 || got[0].Index != 1 {
		t.Fatalf("expected only interior gap chunk 1 retransmitted, got %+v", got)
	}

	// 4. Repeat ACK for chunk 1 inside cooldown is suppressed.
	now = now.Add(2 * time.Second)
	got, _, _, _, ok = cache.TakeRetransmitFrames("xfer-storm", peer, 1, []int{1, 3, 4, 5, 6, 7, 8, 9})
	if !ok || len(got) != 0 {
		t.Fatalf("expected cooldown to suppress duplicate interior gap retransmit, got %d", len(got))
	}

	// 5. After cooldown elapses, genuinely stalled trailing chunk 9 retransmits once.
	now = now.Add(DefaultChunkRetransmitCooldown)
	got, _, _, _, ok = cache.TakeRetransmitFrames("xfer-storm", peer, 9, []int{9})
	if !ok || len(got) != 1 || got[0].Index != 9 {
		t.Fatalf("expected stalled trailing chunk 9 after cooldown, got %+v", got)
	}

	// 6. Post-redial resume bypasses cooldown once, then re-arms cooldown.
	cache.MarkPeerResumed(peer)
	got, _, _, _, ok = cache.TakeRetransmitFrames("xfer-storm", peer, 8, []int{8, 9})
	if !ok || len(got) != 2 {
		t.Fatalf("expected immediate 2-chunk retransmit after redial resume, got %d", len(got))
	}
	got, _, _, _, ok = cache.TakeRetransmitFrames("xfer-storm", peer, 8, []int{8, 9})
	if !ok || len(got) != 0 {
		t.Fatalf("expected post-redial bypass to reset after first retransmit, got %d", len(got))
	}
}

func TestHandleArtifactChunk_EmitsOnlyTerminalAck(t *testing.T) {
	selfNum := "acktest0" + strings.Repeat("a", 120)
	peerNum := "acktest0" + strings.Repeat("b", 120)
	client, _, srv := startFakeHandset(t, selfNum, []Contact{
		{Name: "peer", Number: peerNum, CommunicationApproved: true},
	})
	fed := NewFederationBridgeWithOptions(client, nil, FederationOptions{
		SelfNumber:        selfNum,
		DataDir:           t.TempDir(),
		AllowedParentsRaw: peerNum,
		MaxTransferBytes:  4 << 20,
	})
	defer fed.Close()

	peerID, _ := nex.NewIdentity()
	callID := strings.Repeat("c", 64)
	fed.HandleEvent(context.Background(), Event{Type: "ring", Call: callID, From: peerNum})
	hello := waitForSayOp(t, srv, callID, OpHostHello, 2*time.Second)
	fed.HandleEvent(context.Background(), Event{
		Type: "say",
		Call: callID,
		From: peerNum,
		Text: buildPeerSignedHello(t, peerID, peerNum, selfNum, generateRandomHex(32), hello.HelloNonce, nil),
	})
	waitCondition(t, 2*time.Second, "call online", func() bool {
		info, ok := fed.CircuitInfo(peerNum)
		return ok && info.State == CircuitOnline && info.HelloVerified
	})
	// Drain any handshake control frames before streaming chunks.
	for {
		select {
		case <-srv.sayCh:
		default:
			goto drained
		}
	}
drained:
	payload := bytes.Repeat([]byte("chunk-ack-storm-regression-"), 4000) // ~108 KiB -> 3 chunks
	frames, _, err := SplitIntoChunks("xfer-term-ack", ChunkKindGitBundle, payload, 0)
	if err != nil || len(frames) != 3 {
		t.Fatalf("SplitIntoChunks: len=%d err=%v", len(frames), err)
	}

	// Deliver chunks 0 and 1: receiver must NOT emit intermediate per-chunk ACKs.
	for i := 0; i < 2; i++ {
		raw, _ := json.Marshal(remoteOpMessage{
			NectereOp: OpArtifactChunk, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
			SwarmID: "swm-ack", MemberName: "w1", TaskName: "t1", Chunk: &frames[i],
		})
		fed.HandleEvent(context.Background(), Event{Type: "say", Call: callID, From: peerNum, Text: string(raw)})
	}
	select {
	case s := <-srv.sayCh:
		t.Fatalf("unexpected intermediate ACK frame before completion: %s", s.Text)
	case <-time.After(120 * time.Millisecond):
	}

	// Deliver final chunk 2: receiver emits exactly one Complete=true ACK.
	raw, _ := json.Marshal(remoteOpMessage{
		NectereOp: OpArtifactChunk, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
		SwarmID: "swm-ack", MemberName: "w1", TaskName: "t1", Chunk: &frames[2],
	})
	fed.HandleEvent(context.Background(), Event{Type: "say", Call: callID, From: peerNum, Text: string(raw)})
	ackOp := waitForSayOp(t, srv, callID, OpArtifactAck, 2*time.Second)
	if ackOp.Ack == nil || !ackOp.Ack.Complete || ackOp.Ack.TransferID != "xfer-term-ack" {
		t.Fatalf("expected terminal complete ACK, got %+v", ackOp.Ack)
	}
}
