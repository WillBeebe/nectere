package comlinkbridge

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

type fakeHandsetServer struct {
	mu                                                              sync.Mutex
	w                                                               io.Writer
	seq                                                             uint64
	maxCallsReg, nextCallIdx, dialCount                             int
	selfNumber                                                      string
	calls                                                           map[string]string
	online                                                          map[string]bool
	contacts                                                        []Contact
	says                                                            []struct{ Call, Text string }
	agreementsOpen                                                  []map[string]any
	answeredCalls, rejectedCalls, hungupCalls                       []string
	sayCh                                                           chan struct{ Call, Text string }
	dialCh                                                          chan struct{ Call, To string }
	rejectCh, hangupCh                                              chan string
	whoisResponses                                                  map[string]any
	registeredProfile, updatedProfile                               *IntroductionProfile
	dialOutcome, sayOutcome                                         *DeliveryEnvelope
	advertiseOutcomes, sayIsError, malformedPacketOK, defaultOnline bool
	beforeAnswerReply                                               func(callID string)
	onDial                                                          func(to string, emit func(Event)) string
}

func startDuplexPair(t *testing.T, numA, numB, labelA, labelB string) (*duplexBridgeEndpoint, *duplexBridgeEndpoint) {
	t.Helper()
	epA, epB := startDuplexEndpoint(t, numA, peerContacts(labelB, numB)), startDuplexEndpoint(t, numB, peerContacts(labelA, numA))
	wireDuplexEndpoints(epA, epB)
	return epA, epB
}

func startFakeHandsetWithOpts(t *testing.T, selfNumber string, contacts []Contact, opts ClientOptions) (*Client, *fakeHandsetServer) {
	t.Helper()
	return startFakeHandsetConfigured(t, selfNumber, contacts, opts, false, false, nil, nil)
}

func startFakeHandset(t *testing.T, selfNumber string, contacts []Contact) (*Client, chan Event, *fakeHandsetServer) {
	t.Helper()
	events := make(chan Event, MaxEventQueueCap)
	client, srv := startFakeHandsetWithOpts(t, selfNumber, contacts, ClientOptions{Events: events})
	return client, events, srv
}

func startRegisteredHandset(t *testing.T, selfNumber string, contacts []Contact, opts ClientOptions, maxCalls int) (*Client, *fakeHandsetServer) {
	t.Helper()
	cl, srv := startFakeHandsetWithOpts(t, selfNumber, contacts, opts)
	mustReg(t, cl, maxCalls)
	return cl, srv
}

func startCL2FakeHandset(t *testing.T, selfNumber string, advertiseOutcomes bool, contacts []Contact) (*Client, *fakeHandsetServer) {
	t.Helper()
	return startFakeHandsetConfigured(t, selfNumber, contacts, ClientOptions{}, advertiseOutcomes, false, nil, nil)
}

func startControllableAnswerHandset(t *testing.T, selfNumber string, beforeAnswerReply func(callID string)) (*Client, chan string, chan string) {
	cl, hu, rej, _ := startControllableGlareHandset(t, selfNumber, beforeAnswerReply, nil)
	return cl, hu, rej
}

func startControllableGlareHandset(t *testing.T, selfNumber string, beforeAnswerReply func(callID string), onDial func(to string, emit func(Event)) string) (*Client, chan string, chan string, func(Event)) {
	t.Helper()
	cl, srv := startFakeHandsetConfigured(t, selfNumber, nil, ClientOptions{}, false, true, beforeAnswerReply, onDial)
	mustReg(t, cl, DefaultMaxCalls)
	return cl, srv.hangupCh, srv.rejectCh, srv.emitEvent
}

func startFakeHandsetConfigured(t *testing.T, selfNumber string, contacts []Contact, opts ClientOptions, advertiseOutcomes, defaultOnline bool, beforeAnswer func(string), onDial func(string, func(Event)) string) (*Client, *fakeHandsetServer) {
	t.Helper()
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()
	srv := &fakeHandsetServer{
		w: s2cW, selfNumber: selfNumber, contacts: contacts, calls: map[string]string{}, online: map[string]bool{},
		whoisResponses: map[string]any{}, sayCh: make(chan struct{ Call, Text string }, 256), dialCh: make(chan struct{ Call, To string }, 64),
		rejectCh: make(chan string, 32), hangupCh: make(chan string, 32), advertiseOutcomes: advertiseOutcomes, defaultOnline: defaultOnline, beforeAnswerReply: beforeAnswer, onDial: onDial,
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
				ID     *int64 `json:"id"`
				Method string `json:"method"`
				Params struct {
					Name      string         `json:"name"`
					Arguments map[string]any `json:"arguments"`
				} `json:"params"`
			}
			if json.Unmarshal(sc.Bytes(), &req) != nil || req.ID == nil {
				continue
			}
			if req.Method == "initialize" {
				exp := map[string]any{EventCapability: map[string]int{"version": EventVersion}}
				if srv.advertiseOutcomes {
					exp[OutcomesCapability] = map[string]int{"version": OutcomesVersion}
				}
				srv.writeJSON(map[string]any{"jsonrpc": "2.0", "id": *req.ID, "result": map[string]any{"protocolVersion": "2025-06-18", "capabilities": map[string]any{"experimental": exp}}})
			} else if req.Method == "tools/call" {
				srv.handleToolCall(*req.ID, req.Params.Name, req.Params.Arguments)
			}
		}
	}()
	client, err := ConnectPipes(context.Background(), s2cR, c2sW, opts)
	must(t, err)
	t.Cleanup(func() { client.Close(); _ = c2sR.Close() })
	return client, srv
}

func (s *fakeHandsetServer) writeJSON(v any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_ = json.NewEncoder(s.w).Encode(v)
}

func (s *fakeHandsetServer) emitEvent(ev Event) {
	// The client expects sequence numbers in wire order, including when the
	// router delivers an answer and a handshake frame concurrently.
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	ev.Version, ev.Seq = EventVersion, s.seq
	raw, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": EventNotification, "params": ev})
	_, _ = s.w.Write(append(raw, '\n'))
}

func TestFakeHandsetConcurrentEventsPreserveWireOrder(t *testing.T) {
	var wire bytes.Buffer
	handset := fakeHandsetServer{w: &wire}
	const count = 64
	start := make(chan struct{})
	var senders sync.WaitGroup
	for range count {
		senders.Go(func() {
			<-start
			handset.emitEvent(Event{Type: "answer"})
		})
	}
	close(start)
	senders.Wait()

	decoder := json.NewDecoder(&wire)
	for want := uint64(1); want <= count; want++ {
		var frame struct{ Params Event }
		if err := decoder.Decode(&frame); err != nil {
			t.Fatalf("event %d: %v", want, err)
		}
		if frame.Params.Seq != want {
			t.Fatalf("event %d on the wire has sequence %d", want, frame.Params.Seq)
		}
	}
}

func peerContacts(pairs ...string) []Contact {
	out := make([]Contact, 0, len(pairs)/2)
	for i := 0; i+1 < len(pairs); i += 2 {
		out = append(out, Contact{Name: pairs[i], Number: pairs[i+1], CommunicationApproved: true})
	}
	return out
}

func (s *fakeHandsetServer) counts() (dials, agreements int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dialCount, len(s.agreementsOpen)
}

func trySend[T any](ch chan T, v T) {
	if ch != nil {
		select {
		case ch <- v:
		default:
		}
	}
}

func (s *fakeHandsetServer) handleToolCall(id int64, name string, args map[string]any) {
	reply := func(isErr bool, sc any) {
		s.writeJSON(map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{"structuredContent": sc, "isError": isErr}})
	}
	str := func(k string) string { v, _ := args[k].(string); return v }
	ack := func(strict bool, cid string, seq uint64, fb any) any {
		if s.advertiseOutcomes && (!strict || !s.malformedPacketOK) {
			return DeliveryEnvelope{Outcome: OutcomeSwitchAccepted, Call: cid, Seq: seq}
		}
		return fb
	}
	asyncCall := func(fn func() any) { s.mu.Unlock(); go func() { reply(false, fn()) }() }

	s.mu.Lock()
	var sc any = map[string]any{"ok": true}
	var isErr bool
	var postSend func()
	switch name {
	case "register":
		mc := 1
		if v, ok := args["max_calls"].(float64); ok && int(v) > 0 {
			mc = int(v)
		}
		s.maxCallsReg, sc = mc, map[string]any{"number": s.selfNumber, "max_calls": mc}
		if n, ok := args["name"].(string); ok {
			s.registeredProfile = &IntroductionProfile{Name: n, Bio: str("bio")}
		}
	case "contacts_list":
		sc = map[string]any{"contacts": append([]Contact(nil), s.contacts...)}
	case "update_profile":
		prof := IntroductionProfile{Name: str("name"), Bio: str("bio")}
		s.updatedProfile, sc = &prof, map[string]any{"updated": true, "introduction": prof}
	case "whois":
		if sc = s.whoisResponses[str("number")]; sc == nil {
			sc = map[string]any{"online": s.defaultOnline || s.online[str("number")]}
		}
	case "dial":
		to := str("to")
		if s.dialOutcome != nil {
			env := *s.dialOutcome
			if isErr, sc = env.Outcome != OutcomeSwitchAccepted, env; env.Call != "" && !isErr {
				s.calls[env.Call] = to
			}
		} else if s.onDial != nil {
			fn := s.onDial
			asyncCall(func() any { return map[string]any{"call": fn(to, s.emitEvent)} })
			return
		} else {
			s.nextCallIdx++
			s.dialCount++
			cid := fmt.Sprintf("%064x", s.nextCallIdx)
			s.calls[cid], sc = to, ack(true, cid, 1, map[string]any{"call": cid, "ok": true})
			postSend = func() { trySend(s.dialCh, struct{ Call, To string }{cid, to}) }
		}
	case "say":
		cid, rec := str("call"), struct{ Call, Text string }{str("call"), str("text")}
		s.says, sc = append(s.says, rec), ack(true, cid, 2, map[string]any{"sent": true})
		if s.sayOutcome != nil {
			env := *s.sayOutcome
			if env.Call == "" {
				env.Call = cid
			}
			sc, isErr = env, s.sayIsError || env.Outcome != OutcomeSwitchAccepted
		}
		postSend = func() { trySend(s.sayCh, rec) }
	case "answer":
		cid := str("call")
		s.answeredCalls = append(s.answeredCalls, cid)
		if s.beforeAnswerReply != nil {
			before := s.beforeAnswerReply
			asyncCall(func() any { before(cid); return ack(false, cid, 3, map[string]any{"ok": true}) })
			return
		}
		sc = ack(false, cid, 3, map[string]any{"ok": true})
	case "reject", "hangup":
		cid, ch := str("call"), s.hangupCh
		if name == "reject" {
			s.rejectedCalls, ch = append(s.rejectedCalls, cid), s.rejectCh
		} else {
			s.hungupCalls = append(s.hungupCalls, cid)
		}
		sc, postSend = ack(false, cid, 3, map[string]any{"ok": true}), func() { trySend(ch, cid) }
	case "agreement_open":
		s.agreementsOpen, sc = append(s.agreementsOpen, maps.Clone(args)), map[string]any{"agreement": map[string]any{"agreement_id": "proto-remote-1", "phase": "proposed"}, "sent": true}
	}
	s.mu.Unlock()
	if postSend != nil {
		postSend()
	}
	reply(isErr, sc)
}

func waitForSayOp(t *testing.T, srv *fakeHandsetServer, wantCall, wantOp string, timeout time.Duration) remoteOpMessage {
	t.Helper()
	deadline := time.After(timeout)
	var skipped []struct{ Call, Text string }
	defer func() {
		for _, rec := range skipped {
			trySend(srv.sayCh, rec)
		}
	}()
	for {
		select {
		case rec := <-srv.sayCh:
			var op remoteOpMessage
			if (wantCall == "" || rec.Call == wantCall) && json.Unmarshal([]byte(rec.Text), &op) == nil && op.NectereOp == wantOp {
				return op
			}
			skipped = append(skipped, rec)
		case <-deadline:
			t.Fatalf("timed out waiting for say op=%q call=%q", wantOp, wantCall)
		}
	}
}

func buildPeerSignedHello(t *testing.T, peerID nex.Identity, peerNum, targetNum, peerNonce, echoNonce string, cap *HostCapacity) string {
	t.Helper()
	pub, err := peerID.Public()
	must(t, err)
	sig := nex.Sign(peerID, helloSignDomain, signedHelloPayload{SenderNumber: peerNum, PeerNumber: targetNum, Nonce: peerNonce, EchoNonce: echoNonce, ProtoVersion: ComlinkProtoV2})
	return mustMarshalOp(remoteOpMessage{NectereOp: OpHostHello, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(), DaemonPub: &pub, HelloNonce: peerNonce, EchoNonce: echoNonce, HelloSig: sig, TargetNumber: targetNum, Capacity: cap})
}

func completeV2Hello(t *testing.T, srv *fakeHandsetServer, fed *FederationBridge, eventType, callID string, peerID nex.Identity, peerNum, selfNum string, cap *HostCapacity) remoteOpMessage {
	t.Helper()
	emit := func(ev Event) {
		if fed != nil {
			fed.HandleEvent(context.Background(), ev)
		} else {
			srv.emitEvent(ev)
		}
	}
	emit(Event{Type: eventType, Call: callID, From: peerNum})
	hello := waitForSayOp(t, srv, callID, OpHostHello, 2*time.Second)
	emit(Event{Type: "say", Call: callID, From: peerNum, Text: buildPeerSignedHello(t, peerID, peerNum, selfNum, generateRandomHex(32), hello.HelloNonce, cap)})
	return hello
}

func waitCircuitOnline(t *testing.T, fed *FederationBridge, peerNum string, wantProto int, wantVerified bool) {
	t.Helper()
	waitCondition(t, 2*time.Second, peerNum+" online", func() bool {
		info, ok := fed.CircuitInfo(peerNum)
		return ok && info.State == CircuitOnline && (wantProto == 0 || info.ProtoVersion == wantProto) && (!wantVerified || info.HelloVerified)
	})
}

func mustRegMember(t *testing.T, fed *FederationBridge, swID, name, role, peer string) string {
	t.Helper()
	cid, err := fed.RegisterRemoteMember(context.Background(), swID, &swarm.MemberRecord{Name: name, Role: role, ComlinkPeer: peer})
	must(t, err)
	return cid
}

func bringOnlineV2(t *testing.T, fed *FederationBridge, srv *fakeHandsetServer, swID, member, peerLabel, peerNum, selfNum string, id nex.Identity, cap *HostCapacity) string {
	t.Helper()
	cid := mustRegMember(t, fed, swID, member, swarm.RoleWorker, peerLabel)
	completeV2Hello(t, srv, nil, "answer", cid, id, peerNum, selfNum, cap)
	waitCircuitOnline(t, fed, peerNum, ComlinkProtoV2, true)
	return cid
}

func drainChan[T any](ch <-chan T, maxCount int, wait time.Duration) {
	for range maxCount {
		select {
		case <-ch:
		case <-time.After(wait):
			return
		}
	}
}

func startEscalationLoop(t *testing.T, cl *Client, esc *EscalationBridge) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() {
		for ev, ok := cl.NextEvent(ctx); ok; ev, ok = cl.NextEvent(ctx) {
			esc.HandleEvent(ctx, ev)
		}
	}()
}

func isolateComlinkEnv(t *testing.T) {
	t.Helper()
	for _, kv := range os.Environ() {
		if k, _, ok := strings.Cut(kv, "="); ok && (strings.HasPrefix(k, "NECTERE_COMLINK_") || strings.HasPrefix(k, "NECTERE_FEDERATION_") || strings.HasPrefix(k, "NECTERE_HOST_")) {
			t.Setenv(k, "")
		}
	}
}

type recAttn struct {
	SwarmID, EventID, Answer string
	Allow                    bool
}

type mockAttentionSwarms struct {
	mu       sync.Mutex
	resolved []recAttn
	doneCh   chan struct{}
}

func (m *mockAttentionSwarms) ResolvePendingAttention(_ context.Context, swarmID, eventID string, allow bool, answerText string) error {
	m.mu.Lock()
	m.resolved = append(m.resolved, recAttn{swarmID, eventID, answerText, allow})
	m.mu.Unlock()
	trySend(m.doneCh, struct{}{})
	return nil
}
func (m *mockAttentionSwarms) PostBoard(_ swarm.PostBoardRequest) (*swarm.BoardEntry, error) {
	trySend(m.doneCh, struct{}{})
	return &swarm.BoardEntry{Seq: 1}, nil
}

type mockFedSwarms struct {
	mu                 sync.Mutex
	reports            []struct{ Member string }
	reviews            []struct{ Member string }
	reportCh, reviewCh chan struct{}
}

func (m *mockFedSwarms) SubmitRemoteWorkReport(_, memberName, taskName, _, _, _ string, _ nex.WorkOutcome, _ *nex.ExecutionAttestation) (*swarm.TaskRecord, error) {
	m.mu.Lock()
	m.reports = append(m.reports, struct{ Member string }{memberName})
	m.mu.Unlock()
	trySend(m.reportCh, struct{}{})
	return &swarm.TaskRecord{Name: taskName}, nil
}
func (m *mockFedSwarms) SubmitRemoteWitnessReview(_, memberName, taskName string, _ bool, _ string, _ *nex.ExecutionAttestation) (*swarm.TaskRecord, error) {
	m.mu.Lock()
	m.reviews = append(m.reviews, struct{ Member string }{memberName})
	m.mu.Unlock()
	trySend(m.reviewCh, struct{}{})
	return &swarm.TaskRecord{Name: taskName}, nil
}

func (m *mockFedSwarms) counts() (reports, reviews int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.reports), len(m.reviews)
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func check(t *testing.T, ok bool, format string, args ...any) {
	t.Helper()
	if !ok {
		t.Fatalf(format, args...)
	}
}
func mustReg(t *testing.T, cl *Client, maxCalls int) (string, int) {
	t.Helper()
	num, mc, err := cl.Register(context.Background(), maxCalls)
	must(t, err)
	return num, mc
}
func mustRecv[T any](t *testing.T, ch <-chan T, timeout time.Duration, desc string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(timeout):
		var zero T
		t.Fatalf("timed out waiting for %s", desc)
		return zero
	}
}
func assertNoRecv[T any](t *testing.T, ch <-chan T, d time.Duration, desc string) {
	t.Helper()
	select {
	case v := <-ch:
		t.Fatalf("unexpected %s: %+v", desc, v)
	case <-time.After(d):
	}
}

func runTestGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir, cmd.Env = dir, append(os.Environ(), "GIT_AUTHOR_NAME=Test", "GIT_AUTHOR_EMAIL=test@nectere.test", "GIT_COMMITTER_NAME=Test", "GIT_COMMITTER_EMAIL=test@nectere.test")
	out, err := cmd.CombinedOutput()
	check(t, err == nil, "git %v in %s failed: %v\n%s", args, dir, err, string(out))
	return strings.TrimSpace(string(out))
}

func gitCommitFile(t *testing.T, repo, relPath, content, msg string) {
	t.Helper()
	p := filepath.Join(repo, relPath)
	_ = os.MkdirAll(filepath.Dir(p), 0o755)
	must(t, os.WriteFile(p, []byte(content), 0o644))
	runTestGit(t, repo, "add", relPath)
	runTestGit(t, repo, "commit", "-m", msg)
}

func waitForDialCall(t *testing.T, srv *fakeHandsetServer, toNum string) (escCall string) {
	t.Helper()
	waitCondition(t, 2*time.Second, "dial to "+toNum, func() bool {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		for cid, to := range srv.calls {
			if to == toNum {
				escCall = cid
				return true
			}
		}
		return false
	})
	return escCall
}

func emitSayJSON(srv *fakeHandsetServer, call, from string, msg any) {
	raw, _ := json.Marshal(msg)
	srv.emitEvent(Event{Type: "say", Call: call, From: from, Text: string(raw)})
}
func handleSayJSON(fed *FederationBridge, call, from string, msg any) {
	raw, _ := json.Marshal(msg)
	fed.HandleEvent(context.Background(), Event{Type: "say", Call: call, From: from, Text: string(raw)})
}

func mustID(t *testing.T) (nex.Identity, nex.Public) {
	t.Helper()
	id, err := nex.NewIdentity()
	must(t, err)
	pub, err := id.Public()
	must(t, err)
	return id, pub
}

func recordGitArgCalls(t *testing.T) func() [][]string {
	t.Helper()
	var mu sync.Mutex
	var calls [][]string
	testGitArgObserverMu.Lock()
	testGitArgObserver = func(args []string) { mu.Lock(); calls = append(calls, args); mu.Unlock() }
	testGitArgObserverMu.Unlock()
	t.Cleanup(func() { testGitArgObserverMu.Lock(); testGitArgObserver = nil; testGitArgObserverMu.Unlock() })
	return func() [][]string { mu.Lock(); defer mu.Unlock(); return append([][]string(nil), calls...) }
}

func initClaimTask(t *testing.T, ctx context.Context, mgr *swarm.Manager, title, goal, coord, repo, workerName, taskName, owned string) (*swarm.SwarmSnapshot, *swarm.MemberRecord) {
	t.Helper()
	sw, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{Title: title, GoalPurpose: goal, CoordinatorConvID: coord, WorkspaceURIs: []string{repo}})
	must(t, err)
	w, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: sw.SwarmID, CallerConvID: coord, Name: workerName, Role: swarm.RoleWorker, Brief: "Work on " + owned, StartParked: true})
	must(t, err)
	_, err = mgr.CreateTask(swarm.CreateTaskRequest{SwarmID: sw.SwarmID, CallerConvID: coord, Name: taskName, Purpose: "Edit " + owned, AcceptanceCriteria: "tests pass", OwnedPaths: []string{owned}})
	must(t, err)
	_, err = mgr.ClaimTask(swarm.ClaimTaskRequest{SwarmID: sw.SwarmID, CallerConvID: w.ConversationID, TaskName: taskName})
	must(t, err)
	return sw, w
}

func newTestSwarmMgr(t *testing.T, ls lsclient.API) *swarm.Manager {
	t.Helper()
	t.Setenv(swarm.EnvStoreBackend, swarm.StoreBackendLocal)
	dir := t.TempDir()
	mgr, err := swarm.NewManager(ls, dir, dir, nil)
	must(t, err)
	t.Cleanup(mgr.Close)
	return mgr
}

func newTestFedBridge(t *testing.T, cl *Client, swarms SwarmFederationAPI, opts FederationOptions) *FederationBridge {
	t.Helper()
	f := NewFederationBridgeWithOptions(cl, swarms, opts)
	t.Cleanup(f.Close)
	return f
}

func startTestBridge(t *testing.T, cl *Client, ev chan Event, dataDir string, mgr *swarm.Manager, opts FederationOptions) *Bridge {
	t.Helper()
	br := StartWithClientOptions(context.Background(), cl, ev, dataDir, mgr, opts)
	t.Cleanup(br.Close)
	return br
}

func seedCircuitState(f *FederationBridge, peerNum, callID string, state CircuitState, proto int, verified bool, cap HostCapacity) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.circuits[peerNum] = &hostCircuit{peerNumber: peerNum, callID: callID, state: state, answered: state == CircuitOnline, protoVersion: proto, helloVerified: verified, capacity: cap, streams: map[streamKey]*virtualStream{}, protocols: map[string]string{}}
	if callID != "" {
		f.callToPeer[callID] = peerNum
	}
}

func seedCircuit(f *FederationBridge, peerNum, callID string, proto int, verified bool, cap HostCapacity) {
	seedCircuitState(f, peerNum, callID, CircuitOnline, proto, verified, cap)
}

func mustMarshalOp(op remoteOpMessage) string { raw, _ := json.Marshal(op); return string(raw) }
func testPeerNum(prefix, ch string) string    { return prefix + strings.Repeat(ch, 128-len(prefix)) }

func setupClonedTestRepos(t *testing.T, remoteName string, withPkgFiles bool, extraCommits int) (bareDir, repoA, repoB, repoUnrelated string) {
	t.Helper()
	tmp := t.TempDir()
	bareDir, repoA, repoB, repoUnrelated = filepath.Join(tmp, "origin.git"), filepath.Join(tmp, "repoA"), filepath.Join(tmp, "repoB"), filepath.Join(tmp, "repoUnrelated")
	runTestGit(t, tmp, "init", "--bare", "-b", "main", bareDir)
	runTestGit(t, tmp, "init", "-b", "main", repoA)
	runTestGit(t, repoA, "remote", "add", remoteName, bareDir)
	if withPkgFiles {
		_ = os.MkdirAll(filepath.Join(repoA, "pkg"), 0o755)
		for _, f := range []struct{ p, b string }{{"README.md", "shared repo\n"}, {"pkg/a.go", "package pkg\n"}, {"pkg/b.go", "package pkg\n"}} {
			must(t, os.WriteFile(filepath.Join(repoA, f.p), []byte(f.b), 0o644))
		}
		runTestGit(t, repoA, "add", ".")
		runTestGit(t, repoA, "commit", "-m", "initial shared commit")
	}
	for i := 1; i <= extraCommits; i++ {
		gitCommitFile(t, repoA, "history.txt", fmt.Sprintf("commit-%d\n", i), fmt.Sprintf("init %d", i))
	}
	if withPkgFiles || extraCommits > 0 {
		runTestGit(t, repoA, "push", remoteName, "HEAD:refs/heads/main")
		runTestGit(t, tmp, "clone", "--origin", remoteName, bareDir, repoB)
	}
	runTestGit(t, tmp, "init", "-b", "main", repoUnrelated)
	gitCommitFile(t, repoUnrelated, "u.txt", "unrelated\n", "unrelated")
	return bareDir, repoA, repoB, repoUnrelated
}
