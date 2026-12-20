package comlinkbridge

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

type stubCarrier struct {
	selfNum       string
	outcomes      bool
	dataChannelV2 bool
	closed        atomic.Bool
	close1        sync.Once
	done          chan struct{}
	events        chan Event

	mu            sync.Mutex
	agreementView []struct{ protocolID, call string }
	viewResp      json.RawMessage
	dcEnabled     map[string]bool
	dataHandlers  map[string]DataChannelHandler
	sentData      []struct {
		call    string
		payload []byte
	}
	droppedData atomic.Uint64
}

func newStubCarrier(selfNum string) *stubCarrier {
	return &stubCarrier{
		selfNum: selfNum,
		done:    make(chan struct{}),
		events:  make(chan Event, 16),
	}
}

func (s *stubCarrier) Close() {
	s.close1.Do(func() {
		s.closed.Store(true)
		close(s.done)
	})
}
func (s *stubCarrier) Closed() bool                    { return s.closed.Load() }
func (s *stubCarrier) Done() <-chan struct{}           { return s.done }
func (s *stubCarrier) SupportsOutcomes() bool          { return s.outcomes }
func (s *stubCarrier) SupportsBinaryDataChannel() bool { return s.dataChannelV2 }
func (s *stubCarrier) EnableBinaryDataChannel(call string, enabled bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dcEnabled == nil {
		s.dcEnabled = make(map[string]bool)
	}
	if enabled {
		s.dcEnabled[call] = true
	} else {
		delete(s.dcEnabled, call)
	}
}
func (s *stubCarrier) BinaryDataChannelEnabled(call string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dcEnabled[call]
}
func (s *stubCarrier) SendData(_ context.Context, call string, payload []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := append([]byte(nil), payload...)
	s.sentData = append(s.sentData, struct {
		call    string
		payload []byte
	}{call: call, payload: cp})
	return nil
}
func (s *stubCarrier) HandleData(prefix string, handler DataChannelHandler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dataHandlers == nil {
		s.dataHandlers = make(map[string]DataChannelHandler)
	}
	s.dataHandlers[prefix] = handler
}
func (s *stubCarrier) DroppedDataCount() uint64 { return s.droppedData.Load() }
func (s *stubCarrier) SelfNumber() string       { return s.selfNum }
func (s *stubCarrier) NextEvent(ctx context.Context) (Event, bool) {
	select {
	case ev := <-s.events:
		return ev, true
	case <-s.done:
		return Event{}, false
	case <-ctx.Done():
		return Event{}, false
	}
}
func (s *stubCarrier) Register(context.Context, int) (string, int, error) {
	return s.selfNum, 16, nil
}
func (s *stubCarrier) ResolvePeerNumber(_ context.Context, peer string) (string, error) {
	return peer, nil
}
func (s *stubCarrier) Whois(context.Context, string) (bool, error) { return true, nil }
func (s *stubCarrier) WhoisProfile(context.Context, string) (WhoisResult, error) {
	return WhoisResult{}, errors.New("unsupported")
}
func (s *stubCarrier) UpdateProfile(_ context.Context, p IntroductionProfile) (IntroductionProfile, error) {
	return p, nil
}
func (s *stubCarrier) Dial(context.Context, string) (string, error) {
	return "", errors.New("unsupported")
}
func (s *stubCarrier) Answer(context.Context, string) error           { return nil }
func (s *stubCarrier) Reject(context.Context, string) error           { return nil }
func (s *stubCarrier) Hangup(context.Context, string) error           { return nil }
func (s *stubCarrier) Say(context.Context, string, string) error      { return nil }
func (s *stubCarrier) SayFrame(context.Context, string, string) error { return nil }
func (s *stubCarrier) AgreementOpen(context.Context, map[string]any) (json.RawMessage, error) {
	return nil, errors.New("unsupported")
}
func (s *stubCarrier) AgreementView(ctx context.Context, protocolID string) (json.RawMessage, error) {
	return s.AgreementViewOnCall(ctx, protocolID, "")
}
func (s *stubCarrier) AgreementViewOnCall(_ context.Context, protocolID, call string) (json.RawMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.agreementView = append(s.agreementView, struct{ protocolID, call string }{protocolID, call})
	if len(s.viewResp) > 0 {
		return s.viewResp, nil
	}
	return json.RawMessage(`{"protocol_id":"` + protocolID + `"}`), nil
}

func TestClientAgreementViewOnCallAndClosed(t *testing.T) {
	var nilClient *Client
	if !nilClient.Closed() {
		t.Fatal("expected nil *Client.Closed() == true")
	}

	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()

	var mu sync.Mutex
	var gotCalls []map[string]any
	go func() {
		sc := bufio.NewScanner(serverConn)
		for sc.Scan() {
			var req struct {
				ID     *int64 `json:"id"`
				Method string `json:"method"`
				Params struct {
					Name      string         `json:"name"`
					Arguments map[string]any `json:"arguments"`
				} `json:"params"`
			}
			if err := json.Unmarshal(sc.Bytes(), &req); err != nil || req.ID == nil {
				continue
			}
			switch req.Method {
			case "initialize":
				resp, _ := json.Marshal(map[string]any{
					"jsonrpc": "2.0",
					"id":      *req.ID,
					"result": map[string]any{
						"capabilities": map[string]any{
							"experimental": map[string]any{
								EventCapability: map[string]any{"version": EventVersion},
							},
						},
					},
				})
				_, _ = serverConn.Write(append(resp, '\n'))
			case "tools/call":
				if req.Params.Name == "agreement_view" {
					mu.Lock()
					gotCalls = append(gotCalls, req.Params.Arguments)
					mu.Unlock()
					resp, _ := json.Marshal(map[string]any{
						"jsonrpc": "2.0",
						"id":      *req.ID,
						"result": map[string]any{
							"structuredContent": map[string]any{"self_id": "self", "peer_id": "peer"},
						},
					})
					_, _ = serverConn.Write(append(resp, '\n'))
				}
			}
		}
	}()

	ctx := context.Background()
	cli, err := ConnectPipes(ctx, clientConn, clientConn, ClientOptions{})
	if err != nil {
		t.Fatalf("ConnectPipes: %v", err)
	}
	if cli.Closed() {
		t.Fatal("expected open Client.Closed() == false")
	}

	raw, err := cli.AgreementViewOnCall(ctx, "proto-1", "call-abc")
	if err != nil {
		t.Fatalf("AgreementViewOnCall with call: %v", err)
	}
	if string(raw) == "" {
		t.Fatal("expected non-empty agreement_view response")
	}
	if _, err := cli.AgreementViewOnCall(ctx, "proto-2", ""); err != nil {
		t.Fatalf("AgreementViewOnCall without call: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(gotCalls) != 2 {
		t.Fatalf("got %d agreement_view calls, want 2", len(gotCalls))
	}
	if gotCalls[0]["protocol_id"] != "proto-1" || gotCalls[0]["call"] != "call-abc" {
		t.Fatalf("call 0 args = %#v, want protocol_id=proto-1 call=call-abc", gotCalls[0])
	}
	if _, hasCall := gotCalls[1]["call"]; gotCalls[1]["protocol_id"] != "proto-2" || hasCall {
		t.Fatalf("call 1 args = %#v, want protocol_id=proto-2 without call", gotCalls[1])
	}

	cli.Close()
	if !cli.Closed() {
		t.Fatal("expected Client.Closed() == true immediately after Close")
	}
}

func TestCarrierTypedNilAndCustomReconnect(t *testing.T) {
	var typedNil *Client
	if normalizeCarrier(typedNil) != nil {
		t.Fatal("normalizeCarrier(typedNil) != nil")
	}
	bNil := StartWithClient(context.Background(), typedNil, nil, "", nil)
	defer bNil.Close()
	bNil.mu.Lock()
	gotNilClient := bNil.Client
	bNil.mu.Unlock()
	if gotNilClient != nil {
		t.Fatalf("expected Bridge.Client == nil for typed-nil *Client, got %#v", gotNilClient)
	}
	if bNil.Escalation.client != nil {
		t.Fatalf("expected Escalation.client == nil for typed-nil *Client")
	}
	if bNil.Federation.client != nil {
		t.Fatalf("expected Federation.client == nil for typed-nil *Client")
	}
	bNil.Federation.SwapClient(typedNil)
	if bNil.Federation.client != nil {
		t.Fatalf("expected Federation.client == nil after SwapClient(typedNil)")
	}

	// Reconnect from a *Client using a legacy events chan to a custom non-*Client Carrier.
	selfNum := testPeerNum("carr0001", "a")
	cl1, ev1, _ := startFakeHandset(t, selfNum, nil)
	stub := newStubCarrier(selfNum)
	stub.outcomes = true

	b := StartWithClientOptions(context.Background(), cl1, ev1, "", nil, FederationOptions{SelfNumber: selfNum})
	defer b.Close()
	reconnected := make(chan struct{}, 1)
	b.SetRestartFunc(func(context.Context) (Carrier, string, int, error) {
		select {
		case reconnected <- struct{}{}:
		default:
		}
		return stub, selfNum, 32, nil
	}, 5*time.Millisecond, 20*time.Millisecond)

	cl1.Close()
	select {
	case <-reconnected:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for custom Carrier reconnect")
	}
	waitCondition(t, 2*time.Second, "bridge switched to stub carrier", func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return b.Client == stub && b.events == nil && b.MaxCalls == 32
	})
	// Reconnect publishes b.Client before swapping the federation carrier.
	// Observe both steps, without holding the bridge mutex across the swap.
	waitCondition(t, 2*time.Second, "federation negotiated outcomes on the swapped carrier", func() bool {
		return b.Federation.FederationStatus().OutcomesNegotiated
	})
}

func TestCarrierBinaryDataChannelNegotiationAndSubprocessOmission(t *testing.T) {
	if slices.Contains(DefaultFederationCapabilities(), ComlinkCapDataChannelV2) {
		t.Fatalf("DefaultFederationCapabilities() unexpectedly includes %s", ComlinkCapDataChannelV2)
	}

	selfNum := testPeerNum("subp0001", "a")
	peerNum := testPeerNum("subp0002", "b")

	// Subprocess *Client must never advertise ComlinkCapDataChannelV2.
	subCli, _, _ := startFakeHandset(t, selfNum, nil)
	defer subCli.Close()
	if subCli.SupportsBinaryDataChannel() {
		t.Fatal("expected subprocess *Client.SupportsBinaryDataChannel() == false")
	}
	subCli.EnableBinaryDataChannel("call-ignored", true)
	if subCli.BinaryDataChannelEnabled("call-ignored") {
		t.Fatal("expected subprocess *Client.BinaryDataChannelEnabled() == false")
	}
	if subCli.DroppedDataCount() != 0 {
		t.Fatalf("expected subprocess *Client.DroppedDataCount() == 0, got %d", subCli.DroppedDataCount())
	}
	if err := subCli.SendData(context.Background(), "call-ignored", []byte("hi")); err == nil {
		t.Fatal("expected subprocess *Client.SendData to return error")
	}

	subBr := NewFederationBridgeWithOptions(subCli, nil, FederationOptions{
		SelfNumber:        selfNum,
		AllowedParentsRaw: peerNum,
		AllowedWorkersRaw: peerNum,
	})
	defer subBr.Close()
	if subBr.SupportsBinaryDataChannel() {
		t.Fatal("expected FederationBridge over subprocess *Client not to support data-channel-v2")
	}
	subBr.mu.Lock()
	rawSubHello := subBr.buildSignedHelloLocked(peerNum, "nonce-sub-12345678", "")
	subBr.mu.Unlock()
	var subHello remoteOpMessage
	if err := json.Unmarshal(rawSubHello, &subHello); err != nil {
		t.Fatalf("unmarshal subprocess hello: %v", err)
	}
	if capabilitySliceContains(subHello.Capabilities, ComlinkCapDataChannelV2) ||
		(subHello.Capacity != nil && capabilitySliceContains(subHello.Capacity.Capabilities, ComlinkCapDataChannelV2)) {
		t.Fatalf("subprocess hello unexpectedly advertised %s: %+v", ComlinkCapDataChannelV2, subHello)
	}
	dhSub := &InboundDaemonHandler{fed: subBr, execSem: make(chan struct{}, 2)}
	if capabilitySliceContains(dhSub.LocalCapacity().Capabilities, ComlinkCapDataChannelV2) {
		t.Fatalf("subprocess LocalCapacity unexpectedly advertised %s", ComlinkCapDataChannelV2)
	}

	// Capable carrier (stubCarrier{dataChannelV2: true}) advertises ComlinkCapDataChannelV2,
	// stays v1-fallback when remote lacks it, and enables v2 only on mutual advertisement.
	stub := newStubCarrier(selfNum)
	stub.dataChannelV2 = true
	br := NewFederationBridgeWithOptions(stub, nil, FederationOptions{
		SelfNumber:        selfNum,
		AllowedParentsRaw: peerNum,
		AllowedWorkersRaw: peerNum,
	})
	defer br.Close()
	if !br.SupportsBinaryDataChannel() {
		t.Fatal("expected FederationBridge over v2-capable Carrier to report SupportsBinaryDataChannel() == true")
	}
	dhV2 := &InboundDaemonHandler{fed: br, execSem: make(chan struct{}, 2)}
	if !capabilitySliceContains(dhV2.LocalCapacity().Capabilities, ComlinkCapDataChannelV2) {
		t.Fatalf("v2-capable LocalCapacity missing %s", ComlinkCapDataChannelV2)
	}

	peerID, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	peerPub, err := peerID.Public()
	if err != nil {
		t.Fatal(err)
	}
	setupInboundHello := func(callID string, caps []string) {
		if !br.HandleEvent(context.Background(), Event{Type: "ring", Call: callID, From: peerNum}) {
			t.Fatalf("HandleEvent ring(%s) returned false", callID)
		}
		br.mu.Lock()
		c := br.circuits[peerNum]
		nonce := ""
		if c != nil {
			nonce = c.helloNonce
		}
		br.mu.Unlock()
		pNonce := "peernonce-12345678"
		sig := nex.Sign(peerID, helloSignDomain, signedHelloPayload{
			SenderNumber: peerNum,
			PeerNumber:   selfNum,
			Nonce:        pNonce,
			EchoNonce:    nonce,
			ProtoVersion: ComlinkProtoV2,
		})
		raw, err := json.Marshal(remoteOpMessage{
			NectereOp:    OpHostHello,
			ProtoVersion: ComlinkProtoV2,
			MsgID:        newMsgID(),
			DaemonPub:    &peerPub,
			HelloNonce:   pNonce,
			EchoNonce:    nonce,
			HelloSig:     sig,
			TargetNumber: selfNum,
			Capabilities: caps,
		})
		if err != nil {
			t.Fatal(err)
		}
		if !br.HandleEvent(context.Background(), Event{Type: "say", Call: callID, From: peerNum, Text: string(raw)}) {
			t.Fatalf("HandleEvent say(%s) returned false", callID)
		}
	}

	// 1. Remote peer WITHOUT ComlinkCapDataChannelV2: v2 must NOT enable.
	callV1 := strings.Repeat("a", 64)
	setupInboundHello(callV1, DefaultFederationCapabilities())
	if stub.BinaryDataChannelEnabled(callV1) {
		t.Fatalf("expected BinaryDataChannelEnabled(%s) == false for v1-only peer", callV1)
	}
	if info, ok := br.CircuitInfo(peerNum); !ok || info.DataChannelV2 {
		t.Fatalf("expected CircuitInfo.DataChannelV2 == false, got ok=%v info=%+v", ok, info)
	}

	// 2. Reconnect with remote peer ADVERTISING ComlinkCapDataChannelV2: v2 MUST enable.
	if !br.HandleEvent(context.Background(), Event{Type: "hangup", Call: callV1, From: peerNum}) {
		t.Fatalf("HandleEvent hangup(%s) returned false", callV1)
	}
	callV2 := strings.Repeat("b", 64)
	setupInboundHello(callV2, append(DefaultFederationCapabilities(), ComlinkCapDataChannelV2))
	if !stub.BinaryDataChannelEnabled(callV2) {
		t.Fatalf("expected BinaryDataChannelEnabled(%s) == true on mutual %s", callV2, ComlinkCapDataChannelV2)
	}
	if info, ok := br.CircuitInfo(peerNum); !ok || !info.DataChannelV2 {
		t.Fatalf("expected CircuitInfo.DataChannelV2 == true, got ok=%v info=%+v", ok, info)
	}
	if _, _, err := br.SendTransfer(context.Background(), peerNum, "swm-s", "w1", "t1", ChunkKindArtifact, []byte("hello-stub-v2")); err != nil {
		t.Fatalf("SendTransfer over stub v2: %v", err)
	}
	stub.mu.Lock()
	sentCnt := len(stub.sentData)
	stub.mu.Unlock()
	if sentCnt != 1 {
		t.Fatalf("expected 1 SendData frame on stub v2, got %d", sentCnt)
	}

	// 2b. A follow-up OpHostHello on the same call dropping ComlinkCapDataChannelV2 must disable v2 cleanly.
	setupInboundHello(callV2, DefaultFederationCapabilities())
	if stub.BinaryDataChannelEnabled(callV2) {
		t.Fatalf("expected BinaryDataChannelEnabled(%s) == false after capability downgrade hello", callV2)
	}
	if info, ok := br.CircuitInfo(peerNum); !ok || info.DataChannelV2 {
		t.Fatalf("expected CircuitInfo.DataChannelV2 == false after downgrade, got ok=%v info=%+v", ok, info)
	}

	// 3. SwapClient back to subprocess *Client resets capability & DataChannelV2.
	br.SwapClient(subCli)
	if br.SupportsBinaryDataChannel() {
		t.Fatal("expected SupportsBinaryDataChannel() == false after SwapClient(subprocess)")
	}
	if info, ok := br.CircuitInfo(peerNum); !ok || info.DataChannelV2 {
		t.Fatalf("expected CircuitInfo.DataChannelV2 == false after SwapClient, got ok=%v info=%+v", ok, info)
	}
}

func TestClientHandsetPublicFallbackAndErrors(t *testing.T) {
	ctx := context.Background()
	var nilClient *Client
	if _, err := nilClient.HandsetPublic(ctx); err == nil {
		t.Fatal("expected error for nil *Client")
	}

	id1, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	pub1, err := id1.Public()
	if err != nil {
		t.Fatal(err)
	}
	id2, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	pub2, err := id2.Public()
	if err != nil {
		t.Fatal(err)
	}

	selfNum := "mother00pub" + strings.Repeat("0", 128-len("mother00pub"))
	var failWhois atomic.Bool

	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()
	go func() {
		sc := bufio.NewScanner(serverConn)
		for sc.Scan() {
			var req struct {
				ID     *int64 `json:"id"`
				Method string `json:"method"`
				Params struct {
					Name string `json:"name"`
				} `json:"params"`
			}
			if err := json.Unmarshal(sc.Bytes(), &req); err != nil || req.ID == nil {
				continue
			}
			switch req.Method {
			case "initialize":
				resp, _ := json.Marshal(map[string]any{
					"jsonrpc": "2.0",
					"id":      *req.ID,
					"result": map[string]any{
						"capabilities": map[string]any{
							"experimental": map[string]any{
								EventCapability: map[string]any{"version": EventVersion},
							},
						},
					},
				})
				_, _ = serverConn.Write(append(resp, '\n'))
			case "tools/call":
				switch req.Params.Name {
				case "register":
					resp, _ := json.Marshal(map[string]any{
						"jsonrpc": "2.0",
						"id":      *req.ID,
						"result":  map[string]any{"structuredContent": map[string]any{"number": selfNum, "max_calls": 2}},
					})
					_, _ = serverConn.Write(append(resp, '\n'))
				case "whois":
					if failWhois.Load() {
						resp, _ := json.Marshal(map[string]any{
							"jsonrpc": "2.0",
							"id":      *req.ID,
							"error":   map[string]any{"code": -32000, "message": "whois offline"},
						})
						_, _ = serverConn.Write(append(resp, '\n'))
						continue
					}
					resp, _ := json.Marshal(map[string]any{
						"jsonrpc": "2.0",
						"id":      *req.ID,
						"result": map[string]any{
							"structuredContent": map[string]any{
								"online": true,
								"credential": map[string]any{
									"number": selfNum,
									"owner":  pub1,
								},
							},
						},
					})
					_, _ = serverConn.Write(append(resp, '\n'))
				}
			}
		}
	}()

	cli, err := ConnectPipes(ctx, clientConn, clientConn, ClientOptions{})
	if err != nil {
		t.Fatalf("ConnectPipes: %v", err)
	}
	defer cli.Close()
	if _, _, err := cli.Register(ctx, 2); err != nil {
		t.Fatalf("Register: %v", err)
	}

	got1, err := cli.HandsetPublic(ctx)
	if err != nil || got1.ID() != pub1.ID() {
		t.Fatalf("HandsetPublic(whois): got=%q want=%q err=%v", got1.ID(), pub1.ID(), err)
	}

	// Simulate local-only mode where whois fails and handset.json supplies credential.owner.
	failWhois.Store(true)
	cli.whoisMu.Lock()
	cli.whoisCache = nil
	cli.whoisMu.Unlock()

	if _, err := cli.HandsetPublic(ctx); err == nil {
		t.Fatal("expected error without stateDir when whois fails")
	}

	dir := t.TempDir()
	cli.stateDir = dir
	rawProfile, err := json.Marshal(map[string]any{
		"credential": map[string]any{"owner": pub2},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "handset.json"), rawProfile, 0o600); err != nil {
		t.Fatal(err)
	}
	got2, err := cli.HandsetPublic(ctx)
	if err != nil || got2.ID() != pub2.ID() {
		t.Fatalf("HandsetPublic(handset.json): got=%q want=%q err=%v", got2.ID(), pub2.ID(), err)
	}

	if err := os.WriteFile(filepath.Join(dir, "handset.json"), []byte(`{"credential":{}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := cli.HandsetPublic(ctx); err == nil {
		t.Fatal("expected error for invalid handset.json credential.owner")
	}
}
