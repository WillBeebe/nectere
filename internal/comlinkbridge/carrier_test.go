package comlinkbridge

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type stubCarrier struct {
	selfNum  string
	outcomes bool
	closed   atomic.Bool
	close1   sync.Once
	done     chan struct{}
	events   chan Event

	mu            sync.Mutex
	agreementView []struct{ protocolID, call string }
	viewResp      json.RawMessage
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
func (s *stubCarrier) Closed() bool           { return s.closed.Load() }
func (s *stubCarrier) Done() <-chan struct{}  { return s.done }
func (s *stubCarrier) SupportsOutcomes() bool { return s.outcomes }
func (s *stubCarrier) SelfNumber() string     { return s.selfNum }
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
	if !b.Federation.FederationStatus().OutcomesNegotiated {
		t.Fatal("expected OutcomesNegotiated == true from swapped stub Carrier")
	}
}
