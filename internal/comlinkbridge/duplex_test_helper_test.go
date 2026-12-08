package comlinkbridge

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
)

type duplexBridgeEndpoint struct {
	t          *testing.T
	selfNumber string
	contacts   []Contact
	client     *Client
	w          io.Writer
	mu         sync.Mutex
	seq        uint64
	nextCall   int
	calls      map[string]string // callID -> peerNumber
	peerCalls  map[string]string // peerNumber -> callID
	onSay      func(fromPeer, callID, text string)
	onRing     func(fromPeer, toPeer, callID string)
	onAnswer   func(fromPeer, callID string)
	onHangup   func(fromPeer, callID string)
}

func startDuplexEndpoint(t *testing.T, selfNumber string, contacts []Contact) *duplexBridgeEndpoint {
	t.Helper()
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()
	ep := &duplexBridgeEndpoint{
		t:          t,
		selfNumber: selfNumber,
		contacts:   contacts,
		w:          s2cW,
		calls:      make(map[string]string),
		peerCalls:  make(map[string]string),
	}

	writeJSON := func(v any) {
		b, _ := json.Marshal(v)
		b = append(b, '\n')
		ep.mu.Lock()
		_, _ = ep.w.Write(b)
		ep.mu.Unlock()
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
				writeJSON(map[string]any{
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
				reply := func(payload any) {
					b, _ := json.Marshal(payload)
					writeJSON(map[string]any{
						"jsonrpc": "2.0",
						"id":      *req.ID,
						"result": map[string]any{
							"structuredContent": json.RawMessage(b),
							"content":           []map[string]string{{"type": "text", "text": string(b)}},
						},
					})
				}
				switch tc.Name {
				case "register":
					mc := DefaultMaxCalls
					if v, ok := tc.Arguments["max_calls"].(float64); ok && v > 0 {
						mc = int(v)
					}
					reply(map[string]any{"number": ep.selfNumber, "max_calls": mc})
				case "contacts_list":
					reply(map[string]any{"contacts": ep.contacts})
				case "whois":
					reply(map[string]any{"online": true})
				case "dial":
					to, _ := tc.Arguments["to"].(string)
					ep.mu.Lock()
					ep.nextCall++
					cid := fmt.Sprintf("%064x", ep.nextCall)
					ep.calls[cid] = to
					ep.peerCalls[to] = cid
					onRing := ep.onRing
					ep.mu.Unlock()
					reply(map[string]any{"call": cid})
					if onRing != nil {
						onRing(ep.selfNumber, to, cid)
					}
				case "answer":
					cid, _ := tc.Arguments["call"].(string)
					ep.mu.Lock()
					onAns := ep.onAnswer
					ep.mu.Unlock()
					reply(map[string]any{"ok": true})
					if onAns != nil {
						onAns(ep.selfNumber, cid)
					}
				case "say":
					cid, _ := tc.Arguments["call"].(string)
					txt, _ := tc.Arguments["text"].(string)
					ep.mu.Lock()
					onSay := ep.onSay
					ep.mu.Unlock()
					reply(map[string]any{"ok": true})
					if onSay != nil {
						onSay(ep.selfNumber, cid, txt)
					}
				case "hangup", "reject":
					cid, _ := tc.Arguments["call"].(string)
					ep.mu.Lock()
					onHu := ep.onHangup
					ep.mu.Unlock()
					reply(map[string]any{"ok": true})
					if onHu != nil {
						onHu(ep.selfNumber, cid)
					}
				case "agreement_open":
					reply(map[string]any{"agreement": map[string]any{"agreement_id": "agr-" + generateRandomHex(6)}})
				default:
					reply(map[string]any{"ok": true})
				}
			}
		}
	}()

	cl, err := ConnectPipes(context.Background(), s2cR, c2sW, ClientOptions{})
	if err != nil {
		t.Fatalf("ConnectPipes(%s): %v", selfNumber[:12], err)
	}
	if _, _, err := cl.Register(context.Background(), 32); err != nil {
		t.Fatalf("Register(%s): %v", selfNumber[:12], err)
	}
	ep.client = cl
	t.Cleanup(func() { cl.Close() })
	return ep
}

func (ep *duplexBridgeEndpoint) emit(ev Event) {
	ev.Version = EventVersion
	ep.mu.Lock()
	ep.seq++
	ev.Seq = ep.seq
	b, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  EventNotification,
		"params":  ev,
	})
	b = append(b, '\n')
	_, _ = ep.w.Write(b)
	ep.mu.Unlock()
}

func wireDuplexEndpoints(a, b *duplexBridgeEndpoint) {
	a.onRing = func(fromPeer, toPeer, callID string) {
		if toPeer == b.selfNumber {
			b.mu.Lock()
			b.calls[callID] = fromPeer
			b.peerCalls[fromPeer] = callID
			b.mu.Unlock()
			b.emit(Event{Type: "ring", Call: callID, From: fromPeer})
		}
	}
	b.onRing = func(fromPeer, toPeer, callID string) {
		if toPeer == a.selfNumber {
			a.mu.Lock()
			a.calls[callID] = fromPeer
			a.peerCalls[fromPeer] = callID
			a.mu.Unlock()
			a.emit(Event{Type: "ring", Call: callID, From: fromPeer})
		}
	}
	a.onAnswer = func(fromPeer, callID string) {
		b.emit(Event{Type: "answer", Call: callID, From: fromPeer})
	}
	b.onAnswer = func(fromPeer, callID string) {
		a.emit(Event{Type: "answer", Call: callID, From: fromPeer})
	}
	a.onSay = func(fromPeer, callID, text string) {
		b.emit(Event{Type: "say", Call: callID, From: fromPeer, Text: text})
	}
	b.onSay = func(fromPeer, callID, text string) {
		a.emit(Event{Type: "say", Call: callID, From: fromPeer, Text: text})
	}
	a.onHangup = func(fromPeer, callID string) {
		b.emit(Event{Type: "hangup", Call: callID, From: fromPeer})
	}
	b.onHangup = func(fromPeer, callID string) {
		a.emit(Event{Type: "hangup", Call: callID, From: fromPeer})
	}
}

type daemonTestMockLS struct {
	mu      sync.Mutex
	prefix  string
	nextSeq int
	usage   map[string]*lsclient.TokenUsage
}

func newDaemonTestMockLS(prefix string) *daemonTestMockLS {
	return &daemonTestMockLS{prefix: prefix, usage: make(map[string]*lsclient.TokenUsage)}
}

func (m *daemonTestMockLS) GetModels(_ context.Context) ([]lsclient.ModelInfo, error) {
	return nil, nil
}
func (m *daemonTestMockLS) ResolveModel(_ context.Context, query string) (lsclient.ResolvedModel, error) {
	return lsclient.ResolvedModel{Enum: query, Label: query}, nil
}
func (m *daemonTestMockLS) StartCascade(_ context.Context, _ lsclient.StartCascadeParams) (string, error) {
	m.mu.Lock()
	m.nextSeq++
	id := fmt.Sprintf("conv-%s-%d", m.prefix, m.nextSeq)
	m.mu.Unlock()
	return id, nil
}
func (m *daemonTestMockLS) SendUserCascadeMessage(_ context.Context, _ lsclient.SendMessageParams) error {
	return nil
}
func (m *daemonTestMockLS) WaitForConversationFullyIdle(_ context.Context, _ string, _ bool) (bool, error) {
	return true, nil
}
func (m *daemonTestMockLS) GetAllCascadeTrajectories(_ context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return map[string]lsclient.TrajectorySummary{}, nil
}
func (m *daemonTestMockLS) GetCascadeTrajectory(_ context.Context, _ string) (*lsclient.TrajectorySnapshot, error) {
	return &lsclient.TrajectorySnapshot{}, nil
}
func (m *daemonTestMockLS) HandleAskQuestion(_ context.Context, _, _ string, _ uint32, _ []lsclient.AskQuestionEntry) error {
	return nil
}
func (m *daemonTestMockLS) HandlePermission(_ context.Context, _, _ string, _ uint32, _ bool, _, _ string) error {
	return nil
}
func (m *daemonTestMockLS) CancelCascadeInvocation(_ context.Context, _ string, _ bool) error {
	return nil
}
func (m *daemonTestMockLS) GetCascadeTokenUsage(_ context.Context, cid string) (*lsclient.TokenUsage, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if u := m.usage[cid]; u != nil {
		cp := *u
		return &cp, nil
	}
	return &lsclient.TokenUsage{}, nil
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for: %s", timeout, desc)
}
