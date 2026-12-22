package tui

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/claude/tui/internal/claudebidi"
	tea "github.com/charmbracelet/bubbletea"
)

// --- Mocks & Harness ---

type mockBidiCall struct {
	Kind      string
	Text      string
	RequestID string
	Decision  claudebidi.ControlDecision
	Value     string
}

type mockBidiClient struct {
	mu       sync.Mutex
	eventsCh chan claudebidi.TurnEvent
	doneCh   chan struct{}
	closed   bool
	err      error
	sendErr  error
	stderr   string
	calls    []mockBidiCall
}

func newMockBidiClient() *mockBidiClient {
	return &mockBidiClient{
		eventsCh: make(chan claudebidi.TurnEvent, 64),
		doneCh:   make(chan struct{}),
	}
}

func (m *mockBidiClient) pushEvent(ev claudebidi.TurnEvent) {
	m.mu.Lock()
	closed := m.closed
	m.mu.Unlock()
	if !closed {
		m.eventsCh <- ev
	}
}

func (m *mockBidiClient) snapshotCalls() []mockBidiCall {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]mockBidiCall, len(m.calls))
	copy(out, m.calls)
	return out
}

func (m *mockBidiClient) setSendErr(err error) {
	m.mu.Lock()
	m.sendErr = err
	m.mu.Unlock()
}

func (m *mockBidiClient) SendUserMessage(_ context.Context, text string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, mockBidiCall{Kind: "user", Text: text})
	return m.sendErr
}

func (m *mockBidiClient) RespondControl(requestID string, decision claudebidi.ControlDecision) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, mockBidiCall{Kind: "control", RequestID: requestID, Decision: decision})
	return nil
}

func (m *mockBidiClient) Interrupt(_ context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, mockBidiCall{Kind: "interrupt"})
	return nil
}

func (m *mockBidiClient) SetModel(_ context.Context, model string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, mockBidiCall{Kind: "model", Value: model})
	return nil
}

func (m *mockBidiClient) SetPermissionMode(_ context.Context, mode string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, mockBidiCall{Kind: "mode", Value: mode})
	return nil
}

func (m *mockBidiClient) Events() <-chan claudebidi.TurnEvent { return m.eventsCh }
func (m *mockBidiClient) Done() <-chan struct{}               { return m.doneCh }
func (m *mockBidiClient) Err() error                          { m.mu.Lock(); defer m.mu.Unlock(); return m.err }
func (m *mockBidiClient) StderrTail() string                  { m.mu.Lock(); defer m.mu.Unlock(); return m.stderr }

func (m *mockBidiClient) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.closed {
		m.closed = true
		m.calls = append(m.calls, mockBidiCall{Kind: "close"})
		close(m.eventsCh)
		close(m.doneCh)
	}
	return nil
}

// testHarness emulates Bubble Tea's single-goroutine Update loop while running
// returned tea.Cmds concurrently under -race so async commands and waits settle cleanly.
type testHarness struct {
	t      *testing.T
	model  *Model
	msgCh  chan tea.Msg
	wg     sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc

	mu      sync.Mutex
	sawQuit bool
}

func newTestHarness(t *testing.T, m *Model) *testHarness {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	h := &testHarness{
		t:      t,
		model:  m,
		msgCh:  make(chan tea.Msg, 256),
		ctx:    ctx,
		cancel: cancel,
	}
	t.Cleanup(func() {
		cancel()
		_ = m.performCleanExit()
		done := make(chan struct{})
		go func() {
			h.wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Errorf("timed out waiting for background tea.Cmd goroutines")
		}
	})
	return h
}

type cmdSettledMsg struct{}

func (h *testHarness) runCmd(cmd tea.Cmd) {
	if cmd == nil {
		return
	}
	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		msg := cmd()
		if batch, ok := msg.(tea.BatchMsg); ok {
			for _, sub := range batch {
				h.runCmd(sub)
			}
			return
		}
		if msg == nil {
			msg = cmdSettledMsg{}
		}
		select {
		case h.msgCh <- msg:
		case <-h.ctx.Done():
		}
	}()
}

func (h *testHarness) init() {
	h.runCmd(h.model.Init())
}

func (h *testHarness) send(msg tea.Msg) {
	if _, ok := msg.(cmdSettledMsg); ok {
		return
	}
	if _, isQuit := msg.(tea.QuitMsg); isQuit {
		h.mu.Lock()
		h.sawQuit = true
		h.mu.Unlock()
		return
	}
	next, cmd := h.model.Update(msg)
	if nm, ok := next.(*Model); ok {
		h.model = nm
	}
	h.runCmd(cmd)
}

func (h *testHarness) sendKey(s string) {
	switch s {
	case "enter":
		h.send(tea.KeyMsg{Type: tea.KeyEnter})
	case "esc":
		h.send(tea.KeyMsg{Type: tea.KeyEsc})
	case "tab":
		h.send(tea.KeyMsg{Type: tea.KeyTab})
	case "up":
		h.send(tea.KeyMsg{Type: tea.KeyUp})
	case "down":
		h.send(tea.KeyMsg{Type: tea.KeyDown})
	case "left":
		h.send(tea.KeyMsg{Type: tea.KeyLeft})
	case "right":
		h.send(tea.KeyMsg{Type: tea.KeyRight})
	case "ctrl+b":
		h.send(tea.KeyMsg{Type: tea.KeyCtrlB})
	case "ctrl+c":
		h.send(tea.KeyMsg{Type: tea.KeyCtrlC})
	case "ctrl+e":
		h.send(tea.KeyMsg{Type: tea.KeyCtrlE})
	case "ctrl+o":
		h.send(tea.KeyMsg{Type: tea.KeyCtrlO})
	default:
		h.send(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(s)})
	}
}

func (h *testHarness) typeAndEnter(line string) {
	h.model.composer.SetValue(line)
	h.sendKey("enter")
}

func (h *testHarness) waitUntil(desc string, pred func(*Model) bool) {
	h.t.Helper()
	if pred(h.model) {
		return
	}
	deadline := time.NewTimer(4 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case msg := <-h.msgCh:
			if msg == nil {
				continue
			}
			h.send(msg)
			if pred(h.model) {
				return
			}
		case <-deadline.C:
			h.t.Fatalf("timed out waiting for %s (toast=%q modal=%v focus=%v busy=%v)",
				desc, h.model.toast, h.model.activeModal, h.model.focus, h.model.turnBusy)
		}
	}
}

func (h *testHarness) drainQuiet(d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	for {
		select {
		case msg := <-h.msgCh:
			if msg != nil {
				h.send(msg)
			}
		case <-timer.C:
			return
		}
	}
}

func (h *testHarness) quitSeen() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.sawQuit
}

func sampleSwarmDetail() SwarmDetailResponse {
	return SwarmDetailResponse{
		Swarm: &SwarmSnapshot{
			SwarmID:           "sw-alpha",
			Title:             "Build TUI",
			GoalPurpose:       "Stand up Bubble Tea terminal UI",
			Status:            "active",
			PermissionPolicy:  "yolo",
			CoordinatorConvID: "conv-coord",
			BoardSeq:          2,
			TaskOrder:         []string{"task-a", "task-b"},
			Tasks: map[string]*TaskRecord{
				"task-a": {
					Name:          "task-a",
					Status:        "active",
					Assignee:      "w-1",
					ReportSummary: "Implement client",
				},
				"task-b": {
					Name:          "task-b",
					Status:        "accepted",
					Assignee:      "w-2",
					ReportSummary: "Write docs",
				},
			},
			Members: map[string]*MemberRecord{
				"coord": {Name: "coord", Role: "coordinator", State: "idle", ConversationID: "conv-coord"},
				"w-1":   {Name: "w-1", Role: "worker", State: "running", ConversationID: "conv-w1", ModelRequested: "sonnet"},
			},
			Accords: map[string]*AccordRecord{
				"gate-1": {GateID: "gate-1", Purpose: "Pick UI framework", Phase: "ballot", Privacy: "public"},
			},
		},
		EffectiveStats: &EffectiveTaskStats{
			TotalTasks:     2,
			EffectiveTotal: 2,
			Accepted:       1,
			Active:         1,
		},
	}
}

// --- Crypto & Utility Tests ---

func TestSignConvHeaderAndHelpers(t *testing.T) {
	key := "super-secret-hmac-key"
	convID := "conv-9f8e7d6c"

	// Must match internal/activeconv/meta.go SignCaller("nectere-caller/v1|<conv>|0|mcp_conv_header") byte-for-byte.
	mac := hmac.New(sha256.New, []byte(key))
	mac.Write([]byte(fmt.Sprintf("nectere-caller/v1|%s|0|mcp_conv_header", convID)))
	want := hex.EncodeToString(mac.Sum(nil))

	got := SignConvHeader(key, convID)
	if got != want {
		t.Fatalf("SignConvHeader mismatch:\n got: %s\nwant: %s", got, want)
	}
	if len(got) != 64 {
		t.Fatalf("expected 64 hex chars, got %d", len(got))
	}
	emptyMac := hmac.New(sha256.New, []byte(""))
	emptyMac.Write([]byte("nectere-caller/v1||0|mcp_conv_header"))
	if gotEmpty := SignConvHeader("", ""); gotEmpty != hex.EncodeToString(emptyMac.Sum(nil)) {
		t.Fatalf("expected SignConvHeader empty-input vector to match SignCaller byte-for-byte, got %q", gotEmpty)
	}

	loopback := []string{
		"http://127.0.0.1:8080",
		"http://localhost:3333/api",
		"http://[::1]:9000",
		"https://127.0.0.1:443",
	}
	for _, u := range loopback {
		if !IsLoopbackURL(u) {
			t.Errorf("expected IsLoopbackURL(%q) == true", u)
		}
	}
	nonLoopback := []string{
		"",
		"http://example.com:8080",
		"http://10.0.0.1:8080",
		"http://169.254.169.254/latest",
		"ftp://127.0.0.1:21",
		"://bad",
	}
	for _, u := range nonLoopback {
		if IsLoopbackURL(u) {
			t.Errorf("expected IsLoopbackURL(%q) == false", u)
		}
	}

	if got := NormalizeWorkspaceKey(" /tmp//repo/sub/.. "); got != "/tmp/repo" {
		t.Fatalf("NormalizeWorkspaceKey unexpected: %q", got)
	}

	u1, err := NewUUIDv4()
	if err != nil {
		t.Fatalf("NewUUIDv4 failed: %v", err)
	}
	u2, err := NewUUIDv4()
	if err != nil {
		t.Fatalf("NewUUIDv4 failed: %v", err)
	}
	if u1 == u2 || len(u1) != 36 || u1[14] != '4' {
		t.Fatalf("invalid UUIDv4 pair: %q, %q", u1, u2)
	}
}

// --- Daemon Discovery & Client Tests ---

func TestDaemonClientDiscoveryAndHMACPrecedence(t *testing.T) {
	dataDir := t.TempDir()
	argsOut := filepath.Join(dataDir, "dagctl-args.txt")

	mockBin := filepath.Join(dataDir, "dag-ctl")
	script := fmt.Sprintf(`#!/bin/sh
echo "$@" > %q
cat <<JSON
{
  "running": true,
  "started": false,
  "host": "claude",
  "pid": %d,
  "port": 43123,
  "url": "http://127.0.0.1:43123",
  "dashboard_url": "http://127.0.0.1:43123/?token=tok-ens&swarm=sw-x",
  "data_dir": %q,
  "runtime": {
    "port": 43123,
    "token": "tok-ens",
    "hmac_key": "rt-hmac",
    "host": "claude",
    "pid": %d,
    "started_at": "2026-01-01T00:00:00Z"
  }
}
JSON
`, argsOut, os.Getpid(), dataDir, os.Getpid())
	if err := os.WriteFile(mockBin, []byte(script), 0o755); err != nil {
		t.Fatalf("write mock dag-ctl: %v", err)
	}

	// 1. <data_dir>/hmac_key takes top precedence.
	if err := os.WriteFile(filepath.Join(dataDir, "hmac_key"), []byte("file-hmac-underscore\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, "hmac.key"), []byte("file-hmac-dot\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	dc, err := ConnectDaemon(context.Background(), DaemonConfig{
		Host:      "claude",
		DataDir:   dataDir,
		DagCtlBin: mockBin,
		SwarmID:   "sw-x",
	})
	if err != nil {
		t.Fatalf("ConnectDaemon via dag-ctl failed: %v", err)
	}
	if dc.HMACKey() != "file-hmac-underscore" {
		t.Fatalf("expected hmac_key file precedence, got %q", dc.HMACKey())
	}
	if dc.Token() != "tok-ens" || dc.Port() != 43123 || dc.MCPURL() != "http://127.0.0.1:43123/mcp" {
		t.Fatalf("unexpected daemon client fields: token=%q port=%d mcp=%q", dc.Token(), dc.Port(), dc.MCPURL())
	}
	recordedArgs, err := os.ReadFile(argsOut)
	if err != nil {
		t.Fatal(err)
	}
	argLine := strings.TrimSpace(string(recordedArgs))
	if !strings.Contains(argLine, "daemon ensure --host claude --json") || !strings.Contains(argLine, "--swarm sw-x") {
		t.Fatalf("unexpected dag-ctl args: %q", argLine)
	}
	tr, ok := dc.httpClient.Transport.(*http.Transport)
	if !ok || tr.Proxy != nil {
		t.Fatalf("expected loopback *http.Transport with Proxy==nil")
	}

	// 2. Remove hmac_key -> hmac.key fallback under --no-daemon reading runtime.json.
	_ = os.Remove(filepath.Join(dataDir, "hmac_key"))
	rtPath := filepath.Join(dataDir, "runtime.json")
	rtJSON := fmt.Sprintf(`{"port":44100,"token":"tok-nodae","hmac_key":"rt-nodae-hmac","host":"claude","pid":%d,"started_at":"2026-01-01T00:00:00Z"}`, os.Getpid())
	if err := os.WriteFile(rtPath, []byte(rtJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	dc2, err := ConnectDaemon(context.Background(), DaemonConfig{
		Host:        "claude",
		NoDaemon:    true,
		RuntimeFile: rtPath,
	})
	if err != nil {
		t.Fatalf("ConnectDaemon --no-daemon failed: %v", err)
	}
	if dc2.HMACKey() != "file-hmac-dot" || dc2.Token() != "tok-nodae" || dc2.Port() != 44100 {
		t.Fatalf("unexpected --no-daemon metadata: hmac=%q tok=%q port=%d", dc2.HMACKey(), dc2.Token(), dc2.Port())
	}

	// 3. Remove hmac.key -> runtime.hmac_key -> runtime.token fallback.
	_ = os.Remove(filepath.Join(dataDir, "hmac.key"))
	dc3, err := ConnectDaemon(context.Background(), DaemonConfig{NoDaemon: true, RuntimeFile: rtPath})
	if err != nil {
		t.Fatal(err)
	}
	if dc3.HMACKey() != "rt-nodae-hmac" {
		t.Fatalf("expected runtime.hmac_key fallback, got %q", dc3.HMACKey())
	}

	rtTokenOnly := fmt.Sprintf(`{"port":44101,"token":"tok-only","host":"claude","pid":%d,"started_at":"2026-01-01T00:00:00Z"}`, os.Getpid())
	if err := os.WriteFile(rtPath, []byte(rtTokenOnly), 0o600); err != nil {
		t.Fatal(err)
	}
	dc4, err := ConnectDaemon(context.Background(), DaemonConfig{NoDaemon: true, RuntimeFile: rtPath})
	if err != nil {
		t.Fatal(err)
	}
	if dc4.HMACKey() != "tok-only" {
		t.Fatalf("expected runtime.token fallback, got %q", dc4.HMACKey())
	}

	// 4. Reject non-loopback URL.
	if _, err := NewDaemonClientWithURL("http://10.20.30.40:8080", "tok", "hmac", DaemonConfig{}); err == nil {
		t.Fatalf("expected non-loopback URL rejection")
	}
}

func TestDaemonClientRESTHelpers(t *testing.T) {
	const wantTok = "secret-bearer-token"
	var mu sync.Mutex
	var hits []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Sidecar-Token") != wantTok {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		mu.Lock()
		hits = append(hits, r.Method+" "+r.URL.RequestURI())
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		body, _ := io.ReadAll(r.Body)

		switch r.URL.Path {
		case "/api/health":
			_, _ = w.Write([]byte(`{"status":"ok","active_swarms":1}`))
		case "/api/driver":
			_, _ = w.Write([]byte(`{"name":"claude","connected":true,"capabilities":{"supports_transcript_read":true}}`))
		case "/api/swarms":
			_, _ = w.Write([]byte(`{"swarms":[{"swarm_id":"sw-alpha","title":"Build TUI","status":"active"}]}`))
		case "/api/swarms/sw-alpha", "/api/conversations/conv-1/swarm":
			det := sampleSwarmDetail()
			_ = json.NewEncoder(w).Encode(det)
		case "/api/swarms/sw-alpha/board":
			if r.URL.Query().Get("channel") != "contracts" || r.URL.Query().Get("tail") != "1" {
				http.Error(w, "missing query", http.StatusBadRequest)
				return
			}
			_, _ = w.Write([]byte(`{"swarm_id":"sw-alpha","head_seq":3,"entries":[{"seq":3,"kind":"chat","author":"@w-1","text":"hi"}]}`))
		case "/api/swarms/sw-alpha/blackboard":
			_, _ = w.Write([]byte(`{"swarm_id":"sw-alpha","entries":[{"id":"bb-1","kind":"contract","title":"API"}]}`))
		case "/api/transcripts/conv-w1":
			_, _ = w.Write([]byte(`{"conversation_id":"conv-w1","driver":"claude","items":[{"role":"assistant","text":"hello"}]}`))
		case "/api/workspaces/graph":
			_, _ = w.Write([]byte(`{"ws_key":"/tmp/ws","swarms":[{"swarm_id":"sw-alpha"}]}`))
		case "/api/swarms/sw-alpha/verify":
			_, _ = w.Write([]byte(`{"swarm_id":"sw-alpha","all_verified":true,"total_checked":2}`))
		case "/api/swarms/sw-alpha/tasks/task-a/hold",
			"/api/swarms/sw-alpha/tasks/task-a/resume",
			"/api/swarms/sw-alpha/tasks/task-a/skip",
			"/api/swarms/sw-alpha/tasks/task-a/cancel":
			det := sampleSwarmDetail()
			_ = json.NewEncoder(w).Encode(TaskSurgeryResponse{Swarm: det.Swarm, EffectiveStats: det.EffectiveStats})
		case "/api/swarms/sw-alpha/members/w-1/kill":
			_, _ = w.Write([]byte(`{"killed":true}`))
		case "/api/swarms/sw-alpha/finish":
			det := sampleSwarmDetail()
			det.Swarm.Status = "completed"
			_ = json.NewEncoder(w).Encode(map[string]any{"swarm": det.Swarm})
		case "/api/swarms/sw-alpha/attention/att-1":
			_, _ = w.Write([]byte(`{"resolved":true,"swarm":{"swarm_id":"sw-alpha","status":"active"}}`))
		case "/api/hooks/post-tool-use":
			var req PostToolUseRequest
			_ = json.Unmarshal(body, &req)
			if req.ToolCall == nil || req.ToolCall.Name != "Edit" {
				http.Error(w, "bad toolCall", http.StatusBadRequest)
				return
			}
			_, _ = w.Write([]byte(`{"overwriteResult":"contended by w-2"}`))
		case "/api/hooks/stop":
			_, _ = w.Write([]byte(`{"decision":"continue","reason":"open leases"}`))
		case "/api/mcp/call":
			var call map[string]any
			_ = json.Unmarshal(body, &call)
			if call["name"] != "nex_federation_peers" {
				http.Error(w, "unexpected mcp call", http.StatusBadRequest)
				return
			}
			_, _ = w.Write([]byte(`{"isError":false,"structuredContent":{"configured":true,"peers":[{"peer_number":"100","peer_short_id":"p1","host_label":"remote-a","state":"online","online":true}]}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	dc, err := NewDaemonClientWithURL(srv.URL, wantTok, "hmac-k", DaemonConfig{Host: "claude"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	if h, err := dc.Health(ctx); err != nil || h.Status != "ok" {
		t.Fatalf("Health failed: %v %+v", err, h)
	}
	if drv, err := dc.GetDriver(ctx); err != nil || drv.Name != "claude" {
		t.Fatalf("GetDriver failed: %v %+v", err, drv)
	}
	if list, err := dc.ListSwarms(ctx); err != nil || len(list) != 1 || list[0].SwarmID != "sw-alpha" {
		t.Fatalf("ListSwarms failed: %v %+v", err, list)
	}
	if det, err := dc.GetSwarm(ctx, "sw-alpha"); err != nil || det.Swarm.SwarmID != "sw-alpha" {
		t.Fatalf("GetSwarm failed: %v %+v", err, det)
	}
	if det, err := dc.GetSwarmByConversation(ctx, "conv-1"); err != nil || det.Swarm.SwarmID != "sw-alpha" {
		t.Fatalf("GetSwarmByConversation failed: %v %+v", err, det)
	}
	if brd, err := dc.GetBoard(ctx, "sw-alpha", BoardQuery{Since: 1, Limit: 50, Kind: "chat", Channel: "contracts", Tail: true}); err != nil || brd.HeadSeq != 3 {
		t.Fatalf("GetBoard failed: %v %+v", err, brd)
	}
	if bb, err := dc.GetBlackboard(ctx, "sw-alpha"); err != nil || len(bb) != 1 || bb[0].ID != "bb-1" {
		t.Fatalf("GetBlackboard failed: %v %+v", err, bb)
	}
	if tr, err := dc.GetTranscript(ctx, "conv-w1", 25); err != nil || len(tr.Items) != 1 {
		t.Fatalf("GetTranscript failed: %v %+v", err, tr)
	}
	if g, err := dc.GetWorkspaceGraph(ctx, "/tmp/ws", "sw-alpha"); err != nil || g.WSKey != "/tmp/ws" {
		t.Fatalf("GetWorkspaceGraph failed: %v %+v", err, g)
	}
	if rep, err := dc.VerifySwarm(ctx, "sw-alpha", false, true); err != nil || !rep.AllVerified {
		t.Fatalf("VerifySwarm failed: %v %+v", err, rep)
	}
	if _, err := dc.HoldTask(ctx, "sw-alpha", "task-a", "pause"); err != nil {
		t.Fatalf("HoldTask failed: %v", err)
	}
	if _, err := dc.ResumeTask(ctx, "sw-alpha", "task-a", "go"); err != nil {
		t.Fatalf("ResumeTask failed: %v", err)
	}
	if _, err := dc.SkipTask(ctx, "sw-alpha", "task-a", "skip", false, nil); err != nil {
		t.Fatalf("SkipTask failed: %v", err)
	}
	if _, err := dc.CancelTask(ctx, "sw-alpha", "task-a", "cancel", false); err != nil {
		t.Fatalf("CancelTask failed: %v", err)
	}
	if err := dc.KillMember(ctx, "sw-alpha", "w-1", false); err != nil {
		t.Fatalf("KillMember failed: %v", err)
	}
	if fin, err := dc.FinishSwarm(ctx, "sw-alpha", "completed", true, false); err != nil || fin.Status != "completed" {
		t.Fatalf("FinishSwarm failed: %v %+v", err, fin)
	}
	if att, err := dc.ResolveAttention(ctx, "sw-alpha", "att-1", ResolveAttentionRequest{Allow: true, Answer: "ok"}); err != nil || !att.Resolved {
		t.Fatalf("ResolveAttention failed: %v %+v", err, att)
	}
	if ptu, err := dc.PostToolUse(ctx, PostToolUseRequest{
		ConversationID: "conv-1",
		StepIdx:        1,
		ToolCall:       &HookToolCall{ID: "tc-1", Name: "Edit", Args: map[string]any{"file_path": "/a.go"}},
	}); err != nil || ptu.OverwriteResult != "contended by w-2" {
		t.Fatalf("PostToolUse failed: %v %+v", err, ptu)
	}
	if sg, err := dc.CheckStopGuard(ctx, "conv-1"); err != nil || sg.Decision != "continue" {
		t.Fatalf("CheckStopGuard failed: %v %+v", err, sg)
	}
	if peers, err := dc.GetFederationPeers(ctx, true); err != nil || !peers.Configured || len(peers.Peers) != 1 || peers.Peers[0].HostLabel != "remote-a" {
		t.Fatalf("GetFederationPeers failed: %v %+v", err, peers)
	}
}

func TestDaemonClientDualSSEStreamsAndReconnect(t *testing.T) {
	const wantTok = "sse-tok"
	var mu sync.Mutex
	var eventConns int
	var wakeConns int
	var lastEventIDs []string
	var lastWakeIDs []string
	var ackedIDs []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Sidecar-Token") != wantTok {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		flusher, _ := w.(http.Flusher)

		switch r.URL.Path {
		case "/api/events":
			if r.URL.Query().Get("include_new") != "1" {
				http.Error(w, "missing include_new", http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			mu.Lock()
			eventConns++
			conn := eventConns
			lastEventIDs = append(lastEventIDs, r.Header.Get("Last-Event-ID"))
			mu.Unlock()

			switch conn {
			case 1:
				_, _ = fmt.Fprint(w, "id: 1\nevent: swarm\ndata: {\"swarm_id\":\"sw-1\"}\n\n")
				_, _ = fmt.Fprint(w, "event: recycle\ndata: {\"reason\":\"rotate\"}\n\n")
				if flusher != nil {
					flusher.Flush()
				}
			case 2:
				_, _ = fmt.Fprint(w, "event: evicted\ndata: {\"reason\":\"lag\"}\n\n")
				if flusher != nil {
					flusher.Flush()
				}
			default:
				_, _ = fmt.Fprint(w, "id: 2\nevent: blackboard\ndata: {\"swarm_id\":\"sw-1\"}\n\n")
				if flusher != nil {
					flusher.Flush()
				}
				<-r.Context().Done()
			}

		case "/api/sessions/conv-sse/wakes":
			w.Header().Set("Content-Type", "text/event-stream")
			mu.Lock()
			wakeConns++
			conn := wakeConns
			lastWakeIDs = append(lastWakeIDs, r.Header.Get("Last-Event-ID"))
			mu.Unlock()

			if conn == 1 {
				_, _ = fmt.Fprint(w, "id: w-1\nevent: wake\ndata: {\"id\":\"wk-1\",\"client_message_id\":\"cm-1\",\"swarm_id\":\"sw-1\",\"prompt\":\"ping\"}\n\n")
				_, _ = fmt.Fprint(w, "event: recycle\ndata: {}\n\n")
				if flusher != nil {
					flusher.Flush()
				}
			} else {
				_, _ = fmt.Fprint(w, "id: w-2\nevent: wake\ndata: {\"id\":\"wk-2\",\"client_message_id\":\"cm-2\",\"swarm_id\":\"sw-1\",\"prompt\":\"pong\"}\n\n")
				if flusher != nil {
					flusher.Flush()
				}
				<-r.Context().Done()
			}

		case "/api/sessions/conv-sse/wakes/wk-1/ack", "/api/sessions/conv-sse/wakes/wk-2/ack":
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/sessions/conv-sse/wakes/"), "/ack")
			mu.Lock()
			ackedIDs = append(ackedIDs, id)
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true}`))

		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	dc, err := NewDaemonClientWithURL(srv.URL, wantTok, "hmac", DaemonConfig{
		EventBaseBackoff: 5 * time.Millisecond,
		EventMaxBackoff:  20 * time.Millisecond,
		RecycleBackoff:   5 * time.Millisecond,
		EvictedBackoff:   10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	var evMu sync.Mutex
	var events []SSEEvent
	var statuses []string
	var wakes []WakeEvent

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		dc.RunEventStream(ctx, func(ev SSEEvent) {
			evMu.Lock()
			events = append(events, ev)
			evMu.Unlock()
		}, func(st string) {
			evMu.Lock()
			statuses = append(statuses, st)
			evMu.Unlock()
		})
	}()
	go func() {
		defer wg.Done()
		dc.RunWakeStream(ctx, "conv-sse", func(wk WakeEvent) {
			evMu.Lock()
			wakes = append(wakes, wk)
			evMu.Unlock()
		}, nil)
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		evMu.Lock()
		gotEvents := len(events)
		gotWakes := len(wakes)
		evMu.Unlock()
		if gotEvents >= 2 && gotWakes >= 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	wg.Wait()

	evMu.Lock()
	defer evMu.Unlock()
	if len(events) < 2 || events[0].Event != "swarm" || events[1].Event != "blackboard" {
		t.Fatalf("unexpected SSE events sequence: %+v", events)
	}
	if len(wakes) < 2 || wakes[0].ID != "wk-1" || wakes[1].ID != "wk-2" {
		t.Fatalf("unexpected wake sequence: %+v", wakes)
	}
	mu.Lock()
	gotLastEvents := append([]string(nil), lastEventIDs...)
	gotLastWakes := append([]string(nil), lastWakeIDs...)
	gotEarlyAcks := append([]string(nil), ackedIDs...)
	mu.Unlock()
	if len(gotLastEvents) < 3 || gotLastEvents[1] != "1" {
		t.Fatalf("expected Last-Event-ID=1 on reconnect after recycle/evicted, got %v", gotLastEvents)
	}
	if len(gotLastWakes) < 2 || gotLastWakes[1] != "w-1" {
		t.Fatalf("expected Last-Event-ID=w-1 on wake reconnect, got %v", gotLastWakes)
	}
	// RunWakeStream must NOT prematurely ACK wakes before delivery.
	if len(gotEarlyAcks) != 0 {
		t.Fatalf("expected RunWakeStream not to auto-ack wakes, got %v", gotEarlyAcks)
	}
	// Explicit AckWake succeeds once caller delivers each wake.
	for _, wk := range wakes[:2] {
		if err := dc.AckWake(context.Background(), wk.ConversationID, wk.EffectiveID()); err != nil {
			t.Fatalf("AckWake(%s) failed: %v", wk.EffectiveID(), err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(ackedIDs) < 2 {
		t.Fatalf("expected 2 explicit wake acks, got %v", ackedIDs)
	}
}

// --- Model / UI Tests ---

func TestModelResponsiveLayoutAndInspectorTabs(t *testing.T) {
	bidi := newMockBidiClient()
	m := NewModel(Config{SessionID: "sess-1", ConvID: "conv-1", SwarmID: "sw-alpha"}, bidi, nil)
	h := newTestHarness(t, m)

	// Narrow mode (<110 cols): single-pane Chat with Ctrl+B toggle to Inspector.
	h.send(tea.WindowSizeMsg{Width: 92, Height: 28})
	if h.model.isSplitLayout() {
		t.Fatalf("expected non-split layout at width 92")
	}
	if h.model.focus != PaneChat {
		t.Fatalf("expected initial focus PaneChat, got %v", h.model.focus)
	}
	chatView := h.model.View()
	if !strings.Contains(chatView, "Claude Chat") || !strings.Contains(chatView, "chat (Ctrl+B inspector)") {
		t.Fatalf("expected narrow chat view, got:\n%s", chatView)
	}

	h.sendKey("ctrl+b")
	if h.model.focus != PaneInspector {
		t.Fatalf("expected focus PaneInspector after Ctrl+B")
	}
	inspView := h.model.View()
	if !strings.Contains(inspView, "1:Swarm") || !strings.Contains(inspView, "inspector (Ctrl+B chat)") {
		t.Fatalf("expected narrow inspector view after Ctrl+B, got:\n%s", inspView)
	}

	h.sendKey("ctrl+b")
	if h.model.focus != PaneChat {
		t.Fatalf("expected focus PaneChat after second Ctrl+B")
	}

	// Wide mode (>=110 cols): 60/40 split shows both panes simultaneously.
	h.send(tea.WindowSizeMsg{Width: 120, Height: 36})
	if !h.model.isSplitLayout() {
		t.Fatalf("expected split layout at width 120")
	}
	det := sampleSwarmDetail()
	h.send(SwarmLoadedMsg{Detail: &det})
	splitView := h.model.View()
	if !strings.Contains(splitView, "Claude Chat") || !strings.Contains(splitView, "1:Swarm") || !strings.Contains(splitView, "Build TUI") || !strings.Contains(splitView, "split 60/40") {
		t.Fatalf("expected split view with both panes & swarm details, got:\n%s", splitView)
	}

	// Switch inspector tabs via 1..4 & [ / ].
	h.sendKey("ctrl+b") // focus inspector
	h.sendKey("2")
	if h.model.inspectorTab != TabBoard {
		t.Fatalf("expected TabBoard on key '2'")
	}
	h.sendKey("3")
	if h.model.inspectorTab != TabMesh {
		t.Fatalf("expected TabMesh on key '3'")
	}
	h.sendKey("4")
	if h.model.inspectorTab != TabProofs {
		t.Fatalf("expected TabProofs on key '4'")
	}
	h.sendKey("[")
	if h.model.inspectorTab != TabMesh {
		t.Fatalf("expected TabMesh on '[' from Proofs")
	}
	h.sendKey("]")
	if h.model.inspectorTab != TabProofs {
		t.Fatalf("expected TabProofs on ']' from Mesh")
	}
}

func TestModelStreamingChatToolsAndPostToolUse(t *testing.T) {
	var mu sync.Mutex
	var postedTools []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/hooks/post-tool-use":
			var req PostToolUseRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			if req.ToolCall != nil {
				postedTools = append(postedTools, req.ToolCall.Name)
			}
			mu.Unlock()
			_, _ = w.Write([]byte(`{"overwriteResult":"[Nectere] sibling lease warning on a.go"}`))
		case "/api/hooks/stop":
			_, _ = w.Write([]byte(`{"decision":"approve"}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	defer srv.Close()

	dc, err := NewDaemonClientWithURL(srv.URL, "tok", "hmac", DaemonConfig{})
	if err != nil {
		t.Fatal(err)
	}
	bidi := newMockBidiClient()
	m := NewModel(Config{SessionID: "s1", ConvID: "conv-post", WorkDir: "/tmp/ws"}, bidi, dc)
	h := newTestHarness(t, m)
	h.send(tea.WindowSizeMsg{Width: 120, Height: 36})

	// Type prompt and verify input history.
	h.typeAndEnter("inspect files")
	h.waitUntil("user prompt sent", func(_ *Model) bool {
		return len(bidi.snapshotCalls()) == 1
	})
	h.sendKey("up")
	if h.model.composer.Value() != "inspect files" {
		t.Fatalf("expected up-arrow to recall history, got %q", h.model.composer.Value())
	}
	h.sendKey("down")
	if h.model.composer.Value() != "" {
		t.Fatalf("expected down-arrow to restore empty draft, got %q", h.model.composer.Value())
	}

	// Simulate streaming assistant text + Edit (forwarded) + Read (not forwarded).
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{
		Type:       "system",
		Model:      "claude-sonnet",
		MCPServers: []claudebidi.MCPServerStatus{{Name: "nectere", Status: "connected"}},
	}})
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{
		Type: "assistant", ItemID: "msg-1", IsDelta: true, Text: "Hello ",
	}})
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{
		Type: "assistant", ItemID: "msg-1", IsDelta: true, Text: "world!",
	}})
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{
		Type: "tool_call", CallID: "call-read", ToolName: "Read",
		ToolInput: map[string]any{"file_path": "/tmp/ws/b.go"},
	}})
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{
		Type: "tool_result", CallID: "call-read", Text: "package b",
	}})
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{
		Type: "tool_call", CallID: "call-edit", ToolName: "Edit",
		ToolInput: map[string]any{"file_path": "/tmp/ws/a.go"},
	}})
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{
		Type: "tool_result", CallID: "call-edit", Text: "edited ok",
	}})

	h.waitUntil("workspace advisory from Edit post-tool-use", func(mm *Model) bool {
		for _, it := range mm.chatItems {
			if it.Title == "Workspace Advisory" && strings.Contains(it.Text, "sibling lease warning") {
				return true
			}
		}
		return false
	})

	mu.Lock()
	gotTools := append([]string(nil), postedTools...)
	mu.Unlock()
	if len(gotTools) != 1 || gotTools[0] != "Edit" {
		t.Fatalf("expected only Edit forwarded to post-tool-use, got %v", gotTools)
	}

	// Toggle collapsible tool block with Ctrl+O (starts collapsed -> expands).
	h.sendKey("ctrl+o")
	var editExpanded bool
	for _, it := range h.model.chatItems {
		if it.ID == "tool-call-edit" && !it.Collapsed {
			editExpanded = true
		}
	}
	if !editExpanded {
		t.Fatalf("expected Ctrl+O to expand latest tool block")
	}

	// Finish turn with result event.
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{
		Type:         "result",
		TotalCostUSD: 0.0123,
		Usage:        &claudebidi.TokenUsage{InputTokens: 100, OutputTokens: 50},
	}})
	if h.model.turnBusy {
		t.Fatalf("expected turnBusy == false after result")
	}
	if h.model.totalCostUSD < 0.012 {
		t.Fatalf("expected cost updated, got %v", h.model.totalCostUSD)
	}
}

func TestModelWakeFIFOQueueDedupAndNoWake(t *testing.T) {
	bidi := newMockBidiClient()
	m := NewModel(Config{SessionID: "s1", ConvID: "conv-w", WorkDir: "/tmp/ws"}, bidi, nil)
	h := newTestHarness(t, m)

	// Busy while a prompt runs -> incoming wakes queue FIFO & dedup by client_message_id.
	h.typeAndEnter("initial work")
	h.waitUntil("initial user prompt sent", func(_ *Model) bool {
		return len(bidi.snapshotCalls()) == 1
	})

	w1 := WakeEvent{ID: "w1", ClientMessageID: "cmsg-1", SwarmID: "sw-1", MemberName: "coord", Prompt: "first wake"}
	w1Dup := WakeEvent{ID: "w1-dup", ClientMessageID: "cmsg-1", SwarmID: "sw-1", MemberName: "coord", Prompt: "first wake dup"}
	w2 := WakeEvent{ID: "w2", ClientMessageID: "cmsg-2", SwarmID: "sw-1", MemberName: "coord", Prompt: "second wake"}

	h.send(WakeMsg{Wake: w1})
	h.send(WakeMsg{Wake: w1Dup})
	h.send(WakeMsg{Wake: w2})

	if len(h.model.wakeQueue) != 2 {
		t.Fatalf("expected 2 deduped queued wakes while busy, got %d", len(h.model.wakeQueue))
	}
	if len(bidi.snapshotCalls()) != 1 {
		t.Fatalf("expected no wake injected while busy, got %d calls", len(bidi.snapshotCalls()))
	}

	// Turn 1 finishes -> auto-flushes w1.
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{Type: "result"}})
	h.waitUntil("w1 auto-flushed", func(_ *Model) bool {
		calls := bidi.snapshotCalls()
		return len(calls) == 2 && calls[1].Text == "first wake"
	})
	if len(h.model.wakeQueue) != 1 {
		t.Fatalf("expected 1 remaining wake in queue, got %d", len(h.model.wakeQueue))
	}

	// Turn 2 finishes -> auto-flushes w2.
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{Type: "result"}})
	h.waitUntil("w2 auto-flushed", func(_ *Model) bool {
		calls := bidi.snapshotCalls()
		return len(calls) == 3 && calls[2].Text == "second wake"
	})

	// Check [wake] banner exists in chatItems.
	var foundBanner bool
	for _, it := range h.model.chatItems {
		if it.Kind == ChatWake && strings.Contains(it.Text, "[wake]") {
			foundBanner = true
			break
		}
	}
	if !foundBanner {
		t.Fatalf("expected [wake] banner in chatItems")
	}

	// Test --no-wake (toast-only mode).
	mNoWake := NewModel(Config{SessionID: "s2", ConvID: "conv-nw", NoWake: true}, newMockBidiClient(), nil)
	hNW := newTestHarness(t, mNoWake)
	hNW.send(WakeMsg{Wake: WakeEvent{ID: "wnw", ClientMessageID: "c-nw", Prompt: "do not inject"}})
	hNW.drainQuiet(30 * time.Millisecond)
	if len(hNW.model.wakeQueue) != 0 || !strings.Contains(hNW.model.toast, "toast-only") {
		t.Fatalf("expected toast-only handling under NoWake, queue=%d toast=%q", len(hNW.model.wakeQueue), hNW.model.toast)
	}
	if len(mNoWake.bidi.(*mockBidiClient).snapshotCalls()) != 0 {
		t.Fatalf("expected zero SendUserMessage calls under NoWake")
	}
}

func TestModelModalsCanUseToolAttentionStopGuardAndCtrlC(t *testing.T) {
	var mu sync.Mutex
	var resolvedReq ResolveAttentionRequest
	var stopDecision = "continue"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/swarms/sw-alpha/attention/att-q":
			_ = json.NewDecoder(r.Body).Decode(&resolvedReq)
			mu.Lock()
			_, _ = w.Write([]byte(`{"resolved":true,"swarm":{"swarm_id":"sw-alpha","status":"active"}}`))
			mu.Unlock()
		case "/api/hooks/stop":
			mu.Lock()
			dec := stopDecision
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(StopGuardResponse{Decision: dec, Reason: "Open worker lease"})
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	defer srv.Close()

	dc, err := NewDaemonClientWithURL(srv.URL, "tok", "hmac", DaemonConfig{})
	if err != nil {
		t.Fatal(err)
	}
	bidi := newMockBidiClient()
	baseNow := time.Date(2026, 12, 13, 18, 0, 0, 0, time.UTC)
	nowVal := baseNow
	var nowMu sync.Mutex

	m := NewModel(Config{
		SessionID: "s1",
		ConvID:    "conv-m",
		SwarmID:   "sw-alpha",
		Now: func() time.Time {
			nowMu.Lock()
			defer nowMu.Unlock()
			return nowVal
		},
	}, bidi, dc)
	h := newTestHarness(t, m)
	h.send(tea.WindowSizeMsg{Width: 120, Height: 36})

	// 1. can_use_tool modal: allow ('y'), session-allow ('s' + auto-allow 2nd), deny ('n').
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{
		Type: "control_request", Subtype: "can_use_tool", RequestID: "req-1",
		ToolName: "Read", CallID: "c-1",
	}})
	if h.model.activeModal != ModalCanUseTool {
		t.Fatalf("expected ModalCanUseTool, got %v", h.model.activeModal)
	}
	h.sendKey("y")
	h.waitUntil("req-1 allow response", func(_ *Model) bool {
		for _, c := range bidi.snapshotCalls() {
			if c.RequestID == "req-1" && c.Decision.Behavior == "allow" {
				return true
			}
		}
		return false
	})

	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{
		Type: "control_request", Subtype: "can_use_tool", RequestID: "req-2",
		ToolName: "Bash", CallID: "c-2",
	}})
	h.sendKey("s") // session-allow Bash
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{
		Type: "control_request", Subtype: "can_use_tool", RequestID: "req-2b",
		ToolName: "Bash", CallID: "c-2b",
	}})
	if h.model.activeModal != ModalNone {
		t.Fatalf("expected second Bash call to auto-allow without opening modal")
	}
	h.waitUntil("req-2 and req-2b allowed", func(_ *Model) bool {
		var saw2, saw2b bool
		for _, c := range bidi.snapshotCalls() {
			if c.RequestID == "req-2" && c.Decision.Behavior == "allow" {
				saw2 = true
			}
			if c.RequestID == "req-2b" && c.Decision.Behavior == "allow" {
				saw2b = true
			}
		}
		return saw2 && saw2b
	})

	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{
		Type: "control_request", Subtype: "can_use_tool", RequestID: "req-3",
		ToolName: "Write", CallID: "c-3",
	}})
	h.sendKey("n")
	h.waitUntil("req-3 deny response", func(_ *Model) bool {
		for _, c := range bidi.snapshotCalls() {
			if c.RequestID == "req-3" && c.Decision.Behavior == "deny" {
				return true
			}
		}
		return false
	})

	// 2. Attention modal with structured questions.
	det := sampleSwarmDetail()
	det.Swarm.Attention = []AttentionEvent{{
		ID: "att-q", Revision: "revision-q",
		Kind:    "question",
		Summary: "Approve strategy?",
		Pending: true,
		Questions: []AttentionQuestion{{
			Question: "Choose mode",
			Options: []AttentionQuestionOption{
				{ID: "opt-fast", Text: "Fast"},
				{ID: "opt-safe", Text: "Safe"},
			},
		}},
	}}
	h.send(SwarmLoadedMsg{Detail: &det})
	if h.model.activeModal != ModalAttention {
		t.Fatalf("expected ModalAttention opened on pending attention event")
	}
	h.sendKey("1")
	h.sendKey("enter")
	h.waitUntil("attention resolved", func(mm *Model) bool {
		return mm.activeModal == ModalNone && mm.handledAttnIDs["att-q.revision-q"]
	})
	mu.Lock()
	gotAttn := resolvedReq
	mu.Unlock()
	if gotAttn.ExpectedRevision != "revision-q" || gotAttn.RequestID == "" || !gotAttn.Allow || len(gotAttn.Answers) != 1 || len(gotAttn.Answers[0].SelectedOptionIDs) != 1 || gotAttn.Answers[0].SelectedOptionIDs[0] != "opt-fast" {
		t.Fatalf("unexpected resolved attention payload: %+v", gotAttn)
	}

	// 3. Single Ctrl+C interrupts busy turn without quitting.
	h.typeAndEnter("long running")
	h.waitUntil("turn busy", func(mm *Model) bool { return mm.turnBusy })
	h.sendKey("ctrl+c")
	h.waitUntil("interrupt sent", func(_ *Model) bool {
		for _, c := range bidi.snapshotCalls() {
			if c.Kind == "interrupt" {
				return true
			}
		}
		return false
	})
	if h.quitSeen() {
		t.Fatalf("single Ctrl+C should interrupt, not quit")
	}

	// 4. Double Ctrl+C within window triggers stop-guard modal, 'n' dismisses, /quit + 'y' quits.
	nowMu.Lock()
	nowVal = nowVal.Add(300 * time.Millisecond)
	nowMu.Unlock()
	h.sendKey("ctrl+c")
	h.waitUntil("stop-guard modal opened", func(mm *Model) bool {
		return mm.activeModal == ModalStopGuard
	})
	h.sendKey("n")
	if h.model.activeModal != ModalNone {
		t.Fatalf("expected 'n' to dismiss stop-guard modal")
	}

	// Confirm quit via ModalStopGuard 'y'.
	h.typeAndEnter("/quit")
	h.waitUntil("stop-guard re-opened on /quit", func(mm *Model) bool {
		return mm.activeModal == ModalStopGuard
	})
	h.sendKey("y")
	if !h.model.quitting {
		t.Fatalf("expected quitting=true after force quit confirmation")
	}
}

func TestModelSwarmSurgeryAndProofHotkeys(t *testing.T) {
	var mu sync.Mutex
	var actions []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		actions = append(actions, r.Method+" "+r.URL.Path)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		det := sampleSwarmDetail()
		switch {
		case strings.HasSuffix(r.URL.Path, "/verify"):
			_ = json.NewEncoder(w).Encode(SwarmProofReport{
				SwarmID:          "sw-alpha",
				AllVerified:      true,
				GoalPlanVerified: true,
				TotalChecked:     2,
				Items:            []ProofVerificationItem{{Kind: "task", Name: "task-a", Verified: true}},
			})
		case strings.HasPrefix(r.URL.Path, "/api/transcripts/"):
			_ = json.NewEncoder(w).Encode(TranscriptPayload{
				ConversationID: "conv-coord",
				Items:          []TranscriptItem{{Role: "user", Text: "start"}},
			})
		case strings.HasSuffix(r.URL.Path, "/finish"):
			_ = json.NewEncoder(w).Encode(map[string]any{"swarm": det.Swarm})
		case strings.HasSuffix(r.URL.Path, "/kill"):
			_, _ = w.Write([]byte(`{"ok":true}`))
		case strings.Contains(r.URL.Path, "/tasks/"):
			_ = json.NewEncoder(w).Encode(TaskSurgeryResponse{Swarm: det.Swarm, EffectiveStats: det.EffectiveStats})
		case r.URL.Path == "/api/swarms/sw-alpha":
			_ = json.NewEncoder(w).Encode(det)
		case r.URL.Path == "/api/swarms/sw-alpha/board":
			_, _ = w.Write([]byte(`{"swarm_id":"sw-alpha","head_seq":1}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	defer srv.Close()

	dc, err := NewDaemonClientWithURL(srv.URL, "tok", "hmac", DaemonConfig{})
	if err != nil {
		t.Fatal(err)
	}
	m := NewModel(Config{SessionID: "s1", ConvID: "conv-surg", SwarmID: "sw-alpha"}, newMockBidiClient(), dc)
	h := newTestHarness(t, m)
	h.send(tea.WindowSizeMsg{Width: 120, Height: 36})

	det := sampleSwarmDetail()
	h.send(SwarmLoadedMsg{Detail: &det})
	h.sendKey("ctrl+b") // focus Inspector (TabSwarm)

	wantSuffixes := []struct {
		key    string
		suffix string
	}{
		{"h", "/tasks/task-a/hold"},
		{"r", "/tasks/task-a/resume"},
		{"s", "/tasks/task-a/skip"},
		{"x", "/tasks/task-a/cancel"},
		{"k", "/members/w-1/kill"},
		{"f", "/swarms/sw-alpha/finish"},
	}
	for _, tc := range wantSuffixes {
		h.sendKey(tc.key)
		h.waitUntil("action "+tc.suffix, func(_ *Model) bool {
			mu.Lock()
			defer mu.Unlock()
			for _, a := range actions {
				if strings.HasSuffix(a, tc.suffix) {
					return true
				}
			}
			return false
		})
	}

	// Switch to TabProofs ('4'), press 'v' to verify proofs, press 'enter' to inspect member transcript.
	h.sendKey("4")
	h.sendKey("v")
	h.waitUntil("proofs verified", func(mm *Model) bool {
		return mm.proofReport != nil && mm.proofReport.AllVerified
	})
	h.sendKey("enter")
	h.waitUntil("transcript loaded", func(mm *Model) bool {
		return mm.selectedConvID != "" && mm.transcripts[mm.selectedConvID] != nil
	})
	view := h.model.View()
	if !strings.Contains(view, "ALL VERIFIED") || !strings.Contains(view, "Transcript:") {
		t.Fatalf("expected proofs and transcript in view, got:\n%s", view)
	}
}

func TestModelSlashCommands(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/swarms/sw-alpha":
			det := sampleSwarmDetail()
			_ = json.NewEncoder(w).Encode(det)
		case "/api/swarms/sw-alpha/board":
			_, _ = w.Write([]byte(`{"swarm_id":"sw-alpha","head_seq":2}`))
		case "/api/swarms/sw-alpha/blackboard":
			_, _ = w.Write([]byte(`{"swarm_id":"sw-alpha","entries":[]}`))
		case "/api/swarms/sw-alpha/verify":
			_ = json.NewEncoder(w).Encode(SwarmProofReport{SwarmID: "sw-alpha", AllVerified: true})
		case "/api/workspaces/graph":
			_, _ = w.Write([]byte(`{"workspace_key":"/tmp/ws"}`))
		case "/api/mcp/call":
			_, _ = w.Write([]byte(`{"isError":false,"structuredContent":{"enabled":true,"peers":[]}}`))
		case "/api/hooks/stop":
			_, _ = w.Write([]byte(`{"decision":"approve"}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	defer srv.Close()

	dc, err := NewDaemonClientWithURL(srv.URL, "tok", "hmac", DaemonConfig{})
	if err != nil {
		t.Fatal(err)
	}
	bidi := newMockBidiClient()
	var euid = 1000
	m := NewModel(Config{
		SessionID: "s1",
		ConvID:    "conv-slash",
		WorkDir:   "/tmp/ws",
		GetEUID:   func() int { return euid },
	}, bidi, dc)
	h := newTestHarness(t, m)
	h.send(tea.WindowSizeMsg{Width: 120, Height: 36})

	h.typeAndEnter("/swarm sw-alpha")
	h.waitUntil("swarm loaded via /swarm", func(mm *Model) bool {
		return mm.activeSwarmID == "sw-alpha" && mm.swarmDetail != nil
	})
	h.sendKey("esc") // back to chat

	h.typeAndEnter("/model opus")
	h.waitUntil("model set via /model", func(mm *Model) bool {
		return mm.cfg.Model == "opus"
	})

	h.typeAndEnter("/effort high")
	if h.model.cfg.Effort != "" {
		t.Fatalf("expected /effort high not to mutate startup effort, got %q", h.model.cfg.Effort)
	}
	if !strings.Contains(h.model.toast, "startup") || !strings.Contains(h.model.toast, "--effort") {
		t.Fatalf("expected honest startup-only /effort toast, got %q", h.model.toast)
	}

	h.typeAndEnter("/mode plan")
	h.waitUntil("mode set via /mode", func(mm *Model) bool {
		return mm.cfg.PermissionMode == "plan"
	})

	// Reject bypassPermissions as root (euid==0).
	euid = 0
	h.typeAndEnter("/mode bypassPermissions")
	if !h.model.toastIsErr || !errors.Is(claudebidi.ValidatePermissionForUID("bypassPermissions", 0), claudebidi.ErrRootBypassDisallowed) {
		t.Fatalf("expected root bypass rejection toast, got err=%v toast=%q", h.model.toastIsErr, h.model.toast)
	}
	euid = 1000

	h.typeAndEnter("/interrupt")
	h.waitUntil("interrupt sent via /interrupt", func(_ *Model) bool {
		for _, c := range bidi.snapshotCalls() {
			if c.Kind == "interrupt" {
				return true
			}
		}
		return false
	})

	h.typeAndEnter("/board")
	if h.model.inspectorTab != TabBoard || h.model.focus != PaneInspector {
		t.Fatalf("expected /board to switch to TabBoard")
	}
	h.sendKey("esc")

	h.typeAndEnter("/mesh")
	h.waitUntil("/mesh loaded peers/graph", func(mm *Model) bool {
		return mm.inspectorTab == TabMesh && mm.wsGraph != nil
	})
	h.sendKey("esc")

	h.typeAndEnter("/proofs")
	h.waitUntil("/proofs verified swarm", func(mm *Model) bool {
		return mm.inspectorTab == TabProofs && mm.proofReport != nil
	})
	h.sendKey("esc")

	h.typeAndEnter("/wakes off")
	if !h.model.cfg.NoWake {
		t.Fatalf("expected NoWake==true")
	}
	h.typeAndEnter("/wakes on")
	if h.model.cfg.NoWake {
		t.Fatalf("expected NoWake==false")
	}
	h.typeAndEnter("/wakes")

	h.typeAndEnter("/url")
	if !strings.Contains(h.model.toast, srv.URL) {
		t.Fatalf("expected /url toast to contain %s, got %q", srv.URL, h.model.toast)
	}

	h.typeAndEnter("/clear")
	if len(h.model.chatItems) != 0 {
		t.Fatalf("expected /clear to clear chatItems, got %d", len(h.model.chatItems))
	}

	h.typeAndEnter("/quit")
	h.waitUntil("clean exit on /quit when stop-guard approves", func(mm *Model) bool {
		return mm.quitting
	})
}
