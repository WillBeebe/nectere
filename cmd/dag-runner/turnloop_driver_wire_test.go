package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/engine"
	"github.com/WillBeebe/nectere/v2/internal/exchange"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/harness/antigravity"
	"github.com/WillBeebe/nectere/v2/internal/harness/claude"
	"github.com/WillBeebe/nectere/v2/internal/harness/codex"
	"github.com/WillBeebe/nectere/v2/internal/harness/cursor"
	"github.com/WillBeebe/nectere/v2/internal/harness/opencode"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/server"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	turnloopbootstrap "github.com/WillBeebe/nectere/v2/internal/turnloop/bootstrap"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/brokeradapter"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

// --- Isolated Fake Transports (Zero Live Binaries / Zero Network) ---

type wireFakeClaudeStream struct {
	mu     sync.Mutex
	events []claude.TurnEvent
	idx    int
	closed bool
}

func (s *wireFakeClaudeStream) Next(ctx context.Context) (claude.TurnEvent, error) {
	if err := ctx.Err(); err != nil {
		return claude.TurnEvent{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.idx >= len(s.events) {
		return claude.TurnEvent{}, io.EOF
	}
	ev := s.events[s.idx]
	s.idx++
	return ev, nil
}

func (s *wireFakeClaudeStream) Close() error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	return nil
}

type wireFakeClaudeTransport struct {
	mu     sync.Mutex
	turns  int
	closed bool
}

func (t *wireFakeClaudeTransport) Initialize(context.Context) error { return nil }
func (t *wireFakeClaudeTransport) ListModels(context.Context) ([]lsclient.ModelInfo, error) {
	return []lsclient.ModelInfo{{Label: "Claude Test", ModelEnum: "claude-test-1", IsDefault: true}}, nil
}
func (t *wireFakeClaudeTransport) StartTurn(_ context.Context, req claude.TurnRequest) (claude.TurnStream, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil, claude.ErrClosed
	}
	t.turns++
	sid := req.SessionID
	if sid == "" {
		sid = fmt.Sprintf("claude-sess-%d", t.turns)
	}
	return &wireFakeClaudeStream{
		events: []claude.TurnEvent{
			{Type: "system", Subtype: "init", SessionID: sid, Model: "claude-test-1"},
			// Streaming delta chatter must be suppressed without creating noise decisions.
			{Type: "assistant", SessionID: sid, Text: "delta chunk", IsDelta: true},
			// Failed tool call must emit failed phase without leaking canary text.
			{Type: "tool_result", SessionID: sid, CallID: fmt.Sprintf("call-c-%d", t.turns), ToolName: "shell", IsError: true, ErrorMessage: "canary alice@example.com /home/user/secret.key"},
			{Type: "result", Subtype: "success", SessionID: sid, Text: "done"},
		},
	}, nil
}
func (t *wireFakeClaudeTransport) CancelSession(context.Context, string) error { return nil }
func (t *wireFakeClaudeTransport) Close() error {
	t.mu.Lock()
	t.closed = true
	t.mu.Unlock()
	return nil
}

var _ codex.Transport = (*wireFakeCodexRPCTransport)(nil)

type wireFakeCodexRPCTransport struct {
	mu      sync.Mutex
	inbound chan []byte
	closed  bool
	turnSeq int
}

func newWireFakeCodexRPCTransport() *wireFakeCodexRPCTransport {
	return &wireFakeCodexRPCTransport{inbound: make(chan []byte, 64)}
}

func (t *wireFakeCodexRPCTransport) enqueue(v any) {
	raw, err := json.Marshal(v)
	if err != nil {
		return
	}
	t.mu.Lock()
	closed := t.closed
	t.mu.Unlock()
	if closed {
		return
	}
	t.inbound <- raw
}

func (t *wireFakeCodexRPCTransport) Send(_ context.Context, payload []byte) error {
	var msg struct {
		ID     json.RawMessage `json:"id"`
		Method string          `json:"method"`
		Params json.RawMessage `json:"params"`
	}
	if err := json.Unmarshal(payload, &msg); err != nil {
		return err
	}
	switch msg.Method {
	case "initialize":
		t.enqueue(map[string]any{
			"jsonrpc": "2.0",
			"id":      json.RawMessage(msg.ID),
			"result":  map[string]any{"userAgent": "codex-wire-test"},
		})
	case "model/list":
		t.enqueue(map[string]any{
			"jsonrpc": "2.0",
			"id":      json.RawMessage(msg.ID),
			"result": map[string]any{
				"data": []map[string]any{
					{"id": "codex-test-1", "displayName": "Codex Test", "isDefault": true},
				},
			},
		})
	case "thread/start":
		tid := "codex-thread-1"
		t.enqueue(map[string]any{
			"jsonrpc": "2.0",
			"id":      json.RawMessage(msg.ID),
			"result":  map[string]any{"thread": map[string]any{"id": tid}},
		})
		t.enqueue(map[string]any{
			"jsonrpc": "2.0",
			"method":  "thread/started",
			"params":  map[string]any{"thread": map[string]any{"id": tid}},
		})
	case "turn/start":
		var p struct {
			ThreadID string `json:"threadId"`
		}
		_ = json.Unmarshal(msg.Params, &p)
		t.mu.Lock()
		t.turnSeq++
		turnID := fmt.Sprintf("codex-turn-%d", t.turnSeq)
		t.mu.Unlock()
		t.enqueue(map[string]any{
			"jsonrpc": "2.0",
			"id":      json.RawMessage(msg.ID),
			"result":  map[string]any{"turn": map[string]any{"id": turnID}},
		})
		t.enqueue(map[string]any{
			"jsonrpc": "2.0",
			"method":  "turn/started",
			"params":  map[string]any{"threadId": p.ThreadID, "turn": map[string]any{"id": turnID}},
		})
		// Delta chatter suppressed.
		t.enqueue(map[string]any{
			"jsonrpc": "2.0",
			"method":  "item/agentMessage/delta",
			"params":  map[string]any{"threadId": p.ThreadID, "turnId": turnID, "delta": "stream noise"},
		})
		// Failed item boundary.
		t.enqueue(map[string]any{
			"jsonrpc": "2.0",
			"method":  "item/completed",
			"params": map[string]any{
				"threadId": p.ThreadID,
				"turnId":   turnID,
				"item":     map[string]any{"id": "item-fail-1", "type": "commandExecution", "status": "failed", "error": "canary bob@example.com /home/user/token"},
			},
		})
		// Terminal post_turn.
		t.enqueue(map[string]any{
			"jsonrpc": "2.0",
			"method":  "turn/completed",
			"params":  map[string]any{"threadId": p.ThreadID, "turn": map[string]any{"id": turnID, "status": "completed"}},
		})
	default:
		if len(msg.ID) > 0 {
			t.enqueue(map[string]any{
				"jsonrpc": "2.0",
				"id":      json.RawMessage(msg.ID),
				"result":  map[string]any{},
			})
		}
	}
	return nil
}

func (t *wireFakeCodexRPCTransport) Receive(ctx context.Context) ([]byte, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case raw, ok := <-t.inbound:
		if !ok {
			return nil, io.EOF
		}
		return raw, nil
	}
}

func (t *wireFakeCodexRPCTransport) Close() error {
	t.mu.Lock()
	if !t.closed {
		t.closed = true
		close(t.inbound)
	}
	t.mu.Unlock()
	return nil
}

type wireFakeCursorStream struct {
	mu     sync.Mutex
	events []cursor.TurnEvent
	idx    int
	closed bool
}

func (s *wireFakeCursorStream) Next(ctx context.Context) (cursor.TurnEvent, error) {
	if err := ctx.Err(); err != nil {
		return cursor.TurnEvent{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.idx >= len(s.events) {
		return cursor.TurnEvent{}, io.EOF
	}
	ev := s.events[s.idx]
	s.idx++
	return ev, nil
}

func (s *wireFakeCursorStream) Close() error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	return nil
}

type wireFakeCursorTransport struct {
	mu     sync.Mutex
	sessN  int
	turnN  int
	closed bool
}

func (t *wireFakeCursorTransport) Initialize(context.Context) error { return nil }
func (t *wireFakeCursorTransport) ListModels(context.Context) ([]lsclient.ModelInfo, error) {
	return []lsclient.ModelInfo{{Label: "Cursor Test", ModelEnum: "cursor-test-1", IsDefault: true}}, nil
}
func (t *wireFakeCursorTransport) CreateSession(context.Context, cursor.CreateSessionRequest) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.sessN++
	return fmt.Sprintf("cursor-sess-%d", t.sessN), nil
}
func (t *wireFakeCursorTransport) StartTurn(_ context.Context, req cursor.TurnRequest) (cursor.TurnStream, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil, cursor.ErrClosed
	}
	t.turnN++
	return &wireFakeCursorStream{
		events: []cursor.TurnEvent{
			{Type: "system", Subtype: "init", SessionID: req.SessionID, Model: "cursor-test-1"},
			{Type: "assistant", SessionID: req.SessionID, Text: "delta", IsDelta: true},
			{Type: "tool_call", Subtype: "completed", SessionID: req.SessionID, CallID: fmt.Sprintf("cur-call-%d", t.turnN), ToolName: "shell", Status: "error", IsError: true, ErrorMessage: "canary carol@example.com /home/user/id_rsa"},
			{Type: "result", Subtype: "success", SessionID: req.SessionID, Text: "done"},
		},
	}, nil
}
func (t *wireFakeCursorTransport) CancelSession(context.Context, string) error { return nil }
func (t *wireFakeCursorTransport) Close() error {
	t.mu.Lock()
	t.closed = true
	t.mu.Unlock()
	return nil
}

type wireFakeOpenCodeStream struct {
	mu     sync.Mutex
	events []opencode.TurnEvent
	idx    int
	closed bool
}

func (s *wireFakeOpenCodeStream) Next(ctx context.Context) (opencode.TurnEvent, error) {
	if err := ctx.Err(); err != nil {
		return opencode.TurnEvent{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.idx >= len(s.events) {
		return opencode.TurnEvent{}, io.EOF
	}
	ev := s.events[s.idx]
	s.idx++
	return ev, nil
}

func (s *wireFakeOpenCodeStream) Close() error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	return nil
}

type wireFakeOpenCodeTransport struct {
	mu     sync.Mutex
	sessN  int
	turnN  int
	closed bool
}

func (t *wireFakeOpenCodeTransport) Initialize(context.Context) error { return nil }
func (t *wireFakeOpenCodeTransport) ListModels(context.Context) ([]lsclient.ModelInfo, error) {
	return []lsclient.ModelInfo{{Label: "OpenCode Test", ModelEnum: "opencode-test-1", IsDefault: true}}, nil
}
func (t *wireFakeOpenCodeTransport) CreateSession(context.Context, opencode.CreateSessionRequest) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.sessN++
	return fmt.Sprintf("oc-sess-%d", t.sessN), nil
}
func (t *wireFakeOpenCodeTransport) ForkSession(context.Context, opencode.ForkSessionRequest) (string, error) {
	return t.CreateSession(context.Background(), opencode.CreateSessionRequest{})
}
func (t *wireFakeOpenCodeTransport) StartTurn(_ context.Context, req opencode.TurnRequest) (opencode.TurnStream, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil, opencode.ErrClosed
	}
	t.turnN++
	return &wireFakeOpenCodeStream{
		events: []opencode.TurnEvent{
			{Type: "system", Subtype: "step_start", SessionID: req.SessionID},
			{Type: "assistant", SessionID: req.SessionID, Text: "stream delta", IsDelta: true},
			{Type: "tool_call", SessionID: req.SessionID, CallID: fmt.Sprintf("oc-call-%d", t.turnN), ToolName: "bash", Status: "error", IsError: true, ErrorMessage: "canary dave@example.com /home/user/env"},
			{Type: "step_finish", Subtype: "stop", SessionID: req.SessionID},
		},
	}, nil
}
func (t *wireFakeOpenCodeTransport) CancelSession(context.Context, string) error { return nil }
func (t *wireFakeOpenCodeTransport) ExportSession(context.Context, string) ([]harness.TranscriptItem, error) {
	return nil, nil
}
func (t *wireFakeOpenCodeTransport) Close() error {
	t.mu.Lock()
	t.closed = true
	t.mu.Unlock()
	return nil
}

func startWireFakeAntigravityLS(t *testing.T) *httptest.Server {
	t.Helper()
	var seq atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/exa.language_server_pb.LanguageServerService/GetCascadeModelConfigData":
			_, _ = w.Write([]byte(`{"clientModelConfigs":[{"label":"Gemini Flash","modelOrAlias":{"model":"MODEL_GEMINI_FLASH"}}],"defaultOverrideModelConfig":{"modelOrAlias":{"model":"MODEL_GEMINI_FLASH"}}}`))
		case "/exa.language_server_pb.LanguageServerService/StartCascade":
			id := fmt.Sprintf("ag-wire-conv-%d", seq.Add(1))
			_, _ = w.Write([]byte(`{"cascadeId":"` + id + `"}`))
		case "/exa.language_server_pb.LanguageServerService/SendUserCascadeMessage":
			_, _ = w.Write([]byte(`{}`))
		case "/exa.language_server_pb.LanguageServerService/WaitForConversationFullyIdle":
			_, _ = w.Write([]byte(`{"timedOut":false}`))
		case "/exa.language_server_pb.LanguageServerService/CancelCascadeInvocation":
			_, _ = w.Write([]byte(`{}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func fetchDecisionCardsHTTP(t *testing.T, handler http.Handler, token, swarmID string) server.DecisionCardsResponse {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/swarms/"+swarmID+"/decision-cards", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET decision-cards status=%d body=%s", rec.Code, rec.Body.String())
	}
	var resp server.DecisionCardsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode decision-cards: %v", err)
	}
	return resp
}

func assertNoCanaryInCards(t *testing.T, resp server.DecisionCardsResponse, canaries ...string) {
	t.Helper()
	raw, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("marshal decision-cards: %v", err)
	}
	body := string(raw)
	for _, c := range canaries {
		if strings.Contains(body, c) {
			t.Fatalf("canary %q leaked into public decision-cards payload: %s", c, body)
		}
	}
}

func indexDagRoleCoverage(entries []swarm.RuntimeCoverageEntry) map[string]swarm.RuntimeCoverageEntry {
	out := make(map[string]swarm.RuntimeCoverageEntry, len(entries))
	for _, e := range entries {
		out[string(e.Runtime)+"|"+string(e.Role)] = e
	}
	return out
}

func TestDagRunnerDriverWire_AllSixRuntimesStartupToDecisionCard(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix PGID backend integration test")
	}
	ctx := context.Background()

	type runtimeSpec struct {
		host              string
		runtime           contract.RuntimeKind
		expectFullCovered bool
		setupDriverCfg    func(t *testing.T, cfg *harness.Config)
		postSpawnAction   func(t *testing.T, drv harness.Driver, sm *swarm.Manager, stack *turnloopbootstrap.Stack, swarmID, workerConvID string)
	}

	specs := []runtimeSpec{
		{
			host:              harness.HostClaude,
			runtime:           contract.RuntimeClaude,
			expectFullCovered: true,
			setupDriverCfg: func(_ *testing.T, cfg *harness.Config) {
				cfg.Options["transport"] = &wireFakeClaudeTransport{}
			},
			postSpawnAction: func(t *testing.T, drv harness.Driver, _ *swarm.Manager, _ *turnloopbootstrap.Stack, _, workerConvID string) {
				if _, err := drv.WaitForConversationFullyIdle(ctx, workerConvID, false); err != nil {
					t.Fatalf("claude WaitForConversationFullyIdle: %v", err)
				}
			},
		},
		{
			host:              harness.HostCodex,
			runtime:           contract.RuntimeCodex,
			expectFullCovered: true,
			setupDriverCfg: func(_ *testing.T, cfg *harness.Config) {
				cfg.Options["transport"] = newWireFakeCodexRPCTransport()
			},
			postSpawnAction: func(t *testing.T, drv harness.Driver, _ *swarm.Manager, _ *turnloopbootstrap.Stack, _, workerConvID string) {
				if _, err := drv.WaitForConversationFullyIdle(ctx, workerConvID, false); err != nil {
					t.Fatalf("codex WaitForConversationFullyIdle: %v", err)
				}
			},
		},
		{
			host:              harness.HostCursor,
			runtime:           contract.RuntimeCursor,
			expectFullCovered: true,
			setupDriverCfg: func(_ *testing.T, cfg *harness.Config) {
				cfg.Options["transport"] = &wireFakeCursorTransport{}
			},
			postSpawnAction: func(t *testing.T, drv harness.Driver, _ *swarm.Manager, _ *turnloopbootstrap.Stack, _, workerConvID string) {
				if _, err := drv.WaitForConversationFullyIdle(ctx, workerConvID, false); err != nil {
					t.Fatalf("cursor WaitForConversationFullyIdle: %v", err)
				}
			},
		},
		{
			host:              harness.HostOpenCode,
			runtime:           contract.RuntimeOpenCode,
			expectFullCovered: true,
			setupDriverCfg: func(_ *testing.T, cfg *harness.Config) {
				cfg.Options["transport"] = &wireFakeOpenCodeTransport{}
			},
			postSpawnAction: func(t *testing.T, drv harness.Driver, _ *swarm.Manager, _ *turnloopbootstrap.Stack, _, workerConvID string) {
				if _, err := drv.WaitForConversationFullyIdle(ctx, workerConvID, false); err != nil {
					t.Fatalf("opencode WaitForConversationFullyIdle: %v", err)
				}
			},
		},
		{
			host:              harness.HostAntigravity,
			runtime:           contract.RuntimeAntigravity,
			expectFullCovered: false, // Antigravity honestly keeps SupportsFailure=false & CoverageGap=true.
			setupDriverCfg: func(t *testing.T, cfg *harness.Config) {
				lsSrv := startWireFakeAntigravityLS(t)
				cfg.Endpoint = lsSrv.URL
				cfg.AuthToken = "csrf-wire-test"
				cfg.LSClient = lsclient.New(lsSrv.URL, "csrf-wire-test")
			},
			postSpawnAction: func(t *testing.T, drv harness.Driver, _ *swarm.Manager, _ *turnloopbootstrap.Stack, _, workerConvID string) {
				if _, err := drv.WaitForConversationFullyIdle(ctx, workerConvID, false); err != nil {
					t.Fatalf("antigravity WaitForConversationFullyIdle: %v", err)
				}
			},
		},
		{
			host:              "exec",
			runtime:           contract.RuntimeExec,
			expectFullCovered: true,
			setupDriverCfg: func(_ *testing.T, cfg *harness.Config) {
				cfg.Host = harness.HostClaude
				cfg.Options["transport"] = &wireFakeClaudeTransport{}
			},
			postSpawnAction: func(t *testing.T, _ harness.Driver, _ *swarm.Manager, stack *turnloopbootstrap.Stack, swarmID, _ string) {
				id := cogito.StreamIdentity{
					Runtime:     contract.RuntimeExec,
					Source:      contract.SourceExec,
					Mode:        cogito.ModeDriver,
					SwarmID:     swarmID,
					RootSwarmID: swarmID,
					MemberName:  "exec-worker-1",
					MemberRole:  contract.RoleExec,
				}
				if norm, _, err := stack.ObserveDriverEvent(ctx, id, cogito.ExecRawEvent{
					RawMetadata: cogito.RawMetadata{NativeEventID: "exec-wire-init-1", LogicalTurnID: "exec-turn-1"},
					Type:        "init",
				}); err != nil || !norm.Emitted {
					t.Fatalf("exec init ObserveDriverEvent: norm=%+v err=%v", norm, err)
				}
				if norm, cyc, err := stack.ObserveDriverEvent(ctx, id, cogito.ExecRawEvent{
					RawMetadata: cogito.RawMetadata{
						NativeEventID: "exec-wire-result-1",
						LogicalTurnID: "exec-turn-1",
						Progress:      contract.ProgressDelta{VerifiedCheckpoints: 1},
					},
					Type:          "turn_result",
					OK:            true,
					ZeroLLMTokens: true,
				}); err != nil || !norm.Emitted || cyc.Batch.DecisionID == "" {
					t.Fatalf("exec turn_result ObserveDriverEvent: norm=%+v cyc=%+v err=%v", norm, cyc, err)
				}
			},
		},
	}

	for _, sp := range specs {
		t.Run(string(sp.runtime), func(t *testing.T) {
			dataDir := t.TempDir()
			wsDir := t.TempDir()
			token := "wire-test-token-" + string(sp.runtime)
			hmacKey := "wire-hmac-" + string(sp.runtime)

			var swarmMgrRef atomic.Pointer[swarm.Manager]
			driverHost := sp.host
			if sp.runtime == contract.RuntimeExec {
				driverHost = harness.HostClaude
			}

			// Exact dag-runner main.go wiring sequence:
			// buildDriverConfig -> openRuntimeDriver -> inspectDagRunnerDriverWiring
			// -> loadDagRunnerTurnLoopConfig -> applyDagRunnerDriverWiring -> startDagRunnerTurnLoop
			driverCfg := buildDriverConfig(driverHost, dataDir, dataDir, dataDir, "", "http://127.0.0.1:0/mcp", token, hmacKey, &swarmMgrRef)
			if driverCfg.TurnObserver == nil {
				t.Fatalf("buildDriverConfig must wire TurnObserver")
			}
			sp.setupDriverCfg(t, &driverCfg)

			drv := openRuntimeDriver(ctx, driverCfg)
			defer func() { _ = drv.Close() }()

			wiring := inspectDagRunnerDriverWiring(driverHost, driverHost, drv, driverCfg.TurnObserver != nil)
			if !wiring.DriverHooksWired {
				t.Fatalf("expected connected driver %s to report DriverHooksWired=true, got %+v", sp.runtime, wiring)
			}

			wakeHub, wrappedLS, executionLS := prepareInteractiveWakeClients(drv)
			defer wakeHub.Close()

			dagMgr, err := engine.NewManager(executionLS, dataDir)
			if err != nil {
				t.Fatalf("engine.NewManager: %v", err)
			}
			sm, err := swarm.NewManager(executionLS, dataDir, dataDir, nil)
			if err != nil {
				t.Fatalf("swarm.NewManager: %v", err)
			}
			defer sm.Close()
			swarmMgrRef.Store(sm)
			dagMgr.SetSwarmManager(sm)

			clk, err := supervisor.NewExplicitBootClock("boot-wire-"+string(sp.runtime), time.Now().UTC().Add(-time.Hour))
			if err != nil {
				t.Fatalf("NewExplicitBootClock: %v", err)
			}
			envMap := map[string]string{
				turnloopbootstrap.EnvEnable:            "1",
				turnloopbootstrap.EnvPoolID:            "pool-wire-" + string(sp.runtime),
				turnloopbootstrap.EnvPoolIncarnation:   "inc-wire-1",
				turnloopbootstrap.EnvCPUMilli:          "4000",
				turnloopbootstrap.EnvMemoryMiB:         "4096",
				turnloopbootstrap.EnvParentCPUMilli:    "8000",
				turnloopbootstrap.EnvParentMemoryMiB:   "8192",
				turnloopbootstrap.EnvEnforcementMode:   string(contract.EnforcementProcessGroupBounded),
				turnloopbootstrap.EnvAllowPGIDFallback: "true",
				turnloopbootstrap.EnvWorkspaces:        wsDir,
				turnloopbootstrap.EnvOperatorPrincipal: "local:operator",
			}
			tlCfg, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, wiring.HostKind, "runner-wire-"+string(sp.runtime), func(k string) string { return envMap[k] })
			if err != nil {
				t.Fatalf("loadDagRunnerTurnLoopConfig: %v", err)
			}
			applyDagRunnerDriverWiring(&tlCfg, wiring)
			tlCfg.Clock = clk
			tlCfg.BrokerConfig = buildbroker.Config{
				TreeHashProvider: func(context.Context, string) (string, string, error) {
					return "commit-wire", strings.Repeat("a", 64), nil
				},
				PkgClosureProvider: func(context.Context, string, []string) (string, error) {
					return strings.Repeat("b", 64), nil
				},
			}

			stack, rep, err := startDagRunnerTurnLoop(ctx, sm, dataDir, tlCfg, nil)
			if err != nil {
				t.Fatalf("startDagRunnerTurnLoop: %v", err)
			}
			defer closeDagRunnerTurnLoop(stack, 5*time.Second)

			if !rep.ReasoningActive || !rep.ManagedComputeEnrolled || !rep.DriverHooksWired {
				t.Fatalf("unexpected StartReport: %+v", rep)
			}
			if rep.AllowsExchange || canStartDagRunnerExchangeServe(stack) {
				t.Fatalf("absent exchange config on managed stack must keep exchange serve blocked")
			}

			mcpExec := &mcp.Executor{
				Swarms:      sm,
				BuildBroker: stack.Broker(),
				LS:          wrappedLS,
				DataDir:     dataDir,
				Host:        driverHost,
				Token:       token,
				HMACKey:     hmacKey,
			}
			srv := server.New(server.Config{
				DataDir:          dataDir,
				Token:            token,
				HMACKey:          hmacKey,
				LS:               wrappedLS,
				InteractiveWakes: wakeHub,
				Manager:          dagMgr,
				Swarms:           sm,
				MCP:              mcpExec,
				HostLabel:        "runner-wire-" + string(sp.runtime),
				HostKind:         driverHost,
			})
			defer srv.Close()
			srv.SetBuildBroker(stack.Broker())
			sm.SetBuildBroker(stack.Broker())
			defer sm.SetBuildBroker(nil)
			wireDagRunnerTurnLoopServer(stack, srv)

			// 1. Initialize real swarm & spawn real member through actual driver.
			swSnap, err := sm.InitSwarm(ctx, swarm.InitSwarmRequest{
				Title:             "Wire Test " + string(sp.runtime),
				GoalPurpose:       "Verify startup-to-decision wiring for " + string(sp.runtime),
				CoordinatorConvID: "conv-coord-" + string(sp.runtime),
			})
			if err != nil {
				t.Fatalf("InitSwarm: %v", err)
			}

			var workerConvID string
			if sp.runtime != contract.RuntimeExec {
				spawned, err := sm.SpawnMemberBatch(ctx, swarm.SpawnMemberBatchRequest{
					SwarmID:      swSnap.SwarmID,
					CallerConvID: "conv-coord-" + string(sp.runtime),
					Name:         "w-" + string(sp.runtime),
					N:            1,
					Role:         swarm.RoleWorker,
					Brief:        "Run bounded verification task",
				})
				if err != nil || len(spawned) != 1 {
					t.Fatalf("SpawnMemberBatch(%s): spawned=%+v err=%v", sp.runtime, spawned, err)
				}
				workerConvID = spawned[0].ConversationID
			}

			sp.postSpawnAction(t, drv, sm, stack, swSnap.SwarmID, workerConvID)

			if err := stack.TurnLoop().FlushDriverEvents(ctx); err != nil {
				t.Fatalf("FlushDriverEvents: %v", err)
			}

			// 2. Verify actual startup-to-decision cards served via HTTP API and zero PII leaks.
			cardsResp := fetchDecisionCardsHTTP(t, srv.Handler(), token, swSnap.SwarmID)
			if !cardsResp.Available || !cardsResp.ReadOnly || len(cardsResp.Cards) < 2 {
				t.Fatalf("expected >=2 committed decision cards for %s, got available=%v cards=%d", sp.runtime, cardsResp.Available, len(cardsResp.Cards))
			}
			assertNoCanaryInCards(t, cardsResp,
				"alice@example.com", "bob@example.com", "carol@example.com", "dave@example.com",
				"secret.key", "id_rsa",
			)
			if err := stack.Evidence().AuditAllPublicViews(); err != nil {
				t.Fatalf("AuditAllPublicViews: %v", err)
			}

			// 3. Verify truthful 19-row RoleCoverageMatrix & zero extra inference calls.
			diag, err := stack.Diagnostics(ctx)
			if err != nil {
				t.Fatalf("Diagnostics: %v", err)
			}
			if diag.TurnLoopStats.ExtraInferenceCalls != 0 {
				t.Fatalf("ExtraInferenceCalls=%d, want 0", diag.TurnLoopStats.ExtraInferenceCalls)
			}
			if got := stack.TurnLoop().DroppedDriverEvents(); got != 0 {
				t.Fatalf("DroppedDriverEvents=%d, want 0", got)
			}
			byKey := indexDagRoleCoverage(diag.RoleCoverageMatrix)
			if len(byKey) != 19 {
				t.Fatalf("expected 19 role coverage rows, got %d", len(byKey))
			}
			if sp.runtime == contract.RuntimeExec {
				e := byKey["exec|exec"]
				if e.AdapterMode != cogito.ModeDriver || e.Status.CoverageGap {
					t.Fatalf("exec expected ModeDriver CoverageGap=false, got %+v", e)
				}
			} else {
				// Interactive coordinator has full 4/4 plugin hook coverage on OpenCode
				// (opencode/plugins/nectere.ts + cmd/nectere-hook/opencode.go), while all
				// other interactive coordinators remain honestly CoverageGap=true.
				coord := byKey[string(sp.runtime)+"|coordinator"]
				if sp.runtime == contract.RuntimeOpenCode {
					if coord.AdapterMode != cogito.ModeHookInteractive || coord.Status.CoverageGap || !cogito.IsFullTurnCovered(coord.Status) {
						t.Fatalf("interactive (opencode, coordinator) expected ModeHookInteractive full 4/4 coverage, got %+v", coord)
					}
				} else if coord.AdapterMode != cogito.ModeHookInteractive || !coord.Status.CoverageGap {
					t.Fatalf("interactive (%s, coordinator) must stay CoverageGap=true, got %+v", sp.runtime, coord)
				}
				for _, role := range []string{"worker", "verifier"} {
					e := byKey[string(sp.runtime)+"|"+role]
					if e.AdapterMode != cogito.ModeDriver {
						t.Fatalf("wired (%s, %s) expected ModeDriver, got %+v", sp.runtime, role, e)
					}
					if sp.expectFullCovered {
						if e.Status.CoverageGap || !cogito.IsFullTurnCovered(e.Status) {
							t.Fatalf("wired (%s, %s) expected full coverage, got %+v", sp.runtime, role, e)
						}
					} else {
						if e.Status.SupportsFailure || !e.Status.CoverageGap {
							t.Fatalf("antigravity (%s) must keep SupportsFailure=false CoverageGap=true, got %+v", role, e)
						}
					}
				}
			}

			// 4. Model driver turns consumed ZERO compute grants; authorized BuildBroker run consumes 1.
			if diag.AdapterStats.GrantsIssued != 0 {
				t.Fatalf("driver turns for %s must consume 0 compute grants, got %d", sp.runtime, diag.AdapterStats.GrantsIssued)
			}
			validMeta := map[string]string{
				brokeradapter.MetaAuthKind:     string(contract.AuthBoundedLocalRun),
				brokeradapter.MetaLocalRunID:   "wire-run-" + string(sp.runtime),
				brokeradapter.MetaAuthorizedBy: "local:operator",
				brokeradapter.MetaRunExpiresAt: clk.NowUTC().Add(time.Hour).Format(time.RFC3339Nano),
				brokeradapter.MetaRootSwarmID:  swSnap.SwarmID,
			}
			res1, err := stack.Broker().Run(ctx, buildbroker.RunRequest{
				WorkspaceDir: wsDir,
				Argv:         []string{"go", "version"},
				RunClass:     buildbroker.RunClassPurePinned,
				Scope:        swSnap.SwarmID,
				Principal:    "local-operator",
				CallerMeta:   validMeta,
			})
			if err != nil || res1.Receipt.ExitCode != 0 {
				t.Fatalf("authorized broker.Run: res=%+v err=%v", res1, err)
			}
			res2, err := stack.Broker().Run(ctx, buildbroker.RunRequest{
				WorkspaceDir: wsDir,
				Argv:         []string{"go", "version"},
				RunClass:     buildbroker.RunClassPurePinned,
				Scope:        swSnap.SwarmID,
				Principal:    "local-operator",
				CallerMeta:   validMeta,
			})
			if err != nil || !res2.CacheHit {
				t.Fatalf("cached broker.Run: cacheHit=%v err=%v", res2.CacheHit, err)
			}
			if got := stack.BrokerAdapter().Stats().GrantsIssued; got != 1 {
				t.Fatalf("expected exactly 1 grant (no duplicate grants), got %d", got)
			}
		})
	}
}

func TestDagRunnerDriverWire_AgentPluginsOfflineAndUnconfiguredTruthfulCoverage(t *testing.T) {
	ctx := context.Background()

	// 1. agent-plugins delegating to connected Claude driver resolves RuntimeClaude + DriverHooksWired=true
	//    (must NOT fall back to RuntimeAntigravity).
	var smRef atomic.Pointer[swarm.Manager]
	claudeCfg := buildDriverConfig(harness.HostClaude, t.TempDir(), t.TempDir(), t.TempDir(), "", "http://127.0.0.1:0/mcp", "tok", "hmac", &smRef)
	claudeCfg.Options["transport"] = &wireFakeClaudeTransport{}
	liveClaude := openRuntimeDriver(ctx, claudeCfg)
	defer func() { _ = liveClaude.Close() }()

	wAgentPlugins := inspectDagRunnerDriverWiring("agent-plugins", harness.HostClaude, liveClaude, true)
	if wAgentPlugins.HostKind != harness.HostClaude || wAgentPlugins.Runtime != contract.RuntimeClaude || !wAgentPlugins.DriverHooksWired {
		t.Fatalf("agent-plugins -> live claude wiring mismatch: %+v", wAgentPlugins)
	}

	// 2. Observer unwired -> MUST report DriverHooksWired=false.
	wNoObs := inspectDagRunnerDriverWiring(harness.HostClaude, harness.HostClaude, liveClaude, false)
	if wNoObs.DriverHooksWired || len(wNoObs.WiredRuntimes) != 0 {
		t.Fatalf("unwired observer must report DriverHooksWired=false, got %+v", wNoObs)
	}

	// 3. Offline fallback driver -> MUST report DriverHooksWired=false.
	offDrv := newOfflineDriver(harness.HostClaude)
	wOffline := inspectDagRunnerDriverWiring(harness.HostClaude, harness.HostClaude, offDrv, true)
	if wOffline.Runtime != contract.RuntimeClaude || wOffline.DriverHooksWired || len(wOffline.WiredRuntimes) != 0 {
		t.Fatalf("offline driver must report DriverHooksWired=false, got %+v", wOffline)
	}

	// 4. Unconfigured Antigravity (nil *lsclient.Client) -> MUST report DriverHooksWired=false.
	nilAG := antigravity.New(nil, antigravity.WithTurnObserver(newDagRunnerTurnObserver(&smRef)))
	wNilAG := inspectDagRunnerDriverWiring(harness.HostAntigravity, harness.HostAntigravity, nilAG, true)
	if wNilAG.Runtime != contract.RuntimeAntigravity || wNilAG.DriverHooksWired || len(wNilAG.WiredRuntimes) != 0 {
		t.Fatalf("unconfigured nil-client Antigravity must report DriverHooksWired=false, got %+v", wNilAG)
	}

	// 5. Closed driver -> MUST report DriverHooksWired=false.
	_ = liveClaude.Close()
	wClosed := inspectDagRunnerDriverWiring(harness.HostClaude, harness.HostClaude, liveClaude, true)
	if wClosed.DriverHooksWired || len(wClosed.WiredRuntimes) != 0 {
		t.Fatalf("closed driver must report DriverHooksWired=false, got %+v", wClosed)
	}

	// 6. Booting TurnLoop with offline driver keeps every model runtime in CoverageGap=true.
	dataDir := t.TempDir()
	sm, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	defer sm.Close()

	cfg, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, wOffline.HostKind, "runner-offline-cov", func(k string) string {
		if k == turnloopbootstrap.EnvReasoningEnable {
			return "1"
		}
		return ""
	})
	if err != nil {
		t.Fatalf("loadDagRunnerTurnLoopConfig: %v", err)
	}
	applyDagRunnerDriverWiring(&cfg, wOffline)
	stack, rep, err := startDagRunnerTurnLoop(ctx, sm, dataDir, cfg, nil)
	if err != nil {
		t.Fatalf("startDagRunnerTurnLoop offline: %v", err)
	}
	defer closeDagRunnerTurnLoop(stack, 5*time.Second)

	if rep.DriverHooksWired {
		t.Fatalf("offline driver must not claim DriverHooksWired=true")
	}
	for _, e := range stack.RoleCoverageMatrix() {
		if e.Runtime == contract.RuntimeExec {
			if e.Status.CoverageGap {
				t.Fatalf("(exec, exec) should remain covered")
			}
			continue
		}
		if e.Runtime == contract.RuntimeOpenCode && e.Role == contract.RoleCoordinator {
			if e.AdapterMode != cogito.ModeHookInteractive || e.Status.CoverageGap {
				t.Fatalf("(opencode, coordinator) uses interactive plugin hooks and should remain covered, got %+v", e)
			}
			continue
		}
		if !e.Status.CoverageGap {
			t.Fatalf("offline host must keep (%s, %s) in CoverageGap=true, got %+v", e.Runtime, e.Role, e)
		}
	}
}

func TestDagRunnerDriverWire_ReasoningOnlyVsManagedComputeAndExchangeSafeguards(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix PGID backend integration test")
	}
	ctx := context.Background()
	writeExCfg := makeDagRunnerExchangeConfigs(t)

	t.Run("reasoning_only_via_env_has_zero_compute_enrollment_and_ingests_driver_and_hooks", func(t *testing.T) {
		dataDir := t.TempDir()
		token := "reason-only-token"
		hmacKey := "reason-only-hmac"
		var smRef atomic.Pointer[swarm.Manager]

		drvCfg := buildDriverConfig(harness.HostOpenCode, dataDir, dataDir, dataDir, "", "http://127.0.0.1:0/mcp", token, hmacKey, &smRef)
		drvCfg.Options["transport"] = &wireFakeOpenCodeTransport{}
		drv := openRuntimeDriver(ctx, drvCfg)
		defer func() { _ = drv.Close() }()
		wiring := inspectDagRunnerDriverWiring(harness.HostOpenCode, harness.HostOpenCode, drv, drvCfg.TurnObserver != nil)

		wakeHub, wrappedLS, executionLS := prepareInteractiveWakeClients(drv)
		defer wakeHub.Close()

		sm, err := swarm.NewManager(executionLS, dataDir, dataDir, nil)
		if err != nil {
			t.Fatalf("swarm.NewManager: %v", err)
		}
		defer sm.Close()
		smRef.Store(sm)

		envMap := map[string]string{
			turnloopbootstrap.EnvReasoningEnable: "1",
		}
		tlCfg, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, wiring.HostKind, "runner-reason-only", func(k string) string { return envMap[k] })
		if err != nil {
			t.Fatalf("loadDagRunnerTurnLoopConfig reasoning-only: %v", err)
		}
		applyDagRunnerDriverWiring(&tlCfg, wiring)

		stack, rep, err := startDagRunnerTurnLoop(ctx, sm, dataDir, tlCfg, nil)
		if err != nil {
			t.Fatalf("startDagRunnerTurnLoop reasoning-only: %v", err)
		}
		defer closeDagRunnerTurnLoop(stack, 5*time.Second)

		if !rep.ReasoningActive || rep.ManagedComputeEnrolled || stack.Broker() != nil || stack.Coordinator() != nil {
			t.Fatalf("reasoning-only must not enroll managed compute: rep=%+v", rep)
		}
		if _, err := os.Stat(filepath.Join(dataDir, "turnloop", "commons.sqlite")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("reasoning-only must not create commons.sqlite (err=%v)", err)
		}
		// Unmanaged exchange eligibility is preserved in reasoning-only mode.
		if !canStartDagRunnerExchangeServe(stack) {
			t.Fatalf("reasoning-only must preserve unmanaged exchange serve gate")
		}

		srv := server.New(server.Config{
			DataDir:          dataDir,
			Token:            token,
			HMACKey:          hmacKey,
			LS:               wrappedLS,
			InteractiveWakes: wakeHub,
			Swarms:           sm,
			HostLabel:        "runner-reason-only",
			HostKind:         harness.HostOpenCode,
		})
		defer srv.Close()
		wireDagRunnerTurnLoopServer(stack, srv)

		swSnap, err := sm.InitSwarm(ctx, swarm.InitSwarmRequest{
			Title:             "Reasoning Only Live Hook",
			GoalPurpose:       "Verify driver and interactive hook ingestion without compute enrollment",
			CoordinatorConvID: "conv-ro-coord",
		})
		if err != nil {
			t.Fatalf("InitSwarm: %v", err)
		}

		// Spawn worker via real OpenCode driver + fake transport.
		spawned, err := sm.SpawnMemberBatch(ctx, swarm.SpawnMemberBatchRequest{
			SwarmID:      swSnap.SwarmID,
			CallerConvID: "conv-ro-coord",
			Name:         "oc-worker",
			N:            1,
			Role:         swarm.RoleWorker,
			Brief:        "Execute reasoning-only turn",
		})
		if err != nil || len(spawned) != 1 {
			t.Fatalf("SpawnMemberBatch: %+v err=%v", spawned, err)
		}
		if _, err := drv.WaitForConversationFullyIdle(ctx, spawned[0].ConversationID, false); err != nil {
			t.Fatalf("WaitForConversationFullyIdle: %v", err)
		}
		if err := stack.TurnLoop().FlushDriverEvents(ctx); err != nil {
			t.Fatalf("FlushDriverEvents: %v", err)
		}

		// Interactive hook endpoint (POST /api/hooks/turn-event) MUST reject raw PII/paths in error_class (HTTP 400),
		// and accept an opaque classification token with bearer-bypass flags (HTTP 200).
		badHookBody := `{"host":"opencode","conversation_id":"conv-ro-coord","event":"session.error","event_seq":"hook-err-bad","error_class":"secret eve@example.com /home/user/private.pem"}`
		badReq := httptest.NewRequest(http.MethodPost, "/api/hooks/turn-event", bytes.NewBufferString(badHookBody))
		badReq.Header.Set("X-Sidecar-Token", token)
		badReq.Header.Set("Content-Type", "application/json")
		badRec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(badRec, badReq)
		if badRec.Code != http.StatusBadRequest {
			t.Fatalf("expected HTTP 400 for non-opaque error_class PII, got status=%d body=%s", badRec.Code, badRec.Body.String())
		}

		hookBody := `{"host":"opencode","conversation_id":"conv-ro-coord","event":"session.error","event_seq":"hook-err-1","disable_all_hooks":true,"worker_bearer":true,"pre_invocation_skipped":true,"error_class":"session_error"}`
		hookReq := httptest.NewRequest(http.MethodPost, "/api/hooks/turn-event", bytes.NewBufferString(hookBody))
		hookReq.Header.Set("X-Sidecar-Token", token)
		hookReq.Header.Set("Content-Type", "application/json")
		hookRec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(hookRec, hookReq)
		if hookRec.Code != http.StatusOK {
			t.Fatalf("POST /api/hooks/turn-event status=%d body=%s", hookRec.Code, hookRec.Body.String())
		}

		cardsResp := fetchDecisionCardsHTTP(t, srv.Handler(), token, swSnap.SwarmID)
		if !cardsResp.Available || len(cardsResp.Cards) < 2 {
			t.Fatalf("expected committed cards in reasoning-only mode, got %+v", cardsResp)
		}
		assertNoCanaryInCards(t, cardsResp, "eve@example.com", "private.pem", "dave@example.com")
		if err := stack.Evidence().AuditAllPublicViews(); err != nil {
			t.Fatalf("AuditAllPublicViews: %v", err)
		}
	})

	t.Run("managed_compute_preserves_disabled_exchange_guard_and_zero_duplicate_grants", func(t *testing.T) {
		dataDir := t.TempDir()
		wsDir := t.TempDir()
		exStateDir := filepath.Join(t.TempDir(), "disabled-ex-state")
		disabledExPath := writeExCfg(false, 2000, 2048, exStateDir)

		var smRef atomic.Pointer[swarm.Manager]
		drvCfg := buildDriverConfig(harness.HostClaude, dataDir, dataDir, dataDir, "", "http://127.0.0.1:0/mcp", "tok", "hmac", &smRef)
		drvCfg.Options["transport"] = &wireFakeClaudeTransport{}
		drv := openRuntimeDriver(ctx, drvCfg)
		defer func() { _ = drv.Close() }()
		wiring := inspectDagRunnerDriverWiring(harness.HostClaude, harness.HostClaude, drv, drvCfg.TurnObserver != nil)

		sm, err := swarm.NewManager(drv, dataDir, dataDir, nil)
		if err != nil {
			t.Fatalf("swarm.NewManager: %v", err)
		}
		defer sm.Close()
		smRef.Store(sm)

		clk, err := supervisor.NewExplicitBootClock("boot-managed-guard", time.Now().UTC().Add(-time.Hour))
		if err != nil {
			t.Fatalf("NewExplicitBootClock: %v", err)
		}
		envMap := map[string]string{
			turnloopbootstrap.EnvEnable:            "1",
			turnloopbootstrap.EnvCPUMilli:          "4000",
			turnloopbootstrap.EnvMemoryMiB:         "4096",
			turnloopbootstrap.EnvParentCPUMilli:    "8000",
			turnloopbootstrap.EnvParentMemoryMiB:   "8192",
			turnloopbootstrap.EnvEnforcementMode:   string(contract.EnforcementProcessGroupBounded),
			turnloopbootstrap.EnvAllowPGIDFallback: "true",
			turnloopbootstrap.EnvWorkspaces:        wsDir,
			turnloopbootstrap.EnvOperatorPrincipal: "local:operator",
			exchange.ConfigEnv:                     disabledExPath,
		}
		tlCfg, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, wiring.HostKind, "runner-managed-guard", func(k string) string { return envMap[k] })
		if err != nil {
			t.Fatalf("loadDagRunnerTurnLoopConfig: %v", err)
		}
		applyDagRunnerDriverWiring(&tlCfg, wiring)
		tlCfg.Clock = clk

		stack, rep, err := startDagRunnerTurnLoop(ctx, sm, dataDir, tlCfg, nil)
		if err != nil {
			t.Fatalf("startDagRunnerTurnLoop: %v", err)
		}
		defer closeDagRunnerTurnLoop(stack, 5*time.Second)

		if rep.AllowsExchange || canStartDagRunnerExchangeServe(stack) {
			t.Fatalf("disabled exchange config MUST block exchange.Serve on managed compute stack")
		}
		lc := newComlinkLifecycle()
		lc.finishBoot()
		var serveCalls atomic.Int32
		started := maybeStartDagRunnerExchangeServe(lc, nil, disabledExPath, stack, func(context.Context, *comlinkbridge.Bridge, string) error {
			serveCalls.Add(1)
			return nil
		})
		lc.closeBridge()
		if started || serveCalls.Load() != 0 {
			t.Fatalf("disabled exchange must never start Serve (started=%v calls=%d)", started, serveCalls.Load())
		}
		assertExchangeStateDirClean(t, exStateDir)

		// Unauthenticated broker call stays rejected fail-closed with 0 grants.
		_, err = stack.Broker().Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir,
			Argv:         []string{"go", "version"},
		})
		if !errors.Is(err, contract.ErrAuthorityDenied) && !errors.Is(err, brokeradapter.ErrAuthFailed) {
			t.Fatalf("unauthenticated broker.Run: got %v, want authority denied", err)
		}
		if got := stack.BrokerAdapter().Stats().GrantsIssued; got != 0 {
			t.Fatalf("expected 0 grants on rejected unauthenticated broker call, got %d", got)
		}
	})
}

func TestDagRunnerDriverWire_PreStoreAndPostShutdownObserverSafety(t *testing.T) {
	ctx := context.Background()
	var smRef atomic.Pointer[swarm.Manager]
	obs := newDagRunnerTurnObserver(&smRef)

	// 1. Before swarmMgrRef is stored (nil Manager) -> must safely no-op.
	obs(harness.DriverTurnEvent{
		Host:           harness.HostClaude,
		ConversationID: "conv-early",
		TurnID:         "turn-early",
		Kind:           harness.TurnEventTurnStart,
	})

	dataDir := t.TempDir()
	sm, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	smRef.Store(sm)

	// 2. While TurnLoop is disabled -> must safely no-op.
	obs(harness.DriverTurnEvent{
		Host:           harness.HostClaude,
		ConversationID: "conv-disabled",
		TurnID:         "turn-disabled",
		Kind:           harness.TurnEventResult,
	})

	// 3. Start reasoning-only stack, hammer observer concurrently with shutdown,
	//    and confirm zero panics or data races.
	cfg, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, harness.HostClaude, "runner-shutdown-race", func(k string) string {
		if k == turnloopbootstrap.EnvReasoningEnable {
			return "1"
		}
		return ""
	})
	if err != nil {
		t.Fatalf("loadDagRunnerTurnLoopConfig: %v", err)
	}
	cfg.DriverHooksWired = true
	stack, _, err := startDagRunnerTurnLoop(ctx, sm, dataDir, cfg, nil)
	if err != nil {
		t.Fatalf("startDagRunnerTurnLoop: %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				obs(harness.DriverTurnEvent{
					Host:           harness.HostClaude,
					ConversationID: fmt.Sprintf("conv-race-%d", worker),
					TurnID:         fmt.Sprintf("turn-%d-%d", worker, j),
					Kind:           harness.TurnEventTurnStart,
				})
			}
		}(i)
	}
	closeDagRunnerTurnLoop(stack, 5*time.Second)
	sm.Close()
	wg.Wait()

	// 4. Post-shutdown emission -> must safely no-op.
	obs(harness.DriverTurnEvent{
		Host:           harness.HostClaude,
		ConversationID: "conv-after-close",
		TurnID:         "turn-after-close",
		Kind:           harness.TurnEventCanceled,
	})
}
