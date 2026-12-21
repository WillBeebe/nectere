package codex

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

// mockAppServer implements an in-memory bidirectional Transport simulating
// `codex app-server` JSON-RPC 2.0 requests, responses, notifications, and
// server-initiated requests.
type mockAppServer struct {
	t *testing.T

	inCh     chan []byte
	outCh    chan []byte
	closedCh chan struct{}
	once     sync.Once

	mu           sync.Mutex
	calls        []string
	sentMsgs     []map[string]any
	serverRespCh chan map[string]any
	handler      func(id json.RawMessage, method string, params map[string]any)
}

func newMockAppServer(t *testing.T) *mockAppServer {
	t.Helper()
	m := &mockAppServer{
		t:            t,
		inCh:         make(chan []byte, 128),
		outCh:        make(chan []byte, 128),
		closedCh:     make(chan struct{}),
		serverRespCh: make(chan map[string]any, 32),
	}
	go m.loop()
	return m
}

func (m *mockAppServer) Send(ctx context.Context, payload []byte) error {
	select {
	case <-m.closedCh:
		return io.EOF
	default:
	}
	cp := slices.Clone(payload)
	select {
	case m.inCh <- cp:
		return nil
	case <-m.closedCh:
		return io.EOF
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *mockAppServer) Receive(ctx context.Context) ([]byte, error) {
	select {
	case msg := <-m.outCh:
		return msg, nil
	case <-m.closedCh:
		return nil, io.EOF
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (m *mockAppServer) Close() error {
	m.once.Do(func() {
		close(m.closedCh)
	})
	return nil
}

func (m *mockAppServer) push(msg any) {
	b, err := json.Marshal(msg)
	if err != nil {
		return
	}
	select {
	case m.outCh <- b:
	case <-m.closedCh:
	}
}

func (m *mockAppServer) respondResult(id json.RawMessage, result any) {
	m.push(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"result":  result,
	})
}

func (m *mockAppServer) respondError(id json.RawMessage, code int, msg string) {
	m.push(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"error": map[string]any{
			"code":    code,
			"message": msg,
		},
	})
}

func (m *mockAppServer) notify(method string, params any) {
	m.push(map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
		"params":  params,
	})
}

func (m *mockAppServer) sendServerRequest(id any, method string, params any) {
	m.push(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	})
}

func (m *mockAppServer) loop() {
	for {
		select {
		case <-m.closedCh:
			return
		case raw := <-m.inCh:
			var msg map[string]any
			if json.Unmarshal(raw, &msg) != nil {
				continue
			}
			m.mu.Lock()
			m.sentMsgs = append(m.sentMsgs, msg)
			method, _ := msg["method"].(string)
			if method != "" {
				m.calls = append(m.calls, method)
			}
			h := m.handler
			m.mu.Unlock()

			// Client response to a server-initiated request.
			if method == "" && msg["id"] != nil {
				select {
				case m.serverRespCh <- msg:
				case <-m.closedCh:
				}
				continue
			}

			var idRaw json.RawMessage
			if msg["id"] != nil {
				idRaw, _ = json.Marshal(msg["id"])
			}
			params, _ := msg["params"].(map[string]any)
			if h != nil {
				h(idRaw, method, params)
				continue
			}
			if len(idRaw) > 0 {
				if method == "initialize" {
					m.respondResult(idRaw, map[string]any{"userAgent": "codex-mock/1.0"})
				} else {
					m.respondError(idRaw, -32601, "method not found: "+method)
				}
			}
		}
	}
}

func (m *mockAppServer) recordedCalls() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.calls)
}

func TestInitRegistersCodexAndOfflineSafety(t *testing.T) {
	if !slices.Contains(harness.Registered(), harness.HostCodex) {
		t.Fatalf("harness.Registered() = %v missing %q", harness.Registered(), harness.HostCodex)
	}

	ctx := context.Background()
	for name, d := range map[string]*Driver{
		"nil_driver":    nil,
		"nil_transport": New(nil),
	} {
		t.Run(name, func(t *testing.T) {
			meta := d.DriverMeta()
			if meta.Name != harness.HostCodex || meta.Connected {
				t.Fatalf("offline meta = %+v", meta)
			}
			if meta.Capabilities.SupportsAuxPane || meta.Capabilities.SupportsProactiveQuota ||
				!meta.Capabilities.SupportsStreamableHTTPMCP || !meta.Capabilities.SupportsThreadFork ||
				!meta.Capabilities.SupportsTranscriptRead || meta.Capabilities.CrossFamilyNative ||
				meta.Capabilities.ModelProfile != harness.HostCodex {
				t.Fatalf("unexpected Codex capabilities: %+v", meta.Capabilities)
			}
			if cnt, conn := d.CachedModelStatus(); cnt != 0 || conn {
				t.Fatalf("CachedModelStatus = (%d, %v), want (0, false)", cnt, conn)
			}
			d.InvalidateModelsCache()
			d.SetOnRateLimit(func(string, int) {})

			if _, err := d.GetModels(ctx); !errors.Is(err, ErrOffline) || !errors.Is(err, harness.ErrOffline) {
				t.Fatalf("GetModels err = %v, want ErrOffline", err)
			}
			if _, err := d.StartCascade(ctx, lsclient.StartCascadeParams{}); !errors.Is(err, ErrOffline) {
				t.Fatalf("StartCascade err = %v, want ErrOffline", err)
			}
			if err := d.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: "t1", Prompt: "hi"}); !errors.Is(err, ErrOffline) {
				t.Fatalf("SendUserCascadeMessage err = %v, want ErrOffline", err)
			}
			if _, err := d.WaitForConversationFullyIdle(ctx, "t1", true); !errors.Is(err, ErrOffline) {
				t.Fatalf("WaitForConversationFullyIdle err = %v, want ErrOffline", err)
			}
			if _, err := d.GetAllCascadeTrajectories(ctx); !errors.Is(err, ErrOffline) {
				t.Fatalf("GetAllCascadeTrajectories err = %v, want ErrOffline", err)
			}
			if _, err := d.GetAllCascadeTrajectoriesFresh(ctx); !errors.Is(err, ErrOffline) {
				t.Fatalf("GetAllCascadeTrajectoriesFresh err = %v, want ErrOffline", err)
			}
			if _, err := d.GetCascadeTrajectory(ctx, "t1"); !errors.Is(err, ErrOffline) {
				t.Fatalf("GetCascadeTrajectory err = %v, want ErrOffline", err)
			}
			if err := d.HandlePermission(ctx, "t1", "", 1, true, "", ""); !errors.Is(err, ErrOffline) {
				t.Fatalf("HandlePermission err = %v, want ErrOffline", err)
			}
			if err := d.HandleAskQuestion(ctx, "t1", "", 1, nil); !errors.Is(err, ErrOffline) {
				t.Fatalf("HandleAskQuestion err = %v, want ErrOffline", err)
			}
			if err := d.CancelCascadeInvocation(ctx, "t1", false); !errors.Is(err, ErrOffline) {
				t.Fatalf("CancelCascadeInvocation err = %v, want ErrOffline", err)
			}
			if err := d.Close(); err != nil {
				t.Fatalf("Close() err = %v", err)
			}
		})
	}

	// Explicit IDs can still be formatted offline.
	off := New(nil)
	rm, err := off.ResolveModel(ctx, "gpt-5.3-codex:xhigh")
	if err != nil || rm.Enum != "gpt-5.3-codex:xhigh" {
		t.Fatalf("offline ResolveModel = %+v err=%v", rm, err)
	}
	if _, err := off.GetCascadeTokenUsage(ctx, "unknown-thr"); !errors.Is(err, ErrOffline) {
		t.Fatalf("offline GetCascadeTokenUsage err = %v, want ErrOffline", err)
	}
}

func TestModelsAndRateLimit429Compatibility(t *testing.T) {
	srv := newMockAppServer(t)
	var listCalls atomic.Int32

	srv.handler = func(id json.RawMessage, method string, _ map[string]any) {
		switch method {
		case "initialize":
			srv.respondResult(id, map[string]any{"userAgent": "codex-test/1.0"})
		case "model/list":
			n := listCalls.Add(1)
			if n == 1 {
				// An older server cannot advertise a live catalog.
				srv.respondError(id, -32601, "method not found")
				return
			}
			srv.respondResult(id, map[string]any{
				"data": []map[string]any{
					{
						"id":                        "gpt-5.3-codex",
						"displayName":               "GPT-5.3 Codex",
						"isDefault":                 true,
						"defaultReasoningEffort":    "medium",
						"supportedReasoningEfforts": []map[string]any{{"reasoningEffort": "low"}, {"reasoningEffort": "high"}, {"reasoningEffort": "xhigh"}},
					},
					{
						"id":                     "gpt-5.1-codex-mini",
						"displayName":            "GPT-5.1 Codex Mini",
						"defaultReasoningEffort": "low",
					},
				},
			})
		case "turn/start":
			srv.respondError(id, -32029, "Too Many Requests: quota bucket exhausted")
		default:
			if len(id) > 0 {
				srv.respondError(id, -32601, "method not found: "+method)
			}
		}
	}

	drvRaw, err := harness.Open(context.Background(), harness.Config{
		Host:    "openai-codex",
		Options: map[string]any{"transport": srv},
	})
	if err != nil {
		t.Fatalf("harness.Open err = %v", err)
	}
	drv := drvRaw.(*Driver)
	defer func() { _ = drv.Close() }()

	// A failed request stays observable and can be retried.
	if models, err := drv.GetModels(context.Background()); err == nil || len(models) != 0 {
		t.Fatalf("GetModels after method-not-found = %+v err=%v", models, err)
	}
	if cnt, ok := drv.CachedModelStatus(); ok || cnt != 0 {
		t.Fatalf("unexpected cached catalog after error: count=%d connected=%v", cnt, ok)
	}
	models2, err := drv.GetModels(context.Background())
	if err != nil || len(models2) != 2 || models2[0].ModelEnum != "gpt-5.3-codex" {
		t.Fatalf("live GetModels = %+v err=%v", models2, err)
	}
	_, _ = drv.GetModels(context.Background())
	if listCalls.Load() != 2 {
		t.Fatalf("expected cached GetModels without extra RPC, got %d calls", listCalls.Load())
	}

	// Effort parsing & cost tiers (live catalog without gpt-5.4 falls back to default model).
	for _, tc := range []struct {
		query string
		want  string
	}{
		{"gpt-5.3-codex:high", "gpt-5.3-codex:high"},
		{"GPT-5.3 Codex (xhigh)", "gpt-5.3-codex:xhigh"},
		{"codex-low", "gpt-5.3-codex:low"},
		{"auto:critical", "gpt-5.3-codex:xhigh"},
		{"auto:trivial", "gpt-5.1-codex-mini:low"},
		{"o4-mini@medium", "o4-mini:medium"},
	} {
		rm, err := drv.ResolveModel(context.Background(), tc.query)
		if err != nil || rm.Enum != tc.want {
			t.Fatalf("ResolveModel(%q) = %+v err=%v, want %q", tc.query, rm, err, tc.want)
		}
	}
	if rm, err := New(nil).ResolveModel(context.Background(), "auto:critical"); !errors.Is(err, ErrOffline) || rm.Enum != "" {
		t.Fatalf("offline ResolveModel(auto:critical) = %+v err=%v, want ErrOffline", rm, err)
	}

	// Rate limit 429 hook + lsclient.IsRateLimitErr compatibility + cache invalidation.
	var hookedMethod string
	var hookedStatus int
	drv.SetOnRateLimit(func(path string, status int) {
		hookedMethod, hookedStatus = path, status
	})
	err429 := drv.SendUserCascadeMessage(context.Background(), lsclient.SendMessageParams{
		CascadeID: "thr-429",
		Prompt:    "hi",
	})
	if err429 == nil || !lsclient.IsRateLimitErr(err429) {
		t.Fatalf("expected lsclient.IsRateLimitErr(err)=true, got err=%v", err429)
	}
	if hookedMethod != "turn/start" || hookedStatus != 429 {
		t.Fatalf("rate limit hook = (%q, %d), want (turn/start, 429)", hookedMethod, hookedStatus)
	}
	// 429 invalidates models cache so next GetModels issues a fresh RPC.
	prevCalls := listCalls.Load()
	if _, err := drv.GetModels(context.Background()); err != nil {
		t.Fatalf("post-429 GetModels err = %v", err)
	}
	if listCalls.Load() != prevCalls+1 {
		t.Fatalf("expected fresh model/list RPC after 429 invalidation, got %d -> %d", prevCalls, listCalls.Load())
	}
}

func TestModelListPaginationRoutesLiveModels(t *testing.T) {
	srv := newMockAppServer(t)
	var pages atomic.Int32
	srv.handler = func(id json.RawMessage, method string, params map[string]any) {
		switch method {
		case "initialize":
			srv.respondResult(id, map[string]any{})
		case "model/list":
			pages.Add(1)
			switch params["cursor"] {
			case nil:
				srv.respondResult(id, map[string]any{
					"data": []map[string]any{
						{"model": "gpt-6.2-astra", "defaultReasoningEffort": "medium", "supportedReasoningEfforts": []string{"high", "max"}},
						{"model": "gpt-6.2-luna", "hidden": true},
					},
					"nextCursor": "next-model-page",
				})
			case "next-model-page":
				srv.respondResult(id, map[string]any{
					"data": []map[string]any{
						{"id": "picker-model-id", "model": "gpt-6.1-luna", "defaultReasoningEffort": "low"},
						{"model": "gpt-6.2-sol", "supportedReasoningEfforts": []string{"high"}},
					},
				})
			default:
				srv.respondError(id, -1, "unexpected cursor")
			}
		}
	}
	drv, err := Open(context.Background(), harness.Config{Options: map[string]any{"transport": srv}})
	if err != nil {
		t.Fatal(err)
	}
	defer drv.Close()
	for _, tc := range []struct{ query, want string }{
		{"auto:trivial", "gpt-6.1-luna:low"},
		{"auto:complex", "gpt-6.2-sol:high"},
		{"auto:critical", "gpt-6.2-astra:high"},
		{"picker-model-id", "gpt-6.1-luna"},
	} {
		got, err := drv.ResolveModel(context.Background(), tc.query)
		if err != nil || got.Enum != tc.want {
			t.Fatalf("ResolveModel(%q) = %q, %v; want %q", tc.query, got.Enum, err, tc.want)
		}
	}
	if pages.Load() != 2 {
		t.Fatalf("expected two model/list pages, got %d", pages.Load())
	}
}

func TestTurnModelSwitchDiscardsPreviousEffort(t *testing.T) {
	srv := newMockAppServer(t)
	srv.handler = func(id json.RawMessage, method string, params map[string]any) {
		switch method {
		case "thread/start":
			srv.respondResult(id, map[string]any{"thread": map[string]any{"id": "worker"}})
		case "turn/start":
			if params["model"] != "gpt-6.1-terra" || params["effort"] != nil {
				t.Errorf("turn/start model = %v, effort = %v", params["model"], params["effort"])
			}
			srv.respondResult(id, map[string]any{})
		}
	}
	drv := New(srv)
	defer drv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{RequestedModel: "gpt-6.2-astra:xhigh"})
	if err != nil {
		t.Fatal(err)
	}
	for _, model := range []string{"gpt-6.1-terra", ""} {
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, PlanModel: model, Prompt: "continue"}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestThreadLifecycleApprovalsUsageAndTranscript(t *testing.T) {
	agentsDir := t.TempDir()
	agentToml := `# Generated
name = "nexum-worker"
developer_instructions = """
Follow Nexum worker contract strictly.
"""
`
	if err := os.WriteFile(filepath.Join(agentsDir, "nexum-worker.toml"), []byte(agentToml), 0o600); err != nil {
		t.Fatal(err)
	}

	srv := newMockAppServer(t)
	var startParamsMu sync.Mutex
	var lastStartParams, lastTurnParams map[string]any
	var forkShouldFail atomic.Bool

	srv.handler = func(id json.RawMessage, method string, params map[string]any) {
		switch method {
		case "initialize":
			srv.respondResult(id, map[string]any{"userAgent": "codex-mock/1.0"})
		case "thread/start":
			startParamsMu.Lock()
			lastStartParams = params
			startParamsMu.Unlock()
			srv.respondResult(id, map[string]any{
				"thread": map[string]any{
					"id":   "thr-1",
					"name": "worker thread",
				},
			})
		case "thread/fork":
			if forkShouldFail.Load() {
				srv.respondError(id, -32601, "thread/fork unsupported")
				return
			}
			srv.respondResult(id, map[string]any{
				"thread": map[string]any{"id": "thr-forked"},
			})
		case "thread/name/set":
			srv.respondResult(id, map[string]any{})
		case "thread/resume":
			srv.respondResult(id, map[string]any{
				"thread": map[string]any{"id": params["threadId"]},
			})
		case "turn/start":
			startParamsMu.Lock()
			lastTurnParams = params
			startParamsMu.Unlock()
			tid, _ := params["threadId"].(string)
			srv.respondResult(id, map[string]any{"turn": map[string]any{"id": "turn-1"}})
			go func() {
				srv.notify("turn/started", map[string]any{"threadId": tid, "turn": map[string]any{"id": "turn-1"}})
				srv.notify("item/started", map[string]any{
					"threadId": tid,
					"item":     map[string]any{"id": "msg-1", "type": "agentMessage", "text": ""},
				})
				srv.notify("item/agentMessage/delta", map[string]any{"threadId": tid, "itemId": "msg-1", "delta": "Hello "})
				srv.notify("item/agentMessage/delta", map[string]any{"threadId": tid, "itemId": "msg-1", "delta": "world!"})

				// Server-initiated command approval + user input requests.
				srv.sendServerRequest("srv-perm-1", "item/commandExecution/requestApproval", map[string]any{
					"threadId": tid,
					"turnId":   "turn-1",
					"itemId":   "cmd-1",
					"command":  "go test ./...",
					"cwd":      "/repo",
					"reason":   "run tests",
				})
				srv.sendServerRequest("srv-ask-1", "item/tool/requestUserInput", map[string]any{
					"threadId": tid,
					"turnId":   "turn-1",
					"itemId":   "ask-1",
					"questions": []map[string]any{
						{
							"id":       "q_scope",
							"question": "Run full suite?",
							"options":  []map[string]any{{"id": "yes", "label": "Yes"}},
						},
					},
				})
			}()
		case "turn/interrupt":
			tid, _ := params["threadId"].(string)
			srv.respondResult(id, map[string]any{})
			srv.notify("turn/completed", map[string]any{
				"threadId": tid,
				"turn":     map[string]any{"id": "turn-1", "status": "interrupted"},
			})
		case "thread/list":
			srv.respondResult(id, map[string]any{
				"data": []map[string]any{{"id": "thr-1", "name": "worker thread", "status": map[string]any{"type": "idle"}}},
			})
		case "thread/read":
			srv.respondResult(id, map[string]any{
				"thread": map[string]any{"id": params["threadId"], "name": "worker thread"},
			})
		}
	}

	drvRaw, err := harness.Open(context.Background(), harness.Config{
		Host:           harness.HostCodex,
		AgentsDir:      agentsDir,
		ApprovalPolicy: "on-request",
		MCPURL:         "http://127.0.0.1:4312/mcp",
		Options:        map[string]any{"transport": srv},
	})
	if err != nil {
		t.Fatalf("Open err = %v", err)
	}
	drv := drvRaw.(*Driver)
	defer func() { _ = drv.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// StartCascade loads agent TOML instructions + model + MCPURL.
	tid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		AgentName:      "nexum-worker",
		RequestedModel: "gpt-5.3-codex:high",
		WorkspaceURIs:  []string{"file:///tmp/ws"},
		Title:          "Test Swarm Task",
	})
	if err != nil || tid != "thr-1" {
		t.Fatalf("StartCascade = %q err=%v", tid, err)
	}
	startParamsMu.Lock()
	if lastStartParams["model"] != "gpt-5.3-codex" || lastStartParams["cwd"] != "/tmp/ws" || lastStartParams["approvalPolicy"] != "on-request" {
		t.Fatalf("unexpected thread/start params: %+v", lastStartParams)
	}
	if !strings.Contains(strVal(lastStartParams["developerInstructions"]), "Follow Nexum worker contract strictly.") {
		t.Fatalf("missing developerInstructions in thread/start: %+v", lastStartParams)
	}
	startParamsMu.Unlock()

	// Fork success and fork fallback to thread/start.
	forkID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{ForkFromID: "thr-1"})
	if err != nil || forkID != "thr-forked" {
		t.Fatalf("StartCascade(fork) = %q err=%v", forkID, err)
	}
	forkShouldFail.Store(true)
	fallbackID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{ForkFromID: "thr-1"})
	if err != nil || fallbackID != "thr-1" {
		t.Fatalf("StartCascade(fork fallback) = %q err=%v", fallbackID, err)
	}

	// SendUserCascadeMessage starts turn with model & effort.
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: tid,
		Prompt:    "run suite",
		PlanModel: "gpt-5.3-codex:xhigh",
		Swarm:     true,
	}); err != nil {
		t.Fatalf("SendUserCascadeMessage err = %v", err)
	}
	startParamsMu.Lock()
	if lastTurnParams["model"] != "gpt-5.3-codex" || lastTurnParams["effort"] != "xhigh" {
		t.Fatalf("unexpected turn/start params: %+v", lastTurnParams)
	}
	startParamsMu.Unlock()

	// Poll briefly until both server-initiated requests arrive in WaitingSteps.
	var permStep, askStep lsclient.WaitingStep
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		snap, err := drv.GetCascadeTrajectory(ctx, tid)
		if err == nil && len(snap.WaitingSteps) == 2 {
			permStep, askStep = snap.WaitingSteps[0], snap.WaitingSteps[1]
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if permStep.Kind != "permission" || askStep.Kind != "ask_question" {
		t.Fatalf("missing waiting steps: perm=%+v ask=%+v", permStep, askStep)
	}

	// Answer approval and question; verify server receives exact JSON-RPC responses.
	if err := drv.HandlePermission(ctx, tid, permStep.TrajectoryID, permStep.StepIndex, true, "SESSION", ""); err != nil {
		t.Fatalf("HandlePermission err = %v", err)
	}
	if err := drv.HandleAskQuestion(ctx, tid, askStep.TrajectoryID, askStep.StepIndex, []lsclient.AskQuestionEntry{
		{SelectedOptionIDs: []string{"yes"}},
	}); err != nil {
		t.Fatalf("HandleAskQuestion err = %v", err)
	}

	gotPermResp := <-srv.serverRespCh
	gotAskResp := <-srv.serverRespCh
	if res, _ := gotPermResp["result"].(map[string]any); res["decision"] != "acceptForSession" {
		t.Fatalf("unexpected permission response: %+v", gotPermResp)
	}
	if res, _ := gotAskResp["result"].(map[string]any); res["answers"] == nil {
		t.Fatalf("unexpected ask_question response: %+v", gotAskResp)
	}

	// Emit token usage and turn/completed; WaitForConversationFullyIdle wakes immediately.
	srv.notify("thread/tokenUsage/updated", map[string]any{
		"threadId": tid,
		"turnId":   "turn-1",
		"tokenUsage": map[string]any{
			"total": map[string]any{
				"inputTokens":           100,
				"cachedInputTokens":     40,
				"outputTokens":          25,
				"reasoningOutputTokens": 10,
			},
		},
	})
	srv.notify("item/completed", map[string]any{
		"threadId": tid,
		"item":     map[string]any{"id": "msg-1", "type": "agentMessage", "text": "Hello world!", "status": "completed"},
	})
	srv.notify("turn/completed", map[string]any{
		"threadId": tid,
		"turn":     map[string]any{"id": "turn-1", "status": "completed"},
	})

	timedOut, err := drv.WaitForConversationFullyIdle(ctx, tid, true)
	if err != nil || timedOut {
		t.Fatalf("WaitForConversationFullyIdle = (%v, %v)", timedOut, err)
	}

	usage, err := drv.GetCascadeTokenUsage(ctx, tid)
	if err != nil || usage.InputTokens != 100 || usage.CacheReadTokens != 40 || usage.OutputTokens != 25 || usage.ThinkingTokens != 10 || usage.ModelCalls != 1 {
		t.Fatalf("GetCascadeTokenUsage = %+v err=%v", usage, err)
	}

	tr, err := drv.GetTranscript(ctx, tid)
	if err != nil || tr.Driver != harness.HostCodex || len(tr.Items) != 2 || tr.Items[1].Text != "Hello world!" {
		t.Fatalf("GetTranscript = %+v err=%v", tr, err)
	}

	fresh, err := drv.GetAllCascadeTrajectoriesFresh(ctx)
	if err != nil || fresh[tid].CascadeID != tid {
		t.Fatalf("GetAllCascadeTrajectoriesFresh = %+v err=%v", fresh, err)
	}

	// Test thread/resume on an external thread ID + CancelCascadeInvocation.
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: "thr-external",
		Prompt:    "interrupt me",
	}); err != nil {
		t.Fatalf("SendUserCascadeMessage(external) err = %v", err)
	}
	if !slices.Contains(srv.recordedCalls(), "thread/resume") {
		t.Fatalf("expected thread/resume call for unknown thread, saw %v", srv.recordedCalls())
	}
	if err := drv.CancelCascadeInvocation(ctx, "thr-external", true); err != nil {
		t.Fatalf("CancelCascadeInvocation err = %v", err)
	}
}

func TestConcurrencyMultiplexingAndRolloutTranscript(t *testing.T) {
	srv := newMockAppServer(t)
	srv.handler = func(id json.RawMessage, method string, params map[string]any) {
		switch method {
		case "initialize":
			srv.respondResult(id, map[string]any{})
		case "thread/read":
			// Echo threadId asynchronously to test out-of-order multiplexed RPC matching.
			go func(reqID json.RawMessage, tid any) {
				srv.respondResult(reqID, map[string]any{
					"thread": map[string]any{"id": tid, "name": fmt.Sprintf("name-%v", tid)},
				})
			}(id, params["threadId"])
		default:
			srv.respondResult(id, map[string]any{})
		}
	}

	codexHome := t.TempDir()
	sessDir := filepath.Join(codexHome, "sessions", "2026", "12", "12")
	if err := os.MkdirAll(sessDir, 0o700); err != nil {
		t.Fatal(err)
	}
	rolloutPath := filepath.Join(sessDir, "rollout-20261212-thr-disk.jsonl")
	rolloutData := `{"type":"response_item","timestamp":"2026-12-12T02:00:00Z","payload":{"id":"p1","type":"message","role":"user","content":[{"type":"input_text","text":"from rollout"}]}}` + "\n" +
		`{"type":"event_msg","payload":{"type":"agent_message","message":"reply from rollout"}}` + "\n"
	if err := os.WriteFile(rolloutPath, []byte(rolloutData), 0o600); err != nil {
		t.Fatal(err)
	}

	drvRaw, err := harness.Open(context.Background(), harness.Config{
		Host:     harness.HostCodex,
		ExtraEnv: map[string]string{"CODEX_HOME": codexHome},
		Options:  map[string]any{"transport": srv},
	})
	if err != nil {
		t.Fatalf("Open err = %v", err)
	}
	drv := drvRaw.(*Driver)
	defer func() { _ = drv.Close() }()

	// Concurrent multiplexed GetCascadeTrajectory calls under -race.
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			cid := fmt.Sprintf("conc-%d", idx)
			snap, err := drv.GetCascadeTrajectory(context.Background(), cid)
			if err != nil || snap.CascadeID != cid {
				t.Errorf("GetCascadeTrajectory(%q) = %+v err=%v", cid, snap, err)
			}
		}(i)
	}
	wg.Wait()

	// Rollout disk transcript fallback + path-traversal/symlink guards.
	diskDrv := New(nil, WithConfig(harness.Config{
		ExtraEnv: map[string]string{"CODEX_HOME": codexHome},
	}))
	tr, err := diskDrv.GetTranscript(context.Background(), "thr-disk")
	if err != nil || len(tr.Items) != 2 || tr.Items[0].Text != "from rollout" || tr.Items[1].Text != "reply from rollout" {
		t.Fatalf("disk rollout GetTranscript = %+v err=%v", tr, err)
	}
	for _, bad := range []string{"", " ", ".", "..", "../etc", "a/b"} {
		if _, err := diskDrv.GetTranscript(context.Background(), bad); err == nil {
			t.Fatalf("expected error for invalid conversation ID %q", bad)
		}
	}
	symRollout := filepath.Join(sessDir, "rollout-sym-thr-sym.jsonl")
	if err := os.Symlink(rolloutPath, symRollout); err == nil {
		if _, err := diskDrv.GetTranscript(context.Background(), "thr-sym"); err == nil {
			t.Fatal("expected symlink rollout rejection")
		}
	}
}

// TestSubprocessTransport_HandshakeAndEnvSanitization spawns the test binary as
// a helper subprocess via StartSubprocessTransport to verify real stdin/stdout
// JSON-RPC 2.0 handshake, activeconv.SanitizedSubprocessEnv, and Close teardown.
func TestSubprocessTransport_HandshakeAndEnvSanitization(t *testing.T) {
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "must-strip-csrf")
	t.Setenv("ANTIGRAVITY_SIDECAR_UI_TOKEN", "must-strip-ui")
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "127.0.0.1:9999")
	t.Setenv("NECTERE_RUNTIME_FILE", "/tmp/rt.json")
	t.Setenv("ANTIGRAVITY_DAG_RUNTIME_FILE", "/tmp/dag.json")
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:3128")

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	// Each app-server sees the catalog that existed at process startup.
	dir := t.TempDir()
	catalog := filepath.Join(dir, "catalog.json")
	if err := os.WriteFile(catalog, []byte(`{"data":[{"model":"gpt-6.2-astra","isDefault":true}]}`), 0600); err != nil {
		t.Fatal(err)
	}
	drvRaw, err := harness.Open(context.Background(), harness.Config{
		Host:         harness.HostCodex,
		CodexBin:     exe,
		WorkspaceDir: dir,
		ExtraEnv: map[string]string{
			"GO_WANT_CODEX_HELPER_PROCESS": "1",
			"CUSTOM_CODEX_TAG":             "subproc-ok",
		},
	})
	if err != nil {
		t.Fatalf("Open(SubprocessTransport) err = %v", err)
	}
	defer func() { _ = drvRaw.Close() }()

	models, err := drvRaw.GetModels(context.Background())
	if err != nil || len(models) != 1 || models[0].ModelEnum != "gpt-6.2-astra" {
		t.Fatalf("Subprocess GetModels = %+v err=%v", models, err)
	}
	updated := `{"data":[
		{"model":"gpt-6.2-astra","isDefault":true},
		{"model":"gpt-6.3-astra","supportedReasoningEfforts":["high","xhigh","persistent"]},
		{"model":"gpt-6.4-astra","hidden":true}
	]}`
	if err := os.WriteFile(catalog, []byte(updated), 0600); err != nil {
		t.Fatal(err)
	}
	drv := drvRaw.(*Driver)
	worker := drv.rpc
	drv.modelsMu.Lock()
	drv.modelsFetched = time.Now().Add(-2 * defaultModelsCacheTTL)
	drv.modelsMu.Unlock()
	for _, tc := range []struct{ query, want string }{
		{"auto:critical", "gpt-6.3-astra:xhigh"},
		{"astra@persistent", "gpt-6.3-astra:persistent"},
		{"gpt-6.2-astra", "gpt-6.2-astra"},
	} {
		model, err := drv.ResolveModel(context.Background(), tc.query)
		if err != nil || model.Enum != tc.want {
			t.Fatalf("after catalog refresh %q = %q, %v, want %q", tc.query, model.Enum, err, tc.want)
		}
	}
	if drv.rpc != worker || worker.closed.Load() {
		t.Fatal("catalog refresh disrupted the worker connection")
	}
	if _, err := drv.ResolveModel(context.Background(), "gpt-6.3-astra:unsupported"); err == nil {
		t.Fatal("accepted an unadvertised effort")
	}
	if err := drvRaw.Close(); err != nil {
		t.Fatalf("Close err = %v", err)
	}
}

func TestBuildSubprocessConfig_APIModeForwardingAndSanitization(t *testing.T) {
	t.Run("ambient_env_forwarding", func(t *testing.T) {
		t.Setenv("OPENAI_BASE_URL", " https://zdr.openai.example/v1 ")
		t.Setenv("OPENAI_API_KEY", "sk-ambient-123")
		t.Setenv("NECTERE_OPENAI_ZDR_ATTESTED", "1")
		t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "strip-csrf")

		sub := buildSubprocessConfig(harness.Config{
			CodexBin:     "/usr/local/bin/codex",
			CodexArgs:    []string{"--sandbox", "workspace-write"},
			WorkspaceDir: "/tmp/ws",
			MCPURL:       "http://127.0.0.1:4555/mcp",
		})
		if sub.Binary != "/usr/local/bin/codex" || sub.WorkDir != "/tmp/ws" {
			t.Fatalf("unexpected SubprocessConfig metadata: %+v", sub)
		}
		if sub.ExtraEnv["OPENAI_BASE_URL"] != "https://zdr.openai.example/v1" {
			t.Fatalf("OPENAI_BASE_URL = %q", sub.ExtraEnv["OPENAI_BASE_URL"])
		}
		if sub.ExtraEnv["OPENAI_API_KEY"] != "sk-ambient-123" {
			t.Fatalf("OPENAI_API_KEY = %q", sub.ExtraEnv["OPENAI_API_KEY"])
		}
		if sub.ExtraEnv["NECTERE_OPENAI_ZDR_ATTESTED"] != "1" {
			t.Fatalf("NECTERE_OPENAI_ZDR_ATTESTED = %q", sub.ExtraEnv["NECTERE_OPENAI_ZDR_ATTESTED"])
		}
		if sub.ExtraEnv["NECTERE_MCP_URL"] != "http://127.0.0.1:4555/mcp" {
			t.Fatalf("NECTERE_MCP_URL = %q", sub.ExtraEnv["NECTERE_MCP_URL"])
		}
		if _, leaked := sub.ExtraEnv["ANTIGRAVITY_CSRF_TOKEN"]; leaked {
			t.Fatalf("host secret leaked into ExtraEnv: %+v", sub.ExtraEnv)
		}
	})

	t.Run("extra_env_precedence_and_sanitization", func(t *testing.T) {
		t.Setenv("OPENAI_BASE_URL", "https://ambient.example/v1")
		t.Setenv("OPENAI_API_KEY", "sk-ambient")
		t.Setenv("NECTERE_OPENAI_ZDR_ATTESTED", "0")

		sub := buildSubprocessConfig(harness.Config{
			ExtraEnv: map[string]string{
				"OPENAI_BASE_URL":              "https://override.example/v1",
				"openai_api_key":               "sk-override-lower",
				"NECTERE_OPENAI_ZDR_ATTESTED":  "true",
				"ANTIGRAVITY_CSRF_TOKEN":       "must-strip",
				"antigravity_sidecar_ui_token": "must-strip-lower",
				"ANTIGRAVITY_LS_ADDRESS":       "127.0.0.1:9999",
				"NECTERE_RUNTIME_FILE":         "/tmp/rt.json",
				"ANTIGRAVITY_DAG_RUNTIME_FILE": "/tmp/dag.json",
				"CUSTOM_TAG":                   "keep-me",
			},
		})
		if sub.ExtraEnv["OPENAI_BASE_URL"] != "https://override.example/v1" {
			t.Fatalf("OPENAI_BASE_URL = %q", sub.ExtraEnv["OPENAI_BASE_URL"])
		}
		if sub.ExtraEnv["OPENAI_API_KEY"] != "sk-override-lower" {
			t.Fatalf("OPENAI_API_KEY = %q", sub.ExtraEnv["OPENAI_API_KEY"])
		}
		if _, hasLower := sub.ExtraEnv["openai_api_key"]; hasLower {
			t.Fatalf("expected lowercase openai_api_key to normalize to uppercase: %+v", sub.ExtraEnv)
		}
		if sub.ExtraEnv["NECTERE_OPENAI_ZDR_ATTESTED"] != "true" {
			t.Fatalf("NECTERE_OPENAI_ZDR_ATTESTED = %q", sub.ExtraEnv["NECTERE_OPENAI_ZDR_ATTESTED"])
		}
		if sub.ExtraEnv["CUSTOM_TAG"] != "keep-me" {
			t.Fatalf("CUSTOM_TAG = %q", sub.ExtraEnv["CUSTOM_TAG"])
		}
		for _, blocked := range []string{
			"ANTIGRAVITY_CSRF_TOKEN",
			"antigravity_sidecar_ui_token",
			"ANTIGRAVITY_LS_ADDRESS",
			"NECTERE_RUNTIME_FILE",
			"ANTIGRAVITY_DAG_RUNTIME_FILE",
		} {
			if _, leaked := sub.ExtraEnv[blocked]; leaked {
				t.Fatalf("blocked key %q leaked into ExtraEnv", blocked)
			}
		}
	})

	t.Run("extra_env_explicit_empty_shadow", func(t *testing.T) {
		t.Setenv("OPENAI_BASE_URL", "https://ambient.example/v1")
		t.Setenv("OPENAI_API_KEY", "sk-ambient")
		t.Setenv("NECTERE_OPENAI_ZDR_ATTESTED", "1")

		sub := buildSubprocessConfig(harness.Config{
			ExtraEnv: map[string]string{"OPENAI_API_KEY": ""},
			Options:  map[string]any{"openai_api_key": "must-not-override"},
		})
		val, exists := sub.ExtraEnv["OPENAI_API_KEY"]
		if !exists || val != "" {
			t.Fatalf("OPENAI_API_KEY = (%q, %v), want (\"\", true)", val, exists)
		}
		if sub.ExtraEnv["OPENAI_BASE_URL"] != "https://ambient.example/v1" {
			t.Fatalf("OPENAI_BASE_URL = %q", sub.ExtraEnv["OPENAI_BASE_URL"])
		}
	})

	t.Run("options_fallback_and_bool_zdr", func(t *testing.T) {
		t.Setenv("OPENAI_BASE_URL", "")
		t.Setenv("OPENAI_API_KEY", "")
		t.Setenv("NECTERE_OPENAI_ZDR_ATTESTED", "")

		sub := buildSubprocessConfig(harness.Config{
			Options: map[string]any{
				"openai_base_url":     "https://opts.example/v1",
				"openai_api_key":      "sk-opts",
				"openai_zdr_attested": true,
			},
		})
		if sub.ExtraEnv["OPENAI_BASE_URL"] != "https://opts.example/v1" ||
			sub.ExtraEnv["OPENAI_API_KEY"] != "sk-opts" ||
			sub.ExtraEnv["NECTERE_OPENAI_ZDR_ATTESTED"] != "1" {
			t.Fatalf("unexpected options ExtraEnv: %+v", sub.ExtraEnv)
		}

		t.Setenv("NECTERE_OPENAI_ZDR_ATTESTED", "1")
		subFalse := buildSubprocessConfig(harness.Config{
			Options: map[string]any{"nectere_openai_zdr_attested": false},
		})
		if subFalse.ExtraEnv["NECTERE_OPENAI_ZDR_ATTESTED"] != "0" {
			t.Fatalf("bool false override = %q, want 0", subFalse.ExtraEnv["NECTERE_OPENAI_ZDR_ATTESTED"])
		}
	})
}

func TestSubprocessOpen_APIModeEnvForwardingAndSanitization(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	readDump := func(t *testing.T, path string) map[string]string {
		t.Helper()
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read env dump %s: %v", path, err)
		}
		var env map[string]string
		if err := json.Unmarshal(raw, &env); err != nil {
			t.Fatalf("unmarshal env dump: %v", err)
		}
		return env
	}

	assertSecretsStripped := func(t *testing.T, env map[string]string) {
		t.Helper()
		for _, secretKey := range []string{
			"ANTIGRAVITY_CSRF_TOKEN",
			"ANTIGRAVITY_SIDECAR_UI_TOKEN",
			"ANTIGRAVITY_LS_ADDRESS",
			"NECTERE_RUNTIME_FILE",
			"ANTIGRAVITY_DAG_RUNTIME_FILE",
		} {
			if v, ok := env[secretKey]; ok && v != "" {
				t.Fatalf("leaked secret env %s=%q in subprocess", secretKey, v)
			}
		}
	}

	writeCatalog := func(t *testing.T, dir string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, "catalog.json"), []byte(`{"data":[{"model":"gpt-6.2-astra","isDefault":true}]}`), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("ambient_api_mode_and_catalog_refresh", func(t *testing.T) {
		t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "must-strip-csrf")
		t.Setenv("ANTIGRAVITY_SIDECAR_UI_TOKEN", "must-strip-ui")
		t.Setenv("ANTIGRAVITY_LS_ADDRESS", "127.0.0.1:9999")
		t.Setenv("NECTERE_RUNTIME_FILE", "/tmp/rt.json")
		t.Setenv("ANTIGRAVITY_DAG_RUNTIME_FILE", "/tmp/dag.json")
		t.Setenv("HTTP_PROXY", "http://127.0.0.1:3128")
		t.Setenv("OPENAI_BASE_URL", "https://api-zdr.example.com/v1")
		t.Setenv("OPENAI_API_KEY", "sk-codex-apimode-1")
		t.Setenv("NECTERE_OPENAI_ZDR_ATTESTED", "1")

		dir := t.TempDir()
		writeCatalog(t, dir)
		dumpPath := filepath.Join(dir, "env_dump.json")

		drvRaw, err := harness.Open(context.Background(), harness.Config{
			Host:         harness.HostCodex,
			CodexBin:     exe,
			WorkspaceDir: dir,
			MCPURL:       "http://127.0.0.1:4399/mcp",
			ExtraEnv: map[string]string{
				"GO_WANT_CODEX_HELPER_PROCESS": "1",
				"CODEX_TEST_ENV_DUMP":          dumpPath,
			},
		})
		if err != nil {
			t.Fatalf("Open(SubprocessTransport) err = %v", err)
		}
		defer func() { _ = drvRaw.Close() }()

		env := readDump(t, dumpPath)
		assertSecretsStripped(t, env)
		if env["OPENAI_BASE_URL"] != "https://api-zdr.example.com/v1" ||
			env["OPENAI_API_KEY"] != "sk-codex-apimode-1" ||
			env["NECTERE_OPENAI_ZDR_ATTESTED"] != "1" ||
			env["NECTERE_MCP_URL"] != "http://127.0.0.1:4399/mcp" ||
			env["HTTP_PROXY"] != "http://127.0.0.1:3128" {
			t.Fatalf("unexpected subprocess API-mode env: base=%q key=%q zdr=%q mcp=%q proxy=%q",
				env["OPENAI_BASE_URL"], env["OPENAI_API_KEY"], env["NECTERE_OPENAI_ZDR_ATTESTED"], env["NECTERE_MCP_URL"], env["HTTP_PROXY"])
		}

		// Verify catalog refresh subprocess preserves forwarded API-mode env vars.
		drv := drvRaw.(*Driver)
		if drv.catalogProcess == nil || drv.catalogProcess.ExtraEnv["OPENAI_API_KEY"] != "sk-codex-apimode-1" {
			t.Fatalf("catalogProcess missing API-mode ExtraEnv: %+v", drv.catalogProcess)
		}
		if _, err := drv.GetModels(context.Background()); err != nil {
			t.Fatalf("initial GetModels err = %v", err)
		}
		_ = os.Remove(dumpPath)
		t.Setenv("OPENAI_API_KEY", "")
		t.Setenv("OPENAI_BASE_URL", "")
		t.Setenv("NECTERE_OPENAI_ZDR_ATTESTED", "")
		drv.modelsMu.Lock()
		drv.modelsFetched = time.Now().Add(-2 * defaultModelsCacheTTL)
		drv.modelsMu.Unlock()
		if _, err := drv.GetModels(context.Background()); err != nil {
			t.Fatalf("refresh GetModels err = %v", err)
		}
		refreshEnv := readDump(t, dumpPath)
		assertSecretsStripped(t, refreshEnv)
		if refreshEnv["OPENAI_BASE_URL"] != "https://api-zdr.example.com/v1" ||
			refreshEnv["OPENAI_API_KEY"] != "sk-codex-apimode-1" ||
			refreshEnv["NECTERE_OPENAI_ZDR_ATTESTED"] != "1" {
			t.Fatalf("catalog refresh subprocess dropped API-mode env: base=%q key=%q zdr=%q",
				refreshEnv["OPENAI_BASE_URL"], refreshEnv["OPENAI_API_KEY"], refreshEnv["NECTERE_OPENAI_ZDR_ATTESTED"])
		}
	})

	t.Run("extra_env_override_and_dirty_secret_stripping", func(t *testing.T) {
		t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "ambient-secret")
		t.Setenv("OPENAI_BASE_URL", "https://ambient.example.com/v1")
		t.Setenv("OPENAI_API_KEY", "sk-ambient")
		t.Setenv("NECTERE_OPENAI_ZDR_ATTESTED", "0")

		dir := t.TempDir()
		writeCatalog(t, dir)
		dumpPath := filepath.Join(dir, "env_override.json")

		drvRaw, err := harness.Open(context.Background(), harness.Config{
			Host:         harness.HostCodex,
			CodexBin:     exe,
			WorkspaceDir: dir,
			ExtraEnv: map[string]string{
				"GO_WANT_CODEX_HELPER_PROCESS": "1",
				"CODEX_TEST_ENV_DUMP":          dumpPath,
				"OPENAI_BASE_URL":              "https://override-zdr.example.com/v1",
				"OPENAI_API_KEY":               "sk-override-2",
				"NECTERE_OPENAI_ZDR_ATTESTED":  "true",
				"ANTIGRAVITY_CSRF_TOKEN":       "extra-secret-csrf",
				"antigravity_sidecar_ui_token": "extra-secret-ui",
				"NECTERE_RUNTIME_FILE":         "/tmp/extra-rt.json",
			},
		})
		if err != nil {
			t.Fatalf("Open err = %v", err)
		}
		defer func() { _ = drvRaw.Close() }()

		env := readDump(t, dumpPath)
		assertSecretsStripped(t, env)
		if env["OPENAI_BASE_URL"] != "https://override-zdr.example.com/v1" ||
			env["OPENAI_API_KEY"] != "sk-override-2" ||
			env["NECTERE_OPENAI_ZDR_ATTESTED"] != "true" {
			t.Fatalf("unexpected override env: base=%q key=%q zdr=%q",
				env["OPENAI_BASE_URL"], env["OPENAI_API_KEY"], env["NECTERE_OPENAI_ZDR_ATTESTED"])
		}
	})

	t.Run("extra_env_empty_shadow_clears_ambient", func(t *testing.T) {
		t.Setenv("OPENAI_BASE_URL", "https://ambient.example.com/v1")
		t.Setenv("OPENAI_API_KEY", "sk-ambient")
		t.Setenv("NECTERE_OPENAI_ZDR_ATTESTED", "1")

		dir := t.TempDir()
		writeCatalog(t, dir)
		dumpPath := filepath.Join(dir, "env_shadow.json")

		drvRaw, err := harness.Open(context.Background(), harness.Config{
			Host:         harness.HostCodex,
			CodexBin:     exe,
			WorkspaceDir: dir,
			ExtraEnv: map[string]string{
				"GO_WANT_CODEX_HELPER_PROCESS": "1",
				"CODEX_TEST_ENV_DUMP":          dumpPath,
				"OPENAI_API_KEY":               "",
			},
		})
		if err != nil {
			t.Fatalf("Open err = %v", err)
		}
		defer func() { _ = drvRaw.Close() }()

		env := readDump(t, dumpPath)
		if env["OPENAI_API_KEY"] != "" {
			t.Fatalf("expected empty OPENAI_API_KEY shadow, got %q", env["OPENAI_API_KEY"])
		}
		if env["OPENAI_BASE_URL"] != "https://ambient.example.com/v1" || env["NECTERE_OPENAI_ZDR_ATTESTED"] != "1" {
			t.Fatalf("unexpected sibling env after shadow: base=%q zdr=%q", env["OPENAI_BASE_URL"], env["NECTERE_OPENAI_ZDR_ATTESTED"])
		}
	})

	t.Run("options_api_mode_forwarding", func(t *testing.T) {
		t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "must-strip-csrf")
		t.Setenv("OPENAI_BASE_URL", "")
		t.Setenv("OPENAI_API_KEY", "")
		t.Setenv("NECTERE_OPENAI_ZDR_ATTESTED", "")

		dir := t.TempDir()
		writeCatalog(t, dir)
		dumpPath := filepath.Join(dir, "env_opts.json")

		drvRaw, err := harness.Open(context.Background(), harness.Config{
			Host:         harness.HostCodex,
			CodexBin:     exe,
			WorkspaceDir: dir,
			ExtraEnv: map[string]string{
				"GO_WANT_CODEX_HELPER_PROCESS": "1",
				"CODEX_TEST_ENV_DUMP":          dumpPath,
			},
			Options: map[string]any{
				"openai_base_url":     "https://opts-zdr.example.com/v1",
				"openai_api_key":      "sk-opts-3",
				"openai_zdr_attested": true,
			},
		})
		if err != nil {
			t.Fatalf("Open err = %v", err)
		}
		defer func() { _ = drvRaw.Close() }()

		env := readDump(t, dumpPath)
		assertSecretsStripped(t, env)
		if env["OPENAI_BASE_URL"] != "https://opts-zdr.example.com/v1" ||
			env["OPENAI_API_KEY"] != "sk-opts-3" ||
			env["NECTERE_OPENAI_ZDR_ATTESTED"] != "1" {
			t.Fatalf("unexpected options subprocess env: base=%q key=%q zdr=%q",
				env["OPENAI_BASE_URL"], env["OPENAI_API_KEY"], env["NECTERE_OPENAI_ZDR_ATTESTED"])
		}
	})
}

func TestDriver_StartCascadeIncludesMCPAuthAndSignedMemberHeaders(t *testing.T) {
	mock := newMockAppServer(t)
	var gotStartParams map[string]any
	mock.handler = func(id json.RawMessage, method string, params map[string]any) {
		switch method {
		case "initialize":
			mock.respondResult(id, map[string]any{"capabilities": map[string]any{}})
		case "thread/start":
			gotStartParams = params
			mock.respondResult(id, map[string]any{"thread": map[string]any{"id": "thr-auth-1"}})
		default:
			if len(id) > 0 {
				mock.respondResult(id, map[string]any{})
			}
		}
	}
	drv, err := harness.Open(context.Background(), harness.Config{
		Host:      harness.HostCodex,
		MCPURL:    "http://127.0.0.1:43210/mcp",
		AuthToken: "sidecar-tok-1",
		Options:   map[string]any{"transport": mock, "hmac_key": "hmac-secret-1"},
	})
	if err != nil {
		t.Fatalf("harness.Open: %v", err)
	}
	defer func() { _ = drv.Close() }()

	cid, err := drv.StartCascade(context.Background(), lsclient.StartCascadeParams{
		AgentName: "nexum-worker",
		Tags:      []string{"nectere", "nexum-swarm:swm-auth-1", "member:worker-a"},
	})
	if err != nil || cid != "thr-auth-1" {
		t.Fatalf("StartCascade = %q err=%v", cid, err)
	}
	cfg, _ := gotStartParams["config"].(map[string]any)
	mcps, _ := cfg["mcp_servers"].(map[string]any)
	nec, _ := mcps["nectere"].(map[string]any)
	if nec["url"] != "http://127.0.0.1:43210/mcp" {
		t.Fatalf("mcp_servers.nectere.url = %v", nec["url"])
	}
	hdrs, _ := nec["http_headers"].(map[string]any)
	if hdrs["X-Sidecar-Token"] != "sidecar-tok-1" {
		t.Fatalf("X-Sidecar-Token = %v", hdrs["X-Sidecar-Token"])
	}
	if hdrs["X-Nectere-Swarm-ID"] != "swm-auth-1" || hdrs["X-Nectere-Member"] != "worker-a" {
		t.Fatalf("unexpected member headers: %v", hdrs)
	}
	wantSig := activeconv.SignCaller("hmac-secret-1", "swm-auth-1:worker-a", 0, "mcp_member_header")
	if hdrs["X-Nectere-Member-Sig"] != wantSig {
		t.Fatalf("X-Nectere-Member-Sig = %v want %s", hdrs["X-Nectere-Member-Sig"], wantSig)
	}
}

func TestDriver_StartCascadeChildCoordinatorAndRemoteOnlyTags(t *testing.T) {
	mock := newMockAppServer(t)
	var mu sync.Mutex
	var nextID atomic.Int64
	captured := make(map[string]map[string]any)
	mock.handler = func(id json.RawMessage, method string, params map[string]any) {
		switch method {
		case "initialize":
			mock.respondResult(id, map[string]any{"capabilities": map[string]any{}})
		case "thread/start", "thread/fork":
			tid := fmt.Sprintf("thr-tag-%d", nextID.Add(1))
			mu.Lock()
			captured[tid] = params
			mu.Unlock()
			mock.respondResult(id, map[string]any{"thread": map[string]any{"id": tid}})
		default:
			if len(id) > 0 {
				mock.respondResult(id, map[string]any{})
			}
		}
	}
	drv, err := harness.Open(context.Background(), harness.Config{
		Host:   harness.HostCodex,
		MCPURL: "http://127.0.0.1:43210/mcp",
		FariTaskTokenResolver: func(scope string) string {
			if scope == "testscope" {
				return "nexexec1.task.sig"
			}
			return ""
		},
		AuthToken: "sidecar-tok-2",
		Options:   map[string]any{"transport": mock, "hmac_key": "hmac-secret-2"},
	})
	if err != nil {
		t.Fatalf("harness.Open: %v", err)
	}
	defer func() { _ = drv.Close() }()

	headersFor := func(tid string) map[string]any {
		t.Helper()
		mu.Lock()
		params := captured[tid]
		mu.Unlock()
		cfg, _ := params["config"].(map[string]any)
		mcps, _ := cfg["mcp_servers"].(map[string]any)
		nec, _ := mcps["nectere"].(map[string]any)
		hdrs, _ := nec["http_headers"].(map[string]any)
		return hdrs
	}

	taskID, err := drv.StartCascade(t.Context(), lsclient.StartCascadeParams{
		Tags: []string{"comlink-remote-worker", "swarm:swm-child-9", "member:coordinator", "fari-task:testscope"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if h := headersFor(taskID); len(h) != 1 || h["X-Nectere-Exec-Token"] != "nexexec1.task.sig" {
		t.Fatal("task received ambient credentials or lacked its own bearer")
	}
	if _, err := drv.StartCascade(t.Context(), lsclient.StartCascadeParams{
		Tags: []string{"comlink-remote-worker", "swarm:swm-child-9", "member:coordinator", "fari-task:expired"},
	}); err == nil {
		t.Fatal("started with expired task scope")
	}

	// 1. Comlink child coordinator with swarm:<child> + member:coordinator receives signed member headers.
	coordID, err := drv.StartCascade(context.Background(), lsclient.StartCascadeParams{
		Tags: []string{"nectere", "comlink-remote-child-coordinator", "swarm:swm-child-9", "parent:swm-parent-1", "member:coordinator"},
	})
	if err != nil {
		t.Fatalf("StartCascade(child-coord): %v", err)
	}
	coordHdrs := headersFor(coordID)
	wantCoordSig := activeconv.SignCaller("hmac-secret-2", "swm-child-9:coordinator", 0, "mcp_member_header")
	if coordHdrs["X-Sidecar-Token"] != "sidecar-tok-2" ||
		coordHdrs["X-Nectere-Swarm-ID"] != "swm-child-9" ||
		coordHdrs["X-Nectere-Member"] != "coordinator" ||
		coordHdrs["X-Nectere-Member-Sig"] != wantCoordSig {
		t.Fatalf("unexpected child coordinator headers: %v", coordHdrs)
	}

	// 2. Unattached remote-only single task suppresses X-Nectere-Swarm-ID/Member/Sig while retaining X-Sidecar-Token.
	for _, tc := range []struct {
		name string
		tags []string
		fork string
	}{
		{
			name: "remote_worker_swarm_tag",
			tags: []string{"nectere", "comlink-remote-worker", "swarm:swm-parent-1", "member:w-rem", "task:t1", "nectere-remote-only"},
		},
		{
			name: "remote_verifier_mixed_case",
			tags: []string{"nectere", "comlink-remote-verifier", "nexum-swarm:swm-parent-1", "member:v-rem", " Nectere-Remote-Only "},
		},
		{
			name: "remote_worker_fork",
			tags: []string{"nectere", "comlink-remote-worker", "swarm:swm-parent-1", "member:w-rem", "nectere-remote-only"},
			fork: coordID,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tid, err := drv.StartCascade(context.Background(), lsclient.StartCascadeParams{
				Tags:       tc.tags,
				ForkFromID: tc.fork,
			})
			if err != nil {
				t.Fatalf("StartCascade(%s): %v", tc.name, err)
			}
			hdrs := headersFor(tid)
			if hdrs["X-Sidecar-Token"] != "sidecar-tok-2" {
				t.Fatalf("expected X-Sidecar-Token preserved, got %v", hdrs)
			}
			for _, forbidden := range []string{"X-Nectere-Swarm-ID", "X-Nectere-Member", "X-Nectere-Member-Sig"} {
				if _, exists := hdrs[forbidden]; exists {
					t.Fatalf("expected %s suppressed for remote-only tags %v, got %v", forbidden, tc.tags, hdrs)
				}
			}
		})
	}

	// 3. Remote task with active RPC bridge (no nectere-remote-only) keeps signed headers.
	bridgedID, err := drv.StartCascade(context.Background(), lsclient.StartCascadeParams{
		Tags: []string{"nectere", "comlink-remote-worker", "swarm:swm-parent-1", "member:w-bridged", "task:t2"},
	})
	if err != nil {
		t.Fatalf("StartCascade(bridged): %v", err)
	}
	bridgedHdrs := headersFor(bridgedID)
	wantBridgedSig := activeconv.SignCaller("hmac-secret-2", "swm-parent-1:w-bridged", 0, "mcp_member_header")
	if bridgedHdrs["X-Nectere-Swarm-ID"] != "swm-parent-1" || bridgedHdrs["X-Nectere-Member"] != "w-bridged" || bridgedHdrs["X-Nectere-Member-Sig"] != wantBridgedSig {
		t.Fatalf("unexpected bridged worker headers: %v", bridgedHdrs)
	}

	// 4. nexum-swarm: takes precedence over swarm:, and swarm: without member: omits member headers.
	precID, err := drv.StartCascade(context.Background(), lsclient.StartCascadeParams{
		Tags: []string{"swarm:swm-fallback", "nexum-swarm:swm-primary", "member:worker-p"},
	})
	if err != nil {
		t.Fatalf("StartCascade(precedence): %v", err)
	}
	if got := headersFor(precID)["X-Nectere-Swarm-ID"]; got != "swm-primary" {
		t.Fatalf("X-Nectere-Swarm-ID = %v, want swm-primary", got)
	}
	supID, err := drv.StartCascade(context.Background(), lsclient.StartCascadeParams{
		Tags: []string{"nectere", "nexum-swarm-supervisor", "swarm:swm-sup-1"},
	})
	if err != nil {
		t.Fatalf("StartCascade(supervisor): %v", err)
	}
	if _, exists := headersFor(supID)["X-Nectere-Swarm-ID"]; exists {
		t.Fatalf("expected no member headers without member: tag, got %v", headersFor(supID))
	}

	// 5. Concurrent child-coordinator and remote-only thread starts remain isolated under -race.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for i := range 4 {
		wg.Add(2)
		go func(n int) {
			defer wg.Done()
			sw := fmt.Sprintf("swm-child-conc-%d", n)
			tid, e := drv.StartCascade(context.Background(), lsclient.StartCascadeParams{
				Tags: []string{"nectere", "comlink-remote-child-coordinator", "swarm:" + sw, "member:coordinator"},
			})
			if e != nil {
				errCh <- e
				return
			}
			h := headersFor(tid)
			if h["X-Nectere-Swarm-ID"] != sw || h["X-Nectere-Member"] != "coordinator" {
				errCh <- fmt.Errorf("conc coord headers mismatch: %v", h)
			}
		}(i)
		go func(n int) {
			defer wg.Done()
			tid, e := drv.StartCascade(context.Background(), lsclient.StartCascadeParams{
				Tags: []string{"nectere", "comlink-remote-worker", fmt.Sprintf("swarm:swm-rem-%d", n), "member:w", "nectere-remote-only"},
			})
			if e != nil {
				errCh <- e
				return
			}
			if _, exists := headersFor(tid)["X-Nectere-Swarm-ID"]; exists {
				errCh <- fmt.Errorf("conc remote-only leaked swarm header")
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatal(e)
	}
}

func TestMain(m *testing.M) {
	if os.Getenv("GO_WANT_CODEX_HELPER_PROCESS") == "1" {
		runHelperCodexAppServer()
		return
	}
	os.Exit(m.Run())
}

func runHelperCodexAppServer() {
	if !slices.Contains(os.Args[1:], "app-server") {
		fmt.Fprintf(os.Stderr, "expected app-server arg, got %v\n", os.Args)
		os.Exit(4)
	}
	// Verify host secrets were stripped and proxy/ExtraEnv preserved.
	for _, secretKey := range []string{
		"ANTIGRAVITY_CSRF_TOKEN",
		"ANTIGRAVITY_SIDECAR_UI_TOKEN",
		"ANTIGRAVITY_LS_ADDRESS",
		"NECTERE_RUNTIME_FILE",
		"ANTIGRAVITY_DAG_RUNTIME_FILE",
	} {
		if os.Getenv(secretKey) != "" {
			fmt.Fprintf(os.Stderr, "leaked secret env %s\n", secretKey)
			os.Exit(2)
		}
	}
	if dumpPath := os.Getenv("CODEX_TEST_ENV_DUMP"); dumpPath != "" {
		envMap := make(map[string]string)
		for _, kv := range os.Environ() {
			if k, v, ok := strings.Cut(kv, "="); ok {
				envMap[k] = v
			}
		}
		b, err := json.Marshal(envMap)
		if err != nil {
			fmt.Fprintf(os.Stderr, "marshal env dump: %v\n", err)
			os.Exit(6)
		}
		if err := os.WriteFile(dumpPath, b, 0o600); err != nil {
			fmt.Fprintf(os.Stderr, "write env dump: %v\n", err)
			os.Exit(6)
		}
	} else if os.Getenv("HTTP_PROXY") != "http://127.0.0.1:3128" || os.Getenv("CUSTOM_CODEX_TAG") != "subproc-ok" {
		fmt.Fprintf(os.Stderr, "missing expected proxy/extra env\n")
		os.Exit(3)
	}

	catalog, err := os.ReadFile("catalog.json")
	if err != nil {
		os.Exit(5)
	}
	r := bufio.NewReader(os.Stdin)
	for {
		line, err := r.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			var msg map[string]any
			if json.Unmarshal(trimmed, &msg) == nil && msg["id"] != nil {
				method, _ := msg["method"].(string)
				var res any = map[string]any{}
				if method == "model/list" {
					res = json.RawMessage(catalog)
				}
				resp, _ := json.Marshal(map[string]any{
					"jsonrpc": "2.0",
					"id":      msg["id"],
					"result":  res,
				})
				_, _ = os.Stdout.Write(append(resp, '\n'))
			}
		}
		if err != nil {
			os.Exit(0)
		}
	}
}
