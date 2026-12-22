package cursor

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

type mockTurnStream struct {
	events []TurnEvent
	delay  time.Duration
	idx    int
	mu     sync.Mutex
	closed bool
	ch     chan TurnEvent
	errCh  chan error
	once   sync.Once
}

func newMockTurnStream(events ...TurnEvent) *mockTurnStream {
	m := &mockTurnStream{
		ch:    make(chan TurnEvent, len(events)+4),
		errCh: make(chan error, 1),
	}
	for _, ev := range events {
		m.ch <- ev
	}
	close(m.ch)
	return m
}

func (m *mockTurnStream) Next(ctx context.Context) (TurnEvent, error) {
	if m.delay > 0 {
		t := time.NewTimer(m.delay)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
			return TurnEvent{}, ctx.Err()
		}
	}
	select {
	case ev, ok := <-m.ch:
		if ok {
			return ev, nil
		}
		select {
		case err := <-m.errCh:
			return TurnEvent{}, err
		default:
			return TurnEvent{}, io.EOF
		}
	case <-ctx.Done():
		return TurnEvent{}, ctx.Err()
	}
}

func (m *mockTurnStream) Close() error {
	m.once.Do(func() {
		m.mu.Lock()
		m.closed = true
		m.mu.Unlock()
	})
	return nil
}

type mockTransport struct {
	mu          sync.Mutex
	initialized bool
	closed      bool
	models      []lsclient.ModelInfo
	listErr     error
	listCalls   atomic.Int32
	createErr   error
	nextSess    int
	lastCreate  CreateSessionRequest
	turnReqs    []TurnRequest
	turnHandler func(req TurnRequest) (TurnStream, error)
	cancelCalls []string
}

func (m *mockTransport) Initialize(_ context.Context) error {
	m.mu.Lock()
	m.initialized = true
	m.mu.Unlock()
	return nil
}

func (m *mockTransport) ListModels(_ context.Context) ([]lsclient.ModelInfo, error) {
	m.listCalls.Add(1)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.listErr != nil {
		return nil, m.listErr
	}
	return slices.Clone(m.models), nil
}

func (m *mockTransport) CreateSession(_ context.Context, req CreateSessionRequest) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastCreate = req
	if m.createErr != nil {
		return "", m.createErr
	}
	m.nextSess++
	return fmt.Sprintf("cur-sess-%d", m.nextSess), nil
}

func (m *mockTransport) StartTurn(_ context.Context, req TurnRequest) (TurnStream, error) {
	m.mu.Lock()
	m.turnReqs = append(m.turnReqs, req)
	h := m.turnHandler
	m.mu.Unlock()
	if h != nil {
		return h(req)
	}
	return newMockTurnStream(TurnEvent{Type: "result", Text: "ok"}), nil
}

func (m *mockTransport) CancelSession(_ context.Context, sessionID string) error {
	m.mu.Lock()
	m.cancelCalls = append(m.cancelCalls, sessionID)
	m.mu.Unlock()
	return nil
}

func (m *mockTransport) Close() error {
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
	return nil
}

func TestInitRegistersCursorAndOfflineSafety(t *testing.T) {
	if !slices.Contains(harness.Registered(), harness.HostCursor) {
		t.Fatalf("harness.Registered() = %v missing %q", harness.Registered(), harness.HostCursor)
	}

	ctx := context.Background()
	for name, d := range map[string]*Driver{
		"nil_driver":    nil,
		"nil_transport": New(nil),
	} {
		t.Run(name, func(t *testing.T) {
			meta := d.DriverMeta()
			if meta.Name != harness.HostCursor || meta.Connected {
				t.Fatalf("offline meta = %+v", meta)
			}
			if meta.Capabilities.SupportsAuxPane || meta.Capabilities.SupportsProactiveQuota ||
				!meta.Capabilities.SupportsStreamableHTTPMCP || !meta.Capabilities.SupportsThreadFork ||
				!meta.Capabilities.SupportsTranscriptRead || !meta.Capabilities.CrossFamilyNative ||
				meta.Capabilities.ModelProfile != harness.HostCursor {
				t.Fatalf("unexpected Cursor capabilities: %+v", meta.Capabilities)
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
			if _, err := d.ForkCascade(ctx, lsclient.StartCascadeParams{ForkFromID: "parent-1"}); !errors.Is(err, ErrOffline) {
				t.Fatalf("ForkCascade err = %v, want ErrOffline", err)
			}
			if err := d.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: "c1", Prompt: "hi"}); !errors.Is(err, ErrOffline) {
				t.Fatalf("SendUserCascadeMessage err = %v, want ErrOffline", err)
			}
			if _, err := d.WaitForConversationFullyIdle(ctx, "c1", true); !errors.Is(err, ErrOffline) {
				t.Fatalf("WaitForConversationFullyIdle err = %v, want ErrOffline", err)
			}
			if _, err := d.GetAllCascadeTrajectories(ctx); !errors.Is(err, ErrOffline) {
				t.Fatalf("GetAllCascadeTrajectories err = %v, want ErrOffline", err)
			}
			if _, err := d.GetAllCascadeTrajectoriesFresh(ctx); !errors.Is(err, ErrOffline) {
				t.Fatalf("GetAllCascadeTrajectoriesFresh err = %v, want ErrOffline", err)
			}
			if _, err := d.GetCascadeTrajectory(ctx, "c1"); !errors.Is(err, ErrOffline) {
				t.Fatalf("GetCascadeTrajectory err = %v, want ErrOffline", err)
			}
			if err := d.HandlePermission(ctx, "c1", "", 1, true, "", ""); !errors.Is(err, ErrOffline) {
				t.Fatalf("HandlePermission err = %v, want ErrOffline", err)
			}
			if err := d.HandleAskQuestion(ctx, "c1", "", 1, nil); !errors.Is(err, ErrOffline) {
				t.Fatalf("HandleAskQuestion err = %v, want ErrOffline", err)
			}
			if err := d.CancelCascadeInvocation(ctx, "c1", false); !errors.Is(err, ErrOffline) {
				t.Fatalf("CancelCascadeInvocation err = %v, want ErrOffline", err)
			}
			if err := d.Close(); err != nil {
				t.Fatalf("Close() err = %v", err)
			}
		})
	}

	off := New(nil)
	for _, tc := range []struct {
		query string
		want  string
	}{
		{"auto:trivial", "composer-2-fast"},
		{"auto:standard", "gemini-3-flash"},
		{"auto:complex", "claude-4.6-sonnet"},
		{"auto:critical", "claude-4.6-opus-max"},
		{"claude-4.6-sonnet", "claude-4.6-sonnet"},
	} {
		rm, err := off.ResolveModel(ctx, tc.query)
		if err != nil || rm.Enum != tc.want {
			t.Fatalf("offline ResolveModel(%q) = %+v err=%v, want %q", tc.query, rm, err, tc.want)
		}
	}
	if _, err := off.ResolveModel(ctx, "nonexistent-bogus-model"); err == nil {
		t.Fatal("expected error for unknown model")
	}
	if _, err := off.GetCascadeTokenUsage(ctx, "unknown-sess"); !errors.Is(err, ErrOffline) {
		t.Fatalf("offline GetCascadeTokenUsage err = %v, want ErrOffline", err)
	}
}

func TestModelsCacheFallbackRateLimit429AndParsing(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	cliCfgDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(cliCfgDir, "cli-config.json"), []byte(`{
		"model": {"modelId": "claude-4.6-sonnet", "displayName": "Claude 4.6 Sonnet"}
	}`), 0o600); err != nil {
		t.Fatal(err)
	}

	tr := &mockTransport{}
	drvRaw, err := harness.Open(context.Background(), harness.Config{
		Host:     "cursor-cli",
		ExtraEnv: map[string]string{"CURSOR_CONFIG_DIR": cliCfgDir},
		Options:  map[string]any{"transport": tr},
	})
	if err != nil {
		t.Fatalf("Open err = %v", err)
	}
	drv := drvRaw.(*Driver)
	defer func() { _ = drv.Close() }()

	// Empty ListModels falls back to cli-config.json.
	models, err := drv.GetModels(context.Background())
	if err != nil || len(models) != 1 || models[0].ModelEnum != "claude-4.6-sonnet" {
		t.Fatalf("cli-config fallback GetModels = %+v err=%v", models, err)
	}
	if cnt, conn := drv.CachedModelStatus(); !conn || cnt != 1 {
		t.Fatalf("CachedModelStatus = (%d, %v), want (1, true)", cnt, conn)
	}

	// Cache hit skips transport call.
	_, _ = drv.GetModels(context.Background())
	if tr.listCalls.Load() != 1 {
		t.Fatalf("expected 1 ListModels call due to cache, got %d", tr.listCalls.Load())
	}

	// Invalidate + live catalog update.
	tr.mu.Lock()
	tr.models = []lsclient.ModelInfo{
		{ModelEnum: "composer-2-fast", Label: "Composer 2 Fast"},
		{ModelEnum: "gemini-3-flash", Label: "Gemini 3 Flash"},
		{ModelEnum: "claude-4.6-sonnet", Label: "Claude 4.6 Sonnet", IsDefault: true},
		{ModelEnum: "gpt-5.3-codex", Label: "GPT-5.3 Codex"},
	}
	tr.mu.Unlock()
	drv.InvalidateModelsCache()
	models2, err := drv.GetModels(context.Background())
	if err != nil || len(models2) != 4 {
		t.Fatalf("live GetModels = %+v err=%v", models2, err)
	}

	// Verify ANSI + text + JSON list-models parsing.
	parsedText := parseListModelsOutput([]byte("\x1b[1mAvailable models:\x1b[0m\n" +
		"auto - Auto\n" +
		"composer-2-fast - Composer 2 Fast (default)\n" +
		"* gemini-3-flash  Gemini 3 Flash [current]\n"))
	if len(parsedText) != 3 || parsedText[1].ModelEnum != "composer-2-fast" || !parsedText[1].IsDefault || parsedText[2].ModelEnum != "gemini-3-flash" {
		t.Fatalf("parseListModelsOutput text = %+v", parsedText)
	}
	parsedJSON := parseListModelsOutput([]byte(`{"models":[{"id":"gpt-5.4","displayName":"GPT-5.4","isDefault":true}]}`))
	if len(parsedJSON) != 1 || parsedJSON[0].ModelEnum != "gpt-5.4" || !parsedJSON[0].IsDefault {
		t.Fatalf("parseListModelsOutput JSON = %+v", parsedJSON)
	}

	// Restricted "auto"-only enterprise team preserves "auto".
	autoOnly := []lsclient.ModelInfo{{ModelEnum: "auto", Label: "Auto", IsDefault: true}}
	if rm, err := resolveCursorModelFromCatalog("auto", autoOnly); err != nil || rm.Enum != "auto" {
		t.Fatalf("auto-only enterprise resolve = %+v err=%v", rm, err)
	}

	// Rate limit 429 hook + lsclient.IsRateLimitErr + cache invalidation.
	var hookedMethod string
	var hookedStatus int
	drv.SetOnRateLimit(func(path string, status int) {
		hookedMethod, hookedStatus = path, status
	})
	tr.turnHandler = func(TurnRequest) (TurnStream, error) {
		return nil, &RateLimitError{Method: "agent", Code: 429, Message: "too many requests"}
	}
	err429 := drv.SendUserCascadeMessage(context.Background(), lsclient.SendMessageParams{
		CascadeID: "sess-429",
		Prompt:    "hi",
	})
	if err429 == nil || !lsclient.IsRateLimitErr(err429) {
		t.Fatalf("expected lsclient.IsRateLimitErr(err)=true, got %v", err429)
	}
	if hookedMethod != "turn/start" || hookedStatus != 429 {
		t.Fatalf("rate limit hook = (%q, %d), want (turn/start, 429)", hookedMethod, hookedStatus)
	}
	prevCalls := tr.listCalls.Load()
	if _, err := drv.GetModels(context.Background()); err != nil || tr.listCalls.Load() != prevCalls+1 {
		t.Fatalf("expected cache refresh after 429 invalidation: calls=%d->%d err=%v", prevCalls, tr.listCalls.Load(), err)
	}
}

func TestMockTransport_SessionTurnStreamingDedupeUsageAndMCPScope(t *testing.T) {
	dataDir := t.TempDir()
	authDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(authDir, "auth.json"), []byte(`{"token":"auth-ok"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	// Global mcp.json must NOT be symlinked into per-worker CURSOR_CONFIG_DIR.
	if err := os.WriteFile(filepath.Join(authDir, "mcp.json"), []byte(`{"mcpServers":{"global-leaked":{}}}`), 0o600); err != nil {
		t.Fatal(err)
	}

	agentsDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(agentsDir, "nexum-worker.md"), []byte("---\nname: nexum-worker\nreadonly: false\n---\nFollow worker rules.\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(agentsDir, "nexum-verifier.md"), []byte("---\nname: nexum-verifier\nreadonly: true\n---\nStrictly read-only verifier.\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	const rawSecret = "nexexec1.testpayload.supersecret"
	var seenMCPJSON []byte
	var seenMCPPerm os.FileMode
	var seenWorkerDirPerm os.FileMode
	var seenAuthSymlink bool

	tr := &mockTransport{}
	tr.turnHandler = func(req TurnRequest) (TurnStream, error) {
		dirInfo, err := os.Lstat(req.ConfigDir)
		if err != nil {
			return nil, err
		}
		seenWorkerDirPerm = dirInfo.Mode().Perm()
		mcpPath := filepath.Join(req.ConfigDir, "mcp.json")
		mcpInfo, err := os.Lstat(mcpPath)
		if err != nil {
			return nil, err
		}
		seenMCPPerm = mcpInfo.Mode().Perm()
		seenMCPJSON, _ = os.ReadFile(mcpPath)
		if authInfo, err := os.Lstat(filepath.Join(req.ConfigDir, "auth.json")); err == nil && authInfo.Mode()&os.ModeSymlink != 0 {
			seenAuthSymlink = true
		}
		if _, err := os.Lstat(filepath.Join(req.ConfigDir, "mcp.json")); err == nil {
			// Ensure global-leaked is NOT present in staged mcp.json.
			if bytes.Contains(seenMCPJSON, []byte("global-leaked")) {
				return nil, errors.New("global mcp.json leaked into worker scope")
			}
		}

		// Simulate streamed partial chunks + consolidated duplicate + tool_call + result usage.
		return newMockTurnStream(
			TurnEvent{Type: "system", Subtype: "init", SessionID: req.SessionID, Model: req.Model},
			TurnEvent{Type: "assistant", Text: "Hello ", IsDelta: true},
			TurnEvent{Type: "assistant", Text: "world!", IsDelta: true},
			// Consolidated summary of streamed deltas: must NOT duplicate!
			TurnEvent{Type: "assistant", Text: "Hello world!", IsDelta: false, Status: "completed"},
			TurnEvent{Type: "tool_call", Subtype: "completed", CallID: "call-1", ToolName: "nex_work_report", Text: "ok", Status: "completed"},
			TurnEvent{Type: "assistant", Text: "Done.", IsDelta: false, Status: "completed"},
			TurnEvent{Type: "result", Subtype: "success", Text: "Done.", Usage: &lsclient.TokenUsage{
				InputTokens:     120,
				CacheReadTokens: 30,
				OutputTokens:    45,
				ModelCalls:      2,
			}},
		), nil
	}

	drvRaw, err := harness.Open(context.Background(), harness.Config{
		Host:       harness.HostCursor,
		DataDir:    dataDir,
		AgentsDir:  agentsDir,
		MCPURL:     "http://127.0.0.1:44123/mcp",
		CursorArgs: []string{"--extra-flag"},
		ExecTokenResolver: func(convID string) string {
			if convID != "" {
				return rawSecret
			}
			return ""
		},
		Options: map[string]any{
			"transport":       tr,
			"cursor_auth_dir": authDir,
		},
	})
	if err != nil {
		t.Fatalf("Open err = %v", err)
	}
	drv := drvRaw.(*Driver)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Start worker session + verify readOnly=false.
	workerID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		AgentName:      "nexum-worker",
		RequestedModel: "composer-2-fast",
		WorkspaceURIs:  []string{"file:///tmp/ws"},
		Title:          "Worker Session",
	})
	if err != nil {
		t.Fatalf("StartCascade(worker) err = %v", err)
	}

	// 2. Start verifier session + verify readOnly=true.
	verID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		AgentName:      "nexum-verifier",
		RequestedModel: "gemini-3-flash",
		WorkspaceURIs:  []string{"file:///tmp/ws"},
	})
	if err != nil {
		t.Fatalf("StartCascade(verifier) err = %v", err)
	}

	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: workerID,
		Prompt:    "implement fix",
		Swarm:     true,
	}); err != nil {
		t.Fatalf("SendUserCascadeMessage err = %v", err)
	}

	timedOut, err := drv.WaitForConversationFullyIdle(ctx, workerID, true)
	if err != nil || timedOut {
		t.Fatalf("WaitForConversationFullyIdle = (%v, %v)", timedOut, err)
	}

	if seenWorkerDirPerm != 0o700 {
		t.Fatalf("worker config dir perm = %v, want 0700", seenWorkerDirPerm)
	}
	if seenMCPPerm != 0o600 {
		t.Fatalf("worker mcp.json perm = %v, want 0600", seenMCPPerm)
	}
	if !seenAuthSymlink {
		t.Fatal("expected auth.json symlink in worker config dir")
	}
	if bytes.Contains(seenMCPJSON, []byte(rawSecret)) {
		t.Fatalf("raw secret token leaked onto disk in mcp.json: %s", seenMCPJSON)
	}
	if !bytes.Contains(seenMCPJSON, []byte("${env:NECTERE_EXEC_TOKEN}")) {
		t.Fatalf("mcp.json missing ${env:NECTERE_EXEC_TOKEN}: %s", seenMCPJSON)
	}

	tr.mu.Lock()
	firstReq := tr.turnReqs[0]
	tr.mu.Unlock()
	if firstReq.ReadOnly || firstReq.ExecToken != rawSecret || !strings.Contains(firstReq.Prompt, "Follow worker rules.") || !strings.Contains(firstReq.Prompt, "/swarm implement fix") {
		t.Fatalf("unexpected worker TurnRequest: %+v", firstReq)
	}

	// Verify verifier turn gets ReadOnly=true.
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: verID,
		Prompt:    "verify fix",
	}); err != nil {
		t.Fatalf("SendUserCascadeMessage(verifier) err = %v", err)
	}
	_, _ = drv.WaitForConversationFullyIdle(ctx, verID, true)
	tr.mu.Lock()
	verReq := tr.turnReqs[1]
	tr.mu.Unlock()
	if !verReq.ReadOnly {
		t.Fatalf("expected verifier TurnRequest.ReadOnly=true, got %+v", verReq)
	}

	// Verify NDJSON dedupe + token usage + transcript + tail.
	snap, err := drv.GetCascadeTrajectory(ctx, workerID)
	if err != nil || snap.LastReply != "Done." {
		t.Fatalf("GetCascadeTrajectory = %+v err=%v", snap, err)
	}
	usage, err := drv.GetCascadeTokenUsage(ctx, workerID)
	if err != nil || usage.InputTokens != 120 || usage.CacheReadTokens != 30 || usage.OutputTokens != 45 || usage.ModelCalls != 2 {
		t.Fatalf("GetCascadeTokenUsage = %+v err=%v", usage, err)
	}
	fullTr, err := drv.GetTranscript(ctx, workerID)
	if err != nil || fullTr.Driver != harness.HostCursor {
		t.Fatalf("GetTranscript = %+v err=%v", fullTr, err)
	}
	// Expected items: user, "Hello world!" (deduped), tool_call, "Done." -> 4 items!
	if len(fullTr.Items) != 4 || fullTr.Items[1].Text != "Hello world!" || fullTr.Items[2].ToolName != "nex_work_report" || fullTr.Items[3].Text != "Done." {
		t.Fatalf("unexpected deduped transcript items (%d): %+v", len(fullTr.Items), fullTr.Items)
	}
	tailTr, err := drv.GetTranscriptTail(ctx, workerID, 2)
	if err != nil || len(tailTr.Items) != 2 || tailTr.Items[0].ToolName != "nex_work_report" || tailTr.Items[1].Text != "Done." {
		t.Fatalf("GetTranscriptTail(2) = %+v err=%v", tailTr, err)
	}

	// Cancel with killBackgroundTasks=true removes worker's config dir.
	if err := drv.CancelCascadeInvocation(ctx, workerID, true); err != nil {
		t.Fatalf("CancelCascadeInvocation err = %v", err)
	}
	if _, err := os.Stat(firstReq.ConfigDir); !os.IsNotExist(err) {
		t.Fatalf("expected worker config dir %q to be cleaned up on cancel, err=%v", firstReq.ConfigDir, err)
	}

	// Close cleans up remaining staged directories and sets Closed state.
	if err := drv.Close(); err != nil {
		t.Fatalf("Close err = %v", err)
	}
	if _, err := os.Stat(verReq.ConfigDir); !os.IsNotExist(err) {
		t.Fatalf("expected verifier config dir %q to be cleaned up on Close, err=%v", verReq.ConfigDir, err)
	}
	if _, err := drv.GetModels(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("post-close GetModels err = %v, want ErrClosed", err)
	}
}

func TestDiskTranscriptFallbackAndPathGuards(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	transcriptDir := filepath.Join(home, ".cursor", "projects", "my-repo", "agent-transcripts", "cur-disk-1")
	if err := os.MkdirAll(transcriptDir, 0o700); err != nil {
		t.Fatal(err)
	}
	diskPath := filepath.Join(transcriptDir, "cur-disk-1.jsonl")
	jsonl := strings.Join([]string{
		`{"role":"user","message":{"content":[{"type":"text","text":"prompt one"}]}}`,
		`{"role":"assistant","message":{"content":[{"type":"text","text":"reply one"}]}}`,
		`{"role":"assistant","message":{"content":[{"type":"text","text":"reply two"}]}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(diskPath, []byte(jsonl), 0o600); err != nil {
		t.Fatal(err)
	}

	drv := New(nil)
	tr, err := drv.GetTranscript(context.Background(), "cur-disk-1")
	if err != nil || tr.Driver != harness.HostCursor || len(tr.Items) != 3 {
		t.Fatalf("GetTranscript disk fallback = %+v err=%v", tr, err)
	}
	if tr.Items[0].Role != "user" || tr.Items[0].Text != "prompt one" || tr.Items[2].Text != "reply two" {
		t.Fatalf("unexpected parsed Cursor JSONL items: %+v", tr.Items)
	}

	tail, err := drv.GetTranscriptTail(context.Background(), "cur-disk-1", 1)
	if err != nil || len(tail.Items) != 1 || tail.Items[0].Text != "reply two" {
		t.Fatalf("GetTranscriptTail(1) = %+v err=%v", tail, err)
	}

	for _, bad := range []string{"", " ", ".", "..", "../etc", "a/b"} {
		if _, err := drv.GetTranscript(context.Background(), bad); err == nil {
			t.Fatalf("expected error for invalid conversation ID %q", bad)
		}
	}

	symPath := filepath.Join(transcriptDir, "cur-sym-1.jsonl")
	if err := os.Symlink(diskPath, symPath); err == nil {
		if _, err := drv.GetTranscript(context.Background(), "cur-sym-1"); err == nil {
			t.Fatal("expected symlink transcript rejection")
		}
	}
}

func TestCLISubprocess_FakeAgentFlagsEnvAndProcessGroupCancel(t *testing.T) {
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
	dataDir := t.TempDir()
	wsDir := t.TempDir()

	// 1. Verify CLI args & sanitized env for worker and strict verifier.
	cliTr := NewCLITransport(CLIConfig{
		Binary:  exe,
		WorkDir: wsDir,
		ExtraEnv: map[string]string{
			"GO_WANT_CURSOR_HELPER_PROCESS": "1",
			"CUSTOM_CURSOR_TAG":             "subproc-ok",
		},
		ShutdownGrace: 150 * time.Millisecond,
	})
	drvRaw, err := harness.Open(context.Background(), harness.Config{
		Host:         harness.HostCursor,
		DataDir:      dataDir,
		WorkspaceDir: wsDir,
		MCPURL:       "http://127.0.0.1:44124/mcp",
		ExecTokenResolver: func(convID string) string {
			return "nexexec1." + convID + ".sig"
		},
		Options: map[string]any{"transport": cliTr},
	})
	if err != nil {
		t.Fatalf("Open(CLITransport) err = %v", err)
	}
	drv := drvRaw.(*Driver)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	models, err := drv.GetModels(ctx)
	if err != nil || len(models) < 2 || models[0].ModelEnum != "composer-2-fast" {
		t.Fatalf("Subprocess GetModels = %+v err=%v", models, err)
	}

	sid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		AgentName:      "nexum-worker",
		RequestedModel: "composer-2-fast",
	})
	if err != nil || sid != "cur-helper-chat-1" {
		t.Fatalf("StartCascade = %q err=%v", sid, err)
	}

	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: sid,
		Prompt:    "run worker check",
	}); err != nil {
		t.Fatalf("SendUserCascadeMessage err = %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, sid, true); err != nil {
		t.Fatalf("WaitForConversationFullyIdle err = %v", err)
	}

	snap, err := drv.GetCascadeTrajectory(ctx, sid)
	if err != nil || !strings.Contains(snap.LastReply, "worker-ok") {
		t.Fatalf("worker trajectory = %+v err=%v", snap, err)
	}
	usage, err := drv.GetCascadeTokenUsage(ctx, sid)
	if err != nil || usage.InputTokens != 50 || usage.OutputTokens != 20 {
		t.Fatalf("worker usage = %+v err=%v", usage, err)
	}

	// Verify strict verifier gets --mode plan without --force.
	verID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		AgentName:      "nexum-verifier",
		RequestedModel: "gemini-3-flash",
	})
	if err != nil {
		t.Fatalf("StartCascade(verifier) err = %v", err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: verID,
		Prompt:    "audit",
	}); err != nil {
		t.Fatalf("SendUserCascadeMessage(verifier) err = %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, verID, true); err != nil {
		t.Fatalf("WaitForConversationFullyIdle(verifier) err = %v", err)
	}
	vSnap, err := drv.GetCascadeTrajectory(ctx, verID)
	if err != nil || !strings.Contains(vSnap.LastReply, "plan-ok") {
		t.Fatalf("verifier trajectory = %+v err=%v", vSnap, err)
	}
	_ = drv.Close()

	// 2. Verify Setpgid:true SIGTERM -> grace -> SIGKILL cancellation.
	pidFile := filepath.Join(t.TempDir(), "child.pid")
	hangTr := NewCLITransport(CLIConfig{
		Binary:  exe,
		WorkDir: wsDir,
		ExtraEnv: map[string]string{
			"GO_WANT_CURSOR_HELPER_PROCESS": "1",
			"CUSTOM_CURSOR_TAG":             "subproc-ok",
			"CURSOR_TEST_TRAP_SIGTERM":      "1",
			"CURSOR_TEST_CHILD_PID_FILE":    pidFile,
		},
		ShutdownGrace: 150 * time.Millisecond,
	})
	hangDrv := New(hangTr, WithConfig(harness.Config{
		DataDir:      dataDir,
		WorkspaceDir: wsDir,
	}))
	defer func() { _ = hangDrv.Close() }()

	if err := hangDrv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: "cur-hang-1",
		Prompt:    "hang forever",
	}); err != nil {
		t.Fatalf("SendUserCascadeMessage(hang) err = %v", err)
	}

	// Wait briefly until helper writes its process pid.
	deadline := time.Now().Add(3 * time.Second)
	var childPID int
	for time.Now().Before(deadline) {
		if raw, rErr := os.ReadFile(pidFile); rErr == nil {
			if p, pErr := strconv.Atoi(strings.TrimSpace(string(raw))); pErr == nil && p > 0 {
				childPID = p
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	if childPID == 0 {
		t.Fatal("helper subprocess did not record PID before timeout")
	}

	if err := hangDrv.CancelCascadeInvocation(ctx, "cur-hang-1", true); err != nil {
		t.Fatalf("CancelCascadeInvocation err = %v", err)
	}

	// Verify process was killed via SIGKILL escalation.
	killDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(killDeadline) {
		if syscall.Kill(childPID, 0) != nil {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if err := syscall.Kill(childPID, 0); err == nil {
		t.Fatalf("expected process %d to be terminated by process-group SIGKILL", childPID)
	}
}

func TestACPTransport_SubprocessLifecycleAndPermissions(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dataDir := t.TempDir()
	wsDir := t.TempDir()

	drvRaw, err := harness.Open(context.Background(), harness.Config{
		Host:         harness.HostCursor,
		CursorBin:    exe,
		DataDir:      dataDir,
		WorkspaceDir: wsDir,
		MCPURL:       "http://127.0.0.1:44125/mcp",
		ExtraEnv: map[string]string{
			"GO_WANT_CURSOR_HELPER_PROCESS": "1",
			"CUSTOM_CURSOR_TAG":             "subproc-ok",
			"NECTERE_CURSOR_TRANSPORT":      "acp",
		},
	})
	if err != nil {
		t.Fatalf("Open(ACP) err = %v", err)
	}
	drv := drvRaw.(*Driver)
	defer func() { _ = drv.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	sid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		AgentName:      "nexum-worker",
		RequestedModel: "claude-4.6-sonnet",
	})
	if err != nil || sid != "acp-sess-1" {
		t.Fatalf("ACP StartCascade = %q err=%v", sid, err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: sid,
		Prompt:    "run acp turn",
	}); err != nil {
		t.Fatalf("ACP SendUserCascadeMessage err = %v", err)
	}

	// Wait for permission request WaitingStep and approve it.
	var permStep lsclient.WaitingStep
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		snap, err := drv.GetCascadeTrajectory(ctx, sid)
		if err == nil && len(snap.WaitingSteps) > 0 {
			permStep = snap.WaitingSteps[0]
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if permStep.Kind != "permission" {
		t.Fatalf("expected ACP permission waiting step, got %+v", permStep)
	}
	if err := drv.HandlePermission(ctx, sid, permStep.TrajectoryID, permStep.StepIndex, true, "", ""); err != nil {
		t.Fatalf("ACP HandlePermission err = %v", err)
	}

	if _, err := drv.WaitForConversationFullyIdle(ctx, sid, true); err != nil {
		t.Fatalf("ACP WaitForConversationFullyIdle err = %v", err)
	}
	snap, err := drv.GetCascadeTrajectory(ctx, sid)
	if err != nil || snap.LastReply != "acp reply!" {
		t.Fatalf("ACP trajectory = %+v err=%v", snap, err)
	}
	usage, err := drv.GetCascadeTokenUsage(ctx, sid)
	if err != nil || usage.InputTokens != 77 || usage.OutputTokens != 33 {
		t.Fatalf("ACP usage = %+v err=%v", usage, err)
	}
}

func TestMain(m *testing.M) {
	if os.Getenv("GO_WANT_CURSOR_HELPER_PROCESS") == "1" {
		runHelperCursorAgent()
		return
	}
	os.Exit(m.Run())
}

func runHelperCursorAgent() {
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
	if os.Getenv("CUSTOM_CURSOR_TAG") != "subproc-ok" {
		fmt.Fprintf(os.Stderr, "missing CUSTOM_CURSOR_TAG\n")
		os.Exit(3)
	}

	args := os.Args[1:]
	if len(args) > 0 && args[0] == "--list-models" {
		fmt.Println("Available models:")
		fmt.Println("composer-2-fast - Composer 2 Fast (default)")
		fmt.Println("gemini-3-flash - Gemini 3 Flash")
		os.Exit(0)
	}
	if len(args) > 0 && args[0] == "create-chat" {
		fmt.Println("cur-helper-chat-1")
		os.Exit(0)
	}
	if len(args) > 0 && args[0] == "acp" {
		runHelperCursorACP()
		return
	}

	if os.Getenv("CURSOR_TEST_TRAP_SIGTERM") == "1" {
		pgid, _ := syscall.Getpgid(0)
		if pgid != os.Getpid() {
			fmt.Fprintf(os.Stderr, "expected Setpgid pgid==pid (%d != %d)\n", pgid, os.Getpid())
			os.Exit(8)
		}
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGTERM)
		if pidFile := os.Getenv("CURSOR_TEST_CHILD_PID_FILE"); pidFile != "" {
			_ = os.WriteFile(pidFile, []byte(strconv.Itoa(os.Getpid())), 0o600)
		}
		select {}
	}

	// Headless `agent -p ...` validation.
	for _, req := range []string{"-p", "--output-format", "stream-json", "--stream-partial-output", "--trust", "--approve-mcps"} {
		if !slices.Contains(args, req) {
			fmt.Fprintf(os.Stderr, "missing required CLI flag %s in %v\n", req, args)
			os.Exit(4)
		}
	}

	isPlan := slices.Contains(args, "--mode") && slices.Contains(args, "plan")
	hasForce := slices.Contains(args, "--force")
	hasSandboxEnabled := slices.Contains(args, "--sandbox") && slices.Contains(args, "enabled")

	var reply string
	if isPlan {
		if hasForce {
			fmt.Fprintf(os.Stderr, "plan mode must not include --force: %v\n", args)
			os.Exit(5)
		}
		reply = "plan-ok"
	} else {
		if !hasForce || !hasSandboxEnabled {
			fmt.Fprintf(os.Stderr, "worker mode requires --force --sandbox enabled: %v\n", args)
			os.Exit(6)
		}
		if os.Getenv("NECTERE_EXEC_TOKEN") == "" || os.Getenv("CURSOR_CONFIG_DIR") == "" {
			fmt.Fprintf(os.Stderr, "missing worker exec env\n")
			os.Exit(7)
		}
		reply = "worker-ok"
	}

	emit := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = os.Stdout.Write(append(b, '\n'))
	}
	emit(map[string]any{"type": "system", "subtype": "init", "session_id": "cur-helper-chat-1"})
	emit(map[string]any{"type": "assistant", "timestamp_ms": 1, "message": map[string]any{"role": "assistant", "content": []map[string]any{{"type": "text", "text": reply}}}})
	emit(map[string]any{"type": "assistant", "message": map[string]any{"role": "assistant", "content": []map[string]any{{"type": "text", "text": reply}}}})
	emit(map[string]any{"type": "result", "subtype": "success", "result": reply, "usage": map[string]any{"inputTokens": 50, "outputTokens": 20}})
}

func runHelperCursorACP() {
	r := bufio.NewReader(os.Stdin)
	writeMsg := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = os.Stdout.Write(append(b, '\n'))
	}
	var activePromptID json.RawMessage
	for {
		line, err := r.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			var msg map[string]any
			if json.Unmarshal(trimmed, &msg) == nil {
				method, _ := msg["method"].(string)
				switch method {
				case "initialize":
					writeMsg(map[string]any{"jsonrpc": "2.0", "id": msg["id"], "result": map[string]any{"protocolVersion": 1}})
				case "session/new":
					writeMsg(map[string]any{"jsonrpc": "2.0", "id": msg["id"], "result": map[string]any{"sessionId": "acp-sess-1"}})
				case "session/set_model", "session/set_mode":
					writeMsg(map[string]any{"jsonrpc": "2.0", "id": msg["id"], "result": map[string]any{}})
				case "session/prompt":
					activePromptID, _ = json.Marshal(msg["id"])
					writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"method":  "session/update",
						"params": map[string]any{
							"sessionId": "acp-sess-1",
							"update": map[string]any{
								"sessionUpdate": "agent_message_chunk",
								"content":       []map[string]any{{"type": "text", "text": "acp "}},
							},
						},
					})
					writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"id":      "perm-1",
						"method":  "session/request_permission",
						"params": map[string]any{
							"sessionId": "acp-sess-1",
							"toolCall":  map[string]any{"title": "run command"},
						},
					})
				case "":
					if msg["id"] != nil && activePromptID != nil {
						writeMsg(map[string]any{
							"jsonrpc": "2.0",
							"method":  "session/update",
							"params": map[string]any{
								"sessionId": "acp-sess-1",
								"update": map[string]any{
									"sessionUpdate": "agent_message_chunk",
									"content":       []map[string]any{{"type": "text", "text": "reply!"}},
								},
							},
						})
						writeMsg(map[string]any{
							"jsonrpc": "2.0",
							"id":      activePromptID,
							"result": map[string]any{
								"stopReason": "end_turn",
								"usage":      map[string]any{"inputTokens": 77, "outputTokens": 33},
							},
						})
					}
				}
			}
		}
		if err != nil {
			os.Exit(0)
		}
	}
}

func TestResolveCanonicalAgentsMarkdownLayout(t *testing.T) {
	root := t.TempDir()
	roDir := filepath.Join(root, "agents", "custom-reader")
	rwDir := filepath.Join(root, "agents", "custom-builder")
	if err := os.MkdirAll(roDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(rwDir, 0o755); err != nil {
		t.Fatal(err)
	}
	roMD := "---\nname: custom-reader\ntools:\n  - read_file\n---\n\nRead-only canonical instructions.\n"
	rwMD := "---\nname: custom-builder\ntools:\n  - read_file\n  - edit_file\n---\n\nMutating canonical instructions.\n"
	if err := os.WriteFile(filepath.Join(roDir, "agent.md"), []byte(roMD), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rwDir, "agent.md"), []byte(rwMD), 0o644); err != nil {
		t.Fatal(err)
	}

	drvRaw, err := harness.Open(context.Background(), harness.Config{
		Host:       harness.HostCursor,
		PluginRoot: root,
		DataDir:    t.TempDir(),
		Options:    map[string]any{"transport": &mockTransport{}},
	})
	if err != nil {
		t.Fatalf("harness.Open: %v", err)
	}
	drv := drvRaw.(*Driver)
	t.Cleanup(func() { _ = drv.Close() })

	if got := drv.resolveAgentInstructions("custom-reader"); got != "Read-only canonical instructions." {
		t.Fatalf("resolveAgentInstructions(custom-reader) = %q", got)
	}
	if !drv.isAgentReadOnly("custom-reader", nil) {
		t.Fatalf("expected custom-reader from agents/<name>/agent.md to be read-only")
	}
	if got := drv.resolveAgentInstructions("custom-builder"); got != "Mutating canonical instructions." {
		t.Fatalf("resolveAgentInstructions(custom-builder) = %q", got)
	}
	if drv.isAgentReadOnly("custom-builder", nil) {
		t.Fatalf("expected custom-builder from agents/<name>/agent.md to be read-write")
	}
}

func TestDriver_ExecTokenResolverChildCoordinatorAndRemoteOnly(t *testing.T) {
	dataDir := t.TempDir()
	var tokMu sync.RWMutex
	tokens := map[string]string{}
	var remoteResolverCalls atomic.Int32
	var remoteConvID atomic.Value

	var reqMu sync.Mutex
	mcpBySession := map[string][]byte{}
	tr := &mockTransport{
		turnHandler: func(req TurnRequest) (TurnStream, error) {
			raw, err := os.ReadFile(filepath.Join(req.ConfigDir, "mcp.json"))
			if err != nil {
				return nil, err
			}
			reqMu.Lock()
			mcpBySession[req.SessionID] = raw
			reqMu.Unlock()
			return newMockTurnStream(TurnEvent{Type: "result", Text: "ok"}), nil
		},
	}

	drvRaw, err := harness.Open(context.Background(), harness.Config{
		Host:    harness.HostCursor,
		DataDir: dataDir,
		MCPURL:  "http://127.0.0.1:44126/mcp",
		FariTaskTokenResolver: func(scope string) string {
			if scope == "testscope" {
				return "nexexec1.task.sig"
			}
			return ""
		},
		ExecTokenResolver: func(convID string) string {
			if rc, _ := remoteConvID.Load().(string); rc != "" && convID == rc {
				remoteResolverCalls.Add(1)
			}
			tokMu.RLock()
			defer tokMu.RUnlock()
			return tokens[convID]
		},
		Options: map[string]any{"transport": tr},
	})
	if err != nil {
		t.Fatalf("harness.Open: %v", err)
	}
	drv := drvRaw.(*Driver)
	t.Cleanup(func() { _ = drv.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Local child coordinator + Comlink-spawned child coordinator bind late-minted tokens (registered after StartCascade).
	localCoordID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		Tags: []string{"nectere", "nexum-swarm:swm-local-child", "member:coordinator"},
	})
	if err != nil {
		t.Fatalf("StartCascade(local child coord): %v", err)
	}
	remoteCoordID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		Tags: []string{"nectere", "comlink-remote-child-coordinator", "swarm:swm-remote-child", "parent:swm-parent", "member:coordinator"},
	})
	if err != nil {
		t.Fatalf("StartCascade(remote child coord): %v", err)
	}
	remOnlyID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		Tags: []string{"nectere", "comlink-remote-worker", "swarm:swm-parent", "member:w-rem", "task:t3", "nectere-remote-only"},
	})
	if err != nil {
		t.Fatalf("StartCascade(remote-only): %v", err)
	}
	scopedID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		Tags: []string{"comlink-remote-worker", "swarm:swm-parent", "member:w-rem", "fari-task:testscope"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if tok, err := drv.resolveExecToken(scopedID); err != nil || tok != "nexexec1.task.sig" {
		t.Fatalf("task credential lookup failed: %v", err)
	}
	remoteConvID.Store(remOnlyID)

	const (
		localTok   = "nexexec1.local-child.sig1"
		remoteTok1 = "nexexec1.remote-child.sig1"
		remoteTok2 = "nexexec1.remote-child.sig2"
		synthConv  = "comlink-child:swm-remote-synth:coordinator"
		synthTok   = "nexexec1.remote-synth.sig1"
	)
	tokMu.Lock()
	tokens[localCoordID] = "  " + localTok + "  "
	tokens[remoteCoordID] = remoteTok1
	tokens[synthConv] = synthTok
	tokens[remOnlyID] = "nexexec1.must-not-be-used.sig"
	tokMu.Unlock()

	for _, cid := range []string{localCoordID, remoteCoordID, synthConv, remOnlyID} {
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "boot"}); err != nil {
			t.Fatalf("SendUserCascadeMessage(%s): %v", cid, err)
		}
		if _, err := drv.WaitForConversationFullyIdle(ctx, cid, true); err != nil {
			t.Fatalf("WaitForConversationFullyIdle(%s): %v", cid, err)
		}
	}

	// Rotate remote child coordinator token and verify fresh resolution on subsequent turn.
	tokMu.Lock()
	tokens[remoteCoordID] = remoteTok2
	tokMu.Unlock()
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: remoteCoordID, Prompt: "next"}); err != nil {
		t.Fatalf("SendUserCascadeMessage(rotated): %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, remoteCoordID, true); err != nil {
		t.Fatalf("WaitForConversationFullyIdle(rotated): %v", err)
	}

	// Control characters in resolved token fail closed to empty.
	tokMu.Lock()
	tokens[localCoordID] = "nexexec1.bad\ntoken"
	tokMu.Unlock()
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: localCoordID, Prompt: "bad-tok"}); err != nil {
		t.Fatalf("SendUserCascadeMessage(bad-tok): %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, localCoordID, true); err != nil {
		t.Fatalf("WaitForConversationFullyIdle(bad-tok): %v", err)
	}

	tr.mu.Lock()
	reqs := slices.Clone(tr.turnReqs)
	tr.mu.Unlock()
	if len(reqs) != 6 {
		t.Fatalf("turnReqs count = %d, want 6", len(reqs))
	}
	wantTokens := []struct {
		cid string
		tok string
	}{
		{localCoordID, localTok},
		{remoteCoordID, remoteTok1},
		{synthConv, synthTok},
		{remOnlyID, ""},
		{remoteCoordID, remoteTok2},
		{localCoordID, ""},
	}
	for i, w := range wantTokens {
		if reqs[i].SessionID != w.cid || reqs[i].ExecToken != w.tok || reqs[i].ReadOnly {
			t.Fatalf("turn[%d] = (sid=%q tok=%q ro=%v), want (sid=%q tok=%q ro=false)",
				i, reqs[i].SessionID, reqs[i].ExecToken, reqs[i].ReadOnly, w.cid, w.tok)
		}
	}
	if got := remoteResolverCalls.Load(); got != 0 {
		t.Fatalf("expected ExecTokenResolver skipped for remote-only session, got %d calls", got)
	}

	reqMu.Lock()
	remoteMCP := mcpBySession[remoteCoordID]
	synthMCP := mcpBySession[synthConv]
	remOnlyMCP := mcpBySession[remOnlyID]
	badTokMCP := mcpBySession[localCoordID]
	reqMu.Unlock()
	for name, raw := range map[string][]byte{"remoteCoord": remoteMCP, "synthCoord": synthMCP} {
		if !bytes.Contains(raw, []byte("${env:NECTERE_EXEC_TOKEN}")) {
			t.Fatalf("%s mcp.json missing env token placeholder: %s", name, raw)
		}
		if bytes.Contains(raw, []byte("nexexec1.")) {
			t.Fatalf("%s mcp.json leaked raw exec token: %s", name, raw)
		}
	}
	for name, raw := range map[string][]byte{"remoteOnly": remOnlyMCP, "controlChar": badTokMCP} {
		if bytes.Contains(raw, []byte("NECTERE_EXEC_TOKEN")) || bytes.Contains(raw, []byte("Authorization")) {
			t.Fatalf("%s mcp.json unexpectedly configured Authorization header: %s", name, raw)
		}
	}

	// Concurrent turn dispatch race check across remote child coordinator and remote-only session.
	var wg sync.WaitGroup
	errCh := make(chan error, 6)
	for range 3 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			if e := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: remoteCoordID, Prompt: "ping"}); e != nil {
				errCh <- e
			}
		}()
		go func() {
			defer wg.Done()
			if e := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: remOnlyID, Prompt: "ping"}); e != nil {
				errCh <- e
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatalf("concurrent SendUserCascadeMessage: %v", e)
	}
}
