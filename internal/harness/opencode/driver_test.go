package opencode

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
	ch       chan TurnEvent
	err      error
	delay    time.Duration
	once     sync.Once
	cancelCh chan struct{}
	mu       sync.Mutex
	closed   bool
}

func newMockTurnStream(events ...TurnEvent) *mockTurnStream {
	m := &mockTurnStream{
		ch:       make(chan TurnEvent, len(events)+4),
		cancelCh: make(chan struct{}),
	}
	for _, ev := range events {
		m.ch <- ev
	}
	close(m.ch)
	return m
}

func newDelayedMockTurnStream(delay time.Duration, err error, events ...TurnEvent) *mockTurnStream {
	m := &mockTurnStream{
		ch:       make(chan TurnEvent, len(events)+4),
		err:      err,
		delay:    delay,
		cancelCh: make(chan struct{}),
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
		case <-m.cancelCh:
			return TurnEvent{}, context.Canceled
		case <-ctx.Done():
			return TurnEvent{}, ctx.Err()
		}
	}
	select {
	case ev, ok := <-m.ch:
		if ok {
			return ev, nil
		}
		if m.err != nil {
			return TurnEvent{}, m.err
		}
		return TurnEvent{}, io.EOF
	case <-m.cancelCh:
		return TurnEvent{}, context.Canceled
	case <-ctx.Done():
		return TurnEvent{}, ctx.Err()
	}
}

func (m *mockTurnStream) Close() error {
	m.once.Do(func() {
		m.mu.Lock()
		m.closed = true
		m.mu.Unlock()
		close(m.cancelCh)
	})
	return nil
}

type mockTransport struct {
	mu           sync.Mutex
	initialized  bool
	closed       bool
	models       []lsclient.ModelInfo
	listErr      error
	listCalls    atomic.Int32
	listDelay    time.Duration
	createErr    error
	forkErr      error
	nextSess     int
	lastCreate   CreateSessionRequest
	forkReqs     []ForkSessionRequest
	turnReqs     []TurnRequest
	turnHandler  func(req TurnRequest) (TurnStream, error)
	cancelCalls  []string
	exportResult map[string][]harness.TranscriptItem
	exportErr    error
}

func (m *mockTransport) Initialize(_ context.Context) error {
	m.mu.Lock()
	m.initialized = true
	m.mu.Unlock()
	return nil
}

func (m *mockTransport) ListModels(ctx context.Context) ([]lsclient.ModelInfo, error) {
	m.listCalls.Add(1)
	if m.listDelay > 0 {
		t := time.NewTimer(m.listDelay)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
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
	return fmt.Sprintf("oc-local-%d", m.nextSess), nil
}

func (m *mockTransport) ForkSession(_ context.Context, req ForkSessionRequest) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.forkReqs = append(m.forkReqs, req)
	if m.forkErr != nil {
		return "", m.forkErr
	}
	m.nextSess++
	return fmt.Sprintf("oc-fork-%d", m.nextSess), nil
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

func (m *mockTransport) ExportSession(_ context.Context, sessionID string) ([]harness.TranscriptItem, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.exportErr != nil {
		return nil, m.exportErr
	}
	if m.exportResult != nil {
		if items, ok := m.exportResult[sessionID]; ok {
			return slices.Clone(items), nil
		}
	}
	return nil, os.ErrNotExist
}

func (m *mockTransport) Close() error {
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
	return nil
}

func TestInitRegistersOpenCodeAndOfflineSafety(t *testing.T) {
	if !slices.Contains(harness.Registered(), hostOpenCode) {
		t.Fatalf("harness.Registered() = %v missing %q", harness.Registered(), hostOpenCode)
	}

	ctx := context.Background()
	for name, d := range map[string]*Driver{
		"nil_driver":    nil,
		"nil_transport": New(nil),
	} {
		t.Run(name, func(t *testing.T) {
			meta := d.DriverMeta()
			if meta.Name != "opencode" || meta.DisplayName != "OpenCode" || meta.Connected {
				t.Fatalf("offline meta = %+v", meta)
			}
			if meta.Capabilities.SupportsAuxPane || meta.Capabilities.SupportsProactiveQuota ||
				!meta.Capabilities.SupportsStreamableHTTPMCP || !meta.Capabilities.SupportsThreadFork ||
				!meta.Capabilities.SupportsTranscriptRead || !meta.Capabilities.CrossFamilyNative ||
				meta.Capabilities.ModelProfile != "opencode" {
				t.Fatalf("unexpected OpenCode capabilities: %+v", meta.Capabilities)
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
			if _, err := d.ForkCascade(ctx, lsclient.StartCascadeParams{ForkFromID: "ses_1"}); !errors.Is(err, ErrOffline) {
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
		{"auto:trivial", "google/gemini-2.5-flash-lite"},
		{"auto:standard", "google/gemini-3-flash"},
		{"auto:complex", "anthropic/claude-sonnet-4-6"},
		{"auto:critical", "anthropic/claude-opus-4-6"},
		{"auto", "google/gemini-3-flash"},
		{"anthropic/claude-sonnet-4-6", "anthropic/claude-sonnet-4-6"},
		{"claude-opus-4-6", "anthropic/claude-opus-4-6"},
		{"custom-provider/custom-model", "custom-provider/custom-model"},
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

func TestModelsCacheEnvFallbackRateLimit429AndParsing(t *testing.T) {
	tr := &mockTransport{listDelay: 25 * time.Millisecond}
	drvRaw, err := harness.Open(context.Background(), harness.Config{
		Host: hostOpenCode,
		ExtraEnv: map[string]string{
			"NECTERE_OPENCODE_MODELS": "anthropic/claude-opus-4-6,anthropic/claude-sonnet-4-6,openai/gpt-5.4",
		},
		Options: map[string]any{"transport": tr},
	})
	if err != nil {
		t.Fatalf("Open err = %v", err)
	}
	drv := drvRaw.(*Driver)
	defer func() { _ = drv.Close() }()

	// Concurrent GetModels hits FlightGroup once and falls back to NECTERE_OPENCODE_MODELS.
	var wg sync.WaitGroup
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			models, gErr := drv.GetModels(context.Background())
			if gErr != nil || len(models) != 3 {
				t.Errorf("concurrent env fallback GetModels = %+v err=%v", models, gErr)
			}
		}()
	}
	wg.Wait()
	if tr.listCalls.Load() != 1 {
		t.Fatalf("expected 1 FlightGroup ListModels call, got %d", tr.listCalls.Load())
	}
	if cnt, conn := drv.CachedModelStatus(); !conn || cnt != 3 {
		t.Fatalf("CachedModelStatus = (%d, %v), want (3, true)", cnt, conn)
	}

	// Cache hit skips transport call.
	_, _ = drv.GetModels(context.Background())
	if tr.listCalls.Load() != 1 {
		t.Fatalf("expected 1 ListModels call due to 60s cache, got %d", tr.listCalls.Load())
	}

	// Explicit provider/model lookup succeeds cleanly.
	singleModel := []lsclient.ModelInfo{
		{ModelEnum: "anthropic/claude-opus-4-6", Label: "Claude 4.6 Opus", IsDefault: true},
	}
	if rm, rErr := resolveOpenCodeModelFromCatalog("anthropic/claude-opus-4-6", singleModel); rErr != nil || rm.Enum != "anthropic/claude-opus-4-6" {
		t.Fatalf("explicit opus failed: %+v err=%v", rm, rErr)
	}

	// Verify ANSI + text + JSON + ollama colon-tag parsing.
	parsedText := parseListModelsOutput([]byte("\x1b[1mAvailable models:\x1b[0m\n" +
		"google/gemini-3-flash (default)\n" +
		"* anthropic/claude-sonnet-4-6 - Claude 4.6 Sonnet [current]\n" +
		"ollama/qwen2.5:32b\n"))
	if len(parsedText) != 3 || parsedText[0].ModelEnum != "google/gemini-3-flash" || !parsedText[0].IsDefault ||
		parsedText[1].ModelEnum != "anthropic/claude-sonnet-4-6" || !parsedText[1].IsDefault ||
		parsedText[2].ModelEnum != "ollama/qwen2.5:32b" {
		t.Fatalf("parseListModelsOutput text = %+v", parsedText)
	}
	parsedJSON := parseListModelsOutput([]byte(`{"models":[{"id":"openai/gpt-5.4","displayName":"GPT-5.4","isDefault":true}]}`))
	if len(parsedJSON) != 1 || parsedJSON[0].ModelEnum != "openai/gpt-5.4" || !parsedJSON[0].IsDefault {
		t.Fatalf("parseListModelsOutput JSON = %+v", parsedJSON)
	}

	// Verify InvalidateModelsCache + rate-limit 429 hook on StartTurn error.
	tr.mu.Lock()
	tr.listDelay = 0
	tr.models = []lsclient.ModelInfo{
		{ModelEnum: "google/gemini-3-flash", Label: "Gemini 3 Flash", IsDefault: true},
		{ModelEnum: "anthropic/claude-opus-4-6", Label: "Claude 4.6 Opus", IsDefault: true},
	}
	tr.mu.Unlock()
	drv.InvalidateModelsCache()
	if _, err := drv.GetModels(context.Background()); err != nil {
		t.Fatalf("refresh GetModels err = %v", err)
	}

	var hookedMethod string
	var hookedStatus int
	drv.SetOnRateLimit(func(path string, status int) {
		hookedMethod, hookedStatus = path, status
	})
	tr.turnHandler = func(TurnRequest) (TurnStream, error) {
		return nil, &RateLimitError{Method: "run", Code: 429, Message: "too many requests"}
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

func TestMCPScopePermissionsSymlinkGuardsAndCleanup(t *testing.T) {
	dataDir := t.TempDir()
	const rawSecret = "nexexec1.testpayload.supersecret"

	drv := New(&mockTransport{}, WithConfig(harness.Config{
		Host:           hostOpenCode,
		DataDir:        dataDir,
		MCPURL:         "http://127.0.0.1:44123/mcp",
		ApprovalPolicy: "yolo",
		ExecTokenResolver: func(convID string) string {
			if convID != "" {
				return rawSecret
			}
			return ""
		},
	}))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 1. Worker (yolo) gets V2 permissions (edit/shell = allow) + scoped V2 mcp.servers.nectere.
	workerDir, err := drv.prepareWorkerConfigDir("ses_worker_1", drv.cfg.MCPURL, false)
	if err != nil {
		t.Fatalf("prepareWorkerConfigDir(worker) err = %v", err)
	}
	dirInfo, err := os.Lstat(workerDir)
	if err != nil || dirInfo.Mode().Perm() != 0o700 {
		t.Fatalf("worker dir stat = %+v err=%v, want 0700", dirInfo, err)
	}
	cfgPath := filepath.Join(workerDir, "opencode.json")
	cfgInfo, err := os.Lstat(cfgPath)
	if err != nil || cfgInfo.Mode().Perm() != 0o600 {
		t.Fatalf("opencode.json stat = %+v err=%v, want 0600", cfgInfo, err)
	}
	rawCfg, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(rawCfg, []byte(rawSecret)) {
		t.Fatalf("raw secret leaked to disk in opencode.json: %s", rawCfg)
	}

	type permRule struct {
		Action   string `json:"action"`
		Resource string `json:"resource"`
		Effect   string `json:"effect"`
	}
	var parsed struct {
		Schema string `json:"$schema"`
		MCP    struct {
			Servers struct {
				Nectere struct {
					Type     string            `json:"type"`
					URL      string            `json:"url"`
					Disabled *bool             `json:"disabled"`
					OAuth    *bool             `json:"oauth"`
					Headers  map[string]string `json:"headers"`
				} `json:"nectere"`
			} `json:"servers"`
		} `json:"mcp"`
		Permissions []permRule `json:"permissions"`
	}
	if err := json.Unmarshal(rawCfg, &parsed); err != nil {
		t.Fatalf("unmarshal opencode.json: %v", err)
	}
	if parsed.Schema != "https://opencode.ai/config.json" {
		t.Fatalf("unexpected $schema %q", parsed.Schema)
	}
	if parsed.MCP.Servers.Nectere.Type != "remote" ||
		parsed.MCP.Servers.Nectere.URL != "http://127.0.0.1:44123/mcp" ||
		parsed.MCP.Servers.Nectere.Disabled == nil || *parsed.MCP.Servers.Nectere.Disabled ||
		parsed.MCP.Servers.Nectere.OAuth == nil || *parsed.MCP.Servers.Nectere.OAuth ||
		parsed.MCP.Servers.Nectere.Headers["Authorization"] != "Bearer {env:NECTERE_EXEC_TOKEN}" {
		t.Fatalf("unexpected mcp.servers.nectere block: %+v", parsed.MCP.Servers.Nectere)
	}
	assertPermEffects := func(label string, rules []permRule, want string) {
		t.Helper()
		got := make(map[string]string, len(rules))
		for _, r := range rules {
			if r.Resource != "*" {
				t.Fatalf("%s unexpected permission resource: %+v", label, r)
			}
			got[r.Action] = r.Effect
		}
		for _, action := range []string{"edit", "shell"} {
			if got[action] != want {
				t.Fatalf("%s permissions[%q] = %q, want %q (all=%+v)", label, action, got[action], want, rules)
			}
		}
	}
	assertPermEffects("worker", parsed.Permissions, "allow")

	// 2. Read-only verifier gets V2 permissions (edit/shell = deny).
	roDir, err := drv.prepareWorkerConfigDir("ses_ver_1", drv.cfg.MCPURL, true)
	if err != nil {
		t.Fatalf("prepareWorkerConfigDir(ro) err = %v", err)
	}
	rawRO, err := os.ReadFile(filepath.Join(roDir, "opencode.json"))
	if err != nil {
		t.Fatal(err)
	}
	parsed.Permissions = nil
	if err := json.Unmarshal(rawRO, &parsed); err != nil {
		t.Fatal(err)
	}
	assertPermEffects("readonly", parsed.Permissions, "deny")

	// 3. Symlink guards: refuse symlink worker dir and symlink opencode.json.
	symWorkerDir := filepath.Join(drv.workerConfigRoot(), safeWorkerDirSlug("ses_sym_dir"))
	decoyDir := t.TempDir()
	if err := os.Symlink(decoyDir, symWorkerDir); err == nil {
		if _, err := drv.prepareWorkerConfigDir("ses_sym_dir", drv.cfg.MCPURL, false); err == nil {
			t.Fatal("expected symlink worker dir rejection")
		}
	}
	symFileDir, err := drv.prepareWorkerConfigDir("ses_sym_file", drv.cfg.MCPURL, false)
	if err != nil {
		t.Fatal(err)
	}
	symFilePath := filepath.Join(symFileDir, "opencode.json")
	_ = os.Remove(symFilePath)
	if err := os.Symlink(filepath.Join(decoyDir, "target.json"), symFilePath); err == nil {
		if _, err := drv.prepareWorkerConfigDir("ses_sym_file", drv.cfg.MCPURL, false); err == nil {
			t.Fatal("expected symlink opencode.json rejection")
		}
	}

	// Cancel with killBackgroundTasks=false cancels active turn while keeping workerConfigDir;
	// killBackgroundTasks=true removes workerDir.
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: "ses_worker_1", Prompt: "run"}); err != nil {
		t.Fatal(err)
	}
	_, _ = drv.WaitForConversationFullyIdle(ctx, "ses_worker_1", true)
	if err := drv.CancelCascadeInvocation(ctx, "ses_worker_1", false); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(workerDir); err != nil {
		t.Fatalf("expected workerDir preserved on cancel(false), err=%v", err)
	}
	if err := drv.CancelCascadeInvocation(ctx, "ses_worker_1", true); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(workerDir); !os.IsNotExist(err) {
		t.Fatalf("expected workerDir removed on cancel(true), err=%v", err)
	}

	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: "ses_ver_1", Prompt: "verify"}); err != nil {
		t.Fatal(err)
	}
	_, _ = drv.WaitForConversationFullyIdle(ctx, "ses_ver_1", true)
	if err := drv.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(roDir); !os.IsNotExist(err) {
		t.Fatalf("expected roDir removed on Close(), err=%v", err)
	}
}

func TestSessionsForkReadOnlyTurnSerializationAndInstructions(t *testing.T) {
	dataDir := t.TempDir()
	agentsDir := t.TempDir()
	pluginRoot := t.TempDir()

	// Precedence fixtures: AgentsDir, opencode/agents, agents, agents_portable.
	if err := os.WriteFile(filepath.Join(agentsDir, "from-agents-dir.md"), []byte("---\nreadonly: false\n---\nFrom AgentsDir.\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(pluginRoot, "opencode", "agents"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pluginRoot, "opencode", "agents", "from-opencode.md"), []byte("---\npermissions:\n  - action: edit\n    resource: \"*\"\n    effect: deny\n  - action: shell\n    resource: \"*\"\n    effect: deny\n---\nFrom opencode/agents.\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pluginRoot, "opencode", "agents", "from-opencode-rw.md"), []byte("---\npermissions:\n  - action: edit\n    resource: \"*\"\n    effect: allow\n  - action: shell\n    resource: \"*\"\n    effect: allow\n---\nWritable V2 agent.\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pluginRoot, "opencode", "agents", "from-opencode-legacy.md"), []byte("---\npermission:\n  edit: deny\n  write: deny\n  bash: deny\n---\nLegacy V1 read-only agent.\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(pluginRoot, "agents", "from-agents-yaml"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pluginRoot, "agents", "from-agents-yaml", "config.yaml"), []byte("systemPrompt: From agents yaml.\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(pluginRoot, "agents_portable", "from-portable"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pluginRoot, "agents_portable", "from-portable", "agent.md"), []byte("---\ntools:\n  - read_file\n---\nFrom agents_portable.\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var activeInSess atomic.Int32
	var maxConcurrentInSess atomic.Int32
	tr := &mockTransport{}
	tr.turnHandler = func(req TurnRequest) (TurnStream, error) {
		if req.WorkDir == "serial-check" || strings.Contains(req.Prompt, "serial-") {
			cur := activeInSess.Add(1)
			for {
				prev := maxConcurrentInSess.Load()
				if cur <= prev || maxConcurrentInSess.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(45 * time.Millisecond)
			activeInSess.Add(-1)
			return newMockTurnStream(
				TurnEvent{Type: "system", SessionID: "ses_serial_1"},
				TurnEvent{Type: "assistant", Text: "reply:" + req.Prompt},
				TurnEvent{Type: "result", Text: "reply:" + req.Prompt},
			), nil
		}
		if strings.Contains(req.Prompt, "trigger-429-stream") {
			return newDelayedMockTurnStream(15*time.Millisecond, errors.New("HTTP 429: too many requests")), nil
		}
		if strings.Contains(req.Prompt, "trigger-429-event") {
			return newDelayedMockTurnStream(15*time.Millisecond, nil,
				TurnEvent{Type: "error", IsError: true, ErrorMessage: "HTTP 429: quota exceeded"},
			), nil
		}
		return newMockTurnStream(
			TurnEvent{Type: "system", SessionID: "ses_rw_parent"},
			TurnEvent{Type: "assistant", Text: "ok"},
			TurnEvent{Type: "result", Text: "ok"},
		), nil
	}

	drv := New(tr, WithConfig(harness.Config{
		Host:       hostOpenCode,
		DataDir:    dataDir,
		AgentsDir:  agentsDir,
		PluginRoot: pluginRoot,
		AgentPromptResolver: func(name string) string {
			if name == "from-resolver" {
				return "From Resolver."
			}
			return ""
		},
	}))
	defer func() { _ = drv.Close() }()

	// 1. Verify full instruction resolution precedence chain.
	for name, want := range map[string]string{
		"from-resolver":    "From Resolver.",
		"from-agents-dir":  "From AgentsDir.",
		"from-opencode":    "From opencode/agents.",
		"from-agents-yaml": "From agents yaml.",
		"from-portable":    "From agents_portable.",
	} {
		if got := drv.resolveAgentInstructions(name); got != want {
			t.Fatalf("resolveAgentInstructions(%q) = %q, want %q", name, got, want)
		}
	}
	if !drv.isAgentReadOnly("from-opencode", nil) {
		t.Fatal("expected V2 permissions deny agent from-opencode to be read-only")
	}
	if drv.isAgentReadOnly("from-opencode-rw", nil) {
		t.Fatal("expected V2 permissions allow agent from-opencode-rw to be writable")
	}
	if !drv.isAgentReadOnly("from-opencode-legacy", nil) {
		t.Fatal("expected legacy V1 permission deny agent from-opencode-legacy to remain read-only")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 2. Verify turn-1 <agent_instructions> only on first turn.
	sInst, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{AgentName: "from-agents-dir"})
	if err != nil {
		t.Fatal(err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: sInst, Prompt: "first"}); err != nil {
		t.Fatal(err)
	}
	_, _ = drv.WaitForConversationFullyIdle(ctx, sInst, true)
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: sInst, Prompt: "second"}); err != nil {
		t.Fatal(err)
	}
	_, _ = drv.WaitForConversationFullyIdle(ctx, sInst, true)

	tr.mu.Lock()
	r0, r1 := tr.turnReqs[0], tr.turnReqs[1]
	tr.mu.Unlock()
	if !strings.Contains(r0.Prompt, "<agent_instructions>\nFrom AgentsDir.\n</agent_instructions>") {
		t.Fatalf("turn 1 missing <agent_instructions>: %q", r0.Prompt)
	}
	if strings.Contains(r1.Prompt, "<agent_instructions>") {
		t.Fatalf("turn 2 must not repeat <agent_instructions>: %q", r1.Prompt)
	}

	// 3. Rework Defect #2: ForkCascade must NOT overwrite readOnly computed from Tags/AgentName
	// with parent.readOnly when parent is writable, and must preserve parent.readOnly when parent is read-only!
	roForkFromRW, err := drv.ForkCascade(ctx, lsclient.StartCascadeParams{
		ForkFromID: sInst,
		Tags:       []string{"read_only"},
	})
	if err != nil {
		t.Fatal(err)
	}
	roAgentForkFromRW, err := drv.ForkCascade(ctx, lsclient.StartCascadeParams{
		ForkFromID: sInst,
		AgentName:  "from-opencode",
	})
	if err != nil {
		t.Fatal(err)
	}
	roForkFromRO, err := drv.ForkCascade(ctx, lsclient.StartCascadeParams{
		ForkFromID: roForkFromRW,
	})
	if err != nil {
		t.Fatal(err)
	}

	for _, cid := range []string{roForkFromRW, roAgentForkFromRW, roForkFromRO} {
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "check ro"}); err != nil {
			t.Fatal(err)
		}
		_, _ = drv.WaitForConversationFullyIdle(ctx, cid, true)
	}
	tr.mu.Lock()
	forkReqs := tr.turnReqs[len(tr.turnReqs)-3:]
	tr.mu.Unlock()
	for i, req := range forkReqs {
		if !req.ReadOnly {
			t.Fatalf("forked read-only session #%d got TurnRequest.ReadOnly=false: %+v", i, req)
		}
	}

	// 4. Per-session turn serialization: two concurrent sends on the same session run sequentially,
	// and Turn 2 receives the captured ses_serial_1 ID from Turn 1.
	serID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{WorkspaceURIs: []string{"file://serial-check"}})
	if err != nil {
		t.Fatal(err)
	}
	var sendWG sync.WaitGroup
	for _, msg := range []string{"serial-1", "serial-2"} {
		sendWG.Add(1)
		go func(prompt string) {
			defer sendWG.Done()
			if sErr := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: serID, Prompt: prompt}); sErr != nil {
				t.Errorf("concurrent SendUserCascadeMessage(%q) err=%v", prompt, sErr)
			}
		}(msg)
	}
	sendWG.Wait()
	_, _ = drv.WaitForConversationFullyIdle(ctx, serID, true)
	if maxConcurrentInSess.Load() != 1 {
		t.Fatalf("expected max 1 concurrent turn per session, got %d", maxConcurrentInSess.Load())
	}
	tr.mu.Lock()
	lastTwo := tr.turnReqs[len(tr.turnReqs)-2:]
	tr.mu.Unlock()
	if lastTwo[0].SessionID != "" || lastTwo[1].SessionID != "ses_serial_1" {
		t.Fatalf("expected Turn 1 SessionID=\"\" and Turn 2 SessionID=\"ses_serial_1\", got %q -> %q", lastTwo[0].SessionID, lastTwo[1].SessionID)
	}

	// 5. Rework Defect #1: handleRateLimit runs BEFORE WaitForConversationFullyIdle wakes up.
	_, _ = drv.GetModels(ctx) // seed cache
	var got429 atomic.Bool
	drv.SetOnRateLimit(func(string, int) {
		got429.Store(true)
	})
	r429ID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{})
	if err != nil {
		t.Fatal(err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: r429ID, Prompt: "trigger-429-stream"}); err != nil {
		t.Fatal(err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, r429ID, false); err != nil {
		t.Fatal(err)
	}
	if !got429.Load() {
		t.Fatal("WaitForConversationFullyIdle woke up BEFORE onRateLimit callback ran")
	}

	// 6. Stream error TurnEvent 429 must also invoke onRateLimit BEFORE WaitForConversationFullyIdle(returnOnError=true) wakes up.
	got429.Store(false)
	r429EvID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{})
	if err != nil {
		t.Fatal(err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: r429EvID, Prompt: "trigger-429-event"}); err != nil {
		t.Fatal(err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, r429EvID, true); err != nil {
		t.Fatal(err)
	}
	if !got429.Load() {
		t.Fatal("WaitForConversationFullyIdle(returnOnError=true) woke up BEFORE onRateLimit callback ran on error TurnEvent")
	}
}

func TestCLISubprocess_RunFlagsSesCaptureExportAndProcessGroupCancel(t *testing.T) {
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
	argsLog := filepath.Join(t.TempDir(), "cli_args.log")

	drvRaw, err := harness.Open(context.Background(), harness.Config{
		Host:         hostOpenCode,
		DataDir:      dataDir,
		WorkspaceDir: wsDir,
		MCPURL:       "http://127.0.0.1:44124/mcp",
		ExecTokenResolver: func(convID string) string {
			return "nexexec1." + convID + ".sig"
		},
		ExtraEnv: map[string]string{
			"GO_WANT_OPENCODE_HELPER_PROCESS": "1",
			"CUSTOM_OPENCODE_TAG":             "subproc-ok",
			"OPENCODE_TEST_ARGS_LOG":          argsLog,
			"OPENCODE_TEST_EXPECT_WORKDIR":    wsDir,
		},
		Options: map[string]any{
			"opencode_bin":       exe,
			"opencode_attach":    "http://127.0.0.1:4096",
			"opencode_transport": "cli",
		},
	})
	if err != nil {
		t.Fatalf("Open(CLITransport) err = %v", err)
	}
	drv := drvRaw.(*Driver)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. opencode models
	models, err := drv.GetModels(ctx)
	if err != nil || len(models) < 2 || models[0].ModelEnum != "google/gemini-3-flash" {
		t.Fatalf("Subprocess GetModels = %+v err=%v", models, err)
	}

	// 2. Turn 1 (no --session) captures ses_cli_parent, Turn 2 passes --session ses_cli_parent.
	sid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		AgentName:      "nexum-worker",
		RequestedModel: "anthropic/claude-sonnet-4-6",
	})
	if err != nil {
		t.Fatalf("StartCascade err = %v", err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: sid, Prompt: "turn one"}); err != nil {
		t.Fatalf("SendUserCascadeMessage turn 1 err = %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, sid, true); err != nil {
		t.Fatal(err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: sid, Prompt: "turn two"}); err != nil {
		t.Fatalf("SendUserCascadeMessage turn 2 err = %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, sid, true); err != nil {
		t.Fatal(err)
	}

	snap, err := drv.GetCascadeTrajectory(ctx, sid)
	if err != nil || !strings.Contains(snap.LastReply, "cli-worker-ok") {
		t.Fatalf("trajectory = %+v err=%v", snap, err)
	}
	usage, err := drv.GetCascadeTokenUsage(ctx, sid)
	if err != nil || usage.InputTokens != 120 || usage.OutputTokens != 60 || usage.CacheReadTokens != 20 || usage.ThinkingTokens != 10 || usage.ModelCalls != 4 {
		t.Fatalf("multi-step usage = %+v err=%v", usage, err)
	}

	// 3. ForkCascade passes --session ses_cli_parent --fork on Turn 1, captures ses_cli_child,
	// then passes --session ses_cli_child (without --fork) on Turn 2.
	forkID, err := drv.ForkCascade(ctx, lsclient.StartCascadeParams{
		ForkFromID:     sid,
		RequestedModel: "openai/gpt-5.4",
	})
	if err != nil {
		t.Fatalf("ForkCascade err = %v", err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: forkID, Prompt: "fork turn 1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, forkID, true); err != nil {
		t.Fatal(err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: forkID, Prompt: "fork turn 2"}); err != nil {
		t.Fatal(err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, forkID, true); err != nil {
		t.Fatal(err)
	}

	rawArgsLog, err := os.ReadFile(argsLog)
	if err != nil {
		t.Fatal(err)
	}
	logLines := strings.Split(strings.TrimSpace(string(rawArgsLog)), "\n")
	if len(logLines) < 5 {
		t.Fatalf("expected >=5 CLI invocations in args log, got %d:\n%s", len(logLines), rawArgsLog)
	}
	if strings.Contains(logLines[1], "--session") || !strings.Contains(logLines[1], "--model anthropic/claude-sonnet-4-6") || !strings.Contains(logLines[1], "--attach http://127.0.0.1:4096") {
		t.Fatalf("unexpected Turn 1 args: %s", logLines[1])
	}
	if !strings.Contains(logLines[2], "--session ses_cli_parent") || strings.Contains(logLines[2], "--fork") {
		t.Fatalf("unexpected Turn 2 args: %s", logLines[2])
	}
	if !strings.Contains(logLines[3], "--session ses_cli_parent") || !strings.Contains(logLines[3], "--fork") {
		t.Fatalf("unexpected Fork Turn 1 args: %s", logLines[3])
	}
	if !strings.Contains(logLines[4], "--session ses_cli_child") || strings.Contains(logLines[4], "--fork") {
		t.Fatalf("unexpected Fork Turn 2 args: %s", logLines[4])
	}

	// 4. Bounded opencode export <sessionID> fallback for un-tracked session ID.
	exported, err := drv.GetTranscript(ctx, "ses_export_only")
	if err != nil || exported.Driver != "opencode" || len(exported.Items) != 3 {
		t.Fatalf("GetTranscript(export fallback) = %+v err=%v", exported, err)
	}
	tailExp, err := drv.GetTranscriptTail(ctx, "ses_export_only", 1)
	if err != nil || len(tailExp.Items) != 1 || tailExp.Items[0].Text != "exported final answer" {
		t.Fatalf("GetTranscriptTail(1) = %+v err=%v", tailExp, err)
	}
	for _, bad := range []string{"", " ", ".", "..", "../etc", "a/b", "-flag"} {
		if _, err := drv.GetTranscript(ctx, bad); err == nil {
			t.Fatalf("expected error for invalid conversation ID %q", bad)
		}
	}
	_ = drv.Close()

	// 5. Verify Setpgid:true SIGTERM -> grace -> SIGKILL cancellation.
	pidFile := filepath.Join(t.TempDir(), "child.pid")
	hangTr := NewCLITransport(CLIConfig{
		Binary:  exe,
		WorkDir: wsDir,
		ExtraEnv: map[string]string{
			"GO_WANT_OPENCODE_HELPER_PROCESS": "1",
			"CUSTOM_OPENCODE_TAG":             "subproc-ok",
			"OPENCODE_TEST_TRAP_SIGTERM":      "1",
			"OPENCODE_TEST_CHILD_PID_FILE":    pidFile,
		},
		ShutdownGrace: 120 * time.Millisecond,
	})
	hangDrv := New(hangTr, WithConfig(harness.Config{
		DataDir:      dataDir,
		WorkspaceDir: wsDir,
	}))
	defer func() { _ = hangDrv.Close() }()

	if err := hangDrv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: "oc-hang-1",
		Prompt:    "hang forever",
	}); err != nil {
		t.Fatalf("SendUserCascadeMessage(hang) err = %v", err)
	}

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

	if err := hangDrv.CancelCascadeInvocation(ctx, "oc-hang-1", true); err != nil {
		t.Fatalf("CancelCascadeInvocation err = %v", err)
	}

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
		Host:         hostOpenCode,
		DataDir:      dataDir,
		WorkspaceDir: wsDir,
		MCPURL:       "http://127.0.0.1:44125/mcp",
		ExtraEnv: map[string]string{
			"GO_WANT_OPENCODE_HELPER_PROCESS": "1",
			"CUSTOM_OPENCODE_TAG":             "subproc-ok",
			"NECTERE_OPENCODE_TRANSPORT":      "acp",
		},
		Options: map[string]any{
			"opencode_bin": exe,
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
		RequestedModel: "anthropic/claude-sonnet-4-6",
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

	var permStep lsclient.WaitingStep
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		snap, gErr := drv.GetCascadeTrajectory(ctx, sid)
		if gErr == nil && len(snap.WaitingSteps) > 0 {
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

	// Verify ForkCascade on ACP uses session/fork.
	forkID, err := drv.ForkCascade(ctx, lsclient.StartCascadeParams{ForkFromID: sid})
	if err != nil || forkID != "acp-fork-1" {
		t.Fatalf("ACP ForkCascade = %q err=%v", forkID, err)
	}

	// Verify Options["opencode_transport"]="acp" and Options["transport_factory"] wiring.
	drvOptRaw, err := harness.Open(ctx, harness.Config{
		Host:         hostOpenCode,
		DataDir:      t.TempDir(),
		WorkspaceDir: wsDir,
		ExtraEnv: map[string]string{
			"GO_WANT_OPENCODE_HELPER_PROCESS": "1",
			"CUSTOM_OPENCODE_TAG":             "subproc-ok",
		},
		Options: map[string]any{
			"opencode_bin":       exe,
			"opencode_transport": "acp",
			"opencode_args":      []string{"--extra-acp"},
		},
	})
	if err != nil {
		t.Fatalf("Open(Options[opencode_transport]=acp) err = %v", err)
	}
	if meta := drvOptRaw.DriverMeta(); !meta.Connected || meta.Name != "opencode" {
		t.Fatalf("unexpected ACP meta: %+v", meta)
	}
	_ = drvOptRaw.Close()

	drvFactRaw, err := harness.Open(ctx, harness.Config{
		Host:     hostOpenCode,
		Endpoint: "custom://opencode-test",
		Options: map[string]any{
			"transport_factory": func(context.Context, harness.Config) (Transport, error) {
				return &mockTransport{}, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("Open(transport_factory) err = %v", err)
	}
	if meta := drvFactRaw.DriverMeta(); !meta.Connected || meta.Endpoint != "custom://opencode-test" {
		t.Fatalf("unexpected transport_factory meta: %+v", meta)
	}
	_ = drvFactRaw.Close()
}

type pipeACPConn struct {
	writer *io.PipeWriter
	reader *bufio.Reader
	pipeR  *io.PipeReader
	mu     sync.Mutex
	closed atomic.Bool
}

func (p *pipeACPConn) Send(ctx context.Context, payload []byte) error {
	if p.closed.Load() {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed.Load() {
		return ErrClosed
	}
	line := append(slices.Clone(payload), '\n')
	_, err := p.writer.Write(line)
	return err
}

func (p *pipeACPConn) Receive(ctx context.Context) ([]byte, error) {
	type res struct {
		line []byte
		err  error
	}
	ch := make(chan res, 1)
	go func() {
		line, err := p.reader.ReadBytes('\n')
		ch <- res{bytes.TrimSpace(line), err}
	}()
	select {
	case r := <-ch:
		return r.line, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (p *pipeACPConn) Close() error {
	if p.closed.CompareAndSwap(false, true) {
		_ = p.writer.Close()
		_ = p.pipeR.Close()
	}
	return nil
}

func TestACPTransport_ModelsListRateLimit429AndTurnCancel(t *testing.T) {
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()

	clientConn := &pipeACPConn{
		writer: c2sW,
		pipeR:  s2cR,
		reader: bufio.NewReader(s2cR),
	}

	var srvWG sync.WaitGroup
	var cancelSeen atomic.Bool
	var promptMode atomic.Int32 // 0 = 429 error, 1 = hang until session/cancel

	srvWG.Add(1)
	go func() {
		defer srvWG.Done()
		defer func() {
			_ = s2cW.Close()
			_ = c2sR.Close()
		}()
		r := bufio.NewReader(c2sR)
		var writeMu sync.Mutex
		writeMsg := func(v any) {
			b, _ := json.Marshal(v)
			writeMu.Lock()
			_, _ = s2cW.Write(append(b, '\n'))
			writeMu.Unlock()
		}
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
					case "model/list":
						writeMsg(map[string]any{
							"jsonrpc": "2.0",
							"id":      msg["id"],
							"error":   map[string]any{"code": -32029, "message": "rate limit exceeded"},
						})
					case "session/new":
						writeMsg(map[string]any{"jsonrpc": "2.0", "id": msg["id"], "result": map[string]any{"sessionId": "acp-rl-sess"}})
					case "session/set_model", "session/set_mode":
						writeMsg(map[string]any{"jsonrpc": "2.0", "id": msg["id"], "result": map[string]any{}})
					case "session/prompt":
						if promptMode.Load() == 0 {
							writeMsg(map[string]any{
								"jsonrpc": "2.0",
								"id":      msg["id"],
								"error":   map[string]any{"code": -32029, "message": "too many requests"},
							})
						}
					case "session/cancel":
						cancelSeen.Store(true)
					}
				}
			}
			if err != nil {
				return
			}
		}
	}()

	acpTr := NewACPTransport(clientConn, ACPConfig{ShutdownGrace: 100 * time.Millisecond})
	drvRaw, err := harness.Open(context.Background(), harness.Config{
		Host:    hostOpenCode,
		DataDir: t.TempDir(),
		Options: map[string]any{"transport": acpTr},
	})
	if err != nil {
		t.Fatalf("Open(ACPTransport) err = %v", err)
	}
	drv := drvRaw.(*Driver)
	defer func() {
		_ = drv.Close()
		srvWG.Wait()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var rlCalls atomic.Int32
	var got429 atomic.Bool
	drv.SetOnRateLimit(func(string, int) {
		rlCalls.Add(1)
		got429.Store(true)
	})

	// 1. ACP model/list returning -32029 propagates RateLimitError and fires callback.
	_, err = drv.GetModels(ctx)
	if err == nil || !lsclient.IsRateLimitErr(err) {
		t.Fatalf("GetModels expected RateLimitError, got %v", err)
	}
	if !got429.Load() {
		t.Fatal("expected got429=true after model/list -32029")
	}

	// 2. Rework Defect #1: ACP session/prompt returning -32029 emits NO error TurnEvent;
	// handleRateLimit must complete BEFORE WaitForConversationFullyIdle returns.
	got429.Store(false)
	sid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{})
	if err != nil {
		t.Fatalf("StartCascade err = %v", err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: sid, Prompt: "rate limit turn"}); err != nil {
		t.Fatalf("SendUserCascadeMessage err = %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, sid, false); err != nil {
		t.Fatalf("WaitForConversationFullyIdle err = %v", err)
	}
	if !got429.Load() {
		t.Fatal("race detected: WaitForConversationFullyIdle returned before got429.Store(true) from ACP -32029")
	}

	// 3. Active turn cancellation via CancelCascadeInvocation sends session/cancel and
	// cleanly shuts down stream/turnWG/stopCh.
	promptMode.Store(1)
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: sid, Prompt: "cancel me"}); err != nil {
		t.Fatalf("SendUserCascadeMessage(cancel) err = %v", err)
	}
	if err := drv.CancelCascadeInvocation(ctx, sid, true); err != nil {
		t.Fatalf("CancelCascadeInvocation err = %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !cancelSeen.Load() {
		time.Sleep(10 * time.Millisecond)
	}
	if !cancelSeen.Load() {
		t.Fatal("expected ACP session/cancel notification on CancelCascadeInvocation")
	}
}

func TestMain(m *testing.M) {
	if os.Getenv("GO_WANT_OPENCODE_HELPER_PROCESS") == "1" {
		runHelperOpenCode()
		return
	}
	os.Exit(m.Run())
}

func runHelperOpenCode() {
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
	if os.Getenv("CUSTOM_OPENCODE_TAG") != "subproc-ok" {
		fmt.Fprintf(os.Stderr, "missing CUSTOM_OPENCODE_TAG\n")
		os.Exit(3)
	}

	args := os.Args[1:]
	if logPath := os.Getenv("OPENCODE_TEST_ARGS_LOG"); logPath != "" {
		f, err := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if err == nil {
			_, _ = fmt.Fprintln(f, strings.Join(args, " "))
			_ = f.Close()
		}
	}

	if len(args) > 0 && args[0] == "models" {
		fmt.Println("google/gemini-3-flash (default)")
		fmt.Println("anthropic/claude-sonnet-4-6")
		fmt.Println("openai/gpt-5.4")
		os.Exit(0)
	}
	if len(args) > 0 && args[0] == "export" {
		if len(args) < 2 {
			os.Exit(1)
		}
		doc := map[string]any{
			"info": map[string]any{"id": args[1]},
			"messages": []map[string]any{
				{
					"info":  map[string]any{"id": "m1", "role": "user"},
					"parts": []map[string]any{{"id": "p1", "type": "text", "text": "exported prompt"}},
				},
				{
					"info": map[string]any{"id": "m2", "role": "assistant"},
					"parts": []map[string]any{
						{"id": "p2", "type": "tool", "callID": "c1", "tool": "bash", "state": map[string]any{"status": "completed", "output": "ok"}},
						{"id": "p3", "type": "text", "text": "exported final answer"},
					},
				},
			},
		}
		b, _ := json.Marshal(doc)
		_, _ = os.Stdout.Write(append(b, '\n'))
		os.Exit(0)
	}
	if len(args) > 0 && args[0] == "acp" {
		runHelperOpenCodeACP()
		return
	}

	if os.Getenv("OPENCODE_TEST_TRAP_SIGTERM") == "1" {
		pgid, _ := syscall.Getpgid(0)
		if pgid != os.Getpid() {
			fmt.Fprintf(os.Stderr, "expected Setpgid pgid==pid (%d != %d)\n", pgid, os.Getpid())
			os.Exit(8)
		}
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGTERM)
		if pidFile := os.Getenv("OPENCODE_TEST_CHILD_PID_FILE"); pidFile != "" {
			_ = os.WriteFile(pidFile, []byte(strconv.Itoa(os.Getpid())), 0o600)
		}
		select {}
	}

	// Validate `opencode run --format json` flags and worker environment.
	if len(args) < 3 || args[0] != "run" || args[1] != "--format" || args[2] != "json" {
		fmt.Fprintf(os.Stderr, "expected `run --format json ...`, got %v\n", args)
		os.Exit(4)
	}
	if wantWD := os.Getenv("OPENCODE_TEST_EXPECT_WORKDIR"); wantWD != "" {
		wd, wdErr := os.Getwd()
		// macOS can report /private/var for a workspace opened through /var.
		actual, statErr := os.Stat(wd)
		expected, wantErr := os.Stat(wantWD)
		if wdErr != nil || statErr != nil || wantErr != nil || !os.SameFile(actual, expected) {
			fmt.Fprintf(os.Stderr, "cmd.Dir = %q, want %q\n", wd, wantWD)
			os.Exit(5)
		}
	}
	if os.Getenv("NECTERE_EXEC_TOKEN") == "" || os.Getenv("NECTERE_WORKER_BEARER") != "1" || os.Getenv("OPENCODE_CONFIG") == "" {
		fmt.Fprintf(os.Stderr, "missing worker bearer/config env: token=%q bearer=%q cfg=%q\n",
			os.Getenv("NECTERE_EXEC_TOKEN"), os.Getenv("NECTERE_WORKER_BEARER"), os.Getenv("OPENCODE_CONFIG"))
		os.Exit(6)
	}
	if _, err := os.Stat(os.Getenv("OPENCODE_CONFIG")); err != nil {
		fmt.Fprintf(os.Stderr, "missing OPENCODE_CONFIG file: %v\n", err)
		os.Exit(7)
	}

	outSes := "ses_cli_parent"
	if slices.Contains(args, "--fork") || slices.Contains(args, "ses_cli_child") {
		outSes = "ses_cli_child"
	}

	emit := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = os.Stdout.Write(append(b, '\n'))
	}
	emit(map[string]any{
		"type":      "step_start",
		"sessionID": outSes,
		"part":      map[string]any{"id": "prt_s1", "type": "step-start"},
	})
	emit(map[string]any{
		"type":      "reasoning",
		"sessionID": outSes,
		"part":      map[string]any{"id": "prt_r1", "type": "reasoning", "text": "thinking..."},
	})
	emit(map[string]any{
		"type":      "tool_use",
		"sessionID": outSes,
		"part": map[string]any{
			"id":     "prt_t1",
			"type":   "tool",
			"callID": "call_bash_1",
			"tool":   "bash",
			"state":  map[string]any{"status": "completed", "output": "ok"},
		},
	})
	emit(map[string]any{
		"type":      "step_finish",
		"sessionID": outSes,
		"part": map[string]any{
			"id":     "prt_f1",
			"type":   "step-finish",
			"reason": "tool-calls",
			"tokens": map[string]any{"input": 50, "output": 20, "reasoning": 5, "cache": map[string]any{"read": 10}},
		},
	})
	emit(map[string]any{
		"type":      "text",
		"sessionID": outSes,
		"part":      map[string]any{"id": "prt_txt", "type": "text", "text": "cli-worker-ok"},
	})
	emit(map[string]any{
		"type":      "step_finish",
		"sessionID": outSes,
		"part": map[string]any{
			"id":     "prt_f2",
			"type":   "step-finish",
			"reason": "stop",
			"tokens": map[string]any{"input": 10, "output": 10, "reasoning": 0, "cache": map[string]any{"read": 0}},
		},
	})
}

func runHelperOpenCodeACP() {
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
				case "session/fork":
					writeMsg(map[string]any{"jsonrpc": "2.0", "id": msg["id"], "result": map[string]any{"sessionId": "acp-fork-1"}})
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
							"options": []map[string]any{
								{"optionId": "once", "name": "Allow once", "kind": "allow_once"},
								{"optionId": "reject", "name": "Reject", "kind": "reject_once"},
							},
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

func TestFariTaskOpenCodeSessionAndTurn(t *testing.T) {
	const endpoint = "http://127.0.0.1:44123/mcp"
	const token = "nexexec1.task.sig"
	tr := &mockTransport{}
	drv := New(tr, WithConfig(harness.Config{
		MCPURL: endpoint, DataDir: t.TempDir(),
		FariTaskTokenResolver: func(scope string) string {
			if scope == "testscope" {
				return token
			}
			return ""
		},
		ExecTokenResolver: func(string) string { t.Error("ordinary resolver used for remote task"); return "" },
	}))
	defer drv.Close()
	for _, scoped := range []bool{false, true} {
		tags := []string{"comlink-remote-worker", "nectere-remote-only"}
		wantURL, wantToken := "", ""
		if scoped {
			tags = []string{"comlink-remote-worker", "fari-task:testscope"}
			wantURL, wantToken = endpoint, token
		}
		id, err := drv.StartCascade(t.Context(), lsclient.StartCascadeParams{Tags: tags})
		if err != nil {
			t.Fatal(err)
		}
		if req := tr.lastCreate; req.ExecToken != wantToken || req.MCPURL != wantURL {
			t.Fatal("unexpected ACP session binding")
		}
		if err := drv.SendUserCascadeMessage(t.Context(), lsclient.SendMessageParams{CascadeID: id, Prompt: "check"}); err != nil {
			t.Fatal(err)
		}
		if _, err := drv.WaitForConversationFullyIdle(t.Context(), id, true); err != nil {
			t.Fatal(err)
		}
		req := tr.turnReqs[len(tr.turnReqs)-1]
		if req.ExecToken != wantToken || req.MCPURL != wantURL {
			t.Fatal("unexpected turn binding")
		}
		body, err := os.ReadFile(filepath.Join(req.ConfigDir, "opencode.json"))
		if err != nil || bytes.Contains(body, []byte(token)) || bytes.Contains(body, []byte(endpoint)) != scoped {
			t.Fatalf("unexpected CLI config: %v", err)
		}
	}
}
