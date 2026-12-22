package claude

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
	"regexp"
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

var uuidV4RE = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

type mockTurnStream struct {
	delay  time.Duration
	ch     chan TurnEvent
	errCh  chan error
	mu     sync.Mutex
	closed bool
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
	return cloneModelSlice(m.models), nil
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

func TestInitRegistersClaudeAndOfflineSafety(t *testing.T) {
	if !slices.Contains(harness.Registered(), harness.HostClaude) {
		t.Fatalf("harness.Registered() = %v missing %q", harness.Registered(), harness.HostClaude)
	}

	ctx := context.Background()
	for name, d := range map[string]*Driver{
		"nil_driver":    nil,
		"nil_transport": New(nil),
	} {
		t.Run(name, func(t *testing.T) {
			meta := d.DriverMeta()
			if meta.Name != harness.HostClaude || meta.DisplayName != "Claude Code" || meta.Connected {
				t.Fatalf("offline meta = %+v", meta)
			}
			if meta.Capabilities.SupportsAuxPane || meta.Capabilities.SupportsProactiveQuota ||
				!meta.Capabilities.SupportsStreamableHTTPMCP || !meta.Capabilities.SupportsThreadFork ||
				!meta.Capabilities.SupportsTranscriptRead || meta.Capabilities.CrossFamilyNative ||
				meta.Capabilities.ModelProfile != harness.HostClaude {
				t.Fatalf("unexpected Claude capabilities: %+v", meta.Capabilities)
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
			if _, err := d.ForkCascade(ctx, "parent-1", lsclient.StartCascadeParams{}); !errors.Is(err, ErrOffline) {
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
			if d == nil {
				if _, err := d.GetTranscript(ctx, "c1"); !errors.Is(err, ErrOffline) {
					t.Fatalf("GetTranscript err = %v, want ErrOffline", err)
				}
				if _, err := d.GetTranscriptTail(ctx, "c1", 5); !errors.Is(err, ErrOffline) {
					t.Fatalf("GetTranscriptTail err = %v, want ErrOffline", err)
				}
			} else {
				if _, err := d.GetTranscript(ctx, "c1"); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("nil_transport GetTranscript err = %v, want os.ErrNotExist", err)
				}
				if _, err := d.GetTranscriptTail(ctx, "c1", 5); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("nil_transport GetTranscriptTail err = %v, want os.ErrNotExist", err)
				}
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
		{"auto:trivial", "haiku"},
		{"auto:standard", "sonnet"},
		{"auto:complex", "sonnet"},
		{"auto:critical", "opus"},
		{"auto", "sonnet"},
		{"haiku", "haiku"},
		{"sonnet", "sonnet"},
		{"opus", "opus"},
		{"sonnet[1m]", "sonnet[1m]"},
		{"opus[1m]", "opus[1m]"},
		{"claude-opus-4-6", "claude-opus-4-6"},
		{"sonnet:high", "sonnet:high"},
		{"opus@max", "opus:max"},
		{"sonnet[1m]:medium", "sonnet[1m]:medium"},
		{"default", "opus"},
	} {
		rm, err := off.ResolveModel(ctx, tc.query)
		if err != nil || rm.Enum != tc.want {
			t.Fatalf("offline ResolveModel(%q) = %+v err=%v, want %q", tc.query, rm, err, tc.want)
		}
	}
	if _, err := off.ResolveModel(ctx, "nonexistent-bogus-model"); err == nil {
		t.Fatal("expected error for unknown model")
	}
	if rm, err := off.ResolveModel(ctx, "cedar"); err != nil || rm.Enum != "cedar" || rm.Label != "Claude cedar" {
		t.Fatalf("offline ResolveModel(cedar) = %+v err=%v, want forwarded alias", rm, err)
	}
	if rm, err := off.ResolveModel(ctx, "cedar:high"); err != nil || rm.Enum != "cedar:high" {
		t.Fatalf("offline ResolveModel(cedar:high) = %+v err=%v", rm, err)
	}
	if _, err := off.ResolveModel(ctx, "pro"); err == nil {
		t.Fatal("expected pro to stay unresolved on the Claude catalog")
	}
	if _, err := off.GetCascadeTokenUsage(ctx, "unknown-sess"); !errors.Is(err, ErrOffline) {
		t.Fatalf("offline GetCascadeTokenUsage err = %v, want ErrOffline", err)
	}
}

func TestParseClaudeHelpModelAliases(t *testing.T) {
	help := `
  --model <model>                       Model for the current session. Use an
                                        alias for the latest model (e.g.
                                        'cedar', 'opus', or 'sonnet') or a
                                        model's full name.
  -n, --name <name>                     Set a display name
`
	got := parseClaudeHelpModelAliases(help)
	want := []string{"cedar", "opus", "sonnet"}
	if !slices.Equal(got, want) {
		t.Fatalf("parseClaudeHelpModelAliases = %v, want %v", got, want)
	}
	merged := mergeClaudeHelpAliases(staticClaudeCatalog(harness.Config{}), got)
	var found bool
	for _, m := range merged {
		if m.ModelEnum == "cedar" && m.Label == "Claude cedar" {
			found = true
		}
		if m.ModelEnum == "opus" && m.Label == "Claude cedar" {
			t.Fatal("opus catalog entry was replaced")
		}
	}
	if !found {
		t.Fatalf("merged catalog missing cedar: %+v", merged)
	}
}

func TestModelsCacheEnvOverridesAndEffort(t *testing.T) {
	ctx := context.Background()
	tr := &mockTransport{}
	drvRaw, err := harness.Open(ctx, harness.Config{
		Host:    harness.HostClaude,
		Options: map[string]any{"transport": tr},
	})
	if err != nil {
		t.Fatalf("Open err = %v", err)
	}
	drv := drvRaw.(*Driver)
	defer func() { _ = drv.Close() }()

	// Opt-in transport_factory check & Initialize failure cleanup.
	var factoryCalled atomic.Bool
	facDrv, err := harness.Open(ctx, harness.Config{
		Host: harness.HostClaude,
		Options: map[string]any{
			"transport_factory": func(context.Context, harness.Config) (Transport, error) {
				factoryCalled.Store(true)
				return &mockTransport{}, nil
			},
		},
	})
	if err != nil || !factoryCalled.Load() {
		t.Fatalf("Open(transport_factory) err=%v called=%v", err, factoryCalled.Load())
	}
	_ = facDrv.Close()

	// Default catalog: haiku, sonnet, opus (default), sonnet[1m], opus[1m].
	models, err := drv.GetModels(ctx)
	if err != nil {
		t.Fatalf("GetModels err = %v", err)
	}
	var enums []string
	var opusDefault bool
	for _, m := range models {
		enums = append(enums, m.ModelEnum)
		if m.ModelEnum == "opus" && m.IsDefault {
			opusDefault = true
		}
	}
	for _, want := range []string{"haiku", "sonnet", "opus", "sonnet[1m]", "opus[1m]"} {
		if !slices.Contains(enums, want) {
			t.Fatalf("default catalog %v missing %q", enums, want)
		}
	}
	if !opusDefault {
		t.Fatalf("expected opus to be default in catalog: %+v", models)
	}
	if cnt, conn := drv.CachedModelStatus(); !conn || cnt != 5 {
		t.Fatalf("CachedModelStatus = (%d, %v), want (5, true)", cnt, conn)
	}

	// FlightGroup / 60s TTL cache check with concurrent callers.
	tr.mu.Lock()
	tr.models = []lsclient.ModelInfo{
		{ModelEnum: "haiku", Label: "Haiku"},
		{ModelEnum: "sonnet", Label: "Sonnet"},
		{ModelEnum: "opus", Label: "Opus", IsDefault: true},
	}
	tr.mu.Unlock()
	drv.InvalidateModelsCache()
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = drv.GetModels(ctx)
		}()
	}
	wg.Wait()
	if tr.listCalls.Load() != 2 {
		t.Fatalf("expected 2 total ListModels calls (initial + 1 post-invalidate flight), got %d", tr.listCalls.Load())
	}

	// Env overrides: ANTHROPIC_MODEL, ANTHROPIC_DEFAULT_{HAIKU,SONNET,OPUS}_MODEL, NECTERE_CLAUDE_MODELS.
	overrideDrv := New(&mockTransport{}, WithConfig(harness.Config{
		ExtraEnv: map[string]string{
			"ANTHROPIC_DEFAULT_HAIKU_MODEL":  "claude-haiku-4-5-20251001",
			"ANTHROPIC_DEFAULT_SONNET_MODEL": "claude-sonnet-4-6",
			"ANTHROPIC_DEFAULT_OPUS_MODEL":   "claude-opus-4-6",
			"ANTHROPIC_MODEL":                "claude-sonnet-4-6",
		},
	}))
	defer func() { _ = overrideDrv.Close() }()

	if rm, err := overrideDrv.ResolveModel(ctx, "auto:trivial"); err != nil || rm.Enum != "claude-haiku-4-5-20251001" {
		t.Fatalf("override auto:trivial = %+v err=%v", rm, err)
	}
	if rm, err := overrideDrv.ResolveModel(ctx, "auto:standard"); err != nil || rm.Enum != "claude-sonnet-4-6" {
		t.Fatalf("override auto:standard = %+v err=%v", rm, err)
	}
	if rm, err := overrideDrv.ResolveModel(ctx, "auto:critical"); err != nil || rm.Enum != "claude-opus-4-6" {
		t.Fatalf("override auto:critical = %+v err=%v", rm, err)
	}
	if rm, err := overrideDrv.ResolveModel(ctx, "default"); err != nil || rm.Enum != "claude-sonnet-4-6" {
		t.Fatalf("override default (ANTHROPIC_MODEL) = %+v err=%v", rm, err)
	}

	// Custom NECTERE_CLAUDE_MODELS + unknown auto:* falls back cleanly to standard tier.
	fDrv := New(&mockTransport{}, WithConfig(harness.Config{
		ExtraEnv: map[string]string{"NECTERE_CLAUDE_MODELS": "haiku,sonnet,opus,claude-custom-1", "ANTHROPIC_MODEL": "claude-custom-1"},
	}))
	if rm, err := fDrv.ResolveModel(ctx, "auto:unknown"); err != nil || rm.Enum != "sonnet" {
		t.Fatalf("ResolveModel(auto:unknown) = %+v err=%v", rm, err)
	}
	if rm, err := fDrv.ResolveModel(ctx, "claude-custom-1:high"); err != nil || rm.Enum != "claude-custom-1:high" {
		t.Fatalf("explicit claude-custom-1:high = %+v err=%v", rm, err)
	}
	_ = fDrv.Close()

	// Effort suffix splitting cases.
	for _, tc := range []struct {
		in, wantModel, wantEffort string
	}{
		{"sonnet:high", "sonnet", "high"},
		{"opus@max", "opus", "max"},
		{"Claude Opus (med)", "Claude Opus", "medium"},
		{"sonnet[1m]:low", "sonnet[1m]", "low"},
		{"opus-high", "opus", "high"},
		{"claude-sonnet-4-6", "claude-sonnet-4-6", ""},
		{"auto:critical", "auto:critical", ""},
	} {
		m, e := ParseModelAndEffort(tc.in)
		if m != tc.wantModel || e != tc.wantEffort {
			t.Fatalf("ParseModelAndEffort(%q) = (%q, %q), want (%q, %q)", tc.in, m, e, tc.wantModel, tc.wantEffort)
		}
	}
}

func TestBuildCLIArgsAndPermissionModes(t *testing.T) {
	// Fresh session with system prompt.
	fresh := BuildCLIArgs(TurnRequest{
		SessionID:      "11111111-1111-4111-8111-111111111111",
		Prompt:         "hello",
		SystemPrompt:   "Be concise.",
		Model:          "opus",
		Effort:         "max",
		ApprovalPolicy: "yolo",
		ConfigDir:      "/tmp/w1",
	}, []string{"--max-turns", "12"})
	wantFresh := []string{
		"-p", "--output-format", "stream-json", "--verbose", "--include-partial-messages",
		"--session-id", "11111111-1111-4111-8111-111111111111",
		"--append-system-prompt", "Be concise.",
		"--mcp-config", "/tmp/w1/mcp.json", "--strict-mcp-config",
		"--settings", "/tmp/w1/settings.json",
		"--model", "opus", "--effort", "max",
		"--permission-mode", "bypassPermissions",
		"--max-turns", "12",
	}
	if !slices.Equal(fresh, wantFresh) {
		t.Fatalf("fresh args =\n%v\nwant:\n%v", fresh, wantFresh)
	}

	// Resume session: --resume only, no --session-id or --append-system-prompt.
	resume := BuildCLIArgs(TurnRequest{
		SessionID:      "11111111-1111-4111-8111-111111111111",
		Resume:         true,
		SystemPrompt:   "ignored on resume",
		ApprovalPolicy: "acceptEdits",
	}, nil)
	if !slices.Contains(resume, "--resume") || slices.Contains(resume, "--session-id") || slices.Contains(resume, "--append-system-prompt") {
		t.Fatalf("unexpected resume args: %v", resume)
	}

	// Fork session: --resume <parent> --fork-session --session-id <child>.
	fork := BuildCLIArgs(TurnRequest{
		SessionID:      "22222222-2222-4222-8222-222222222222",
		ForkFromID:     "11111111-1111-4111-8111-111111111111",
		ReadOnly:       true,
		ApprovalPolicy: "yolo", // Standalone read-only sessions stay in plan mode.
	}, nil)
	wantForkPrefix := []string{
		"-p", "--output-format", "stream-json", "--verbose", "--include-partial-messages",
		"--resume", "11111111-1111-4111-8111-111111111111",
		"--fork-session",
		"--session-id", "22222222-2222-4222-8222-222222222222",
		"--permission-mode", "plan",
		"--disallowedTools", "Edit,Write,NotebookEdit",
	}
	if !slices.Equal(fork, wantForkPrefix) {
		t.Fatalf("fork readonly args = %v, want %v", fork, wantForkPrefix)
	}

	scoped := TurnRequest{ReadOnly: true, ApprovalPolicy: "yolo", MCPURL: "http://127.0.0.1:44200/mcp", ExecToken: "test", ConfigDir: t.TempDir()}
	for _, test := range []struct {
		name   string
		change func(*TurnRequest)
	}{
		{"no token", func(r *TurnRequest) { r.ExecToken = " " }},
		{"no URL", func(r *TurnRequest) { r.MCPURL = "" }},
		{"no config", func(r *TurnRequest) { r.ConfigDir = "" }},
		{"explicit plan", func(r *TurnRequest) { r.ApprovalPolicy = "plan" }},
		{"strict", func(r *TurnRequest) { r.ApprovalPolicy = "strict" }},
	} {
		req := scoped
		test.change(&req)
		if mode, _, allow := resolveEffectivePermissionMode(req, 1000); mode != "plan" || allow != "" {
			t.Fatalf("%s: mode %q allowed %q", test.name, mode, allow)
		}
	}
	wantTools := "Read,Grep,Glob," +
		"mcp__nectere__nex_swarm_status,mcp__nectere__nex_board_read,mcp__nectere__nex_board_post," +
		"mcp__nectere__nex_blackboard_query,mcp__nectere__nex_artifact_read,mcp__nectere__nex_wait," +
		"mcp__nectere__nex_work_report,mcp__nectere__nex_witness_review,mcp__nectere__nex_verify_run," +
		"mcp__nectere__nex_accord_vote,mcp__nectere__nex_accord_attest,mcp__nectere__nex_accord_propose," +
		"mcp__nectere__nex_codex,mcp__nectere__nex_fari,mcp__nectere__nex_scriptum,mcp__nectere__nex_workspace"
	if mode, deny, allow := resolveEffectivePermissionMode(scoped, 1000); mode != "dontAsk" || deny != "Bash,Edit,Write,NotebookEdit" || allow != wantTools {
		t.Fatalf("scoped read-only mode %q denied %q allowed %q", mode, deny, allow)
	}

	// Verbatim permission modes: auto, acceptEdits, dontAsk, default.
	for _, mode := range []string{"auto", "acceptEdits", "dontAsk", "default"} {
		args := BuildCLIArgs(TurnRequest{
			SessionID:      "s1",
			ApprovalPolicy: mode,
		}, nil)
		idx := slices.Index(args, "--permission-mode")
		if idx < 0 || idx+1 >= len(args) || args[idx+1] != mode {
			t.Fatalf("policy %q produced args %v, missing verbatim --permission-mode %s", mode, args, mode)
		}
	}

	// Clear uid == 0 diagnostic for yolo / bypassPermissions.
	rootCLI := NewCLITransport(CLIConfig{
		Binary:  "/bin/true",
		geteuid: func() int { return 0 },
	})
	_, err := rootCLI.StartTurn(context.Background(), TurnRequest{
		SessionID:      "s-root",
		Prompt:         "test",
		ApprovalPolicy: "yolo",
	})
	if err == nil || !strings.Contains(err.Error(), "uid=0") || !strings.Contains(err.Error(), "bypassPermissions") {
		t.Fatalf("expected clear uid==0 diagnostic for yolo, got %v", err)
	}
}

func TestMCPScopeSymlinkGuardsAndCleanup(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	dataDir := t.TempDir()

	const rawSecret = "nexexec1.testpayload.supersecret"
	var seenDirPerm os.FileMode
	var seenMCPPerm os.FileMode
	var seenSettingsPerm os.FileMode
	var seenMCPJSON []byte
	var seenSettingsJSON []byte

	tr := &mockTransport{}
	tr.turnHandler = func(req TurnRequest) (TurnStream, error) {
		dInfo, err := os.Lstat(req.ConfigDir)
		if err != nil {
			return nil, err
		}
		seenDirPerm = dInfo.Mode().Perm()

		mcpInfo, err := os.Lstat(req.MCPConfigPath)
		if err != nil {
			return nil, err
		}
		seenMCPPerm = mcpInfo.Mode().Perm()
		seenMCPJSON, _ = os.ReadFile(req.MCPConfigPath)

		setInfo, err := os.Lstat(req.SettingsPath)
		if err != nil {
			return nil, err
		}
		seenSettingsPerm = setInfo.Mode().Perm()
		seenSettingsJSON, _ = os.ReadFile(req.SettingsPath)

		return newMockTurnStream(TurnEvent{Type: "result", Text: "ok"}), nil
	}

	drvRaw, err := harness.Open(context.Background(), harness.Config{
		Host:    harness.HostClaude,
		DataDir: dataDir,
		MCPURL:  "http://127.0.0.1:44199/mcp",
		ExecTokenResolver: func(convID string) string {
			if convID != "" {
				return rawSecret
			}
			return ""
		},
		Options: map[string]any{"transport": tr},
	})
	if err != nil {
		t.Fatalf("Open err = %v", err)
	}
	drv := drvRaw.(*Driver)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	s1, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{AgentName: "nexum-worker"})
	if err != nil {
		t.Fatalf("StartCascade s1 err = %v", err)
	}
	s2, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{AgentName: "nexum-verifier"})
	if err != nil {
		t.Fatalf("StartCascade s2 err = %v", err)
	}

	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: s1, Prompt: "go", Swarm: true}); err != nil {
		t.Fatalf("SendUserCascadeMessage s1 err = %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, s1, true); err != nil {
		t.Fatalf("Wait s1 err = %v", err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: s2, Prompt: "check"}); err != nil {
		t.Fatalf("SendUserCascadeMessage s2 err = %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, s2, true); err != nil {
		t.Fatalf("Wait s2 err = %v", err)
	}

	if seenDirPerm != 0o700 || seenMCPPerm != 0o600 || seenSettingsPerm != 0o600 {
		t.Fatalf("unexpected perms dir=%v mcp=%v settings=%v", seenDirPerm, seenMCPPerm, seenSettingsPerm)
	}
	if bytes.Contains(seenMCPJSON, []byte(rawSecret)) {
		t.Fatalf("raw secret leaked into mcp.json: %s", seenMCPJSON)
	}
	var mcpDoc struct {
		MCPServers map[string]struct {
			Type    string            `json:"type"`
			URL     string            `json:"url"`
			Headers map[string]string `json:"headers"`
		} `json:"mcpServers"`
	}
	if err := json.Unmarshal(seenMCPJSON, &mcpDoc); err != nil {
		t.Fatalf("invalid mcp.json %q: %v", seenMCPJSON, err)
	}
	srv, ok := mcpDoc.MCPServers["nectere"]
	if !ok || srv.Type != "http" || srv.URL != "http://127.0.0.1:44199/mcp" || srv.Headers["Authorization"] != "Bearer ${NECTERE_EXEC_TOKEN}" {
		t.Fatalf("unexpected mcp.json nectere entry: %+v", mcpDoc)
	}
	var settingsDoc map[string]any
	if err := json.Unmarshal(seenSettingsJSON, &settingsDoc); err != nil || settingsDoc["disableAllHooks"] != true {
		t.Fatalf("unexpected settings.json: %s (err=%v)", seenSettingsJSON, err)
	}
	// ~/.claude must remain completely untouched.
	if _, err := os.Stat(filepath.Join(home, ".claude")); !os.IsNotExist(err) {
		t.Fatalf("expected ~/.claude to stay untouched, stat err=%v", err)
	}

	tr.mu.Lock()
	s1Dir := tr.turnReqs[0].ConfigDir
	s2Dir := tr.turnReqs[1].ConfigDir
	tr.mu.Unlock()

	if err := drv.CancelCascadeInvocation(ctx, s1, true); err != nil {
		t.Fatalf("CancelCascadeInvocation(s1, true) err = %v", err)
	}
	if _, err := os.Stat(s1Dir); !os.IsNotExist(err) {
		t.Fatalf("expected s1 dir %q removed on cancel, err=%v", s1Dir, err)
	}
	if err := drv.Close(); err != nil {
		t.Fatalf("Close err = %v", err)
	}
	if _, err := os.Stat(s2Dir); !os.IsNotExist(err) {
		t.Fatalf("expected s2 dir %q removed on Close, err=%v", s2Dir, err)
	}

	// Symlink guard tests: refuse symlinked claude-workers dir and symlinked mcp.json/settings.json.
	symData := t.TempDir()
	symDrv := New(&mockTransport{}, WithConfig(harness.Config{DataDir: symData, MCPURL: "http://127.0.0.1:44199/mcp"}))
	defer func() { _ = symDrv.Close() }()
	realTarget := t.TempDir()
	if err := os.Symlink(realTarget, filepath.Join(symData, "claude-workers")); err == nil {
		if _, err := symDrv.prepareWorkerConfigDir("c-sym", "tok", symDrv.cfg.MCPURL, false, false); err == nil {
			t.Fatal("expected symlink claude-workers root rejection")
		}
	}

	fileSymData := t.TempDir()
	fileSymDrv := New(&mockTransport{}, WithConfig(harness.Config{DataDir: fileSymData, MCPURL: "http://127.0.0.1:44199/mcp"}))
	defer func() { _ = fileSymDrv.Close() }()
	wDir := filepath.Join(fileSymData, "claude-workers", "c-filesym")
	if err := os.MkdirAll(wDir, 0o700); err != nil {
		t.Fatal(err)
	}
	decoy := filepath.Join(t.TempDir(), "decoy.json")
	_ = os.WriteFile(decoy, []byte("{}"), 0o600)
	if err := os.Symlink(decoy, filepath.Join(wDir, "mcp.json")); err == nil {
		if _, err := fileSymDrv.prepareWorkerConfigDir("c-filesym", "tok", fileSymDrv.cfg.MCPURL, false, false); err == nil {
			t.Fatal("expected symlink mcp.json rejection")
		}
	}
}

func TestStreamParserUnboundedDedupUsageMCPInitFailAndRateLimit(t *testing.T) {
	// 1. Unbounded NDJSON lines (> 256 KiB) + stream_event pre-tool delta dedup
	// (Defect 2 regression) + tool_use/tool_result + cache_read/cache_creation usage.
	hugeText := strings.Repeat("A", 260*1024)
	ndjsonLines := []string{
		`{"type":"system","subtype":"init","session_id":"cli-reconciled-uuid","model":"claude-opus-4-6","mcp_servers":[{"name":"nectere","status":"connected"}]}`,
		`{"type":"rate_limit_event","rate_limit_info":{"status":"allowed","rateLimitType":"five_hour"}}`,
		`{"type":"stream_event","event":{"type":"message_start","message":{"id":"msg_pre_1","role":"assistant","model":"claude-opus-4-6"}}}`,
		`{"type":"stream_event","event":{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}}`,
		`{"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"Thinking deeply."}}}`,
		`{"type":"stream_event","event":{"type":"content_block_stop","index":0}}`,
		`{"type":"stream_event","event":{"type":"content_block_start","index":1,"content_block":{"type":"text","text":""}}}`,
		`{"type":"stream_event","event":{"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"Let me "}}}`,
		`{"type":"stream_event","event":{"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"check files."}}}`,
		`{"type":"stream_event","event":{"type":"content_block_stop","index":1}}`,
		// tool_use arrives via stream_event BEFORE consolidated assistant message!
		`{"type":"stream_event","event":{"type":"content_block_start","index":2,"content_block":{"type":"tool_use","id":"toolu_01","name":"Read","input":{}}}}`,
		`{"type":"stream_event","event":{"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"{\"file_path\":\"a.go\"}"}}}`,
		`{"type":"stream_event","event":{"type":"content_block_stop","index":2}}`,
		`{"type":"stream_event","event":{"type":"message_stop"}}`,
		// Consolidated assistant arrives AFTER tool_call with same msg_pre_1 ID: must NOT duplicate!
		`{"type":"assistant","session_id":"cli-reconciled-uuid","message":{"id":"msg_pre_1","role":"assistant","content":[{"type":"thinking","thinking":"Thinking deeply."},{"type":"text","text":"Let me check files."},{"type":"tool_use","id":"toolu_01","name":"Read","input":{"file_path":"a.go"}}]}}`,
		// Repeated consolidated text block for same msg_pre_1 must also NOT duplicate!
		`{"type":"assistant","session_id":"cli-reconciled-uuid","message":{"id":"msg_pre_1","role":"assistant","content":[{"type":"text","text":"Let me check files."}]}}`,
		// Tool result comes in a type=user block.
		`{"type":"user","session_id":"cli-reconciled-uuid","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_01","content":"package main"}]}}`,
		// Post-tool unbounded large line (>256 KiB).
		fmt.Sprintf(`{"type":"stream_event","event":{"type":"message_start","message":{"id":"msg_post_2","role":"assistant"}}}`),
		fmt.Sprintf(`{"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":%q}}}`, hugeText),
		fmt.Sprintf(`{"type":"assistant","session_id":"cli-reconciled-uuid","message":{"id":"msg_post_2","role":"assistant","content":[{"type":"text","text":%q}]}}`, hugeText),
		`{"type":"result","subtype":"success","is_error":false,"result":"done","num_turns":2,"usage":{"input_tokens":150,"cache_read_input_tokens":40,"cache_creation_input_tokens":25,"output_tokens":60}}`,
	}

	parser := newClaudeStreamParser()
	var parsedEvents []TurnEvent
	reader := bufio.NewReaderSize(strings.NewReader(strings.Join(ndjsonLines, "\n")+"\n"), 64*1024)
	for {
		line, err := reader.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			parsedEvents = append(parsedEvents, parser.parseLine(trimmed)...)
		}
		if err != nil {
			break
		}
	}

	tr := &mockTransport{}
	turnCall := 0
	tr.turnHandler = func(req TurnRequest) (TurnStream, error) {
		turnCall++
		if turnCall == 1 {
			return newMockTurnStream(parsedEvents...), nil
		}
		return newMockTurnStream(TurnEvent{Type: "result", Text: "resumed ok"}), nil
	}

	drv := New(tr, WithConfig(harness.Config{DataDir: t.TempDir()}))
	defer func() { _ = drv.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	sid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{})
	if err != nil {
		t.Fatalf("StartCascade err = %v", err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: sid, Prompt: "inspect"}); err != nil {
		t.Fatalf("SendUserCascadeMessage(1) err = %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, sid, true); err != nil {
		t.Fatalf("Wait(1) err = %v", err)
	}

	tx, err := drv.GetTranscript(ctx, sid)
	if err != nil {
		t.Fatalf("GetTranscript err = %v", err)
	}
	// Expected: [0] user("inspect"), [1] msg_pre_1:think, [2] msg_pre_1("Let me check files."), [3] toolu_01(Read), [4] msg_post_2(hugeText).
	if len(tx.Items) != 5 {
		t.Fatalf("expected 5 deduped transcript items, got %d: %+v", len(tx.Items), tx.Items)
	}
	if tx.Items[1].Kind != "thinking" || tx.Items[1].Text != "Thinking deeply." || tx.Items[1].Status != "completed" {
		t.Fatalf("thinking item mismatch: %+v", tx.Items[1])
	}
	if tx.Items[2].ID != "msg_pre_1" || tx.Items[2].Text != "Let me check files." || tx.Items[2].Status != "completed" {
		t.Fatalf("pre-tool item mismatch: %+v", tx.Items[2])
	}
	if tx.Items[3].ID != "toolu_01" || tx.Items[3].ToolName != "Read" || tx.Items[3].Status != "completed" ||
		!strings.Contains(tx.Items[3].Text, "a.go") || !strings.Contains(tx.Items[3].Text, "package main") {
		t.Fatalf("tool item mismatch: %+v", tx.Items[3])
	}
	if tx.Items[4].ID != "msg_post_2" || len(tx.Items[4].Text) != len(hugeText) {
		t.Fatalf("post-tool huge item mismatch: id=%q len=%d want=%d", tx.Items[4].ID, len(tx.Items[4].Text), len(hugeText))
	}

	usage, err := drv.GetCascadeTokenUsage(ctx, sid)
	if err != nil || usage.InputTokens != 150 || usage.CacheReadTokens != 40 || usage.CacheWriteTokens != 25 || usage.OutputTokens != 60 || usage.ModelCalls != 2 {
		t.Fatalf("GetCascadeTokenUsage = %+v err=%v", usage, err)
	}

	// Reconciled cliSessionID must be used on Turn 2 --resume.
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: sid, Prompt: "next"}); err != nil {
		t.Fatalf("SendUserCascadeMessage(2) err = %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, sid, true); err != nil {
		t.Fatalf("Wait(2) err = %v", err)
	}
	tr.mu.Lock()
	turn2Req := tr.turnReqs[1]
	tr.mu.Unlock()
	if !turn2Req.Resume || turn2Req.SessionID != "cli-reconciled-uuid" {
		t.Fatalf("expected Turn 2 Resume=true with reconciled SessionID cli-reconciled-uuid, got %+v", turn2Req)
	}

	// 2. Fail fast if system/init reports nectere mcp_server failed.
	mcpFailEvents := newClaudeStreamParser().parseLine([]byte(`{"type":"system","subtype":"init","session_id":"mcp-fail-sid","mcp_servers":[{"name":"nectere","status":"failed"}]}`))
	mcpHangStream := &mockTurnStream{
		ch:    make(chan TurnEvent, 2),
		errCh: make(chan error, 1),
	}
	mcpHangStream.ch <- mcpFailEvents[0]
	// Intentionally leave mcpHangStream.ch open to prove fail-fast cancels and closes it immediately!
	tr.turnHandler = func(TurnRequest) (TurnStream, error) { return mcpHangStream, nil }

	sMCP, _ := drv.StartCascade(ctx, lsclient.StartCascadeParams{})
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: sMCP, Prompt: "hi"}); err != nil {
		t.Fatalf("SendUserCascadeMessage(mcpFail) err = %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, sMCP, true); err != nil {
		t.Fatalf("Wait(mcpFail) err = %v", err)
	}
	mcpSnap, err := drv.GetCascadeTrajectory(ctx, sMCP)
	if err != nil || !strings.Contains(mcpSnap.LastError, "nectere") || !strings.Contains(mcpSnap.LastError, "failed") {
		t.Fatalf("expected nectere MCP fail-fast error, got %+v err=%v", mcpSnap, err)
	}

	// 3. Rate-limit ordering & data race check (Defect 1 regression):
	// SetOnRateLimit callback and InvalidateModelsCache MUST have completed BEFORE
	// WaitForConversationFullyIdle(ctx, id, true) returns!
	_, _ = drv.GetModels(ctx) // seed models cache
	prevListCalls := tr.listCalls.Load()

	var rlHookCalled atomic.Bool
	var rlHookStatus atomic.Int32
	drv.SetOnRateLimit(func(_ string, status int) {
		rlHookStatus.Store(int32(status))
		rlHookCalled.Store(true)
	})

	rlEvents := newClaudeStreamParser().parseLine([]byte(`{"type":"rate_limit_event","rate_limit_info":{"status":"rejected","rateLimitType":"five_hour"}}`))
	// Leave stream open for 50ms after rate_limit_event so WaitForConversationFullyIdle(..., true) wakes strictly on st.lastError!
	rlStream := &mockTurnStream{
		ch:    make(chan TurnEvent, 2),
		errCh: make(chan error, 1),
	}
	rlStream.ch <- rlEvents[0]
	go func() {
		time.Sleep(50 * time.Millisecond)
		close(rlStream.ch)
	}()
	tr.turnHandler = func(TurnRequest) (TurnStream, error) { return rlStream, nil }

	sRL, _ := drv.StartCascade(ctx, lsclient.StartCascadeParams{})
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: sRL, Prompt: "hi"}); err != nil {
		t.Fatalf("SendUserCascadeMessage(rl) err = %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, sRL, true); err != nil {
		t.Fatalf("Wait(rl) err = %v", err)
	}
	if !rlHookCalled.Load() || rlHookStatus.Load() != 429 {
		t.Fatalf("expected rate-limit hook completed BEFORE Wait returned; called=%v status=%d", rlHookCalled.Load(), rlHookStatus.Load())
	}
	if _, err := drv.GetModels(ctx); err != nil || tr.listCalls.Load() != prevListCalls+1 {
		t.Fatalf("expected models cache invalidated BEFORE Wait returned: calls=%d->%d err=%v", prevListCalls, tr.listCalls.Load(), err)
	}

	// Verify RateLimitError unwraps to canonical lsclient 429 sentinel.
	wrapped429 := &RateLimitError{Method: "stream", Code: 429, Message: "rate limit"}
	if !lsclient.IsRateLimitErr(wrapped429) {
		t.Fatal("expected lsclient.IsRateLimitErr(RateLimitError) == true")
	}
}

func TestSessions_UUIDv4ForkCascadeAndTurnSerialization(t *testing.T) {
	tr := &mockTransport{}
	turn1Entered := make(chan struct{})
	turn1Release := make(chan struct{})
	var turnCount atomic.Int32
	var parent1InFlight atomic.Bool
	var concurrentTurnOverlap atomic.Bool

	tr.turnHandler = func(req TurnRequest) (TurnStream, error) {
		idx := turnCount.Add(1)
		if strings.HasPrefix(req.Prompt, "parent-t1") {
			parent1InFlight.Store(true)
			s := &mockTurnStream{
				ch:    make(chan TurnEvent, 4),
				errCh: make(chan error, 1),
			}
			go func() {
				close(turn1Entered)
				<-turn1Release
				s.ch <- TurnEvent{Type: "system", Subtype: "init", SessionID: req.SessionID}
				s.ch <- TurnEvent{Type: "assistant", ItemID: fmt.Sprintf("m-%d", idx), Text: "reply-" + req.Prompt}
				s.ch <- TurnEvent{Type: "result", Text: "reply-" + req.Prompt}
				parent1InFlight.Store(false)
				close(s.ch)
			}()
			return s, nil
		}
		if strings.HasPrefix(req.Prompt, "parent-t2") && parent1InFlight.Load() {
			concurrentTurnOverlap.Store(true)
		}
		return newMockTurnStream(
			TurnEvent{Type: "system", Subtype: "init", SessionID: req.SessionID},
			TurnEvent{Type: "assistant", ItemID: fmt.Sprintf("m-%d", idx), Text: "reply-" + req.Prompt},
			TurnEvent{Type: "result", Text: "reply-" + req.Prompt},
		), nil
	}

	drv := New(tr, WithConfig(harness.Config{DataDir: t.TempDir()}))
	defer func() { _ = drv.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	parentID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		RequestedModel: "sonnet:high",
		WorkspaceURIs:  []string{"file:///tmp/ws-parent"},
	})
	if err != nil {
		t.Fatalf("StartCascade err = %v", err)
	}
	if !uuidV4RE.MatchString(parentID) {
		t.Fatalf("parentID %q is not a valid UUIDv4", parentID)
	}
	otherID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{})
	if err != nil {
		t.Fatalf("StartCascade(other) err = %v", err)
	}

	// Launch parent turn 1, wait until pumpTurnStream is blocked on turn1Release,
	// then concurrently launch parent turn 2 (must serialize) and other session (must NOT block).
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: parentID, Prompt: "parent-t1"}); err != nil {
		t.Fatalf("Send parent-t1 err = %v", err)
	}
	<-turn1Entered

	turn2Done := make(chan error, 1)
	go func() {
		turn2Done <- drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: parentID, Prompt: "parent-t2"})
	}()

	// Different session must execute without waiting on parentID's serialized turn.
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: otherID, Prompt: "other-t1"}); err != nil {
		t.Fatalf("Send other-t1 err = %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, otherID, true); err != nil {
		t.Fatalf("Wait other-t1 err = %v", err)
	}

	// Verify parent-t2 has NOT started while parent-t1 is active.
	time.Sleep(30 * time.Millisecond)
	tr.mu.Lock()
	numStarted := len(tr.turnReqs)
	tr.mu.Unlock()
	if numStarted != 2 {
		t.Fatalf("expected only parent-t1 and other-t1 started while parent-t1 active; started=%d", numStarted)
	}

	close(turn1Release)
	if err := <-turn2Done; err != nil {
		t.Fatalf("Send parent-t2 err = %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, parentID, true); err != nil {
		t.Fatalf("Wait parent err = %v", err)
	}
	if concurrentTurnOverlap.Load() {
		t.Fatal("detected concurrent StartTurn overlap on serialized session")
	}

	tr.mu.Lock()
	req1, req2 := tr.turnReqs[0], tr.turnReqs[2]
	tr.mu.Unlock()
	if req1.Resume || req1.Model != "sonnet" || req1.Effort != "high" {
		t.Fatalf("unexpected Turn 1 req: %+v", req1)
	}
	if !req2.Resume || req2.SessionID != parentID {
		t.Fatalf("expected Turn 2 Resume=true with parentID, got %+v", req2)
	}

	// ForkCascade -> Turn 1 forks (--resume parent --fork-session --session-id child), Turn 2 resumes child.
	childID, err := drv.ForkCascade(ctx, parentID, lsclient.StartCascadeParams{})
	if err != nil {
		t.Fatalf("ForkCascade err = %v", err)
	}
	if !uuidV4RE.MatchString(childID) || childID == parentID {
		t.Fatalf("childID %q invalid or equal to parent %q", childID, parentID)
	}
	trajs, err := drv.GetAllCascadeTrajectoriesFresh(ctx)
	if err != nil || trajs[childID].ParentConversationID != parentID || trajs[childID].RootConversationID != parentID {
		t.Fatalf("child trajectory lineage = %+v err=%v", trajs[childID], err)
	}

	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: childID, Prompt: "child-t1"}); err != nil {
		t.Fatalf("Send child-t1 err = %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, childID, true); err != nil {
		t.Fatalf("Wait child-t1 err = %v", err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: childID, Prompt: "child-t2"}); err != nil {
		t.Fatalf("Send child-t2 err = %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, childID, true); err != nil {
		t.Fatalf("Wait child-t2 err = %v", err)
	}

	tr.mu.Lock()
	cReq1, cReq2 := tr.turnReqs[3], tr.turnReqs[4]
	tr.mu.Unlock()
	if cReq1.ForkFromID != parentID || cReq1.SessionID != childID || cReq1.Resume {
		t.Fatalf("unexpected fork Turn 1 req: %+v", cReq1)
	}
	if !cReq2.Resume || cReq2.ForkFromID != "" || cReq2.SessionID != childID {
		t.Fatalf("unexpected fork Turn 2 req: %+v", cReq2)
	}
}

func TestDiskTranscriptFallbackAndSymlinkGuards(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	claudeCfgDir := t.TempDir()

	// 1. ~/.claude/projects/<slug>/<id>.jsonl fallback.
	homeProjDir := filepath.Join(home, ".claude", "projects", "my-repo")
	if err := os.MkdirAll(homeProjDir, 0o700); err != nil {
		t.Fatal(err)
	}
	homeDiskPath := filepath.Join(homeProjDir, "sess-home-1.jsonl")
	jsonl := strings.Join([]string{
		`{"type":"user","message":{"role":"user","content":[{"type":"text","text":"prompt one"}]}}`,
		`{"type":"assistant","message":{"id":"m1","role":"assistant","content":[{"type":"text","text":"reply one"}]}}`,
		`{"type":"assistant","message":{"id":"m2","role":"assistant","content":[{"type":"text","text":"reply two"}]}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(homeDiskPath, []byte(jsonl), 0o600); err != nil {
		t.Fatal(err)
	}

	// 2. $CLAUDE_CONFIG_DIR/projects/<slug>/<id>.jsonl fallback.
	cfgProjDir := filepath.Join(claudeCfgDir, "projects", "cfg-repo")
	if err := os.MkdirAll(cfgProjDir, 0o700); err != nil {
		t.Fatal(err)
	}
	cfgDiskPath := filepath.Join(cfgProjDir, "sess-cfg-1.jsonl")
	if err := os.WriteFile(cfgDiskPath, []byte(`{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"from config dir"}]}}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	drv := New(&mockTransport{}, WithConfig(harness.Config{
		ExtraEnv: map[string]string{"CLAUDE_CONFIG_DIR": claudeCfgDir},
	}))
	defer func() { _ = drv.Close() }()

	trHome, err := drv.GetTranscript(context.Background(), "sess-home-1")
	if err != nil || trHome.Driver != harness.HostClaude || len(trHome.Items) != 3 {
		t.Fatalf("GetTranscript ~/.claude = %+v err=%v", trHome, err)
	}
	if trHome.Items[0].Role != "user" || trHome.Items[0].Text != "prompt one" || trHome.Items[2].Text != "reply two" {
		t.Fatalf("unexpected Claude JSONL items: %+v", trHome.Items)
	}
	tail, err := drv.GetTranscriptTail(context.Background(), "sess-home-1", 1)
	if err != nil || len(tail.Items) != 1 || tail.Items[0].Text != "reply two" {
		t.Fatalf("GetTranscriptTail(1) = %+v err=%v", tail, err)
	}

	trCfg, err := drv.GetTranscript(context.Background(), "sess-cfg-1")
	if err != nil || len(trCfg.Items) != 1 || trCfg.Items[0].Text != "from config dir" {
		t.Fatalf("GetTranscript CLAUDE_CONFIG_DIR = %+v err=%v", trCfg, err)
	}

	for _, bad := range []string{"", " ", ".", "..", "../etc", "a/b"} {
		if _, err := drv.GetTranscript(context.Background(), bad); err == nil {
			t.Fatalf("expected error for invalid conversation ID %q", bad)
		}
	}

	symPath := filepath.Join(homeProjDir, "sess-sym-1.jsonl")
	if err := os.Symlink(homeDiskPath, symPath); err == nil {
		if _, err := drv.GetTranscript(context.Background(), "sess-sym-1"); err == nil {
			t.Fatal("expected symlink transcript rejection")
		}
	}

	// 3. Symlinked project subdir must also be skipped/refused.
	extDir := t.TempDir()
	_ = os.WriteFile(filepath.Join(extDir, "sess-symdir-1.jsonl"), []byte(`{"type":"assistant","message":{"role":"assistant","content":"leak"}}`+"\n"), 0o600)
	if err := os.Symlink(extDir, filepath.Join(home, ".claude", "projects", "sym-repo")); err == nil {
		if _, err := drv.GetTranscript(context.Background(), "sess-symdir-1"); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected symlinked project dir to be ignored, got err=%v", err)
		}
	}

	// 4. Multi-chunk (> 64 KiB) JSONL tail scan via ReadTranscriptTailFile.
	pad := strings.Repeat("x", 10*1024)
	var bigBuf strings.Builder
	for i := 1; i <= 10; i++ {
		fmt.Fprintf(&bigBuf, `{"id":"msg-%02d","type":"assistant","message":{"id":"msg-%02d","role":"assistant","content":[{"type":"text","text":"chunk-%02d-%s"}]}}`+"\n", i, i, i, pad)
	}
	if err := os.WriteFile(filepath.Join(homeProjDir, "sess-big-1.jsonl"), []byte(bigBuf.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	bigTail, err := drv.GetTranscriptTail(context.Background(), "sess-big-1", 2)
	if err != nil || len(bigTail.Items) != 2 || bigTail.Items[0].ID != "msg-09" || bigTail.Items[1].ID != "msg-10" {
		t.Fatalf("multi-chunk GetTranscriptTail = %+v err=%v", bigTail, err)
	}
}

func TestCLISubprocess_FakeClaudeFlagsEnvStdinRateLimitAndProcessGroupCancel(t *testing.T) {
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "must-strip-csrf")
	t.Setenv("ANTIGRAVITY_SIDECAR_UI_TOKEN", "must-strip-ui")
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "127.0.0.1:9999")
	t.Setenv("NECTERE_RUNTIME_FILE", "/tmp/rt.json")
	t.Setenv("ANTIGRAVITY_DAG_RUNTIME_FILE", "/tmp/dag.json")
	t.Setenv("CLAUDECODE", "1")
	t.Setenv("CLAUDE_CODE_ENTRYPOINT", "cli")
	t.Setenv("CLAUDE_CODE_SSE_PORT", "12345")
	t.Setenv("CLAUDE_CODE_SESSION_ID", "parent-claude-sess")
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:3128")

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dataDir := t.TempDir()
	wsDir := t.TempDir()

	// 1. Verify worker (yolo), verifier (scoped tools), stdin prompt, env hygiene, and fork.
	drvRaw, err := harness.Open(context.Background(), harness.Config{
		Host:           harness.HostClaude,
		DataDir:        dataDir,
		WorkspaceDir:   wsDir,
		MCPURL:         "http://127.0.0.1:44200/mcp",
		ApprovalPolicy: "yolo",
		ExtraEnv: map[string]string{
			"GO_WANT_CLAUDE_HELPER_PROCESS": "1",
			"CUSTOM_CLAUDE_TAG":             "subproc-ok",
		},
		ExecTokenResolver: func(convID string) string {
			return "nexexec1." + convID + ".sig"
		},
		Options: map[string]any{
			"claude_bin": exe,
		},
	})
	if err != nil {
		t.Fatalf("Open(Claude) err = %v", err)
	}
	drv := drvRaw.(*Driver)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Seed models cache so we can verify 429 invalidation below.
	_, _ = drv.GetModels(ctx)

	sid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		AgentName:      "nexum-worker",
		RequestedModel: "opus",
	})
	if err != nil {
		t.Fatalf("StartCascade err = %v", err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: sid,
		Prompt:    "stdin-worker-payload",
	}); err != nil {
		t.Fatalf("SendUserCascadeMessage(worker) err = %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, sid, true); err != nil {
		t.Fatalf("Wait(worker) err = %v", err)
	}
	snap, err := drv.GetCascadeTrajectory(ctx, sid)
	if err != nil || !strings.Contains(snap.LastReply, "worker-ok:stdin-worker-payload") {
		t.Fatalf("worker trajectory = %+v err=%v", snap, err)
	}
	usage, err := drv.GetCascadeTokenUsage(ctx, sid)
	if err != nil || usage.InputTokens != 50 || usage.CacheReadTokens != 12 || usage.CacheWriteTokens != 8 || usage.OutputTokens != 20 {
		t.Fatalf("worker usage = %+v err=%v", usage, err)
	}

	// Read-only verifier must get --permission-mode dontAsk with --disallowedTools Bash,Edit,Write,NotebookEdit and the nectere allow-list even with policy=yolo!
	verID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		AgentName:      "nexum-verifier",
		RequestedModel: "sonnet",
	})
	if err != nil {
		t.Fatalf("StartCascade(verifier) err = %v", err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: verID,
		Prompt:    "stdin-audit-payload",
	}); err != nil {
		t.Fatalf("SendUserCascadeMessage(verifier) err = %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, verID, true); err != nil {
		t.Fatalf("Wait(verifier) err = %v", err)
	}
	vSnap, err := drv.GetCascadeTrajectory(ctx, verID)
	if err != nil || !strings.Contains(vSnap.LastReply, "plan-ok:stdin-audit-payload") {
		t.Fatalf("verifier trajectory = %+v err=%v", vSnap, err)
	}

	// Forked session turn verifies --resume <parent> --fork-session --session-id <child>.
	forkID, err := drv.ForkCascade(ctx, sid, lsclient.StartCascadeParams{AgentName: "nexum-worker"})
	if err != nil {
		t.Fatalf("ForkCascade err = %v", err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: forkID,
		Prompt:    "stdin-fork-payload",
	}); err != nil {
		t.Fatalf("SendUserCascadeMessage(fork) err = %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, forkID, true); err != nil {
		t.Fatalf("Wait(fork) err = %v", err)
	}
	fSnap, err := drv.GetCascadeTrajectory(ctx, forkID)
	if err != nil || !strings.Contains(fSnap.LastReply, "fork-ok:stdin-fork-payload") {
		t.Fatalf("fork trajectory = %+v err=%v", fSnap, err)
	}
	_ = drv.Close()

	// 2. Subprocess exit-429 rate-limit test with atomic.Bool (Defect 1 regression).
	var subproc429Hook atomic.Bool
	rlTr := NewCLITransport(CLIConfig{
		Binary:  exe,
		WorkDir: wsDir,
		ExtraEnv: map[string]string{
			"GO_WANT_CLAUDE_HELPER_PROCESS": "1",
			"CUSTOM_CLAUDE_TAG":             "subproc-ok",
			"CLAUDE_TEST_429":               "1",
		},
		ShutdownGrace: 150 * time.Millisecond,
	})
	rlDrv := New(rlTr, WithConfig(harness.Config{
		DataDir:      dataDir,
		WorkspaceDir: wsDir,
		MCPURL:       "http://127.0.0.1:44200/mcp",
		ExecTokenResolver: func(convID string) string {
			return "nexexec1." + convID + ".sig"
		},
	}))
	defer func() { _ = rlDrv.Close() }()

	_, _ = rlDrv.GetModels(ctx)
	rlDrv.SetOnRateLimit(func(path string, status int) {
		if status == 429 && path != "" {
			subproc429Hook.Store(true)
		}
	})
	s429, _ := rlDrv.StartCascade(ctx, lsclient.StartCascadeParams{})
	if err := rlDrv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: s429, Prompt: "trigger-429"}); err != nil {
		t.Fatalf("SendUserCascadeMessage(subproc429) err = %v", err)
	}
	if _, err := rlDrv.WaitForConversationFullyIdle(ctx, s429, true); err != nil {
		t.Fatalf("Wait(subproc429) err = %v", err)
	}
	if !subproc429Hook.Load() {
		t.Fatal("expected subproc429Hook to be true immediately after WaitForConversationFullyIdle(..., true)")
	}
	rlDrv.modelsMu.Lock()
	stale := rlDrv.modelsStale
	rlDrv.modelsMu.Unlock()
	if !stale {
		t.Fatal("expected modelsStale=true immediately after WaitForConversationFullyIdle(..., true)")
	}

	// 3. Verify Setpgid:true SIGTERM -> grace -> SIGKILL cancellation.
	pidFile := filepath.Join(t.TempDir(), "child.pid")
	hangTr := NewCLITransport(CLIConfig{
		Binary:  exe,
		WorkDir: wsDir,
		ExtraEnv: map[string]string{
			"GO_WANT_CLAUDE_HELPER_PROCESS": "1",
			"CUSTOM_CLAUDE_TAG":             "subproc-ok",
			"CLAUDE_TEST_TRAP_SIGTERM":      "1",
			"CLAUDE_TEST_CHILD_PID_FILE":    pidFile,
		},
		ShutdownGrace: 150 * time.Millisecond,
	})
	hangDrv := New(hangTr, WithConfig(harness.Config{
		DataDir:      dataDir,
		WorkspaceDir: wsDir,
		ExecTokenResolver: func(convID string) string {
			return "nexexec1." + convID + ".sig"
		},
	}))
	defer func() { _ = hangDrv.Close() }()

	if err := hangDrv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: "claude-hang-1",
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

	if err := hangDrv.CancelCascadeInvocation(ctx, "claude-hang-1", true); err != nil {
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

func TestMain(m *testing.M) {
	if os.Getenv("GO_WANT_CLAUDE_HELPER_PROCESS") == "1" {
		runHelperClaude()
		return
	}
	os.Exit(m.Run())
}

func runHelperClaude() {
	for _, secretKey := range []string{
		"ANTIGRAVITY_CSRF_TOKEN",
		"ANTIGRAVITY_SIDECAR_UI_TOKEN",
		"ANTIGRAVITY_LS_ADDRESS",
		"NECTERE_RUNTIME_FILE",
		"ANTIGRAVITY_DAG_RUNTIME_FILE",
		"CLAUDECODE",
		"CLAUDE_CODE_ENTRYPOINT",
		"CLAUDE_CODE_SSE_PORT",
		"CLAUDE_CODE_SESSION_ID",
	} {
		if os.Getenv(secretKey) != "" {
			fmt.Fprintf(os.Stderr, "leaked env %s\n", secretKey)
			os.Exit(2)
		}
	}
	if os.Getenv("CUSTOM_CLAUDE_TAG") != "subproc-ok" {
		fmt.Fprintf(os.Stderr, "missing CUSTOM_CLAUDE_TAG\n")
		os.Exit(3)
	}
	if os.Getenv("NECTERE_WORKER_BEARER") != "1" || os.Getenv("NECTERE_EXEC_TOKEN") == "" {
		fmt.Fprintf(os.Stderr, "missing worker bearer auth env\n")
		os.Exit(7)
	}

	if os.Getenv("CLAUDE_TEST_TRAP_SIGTERM") == "1" {
		pgid, _ := syscall.Getpgid(0)
		if pgid != os.Getpid() {
			fmt.Fprintf(os.Stderr, "expected Setpgid pgid==pid (%d != %d)\n", pgid, os.Getpid())
			os.Exit(8)
		}
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGTERM)
		if pidFile := os.Getenv("CLAUDE_TEST_CHILD_PID_FILE"); pidFile != "" {
			_ = os.WriteFile(pidFile, []byte(strconv.Itoa(os.Getpid())), 0o600)
		}
		select {}
	}

	if os.Getenv("CLAUDE_TEST_429") == "1" {
		fmt.Fprintln(os.Stderr, "API Error: 429 rate_limit_error too many requests")
		os.Exit(1)
	}

	args := os.Args[1:]
	for _, req := range []string{"-p", "--output-format", "stream-json", "--verbose", "--include-partial-messages", "--mcp-config", "--strict-mcp-config", "--settings"} {
		if !slices.Contains(args, req) {
			fmt.Fprintf(os.Stderr, "missing required CLI flag %s in %v\n", req, args)
			os.Exit(4)
		}
	}
	if os.Getenv("HTTP_PROXY") == "" {
		fmt.Fprintf(os.Stderr, "HTTP_PROXY was unexpectedly stripped\n")
		os.Exit(9)
	}

	stdinBytes, _ := io.ReadAll(os.Stdin)
	stdinPrompt := strings.TrimSpace(string(stdinBytes))
	if stdinPrompt == "" {
		fmt.Fprintf(os.Stderr, "expected prompt via stdin\n")
		os.Exit(10)
	}

	permIdx := slices.Index(args, "--permission-mode")
	if permIdx < 0 || permIdx+1 >= len(args) {
		fmt.Fprintf(os.Stderr, "missing --permission-mode in %v\n", args)
		os.Exit(5)
	}
	permMode := args[permIdx+1]

	var prefix string
	switch permMode {
	case "dontAsk":
		dIdx := slices.Index(args, "--disallowedTools")
		if dIdx < 0 || dIdx+1 >= len(args) || args[dIdx+1] != "Bash,Edit,Write,NotebookEdit" {
			fmt.Fprintf(os.Stderr, "read-only mode missing --disallowedTools Bash,Edit,Write,NotebookEdit: %v\n", args)
			os.Exit(6)
		}
		// Read-only workers must still be able to call the nectere MCP tools to
		// report; plan mode blocks them even when allow-listed.
		aIdx := slices.Index(args, "--allowedTools")
		if aIdx < 0 || aIdx+1 >= len(args) || args[aIdx+1] != readOnlyAllowedTools {
			fmt.Fprintf(os.Stderr, "read-only mode missing scoped reporting tools: %v\n", args)
			os.Exit(7)
		}
		prefix = "plan-ok:"
	case "bypassPermissions":
		if slices.Contains(args, "--fork-session") {
			if !slices.Contains(args, "--resume") || !slices.Contains(args, "--session-id") {
				fmt.Fprintf(os.Stderr, "fork missing --resume/--session-id: %v\n", args)
				os.Exit(11)
			}
			prefix = "fork-ok:"
		} else {
			prefix = "worker-ok:"
		}
	default:
		fmt.Fprintf(os.Stderr, "unexpected permission mode %q in %v\n", permMode, args)
		os.Exit(12)
	}

	reply := prefix + stdinPrompt
	sid := ""
	if idx := slices.Index(args, "--session-id"); idx >= 0 && idx+1 < len(args) {
		sid = args[idx+1]
	}

	emit := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = os.Stdout.Write(append(b, '\n'))
	}
	emit(map[string]any{
		"type":       "system",
		"subtype":    "init",
		"session_id": sid,
		"mcp_servers": []map[string]any{
			{"name": "nectere", "status": "connected"},
		},
	})
	emit(map[string]any{
		"type": "stream_event",
		"event": map[string]any{
			"type":    "message_start",
			"message": map[string]any{"id": "msg_sub_1", "role": "assistant"},
		},
	})
	emit(map[string]any{
		"type": "stream_event",
		"event": map[string]any{
			"type":  "content_block_delta",
			"index": 0,
			"delta": map[string]any{"type": "text_delta", "text": reply},
		},
	})
	emit(map[string]any{
		"type":       "assistant",
		"session_id": sid,
		"message": map[string]any{
			"id":      "msg_sub_1",
			"role":    "assistant",
			"content": []map[string]any{{"type": "text", "text": reply}},
		},
	})
	emit(map[string]any{
		"type":    "result",
		"subtype": "success",
		"result":  reply,
		"usage": map[string]any{
			"input_tokens":                50,
			"cache_read_input_tokens":     12,
			"cache_creation_input_tokens": 8,
			"output_tokens":               20,
		},
	})
}

func TestRemoteOnlyClaudeScope(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	const endpoint = "http://127.0.0.1:44199/mcp"
	var requests []TurnRequest
	var resolutions atomic.Int32
	tr := &mockTransport{}
	tr.turnHandler = func(req TurnRequest) (TurnStream, error) {
		requests = append(requests, req)
		return newMockTurnStream(TurnEvent{Type: "result", Text: "ok"}), nil
	}
	drv := New(tr, WithConfig(harness.Config{
		DataDir: t.TempDir(), MCPURL: endpoint, ApprovalPolicy: "strict",
		FariTaskTokenResolver: func(scope string) string {
			if scope == "testscope" {
				return "nexexec1.task.sig"
			}
			return ""
		},
		ExecTokenResolver: func(string) string { resolutions.Add(1); return "test-token" },
	}))
	defer drv.Close()
	run := func(id string, remote bool) {
		t.Helper()
		before := resolutions.Load()
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: id, Prompt: "check"}); err != nil {
			t.Fatal(err)
		}
		if _, err := drv.WaitForConversationFullyIdle(ctx, id, true); err != nil {
			t.Fatal(err)
		}
		req := requests[len(requests)-1]
		data, err := os.ReadFile(req.MCPConfigPath)
		if err != nil {
			t.Fatal(err)
		}
		var config struct {
			Servers map[string]json.RawMessage `json:"mcpServers"`
		}
		if err := json.Unmarshal(data, &config); err != nil || config.Servers == nil {
			t.Fatalf("invalid MCP config: %v", err)
		}
		args := BuildCLIArgs(req, nil)
		if !slices.Contains(args, "--strict-mcp-config") || !slices.Contains(args, "plan") || !slices.Contains(args, "--settings") {
			t.Fatalf("lost isolation: %v", args)
		}
		if remote {
			url, overridden := req.ExtraEnv["NECTERE_MCP_URL"]
			if !overridden || url != "" || req.MCPURL != "" || req.ExecToken != "" || resolutions.Load() != before || len(config.Servers) != 0 {
				t.Error("remote-only turn retained a local MCP binding")
			}
		} else if req.MCPURL != endpoint || req.ExecToken != "test-token" || config.Servers["nectere"] == nil || resolutions.Load() != before+1 {
			t.Error("bridged turn lost its local MCP binding")
		}
	}
	start := func(parent string, tags ...string) string {
		t.Helper()
		id, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{ForkFromID: parent, Tags: tags})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	bridged := start("", "comlink-remote-worker")
	run(bridged, false)
	direct := start("", "comlink-remote-worker", "nectere-remote-only")
	run(direct, true)
	run(direct, true)
	run(start(bridged, "comlink-remote-verifier", " Nectere-Remote-Only "), true)
	run(bridged, false)
	id := start("", "comlink-remote-worker", "fari-task:testscope")
	before := resolutions.Load()
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: id, Prompt: "check"}); err != nil {
		t.Fatal(err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, id, true); err != nil {
		t.Fatal(err)
	}
	if req := requests[len(requests)-1]; req.ExecToken != "nexexec1.task.sig" || req.MCPURL != endpoint || resolutions.Load() != before {
		t.Fatal("failed to isolate the task credential")
	}
}
