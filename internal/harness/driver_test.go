package harness

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

type stubDriver struct {
	lsclient.API
	meta   Meta
	closed bool
}

func (s *stubDriver) DriverMeta() Meta { return s.meta }
func (s *stubDriver) Close() error     { s.closed = true; return nil }

func registerForTest(t *testing.T, host string, fn Factory) {
	t.Helper()
	name := NormalizeHost(host)
	registryMu.Lock()
	prev, hadPrev := factories[name]
	registryMu.Unlock()

	Register(host, fn)
	t.Cleanup(func() {
		registryMu.Lock()
		if hadPrev {
			factories[name] = prev
		} else {
			delete(factories, name)
		}
		registryMu.Unlock()
	})
}

func registerAliasForTest(t *testing.T, alias, canonical string) {
	t.Helper()
	key := strings.ToLower(strings.TrimSpace(alias))
	registryMu.Lock()
	prev, hadPrev := aliases[key]
	registryMu.Unlock()

	RegisterAlias(alias, canonical)
	t.Cleanup(func() {
		registryMu.Lock()
		if hadPrev {
			aliases[key] = prev
		} else {
			delete(aliases, key)
		}
		registryMu.Unlock()
	})
}

func clearHostEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{
		EnvHost,
		"ANTIGRAVITY_LS_ADDRESS",
		"ANTIGRAVITY_CSRF_TOKEN",
		"ANTIGRAVITY_SIDECAR_UI_TOKEN",
		"ANTIGRAVITY_EXECUTABLE_DATA_DIR",
		"NECTERE_RUNTIME_FILE",
		"ANTIGRAVITY_DAG_RUNTIME_FILE",
		"CODEX_THREAD_ID",
		"CODEX_SANDBOX",
		"CODEX_APP_SERVER_URL",
		"CODEX_CI",
		"CODEX_MANAGED_BY_NPM",
		"CODEX_HOME",
		"CURSOR_AGENT",
		"CURSOR_CLI",
		"CURSOR_TRACE_ID",
		"CURSOR_CONFIG_DIR",
		"CURSOR_INVOKED_AS",
		"CURSOR_API_KEY",
		"CLAUDECODE",
		"CLAUDE_CODE_ENTRYPOINT",
		"CLAUDE_CONFIG_DIR",
		"CLAUDE_PLUGIN_ROOT",
		"CLAUDE_PLUGIN_DATA",
		"CLAUDE_CODE_SESSION_ID",
		"ANTHROPIC_API_KEY",
		"OPENCODE",
		"OPENCODE_CONFIG",
		"OPENCODE_CONFIG_DIR",
		"OPENCODE_CONFIG_CONTENT",
		"OPENCODE_CLIENT",
		"OPENCODE_SERVER_URL",
		"OPENCODE_BIN_PATH",
		"TERM_PROGRAM",
	} {
		t.Setenv(k, "")
	}
}

func TestNormalizeHost(t *testing.T) {
	cases := map[string]string{
		"":              HostAuto,
		"  ":            HostAuto,
		"AUTO":          HostAuto,
		"default":       HostAuto,
		HostAntigravity: HostAntigravity,
		"antigravity":   HostAntigravity,
		" Antigravity ": HostAntigravity,
		"AGY":           HostAntigravity,
		"codex":         HostCodex,
		"OpenAI-Codex":  HostCodex,
		"cursor":        HostCursor,
		"Cursor-CLI":    HostCursor,
		"cursor-agent":  HostCursor,
		"claude":        HostClaude,
		"Claude-Code":   HostClaude,
		"claude-cli":    HostClaude,
		"opencode":      HostOpenCode,
		"OpenCode-CLI":  HostOpenCode,
		" CustomHost ":  "customhost",
	}
	for in, want := range cases {
		if got := NormalizeHost(in); got != want {
			t.Fatalf("NormalizeHost(%q) = %q, want %q", in, got, want)
		}
	}
	if EnvHost != "NECTERE_HOST" {
		t.Fatalf("EnvHost = %q, want NECTERE_HOST", EnvHost)
	}
}

func TestRegisterAlias_NormalizeResolveOpenAndGuards(t *testing.T) {
	clearHostEnv(t)

	assertPanics := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Fatalf("%s: expected panic", name)
			}
		}()
		fn()
	}
	assertPanics("empty alias", func() { RegisterAlias("", HostAntigravity) })
	assertPanics("auto alias", func() { RegisterAlias(HostAuto, HostAntigravity) })
	assertPanics("default alias", func() { RegisterAlias("default", HostAntigravity) })
	assertPanics("empty canonical", func() { RegisterAlias("overlay-empty", "") })
	assertPanics("auto canonical", func() { RegisterAlias("overlay-auto", HostAuto) })
	assertPanics("default canonical", func() { RegisterAlias("overlay-def", "default") })
	assertPanics("rebind builtin", func() { RegisterAlias(HostAntigravity, HostCodex) })

	// Idempotent built-in alias re-registration is allowed without panicking.
	RegisterAlias("agy", HostAntigravity)

	// Custom overlay alias resolves via NormalizeHost, ResolveHost, NECTERE_HOST, and Open.
	registerAliasForTest(t, " Private-Host ", HostAntigravity)
	registerAliasForTest(t, "overlay-short", "agy")
	registerAliasForTest(t, "chained-a", "chained-b")
	registerAliasForTest(t, "chained-b", HostCodex)

	if got := NormalizeHost("PRIVATE-HOST"); got != HostAntigravity {
		t.Fatalf("NormalizeHost(PRIVATE-HOST) = %q, want %q", got, HostAntigravity)
	}
	if got := NormalizeHost("overlay-short"); got != HostAntigravity {
		t.Fatalf("NormalizeHost(overlay-short) = %q, want %q", got, HostAntigravity)
	}
	if got := NormalizeHost("chained-a"); got != HostCodex {
		t.Fatalf("NormalizeHost(chained-a) = %q, want %q", got, HostCodex)
	}
	if got := ResolveHost("private-host"); got != HostAntigravity {
		t.Fatalf("ResolveHost(private-host) = %q, want %q", got, HostAntigravity)
	}
	t.Setenv(EnvHost, "chained-a")
	if got := ResolveHost(""); got != HostCodex {
		t.Fatalf("ResolveHost via NECTERE_HOST=chained-a = %q, want %q", got, HostCodex)
	}

	// Cycle protection panics cleanly.
	registerAliasForTest(t, "cycle-a", "cycle-b")
	assertPanics("cyclic alias", func() { RegisterAlias("cycle-b", "cycle-a") })

	// Open resolves registered alias to registered canonical factory.
	registerForTest(t, HostAntigravity, func(_ context.Context, _ Config) (Driver, error) {
		return &stubDriver{meta: Meta{Name: HostAntigravity, Connected: true}}, nil
	})
	drv, err := Open(context.Background(), Config{Host: "private-host"})
	if err != nil {
		t.Fatalf("Open(private-host) err = %v", err)
	}
	if drv.DriverMeta().Name != HostAntigravity {
		t.Fatalf("Open(private-host) meta.Name = %q, want %q", drv.DriverMeta().Name, HostAntigravity)
	}
	_ = drv.Close()

	// Concurrency safety under -race.
	var wg sync.WaitGroup
	for i := range 6 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for range 20 {
				if got := NormalizeHost("private-host"); got != HostAntigravity {
					t.Errorf("worker %d NormalizeHost = %q", id, got)
					return
				}
				if got := NormalizeHost("chained-a"); got != HostCodex {
					t.Errorf("worker %d chained NormalizeHost = %q", id, got)
					return
				}
			}
		}(i)
	}
	wg.Wait()
}

func TestResolveHost_PrecedenceAndEnvDetection(t *testing.T) {
	clearHostEnv(t)

	if got := ResolveHost(""); got != HostAntigravity {
		t.Fatalf("default ResolveHost(\"\") = %q, want %q", got, HostAntigravity)
	}
	if got := ResolveHost(HostAuto); got != HostAntigravity {
		t.Fatalf("default ResolveHost(auto) = %q, want %q", got, HostAntigravity)
	}

	t.Setenv("CODEX_THREAD_ID", "thread-123")
	if got := ResolveHost(""); got != HostCodex {
		t.Fatalf("ResolveHost with CODEX_THREAD_ID = %q, want %q", got, HostCodex)
	}

	// Antigravity LS env takes precedence over ambient CODEX_* env in auto mode.
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "127.0.0.1:5387")
	if got := ResolveHost(HostAuto); got != HostAntigravity {
		t.Fatalf("ResolveHost with both Antigravity and Codex env = %q, want %q", got, HostAntigravity)
	}

	// NECTERE_HOST overrides auto-detection.
	t.Setenv(EnvHost, "codex")
	if got := ResolveHost(""); got != HostCodex {
		t.Fatalf("ResolveHost with %s=codex = %q, want %q", EnvHost, got, HostCodex)
	}

	// Explicit requested host overrides NECTERE_HOST.
	if got := ResolveHost("antigravity"); got != HostAntigravity {
		t.Fatalf("ResolveHost(antigravity) = %q, want %q", got, HostAntigravity)
	}
	if got := ResolveHost("cursor-agent"); got != HostCursor {
		t.Fatalf("ResolveHost(cursor-agent) = %q, want %q", got, HostCursor)
	}
}

func TestResolveHost_CursorPrecedenceAndVSCodeExclusion(t *testing.T) {
	// Bare TERM_PROGRAM=vscode must not trigger Cursor detection.
	clearHostEnv(t)
	t.Setenv("TERM_PROGRAM", "vscode")
	if got := ResolveHost(HostAuto); got != HostAntigravity {
		t.Fatalf("ResolveHost with TERM_PROGRAM=vscode = %q, want %q", got, HostAntigravity)
	}

	// TERM_PROGRAM=cursor triggers HostCursor.
	t.Setenv("TERM_PROGRAM", "Cursor")
	if got := ResolveHost(HostAuto); got != HostCursor {
		t.Fatalf("ResolveHost with TERM_PROGRAM=Cursor = %q, want %q", got, HostCursor)
	}

	// Each Cursor env marker detects HostCursor cleanly.
	for _, k := range []string{
		"CURSOR_AGENT",
		"CURSOR_CLI",
		"CURSOR_TRACE_ID",
		"CURSOR_CONFIG_DIR",
		"CURSOR_INVOKED_AS",
		"CURSOR_API_KEY",
	} {
		clearHostEnv(t)
		t.Setenv(k, "val")
		if got := ResolveHost(""); got != HostCursor {
			t.Fatalf("ResolveHost with %s = %q, want %q", k, got, HostCursor)
		}
	}

	// Precedence: Antigravity > Codex > Cursor.
	clearHostEnv(t)
	t.Setenv("CURSOR_AGENT", "1")
	t.Setenv("CODEX_THREAD_ID", "thr-1")
	if got := ResolveHost(HostAuto); got != HostCodex {
		t.Fatalf("ResolveHost(Codex+Cursor) = %q, want %q", got, HostCodex)
	}
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "127.0.0.1:5387")
	if got := ResolveHost(HostAuto); got != HostAntigravity {
		t.Fatalf("ResolveHost(Antigravity+Codex+Cursor) = %q, want %q", got, HostAntigravity)
	}

	// RegisterAlias seam works with HostCursor as canonical target too.
	registerAliasForTest(t, "cursor-enterprise", HostCursor)
	if got := NormalizeHost("CURSOR-ENTERPRISE"); got != HostCursor {
		t.Fatalf("NormalizeHost(cursor-enterprise) = %q, want %q", got, HostCursor)
	}
}

func TestResolveHost_ClaudeAndOpenCodePrecedenceAndConfigFields(t *testing.T) {
	// Bare ANTHROPIC_API_KEY must NOT select HostClaude.
	clearHostEnv(t)
	t.Setenv("ANTHROPIC_API_KEY", "sk-ant-bare-key")
	if got := ResolveHost(HostAuto); got != HostAntigravity {
		t.Fatalf("ResolveHost with bare ANTHROPIC_API_KEY = %q, want %q", got, HostAntigravity)
	}

	// Explicit aliases resolve cleanly.
	for _, tc := range []struct {
		in, want string
	}{
		{"claude", HostClaude},
		{"claude-code", HostClaude},
		{"claude-cli", HostClaude},
		{"opencode", HostOpenCode},
		{"opencode-cli", HostOpenCode},
	} {
		if got := ResolveHost(tc.in); got != tc.want {
			t.Fatalf("ResolveHost(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	// Each Claude env marker detects HostClaude cleanly.
	for _, k := range []string{
		"CLAUDECODE",
		"CLAUDE_CODE_ENTRYPOINT",
		"CLAUDE_CONFIG_DIR",
		"CLAUDE_PLUGIN_ROOT",
		"CLAUDE_PLUGIN_DATA",
		"CLAUDE_CODE_SESSION_ID",
	} {
		clearHostEnv(t)
		t.Setenv(k, "val")
		if got := ResolveHost(""); got != HostClaude {
			t.Fatalf("ResolveHost with %s = %q, want %q", k, got, HostClaude)
		}
	}

	// Each OpenCode env marker detects HostOpenCode cleanly.
	for _, k := range []string{
		"OPENCODE",
		"OPENCODE_CONFIG",
		"OPENCODE_CONFIG_DIR",
		"OPENCODE_CONFIG_CONTENT",
		"OPENCODE_CLIENT",
		"OPENCODE_SERVER_URL",
		"OPENCODE_BIN_PATH",
	} {
		clearHostEnv(t)
		t.Setenv(k, "val")
		if got := ResolveHost(""); got != HostOpenCode {
			t.Fatalf("ResolveHost with %s = %q, want %q", k, got, HostOpenCode)
		}
	}

	// Precedence: Antigravity > Codex > Cursor > Claude > OpenCode.
	clearHostEnv(t)
	t.Setenv("OPENCODE", "1")
	if got := ResolveHost(HostAuto); got != HostOpenCode {
		t.Fatalf("ResolveHost(OpenCode) = %q, want %q", got, HostOpenCode)
	}
	t.Setenv("CLAUDECODE", "1")
	if got := ResolveHost(HostAuto); got != HostClaude {
		t.Fatalf("ResolveHost(Claude+OpenCode) = %q, want %q", got, HostClaude)
	}
	t.Setenv("CURSOR_AGENT", "1")
	if got := ResolveHost(HostAuto); got != HostCursor {
		t.Fatalf("ResolveHost(Cursor+Claude+OpenCode) = %q, want %q", got, HostCursor)
	}
	t.Setenv("CODEX_THREAD_ID", "thr-1")
	if got := ResolveHost(HostAuto); got != HostCodex {
		t.Fatalf("ResolveHost(Codex+Cursor+Claude+OpenCode) = %q, want %q", got, HostCodex)
	}
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "127.0.0.1:5387")
	if got := ResolveHost(HostAuto); got != HostAntigravity {
		t.Fatalf("ResolveHost(Antigravity+Codex+Cursor+Claude+OpenCode) = %q, want %q", got, HostAntigravity)
	}

	// Config exposes ClaudeBin, ClaudeArgs, OpenCodeBin, OpenCodeArgs.
	cfg := Config{
		ClaudeBin:    "/usr/local/bin/claude",
		ClaudeArgs:   []string{"--print"},
		OpenCodeBin:  "/usr/local/bin/opencode",
		OpenCodeArgs: []string{"run"},
	}
	if cfg.ClaudeBin == "" || len(cfg.ClaudeArgs) != 1 || cfg.OpenCodeBin == "" || len(cfg.OpenCodeArgs) != 1 {
		t.Fatalf("unexpected Config fields: %+v", cfg)
	}
}

func TestConfig_LookupEnvAndClone(t *testing.T) {
	t.Setenv("HARNESS_TEST_VAR", "from-os")
	t.Setenv("EMPTY_SHADOW", "os-val")
	cfg := Config{
		ExtraEnv: map[string]string{
			"HARNESS_TEST_VAR": "from-extra",
			"EMPTY_SHADOW":     "",
		},
	}
	if v, ok := cfg.LookupEnv("HARNESS_TEST_VAR"); !ok || v != "from-extra" {
		t.Fatalf("LookupEnv(HARNESS_TEST_VAR) = (%q, %v), want (\"from-extra\", true)", v, ok)
	}
	if v, ok := cfg.LookupEnv("EMPTY_SHADOW"); !ok || v != "" {
		t.Fatalf("LookupEnv(EMPTY_SHADOW) = (%q, %v), want (\"\", true)", v, ok)
	}
	if v, ok := cfg.LookupEnv("HARNESS_UNSET_VAR"); ok || v != "" {
		t.Fatalf("LookupEnv(HARNESS_UNSET_VAR) = (%q, %v), want (\"\", false)", v, ok)
	}
	if v, ok := cfg.LookupEnv(""); ok || v != "" {
		t.Fatalf("LookupEnv(\"\") = (%q, %v), want (\"\", false)", v, ok)
	}
	cloned := cfg.CloneEnvMap()
	cloned["HARNESS_TEST_VAR"] = "mutated"
	if v, _ := cfg.LookupEnv("HARNESS_TEST_VAR"); v != "from-extra" {
		t.Fatalf("CloneEnvMap mutated original ExtraEnv: got %q", v)
	}
}

func TestRegistry_RegisterPanicsRegisteredAndOpen(t *testing.T) {
	clearHostEnv(t)

	assertPanics := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Fatalf("%s: expected panic", name)
			}
		}()
		fn()
	}
	assertPanics("empty host", func() { Register("", func(context.Context, Config) (Driver, error) { return nil, nil }) })
	assertPanics("auto host", func() { Register(HostAuto, func(context.Context, Config) (Driver, error) { return nil, nil }) })
	assertPanics("default host", func() { Register("default", func(context.Context, Config) (Driver, error) { return nil, nil }) })
	assertPanics("nil factory", func() { Register("nil-factory-test", nil) })

	registerForTest(t, "Zeta-Test", func(_ context.Context, cfg Config) (Driver, error) {
		return &stubDriver{meta: Meta{Name: "zeta-test", DisplayName: "Zeta", Connected: true, Endpoint: cfg.Endpoint}}, nil
	})
	registerForTest(t, "Alpha-Test", func(_ context.Context, _ Config) (Driver, error) {
		return &stubDriver{meta: Meta{Name: "alpha-test", Connected: true}}, nil
	})
	registerForTest(t, "NilDriver-Test", func(context.Context, Config) (Driver, error) {
		return nil, nil
	})

	regs := Registered()
	if !slices.IsSorted(regs) {
		t.Fatalf("Registered() = %v is not sorted", regs)
	}
	if !slices.Contains(regs, "alpha-test") || !slices.Contains(regs, "zeta-test") {
		t.Fatalf("Registered() missing test drivers: %v", regs)
	}

	drv, err := Open(context.Background(), Config{Host: "ZETA-TEST", Endpoint: "http://127.0.0.1:1234"})
	if err != nil {
		t.Fatalf("Open(ZETA-TEST) err = %v", err)
	}
	if meta := drv.DriverMeta(); meta.Name != "zeta-test" || !meta.Connected || meta.Endpoint != "http://127.0.0.1:1234" {
		t.Fatalf("unexpected DriverMeta: %+v", meta)
	}
	_ = drv.Close()

	// Unregistered host fails cleanly.
	if _, err := Open(context.Background(), Config{Host: "nonexistent-host"}); !errors.Is(err, ErrNotRegistered) {
		t.Fatalf("Open(nonexistent) err = %v, want ErrNotRegistered", err)
	}

	// Nil driver returned by factory fails cleanly.
	if _, err := Open(context.Background(), Config{Host: "nildriver-test"}); err == nil {
		t.Fatal("expected error when factory returns nil driver")
	}

	// Canceled context short-circuits Open.
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := Open(cctx, Config{Host: "zeta-test"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Open(canceled) err = %v, want context.Canceled", err)
	}

	// Nil context is normalized safely.
	drv2, err := Open(nil, Config{Host: "alpha-test"})
	if err != nil {
		t.Fatalf("Open(nil, alpha-test) err = %v", err)
	}
	_ = drv2.Close()

	// LSClient overrides ambient Codex env when Host is auto and NECTERE_HOST is unset.
	registerForTest(t, HostAntigravity, func(_ context.Context, _ Config) (Driver, error) {
		return &stubDriver{meta: Meta{Name: HostAntigravity, Connected: true}}, nil
	})
	lsDrv, err := Open(context.Background(), Config{
		Host:     HostAuto,
		ExtraEnv: map[string]string{"CODEX_THREAD_ID": "t-1"},
		LSClient: lsclient.New("http://127.0.0.1:1", "tok"),
	})
	if err != nil {
		t.Fatalf("Open with LSClient err = %v", err)
	}
	if lsDrv.DriverMeta().Name != HostAntigravity {
		t.Fatalf("expected %s when LSClient is provided, got %q", HostAntigravity, lsDrv.DriverMeta().Name)
	}
}

func TestRegistry_Concurrency(t *testing.T) {
	registerForTest(t, "conc-test", func(_ context.Context, _ Config) (Driver, error) {
		return &stubDriver{meta: Meta{Name: "conc-test", Connected: true}}, nil
	})
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := range 25 {
				_ = Registered()
				d, err := Open(context.Background(), Config{Host: "conc-test"})
				if err != nil {
					t.Errorf("worker %d/%d Open error: %v", id, j, err)
					return
				}
				_ = d.Close()
			}
		}(i)
	}
	wg.Wait()
}

func TestParseTranscriptJSONL(t *testing.T) {
	if got := ParseTranscriptJSONL([]byte("  \n\t\n")); got != nil {
		t.Fatalf("expected nil on blank transcript, got %+v", got)
	}

	longText := strings.Repeat("a", 80*1024) // > 64 KiB bufio.Scanner default token limit
	raw := strings.Join([]string{
		`{"step":1,"type":"CORTEX_STEP_TYPE_USER_INPUT","status":"DONE","timestamp":"2026-12-12T01:00:00Z","userInput":{"items":[{"text":"hello world"}]}}`,
		`{"step":2,"type":"CORTEX_STEP_TYPE_PLANNER_RESPONSE","plannerResponse":{"response":"draft","modifiedResponse":"final answer"}}`,
		fmt.Sprintf(`{"type":"response_item","timestamp":"2026-12-12T01:00:02Z","payload":{"id":"msg-3","type":"message","role":"assistant","content":[{"type":"output_text","text":%q}]}}`, longText),
		`{"type":"function_call","call_id":"call_9","name":"bash","status":"completed","output":"ok"}`,
		`{"step":5,"type":"CORTEX_STEP_TYPE_ERROR_MESSAGE","errorMessage":{"error":{"userErrorMessage":"boom"}}}`,
		`{"role":"assistant","message":{"content":[{"type":"text","text":"cursor jsonl reply"}]}}`,
		`not valid json line`,
	}, "\n") + "\n"

	items := ParseTranscriptJSONL([]byte(raw))
	if len(items) != 7 {
		t.Fatalf("len(items) = %d, want 7", len(items))
	}
	if items[0].ID != "step-1" || items[0].Role != "user" || items[0].Text != "hello world" || items[0].Status != "DONE" || items[0].Timestamp != "2026-12-12T01:00:00Z" {
		t.Fatalf("item[0] = %+v", items[0])
	}
	if items[1].ID != "step-2" || items[1].Role != "assistant" || items[1].Text != "final answer" {
		t.Fatalf("item[1] = %+v", items[1])
	}
	if items[2].ID != "msg-3" || items[2].Role != "assistant" || items[2].Kind != "message" || len(items[2].Text) != len(longText) {
		t.Fatalf("item[2] mismatch: id=%q role=%q kind=%q len=%d", items[2].ID, items[2].Role, items[2].Kind, len(items[2].Text))
	}
	if items[3].ID != "call_9" || items[3].Role != "tool" || items[3].ToolName != "bash" || items[3].Text != "ok" {
		t.Fatalf("item[3] = %+v", items[3])
	}
	if items[4].Role != "system" || items[4].Text != "boom" {
		t.Fatalf("item[4] = %+v", items[4])
	}
	if items[5].Role != "assistant" || items[5].Text != "cursor jsonl reply" {
		t.Fatalf("item[5] = %+v", items[5])
	}
	if items[6].Kind != "raw" || items[6].Text != "not valid json line" {
		t.Fatalf("item[6] = %+v", items[6])
	}
}

func TestReadTranscriptTailFile_ReverseScanAndBoundedRing(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "transcript.jsonl")
	var b strings.Builder
	// Exceed 64 KiB chunk boundary so reverse tail-scan crosses multiple chunks.
	pad := strings.Repeat("x", 10*1024)
	for i := 1; i <= 12; i++ {
		fmt.Fprintf(&b, `{"step":%d,"type":"CORTEX_STEP_TYPE_PLANNER_RESPONSE","plannerResponse":{"response":"msg-%02d-%s"}}`+"\n", i, i, pad)
	}
	b.WriteString("\n  \n")
	if err := os.WriteFile(path, []byte(b.String()), 0o600); err != nil {
		t.Fatal(err)
	}

	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}

	tail, err := ReadTranscriptTailFile(f, info.Size(), 128<<20, 3)
	if err != nil {
		t.Fatalf("ReadTranscriptTailFile: %v", err)
	}
	if len(tail) != 3 {
		t.Fatalf("len(tail) = %d, want 3", len(tail))
	}
	for idx, wantID := range []string{"step-10", "step-11", "step-12"} {
		if tail[idx].ID != wantID {
			t.Fatalf("tail[%d].ID = %q, want %q", idx, tail[idx].ID, wantID)
		}
	}

	ring := ParseTranscriptReader(strings.NewReader(b.String()), 128<<20, 3)
	if len(ring) != 3 || ring[0].ID != "step-10" || ring[2].ID != "step-12" {
		t.Fatalf("ParseTranscriptReader ring = %+v", ring)
	}
}

func TestReadTranscriptTailFile_LongSingleLineLinearAllocs(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "long_line.jsonl")

	const payloadLen = 4 << 20 // 4 MiB single line (~64 chunks of 64 KiB)
	payload := strings.Repeat("a", payloadLen)
	line := `{"step":42,"type":"CORTEX_STEP_TYPE_PLANNER_RESPONSE","plannerResponse":{"response":"` + payload + `"}}` + "\n"
	if err := os.WriteFile(path, []byte("{\"step\":1,\"text\":\"prefix\"}\n"+line), 0o600); err != nil {
		t.Fatal(err)
	}

	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}

	// Warm up once, then measure TotalAlloc delta for reading the 4 MiB line.
	// Quadratic O(L^2/64KiB) allocates ~135+ MiB for L=4 MiB; O(L) allocates < 40 MiB.
	if _, err := ReadTranscriptTailFile(f, info.Size(), 128<<20, 1); err != nil {
		t.Fatalf("warmup ReadTranscriptTailFile: %v", err)
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	got, err := ReadTranscriptTailFile(f, info.Size(), 128<<20, 1)
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatalf("ReadTranscriptTailFile: %v", err)
	}
	if len(got) != 1 || got[0].ID != "step-42" || len(got[0].Text) != payloadLen {
		t.Fatalf("unexpected tail item: len=%d id=%q textLen=%d", len(got), got[0].ID, len(got[0].Text))
	}
	allocBytes := after.TotalAlloc - before.TotalAlloc
	const maxLinearBytes = 40 << 20 // 10x payloadLen ceiling (quadratic is ~135 MiB+)
	if allocBytes > maxLinearBytes {
		t.Fatalf("ReadTranscriptTailFile allocated %d bytes for %d-byte single line (want <= %d bytes O(L))", allocBytes, payloadLen, maxLinearBytes)
	}
}

func TestReadTranscriptTailFile_RawLineIDStableAcrossAppends(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "raw_lines.jsonl")
	initial := "raw-line-0\nraw-line-1\nraw-line-2\nraw-line-3\n"
	if err := os.WriteFile(path, []byte(initial), 0o600); err != nil {
		t.Fatal(err)
	}

	readTail := func(limit int) []TranscriptItem {
		t.Helper()
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		info, err := f.Stat()
		if err != nil {
			t.Fatal(err)
		}
		items, err := ReadTranscriptTailFile(f, info.Size(), 128<<20, limit)
		if err != nil {
			t.Fatal(err)
		}
		return items
	}

	// Partial tail scan (limit=2 out of 4) uses stable byte-offset IDs.
	t1 := readTail(2)
	if len(t1) != 2 || t1[0].Text != "raw-line-2" || t1[1].Text != "raw-line-3" {
		t.Fatalf("t1 = %+v", t1)
	}
	idLine3Before := t1[1].ID
	if !strings.HasPrefix(idLine3Before, "line-off-") {
		t.Fatalf("expected byte-offset raw ID on partial tail scan, got %q", idLine3Before)
	}

	// Append a new line and re-read tail(2); raw-line-3's ID must remain unchanged.
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("raw-line-4\n"); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()

	t2 := readTail(2)
	if len(t2) != 2 || t2[0].Text != "raw-line-3" || t2[1].Text != "raw-line-4" {
		t.Fatalf("t2 = %+v", t2)
	}
	if t2[0].ID != idLine3Before {
		t.Fatalf("raw-line-3 ID shifted across append: before=%q after=%q", idLine3Before, t2[0].ID)
	}

	// Full scan from BOF (limit >= total lines) preserves 0-based "line-<i>" IDs.
	full := readTail(10)
	if len(full) != 5 || full[0].ID != "line-0" || full[4].ID != "line-4" {
		t.Fatalf("full BOF scan raw IDs mismatch: %+v", full)
	}
}
