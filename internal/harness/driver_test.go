package harness

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/internal/lsclient"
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
		"antigravity":   HostAntigravity,
		" Antigravity ": HostAntigravity,
		"AGY":           HostAntigravity,
		"codex":         HostCodex,
		"OpenAI-Codex":  HostCodex,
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
		`not valid json line`,
	}, "\n") + "\n"

	items := ParseTranscriptJSONL([]byte(raw))
	if len(items) != 6 {
		t.Fatalf("len(items) = %d, want 6", len(items))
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
	if items[5].Kind != "raw" || items[5].Text != "not valid json line" {
		t.Fatalf("item[5] = %+v", items[5])
	}
}
