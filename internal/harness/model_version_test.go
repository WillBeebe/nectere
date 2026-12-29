package harness_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/harness/claude"
	"github.com/WillBeebe/nectere/v2/internal/harness/cursor"
	"github.com/WillBeebe/nectere/v2/internal/harness/opencode"
	"github.com/WillBeebe/nectere/v2/internal/harness/vertexmaas"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

type staticVertexToken struct{}

func (staticVertexToken) Token(context.Context) (string, error) { return "test-token", nil }

func TestParseAndCompareModelVersions(t *testing.T) {
	for _, tc := range []struct {
		raw       string
		wantMaj   int
		wantMin   int
		wantFound bool
	}{
		{"anthropic/claude-opus-5-6", 5, 6, true},
		{"claude-5.6-opus-max", 5, 6, true},
		{"claude-opus-5-6-20261201", 5, 6, true},
		{"opus[1m] Claude Opus 4.6 (1M)", 4, 6, true},
		{"opus[1m]", 0, 0, false},
		{"openai/gpt-oss-120b-maas", 0, 0, false},
		{"google/gemini-3.5-pro", 3, 5, true},
		{"composer-3-fast", 3, 0, true},
		{"o4-mini", 4, 0, true},
	} {
		maj, minV, ok := harness.ParseModelVersion(tc.raw)
		if ok != tc.wantFound || maj != tc.wantMaj || minV != tc.wantMin {
			t.Errorf("ParseModelVersion(%q) = (%d, %d, %v), want (%d, %d, %v)", tc.raw, maj, minV, ok, tc.wantMaj, tc.wantMin, tc.wantFound)
		}
	}
	if harness.CompareModelVersions("anthropic/claude-opus-5-6", "anthropic/claude-opus-5-5") <= 0 {
		t.Fatal("expected 5-6 > 5-5")
	}
	if harness.CompareModelVersions("google/gemini-3.5-flash", "google/gemini-3-flash") <= 0 {
		t.Fatal("expected gemini-3.5-flash > gemini-3-flash")
	}
}

func TestHarnessDriversPreferNewerModelVersions(t *testing.T) {
	ctx := context.Background()

	// OpenCode driver resolves auto tiers and aliases to newest version in live catalog.
	ocDrv := opencode.New(nil, opencode.WithConfig(harness.Config{
		ExtraEnv: map[string]string{
			"NECTERE_OPENCODE_MODELS": "google/gemini-2.5-flash-lite,google/gemini-4-flash-lite,google/gemini-3-flash,google/gemini-3.5-flash,anthropic/claude-sonnet-4-6,anthropic/claude-sonnet-5-5,anthropic/claude-sonnet-5-6,anthropic/claude-opus-4-6,anthropic/claude-opus-5-5,anthropic/claude-opus-5-6,openai/gpt-5.3-codex,openai/gpt-5.4-codex",
		},
	}))
	for query, want := range map[string]string{
		"auto:trivial":  "google/gemini-4-flash-lite",
		"auto:standard": "google/gemini-3.5-flash",
		"auto:complex":  "anthropic/claude-sonnet-5-6",
		"auto:critical": "anthropic/claude-opus-5-6",
		"sonnet":        "anthropic/claude-sonnet-5-6",
		"opus":          "anthropic/claude-opus-5-6",
		"codex":         "openai/gpt-5.4-codex",
	} {
		rm, err := ocDrv.ResolveModel(ctx, query)
		if err != nil || rm.Enum != want {
			t.Errorf("opencode ResolveModel(%q) = (%+v, %v), want %q", query, rm, err, want)
		}
	}

	// Claude driver prefers newest concrete version when NECTERE_CLAUDE_MODELS lists versioned IDs.
	clDrv := claude.New(nil, claude.WithConfig(harness.Config{
		ExtraEnv: map[string]string{
			"NECTERE_CLAUDE_MODELS": "claude-haiku-4-5,claude-haiku-5-5,claude-sonnet-4-6,claude-sonnet-5-5,claude-sonnet-5-6,claude-opus-4-6,claude-opus-5-5,claude-opus-5-6",
		},
	}))
	for query, want := range map[string]string{
		"auto:trivial":  "claude-haiku-5-5",
		"auto:standard": "claude-sonnet-5-6",
		"auto:critical": "claude-opus-5-6",
		"opus":          "claude-opus-5-6",
		"sonnet":        "claude-sonnet-5-6",
	} {
		rm, err := clDrv.ResolveModel(ctx, query)
		if err != nil || rm.Enum != want {
			t.Errorf("claude ResolveModel(%q) = (%+v, %v), want %q", query, rm, err, want)
		}
	}

	// Cursor driver picks newest version per line when cli-config.json exposes newer generations.
	cuDir := t.TempDir()
	cliCfg := `{
  "models": [
    {"id": "composer-2-fast", "displayName": "Composer 2 Fast"},
    {"id": "composer-3-fast", "displayName": "Composer 3 Fast"},
    {"id": "gemini-3-flash", "displayName": "Gemini 3 Flash"},
    {"id": "gemini-3.5-flash", "displayName": "Gemini 3.5 Flash"},
    {"id": "claude-4.6-sonnet", "displayName": "Claude 4.6 Sonnet"},
    {"id": "claude-5.6-sonnet", "displayName": "Claude 5.6 Sonnet"},
    {"id": "claude-4.6-opus-max", "displayName": "Claude 4.6 Opus Max"},
    {"id": "claude-5.6-opus-max", "displayName": "Claude 5.6 Opus Max"},
    {"id": "gpt-5.3-codex", "displayName": "GPT-5.3 Codex"},
    {"id": "gpt-5.4-codex", "displayName": "GPT-5.4 Codex"}
  ]
}`
	if err := os.WriteFile(filepath.Join(cuDir, "cli-config.json"), []byte(cliCfg), 0o600); err != nil {
		t.Fatalf("write cli-config.json: %v", err)
	}
	cuDrv := cursor.New(nil, cursor.WithConfig(harness.Config{
		ExtraEnv: map[string]string{"CURSOR_CONFIG_DIR": cuDir},
	}))
	for query, want := range map[string]string{
		"auto:trivial":  "composer-3-fast",
		"auto:standard": "gemini-3.5-flash",
		"auto:complex":  "claude-5.6-sonnet",
		"auto:critical": "claude-5.6-opus-max",
		"sonnet":        "claude-5.6-sonnet",
		"opus":          "claude-5.6-opus-max",
		"codex":         "gpt-5.4-codex",
	} {
		rm, err := cuDrv.ResolveModel(ctx, query)
		if err != nil || rm.Enum != want {
			t.Errorf("cursor ResolveModel(%q) = (%+v, %v), want %q", query, rm, err, want)
		}
	}

	// Vertex MaaS driver picks newest ZDR-compliant model version for generic aliases.
	vmDrv := vertexmaas.New(staticVertexToken{},
		vertexmaas.WithEndpoint("https://example.invalid/v1"),
		vertexmaas.WithConfig(harness.Config{
			Options: map[string]any{
				"models": []lsclient.ModelInfo{
					{ModelEnum: "anthropic/claude-sonnet-4-6", Label: "Claude Sonnet 4.6"},
					{ModelEnum: "anthropic/claude-sonnet-5-6", Label: "Claude Sonnet 5.6"},
					{ModelEnum: "google/gemini-2.5-pro", Label: "Gemini 2.5 Pro"},
					{ModelEnum: "google/gemini-3.5-pro", Label: "Gemini 3.5 Pro"},
					{ModelEnum: "google/gemini-2.5-flash", Label: "Gemini 2.5 Flash"},
					{ModelEnum: "google/gemini-3.5-flash", Label: "Gemini 3.5 Flash"},
					{ModelEnum: "xai/grok-4", Label: "Grok 4"},
					{ModelEnum: "xai/grok-4.5", Label: "Grok 4.5"},
				},
			},
		}),
	)
	for query, want := range map[string]string{
		"sonnet": "anthropic/claude-sonnet-5-6",
		"pro":    "google/gemini-3.5-pro",
		"flash":  "google/gemini-3.5-flash",
		"grok":   "xai/grok-4.5",
	} {
		rm, err := vmDrv.ResolveModel(ctx, query)
		if err != nil || rm.Enum != want {
			t.Errorf("vertexmaas ResolveModel(%q) = (%+v, %v), want %q", query, rm, err, want)
		}
	}
}
