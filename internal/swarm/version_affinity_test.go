package swarm

import (
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	"github.com/WillBeebe/nectere/v2/internal/swarm/internal/hostw5"
)

func TestClaude56Checkpoints(t *testing.T) {
	for enum, want := range map[string]string{
		"claude-opus-5-6":             "claude-opus-5.6",
		"anthropic/claude-sonnet-5-6": "claude-sonnet-5.6",
		"claude-haiku-5-6":            "claude-haiku-5.6",
		"claude-opus-5-5":             "claude-opus-5.5",
		"anthropic/claude-sonnet-5-5": "claude-sonnet-5.5",
		"claude-opus-5-7":             "claude-opus-5.7",
		"claude-sonnet-6-0":           "claude-sonnet-6.0",
		"claude-opus-6":               "claude-opus-6",
		"claude-opus-4-6":             "claude-4.6-opus",
		"claude-sonnet-4-5":           "claude-4.5-sonnet",
	} {
		if got := inferAnthropicCheckpointSlug(enum, tokenizeModelText(enum)); got != want {
			t.Errorf("checkpoint(%q) = %q, want %q", enum, got, want)
		}
	}
}

func TestVersionAwareCheckpointsAllHosts(t *testing.T) {
	for _, tc := range []struct {
		fn   func(string, string, string) string
		enum string
		want string
	}{
		{InferClaudeCheckpoint, "claude-opus-5-6", "claude-opus-5.6"},
		{InferClaudeCheckpoint, "claude-opus-6-1", "claude-opus-6.1"},
		{InferOpenCodeCheckpoint, "anthropic/claude-sonnet-5-6", "claude-sonnet-5.6"},
		{InferOpenCodeCheckpoint, "anthropic/claude-opus-5-7", "claude-opus-5.7"},
		{InferOpenCodeCheckpoint, "google/gemini-3.5-pro", "gemini-3.5-pro"},
		{InferOpenCodeCheckpoint, "google/gemini-4-flash", "gemini-4-flash"},
		{InferOpenCodeCheckpoint, "google/gemini-2.5-flash-lite", "gemini-2.5-flash-lite"},
		{InferOpenCodeCheckpoint, "openai/gpt-5.5", "gpt-5.5"},
		{InferCursorCheckpoint, "claude-5.6-opus-max", "claude-opus-5.6"},
		{InferCursorCheckpoint, "claude-5.6-sonnet", "claude-sonnet-5.6"},
		{InferCursorCheckpoint, "composer-2.5-fast", "composer-2.5"},
		{InferCursorCheckpoint, "composer-3-fast", "composer-3"},
		{InferCursorCheckpoint, "gemini-3.5-flash", "gemini-3.5-flash"},
		{InferCodexCheckpoint, "gpt-5.5", "gpt-5.5"},
		{InferCodexCheckpoint, "gpt-5-5", "gpt-5-5"},
		{InferCodexCheckpoint, "o5-mini", "o5-mini"},
	} {
		if got := tc.fn("", tc.enum, ""); got != tc.want {
			t.Errorf("checkpoint(%q) = %q, want %q", tc.enum, got, tc.want)
		}
	}
}

func TestOpenCodeAffinityPrefersClaude56(t *testing.T) {
	score := func(enum string, isDef bool) int {
		return openCodeCapabilityAffinity(lsclient.ModelInfo{ModelEnum: enum, IsDefault: isDef})
	}
	for _, line := range []string{"opus", "sonnet", "haiku"} {
		newer, older := "anthropic/claude-"+line+"-5-6", "anthropic/claude-"+line+"-5-5"
		if score(newer, false) <= score(older, true) {
			t.Errorf("%s (%d) must beat %s even when older is default (%d)", newer, score(newer, false), older, score(older, true))
		}
		future := "anthropic/claude-" + line + "-6-0"
		if score(future, false) <= score(newer, true) {
			t.Errorf("%s (%d) must beat %s (%d)", future, score(future, false), newer, score(newer, true))
		}
	}
	// Version progression works across Gemini, GPT, and other providers too.
	for _, pair := range [][2]string{
		{"google/gemini-3.5-flash", "google/gemini-3-flash"},
		{"google/gemini-3.5-pro", "google/gemini-3.1-pro"},
		{"google/gemini-4-flash-lite", "google/gemini-2.5-flash-lite"},
		{"openai/gpt-5.5", "openai/gpt-5.4"},
		{"openai/gpt-6.3-astra", "openai/gpt-5.5"},
		{"openai/gpt-5.4-codex", "openai/gpt-5.3-codex"},
		{"openai/gpt-6.2-sol", "openai/gpt-5.3-codex"},
		{"xai/grok-4.5", "xai/grok-4"},
	} {
		if score(pair[0], false) <= score(pair[1], true) {
			t.Errorf("opencode affinity %s (%d) must beat %s (%d)", pair[0], score(pair[0], false), pair[1], score(pair[1], true))
		}
	}
	// Cross-family tier ordering stays intact regardless of differing vendor version numbers.
	if score("google/gemini-3-flash", false) <= score("openai/gpt-5.2-codex", false) {
		t.Fatal("google/gemini-3-flash must stay above openai/gpt-5.2-codex")
	}
	if score("google/gemini-3.1-pro", false) <= score("openai/gpt-5.3-codex", false) {
		t.Fatal("google/gemini-3.1-pro must stay above openai/gpt-5.3-codex")
	}
	if score("anthropic/claude-opus-5-6", false) <= score("openai/gpt-6.3-astra", false) {
		t.Fatal("anthropic/claude-opus-5-6 must stay above openai/gpt-6.3-astra at Rank 4")
	}
}

func TestVersionAwareAffinity_ClaudeCodexCursor(t *testing.T) {
	// Claude: newer versions beat older defaults and ignore [1m] / dates.
	for _, pair := range [][2]lsclient.ModelInfo{
		{{ModelEnum: "claude-opus-5-6"}, {ModelEnum: "claude-opus-5-5", IsDefault: true}},
		{{ModelEnum: "claude-sonnet-5-6"}, {ModelEnum: "claude-sonnet-5-5", IsDefault: true}},
		{{ModelEnum: "claude-opus-6-0"}, {ModelEnum: "claude-opus-5-6", IsDefault: true}},
		{{ModelEnum: "claude-opus-5-6-20261201"}, {ModelEnum: "claude-opus-5-5-20261231"}},
		{{ModelEnum: "opus", Label: "Claude Opus 5.6"}, {ModelEnum: "opus[1m]", Label: "Claude Opus 5.6 (1M)"}},
		{{ModelEnum: "opus[1m]", Label: "Claude Opus 5.6 (1M)"}, {ModelEnum: "opus", Label: "Claude Opus 5.5", IsDefault: true}},
	} {
		a, b := claudeCapabilityAffinity(pair[0]), claudeCapabilityAffinity(pair[1])
		if a <= b {
			t.Errorf("claude affinity %+v (%d) must beat %+v (%d)", pair[0], a, pair[1], b)
		}
	}

	// Codex: newer GPT generations beat older defaults, GPT beats o-series, o4 beats o3, gpt-oss ignores 120b/20b.
	for _, pair := range [][2]lsclient.ModelInfo{
		{{ModelEnum: "gpt-5.5"}, {ModelEnum: "gpt-5.4", IsDefault: true}},
		{{ModelEnum: "gpt-5-5"}, {ModelEnum: "gpt-5.4", IsDefault: true}},
		{{ModelEnum: "gpt-6.3-astra"}, {ModelEnum: "gpt-6.2-astra", IsDefault: true}},
		{{ModelEnum: "gpt-6-luna"}, {ModelEnum: "gpt-5.6-luna", IsDefault: true}},
		{{ModelEnum: "gpt-5.1-codex-mini"}, {ModelEnum: "o4-mini", IsDefault: true}},
		{{ModelEnum: "o4-mini"}, {ModelEnum: "o3-mini", IsDefault: true}},
		{{ModelEnum: "gpt-5.3-codex"}, {ModelEnum: "gpt-oss-120b", IsDefault: true}},
	} {
		a, b := codexCapabilityAffinity(pair[0]), codexCapabilityAffinity(pair[1])
		if a <= b {
			t.Errorf("codex affinity %+v (%d) must beat %+v (%d)", pair[0], a, pair[1], b)
		}
	}

	// Cursor: newer Claude/Gemini/Composer/GPT versions beat older defaults and -max suffixes.
	for _, pair := range [][2]lsclient.ModelInfo{
		{{ModelEnum: "claude-5.6-opus-max"}, {ModelEnum: "claude-4.6-opus-max", IsDefault: true}},
		{{ModelEnum: "claude-5.6-opus"}, {ModelEnum: "claude-5.5-opus-max", IsDefault: true}},
		{{ModelEnum: "claude-5.6-opus-max"}, {ModelEnum: "claude-5.6-opus", IsDefault: true}},
		{{ModelEnum: "claude-5.6-sonnet"}, {ModelEnum: "claude-4.6-sonnet", IsDefault: true}},
		{{ModelEnum: "composer-3-fast"}, {ModelEnum: "composer-2-fast", IsDefault: true}},
		{{ModelEnum: "composer-2.5"}, {ModelEnum: "composer-2", IsDefault: true}},
		{{ModelEnum: "gemini-3.5-flash"}, {ModelEnum: "gemini-3-flash", IsDefault: true}},
		{{ModelEnum: "gpt-5.5"}, {ModelEnum: "gpt-5.4", IsDefault: true}},
		{{ModelEnum: "gpt-5.4-codex"}, {ModelEnum: "gpt-5.3-codex", IsDefault: true}},
	} {
		a, b := cursorCapabilityAffinity(pair[0]), cursorCapabilityAffinity(pair[1])
		if a <= b {
			t.Errorf("cursor affinity %+v (%d) must beat %+v (%d)", pair[0], a, pair[1], b)
		}
	}
}

func TestVersionAwareCascadeSelectionAcrossHosts(t *testing.T) {
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	r := now.Add(8 * time.Hour).UTC().Format(time.RFC3339)

	// OpenCode mixed 5.5 (default) + 5.6 catalog picks 5.6 for complex and critical.
	ocMixed := []lsclient.ModelInfo{
		{ModelEnum: "anthropic/claude-haiku-5-5", Label: "Claude Haiku 5.5", BucketID: "oc-anth", QuotaKnown: true, QuotaPct: 90, ResetTime: r},
		{ModelEnum: "google/gemini-3-flash", Label: "Gemini 3 Flash", BucketID: "oc-goog", QuotaKnown: true, QuotaPct: 90, ResetTime: r, IsDefault: true},
		{ModelEnum: "google/gemini-3.5-flash", Label: "Gemini 3.5 Flash", BucketID: "oc-goog", QuotaKnown: true, QuotaPct: 90, ResetTime: r},
		{ModelEnum: "anthropic/claude-sonnet-5-5", Label: "Claude Sonnet 5.5", BucketID: "oc-anth", QuotaKnown: true, QuotaPct: 90, ResetTime: r, IsDefault: true},
		{ModelEnum: "anthropic/claude-sonnet-5-6", Label: "Claude Sonnet 5.6", BucketID: "oc-anth", QuotaKnown: true, QuotaPct: 90, ResetTime: r},
		{ModelEnum: "anthropic/claude-opus-5-5", Label: "Claude Opus 5.5", BucketID: "oc-anth", QuotaKnown: true, QuotaPct: 90, ResetTime: r, IsDefault: true},
		{ModelEnum: "anthropic/claude-opus-5-6", Label: "Claude Opus 5.6", BucketID: "oc-anth", QuotaKnown: true, QuotaPct: 90, ResetTime: r},
	}
	for tier, want := range map[string]string{
		CostTierStandard: "google/gemini-3.5-flash",
		CostTierComplex:  "anthropic/claude-sonnet-5-6",
		CostTierCritical: "anthropic/claude-opus-5-6",
	} {
		dec, err := ResolveModelWithCascadeFromModels(ocMixed, CascadeRequest{
			Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: tier, ModelProfile: "opencode", Now: now,
		})
		if err != nil || dec.Resolved.Enum != want {
			t.Fatalf("opencode mixed %s = (%+v, %v), want %q", tier, dec, err, want)
		}
	}

	// Claude mixed 4.6/5.5/5.6 catalog picks 5.6.
	claudeMixed := []lsclient.ModelInfo{
		{ModelEnum: "claude-haiku-4-5", Label: "Claude Haiku 4.5", BucketID: "cl", QuotaKnown: true, QuotaPct: 90, ResetTime: r},
		{ModelEnum: "claude-haiku-5-5", Label: "Claude Haiku 5.5", BucketID: "cl", QuotaKnown: true, QuotaPct: 90, ResetTime: r},
		{ModelEnum: "claude-sonnet-5-5", Label: "Claude Sonnet 5.5", BucketID: "cl", QuotaKnown: true, QuotaPct: 90, ResetTime: r, IsDefault: true},
		{ModelEnum: "claude-sonnet-5-6", Label: "Claude Sonnet 5.6", BucketID: "cl", QuotaKnown: true, QuotaPct: 90, ResetTime: r},
		{ModelEnum: "claude-opus-5-5", Label: "Claude Opus 5.5", BucketID: "cl", QuotaKnown: true, QuotaPct: 90, ResetTime: r, IsDefault: true},
		{ModelEnum: "claude-opus-5-6", Label: "Claude Opus 5.6", BucketID: "cl", QuotaKnown: true, QuotaPct: 90, ResetTime: r},
	}
	for tier, want := range map[string]string{
		CostTierTrivial:  "claude-haiku-5-5",
		CostTierStandard: "claude-sonnet-5-6",
		CostTierComplex:  "claude-opus-5-6",
	} {
		dec, err := ResolveModelWithCascadeFromModels(claudeMixed, CascadeRequest{
			Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: tier, ModelProfile: "claude", Now: now,
		})
		if err != nil || dec.Resolved.Enum != want {
			t.Fatalf("claude mixed %s = (%+v, %v), want %q", tier, dec, err, want)
		}
	}

	// Cursor mixed 4.6/5.6 + Composer 2/3 catalog picks newer versions.
	cursorMixed := []lsclient.ModelInfo{
		{ModelEnum: "composer-2-fast", Label: "Composer 2 Fast", BucketID: "cu", QuotaKnown: true, QuotaPct: 90, ResetTime: r, IsDefault: true},
		{ModelEnum: "composer-3-fast", Label: "Composer 3 Fast", BucketID: "cu", QuotaKnown: true, QuotaPct: 90, ResetTime: r},
		{ModelEnum: "claude-4.6-sonnet", Label: "Claude 4.6 Sonnet", BucketID: "cu", QuotaKnown: true, QuotaPct: 90, ResetTime: r, IsDefault: true},
		{ModelEnum: "claude-5.6-sonnet", Label: "Claude 5.6 Sonnet", BucketID: "cu", QuotaKnown: true, QuotaPct: 90, ResetTime: r},
		{ModelEnum: "claude-4.6-opus-max", Label: "Claude 4.6 Opus Max", BucketID: "cu", QuotaKnown: true, QuotaPct: 90, ResetTime: r, IsDefault: true},
		{ModelEnum: "claude-5.6-opus-max", Label: "Claude 5.6 Opus Max", BucketID: "cu", QuotaKnown: true, QuotaPct: 90, ResetTime: r},
	}
	for tier, want := range map[string]string{
		CostTierTrivial:  "composer-3-fast",
		CostTierComplex:  "claude-5.6-sonnet",
		CostTierCritical: "claude-5.6-opus-max",
	} {
		dec, err := ResolveModelWithCascadeFromModels(cursorMixed, CascadeRequest{
			Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: tier, ModelProfile: "cursor", Now: now,
		})
		if err != nil || dec.Resolved.Enum != want {
			t.Fatalf("cursor mixed %s = (%+v, %v), want %q", tier, dec, err, want)
		}
	}
}

func TestVersionParserFari5AndGoFallbackParity(t *testing.T) {
	samples := []struct {
		input     string
		wantFound bool
		wantMaj   int
		wantMin   int
	}{
		{"anthropic/claude-opus-5-6", true, 5, 6},
		{"claude-5.6-sonnet", true, 5, 6},
		{"claude-opus-5-6-20261201", true, 5, 6},
		{"claude-opus-4-20250514", true, 4, 0},
		{"opus[1m] claude opus 4.6 (1m)", true, 4, 6},
		{"opus[1m] claude opus (1m)", false, 0, 0},
		{"openai/gpt-5.4", true, 5, 4},
		{"gpt-5-5", true, 5, 5},
		{"gpt-6-luna", true, 6, 0},
		{"gpt-4o", true, 4, 0},
		{"gpt-oss-120b", false, 0, 0},
		{"gpt-oss-20b", false, 0, 0},
		{"o4-mini", true, 4, 0},
		{"hello3", false, 0, 0},
		{strings.ToLower(testPlaceholderEnum("M7")), false, 0, 0},
		{"llama-3-70b", true, 3, 0},
		{"llama-3.3-70b", true, 3, 3},
		{"deepseek/deepseek-v3.2", true, 3, 2},
		{"composer-2.5-fast", true, 2, 5},
	}
	for _, tc := range samples {
		f5, err := hostw5.TryAppParseModelVersion(tc.input)
		if err != nil {
			t.Fatalf("TryAppParseModelVersion(%q) err=%v", tc.input, err)
		}
		goV := parseModelVersion(tc.input)
		if f5.Found != tc.wantFound || int(f5.Major) != tc.wantMaj || int(f5.Minor) != tc.wantMin {
			t.Errorf("hostw5(%q) = %+v, want found=%v (%d.%d)", tc.input, f5, tc.wantFound, tc.wantMaj, tc.wantMin)
		}
		if goV.found != f5.Found || goV.major != int(f5.Major) || goV.minor != int(f5.Minor) || goV.hasMinor != f5.HasMinor {
			t.Errorf("go/hostw5 mismatch on %q: go=%+v f5=%+v", tc.input, goV, f5)
		}
	}

	// Oversized (>512 bytes) strings force Go fallback and must match hostw5 scores identically.
	pad := strings.Repeat(" ", 520)
	for _, m := range []lsclient.ModelInfo{
		{ModelEnum: "anthropic/claude-opus-5-6", Label: "Claude Opus 5.6"},
		{ModelEnum: "claude-opus-5-6", Label: "Claude Opus 5.6"},
		{ModelEnum: "claude-5.6-opus-max", Label: "Claude 5.6 Opus Max"},
		{ModelEnum: "gpt-6.3-astra", Label: "GPT-6.3 Astra"},
	} {
		over := lsclient.ModelInfo{ModelEnum: m.ModelEnum, Label: m.Label + pad + "x", IsDefault: m.IsDefault}
		if got, want := openCodeCapabilityAffinity(over), openCodeCapabilityAffinity(m); got != want {
			t.Errorf("opencode oversized fallback mismatch for %q: got %d want %d", m.ModelEnum, got, want)
		}
		if got, want := claudeCapabilityAffinity(over), claudeCapabilityAffinity(m); got != want {
			t.Errorf("claude oversized fallback mismatch for %q: got %d want %d", m.ModelEnum, got, want)
		}
		if got, want := cursorCapabilityAffinity(over), cursorCapabilityAffinity(m); got != want {
			t.Errorf("cursor oversized fallback mismatch for %q: got %d want %d", m.ModelEnum, got, want)
		}
		if got, want := codexCapabilityAffinity(over), codexCapabilityAffinity(m); got != want {
			t.Errorf("codex oversized fallback mismatch for %q: got %d want %d", m.ModelEnum, got, want)
		}
	}
}

func TestClaude56ModelGuidesAndTapers(t *testing.T) {
	guideCat, err := modelguide.BuiltinCatalog()
	if err != nil {
		t.Fatalf("modelguide.BuiltinCatalog: %v", err)
	}
	for name, want := range map[string]string{
		"anthropic/claude-opus-5-6":   "claude-opus-5-5",
		"claude-opus-5-6":             "claude-opus-5-5",
		"claude-opus-5.6":             "claude-opus-5-5",
		"claude-5.6-opus":             "claude-opus-5-5",
		"anthropic/claude-sonnet-5-6": "claude-sonnet-5-5",
		"claude-sonnet-5-6":           "claude-sonnet-5-5",
		"claude-sonnet-5.6":           "claude-sonnet-5-5",
		"claude-5.6-sonnet":           "claude-sonnet-5-5",
	} {
		if got := guideCat.Match(name); got != want {
			t.Errorf("guideCat.Match(%q) = %q, want %q", name, got, want)
		}
	}

	taperCat, err := modeltaper.BuiltinCatalog()
	if err != nil {
		t.Fatalf("modeltaper.BuiltinCatalog: %v", err)
	}
	for name, want := range map[string]string{
		"anthropic/claude-opus-5-6":   "opus",
		"claude-opus-5-6":             "opus",
		"claude-opus-5.6":             "opus",
		"claude-5.6-opus":             "opus",
		"anthropic/claude-sonnet-5-6": "sonnet",
		"claude-sonnet-5-6":           "sonnet",
		"claude-sonnet-5.6":           "sonnet",
		"claude-5.6-sonnet":           "sonnet",
	} {
		if got := taperCat.Match(name); got != want {
			t.Errorf("taperCat.Match(%q) = %q, want %q", name, got, want)
		}
	}
}
