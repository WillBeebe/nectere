package swarm

import (
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/faricore/limits"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

type modelStringOracleCase struct {
	Input string `json:"input"`
	Want  bool   `json:"want"`
}

type cursorAutoOracleCase struct {
	ModelEnum string `json:"model_enum"`
	Label     string `json:"label"`
	Want      bool   `json:"want"`
}

func origHasAntigravityModelMarker(s string) bool {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return false
	}
	up := strings.ToUpper(trimmed)
	if strings.Contains(up, "MODEL_PLACEHOLDER_") || strings.Contains(up, "MODEL_CLAUDE_") || strings.Contains(up, "MODEL_SYNTH_") {
		return true
	}
	low := strings.ToLower(trimmed)
	switch low {
	case "flash-lite", "opus-low", "opus-medium", "opus-med", "opus-high", "opus-xhigh", "opus-max":
		return true
	}
	return containsAny(low,
		"flash-next", "flash next", "pro-next", "pro next", "pro-orchestrator", "pro orchestrator",
		"3.5-flash-lite", "3.5 flash lite", "4.0-flash-lite", "4.0 flash lite", "4-flash-lite", "4 flash lite",
		"opus 5.5 (",
	)
}

func origIsBareClaudeCLIAlias(low string) bool {
	switch low {
	case "haiku", "sonnet", "opus", "sonnet[1m]", "opus[1m]":
		return true
	default:
		return false
	}
}

func origIsCursorAutoModelInfo(m lsclient.ModelInfo) bool {
	e := strings.ToLower(strings.TrimSpace(m.ModelEnum))
	l := strings.ToLower(strings.TrimSpace(m.Label))
	return e == "auto" || (e == "" && l == "auto")
}

func origHasNonOpenCodeInternalMarker(s string) bool {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return false
	}
	if origHasAntigravityModelMarker(trimmed) {
		return true
	}
	low := strings.ToLower(trimmed)
	return strings.HasPrefix(low, "composer-") || low == "composer"
}

func modelMarkerOracleInputs() []string {
	return []string{
		"",
		"  ",
		"MODEL_SYNTH_EXAMPLE",
		"model_claude_sonnet",
		"prefix-model_synth_suffix",
		"MODEL_\u017fYNTH_test",
		"flash-lite",
		"  FLASH-LITE  ",
		"flash-lite-extra",
		"opus-low",
		"opus-medium",
		"opus-med",
		"opus-high",
		"opus-xhigh",
		"opus-max",
		"gemini-flash-next",
		"Gemini Flash Next",
		"pro-next",
		"pro next",
		"pro-orchestrator",
		"pro orchestrator",
		"gemini-3.5-flash-lite",
		"Gemini 3.5 Flash Lite",
		"4.0-flash-lite",
		"4.0 flash lite",
		"4-flash-lite",
		"4 flash lite",
		"Claude Opus 5.5 (Thinking)",
		"composer",
		"COMPOSER-2-fast",
		"my-composer-2",
		"anthropic/claude-opus-4-6",
		"haiku",
		"sonnet[1m]",
		"opus[1m]",
		"flash|next",
		"MODEL_|SYNTH_",
		"flash-next\xff",
		"\xff\xfe",
		string(makeASCIIRepeat('x', 2042)) + "flash-next" + string(makeASCIIRepeat('y', 500)),
		string(makeASCIIRepeat('x', 2040)) + "MODEL_PLACEHOLDER_" + string(makeASCIIRepeat('y', 500)),
		"composer-" + string(makeASCIIRepeat('z', 2500)),
		string(makeASCIIRepeat('a', 2049)) + "composer-2",
		"flash-lite" + string(makeASCIIRepeat('a', 2500)),
		"composer" + string(makeASCIIRepeat('a', 2500)),
	}
}

func buildAntigravityMarkerOracleCases() []modelStringOracleCase {
	inputs := modelMarkerOracleInputs()
	out := make([]modelStringOracleCase, 0, len(inputs))
	for _, in := range inputs {
		out = append(out, modelStringOracleCase{Input: in, Want: hasAntigravityModelMarker(in)})
	}
	return out
}

func buildBareClaudeOracleCases() []modelStringOracleCase {
	inputs := []string{
		"", " ", "haiku", "sonnet", "opus", "sonnet[1m]", "opus[1m]",
		"HAIKU", " haiku", "haiku ", "claude-sonnet-4-6", "opus[2m]",
		"haiku\x00", "opus\xff", "\xff\xfe",
		"haiku" + string(makeASCIIRepeat('x', 2100)),
		string(makeASCIIRepeat('a', 2049)),
	}
	out := make([]modelStringOracleCase, 0, len(inputs))
	for _, in := range inputs {
		out = append(out, modelStringOracleCase{Input: in, Want: isBareClaudeCLIAlias(in)})
	}
	return out
}

func buildCursorAutoOracleCases() []cursorAutoOracleCase {
	pairs := [][2]string{
		{"", ""},
		{"auto", ""},
		{" AUTO ", "Composer"},
		{"", "auto"},
		{"\u00a0", "\tAUTO\n"},
		{"composer-2", "auto"},
		{"auto-tier", "auto"},
		{"auto\x00", "auto"},
		{"", "auto\xff"},
		{"\xff", "\xfe"},
		{"auto" + string(makeASCIIRepeat('x', 2100)), "auto"},
		{"", "auto" + string(makeASCIIRepeat('x', 2100))},
		{string(makeASCIIRepeat(' ', 2100)), "auto"},
	}
	out := make([]cursorAutoOracleCase, 0, len(pairs))
	for _, p := range pairs {
		out = append(out, cursorAutoOracleCase{
			ModelEnum: p[0],
			Label:     p[1],
			Want:      isCursorAutoModelInfo(lsclient.ModelInfo{ModelEnum: p[0], Label: p[1]}),
		})
	}
	return out
}

func buildNonOpenCodeOracleCases() []modelStringOracleCase {
	inputs := modelMarkerOracleInputs()
	out := make([]modelStringOracleCase, 0, len(inputs))
	for _, in := range inputs {
		out = append(out, modelStringOracleCase{Input: in, Want: hasNonOpenCodeInternalMarker(in)})
	}
	return out
}

func TestHostModelMarkersAcrossInputWindows(t *testing.T) {
	n := limits.V1.InputTextBytes
	for _, tc := range []struct {
		name, input string
	}{
		{"upper phrase", strings.Repeat("x", n-4) + "model_placeholder_"},
		{"lower phrase", strings.Repeat("x", n-4) + "pro-orchestrator"},
		{"longer uppercase", strings.Repeat("İ", n/2+1) + "model_synth_"},
		{"longer lowercase", strings.Repeat("ſ", n/2+1) + "flash-next"},
		{"exact alias suffix", strings.Repeat("x", n) + "opus-high"},
		{"composer prefix", "composer-" + strings.Repeat("x", n)},
		{"composer suffix", strings.Repeat("x", n) + "composer-2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, want := hasAntigravityModelMarker(tc.input), origHasAntigravityModelMarker(tc.input); got != want {
				t.Errorf("Antigravity = %t, want %t", got, want)
			}
			if got, want := hasNonOpenCodeInternalMarker(tc.input), origHasNonOpenCodeInternalMarker(tc.input); got != want {
				t.Errorf("non-OpenCode = %t, want %t", got, want)
			}
		})
	}
}

func TestHostModelMarkersParityAndOracle(t *testing.T) {
	gAG := loadOrUpdateWaveBOracle(t, "has_antigravity_model_marker_oracle.json", buildAntigravityMarkerOracleCases)
	for i, tc := range gAG {
		if got := hasAntigravityModelMarker(tc.Input); got != tc.Want {
			t.Fatalf("goldenAG[%d] hasAntigravityModelMarker(%q) = %v, want %v", i, tc.Input, got, tc.Want)
		}
		if got, want := hasAntigravityModelMarker(tc.Input), origHasAntigravityModelMarker(tc.Input); got != want {
			t.Fatalf("goldenAG[%d] orig parity = %v, want %v", i, got, want)
		}
	}

	gClaude := loadOrUpdateWaveBOracle(t, "is_bare_claude_cli_alias_oracle.json", buildBareClaudeOracleCases)
	for i, tc := range gClaude {
		if got := isBareClaudeCLIAlias(tc.Input); got != tc.Want {
			t.Fatalf("goldenClaude[%d] isBareClaudeCLIAlias(%q) = %v, want %v", i, tc.Input, got, tc.Want)
		}
		if got, want := isBareClaudeCLIAlias(tc.Input), origIsBareClaudeCLIAlias(tc.Input); got != want {
			t.Fatalf("goldenClaude[%d] orig parity = %v, want %v", i, got, want)
		}
	}

	gCursor := loadOrUpdateWaveBOracle(t, "is_cursor_auto_model_info_oracle.json", buildCursorAutoOracleCases)
	for i, tc := range gCursor {
		m := lsclient.ModelInfo{ModelEnum: tc.ModelEnum, Label: tc.Label}
		if got := isCursorAutoModelInfo(m); got != tc.Want {
			t.Fatalf("goldenCursor[%d] isCursorAutoModelInfo(%q,%q) = %v, want %v", i, tc.ModelEnum, tc.Label, got, tc.Want)
		}
		if got, want := isCursorAutoModelInfo(m), origIsCursorAutoModelInfo(m); got != want {
			t.Fatalf("goldenCursor[%d] orig parity = %v, want %v", i, got, want)
		}
	}

	gOC := loadOrUpdateWaveBOracle(t, "has_non_opencode_internal_marker_oracle.json", buildNonOpenCodeOracleCases)
	for i, tc := range gOC {
		if got := hasNonOpenCodeInternalMarker(tc.Input); got != tc.Want {
			t.Fatalf("goldenOC[%d] hasNonOpenCodeInternalMarker(%q) = %v, want %v", i, tc.Input, got, tc.Want)
		}
		if got, want := hasNonOpenCodeInternalMarker(tc.Input), origHasNonOpenCodeInternalMarker(tc.Input); got != want {
			t.Fatalf("goldenOC[%d] orig parity = %v, want %v", i, got, want)
		}
	}

	rng := rand.New(rand.NewPCG(0x1104, 0x20261216))
	seeds := []string{
		"", "MODEL_PLACEHOLDER_x", "MODEL_CLAUDE_x", "MODEL_SYNTH_x", "MODEL_\u017fYNTH_x",
		"flash-lite", "opus-low", "opus-medium", "opus-med", "opus-high", "opus-xhigh", "opus-max",
		"flash-next", "flash next", "pro-next", "pro next", "pro-orchestrator", "pro orchestrator",
		"3.5-flash-lite", "3.5 flash lite", "4.0-flash-lite", "4.0 flash lite", "4-flash-lite", "4 flash lite",
		"opus 5.5 (", "composer", "composer-2-fast", "haiku", "sonnet", "opus", "sonnet[1m]", "opus[1m]", "auto",
	}
	corpus := waveBEdgeAndFuzzStrings(rng, seeds, 2400)
	for i, in := range corpus {
		if got, want := hasAntigravityModelMarker(in), origHasAntigravityModelMarker(in); got != want {
			t.Fatalf("corpus[%d] hasAntigravityModelMarker(len=%d %q) = %v, want %v", i, len(in), in[:min(len(in), 80)], got, want)
		}
		if got, want := isBareClaudeCLIAlias(in), origIsBareClaudeCLIAlias(in); got != want {
			t.Fatalf("corpus[%d] isBareClaudeCLIAlias(len=%d) = %v, want %v", i, len(in), got, want)
		}
		if got, want := hasNonOpenCodeInternalMarker(in), origHasNonOpenCodeInternalMarker(in); got != want {
			t.Fatalf("corpus[%d] hasNonOpenCodeInternalMarker(len=%d %q) = %v, want %v", i, len(in), in[:min(len(in), 80)], got, want)
		}
		other := corpus[(i*7+3)%len(corpus)]
		m := lsclient.ModelInfo{ModelEnum: in, Label: other}
		if got, want := isCursorAutoModelInfo(m), origIsCursorAutoModelInfo(m); got != want {
			t.Fatalf("corpus[%d] isCursorAutoModelInfo = %v, want %v", i, got, want)
		}
	}
}

func BenchmarkHasAntigravityModelMarkerOld(b *testing.B) {
	inputs := []string{"anthropic/claude-opus-4-6", "flash-lite", "Gemini Flash Next", "MODEL_SYNTH_EXAMPLE", "Claude Opus 5.5 (Thinking)", ""}
	b.ResetTimer()
	for i := range b.N {
		_ = origHasAntigravityModelMarker(inputs[i%len(inputs)])
	}
}

func BenchmarkHasAntigravityModelMarkerNew(b *testing.B) {
	inputs := []string{"anthropic/claude-opus-4-6", "flash-lite", "Gemini Flash Next", "MODEL_SYNTH_EXAMPLE", "Claude Opus 5.5 (Thinking)", ""}
	b.ResetTimer()
	for i := range b.N {
		_ = hasAntigravityModelMarker(inputs[i%len(inputs)])
	}
}

func BenchmarkIsBareClaudeCLIAliasOld(b *testing.B) {
	inputs := []string{"haiku", "sonnet", "opus", "sonnet[1m]", "claude-sonnet-4-6", ""}
	b.ResetTimer()
	for i := range b.N {
		_ = origIsBareClaudeCLIAlias(inputs[i%len(inputs)])
	}
}

func BenchmarkIsBareClaudeCLIAliasNew(b *testing.B) {
	inputs := []string{"haiku", "sonnet", "opus", "sonnet[1m]", "claude-sonnet-4-6", ""}
	b.ResetTimer()
	for i := range b.N {
		_ = isBareClaudeCLIAlias(inputs[i%len(inputs)])
	}
}

func BenchmarkIsCursorAutoModelInfoOld(b *testing.B) {
	inputs := []lsclient.ModelInfo{
		{ModelEnum: "auto", Label: "Auto"},
		{ModelEnum: "", Label: "auto"},
		{ModelEnum: "composer-2-fast", Label: "Composer 2 Fast"},
		{ModelEnum: "claude-4.6-sonnet", Label: "Claude 4.6 Sonnet"},
	}
	b.ResetTimer()
	for i := range b.N {
		_ = origIsCursorAutoModelInfo(inputs[i%len(inputs)])
	}
}

func BenchmarkIsCursorAutoModelInfoNew(b *testing.B) {
	inputs := []lsclient.ModelInfo{
		{ModelEnum: "auto", Label: "Auto"},
		{ModelEnum: "", Label: "auto"},
		{ModelEnum: "composer-2-fast", Label: "Composer 2 Fast"},
		{ModelEnum: "claude-4.6-sonnet", Label: "Claude 4.6 Sonnet"},
	}
	b.ResetTimer()
	for i := range b.N {
		_ = isCursorAutoModelInfo(inputs[i%len(inputs)])
	}
}

func BenchmarkHasNonOpenCodeInternalMarkerOld(b *testing.B) {
	inputs := []string{"anthropic/claude-opus-4-6", "composer-2-fast", "composer", "flash-next", "MODEL_CLAUDE_4", ""}
	b.ResetTimer()
	for i := range b.N {
		_ = origHasNonOpenCodeInternalMarker(inputs[i%len(inputs)])
	}
}

func BenchmarkHasNonOpenCodeInternalMarkerNew(b *testing.B) {
	inputs := []string{"anthropic/claude-opus-4-6", "composer-2-fast", "composer", "flash-next", "MODEL_CLAUDE_4", ""}
	b.ResetTimer()
	for i := range b.N {
		_ = hasNonOpenCodeInternalMarker(inputs[i%len(inputs)])
	}
}
