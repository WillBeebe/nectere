package cursor

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

const observedGrokListModelsOutput = "\x1b[1mAvailable models:\x1b[0m\n" +
	"auto - Auto\n" +
	"composer-2-fast - Composer 2 Fast\n" +
	"gemini-3-flash - Gemini 3 Flash\n" +
	"claude-4.6-sonnet - Claude 4.6 Sonnet\n" +
	"claude-4.6-sonnet-high - Claude 4.6 Sonnet (high)\n" +
	"claude-4.6-opus-max - Claude 4.6 Opus Max\n" +
	"gpt-5.3-codex - GPT-5.3 Codex\n" +
	"gpt-5.3-codex-xhigh - GPT-5.3 Codex (xhigh)\n" +
	"gpt-5.4 - GPT-5.4\n" +
	"* grok-4.7 (default)\n"

func flagValue(args []string, flag string) (string, bool) {
	for i := 0; i < len(args)-1; i++ {
		if args[i] == flag {
			return args[i+1], true
		}
	}
	return "", false
}

func TestGrok47CatalogAndStreamParsing(t *testing.T) {
	models := parseListModelsOutput([]byte(observedGrokListModelsOutput))
	if len(models) != 10 {
		t.Fatalf("parseListModelsOutput len = %d, want 10: %+v", len(models), models)
	}

	var grok *lsclient.ModelInfo
	for i := range models {
		if models[i].ModelEnum == "grok-4.7" {
			grok = &models[i]
			break
		}
	}
	if grok == nil {
		t.Fatalf("parsed catalog missing grok-4.7: %+v", models)
	}
	if !grok.IsDefault || grok.Label != "grok-4.7" {
		t.Fatalf("grok-4.7 entry = %+v, want IsDefault=true Label=%q", *grok, "grok-4.7")
	}

	// Verify labeled default form as well.
	labeled := parseListModelsOutput([]byte("* grok-4.7 - Grok 4.7 (default)\n"))
	if len(labeled) != 1 || labeled[0].ModelEnum != "grok-4.7" || labeled[0].Label != "Grok 4.7" || !labeled[0].IsDefault {
		t.Fatalf("parseListModelsOutput labeled grok-4.7 = %+v", labeled)
	}

	// Verify stream NDJSON parsing with grok-4.7 init/assistant/result lines.
	initEv, ok := parseCursorStreamLine([]byte(`{"type":"system","subtype":"init","session_id":"sess-grok","model":"grok-4.7"}`))
	if !ok || initEv.Type != "system" || initEv.Subtype != "init" || initEv.SessionID != "sess-grok" || initEv.Model != "grok-4.7" {
		t.Fatalf("parseCursorStreamLine(init) = (%+v, %v)", initEv, ok)
	}
	asstEv, ok := parseCursorStreamLine([]byte(`{"type":"assistant","timestamp_ms":1,"message":{"role":"assistant","content":[{"type":"text","text":"grok ok"}]}}`))
	if !ok || asstEv.Type != "assistant" || !asstEv.IsDelta || asstEv.Text != "grok ok" {
		t.Fatalf("parseCursorStreamLine(assistant) = (%+v, %v)", asstEv, ok)
	}
	resEv, ok := parseCursorStreamLine([]byte(`{"type":"result","subtype":"success","result":"grok ok","usage":{"inputTokens":12,"outputTokens":8,"reasoningTokens":24}}`))
	if !ok || resEv.Type != "result" || resEv.Usage == nil || resEv.Usage.ThinkingTokens != 24 {
		t.Fatalf("parseCursorStreamLine(result) = (%+v, %v)", resEv, ok)
	}
}

func TestGrok47ResolveModelPreservesEffort(t *testing.T) {
	catalog := parseListModelsOutput([]byte(observedGrokListModelsOutput))

	cases := []struct {
		query     string
		wantEnum  string
		wantLabel string
	}{
		{query: "grok-4.7", wantEnum: "grok-4.7", wantLabel: "grok-4.7"},
		{query: "grok-4.7:medium", wantEnum: "grok-4.7:medium", wantLabel: "grok-4.7 (medium)"},
		{query: "grok-4.7:max", wantEnum: "grok-4.7:max", wantLabel: "grok-4.7 (max)"},
		{query: "grok-4.7@medium", wantEnum: "grok-4.7:medium", wantLabel: "grok-4.7 (medium)"},
		{query: "grok-4.7@max", wantEnum: "grok-4.7:max", wantLabel: "grok-4.7 (max)"},
		{query: "grok-4.7:med", wantEnum: "grok-4.7:medium", wantLabel: "grok-4.7 (medium)"},
		{query: "grok-4.7@med", wantEnum: "grok-4.7:medium", wantLabel: "grok-4.7 (medium)"},
		{query: "Grok-4.7:MAX", wantEnum: "grok-4.7:max", wantLabel: "grok-4.7 (max)"},
		{query: "GROK-4.7@Medium", wantEnum: "grok-4.7:medium", wantLabel: "grok-4.7 (medium)"},
		// Unsupported reasoning effort values fall back to plain grok-4.7.
		{query: "grok-4.7:high", wantEnum: "grok-4.7", wantLabel: "grok-4.7"},
		{query: "grok-4.7:low", wantEnum: "grok-4.7", wantLabel: "grok-4.7"},
	}

	for _, tc := range cases {
		t.Run(tc.query, func(t *testing.T) {
			rm, err := resolveCursorModelFromCatalog(tc.query, catalog)
			if err != nil {
				t.Fatalf("resolveCursorModelFromCatalog(%q) err = %v", tc.query, err)
			}
			if rm.Enum != tc.wantEnum || rm.Label != tc.wantLabel || rm.Warning != "" {
				t.Fatalf("resolveCursorModelFromCatalog(%q) = %+v, want Enum=%q Label=%q Warning=%q",
					tc.query, rm, tc.wantEnum, tc.wantLabel, "")
			}
		})
	}

	// Disabled grok-4.7 still preserves explicit effort and surfaces disabled warning.
	disabledCatalog := []lsclient.ModelInfo{
		{ModelEnum: "grok-4.7", Label: "Grok 4.7", Disabled: true},
	}
	rmDisabled, err := resolveCursorModelFromCatalog("grok-4.7:max", disabledCatalog)
	if err != nil || rmDisabled.Enum != "grok-4.7:max" || rmDisabled.Label != "Grok 4.7 (max)" || !strings.Contains(rmDisabled.Warning, "disabled") {
		t.Fatalf("disabled grok-4.7:max = %+v err=%v", rmDisabled, err)
	}

	// If catalog explicitly defines an effort-in-ID variant like grok-4.7-max, keep it intact.
	effortInIDCatalog := []lsclient.ModelInfo{
		{ModelEnum: "grok-4.7", Label: "Grok 4.7", IsDefault: true},
		{ModelEnum: "grok-4.7-max", Label: "Grok 4.7 Max"},
	}
	rmEffortInID, err := resolveCursorModelFromCatalog("grok-4.7:max", effortInIDCatalog)
	if err != nil || rmEffortInID.Enum != "grok-4.7-max" {
		t.Fatalf("effort-in-ID grok-4.7-max = %+v err=%v, want Enum=grok-4.7-max", rmEffortInID, err)
	}

	// Catalog-absent passthrough preserves normalized grok-4.7 effort with catalog warning.
	for _, tc := range []struct {
		query    string
		wantEnum string
	}{
		{"grok-4.7:medium", "grok-4.7:medium"},
		{"grok-4.7@max", "grok-4.7:max"},
		{"grok-4.7", "grok-4.7"},
	} {
		rm, err := resolveCursorModelFromCatalog(tc.query, staticCursorCatalog())
		if err != nil || rm.Enum != tc.wantEnum || rm.Warning == "" {
			t.Fatalf("static catalog resolve(%q) = %+v err=%v, want Enum=%q with warning", tc.query, rm, err, tc.wantEnum)
		}
	}
}

func TestGrok47NonRegressionForOtherModelsResolution(t *testing.T) {
	catalog := parseListModelsOutput([]byte(observedGrokListModelsOutput))

	cases := []struct {
		query    string
		wantEnum string
	}{
		// Existing effort-in-ID models remain completely intact.
		{"claude-4.6-opus-max", "claude-4.6-opus-max"},
		{"claude-4.6-opus:max", "claude-4.6-opus-max"},
		{"claude-4.6-opus@max", "claude-4.6-opus-max"},
		{"claude-4.6-sonnet-high", "claude-4.6-sonnet-high"},
		{"claude-4.6-sonnet:high", "claude-4.6-sonnet-high"},
		{"claude-4.6-sonnet@high", "claude-4.6-sonnet-high"},
		{"gpt-5.3-codex-xhigh", "gpt-5.3-codex-xhigh"},
		{"gpt-5.3-codex:xhigh", "gpt-5.3-codex-xhigh"},
		{"composer-2-fast", "composer-2-fast"},
		// Other models without matching effort-in-ID entry remain unchanged (base ID only).
		{"claude-4.6-sonnet:medium", "claude-4.6-sonnet"},
		{"gpt-5.4:max", "gpt-5.4"},
		{"gpt-5.4@medium", "gpt-5.4"},
		{"gemini-3-flash:medium", "gemini-3-flash"},
		// Auto tiers remain unchanged.
		{"auto:trivial", "composer-2-fast"},
		{"auto:standard", "gemini-3-flash"},
		{"auto:complex", "claude-4.6-sonnet"},
		{"auto:critical", "claude-4.6-opus-max"},
	}

	for _, tc := range cases {
		t.Run(tc.query, func(t *testing.T) {
			rm, err := resolveCursorModelFromCatalog(tc.query, catalog)
			if err != nil {
				t.Fatalf("resolveCursorModelFromCatalog(%q) err = %v", tc.query, err)
			}
			if rm.Enum != tc.wantEnum {
				t.Fatalf("resolveCursorModelFromCatalog(%q) Enum = %q, want %q", tc.query, rm.Enum, tc.wantEnum)
			}
		})
	}
}

func TestGrok47BuildCLIArgsAndNonRegression(t *testing.T) {
	cases := []struct {
		name       string
		model      string
		wantModel  string
		wantEffort string
	}{
		{name: "grok colon medium", model: "grok-4.7:medium", wantModel: "grok-4.7", wantEffort: "medium"},
		{name: "grok colon max", model: "grok-4.7:max", wantModel: "grok-4.7", wantEffort: "max"},
		{name: "grok at medium", model: "grok-4.7@medium", wantModel: "grok-4.7", wantEffort: "medium"},
		{name: "grok at max", model: "grok-4.7@max", wantModel: "grok-4.7", wantEffort: "max"},
		{name: "grok colon med", model: "grok-4.7:med", wantModel: "grok-4.7", wantEffort: "medium"},
		{name: "grok at med", model: "grok-4.7@med", wantModel: "grok-4.7", wantEffort: "medium"},
		{name: "grok mixed case max", model: "Grok-4.7:MAX", wantModel: "grok-4.7", wantEffort: "max"},
		{name: "grok plain", model: "grok-4.7", wantModel: "grok-4.7", wantEffort: ""},
		{name: "effort in id opus max", model: "claude-4.6-opus-max", wantModel: "claude-4.6-opus-max", wantEffort: ""},
		{name: "effort in id sonnet high", model: "claude-4.6-sonnet-high", wantModel: "claude-4.6-sonnet-high", wantEffort: ""},
		{name: "effort in id codex xhigh", model: "gpt-5.3-codex-xhigh", wantModel: "gpt-5.3-codex-xhigh", wantEffort: ""},
		{name: "effort in id composer fast", model: "composer-2-fast", wantModel: "composer-2-fast", wantEffort: ""},
		{name: "other model plain", model: "gpt-5.4", wantModel: "gpt-5.4", wantEffort: ""},
		{name: "other model colon untouched", model: "claude-4.6-sonnet:high", wantModel: "claude-4.6-sonnet:high", wantEffort: ""},
		{name: "empty model", model: "", wantModel: "", wantEffort: ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			args := BuildCLIArgs(TurnRequest{
				SessionID: "sess-1",
				Model:     tc.model,
				Prompt:    "hello",
			}, nil)

			gotModel, hasModel := flagValue(args, "--model")
			if tc.wantModel == "" {
				if hasModel {
					t.Fatalf("unexpected --model %q in args %v", gotModel, args)
				}
			} else if !hasModel || gotModel != tc.wantModel {
				t.Fatalf("--model = (%q, %v), want (%q, true) in args %v", gotModel, hasModel, tc.wantModel, args)
			}

			gotEffort, hasEffort := flagValue(args, "--reasoning-effort")
			if tc.wantEffort == "" {
				if hasEffort || slices.Contains(args, "--reasoning-effort") {
					t.Fatalf("unexpected --reasoning-effort in args %v", args)
				}
			} else {
				if !hasEffort || gotEffort != tc.wantEffort {
					t.Fatalf("--reasoning-effort = (%q, %v), want (%q, true) in args %v", gotEffort, hasEffort, tc.wantEffort, args)
				}
				// Verify --reasoning-effort immediately follows --model <id>.
				idx := slices.Index(args, "--model")
				if idx < 0 || idx+3 >= len(args) || args[idx+1] != tc.wantModel || args[idx+2] != "--reasoning-effort" || args[idx+3] != tc.wantEffort {
					t.Fatalf("expected adjacent --model %s --reasoning-effort %s in args %v", tc.wantModel, tc.wantEffort, args)
				}
			}
		})
	}
}

func TestGrok47DriverEndToEndResolveToCLIArgs(t *testing.T) {
	catalog := parseListModelsOutput([]byte(observedGrokListModelsOutput))
	tr := &mockTransport{
		models: catalog,
		turnHandler: func(req TurnRequest) (TurnStream, error) {
			return newMockTurnStream(
				TurnEvent{Type: "system", Subtype: "init", SessionID: req.SessionID, Model: "grok-4.7"},
				TurnEvent{Type: "assistant", Text: "done", Status: "completed"},
				TurnEvent{Type: "result", Subtype: "success", Text: "done"},
			), nil
		},
	}

	drvRaw, err := harness.Open(context.Background(), harness.Config{
		Host:    harness.HostCursor,
		DataDir: t.TempDir(),
		Options: map[string]any{"transport": tr},
	})
	if err != nil {
		t.Fatalf("harness.Open err = %v", err)
	}
	drv := drvRaw.(*Driver)
	t.Cleanup(func() { _ = drv.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for _, tc := range []struct {
		query      string
		wantEnum   string
		wantEffort string
	}{
		{query: "grok-4.7:max", wantEnum: "grok-4.7:max", wantEffort: "max"},
		{query: "grok-4.7@medium", wantEnum: "grok-4.7:medium", wantEffort: "medium"},
	} {
		rm, err := drv.ResolveModel(ctx, tc.query)
		if err != nil {
			t.Fatalf("ResolveModel(%q) err = %v", tc.query, err)
		}
		if rm.Enum != tc.wantEnum || rm.Warning != "" {
			t.Fatalf("ResolveModel(%q) = %+v, want Enum=%q Warning=%q", tc.query, rm, tc.wantEnum, "")
		}

		sid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
			AgentName:      "nexum-worker",
			RequestedModel: rm.Enum,
		})
		if err != nil {
			t.Fatalf("StartCascade(%q) err = %v", tc.query, err)
		}

		// Execute two consecutive turns to verify system/init model="grok-4.7" does not strip saved effort.
		for _, prompt := range []string{"turn 1", "turn 2"} {
			if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
				CascadeID: sid,
				Prompt:    prompt,
			}); err != nil {
				t.Fatalf("SendUserCascadeMessage(%q, %q) err = %v", tc.query, prompt, err)
			}
			if _, err := drv.WaitForConversationFullyIdle(ctx, sid, true); err != nil {
				t.Fatalf("WaitForConversationFullyIdle(%q, %q) err = %v", tc.query, prompt, err)
			}
		}

		tr.mu.Lock()
		reqs := slices.Clone(tr.turnReqs[len(tr.turnReqs)-2:])
		tr.mu.Unlock()
		for i, req := range reqs {
			if req.Model != tc.wantEnum {
				t.Fatalf("query=%q turn[%d] req.Model = %q, want %q", tc.query, i, req.Model, tc.wantEnum)
			}
			args := BuildCLIArgs(req, nil)
			gotModel, okM := flagValue(args, "--model")
			gotEffort, okE := flagValue(args, "--reasoning-effort")
			if !okM || gotModel != "grok-4.7" || !okE || gotEffort != tc.wantEffort {
				t.Fatalf("query=%q turn[%d] BuildCLIArgs = %v, want --model grok-4.7 --reasoning-effort %s",
					tc.query, i, args, tc.wantEffort)
			}
		}
	}
}
