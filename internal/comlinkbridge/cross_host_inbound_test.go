package comlinkbridge

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type inboundHostFakeLS struct {
	*inboundRunnerMockLS
	hostKind  string
	models    []lsclient.ModelInfo
	modelsErr error
	resolveFn func(string) (lsclient.ResolvedModel, error)

	callMu  sync.Mutex
	queries []string
}

func newInboundHostFakeLS(hostKind string, models []lsclient.ModelInfo, resolveFn func(string) (lsclient.ResolvedModel, error)) *inboundHostFakeLS {
	return &inboundHostFakeLS{
		inboundRunnerMockLS: newInboundRunnerMockLS(hostKind),
		hostKind:            hostKind,
		models:              models,
		resolveFn:           resolveFn,
	}
}

func (f *inboundHostFakeLS) DriverMeta() harness.Meta {
	return harness.Meta{
		Name:         f.hostKind,
		Connected:    true,
		Capabilities: harness.Capabilities{ModelProfile: f.hostKind},
	}
}

func (f *inboundHostFakeLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	if f.modelsErr != nil {
		return nil, f.modelsErr
	}
	return slices.Clone(f.models), nil
}

func (f *inboundHostFakeLS) ResolveModel(_ context.Context, q string) (lsclient.ResolvedModel, error) {
	f.callMu.Lock()
	f.queries = append(f.queries, q)
	f.callMu.Unlock()
	if f.resolveFn != nil {
		return f.resolveFn(q)
	}
	return lsclient.ResolvedModel{}, errors.New("unsupported model: " + q)
}

func (f *inboundHostFakeLS) recordedQueries() []string {
	f.callMu.Lock()
	defer f.callMu.Unlock()
	return slices.Clone(f.queries)
}

func TestResolveInboundModel_AgyToCodexRejectsForeignEnum(t *testing.T) {
	codexModels := []lsclient.ModelInfo{
		{ModelEnum: "gpt-5.2-codex", Label: "GPT-5.2 Codex", IsDefault: true},
		{ModelEnum: "gpt-5.3-codex", Label: "GPT-5.3 Codex"},
		{ModelEnum: "gpt-5.4", Label: "GPT-5.4"},
	}
	ls := newInboundHostFakeLS(harness.HostCodex, codexModels, func(q string) (lsclient.ResolvedModel, error) {
		if q == "auto:complex" {
			return lsclient.ResolvedModel{Enum: "gpt-5.3-codex", Label: "GPT-5.3 Codex"}, nil
		}
		// Permissive echo for anything else to confirm incompatible inputs are skipped pre-call.
		return lsclient.ResolvedModel{Enum: q, Label: q}, nil
	})
	op := remoteOpMessage{
		ModelRequested: "pro-next",
		ModelEnum:      "MODEL_GEMINI_PRO_MAX",
		ModelLabel:     "Gemini Pro Max",
		CostTier:       swarm.CostTierComplex,
	}
	got := resolveInboundModel(context.Background(), ls, op, false)
	if got.Enum != "gpt-5.3-codex" {
		t.Fatalf("resolveInboundModel = %+v, want gpt-5.3-codex", got)
	}
	for _, q := range ls.recordedQueries() {
		if strings.Contains(strings.ToUpper(q), "MODEL_") || q == "pro-next" || q == "Gemini Pro Max" || q == "pro" || q == "flash" {
			t.Fatalf("unexpected foreign query sent to Codex driver: %q (all=%v)", q, ls.recordedQueries())
		}
	}

	att := buildInboundAttestation(op, got)
	if att == nil || att.ProviderFamily != "openai" || att.ModelID != "gpt-5.3-codex" || att.CostTier != swarm.CostTierComplex {
		t.Fatalf("buildInboundAttestation = %+v, want openai/gpt-5.3-codex/complex", att)
	}
}

func TestResolveInboundModel_CodexToAgyRejectsOpenAISlug(t *testing.T) {
	agyModels := []lsclient.ModelInfo{
		{ModelEnum: "MODEL_GEMINI_FLASH_NEXT", Label: "Gemini Flash Next"},
		{ModelEnum: "MODEL_GEMINI_PRO", Label: "Gemini Pro", IsDefault: true},
	}
	for _, slug := range []string{"gpt-5.4", "gpt-5.3-codex:high", "o3", "o4-mini", "codex-mini"} {
		t.Run(slug, func(t *testing.T) {
			ls := newInboundHostFakeLS(harness.HostAntigravity, agyModels, func(q string) (lsclient.ResolvedModel, error) {
				if swarm.IsCodexModelID(q) {
					t.Errorf("raw OpenAI slug %q leaked to Antigravity ResolveModel", q)
				}
				return lsclient.ResolvedModel{}, errors.New("not found")
			})
			op := remoteOpMessage{
				ModelRequested: slug,
				ModelEnum:      slug,
				ModelLabel:     "GPT Foreign",
				CostTier:       swarm.CostTierCritical,
			}
			got := resolveInboundModel(context.Background(), ls, op, false)
			if got.Enum != "MODEL_GEMINI_PRO" {
				t.Fatalf("resolveInboundModel(%q) = %+v, want MODEL_GEMINI_PRO", slug, got)
			}
			wantQueries := []string{"auto:critical", "auto"}
			if !slices.Equal(ls.recordedQueries(), wantQueries) {
				t.Fatalf("queries = %v, want %v", ls.recordedQueries(), wantQueries)
			}
			att := buildInboundAttestation(op, got)
			if att == nil || att.ProviderFamily != "google" || att.ModelID != "MODEL_GEMINI_PRO" || att.CostTier != swarm.CostTierComplex {
				t.Fatalf("buildInboundAttestation = %+v, want google/MODEL_GEMINI_PRO/complex (strictly from resolved)", att)
			}
		})
	}
}

func TestResolveInboundModel_ClaudeAcceptsLatestAlias(t *testing.T) {
	claudeModels := []lsclient.ModelInfo{
		{ModelEnum: "haiku", Label: "Claude Haiku"},
		{ModelEnum: "sonnet", Label: "Claude Sonnet"},
		{ModelEnum: "opus", Label: "Claude Opus", IsDefault: true},
	}
	ls := newInboundHostFakeLS(harness.HostClaude, claudeModels, func(q string) (lsclient.ResolvedModel, error) {
		if q == "cedar" || q == "cedar:high" {
			return lsclient.ResolvedModel{Enum: q, Label: "Claude cedar"}, nil
		}
		if q == "auto:critical" || q == "auto" {
			return lsclient.ResolvedModel{Enum: "opus", Label: "Claude Opus"}, nil
		}
		return lsclient.ResolvedModel{}, errors.New("missing " + q)
	})
	got := resolveInboundModel(context.Background(), ls, remoteOpMessage{ModelRequested: "cedar", CostTier: swarm.CostTierCritical}, false)
	if got.Enum != "cedar" {
		t.Fatalf("resolveInboundModel(cedar) = %+v, want cedar (not an opus fallback)", got)
	}
	gotEffort := resolveInboundModel(context.Background(), ls, remoteOpMessage{ModelRequested: "cedar:high"}, false)
	if gotEffort.Enum != "cedar:high" {
		t.Fatalf("resolveInboundModel(cedar:high) = %+v, want cedar:high", gotEffort)
	}
	// A Codex slug must still not be executed on the Claude host.
	gotForeign := resolveInboundModel(context.Background(), ls, remoteOpMessage{ModelRequested: "gpt-5.4", CostTier: swarm.CostTierCritical}, false)
	if gotForeign.Enum == "gpt-5.4" {
		t.Fatalf("Claude host accepted foreign model %+v", gotForeign)
	}
}

func TestResolveInboundModel_CursorToAgyAndForeignHosts(t *testing.T) {
	agyModels := []lsclient.ModelInfo{
		{ModelEnum: "MODEL_GEMINI_PRO", Label: "Gemini Pro", IsDefault: true},
		{ModelEnum: "MODEL_CLAUDE_SONNET", Label: "Claude 4.6 Sonnet"},
	}

	// Cursor composer slug and OpenCode provider/model slug never reach Antigravity ResolveModel.
	for _, foreign := range []string{"composer-2-fast", "openai/gpt-5.4"} {
		ls := newInboundHostFakeLS(harness.HostAntigravity, agyModels, func(q string) (lsclient.ResolvedModel, error) {
			if q == foreign {
				t.Errorf("foreign slug %q leaked to Antigravity ResolveModel", q)
			}
			return lsclient.ResolvedModel{}, errors.New("not found")
		})
		got := resolveInboundModel(context.Background(), ls, remoteOpMessage{ModelRequested: foreign, CostTier: swarm.CostTierTrivial}, false)
		if got.Enum != "MODEL_GEMINI_PRO" {
			t.Fatalf("Antigravity fallback for %q = %+v, want MODEL_GEMINI_PRO", foreign, got)
		}
	}

	// Cursor shared Claude slug resolves cleanly onto Antigravity's native enum.
	agyLS := newInboundHostFakeLS(harness.HostAntigravity, agyModels, func(q string) (lsclient.ResolvedModel, error) {
		if q == "claude-4.6-sonnet" {
			return lsclient.ResolvedModel{Enum: "MODEL_CLAUDE_SONNET", Label: "Claude 4.6 Sonnet"}, nil
		}
		return lsclient.ResolvedModel{}, errors.New("not found")
	})
	gotShared := resolveInboundModel(context.Background(), agyLS, remoteOpMessage{ModelRequested: "claude-4.6-sonnet"}, false)
	if gotShared.Enum != "MODEL_CLAUDE_SONNET" {
		t.Fatalf("got %+v, want MODEL_CLAUDE_SONNET", gotShared)
	}
	if att := buildInboundAttestation(remoteOpMessage{ModelRequested: "composer-2-fast", CostTier: swarm.CostTierTrivial}, gotShared); att == nil || att.ProviderFamily != "anthropic" || att.ModelID != "MODEL_CLAUDE_SONNET" {
		t.Fatalf("unexpected attestation: %+v", att)
	}

	// Non-Antigravity hosts reject MODEL_* enums and never query pro/flash.
	for _, tc := range []struct {
		host   string
		models []lsclient.ModelInfo
		want   string
	}{
		{
			host: harness.HostCursor,
			models: []lsclient.ModelInfo{
				{ModelEnum: "disabled-model", Disabled: true, IsDefault: true},
				{ModelEnum: "composer-2-fast", Label: "Composer 2 Fast"},
			},
			want: "composer-2-fast",
		},
		{
			host:   harness.HostClaude,
			models: []lsclient.ModelInfo{{ModelEnum: "claude-4.6-sonnet", Label: "Claude 4.6 Sonnet"}},
			want:   "claude-4.6-sonnet",
		},
		{
			host:   harness.HostOpenCode,
			models: []lsclient.ModelInfo{{ModelEnum: "anthropic/claude-sonnet-4-6", Label: "Claude Sonnet 4.6"}},
			want:   "anthropic/claude-sonnet-4-6",
		},
	} {
		t.Run("reject_model_enum_"+tc.host, func(t *testing.T) {
			ls := newInboundHostFakeLS(tc.host, tc.models, nil)
			op := remoteOpMessage{ModelRequested: "MODEL_CLAUDE_OPUS_HIGH", ModelEnum: "MODEL_CLAUDE_OPUS_HIGH", CostTier: swarm.CostTierComplex}
			got := resolveInboundModel(context.Background(), ls, op, true)
			if got.Enum != tc.want {
				t.Fatalf("%s got %+v, want %q", tc.host, got, tc.want)
			}
			wantQ := []string{"auto:complex", "auto"}
			if !slices.Equal(ls.recordedQueries(), wantQ) {
				t.Fatalf("%s queries = %v, want %v", tc.host, ls.recordedQueries(), wantQ)
			}
		})
	}
}

func TestResolveInboundModel_FallbackOrderNoProFlashOffAntigravity(t *testing.T) {
	// 1. auto:<cost_tier> fails -> auto succeeds.
	codexAuto := newInboundHostFakeLS(harness.HostCodex, []lsclient.ModelInfo{
		{ModelEnum: "gpt-5.2-codex", Label: "GPT-5.2 Codex", IsDefault: true},
	}, func(q string) (lsclient.ResolvedModel, error) {
		if q == "auto" {
			return lsclient.ResolvedModel{Enum: "gpt-5.4", Label: "GPT-5.4"}, nil
		}
		return lsclient.ResolvedModel{}, errors.New("miss")
	})
	got := resolveInboundModel(context.Background(), codexAuto, remoteOpMessage{CostTier: swarm.CostTierComplex}, false)
	if got.Enum != "gpt-5.4" || !slices.Equal(codexAuto.recordedQueries(), []string{"auto:complex", "auto"}) {
		t.Fatalf("got %+v queries=%v", got, codexAuto.recordedQueries())
	}

	// 2. Empty catalog off Antigravity returns empty ResolvedModel (no pro/flash), and attestation is nil.
	for _, host := range []string{harness.HostCodex, harness.HostCursor, harness.HostClaude, harness.HostOpenCode} {
		for _, isVer := range []bool{false, true} {
			ls := newInboundHostFakeLS(host, nil, nil)
			op := remoteOpMessage{ModelRequested: "MODEL_GEMINI_PRO", ModelEnum: "MODEL_GEMINI_PRO", CostTier: swarm.CostTierStandard}
			res := resolveInboundModel(context.Background(), ls, op, isVer)
			if res.Enum != "" || res.Label != "" {
				t.Fatalf("%s (verifier=%v) got %+v, want empty", host, isVer, res)
			}
			if slices.Contains(ls.recordedQueries(), "pro") || slices.Contains(ls.recordedQueries(), "flash") {
				t.Fatalf("%s queried hardcoded pro/flash: %v", host, ls.recordedQueries())
			}
			if att := buildInboundAttestation(op, res); att != nil {
				t.Fatalf("%s expected nil attestation for empty resolved model, got %+v", host, att)
			}
		}
	}

	// 3. Offline Antigravity (empty catalog) retains role default pro/flash compatibility.
	agyOffline := newInboundHostFakeLS(harness.HostAntigravity, nil, func(q string) (lsclient.ResolvedModel, error) {
		if q == "flash" {
			return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_FLASH_NEXT", Label: "Gemini Flash Next"}, nil
		}
		return lsclient.ResolvedModel{}, errors.New("offline")
	})
	gotVer := resolveInboundModel(context.Background(), agyOffline, remoteOpMessage{ModelRequested: "gpt-5.4"}, true)
	if gotVer.Enum != "MODEL_GEMINI_FLASH_NEXT" {
		t.Fatalf("offline Antigravity verifier = %+v, want MODEL_GEMINI_FLASH_NEXT", gotVer)
	}
}

func TestResolveInboundModel_RejectsEchoedAutoAndForeignResolvedEnum(t *testing.T) {
	codexModels := []lsclient.ModelInfo{{ModelEnum: "gpt-5.2-codex", Label: "GPT-5.2 Codex", IsDefault: true}}
	codexEcho := newInboundHostFakeLS(harness.HostCodex, codexModels, func(q string) (lsclient.ResolvedModel, error) {
		return lsclient.ResolvedModel{Enum: q, Label: q}, nil
	})
	got := resolveInboundModel(context.Background(), codexEcho, remoteOpMessage{ModelRequested: "auto:complex"}, false)
	if got.Enum != "gpt-5.2-codex" {
		t.Fatalf("expected echoed auto:complex/auto rejected on Codex, got %+v", got)
	}

	codexBad := newInboundHostFakeLS(harness.HostCodex, codexModels, func(string) (lsclient.ResolvedModel, error) {
		return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO", Label: "Gemini Pro"}, nil
	})
	gotBad := resolveInboundModel(context.Background(), codexBad, remoteOpMessage{ModelRequested: "gpt-5.4"}, false)
	if gotBad.Enum != "gpt-5.2-codex" {
		t.Fatalf("expected foreign MODEL_* resolved output rejected on Codex, got %+v", gotBad)
	}

	// Cursor explicitly permits literal "auto" as a resolved model enum.
	cursorAuto := newInboundHostFakeLS(harness.HostCursor, []lsclient.ModelInfo{{ModelEnum: "auto", Label: "Auto", IsDefault: true}}, func(q string) (lsclient.ResolvedModel, error) {
		if q == "auto" {
			return lsclient.ResolvedModel{Enum: "auto", Label: "Auto"}, nil
		}
		return lsclient.ResolvedModel{}, errors.New("miss")
	})
	gotCursor := resolveInboundModel(context.Background(), cursorAuto, remoteOpMessage{ModelRequested: "auto"}, false)
	if gotCursor.Enum != "auto" {
		t.Fatalf("expected literal auto accepted on Cursor, got %+v", gotCursor)
	}
}

func TestResolveInboundModel_TruthfulAttestationAndConcurrent(t *testing.T) {
	attComposer := buildInboundAttestation(
		remoteOpMessage{ModelRequested: "pro-next", ModelEnum: "MODEL_GEMINI_PRO", CostTier: swarm.CostTierCritical},
		lsclient.ResolvedModel{Enum: "composer-2-fast", Label: "Composer 2 Fast"},
	)
	if attComposer == nil || attComposer.ProviderFamily != "composer" || attComposer.ModelID != "composer-2-fast" {
		t.Fatalf("unexpected composer attestation: %+v", attComposer)
	}

	attOpenCode := buildInboundAttestation(
		remoteOpMessage{ModelRequested: "MODEL_GEMINI_PRO", CostTier: swarm.CostTierTrivial},
		lsclient.ResolvedModel{Enum: "deepseek/deepseek-r1", Label: "DeepSeek R1"},
	)
	if attOpenCode == nil || attOpenCode.ProviderFamily != "deepseek" || attOpenCode.ModelID != "deepseek/deepseek-r1" {
		t.Fatalf("unexpected opencode attestation: %+v", attOpenCode)
	}

	ls := newInboundHostFakeLS(harness.HostCodex, []lsclient.ModelInfo{
		{ModelEnum: "gpt-5.3-codex", Label: "GPT-5.3 Codex", IsDefault: true},
	}, func(q string) (lsclient.ResolvedModel, error) {
		if q == "auto:complex" {
			return lsclient.ResolvedModel{Enum: "gpt-5.3-codex", Label: "GPT-5.3 Codex"}, nil
		}
		return lsclient.ResolvedModel{}, errors.New("miss")
	})
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			op := remoteOpMessage{ModelRequested: "MODEL_GEMINI_PRO", CostTier: swarm.CostTierComplex}
			res := resolveInboundModel(context.Background(), ls, op, false)
			if res.Enum != "gpt-5.3-codex" {
				t.Errorf("concurrent resolve = %+v, want gpt-5.3-codex", res)
			}
			att := buildInboundAttestation(op, res)
			if att == nil || att.ProviderFamily != "openai" || att.ModelID != "gpt-5.3-codex" {
				t.Errorf("concurrent attestation = %+v", att)
			}
		}()
	}
	wg.Wait()
}
