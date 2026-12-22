package swarm

import (
	"errors"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestAutoEnrollXAIAndGrokModels(t *testing.T) {
	tests := []struct {
		name       string
		info       lsclient.ModelInfo
		wantFamily string
	}{
		{
			name: "xai prefixed grok-4",
			info: lsclient.ModelInfo{
				Label:     "Grok 4",
				ModelEnum: "xai/grok-4",
			},
			wantFamily: "xai",
		},
		{
			name: "bare grok-3-fast",
			info: lsclient.ModelInfo{
				Label:     "Grok 3 Fast",
				ModelEnum: "grok-3-fast",
			},
			wantFamily: "xai",
		},
		{
			name: "grok-lite must not classify as google lite",
			info: lsclient.ModelInfo{
				Label:     "Grok 3 Lite",
				ModelEnum: "grok-3-lite",
			},
			wantFamily: "xai",
		},
		{
			name: "vertex maas xai publisher path",
			info: lsclient.ModelInfo{
				Label:     "Partner Reasoning Model",
				ModelEnum: "publishers/xai/models/grok-4-maas",
			},
			wantFamily: "xai",
		},
		{
			name: "xai identified via AliasHints",
			info: lsclient.ModelInfo{
				Label:      "Custom Endpoint",
				ModelEnum:  "custom-fast-model",
				AliasHints: []string{"xai/grok-4-heavy"},
			},
			wantFamily: "xai",
		},
		{
			name: "vertexai substring in google gemini must stay google",
			info: lsclient.ModelInfo{
				Label:     "Gemini 2.5 Flash Lite",
				ModelEnum: "vertexai/google/gemini-2.5-flash-lite",
			},
			wantFamily: "google",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			entry := AutoEnrollModel(tc.info)
			if entry.family != tc.wantFamily {
				t.Fatalf("AutoEnrollModel(%+v).family = %q, want %q", tc.info, entry.family, tc.wantFamily)
			}
			gotInf := inferModelFamily(tc.info.Label, tc.info.ModelEnum, "")
			if len(tc.info.AliasHints) == 0 && gotInf != tc.wantFamily {
				t.Fatalf("inferModelFamily(%q, %q) = %q, want %q", tc.info.Label, tc.info.ModelEnum, gotInf, tc.wantFamily)
			}
		})
	}

	cp := currentCompiledProfile()
	if cp.hasExplicitNonGoogleMarker("vertexai/google/gemini-2.5-flash-lite") {
		t.Fatalf("hasExplicitNonGoogleMarker false-matched 'vertexai' substring for xai")
	}
	if !cp.hasExplicitNonGoogleMarker("xai/grok-4") {
		t.Fatalf("hasExplicitNonGoogleMarker did not recognize 'xai/grok-4'")
	}
	if IsCodexModelID("xai/grok-4") || IsCodexModelID("grok-3") {
		t.Fatalf("xAI/Grok models must not be classified as Codex/OpenAI models")
	}
}

func TestInferCodexGPT6AndOSSModels(t *testing.T) {
	tests := []struct {
		name           string
		label          string
		enum           string
		requested      string
		wantRank       int
		wantOK         bool
		wantCheckpoint string
	}{
		{
			name:           "gpt-6.3-astra enum",
			label:          "GPT-6.3 Astra",
			enum:           "gpt-6.3-astra",
			wantRank:       4,
			wantOK:         true,
			wantCheckpoint: "gpt-6.3-astra",
		},
		{
			name:           "gpt-6.3-astra provider prefixed with effort",
			label:          "GPT-6.3 Astra",
			enum:           "openai/gpt-6.3-astra-xhigh",
			wantRank:       4,
			wantOK:         true,
			wantCheckpoint: "gpt-6.3-astra",
		},
		{
			name:           "gpt-6.2-sol",
			label:          "GPT-6.2 Sol",
			enum:           "gpt-6.2-sol",
			wantRank:       3,
			wantOK:         true,
			wantCheckpoint: "gpt-6.2-sol",
		},
		{
			name:           "gpt-6.1-terra",
			label:          "GPT-6.1 Terra",
			enum:           "gpt-6.1-terra",
			wantRank:       2,
			wantOK:         true,
			wantCheckpoint: "gpt-6.1-terra",
		},
		{
			name:           "gpt-6-luna",
			label:          "GPT-6 Luna",
			enum:           "gpt-6-luna",
			wantRank:       1,
			wantOK:         true,
			wantCheckpoint: "gpt-6-luna",
		},
		{
			name:           "gpt-6-luna requested only",
			requested:      "gpt-6-luna",
			wantRank:       1,
			wantOK:         true,
			wantCheckpoint: "gpt-6-luna",
		},
		{
			name:           "gpt-oss-120b maas",
			label:          "GPT-OSS 120B",
			enum:           "openai/gpt-oss-120b-maas",
			wantRank:       3,
			wantOK:         true,
			wantCheckpoint: "gpt-oss-120b",
		},
		{
			name:           "gpt-oss-20b maas",
			label:          "GPT-OSS 20B",
			enum:           "publishers/openai/models/gpt-oss-20b-maas",
			wantRank:       1,
			wantOK:         true,
			wantCheckpoint: "gpt-oss-20b",
		},
		{
			name:           "gpt-oss generic",
			label:          "GPT-OSS",
			enum:           "gpt-oss",
			wantRank:       2,
			wantOK:         true,
			wantCheckpoint: "gpt-oss",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rk, ok := InferCodexModelRank(tc.label, tc.enum, tc.requested)
			if ok != tc.wantOK || rk != tc.wantRank {
				t.Fatalf("InferCodexModelRank(%q, %q, %q) = (%d, %v), want (%d, %v)",
					tc.label, tc.enum, tc.requested, rk, ok, tc.wantRank, tc.wantOK)
			}
			ckpt := InferCodexCheckpoint(tc.label, tc.enum, tc.requested)
			if ckpt != tc.wantCheckpoint {
				t.Fatalf("InferCodexCheckpoint(%q, %q, %q) = %q, want %q",
					tc.label, tc.enum, tc.requested, ckpt, tc.wantCheckpoint)
			}
		})
	}
}

func TestCrossFamilyGrokPairsWithGoogle(t *testing.T) {
	if got := CrossFamilyPair("xai"); got != "google" {
		t.Fatalf("CrossFamilyPair(xai) = %q, want google", got)
	}
	if got := CrossFamilyPair("xai/grok-4"); got != "google" {
		t.Fatalf("CrossFamilyPair(xai/grok-4) = %q, want google", got)
	}
	if got := CrossFamilyPair("google"); got != "anthropic" {
		t.Fatalf("CrossFamilyPair(google) = %q, want anthropic", got)
	}
	if !AreCrossFamily("xai/grok-4", "google/gemini-2.5-pro") {
		t.Fatalf("expected xai/grok-4 and google/gemini-2.5-pro to pair cross-family")
	}
	if !AreCrossFamily("grok-3", "gemini-3-flash") {
		t.Fatalf("expected grok-3 and gemini-3-flash to pair cross-family")
	}
	if AreCrossFamily("xai/grok-4", "grok-3") {
		t.Fatalf("two xai/grok models must not pair cross-family")
	}

	if got := SpilloverModel("xai/grok-4", "google", nil); got == "" {
		t.Fatalf("expected non-empty Google spillover model for xai/grok-4, got empty")
	}

	h := newTestHarness(t)
	h.ls.setModels([]lsclient.ModelInfo{
		{Label: "Gemini Pro Max", ModelEnum: "MODEL_GEMINI_PRO_MAX"},
		{Label: "Gemini Pro", ModelEnum: "MODEL_GEMINI_PRO"},
		{Label: "Grok 4", ModelEnum: "xai/grok-4"},
		{Label: "Grok 3", ModelEnum: "grok-3"},
		{Label: "Claude Opus (High)", ModelEnum: "MODEL_CLAUDE_OPUS_HIGH"},
	})
	f := h.initSwarm("conv-coord-cf-xai", "Cross-Family xAI+Google", "Verify xai pairs cross-family with google", func(r *InitSwarmRequest) {
		r.DefaultWitnessStrategy = "cross_family"
		r.DefaultWitnessCount = 2
	})
	w := f.spawn("w1", RoleWorker, "pro")
	vGoog := f.spawn("v_goog", RoleVerifier, "pro")
	vXAI := f.spawn("v_xai", RoleVerifier, "xai/grok-4", func(r *SpawnMemberRequest) { r.ExplicitModelPin = true })
	if vGoog.ModelFamily != "google" {
		t.Fatalf("v_goog.ModelFamily = %q, want google", vGoog.ModelFamily)
	}
	if vXAI.ModelFamily != "xai" {
		t.Fatalf("v_xai.ModelFamily = %q, want xai", vXAI.ModelFamily)
	}

	f.task("pair-task", "Verify xai pairs cross-family with google")
	claimed := f.selfClaim("pair-task", w.Name, func(r *ClaimTaskRequest) {
		r.WitnessStrategy = "cross_family"
		r.WitnessCount = 2
	})
	if len(claimed.RequiredWitnesses) != 2 {
		t.Fatalf("claimed.RequiredWitnesses = %v, want 2 witnesses", claimed.RequiredWitnesses)
	}
	live := f.live()
	live.mu.RLock()
	fams := map[string]bool{}
	for _, wn := range claimed.RequiredWitnesses {
		if mem := live.aggregate.Member(wn); mem != nil {
			fams[mem.ModelFamily] = true
		}
	}
	live.mu.RUnlock()
	if !fams["google"] || !fams["xai"] {
		t.Fatalf("expected cross-family witness pair covering {google, xai}, got families=%v (witnesses=%v)", fams, claimed.RequiredWitnesses)
	}
	// Active xai verifier cannot self-switch across families to google while assigned to pair-task.
	if _, err := h.mgr.SwitchModel(h.ctx, f.id, vXAI.ConversationID, "v_xai", "pro"); err == nil {
		t.Fatalf("expected active xai verifier SwitchModel to google to be rejected")
	}

	// Same-family switch (xai/grok-4 -> grok-3) preserves xai family cleanly without LS rewrite.
	hNoLS := newTestHarness(t, withNoLS())
	fNoLS := hNoLS.initSwarm("conv-coord-cf-xai-nols", "Same-Family xAI Switch", "Verify xai verifier can stay in xai")
	wNoLS := fNoLS.spawn("w1", RoleWorker, "pro")
	vXAINoLS := fNoLS.spawn("v_xai", RoleVerifier, "xai/grok-4")
	fNoLS.task("pair-task-nols", "Active witness xai switch", func(r *CreateTaskRequest) { r.Witnesses = []string{"v_xai"} })
	fNoLS.selfClaim("pair-task-nols", wNoLS.Name)
	if sw, err := hNoLS.mgr.SwitchModel(hNoLS.ctx, fNoLS.id, vXAINoLS.ConversationID, "v_xai", "grok-3"); err != nil || sw.ModelFamily != "xai" {
		t.Fatalf("expected same-family SwitchModel to grok-3 to stay xai, got mem=%+v err=%v", sw, err)
	}
}

func TestZDRVertexMaaSPolicy(t *testing.T) {
	noEnv := func(string) (string, bool) { return "", false }
	envOne := func(k string) (string, bool) {
		if k == EnvOpenAIZDRAttested {
			return "1", true
		}
		return "", false
	}
	envFalse := func(k string) (string, bool) {
		if k == EnvOpenAIZDRAttested {
			return "false", true
		}
		return "", false
	}

	// Fail closed on empty policy.
	if err := ValidateVertexMaaSPolicy(VertexMaaSPolicy{LookupEnv: noEnv}); !errors.Is(err, ErrVertexMaaSZDRPolicy) {
		t.Fatalf("empty policy err = %v, want ErrVertexMaaSZDRPolicy", err)
	}

	blockedWithoutAttestation := []string{
		"gpt-6.3-astra",
		"gpt-6.2-sol",
		"gpt-6.1-terra",
		"gpt-6-luna",
		"openai/gpt-6.3-astra-xhigh",
		"gpt-5.4",
		"gpt-5.3-codex",
		"gpt-5",
		"openai/gpt-5.4-mini",
		"gpt-4o",
		"o3",
		"gpt-6-oss",
		"gpt-5-oss",
	}
	for _, m := range blockedWithoutAttestation {
		err := ValidateVertexMaaSPolicy(VertexMaaSPolicy{Model: m, LookupEnv: noEnv})
		if !errors.Is(err, ErrVertexMaaSZDRPolicy) {
			t.Fatalf("ValidateVertexMaaSPolicy(%q) without attestation = %v, want ErrVertexMaaSZDRPolicy", m, err)
		}
		err = ValidateVertexMaaSPolicy(VertexMaaSPolicy{Model: m, LookupEnv: envFalse})
		if !errors.Is(err, ErrVertexMaaSZDRPolicy) {
			t.Fatalf("ValidateVertexMaaSPolicy(%q) with env=false = %v, want ErrVertexMaaSZDRPolicy", m, err)
		}
	}

	// Commercial OpenAI models must pass when attested via struct field OR NECTERE_OPENAI_ZDR_ATTESTED=1.
	attestedCommercial := []string{
		"gpt-6.3-astra",
		"gpt-6.2-sol",
		"gpt-6.1-terra",
		"gpt-6-luna",
		"openai/gpt-6.3-astra-high",
		"gpt-5.4",
		"gpt-5.3-codex",
	}
	for _, m := range attestedCommercial {
		if err := ValidateVertexMaaSPolicy(VertexMaaSPolicy{
			Model:             m,
			OpenAIZDRAttested: true,
			LookupEnv:         noEnv,
		}); err != nil {
			t.Fatalf("ValidateVertexMaaSPolicy(%q, OpenAIZDRAttested=true) unexpected err: %v", m, err)
		}
		if err := ValidateVertexMaaSPolicy(VertexMaaSPolicy{
			Model:     m,
			LookupEnv: envOne,
		}); err != nil {
			t.Fatalf("ValidateVertexMaaSPolicy(%q, env=1) unexpected err: %v", m, err)
		}
	}

	// ZDR-compliant MaaS models must be allowed WITHOUT OpenAI ZDR attestation.
	allowedWithoutAttestation := []string{
		"xai/grok-4",
		"xai/grok-3-fast",
		"grok-4",
		"publishers/xai/models/grok-4-maas",
		"gpt-oss-120b",
		"gpt-oss-20b",
		"openai/gpt-oss-120b-maas",
		"publishers/openai/models/gpt-oss-20b-maas",
		"google/gemini-2.5-pro",
		"gemini-3-flash",
		"anthropic/claude-opus-4-6",
	}
	for _, m := range allowedWithoutAttestation {
		if err := ValidateVertexMaaSPolicy(VertexMaaSPolicy{Model: m, LookupEnv: noEnv}); err != nil {
			t.Fatalf("ValidateVertexMaaSPolicy(%q) without attestation unexpected err: %v", m, err)
		}
	}

	// Batch validation fails closed if any item is blocked or spoofed.
	batchErr := ValidateVertexMaaSPolicy(VertexMaaSPolicy{
		Models:    []string{"xai/grok-4", "gpt-oss-120b", "gpt-6.3-astra"},
		LookupEnv: noEnv,
	})
	if !errors.Is(batchErr, ErrVertexMaaSZDRPolicy) || !strings.Contains(batchErr.Error(), "gpt-6.3-astra") {
		t.Fatalf("batch policy err = %v, want error identifying gpt-6.3-astra", batchErr)
	}

	// Spoofing and unrecognized models fail closed even when attested.
	for _, bad := range []string{"xai/gpt-6.3-astra", "anthropic/gpt-oss-120b", "openai/grok-4", "unknown/random-model", ""} {
		if err := ValidateVertexMaaSPolicy(VertexMaaSPolicy{
			Model:             bad,
			OpenAIZDRAttested: true,
			LookupEnv:         envOne,
		}); !errors.Is(err, ErrVertexMaaSZDRPolicy) {
			t.Fatalf("expected fail-closed error for %q even with attestation, got %v", bad, err)
		}
	}
}
