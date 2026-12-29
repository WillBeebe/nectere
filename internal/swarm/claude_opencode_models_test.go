package swarm

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func makeCursorSampleCatalog(now time.Time) []lsclient.ModelInfo {
	r := now.Add(8 * time.Hour).UTC().Format(time.RFC3339)
	return []lsclient.ModelInfo{
		{ModelEnum: "composer-2-fast", Label: "Composer 2 Fast", BucketID: "cursor", QuotaKnown: true, QuotaPct: 90, ResetTime: r},
		{ModelEnum: "gemini-3-flash", Label: "Gemini 3 Flash", BucketID: "cursor", QuotaKnown: true, QuotaPct: 90, ResetTime: r},
		{ModelEnum: "claude-4.6-sonnet", Label: "Claude 4.6 Sonnet", BucketID: "cursor", QuotaKnown: true, QuotaPct: 90, ResetTime: r},
		{ModelEnum: "claude-4.6-opus-max", Label: "Claude 4.6 Opus Max", BucketID: "cursor", QuotaKnown: true, QuotaPct: 90, ResetTime: r},
	}
}

func makeClaudeTestCatalog(now time.Time) []lsclient.ModelInfo {
	r := now.Add(8 * time.Hour).UTC().Format(time.RFC3339)
	return []lsclient.ModelInfo{
		{ModelEnum: "haiku", Label: "Claude Haiku 4.5", BucketID: "claude-anthropic", QuotaKnown: true, QuotaPct: 95, ResetTime: r, AliasHints: []string{"trivial", "claude-haiku-4-5"}},
		{ModelEnum: "sonnet", Label: "Claude Sonnet 4.6", BucketID: "claude-anthropic", QuotaKnown: true, QuotaPct: 90, ResetTime: r, AliasHints: []string{"standard", "claude-sonnet-4-6"}},
		{ModelEnum: "sonnet[1m]", Label: "Claude Sonnet 4.6 (1M)", BucketID: "claude-anthropic", QuotaKnown: true, QuotaPct: 90, ResetTime: r},
		{ModelEnum: "opus", Label: "Claude Opus 4.6", BucketID: "claude-anthropic", QuotaKnown: true, QuotaPct: 85, ResetTime: r, IsDefault: true, AliasHints: []string{"complex", "critical", "claude-opus-4-6"}},
		{ModelEnum: "opus[1m]", Label: "Claude Opus 4.6 (1M)", BucketID: "claude-anthropic", QuotaKnown: true, QuotaPct: 85, ResetTime: r},
	}
}

func makeOpenCodeTestCatalog(now time.Time) []lsclient.ModelInfo {
	r := now.Add(8 * time.Hour).UTC().Format(time.RFC3339)
	return []lsclient.ModelInfo{
		{ModelEnum: "anthropic/claude-haiku-5-5", Label: "Claude Haiku 5.5", BucketID: "oc-anthropic", QuotaKnown: true, QuotaPct: 95, ResetTime: r},
		{ModelEnum: "google/gemini-3-flash", Label: "Gemini 3 Flash", BucketID: "oc-google", QuotaKnown: true, QuotaPct: 92, ResetTime: r},
		{ModelEnum: "anthropic/claude-sonnet-5-6", Label: "Claude Sonnet 5.6", BucketID: "oc-anthropic", QuotaKnown: true, QuotaPct: 88, ResetTime: r, IsDefault: true},
		{ModelEnum: "google/gemini-3.1-pro", Label: "Gemini 3.1 Pro", BucketID: "oc-google", QuotaKnown: true, QuotaPct: 90, ResetTime: r},
		{ModelEnum: "anthropic/claude-opus-5-6", Label: "Claude Opus 5.6", BucketID: "oc-anthropic", QuotaKnown: true, QuotaPct: 85, ResetTime: r},
		{ModelEnum: "openai/gpt-5.3-codex", Label: "GPT-5.3 Codex", BucketID: "oc-openai", QuotaKnown: true, QuotaPct: 87, ResetTime: r},
		{ModelEnum: "openai/gpt-5.4", Label: "GPT-5.4", BucketID: "oc-openai", QuotaKnown: true, QuotaPct: 84, ResetTime: r},
	}
}

func TestClaudeModelIDCatalogRankCheckpointAndRoleTag(t *testing.T) {
	if want := []string{"haiku", "sonnet", "opus"}; !slices.Equal(DefaultClaudeEscalationLadder, want) {
		t.Fatalf("DefaultClaudeEscalationLadder = %v, want %v", DefaultClaudeEscalationLadder, want)
	}

	for _, id := range []string{
		"haiku", "sonnet", "opus", "sonnet[1m]", "opus[1m]",
		"claude-haiku-4-5", "claude-sonnet-4-6", "claude-opus-4-6",
		"claude-4.6-sonnet", "claude-4.6-opus-max", "opus:high",
	} {
		if !IsClaudeModelID(id) {
			t.Fatalf("IsClaudeModelID(%q) = false, want true", id)
		}
	}
	for _, non := range []string{
		"", "auto", "auto:trivial", "MODEL_SYNTH_OPUS_HIGH", "MODEL_CLAUDE_OPUS",
		"Claude Opus 5.5 (High)", "opus-high", "anthropic/claude-sonnet-5-6",
		"gpt-5.4", "composer-2-fast", "gemini-3-flash", "flash-next",
	} {
		if IsClaudeModelID(non) {
			t.Fatalf("IsClaudeModelID(%q) = true, want false", non)
		}
	}

	now := time.Date(2026, 12, 13, 1, 0, 0, 0, time.UTC)
	claudeCat := makeClaudeTestCatalog(now)
	if !IsClaudeModelCatalog(claudeCat, "") || !IsClaudeModelCatalog(claudeCat, "claude") {
		t.Fatal("expected IsClaudeModelCatalog=true for Claude catalog")
	}
	for _, wrongProf := range []string{"cursor", "opencode", "codex", "antigravity"} {
		if IsClaudeModelCatalog(claudeCat, wrongProf) {
			t.Fatalf("IsClaudeModelCatalog(claudeCat, %q) = true, want false", wrongProf)
		}
	}
	if IsClaudeModelCatalog(nil, "claude") ||
		IsClaudeModelCatalog(makeFullCascadeTestCatalog(now), "claude") ||
		IsClaudeModelCatalog(makeCursorSampleCatalog(now), "claude") ||
		IsClaudeModelCatalog(makeCodexTestCatalog(now), "claude") ||
		IsClaudeModelCatalog(makeOpenCodeTestCatalog(now), "claude") {
		t.Fatal("expected non-Claude catalogs to return IsClaudeModelCatalog=false")
	}

	for _, tc := range []struct {
		enum, label string
		wantRank    int
		wantCP      string
		wantTagSub  string
	}{
		{"haiku", "", 1, "claude-haiku", "trivial"},
		{"haiku", "Claude Haiku 4.5", 1, "claude-4.5-haiku", "trivial"},
		{"claude-haiku-4-5", "Claude Haiku 4.5", 1, "claude-4.5-haiku", "trivial"},
		{"sonnet", "", 2, "claude-sonnet", "standard"},
		{"sonnet", "Claude Sonnet 4.6", 2, "claude-4.6-sonnet", "standard"},
		{"sonnet[1m]", "Claude Sonnet 4.6 (1M)", 2, "claude-4.6-sonnet", "standard"},
		{"opus", "", 3, "claude-opus", "complex"},
		{"opus", "Claude Opus 4.6", 3, "claude-4.6-opus", "complex"},
		{"opus:high", "Claude Opus 4.6 (High)", 4, "claude-4.6-opus", "critical"},
	} {
		rk, ok := InferClaudeModelRank(tc.label, tc.enum, "")
		if !ok || rk != tc.wantRank {
			t.Fatalf("InferClaudeModelRank(%q,%q) = (%d,%v), want (%d,true)", tc.label, tc.enum, rk, ok, tc.wantRank)
		}
		if cp := InferClaudeCheckpoint(tc.label, tc.enum, ""); cp != tc.wantCP {
			t.Fatalf("InferClaudeCheckpoint(%q,%q) = %q, want %q", tc.label, tc.enum, cp, tc.wantCP)
		}
		tag, tagOK := ClaudeModelRoleTag(lsclient.ModelInfo{ModelEnum: tc.enum, Label: tc.label})
		if !tagOK || !strings.Contains(tag, tc.wantTagSub) {
			t.Fatalf("ClaudeModelRoleTag(%q) = (%q,%v), want substring %q", tc.enum, tag, tagOK, tc.wantTagSub)
		}
	}
}

func TestClaudeCascade_EscalationAnnealAndVerifierCheckpoints(t *testing.T) {
	now := time.Date(2026, 12, 13, 1, 0, 0, 0, time.UTC)
	models := makeClaudeTestCatalog(now)

	// Tier routing & Antigravity spillover.
	for _, tc := range []struct {
		name     string
		req      CascadeRequest
		wantEnum string
	}{
		{"auto_trivial", CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierTrivial, ModelProfile: "claude", Now: now}, "haiku"},
		{"auto_standard", CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard, ModelProfile: "claude", Now: now}, "sonnet"},
		{"auto_complex", CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierComplex, WorkerWidth: 2, ModelProfile: "claude", Now: now}, "opus"},
		{"auto_complex_wide", CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierComplex, WorkerWidth: 8, ModelProfile: "claude", Now: now}, "sonnet"},
		{"auto_critical", CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierCritical, ModelProfile: "claude", Now: now}, "opus"},
		{"spillover_flash_lite", CascadeRequest{Requested: "flash-lite", Role: RoleWorker, AllowSpillover: true, ModelProfile: "claude", Now: now}, "haiku"},
		{"spillover_flash_next", CascadeRequest{Requested: "flash-next", Role: RoleWorker, AllowSpillover: true, ModelProfile: "claude", Now: now}, "sonnet"},
		{"spillover_pro_next", CascadeRequest{Requested: "pro-next", Role: RoleWorker, AllowSpillover: true, ModelProfile: "claude", Now: now}, "opus"},
		{"verifier_avoid_sonnet", CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleVerifier, AvoidCheckpoints: []string{"sonnet"}, ModelProfile: "claude", Now: now}, "opus"},
		{"verifier_avoid_opus", CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleVerifier, AvoidCheckpoints: []string{"opus"}, ModelProfile: "claude", Now: now}, "sonnet"},
	} {
		dec, err := resolveClaudeCascade(models, tc.req)
		if err != nil {
			t.Fatalf("%s: unexpected err: %v", tc.name, err)
		}
		if dec.Resolved.Enum != tc.wantEnum || dec.Family != "anthropic" {
			t.Fatalf("%s: got (enum=%q fam=%q op=%q), want (%q, anthropic)", tc.name, dec.Resolved.Enum, dec.Family, dec.Operator, tc.wantEnum)
		}
	}

	// When all models are disabled, auto:critical and spillover fail closed.
	allDisabled := slices.Clone(models)
	disableEnums(allDisabled, "haiku", "sonnet", "sonnet[1m]", "opus", "opus[1m]")
	if dec, err := resolveClaudeCascade(allDisabled, CascadeRequest{Requested: "auto:critical", IsAuto: true, Role: RoleWorker, ModelProfile: "claude", Now: now}); err == nil {
		t.Fatalf("expected error when all models disabled, got %+v", dec)
	}
	if dec, err := resolveClaudeCascade(allDisabled, CascadeRequest{Requested: "opus", Role: RoleWorker, AllowSpillover: true, ModelProfile: "claude", Now: now}); err == nil {
		t.Fatalf("expected spillover error when all models disabled, got %+v", dec)
	}

	// Explicit opus / claude-opus-4-6 pins succeed.
	for _, explicit := range []string{"opus", "claude-opus-4-6"} {
		decPin, err := resolveClaudeCascade(models, CascadeRequest{Requested: explicit, Role: RoleWorker, ModelProfile: "claude", Now: now})
		if err != nil || decPin.Resolved.Enum != "opus" || decPin.Operator != "pinned" {
			t.Fatalf("explicit pin %q = %+v err=%v", explicit, decPin, err)
		}
		decAllowSpill, err := resolveClaudeCascade(models, CascadeRequest{Requested: explicit, Role: RoleWorker, AllowSpillover: true, ModelProfile: "claude", Now: now})
		if err != nil || decAllowSpill.Resolved.Enum != "opus" {
			t.Fatalf("explicit AllowSpillover %q = %+v err=%v", explicit, decAllowSpill, err)
		}
	}

	// Vertical escalation stops at opus by default.
	for _, tc := range []struct {
		cur      string
		ladder   []string
		wantEnum string
		wantOK   bool
	}{
		{"haiku", nil, "sonnet", true},
		{"sonnet", nil, "opus", true},
		{"opus", nil, "", false},
		{"opus", DefaultClaudeEscalationLadder, "", false},
	} {
		_, en, _, fam, _, _, ok := selectNextClaudeVerticalRung(VerticalEscalationRequest{
			CurrentEnum: tc.cur, Role: RoleWorker, MaxRank: 4, CustomLadder: tc.ladder, Models: models, ModelProfile: "claude",
		})
		if ok != tc.wantOK || (ok && (en != tc.wantEnum || fam != "anthropic")) {
			t.Fatalf("selectNextClaudeVerticalRung(%s, ladder=%v) = (%q,%q,%v), want (%q,%v)", tc.cur, tc.ladder, en, fam, ok, tc.wantEnum, tc.wantOK)
		}
		_, offEn, _, offFam, offOK := nextClaudeOfflineLadderTarget(tc.cur, "", tc.cur, tc.ladder)
		if offOK != tc.wantOK || (offOK && (offEn != tc.wantEnum || offFam != "anthropic")) {
			t.Fatalf("nextClaudeOfflineLadderTarget(%s, ladder=%v) = (%q,%q,%v), want (%q,%v)", tc.cur, tc.ladder, offEn, offFam, offOK, tc.wantEnum, tc.wantOK)
		}
	}

	// Annealing: opus -> sonnet, sonnet warm stops at R2, read-only/trivial -> haiku.
	for _, tc := range []struct {
		cur, tier string
		warm, ro  bool
		wantEnum  string
		wantOK    bool
	}{
		{"opus", "", true, false, "sonnet", true},
		{"sonnet", "", true, false, "", false},
		{"sonnet", "", true, true, "haiku", true},
		{"sonnet", CostTierTrivial, true, false, "haiku", true},
	} {
		_, en, _, fam, _, ok := selectNextClaudeAnnealRung(AnnealingRequest{
			CurrentEnum: tc.cur, Role: RoleWorker, WarmLease: tc.warm, ReadOnly: tc.ro, TaskCostTier: tc.tier, ModelProfile: "claude",
		}, models)
		if ok != tc.wantOK || (ok && (en != tc.wantEnum || fam != "anthropic")) {
			t.Fatalf("selectNextClaudeAnnealRung(%s, ro=%v, tier=%q) = (%q,%q,%v), want (%q,%v)", tc.cur, tc.ro, tc.tier, en, fam, ok, tc.wantEnum, tc.wantOK)
		}
	}
}

func TestOpenCodeModelIDCatalogRankCheckpointAndRoleTag(t *testing.T) {
	wantLadder := []string{
		"anthropic/claude-haiku-5-5",
		"google/gemini-3-flash",
		"anthropic/claude-sonnet-5-6",
		"anthropic/claude-opus-5-6",
	}
	if !slices.Equal(DefaultOpenCodeEscalationLadder, wantLadder) {
		t.Fatalf("DefaultOpenCodeEscalationLadder = %v, want %v", DefaultOpenCodeEscalationLadder, wantLadder)
	}

	for _, id := range []string{
		"anthropic/claude-haiku-5-5", "google/gemini-3-flash", "anthropic/claude-sonnet-5-6",
		"anthropic/claude-opus-5-6", "google/gemini-3.1-pro",
		"openai/gpt-5.3-codex", "openai/gpt-5.4", "openrouter/anthropic/claude-sonnet-4",
		"deepseek/deepseek-r1", "xai/grok-3",
	} {
		if !IsOpenCodeModelID(id) {
			t.Fatalf("IsOpenCodeModelID(%q) = false, want true", id)
		}
	}
	for _, non := range []string{
		"", "auto", "MODEL_SYNTH_FLASH_NEXT", "anthropic/MODEL_SYNTH_FLASH_NEXT",
		"unknown/model", "/usr/local/bin", "internal/swarm", "claude-sonnet-4-6",
		"gpt-5.4", "composer-2-fast", "haiku", "anthropic/", "/claude-opus-5-6",
	} {
		if IsOpenCodeModelID(non) {
			t.Fatalf("IsOpenCodeModelID(%q) = true, want false", non)
		}
	}

	now := time.Date(2026, 12, 13, 1, 0, 0, 0, time.UTC)
	ocCat := makeOpenCodeTestCatalog(now)
	if !IsOpenCodeModelCatalog(ocCat, "") || !IsOpenCodeModelCatalog(ocCat, "opencode") {
		t.Fatal("expected IsOpenCodeModelCatalog=true for OpenCode catalog")
	}
	for _, wrongProf := range []string{"claude", "cursor", "codex", "antigravity"} {
		if IsOpenCodeModelCatalog(ocCat, wrongProf) {
			t.Fatalf("IsOpenCodeModelCatalog(ocCat, %q) = true, want false", wrongProf)
		}
	}
	if IsOpenCodeModelCatalog(nil, "opencode") ||
		IsOpenCodeModelCatalog(makeFullCascadeTestCatalog(now), "opencode") ||
		IsOpenCodeModelCatalog(makeCursorSampleCatalog(now), "opencode") ||
		IsOpenCodeModelCatalog(makeCodexTestCatalog(now), "") ||
		IsOpenCodeModelCatalog(makeClaudeTestCatalog(now), "") {
		t.Fatal("expected non-OpenCode catalogs to return IsOpenCodeModelCatalog=false")
	}

	for _, tc := range []struct {
		enum, label string
		wantRank    int
		wantCP      string
		wantTagSub  string
	}{
		{"anthropic/claude-haiku-5-5", "Claude Haiku 5.5", 1, "claude-haiku-5.5", "trivial"},
		{"google/gemini-3-flash", "Gemini 3 Flash", 2, "gemini-3-flash", "standard"},
		{"openai/gpt-5.2-codex", "GPT-5.2 Codex", 2, "gpt-5.2-codex", "standard"},
		{"anthropic/claude-sonnet-5-6", "Claude Sonnet 5.6", 3, "claude-sonnet-5.6", "complex"},
		{"google/gemini-3.1-pro", "Gemini 3.1 Pro", 3, "gemini-3.1-pro", "complex"},
		{"openai/gpt-5.3-codex", "GPT-5.3 Codex", 3, "gpt-5.3-codex", "complex"},
		{"anthropic/claude-opus-5-6", "Claude Opus 5.6", 4, "claude-opus-5.6", "critical"},
		{"openai/gpt-5.4", "GPT-5.4", 4, "gpt-5.4", "critical"},
	} {
		rk, ok := InferOpenCodeModelRank(tc.label, tc.enum, "")
		if !ok || rk != tc.wantRank {
			t.Fatalf("InferOpenCodeModelRank(%q,%q) = (%d,%v), want (%d,true)", tc.label, tc.enum, rk, ok, tc.wantRank)
		}
		if cp := InferOpenCodeCheckpoint(tc.label, tc.enum, ""); cp != tc.wantCP {
			t.Fatalf("InferOpenCodeCheckpoint(%q,%q) = %q, want %q", tc.label, tc.enum, cp, tc.wantCP)
		}
		tag, tagOK := OpenCodeModelRoleTag(lsclient.ModelInfo{ModelEnum: tc.enum, Label: tc.label})
		if !tagOK || !strings.Contains(tag, tc.wantTagSub) {
			t.Fatalf("OpenCodeModelRoleTag(%q) = (%q,%v), want substring %q", tc.enum, tag, tagOK, tc.wantTagSub)
		}
	}
}

func TestOpenCodeCascade_CrossFamilyEscalationAndAnneal(t *testing.T) {
	now := time.Date(2026, 12, 13, 1, 0, 0, 0, time.UTC)
	models := makeOpenCodeTestCatalog(now)

	for _, tc := range []struct {
		name     string
		req      CascadeRequest
		wantEnum string
		wantFam  string
	}{
		{"auto_trivial", CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierTrivial, ModelProfile: "opencode", Now: now}, "anthropic/claude-haiku-5-5", "anthropic"},
		{"auto_standard", CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard, ModelProfile: "opencode", Now: now}, "google/gemini-3-flash", "google"},
		{"auto_complex", CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierComplex, WorkerWidth: 2, ModelProfile: "opencode", Now: now}, "anthropic/claude-sonnet-5-6", "anthropic"},
		{"auto_complex_wide", CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierComplex, WorkerWidth: 8, ModelProfile: "opencode", Now: now}, "google/gemini-3-flash", "google"},
		{"auto_critical", CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierCritical, ModelProfile: "opencode", Now: now}, "anthropic/claude-opus-5-6", "anthropic"},
		{"spillover_flash_lite", CascadeRequest{Requested: "flash-lite", Role: RoleWorker, AllowSpillover: true, ModelProfile: "opencode", Now: now}, "anthropic/claude-haiku-5-5", "anthropic"},
		{"spillover_pro_next", CascadeRequest{Requested: "pro-next", Role: RoleWorker, AllowSpillover: true, ModelProfile: "opencode", Now: now}, "anthropic/claude-opus-5-6", "anthropic"},
		{"cross_family_avoid_opus", CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleVerifier, CostTier: CostTierCritical, AvoidCheckpoints: []string{"anthropic/claude-opus-5-6"}, ModelProfile: "opencode", Now: now}, "openai/gpt-5.4", "openai"},
		{"cross_family_avoid_sonnet", CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleVerifier, CostTier: CostTierComplex, AvoidCheckpoints: []string{"claude-sonnet-5.6"}, ModelProfile: "opencode", Now: now}, "google/gemini-3.1-pro", "google"},
	} {
		dec, err := resolveOpenCodeCascade(models, tc.req)
		if err != nil {
			t.Fatalf("%s: unexpected err: %v", tc.name, err)
		}
		if dec.Resolved.Enum != tc.wantEnum || dec.Family != tc.wantFam {
			t.Fatalf("%s: got (enum=%q fam=%q op=%q), want (%q, %q)", tc.name, dec.Resolved.Enum, dec.Family, dec.Operator, tc.wantEnum, tc.wantFam)
		}
	}

	// Disabling all models fails closed.
	allDisabled := slices.Clone(models)
	disableEnums(allDisabled,
		"anthropic/claude-haiku-5-5", "google/gemini-3-flash", "anthropic/claude-sonnet-5-6",
		"google/gemini-3.1-pro", "anthropic/claude-opus-5-6", "openai/gpt-5.3-codex", "openai/gpt-5.4",
	)
	if dec, err := resolveOpenCodeCascade(allDisabled, CascadeRequest{Requested: "auto:critical", IsAuto: true, Role: RoleWorker, ModelProfile: "opencode", Now: now}); err == nil {
		t.Fatalf("expected error when all models disabled, got %+v", dec)
	}
	if dec, err := resolveOpenCodeCascade(allDisabled, CascadeRequest{Requested: "anthropic/claude-opus-5-6", Role: RoleWorker, AllowSpillover: true, ModelProfile: "opencode", Now: now}); err == nil {
		t.Fatalf("expected spillover error when all models disabled, got %+v", dec)
	}

	// Explicit anthropic/claude-opus-5-6 pin succeeds.
	decPin, err := resolveOpenCodeCascade(models, CascadeRequest{Requested: "anthropic/claude-opus-5-6", Role: RoleWorker, ModelProfile: "opencode", Now: now})
	if err != nil || decPin.Resolved.Enum != "anthropic/claude-opus-5-6" || decPin.Operator != "pinned" {
		t.Fatalf("explicit OpenCode opus pin = %+v err=%v", decPin, err)
	}

	// Vertical escalation stops at anthropic/claude-opus-5-6 unless CustomLadder adds another rung.
	for _, tc := range []struct {
		cur      string
		ladder   []string
		wantEnum string
		wantFam  string
		wantOK   bool
	}{
		{"anthropic/claude-haiku-5-5", nil, "google/gemini-3-flash", "google", true},
		{"google/gemini-3-flash", nil, "anthropic/claude-sonnet-5-6", "anthropic", true},
		{"anthropic/claude-sonnet-5-6", nil, "anthropic/claude-opus-5-6", "anthropic", true},
		{"anthropic/claude-opus-5-6", nil, "", "", false},
		{"anthropic/claude-opus-5-6", DefaultOpenCodeEscalationLadder, "", "", false},
		{"anthropic/claude-opus-5-6", append(slices.Clone(DefaultOpenCodeEscalationLadder), "openai/gpt-5.4"), "openai/gpt-5.4", "openai", true},
	} {
		_, en, _, fam, _, _, ok := selectNextOpenCodeVerticalRung(VerticalEscalationRequest{
			CurrentEnum: tc.cur, Role: RoleWorker, MaxRank: 4, CustomLadder: tc.ladder, Models: models, ModelProfile: "opencode",
		})
		if ok != tc.wantOK || (ok && (en != tc.wantEnum || fam != tc.wantFam)) {
			t.Fatalf("selectNextOpenCodeVerticalRung(%s, ladder=%v) = (%q,%q,%v), want (%q,%q,%v)", tc.cur, tc.ladder, en, fam, ok, tc.wantEnum, tc.wantFam, tc.wantOK)
		}
		_, offEn, _, offFam, offOK := nextOpenCodeOfflineLadderTarget(tc.cur, "", tc.cur, tc.ladder)
		if offOK != tc.wantOK || (offOK && (offEn != tc.wantEnum || offFam != tc.wantFam)) {
			t.Fatalf("nextOpenCodeOfflineLadderTarget(%s, ladder=%v) = (%q,%q,%v), want (%q,%q,%v)", tc.cur, tc.ladder, offEn, offFam, offOK, tc.wantEnum, tc.wantFam, tc.wantOK)
		}
	}

	// Annealing: opus/sonnet -> gemini-3-flash, warm R2 stops, read-only/trivial -> haiku-5-5.
	for _, tc := range []struct {
		cur, tier string
		warm, ro  bool
		wantEnum  string
		wantFam   string
		wantOK    bool
	}{
		{"anthropic/claude-opus-5-6", "", true, false, "google/gemini-3-flash", "google", true},
		{"anthropic/claude-sonnet-5-6", "", true, false, "google/gemini-3-flash", "google", true},
		{"google/gemini-3-flash", "", true, false, "", "", false},
		{"google/gemini-3-flash", "", true, true, "anthropic/claude-haiku-5-5", "anthropic", true},
		{"google/gemini-3-flash", CostTierTrivial, true, false, "anthropic/claude-haiku-5-5", "anthropic", true},
	} {
		_, en, _, fam, _, ok := selectNextOpenCodeAnnealRung(AnnealingRequest{
			CurrentEnum: tc.cur, Role: RoleWorker, WarmLease: tc.warm, ReadOnly: tc.ro, TaskCostTier: tc.tier, ModelProfile: "opencode",
		}, models)
		if ok != tc.wantOK || (ok && (en != tc.wantEnum || fam != tc.wantFam)) {
			t.Fatalf("selectNextOpenCodeAnnealRung(%s, ro=%v, tier=%q) = (%q,%q,%v), want (%q,%q,%v)", tc.cur, tc.ro, tc.tier, en, fam, ok, tc.wantEnum, tc.wantFam, tc.wantOK)
		}
	}
}

func TestCursorCodexIsolationForClaudeAndOpenCode(t *testing.T) {
	now := time.Date(2026, 12, 13, 1, 0, 0, 0, time.UTC)
	ocCat := makeOpenCodeTestCatalog(now)

	// Cursor catalog/ID isolation checks deferred to sibling feat/cursor-claude-parity.

	// Slash-prefixed OpenCode IDs MUST NOT misclassify as Codex IDs or catalogs.
	for _, ocID := range []string{
		"anthropic/claude-haiku-5-5",
		"anthropic/claude-sonnet-5-6",
		"anthropic/claude-opus-5-6",
		"google/gemini-3-flash",
		"openai/gpt-5.4",
		"openai/gpt-5.3-codex",
	} {
		if IsCodexModelID(ocID) {
			t.Fatalf("IsCodexModelID(%q) = true, want false for slash-prefixed OpenCode ID", ocID)
		}
	}
	if IsCodexModelCatalog(ocCat) {
		t.Fatal("IsCodexModelCatalog(ocCat) = true, want false")
	}
	if IsCodexModelCatalog([]lsclient.ModelInfo{{ModelEnum: "openai/gpt-5.4", Label: "GPT-5.4"}}) {
		t.Fatal("IsCodexModelCatalog([openai/gpt-5.4]) = true, want false")
	}
}
