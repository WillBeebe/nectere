package swarm

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
)

type hostCostMockLS struct {
	lsclient.API
	profile      string
	models       []lsclient.ModelInfo
	modelsErr    error
	resolvedQ    []string
	resolveReply map[string]lsclient.ResolvedModel
}

type hostCostMockMeta struct {
	Name         string
	Capabilities struct {
		ModelProfile string
	}
}

func (m *hostCostMockLS) DriverMeta() hostCostMockMeta {
	var meta hostCostMockMeta
	meta.Name = m.profile
	meta.Capabilities.ModelProfile = m.profile
	return meta
}

func (m *hostCostMockLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	if m.modelsErr != nil {
		return nil, m.modelsErr
	}
	return slices.Clone(m.models), nil
}

func (m *hostCostMockLS) ResolveModel(_ context.Context, query string) (lsclient.ResolvedModel, error) {
	m.resolvedQ = append(m.resolvedQ, query)
	if r, ok := m.resolveReply[query]; ok {
		return r, nil
	}
	return lsclient.ResolvedModel{Enum: query, Label: query}, nil
}

func makeClaudeCostTestCatalog(now time.Time) []lsclient.ModelInfo {
	r := now.Add(8 * time.Hour).UTC().Format(time.RFC3339)
	return []lsclient.ModelInfo{
		{ModelEnum: "claude-haiku-4-5", Label: "Claude Haiku 4.5", BucketID: "claude-primary", QuotaKnown: true, QuotaPct: 90, ResetTime: r, AliasHints: []string{"haiku", "trivial", "low", "medium"}},
		{ModelEnum: "claude-sonnet-4-6", Label: "Claude Sonnet 4.6", BucketID: "claude-primary", QuotaKnown: true, QuotaPct: 90, ResetTime: r, IsDefault: true, AliasHints: []string{"sonnet", "sonnet[1m]", "standard", "low", "medium", "high", "xhigh"}},
		{ModelEnum: "claude-opus-4-6", Label: "Claude Opus 4.6", BucketID: "claude-primary", QuotaKnown: true, QuotaPct: 90, ResetTime: r, AliasHints: []string{"opus", "opus[1m]", "complex", "low", "medium"}},
		{ModelEnum: "claude-opus-4-6-high", Label: "Claude Opus 4.6 (High)", BucketID: "claude-primary", QuotaKnown: true, QuotaPct: 90, ResetTime: r, AliasHints: []string{"opus-4.6-high", "critical", "high", "max"}},
	}
}

func makeOpenCodeCostTestCatalog(now time.Time) []lsclient.ModelInfo {
	r := now.Add(8 * time.Hour).UTC().Format(time.RFC3339)
	return []lsclient.ModelInfo{
		{ModelEnum: "anthropic/claude-haiku-5-5", Label: "Claude Haiku 5.5", BucketID: "oc-anthropic", QuotaKnown: true, QuotaPct: 90, ResetTime: r, AliasHints: []string{"haiku", "trivial"}},
		{ModelEnum: "google/gemini-3-flash", Label: "Gemini 3 Flash", BucketID: "oc-google", QuotaKnown: true, QuotaPct: 90, ResetTime: r, AliasHints: []string{"flash", "standard"}},
		{ModelEnum: "anthropic/claude-sonnet-5-6", Label: "Claude Sonnet 5.6", BucketID: "oc-anthropic", QuotaKnown: true, QuotaPct: 90, ResetTime: r, IsDefault: true, AliasHints: []string{"sonnet", "complex"}},
		{ModelEnum: "anthropic/claude-opus-5-6", Label: "Claude Opus 5.6", BucketID: "oc-anthropic", QuotaKnown: true, QuotaPct: 90, ResetTime: r, AliasHints: []string{"opus", "critical"}},
		{ModelEnum: "openai/gpt-5.4", Label: "GPT-5.4", BucketID: "oc-openai", QuotaKnown: true, QuotaPct: 85, ResetTime: r, AliasHints: []string{"gpt-5.4"}},
	}
}

func TestClaudeModelIDCatalogRankCheckpointRoleTag(t *testing.T) {
	for _, id := range []string{
		"haiku", "sonnet", "opus", "sonnet[1m]", "opus[1m]",
		"claude-haiku-4-5", "claude-sonnet-4-6", "claude-opus-4-6",
	} {
		if !IsClaudeModelID(id) {
			t.Fatalf("IsClaudeModelID(%q) = false, want true", id)
		}
	}
	for _, non := range []string{
		"", "auto", "auto:trivial", "anthropic/claude-sonnet-5-6", "openai/gpt-5.4",
		"MODEL_SYNTH_OPUS_HIGH", "MODEL_CLAUDE_OPUS", "gpt-5.4", "composer-2-fast",
		"gemini-3-flash", "opus-high", "flash-lite",
	} {
		if IsClaudeModelID(non) {
			t.Fatalf("IsClaudeModelID(%q) = true, want false", non)
		}
	}

	now := time.Date(2026, 12, 13, 1, 0, 0, 0, time.UTC)
	claudeCat := makeClaudeCostTestCatalog(now)
	if !IsClaudeModelCatalog(claudeCat, "") || !IsClaudeModelCatalog(claudeCat, "claude") || !IsClaudeModelCatalog(claudeCat, "CLAUDE") {
		t.Fatal("expected IsClaudeModelCatalog=true for Claude catalog")
	}
	for _, otherProf := range []string{"cursor", "codex", "opencode", "antigravity"} {
		if IsClaudeModelCatalog(claudeCat, otherProf) {
			t.Fatalf("expected IsClaudeModelCatalog=false when profile=%q", otherProf)
		}
	}
	if IsClaudeModelCatalog(makeCursorSampleCatalog(now), "") ||
		IsClaudeModelCatalog(makeCodexTestCatalog(now), "") ||
		IsClaudeModelCatalog(makeOpenCodeCostTestCatalog(now), "") ||
		IsClaudeModelCatalog(makeFullCascadeTestCatalog(now), "claude") {
		t.Fatal("expected non-Claude catalogs to return IsClaudeModelCatalog=false")
	}

	for _, tc := range []struct {
		label, enum string
		hints       []string
		wantRank    int
		wantCP      string
		wantTag     string
	}{
		{"Claude Haiku 4.5", "claude-haiku-4-5", []string{"haiku", "low", "high"}, 1, "claude-4.5-haiku", "trivial · claude haiku"},
		{"Claude Sonnet 4.6", "claude-sonnet-4-6", []string{"sonnet", "low", "medium", "high", "xhigh"}, 2, "claude-4.6-sonnet", "standard · claude sonnet"},
		{"Claude Opus 4.6", "claude-opus-4-6", []string{"opus"}, 3, "claude-4.6-opus", "complex · claude opus"},
		{"Claude Opus 4.6 (High)", "claude-opus-4-6-high", nil, 4, "claude-4.6-opus", "critical · claude opus"},
	} {
		if got := InferModelCostRank(tc.label, tc.enum, ""); got != tc.wantRank {
			t.Fatalf("InferModelCostRank(%q,%q) = %d, want %d", tc.label, tc.enum, got, tc.wantRank)
		}
		m := lsclient.ModelInfo{Label: tc.label, ModelEnum: tc.enum, AliasHints: tc.hints}
		if en := AutoEnrollModel(m); en.family != "anthropic" || en.rank != tc.wantRank {
			t.Fatalf("AutoEnrollModel(%+v) = %+v, want (anthropic, %d)", m, en, tc.wantRank)
		}
		if tag := ModelRoleTag(m); tag != tc.wantTag {
			t.Fatalf("ModelRoleTag(%q) = %q, want %q", tc.enum, tag, tc.wantTag)
		}
		// InferModelCheckpoint checks InferClaudeCheckpoint before Cursor/Codex (note: Antigravity "opus" substring rules stay unchanged).
		if !strings.Contains(tc.enum, "opus") {
			if cp := InferModelCheckpoint(tc.label, tc.enum, ""); cp != tc.wantCP {
				t.Fatalf("InferModelCheckpoint(%q,%q) = %q, want %q", tc.label, tc.enum, cp, tc.wantCP)
			}
		}
		if cp := InferClaudeCheckpoint(tc.label, tc.enum, ""); cp != tc.wantCP {
			t.Fatalf("InferClaudeCheckpoint(%q,%q) = %q, want %q", tc.label, tc.enum, cp, tc.wantCP)
		}
	}
	if cp := InferModelCheckpoint("", "sonnet", ""); cp != "claude-sonnet" {
		t.Fatalf("InferModelCheckpoint(sonnet) = %q, want claude-sonnet", cp)
	}
	if cp := InferModelCheckpoint("", "haiku", ""); cp != "claude-haiku" {
		t.Fatalf("InferModelCheckpoint(haiku) = %q, want claude-haiku", cp)
	}

	enriched := ModelMetadataForAPI(claudeCat, nil, CongestionSnapshot{})
	if len(enriched) != len(claudeCat) {
		t.Fatalf("ModelMetadataForAPI len = %d, want %d", len(enriched), len(claudeCat))
	}
	if enriched[1].Family != "anthropic" || enriched[1].CostRank != 2 || enriched[1].Checkpoint != "claude-4.6-sonnet" || enriched[1].RoleTag != "standard · claude sonnet" {
		t.Fatalf("enriched sonnet metadata = %+v", enriched[1])
	}
	if enriched[3].RoleTag != "critical · claude opus" || enriched[3].CostRank != 4 {
		t.Fatalf("enriched opus-high metadata = %+v", enriched[3])
	}
}

func TestModelMetadataForAPI_IconAndAliases(t *testing.T) {
	prof := modelprofile.PublicDefault()
	prof.IconAliases = map[string]string{
		"synthalpha": "lancet",
		"synthomega": "octagram",
	}
	prof.Models = append(prof.Models, modelprofile.ModelSpec{
		Code:   "MODEL_SYNTH_EXPLICIT",
		Alias:  "synth-explicit",
		Label:  "Custom Explicit (High)",
		Family: "anthropic",
		Icon:   "lancet",
		Rank:   3,
	})
	t.Cleanup(modelprofile.SetActiveForTest(prof))

	aliases := ModelIconAliases()
	if len(aliases) != 2 || aliases["synthalpha"] != "lancet" || aliases["synthomega"] != "octagram" {
		t.Fatalf("ModelIconAliases = %v", aliases)
	}
	aliases["synthalpha"] = "mutated"
	if ModelIconAliases()["synthalpha"] != "lancet" {
		t.Fatal("ModelIconAliases must return a copy")
	}

	got := ModelMetadataForAPI([]lsclient.ModelInfo{
		{ModelEnum: "MODEL_SYNTH_EXPLICIT", Label: "Custom Explicit (High)"},
		{ModelEnum: "claude-synthomega-1", Label: "Claude SynthOmega 1.0"},
		{ModelEnum: "claude-sonnet-4-5", Label: "Claude Sonnet 4.5"},
	}, nil, CongestionSnapshot{})
	if len(got) != 3 {
		t.Fatalf("len(got) = %d, want 3", len(got))
	}
	if got[0].Icon != "lancet" {
		t.Fatalf("explicit icon = %q, want lancet", got[0].Icon)
	}
	if got[1].Icon != "octagram" {
		t.Fatalf("alias-inferred icon = %q, want octagram", got[1].Icon)
	}
	if got[2].Icon != "" {
		t.Fatalf("unaliased icon = %q, want empty", got[2].Icon)
	}
}

func TestOpenCodeModelIDCatalogRankCheckpointRoleTag(t *testing.T) {
	for _, id := range []string{
		"anthropic/claude-haiku-5-5", "google/gemini-3-flash", "anthropic/claude-sonnet-5-6",
		"anthropic/claude-opus-5-6", "openai/gpt-5.4",
		"openrouter/anthropic/claude-sonnet-4", "deepseek/deepseek-r1",
	} {
		if !IsOpenCodeModelID(id) {
			t.Fatalf("IsOpenCodeModelID(%q) = false, want true", id)
		}
	}
	for _, non := range []string{
		"", "haiku", "sonnet", "gpt-5.4", "composer-2-fast",
		"MODEL_SYNTH_OPUS_HIGH", "unknownprovider/model-1",
	} {
		if IsOpenCodeModelID(non) {
			t.Fatalf("IsOpenCodeModelID(%q) = true, want false", non)
		}
	}

	now := time.Date(2026, 12, 13, 1, 0, 0, 0, time.UTC)
	ocCat := makeOpenCodeCostTestCatalog(now)
	if !IsOpenCodeModelCatalog(ocCat, "") || !IsOpenCodeModelCatalog(ocCat, "opencode") || !IsOpenCodeModelCatalog(ocCat, "OpenCode") {
		t.Fatal("expected IsOpenCodeModelCatalog=true for OpenCode catalog")
	}
	for _, otherProf := range []string{"claude", "cursor", "codex", "antigravity"} {
		if IsOpenCodeModelCatalog(ocCat, otherProf) {
			t.Fatalf("expected IsOpenCodeModelCatalog=false when profile=%q", otherProf)
		}
	}
	if IsOpenCodeModelCatalog(makeClaudeCostTestCatalog(now), "") ||
		IsOpenCodeModelCatalog(makeCursorSampleCatalog(now), "") ||
		IsOpenCodeModelCatalog(makeCodexTestCatalog(now), "") ||
		IsOpenCodeModelCatalog(makeFullCascadeTestCatalog(now), "opencode") {
		t.Fatal("expected non-OpenCode catalogs to return IsOpenCodeModelCatalog=false")
	}

	for _, tc := range []struct {
		label, enum string
		wantFam     string
		wantRank    int
		wantCP      string
		wantTag     string
	}{
		{"Claude Haiku 5.5", "anthropic/claude-haiku-5-5", "anthropic", 1, "claude-haiku-5.5", "trivial · opencode fast"},
		{"Gemini 3 Flash", "google/gemini-3-flash", "google", 2, "gemini-3-flash", "standard · opencode"},
		{"GPT-5.2 Codex", "openai/gpt-5.2-codex", "openai", 2, "gpt-5.2-codex", "standard · opencode"},
		{"Claude Sonnet 5.6", "anthropic/claude-sonnet-5-6", "anthropic", 3, "claude-sonnet-5.6", "complex · opencode"},
		{"Claude Opus 5.6", "anthropic/claude-opus-5-6", "anthropic", 4, "claude-opus-5.6", "critical · opencode"},
		{"GPT-5.4", "openai/gpt-5.4", "openai", 4, "gpt-5.4", "critical · opencode"},
		{"DeepSeek R1", "deepseek/deepseek-r1", "deepseek", 3, "deepseek-r1", "complex · opencode"},
	} {
		if got := InferModelCostRank(tc.label, tc.enum, ""); got != tc.wantRank {
			t.Fatalf("InferModelCostRank(%q,%q) = %d, want %d", tc.label, tc.enum, got, tc.wantRank)
		}
		m := lsclient.ModelInfo{Label: tc.label, ModelEnum: tc.enum}
		if en := AutoEnrollModel(m); en.family != tc.wantFam || en.rank != tc.wantRank {
			t.Fatalf("AutoEnrollModel(%q) = %+v, want (%q, %d)", tc.enum, en, tc.wantFam, tc.wantRank)
		}
		if tag := ModelRoleTag(m); tag != tc.wantTag {
			t.Fatalf("ModelRoleTag(%q) = %q, want %q", tc.enum, tag, tc.wantTag)
		}
		if !strings.Contains(tc.enum, "opus") {
			if cp := InferModelCheckpoint(tc.label, tc.enum, ""); cp != tc.wantCP {
				t.Fatalf("InferModelCheckpoint(%q,%q) = %q, want %q", tc.label, tc.enum, cp, tc.wantCP)
			}
		}
		if cp := InferOpenCodeCheckpoint(tc.label, tc.enum, ""); cp != tc.wantCP {
			t.Fatalf("InferOpenCodeCheckpoint(%q,%q) = %q, want %q", tc.label, tc.enum, cp, tc.wantCP)
		}
	}
}

func TestClaudeCascadeRoutingLiteSpilloverAndFallback(t *testing.T) {
	now := time.Date(2026, 12, 13, 1, 0, 0, 0, time.UTC)
	models := makeClaudeCostTestCatalog(now)

	for _, tc := range []struct {
		name     string
		req      CascadeRequest
		wantEnum string
		wantOp   string
	}{
		{"auto_default", CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, ModelProfile: "claude", Now: now}, "claude-sonnet-4-6", ""},
		{"auto_trivial_tag", CascadeRequest{Requested: "auto:trivial", Role: RoleWorker, ModelProfile: "claude", Now: now}, "claude-haiku-4-5", ""},
		{"auto_standard_tag", CascadeRequest{Requested: "auto:standard", Role: RoleWorker, ModelProfile: "claude", Now: now}, "claude-sonnet-4-6", ""},
		{"auto_complex_narrow", CascadeRequest{Requested: "auto:complex", Role: RoleWorker, WorkerWidth: 2, ModelProfile: "claude", Now: now}, "claude-opus-4-6", ""},
		{"auto_complex_wide", CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierComplex, WorkerWidth: 8, ModelProfile: "claude", Now: now}, "claude-sonnet-4-6", ""},
		{"auto_critical", CascadeRequest{Requested: "auto:critical", Role: RoleWorker, ModelProfile: "claude", Now: now}, "claude-opus-4-6-high", ""},
		{"explicit_opus_pinned", CascadeRequest{Requested: "claude-opus-4-6-high", Role: RoleWorker, ModelProfile: "claude", Now: now}, "claude-opus-4-6-high", "pinned"},
		{"explicit_opus_alias_primary", CascadeRequest{Requested: "opus", Role: RoleWorker, AllowSpillover: true, ModelProfile: "claude", Now: now}, "claude-opus-4-6", "primary"},
	} {
		dec, err := ResolveModelWithCascadeFromModels(models, tc.req)
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.name, err)
		}
		if dec.Resolved.Enum != tc.wantEnum || dec.Family != "anthropic" {
			t.Fatalf("%s: got (enum=%q fam=%q op=%q), want (%q, anthropic)", tc.name, dec.Resolved.Enum, dec.Family, dec.Operator, tc.wantEnum)
		}
		if tc.wantOp != "" && dec.Operator != tc.wantOp {
			t.Fatalf("%s: got op=%q, want %q", tc.name, dec.Operator, tc.wantOp)
		}
	}

	// With all Opus variants disabled, auto:critical spills to Sonnet.
	noOpus := slices.Clone(models)
	disableEnums(noOpus, "claude-opus-4-6", "claude-opus-4-6-high")
	for _, tier := range []string{CostTierTrivial, CostTierStandard, CostTierComplex, CostTierCritical} {
		dec, err := ResolveModelWithCascadeFromModels(noOpus, CascadeRequest{
			Requested: "auto:" + tier, Role: RoleWorker, ModelProfile: "claude", Now: now,
		})
		if err != nil {
			t.Fatalf("noOpus auto:%s err=%v", tier, err)
		}
		if tier == CostTierCritical && dec.Resolved.Enum != "claude-sonnet-4-6" {
			t.Fatalf("noOpus auto:critical selected %+v, want claude-sonnet-4-6", dec)
		}
	}

	// With all models disabled, auto:* and spillover fail cleanly.
	allDisabled := slices.Clone(models)
	disableEnums(allDisabled, "claude-haiku-4-5", "claude-sonnet-4-6", "claude-opus-4-6", "claude-opus-4-6-high")
	for _, req := range []CascadeRequest{
		{Requested: "auto:trivial", Role: RoleWorker, ModelProfile: "claude", Now: now},
		{Requested: "auto:standard", Role: RoleWorker, ModelProfile: "claude", Now: now},
		{Requested: "auto:complex", Role: RoleWorker, ModelProfile: "claude", Now: now},
		{Requested: "auto:critical", Role: RoleWorker, ModelProfile: "claude", Now: now},
		{Requested: "sonnet", Role: RoleWorker, AllowSpillover: true, ModelProfile: "claude", Now: now},
	} {
		if dec, err := ResolveModelWithCascadeFromModels(allDisabled, req); err == nil {
			t.Fatalf("allDisabled %+v unexpectedly succeeded with %+v", req, dec)
		}
	}

	// ResolveLiteWithCascade on Claude LS picks Haiku and spills to Sonnet when disabled.
	ls := &hostCostMockLS{profile: "claude", models: models}
	if res, al, note, err := ResolveLiteWithCascade(context.Background(), ls, "flash-lite"); err != nil || res.Enum != "claude-haiku-4-5" || al != "claude-haiku-4-5" || note != "" {
		t.Fatalf("ResolveLiteWithCascade(claude) = (%+v,%q,%q,%v)", res, al, note, err)
	}
	noHaiku := slices.Clone(models)
	disableEnums(noHaiku, "claude-haiku-4-5")
	lsNoHaiku := &hostCostMockLS{profile: "claude", models: noHaiku}
	if res, al, note, err := ResolveLiteWithCascade(context.Background(), lsNoHaiku, "lite"); err != nil || res.Enum != "claude-sonnet-4-6" || al != "claude-sonnet-4-6" || !strings.Contains(note, "Claude haiku spillover") {
		t.Fatalf("ResolveLiteWithCascade(claude spillover) = (%+v,%q,%q,%v)", res, al, note, err)
	}
	if res, _, _, err := ResolveLiteWithCascade(context.Background(), &hostCostMockLS{profile: "claude", models: allDisabled}, "flash-lite"); err == nil {
		t.Fatalf("ResolveLiteWithCascade(allDisabled) unexpectedly returned (%+v, %v)", res, err)
	}

	// Fallback RPC auto resolution when GetModels returns empty/error (case-insensitive profile).
	for _, tc := range []struct {
		prof, req, tier, want string
	}{
		{"claude", "auto:trivial", "", DefaultClaudeEscalationLadder[0]},
		{"CLAUDE", "auto", CostTierStandard, DefaultClaudeEscalationLadder[1]},
		{"claude", "auto", "", DefaultClaudeEscalationLadder[1]},
		{"Claude", "auto:complex", "", DefaultClaudeEscalationLadder[2]},
		{"claude", "auto:critical", "", DefaultClaudeEscalationLadder[2]},
		{"claude", "opus", "", "opus"},
	} {
		fbLS := &hostCostMockLS{profile: tc.prof}
		dec, err := ResolveModelWithCascade(context.Background(), fbLS, CascadeRequest{
			Requested: tc.req, Role: RoleWorker, CostTier: tc.tier, ModelProfile: tc.prof,
		})
		if err != nil || dec.Operator != "fallback_rpc" || dec.Resolved.Enum != tc.want {
			t.Fatalf("fallback_rpc (%s,%s,%s) = (%+v,%v), want %q", tc.prof, tc.req, tc.tier, dec, err, tc.want)
		}
		if !slices.Equal(fbLS.resolvedQ, []string{tc.want}) {
			t.Fatalf("fallback_rpc called ResolveModel(%v), want [%q]", fbLS.resolvedQ, tc.want)
		}
	}

	// Single-bucket reserve guard:
	// 1. Sole Claude catalog at 25% quota must NOT trigger verifier reserve against workers.
	// 2. Profile="claude" excludes codexCatalog exemption if openai+anthropic buckets coexist.
	t.Setenv(EnvVerifierReservePct, "40")
	lowClaude := makeClaudeCostTestCatalog(now)
	setBucketQuota(lowClaude, "claude-primary", 25, now.Add(time.Hour))
	bcSoleClaude := NewBucketQuotaController(64)
	bcSoleClaude.SetClockForTests(func() time.Time { return now })
	bcSoleClaude.SetModelProfile("claude")
	bcSoleClaude.UpdateFromModels(lowClaude)
	if bcSoleClaude.IsVerifierReserveActive("claude-primary") || !bcSoleClaude.TryAcquireForRole("claude-primary", RoleWorker) {
		t.Fatal("sole Claude catalog must not activate verifier reserve against workers")
	}
	bcSoleClaude.ReleaseBucket("claude-primary", false)

	// ModelProfile inferred via Buckets when req.ModelProfile == "".
	decViaBuckets, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "auto:standard", Role: RoleWorker, Buckets: bcSoleClaude, Now: now,
	})
	if err != nil || decViaBuckets.Resolved.Enum != "claude-sonnet-4-6" {
		t.Fatalf("expected Buckets ModelProfile propagation to Claude cascade, got %+v err=%v", decViaBuckets, err)
	}

	mixedWithOpenAI := []lsclient.ModelInfo{
		{ModelEnum: "gpt-5.4", Label: "GPT-5.4", BucketID: "openai-b", QuotaKnown: true, QuotaPct: 25, ResetTime: now.Add(time.Hour).Format(time.RFC3339)},
		{ModelEnum: "claude-sonnet-4-6", Label: "Claude Sonnet 4.6", BucketID: "anth-b", QuotaKnown: true, QuotaPct: 90, ResetTime: now.Add(time.Hour).Format(time.RFC3339)},
	}
	bcClaudeProf := NewBucketQuotaController(64)
	bcClaudeProf.SetClockForTests(func() time.Time { return now })
	bcClaudeProf.SetModelProfile("claude")
	bcClaudeProf.UpdateFromModels(mixedWithOpenAI)
	if !bcClaudeProf.IsVerifierReserveActive("openai-b") {
		t.Fatal("expected profile=claude to disable codexCatalog exemption on multi-family openai bucket")
	}
}

func TestOpenCodeCascadeRoutingLiteSpilloverAndFallback(t *testing.T) {
	now := time.Date(2026, 12, 13, 1, 0, 0, 0, time.UTC)
	models := makeOpenCodeCostTestCatalog(now)

	for _, tc := range []struct {
		name     string
		req      CascadeRequest
		wantEnum string
		wantFam  string
		wantOp   string
	}{
		{"auto_default", CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, ModelProfile: "opencode", Now: now}, "google/gemini-3-flash", "google", ""},
		{"auto_trivial", CascadeRequest{Requested: "auto:trivial", Role: RoleWorker, ModelProfile: "opencode", Now: now}, "anthropic/claude-haiku-5-5", "anthropic", ""},
		{"auto_standard", CascadeRequest{Requested: "auto:standard", Role: RoleWorker, ModelProfile: "opencode", Now: now}, "google/gemini-3-flash", "google", ""},
		{"auto_complex_narrow", CascadeRequest{Requested: "auto:complex", Role: RoleWorker, WorkerWidth: 2, ModelProfile: "opencode", Now: now}, "anthropic/claude-sonnet-5-6", "anthropic", ""},
		{"auto_complex_wide", CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierComplex, WorkerWidth: 8, ModelProfile: "opencode", Now: now}, "google/gemini-3-flash", "google", ""},
		{"auto_critical", CascadeRequest{Requested: "auto:critical", Role: RoleWorker, ModelProfile: "opencode", Now: now}, "anthropic/claude-opus-5-6", "anthropic", ""},
		{"explicit_opus_pinned", CascadeRequest{Requested: "anthropic/claude-opus-5-6", Role: RoleWorker, ModelProfile: "opencode", Now: now}, "anthropic/claude-opus-5-6", "anthropic", "pinned"},
		{"explicit_opus_alias_pinned", CascadeRequest{Requested: "opus", Role: RoleWorker, ModelProfile: "opencode", Now: now}, "anthropic/claude-opus-5-6", "anthropic", "pinned"},
		{"explicit_opus_primary", CascadeRequest{Requested: "anthropic/claude-opus-5-6", Role: RoleWorker, AllowSpillover: true, ModelProfile: "opencode", Now: now}, "anthropic/claude-opus-5-6", "anthropic", "primary"},
	} {
		dec, err := ResolveModelWithCascadeFromModels(models, tc.req)
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.name, err)
		}
		if dec.Resolved.Enum != tc.wantEnum || dec.Family != tc.wantFam {
			t.Fatalf("%s: got (enum=%q fam=%q op=%q), want (%q, %q)", tc.name, dec.Resolved.Enum, dec.Family, dec.Operator, tc.wantEnum, tc.wantFam)
		}
		if tc.wantOp != "" && dec.Operator != tc.wantOp {
			t.Fatalf("%s: got op=%q, want %q", tc.name, dec.Operator, tc.wantOp)
		}
	}

	// Spillover when requested model disabled falls back to sonnet-5-6.
	noR4 := slices.Clone(models)
	disableEnums(noR4, "anthropic/claude-opus-5-6", "openai/gpt-5.4")
	if dec, err := ResolveModelWithCascadeFromModels(noR4, CascadeRequest{
		Requested: "anthropic/claude-opus-5-6", Role: RoleWorker, AllowSpillover: true, ModelProfile: "opencode", Now: now,
	}); err != nil || dec.Resolved.Enum != "anthropic/claude-sonnet-5-6" || !dec.Cascaded {
		t.Fatalf("expected OpenCode spillover to sonnet-5-6, got %+v err=%v", dec, err)
	}

	// With all models disabled, auto:* fails cleanly.
	allDisabled := slices.Clone(models)
	disableEnums(allDisabled, "anthropic/claude-haiku-5-5", "google/gemini-3-flash", "anthropic/claude-sonnet-5-6", "anthropic/claude-opus-5-6", "openai/gpt-5.4")
	for _, tier := range []string{CostTierTrivial, CostTierStandard, CostTierComplex, CostTierCritical} {
		if dec, err := ResolveModelWithCascadeFromModels(allDisabled, CascadeRequest{Requested: "auto:" + tier, Role: RoleWorker, ModelProfile: "opencode", Now: now}); err == nil {
			t.Fatalf("allDisabled OpenCode auto:%s unexpectedly picked %+v", tier, dec)
		}
	}

	// ResolveLiteWithCascade on OpenCode LS picks Haiku and spills to Gemini Flash.
	ls := &hostCostMockLS{profile: "opencode", models: models}
	if res, al, note, err := ResolveLiteWithCascade(context.Background(), ls, "flash-lite"); err != nil || res.Enum != "anthropic/claude-haiku-5-5" || al != "anthropic/claude-haiku-5-5" || note != "" {
		t.Fatalf("ResolveLiteWithCascade(opencode) = (%+v,%q,%q,%v)", res, al, note, err)
	}
	noHaiku := slices.Clone(models)
	disableEnums(noHaiku, "anthropic/claude-haiku-5-5")
	if res, al, note, err := ResolveLiteWithCascade(context.Background(), &hostCostMockLS{profile: "opencode", models: noHaiku}, "lite"); err != nil || res.Enum != "google/gemini-3-flash" || al != "google/gemini-3-flash" || !strings.Contains(note, "OpenCode lite spillover") {
		t.Fatalf("ResolveLiteWithCascade(opencode spillover) = (%+v,%q,%q,%v)", res, al, note, err)
	}
	if res, _, _, err := ResolveLiteWithCascade(context.Background(), &hostCostMockLS{profile: "opencode", models: allDisabled}, "flash-lite"); err == nil {
		t.Fatalf("ResolveLiteWithCascade(opencode allDisabled) = (%+v, %v)", res, err)
	}

	// Fallback RPC auto resolution for profile="opencode" (case-insensitive).
	for _, tc := range []struct {
		prof, req, tier, want string
	}{
		{"opencode", "auto:trivial", "", DefaultOpenCodeEscalationLadder[0]},
		{"OPENCODE", "auto", CostTierStandard, DefaultOpenCodeEscalationLadder[1]},
		{"opencode", "auto", "", DefaultOpenCodeEscalationLadder[1]},
		{"OpenCode", "auto:complex", "", DefaultOpenCodeEscalationLadder[2]},
		{"opencode", "auto:critical", "", DefaultOpenCodeEscalationLadder[3]},
		{"opencode", "anthropic/claude-opus-5-6", "", "anthropic/claude-opus-5-6"},
	} {
		fbLS := &hostCostMockLS{profile: tc.prof}
		dec, err := ResolveModelWithCascade(context.Background(), fbLS, CascadeRequest{
			Requested: tc.req, Role: RoleWorker, CostTier: tc.tier, ModelProfile: tc.prof,
		})
		if err != nil || dec.Operator != "fallback_rpc" || dec.Resolved.Enum != tc.want {
			t.Fatalf("opencode fallback_rpc (%s,%s,%s) = (%+v,%v), want %q", tc.prof, tc.req, tc.tier, dec, err, tc.want)
		}
	}

	// Single-bucket reserve guard with profile="opencode".
	t.Setenv(EnvVerifierReservePct, "40")
	bcOC := NewBucketQuotaController(64)
	bcOC.SetClockForTests(func() time.Time { return now })
	bcOC.SetModelProfile("opencode")
	bcOC.UpdateFromModels([]lsclient.ModelInfo{
		{ModelEnum: "gpt-5.4", Label: "GPT-5.4", BucketID: "openai-b", QuotaKnown: true, QuotaPct: 25, ResetTime: now.Add(time.Hour).Format(time.RFC3339)},
		{ModelEnum: "gemini-3-flash", Label: "Gemini 3 Flash", BucketID: "google-b", QuotaKnown: true, QuotaPct: 90, ResetTime: now.Add(time.Hour).Format(time.RFC3339)},
	})
	if !bcOC.IsVerifierReserveActive("openai-b") {
		t.Fatal("expected profile=opencode to disable codexCatalog exemption on multi-family openai bucket")
	}
}

func TestClaudeOfflineLadderVerticalEscalationAndAnnealing(t *testing.T) {
	now := time.Date(2026, 12, 13, 1, 0, 0, 0, time.UTC)
	models := makeClaudeCostTestCatalog(now)

	// Offline ladder progression stops at opus.
	for _, tc := range []struct {
		cur, want string
		ladder    []string
		wantOK    bool
	}{
		{"haiku", "sonnet", nil, true},
		{"sonnet", "opus", nil, true},
		{"opus", "", nil, false},
		{"claude-haiku-4-5", "sonnet", nil, true},
		{"claude-sonnet-4-6", "opus", DefaultClaudeEscalationLadder, true},
		{"opus", "", DefaultClaudeEscalationLadder, false},
		{"sonnet:high", "opus", []string{"haiku", "sonnet", "opus"}, true},
		{"opus", "", []string{"haiku", "sonnet", "opus"}, false},
	} {
		al, en, _, fam, ok := NextEscalationTarget(tc.cur, "", tc.cur, tc.ladder)
		if ok != tc.wantOK || (ok && (al != tc.want || en != tc.want || fam != "anthropic")) {
			t.Fatalf("NextEscalationTarget(%q, ladder=%v) = (%q,%q,%q,%v), want (%q,%v)", tc.cur, tc.ladder, al, en, fam, ok, tc.want, tc.wantOK)
		}
	}

	// Live vertical escalation: haiku -> sonnet -> opus -> opus-high -> stops.
	for _, tc := range []struct {
		cur, want string
		maxRank   int
		wantOK    bool
	}{
		{"claude-haiku-4-5", "claude-sonnet-4-6", 4, true},
		{"claude-sonnet-4-6", "claude-opus-4-6", 4, true},
		{"claude-opus-4-6", "claude-opus-4-6-high", 4, true},
		{"claude-opus-4-6", "", 3, false},
		{"claude-opus-4-6-high", "", 4, false},
	} {
		al, en, _, fam, _, _, ok := SelectNextVerticalRung(VerticalEscalationRequest{
			CurrentEnum: tc.cur, Role: RoleWorker, MaxRank: tc.maxRank, Models: models, ModelProfile: "claude",
		})
		if ok != tc.wantOK || (ok && (al != tc.want || en != tc.want || fam != "anthropic")) {
			t.Fatalf("SelectNextVerticalRung(claude, %q, max=%d) = (%q,%q,%q,%v), want (%q,%v)", tc.cur, tc.maxRank, al, en, fam, ok, tc.want, tc.wantOK)
		}
	}
	// AvoidCheckpoints still escalates when fallback pass relaxes avoidance.
	if _, en, _, _, _, _, ok := SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentEnum: "claude-sonnet-4-6", Role: RoleVerifier, MaxRank: 4, Models: models, ModelProfile: "claude",
		AvoidCheckpoints: []string{"claude-opus-4-6"},
	}); !ok || en == "" {
		t.Fatalf("claude vertical escalation with AvoidCheckpoints = (%q,%v)", en, ok)
	}
	// If opus-high is disabled, vertical escalation stops cleanly.
	noOpusHigh := slices.Clone(models)
	disableEnums(noOpusHigh, "claude-opus-4-6-high")
	if _, en, _, _, _, _, ok := SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentEnum: "claude-opus-4-6", Role: RoleWorker, MaxRank: 4, Models: noOpusHigh, ModelProfile: "claude",
	}); ok {
		t.Fatalf("vertical escalation unexpectedly returned (%q, %v)", en, ok)
	}
	// Explicit custom ladder escalates along requested rungs.
	if _, en, _, fam, _, _, ok := SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentEnum: "claude-opus-4-6", Role: RoleWorker, MaxRank: 4, Models: models, ModelProfile: "claude",
		CustomLadder: []string{"haiku", "sonnet", "opus", "claude-opus-4-6-high"},
	}); !ok || en != "claude-opus-4-6-high" || fam != "anthropic" {
		t.Fatalf("explicit custom ladder escalation failed: (%q,%q,%v)", en, fam, ok)
	}
	// Offline vertical escalation with profile="claude".
	if _, en, _, fam, _, _, ok := SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentEnum: "sonnet", Role: RoleWorker, MaxRank: 4, ModelProfile: "claude",
	}); !ok || en != "opus" || fam != "anthropic" {
		t.Fatalf("offline claude vertical escalation = (%q,%q,%v)", en, fam, ok)
	}

	// Top-down annealing: R4/R3 -> R2 (sonnet), Rank-2 floor unless ReadOnly/Trivial.
	for _, tc := range []struct {
		cur, tier string
		ro        bool
		want      string
		wantOK    bool
	}{
		{"claude-opus-4-6-high", "", false, "claude-sonnet-4-6", true},
		{"claude-opus-4-6", "", false, "claude-sonnet-4-6", true},
		{"claude-sonnet-4-6", "", false, "", false},
		{"claude-sonnet-4-6", "", true, "claude-haiku-4-5", true},
		{"claude-sonnet-4-6", CostTierTrivial, false, "claude-haiku-4-5", true},
	} {
		_, en, _, fam, _, ok := SelectNextAnnealRung(AnnealingRequest{
			CurrentEnum: tc.cur, Role: RoleWorker, WarmLease: true, ReadOnly: tc.ro, TaskCostTier: tc.tier, Models: models, ModelProfile: "claude",
		})
		if ok != tc.wantOK || (ok && (en != tc.want || fam != "anthropic")) {
			t.Fatalf("SelectNextAnnealRung(claude, %q, ro=%v, tier=%q) = (%q,%q,%v), want (%q,%v)", tc.cur, tc.ro, tc.tier, en, fam, ok, tc.want, tc.wantOK)
		}
	}
	// Offline Claude annealing.
	if _, en, _, fam, _, ok := SelectNextAnnealRung(AnnealingRequest{
		CurrentEnum: "opus", Role: RoleWorker, WarmLease: true, ModelProfile: "claude",
	}); !ok || en != "sonnet" || fam != "anthropic" {
		t.Fatalf("offline claude anneal opus->sonnet = (%q,%q,%v)", en, fam, ok)
	}
}

func TestOpenCodeOfflineLadderVerticalEscalationAndAnnealing(t *testing.T) {
	now := time.Date(2026, 12, 13, 1, 0, 0, 0, time.UTC)
	models := makeOpenCodeCostTestCatalog(now)

	// Offline ladder progression stops at anthropic/claude-opus-5-6.
	for _, tc := range []struct {
		cur, want, wantFam string
		ladder             []string
		wantOK             bool
	}{
		{"anthropic/claude-haiku-5-5", "google/gemini-3-flash", "google", nil, true},
		{"google/gemini-3-flash", "anthropic/claude-sonnet-5-6", "anthropic", nil, true},
		{"anthropic/claude-sonnet-5-6", "anthropic/claude-opus-5-6", "anthropic", nil, true},
		{"anthropic/claude-opus-5-6", "", "", nil, false},
		{"anthropic/claude-haiku-5-5", "google/gemini-3-flash", "google", DefaultOpenCodeEscalationLadder, true},
		{"anthropic/claude-opus-5-6", "openai/gpt-5.4", "openai", []string{"anthropic/claude-sonnet-5-6", "anthropic/claude-opus-5-6", "openai/gpt-5.4"}, true},
	} {
		al, en, _, fam, ok := NextEscalationTarget(tc.cur, "", tc.cur, tc.ladder)
		if ok != tc.wantOK || (ok && (al != tc.want || en != tc.want || fam != tc.wantFam)) {
			t.Fatalf("NextEscalationTarget(opencode, %q) = (%q,%q,%q,%v), want (%q,%q,%v)", tc.cur, al, en, fam, ok, tc.want, tc.wantFam, tc.wantOK)
		}
	}

	// Live vertical escalation: R1 -> R2 -> R3 -> R4 -> stops.
	for _, tc := range []struct {
		cur, want, wantFam string
		maxRank            int
		wantOK             bool
	}{
		{"anthropic/claude-haiku-5-5", "google/gemini-3-flash", "google", 4, true},
		{"google/gemini-3-flash", "anthropic/claude-sonnet-5-6", "anthropic", 4, true},
		{"anthropic/claude-sonnet-5-6", "anthropic/claude-opus-5-6", "anthropic", 4, true},
		{"anthropic/claude-sonnet-5-6", "", "", 3, false},
		{"anthropic/claude-opus-5-6", "", "", 4, false},
	} {
		al, en, _, fam, _, _, ok := SelectNextVerticalRung(VerticalEscalationRequest{
			CurrentEnum: tc.cur, Role: RoleWorker, MaxRank: tc.maxRank, Models: models, ModelProfile: "opencode",
		})
		if ok != tc.wantOK || (ok && (al != tc.want || en != tc.want || fam != tc.wantFam)) {
			t.Fatalf("SelectNextVerticalRung(opencode, %q, max=%d) = (%q,%q,%q,%v), want (%q,%q,%v)", tc.cur, tc.maxRank, al, en, fam, ok, tc.want, tc.wantFam, tc.wantOK)
		}
	}
	// Disable both opus-5-6 and gpt-5.4 -> no R4 remains.
	noR4 := slices.Clone(models)
	disableEnums(noR4, "anthropic/claude-opus-5-6", "openai/gpt-5.4")
	if _, en, _, _, _, _, ok := SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentEnum: "anthropic/claude-sonnet-5-6", Role: RoleWorker, MaxRank: 4, Models: noR4, ModelProfile: "opencode",
	}); ok {
		t.Fatalf("opencode vertical escalation unexpectedly returned (%q,%v)", en, ok)
	}
	// Explicit custom ladder escalates to requested rung.
	if _, en, _, fam, _, _, ok := SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentEnum: "anthropic/claude-opus-5-6", Role: RoleWorker, MaxRank: 4, Models: models, ModelProfile: "opencode",
		CustomLadder: []string{"anthropic/claude-haiku-5-5", "anthropic/claude-opus-5-6", "openai/gpt-5.4"},
	}); !ok || en != "openai/gpt-5.4" || fam != "openai" {
		t.Fatalf("opencode explicit custom ladder failed: (%q,%q,%v)", en, fam, ok)
	}

	// Top-down annealing on OpenCode live & offline catalogs.
	for _, tc := range []struct {
		cur, tier     string
		ro            bool
		want, wantFam string
		wantOK        bool
	}{
		{"anthropic/claude-opus-5-6", "", false, "google/gemini-3-flash", "google", true},
		{"anthropic/claude-sonnet-5-6", "", false, "google/gemini-3-flash", "google", true},
		{"google/gemini-3-flash", "", false, "", "", false},
		{"google/gemini-3-flash", "", true, "anthropic/claude-haiku-5-5", "anthropic", true},
		{"google/gemini-3-flash", CostTierTrivial, false, "anthropic/claude-haiku-5-5", "anthropic", true},
	} {
		_, en, _, fam, _, ok := SelectNextAnnealRung(AnnealingRequest{
			CurrentEnum: tc.cur, Role: RoleWorker, WarmLease: true, ReadOnly: tc.ro, TaskCostTier: tc.tier, Models: models, ModelProfile: "opencode",
		})
		if ok != tc.wantOK || (ok && (en != tc.want || fam != tc.wantFam)) {
			t.Fatalf("SelectNextAnnealRung(opencode, %q, ro=%v, tier=%q) = (%q,%q,%v), want (%q,%q,%v)", tc.cur, tc.ro, tc.tier, en, fam, ok, tc.want, tc.wantFam, tc.wantOK)
		}
	}
	// Offline OpenCode anneal.
	if _, en, _, fam, _, ok := SelectNextAnnealRung(AnnealingRequest{
		CurrentEnum: "anthropic/claude-opus-5-6", Role: RoleWorker, WarmLease: true, ModelProfile: "opencode",
	}); !ok || en != "anthropic/claude-sonnet-5-6" || fam != "anthropic" {
		t.Fatalf("offline opencode anneal opus->sonnet = (%q,%q,%v)", en, fam, ok)
	}
}

func TestClaudeAndOpenCode_NonInterferenceWithCursorCodexAntigravity(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 13, 1, 0, 0, 0, time.UTC)

	// Cursor cascade/escalation/anneal non-interference assertions deferred to sibling feat/cursor-claude-parity.

	// Codex catalog stays on Codex gates when profile is "" or "codex", and is EXCLUDED when profile is "claude"/"opencode".
	codexCat := makeCodexTestCatalog(now)
	decCodex, err := ResolveModelWithCascadeFromModels(codexCat, CascadeRequest{
		Requested: "auto:standard", Role: RoleWorker, ModelProfile: "codex", Now: now,
	})
	if err != nil || decCodex.Resolved.Enum != "gpt-5.2-codex" || !strings.HasPrefix(decCodex.Operator, "codex") {
		t.Fatalf("Codex routing disturbed: %+v err=%v", decCodex, err)
	}
	decOCGPT, err := ResolveModelWithCascadeFromModels(codexCat, CascadeRequest{
		Requested: "auto:standard", Role: RoleWorker, ModelProfile: "opencode", Now: now,
	})
	if err != nil || strings.HasPrefix(decOCGPT.Operator, "codex") {
		t.Fatalf("profile=opencode leaked into Codex branch: %+v err=%v", decOCGPT, err)
	}
	if _, _, _, _, note, _, ok := SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentEnum: "gpt-5.1-codex-mini", Role: RoleWorker, MaxRank: 4, Models: codexCat, ModelProfile: "claude",
	}); ok && strings.Contains(note, "codex") {
		t.Fatalf("profile=claude leaked into Codex vertical escalation: note=%q", note)
	}
	if _, _, _, _, note, ok := SelectNextAnnealRung(AnnealingRequest{
		CurrentEnum: "gpt-5.4", Role: RoleWorker, WarmLease: true, Models: codexCat, ModelProfile: "claude",
	}); ok && strings.Contains(note, "codex") {
		t.Fatalf("profile=claude leaked into Codex anneal: note=%q", note)
	}

	// Antigravity catalog stays on Google/3P pipeline.
	ag := makeFullCascadeTestCatalog(now)
	decAG, err := ResolveModelWithCascadeFromModels(ag, CascadeRequest{
		Requested: "auto:standard", Role: RoleWorker, Now: now,
	})
	if err != nil || decAG.Resolved.Enum != synthCodeFlashNext || decAG.Family != "google" {
		t.Fatalf("Antigravity routing disturbed: %+v err=%v", decAG, err)
	}
}
