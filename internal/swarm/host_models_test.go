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

func makeCodexTestCatalog(now time.Time) []lsclient.ModelInfo {
	r := now.Add(8 * time.Hour).UTC().Format(time.RFC3339)
	return []lsclient.ModelInfo{
		{ModelEnum: "gpt-5.1-codex-mini", Label: "GPT-5.1 Codex Mini", BucketID: "codex-primary", QuotaKnown: true, QuotaPct: 90, ResetTime: r},
		{ModelEnum: "gpt-5.2-codex", Label: "GPT-5.2 Codex", BucketID: "codex-primary", QuotaKnown: true, QuotaPct: 90, ResetTime: r, IsDefault: true},
		{ModelEnum: "gpt-5.3-codex", Label: "GPT-5.3 Codex", BucketID: "codex-primary", QuotaKnown: true, QuotaPct: 90, ResetTime: r},
		{ModelEnum: "gpt-5.4", Label: "GPT-5.4", BucketID: "codex-primary", QuotaKnown: true, QuotaPct: 90, ResetTime: r},
		{ModelEnum: "o4-mini", Label: "o4-mini", BucketID: "codex-primary", QuotaKnown: true, QuotaPct: 90, ResetTime: r},
		{ModelEnum: "o3", Label: "o3", BucketID: "codex-primary", QuotaKnown: true, QuotaPct: 90, ResetTime: r},
	}
}

func TestCodexStaticCatalogWithEffortAliasHints(t *testing.T) {
	// Older catalogs listed supported reasoning efforts in AliasHints.
	codexDriverCat := []lsclient.ModelInfo{
		{ModelEnum: "gpt-5.3-codex", Label: "GPT-5.3 Codex", IsDefault: true, AliasHints: []string{"codex", "codex-default", "low", "medium", "high", "xhigh"}},
		{ModelEnum: "gpt-5.4", Label: "GPT-5.4", AliasHints: []string{"critical", "none", "minimal", "low", "medium", "high", "xhigh"}},
		{ModelEnum: "gpt-5.2-codex", Label: "GPT-5.2 Codex", AliasHints: []string{"low", "medium", "high", "xhigh"}},
		{ModelEnum: "gpt-5.1-codex-mini", Label: "GPT-5.1 Codex Mini", AliasHints: []string{"trivial", "codex-mini", "mini", "low", "medium", "high"}},
		{ModelEnum: "o3", Label: "o3", AliasHints: []string{"low", "medium", "high"}},
		{ModelEnum: "o4-mini", Label: "o4-mini", AliasHints: []string{"low", "medium", "high"}},
	}
	if !IsCodexModelCatalog(codexDriverCat) {
		t.Fatal("expected codexDriverCat IsCodexModelCatalog=true")
	}
	wantRanks := map[string]int{"gpt-5.1-codex-mini": 1, "gpt-5.2-codex": 2, "gpt-5.3-codex": 3, "gpt-5.4": 4, "o4-mini": 1, "o3": 3}
	for _, m := range codexDriverCat {
		if en := AutoEnrollModel(m); en.family != "openai" || en.rank != wantRanks[m.ModelEnum] {
			t.Fatalf("AutoEnrollModel(%s) with effort AliasHints = %+v, want rank %d", m.ModelEnum, en, wantRanks[m.ModelEnum])
		}
	}
	for tier, want := range map[string]string{
		CostTierTrivial:  "gpt-5.1-codex-mini",
		CostTierStandard: "gpt-5.2-codex",
		CostTierComplex:  "gpt-5.3-codex",
		CostTierCritical: "gpt-5.4",
	} {
		dec, err := ResolveModelWithCascadeFromModels(codexDriverCat, CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: tier})
		if err != nil || dec.Resolved.Enum != want {
			t.Fatalf("tier %s = %+v err=%v, want %s", tier, dec, err, want)
		}
	}
	// Effort-suffixed explicit pin matches underlying catalog model cleanly.
	decPin, err := ResolveModelWithCascadeFromModels(codexDriverCat, CascadeRequest{Requested: "gpt-5.3-codex:high", Role: RoleWorker})
	if err != nil || decPin.Resolved.Enum != "gpt-5.3-codex:high" || decPin.Operator != "pinned" {
		t.Fatalf("effort-suffixed pin = %+v err=%v", decPin, err)
	}
}

func TestIsCodexModelIDAndCatalog(t *testing.T) {
	for _, id := range []string{
		"gpt-5.4", "gpt-5.4-mini", "gpt-5.3-codex", "gpt-5.2-codex",
		"gpt-5.1-codex-mini", "gpt-5.1-codex-max", "codex-mini-latest",
		"o3", "o3-pro", "o4-mini", "o1", "gpt-4.1", "gpt-4o",
	} {
		if !IsCodexModelID(id) {
			t.Fatalf("IsCodexModelID(%q) = false, want true", id)
		}
	}
	for _, non := range []string{
		"", "MODEL_GEMINI_FLASH", "MODEL_GEMINI_PRO_MAX",
		"Gemini Flash Next", "Claude Opus (High)", "flash-lite",
		"flash-next", "pro-next", "opus-high", "Mystery Alpha", "hello3",
	} {
		if IsCodexModelID(non) {
			t.Fatalf("IsCodexModelID(%q) = true, want false", non)
		}
	}

	now := time.Date(2026, 12, 12, 2, 0, 0, 0, time.UTC)
	codexCat := makeCodexTestCatalog(now)
	if !IsCodexModelCatalog(codexCat) {
		t.Fatal("expected IsCodexModelCatalog(codexCat) = true")
	}
	if IsCodexModelCatalog(nil) {
		t.Fatal("expected IsCodexModelCatalog(nil) = false")
	}
	if IsCodexModelCatalog(makePublicDefaultTestCatalog(now)) {
		t.Fatal("expected IsCodexModelCatalog(antigravity) = false")
	}
	mixed := append(slices.Clone(codexCat), lsclient.ModelInfo{ModelEnum: "MODEL_GEMINI_FLASH", Label: "Gemini Flash"})
	if IsCodexModelCatalog(mixed) {
		t.Fatal("expected mixed catalog with MODEL_* to return IsCodexModelCatalog=false")
	}
}

func TestCodexModelRanksCheckpointsTagsAndSingleBucketReserve(t *testing.T) {
	for _, tc := range []struct {
		id       string
		wantRank int
		wantCP   string
		wantTag  string
	}{
		{"gpt-5.1-codex-mini", 1, "codex-mini", "trivial · codex"},
		{"gpt-5.4-mini", 1, "codex-mini", "trivial · codex"},
		{"codex-mini-latest", 1, "codex-mini", "trivial · codex"},
		{"o4-mini", 1, "o4-mini", "trivial · codex"},
		{"gpt-5.2-codex", 2, "gpt-5.2-codex", "standard · codex"},
		{"gpt-5.1-codex", 2, "gpt-5.1-codex", "standard · codex"},
		{"gpt-5.3-codex", 3, "gpt-5.3-codex", "complex · codex"},
		{"o3", 3, "o3", "complex · codex"},
		{"gpt-5.4", 4, "gpt-5.4", "critical · openai"},
		{"gpt-5.1-codex-max", 4, "gpt-5.1-codex", "critical · openai"},
		{"o3-pro", 4, "o3", "critical · openai"},
	} {
		if got := InferModelCostRank(tc.id, tc.id, ""); got != tc.wantRank {
			t.Fatalf("InferModelCostRank(%q) = %d, want %d", tc.id, got, tc.wantRank)
		}
		if cp := InferModelCheckpoint(tc.id, tc.id, ""); cp != tc.wantCP {
			t.Fatalf("InferModelCheckpoint(%q) = %q, want %q", tc.id, cp, tc.wantCP)
		}
		if tag := ModelRoleTag(lsclient.ModelInfo{ModelEnum: tc.id, Label: tc.id}); tag != tc.wantTag {
			t.Fatalf("ModelRoleTag(%q) = %q, want %q", tc.id, tag, tc.wantTag)
		}
		if en := AutoEnrollModel(lsclient.ModelInfo{ModelEnum: tc.id, Label: tc.id}); en.family != "openai" || en.rank != tc.wantRank {
			t.Fatalf("AutoEnrollModel(%q) = %+v, want (openai, %d)", tc.id, en, tc.wantRank)
		}
	}

	// Single-bucket Codex catalog at 25% quota must NOT lock out workers behind 40% verifier reserve.
	now := time.Date(2026, 12, 12, 2, 0, 0, 0, time.UTC)
	lowCodex := makeCodexTestCatalog(now)
	setBucketQuota(lowCodex, "codex-primary", 25, now.Add(time.Hour))
	bc := newBucketCtrlAt(now, lowCodex)
	if bc.IsVerifierReserveActive("codex-primary") {
		t.Fatal("single Codex catalog bucket must not activate verifier reserve against sole family")
	}
	if !bc.TryAcquireForRole("codex-primary", RoleWorker) {
		t.Fatal("worker must be able to acquire Codex bucket at 25% quota")
	}
	bc.ReleaseBucket("codex-primary", false)
}

func TestCodexCascadeTierRoutingAvoidCheckpointsAndSpillover(t *testing.T) {
	now := time.Date(2026, 12, 12, 2, 0, 0, 0, time.UTC)
	models := makeCodexTestCatalog(now)

	for _, tc := range []struct {
		name     string
		req      CascadeRequest
		wantEnum string
	}{
		{"auto_trivial", CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierTrivial, Now: now}, "gpt-5.1-codex-mini"},
		{"auto_standard", CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard, Now: now}, "gpt-5.2-codex"},
		{"auto_complex", CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierComplex, WorkerWidth: 2, Now: now}, "gpt-5.3-codex"},
		{"auto_complex_wide", CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierComplex, WorkerWidth: 8, Now: now}, "gpt-5.2-codex"},
		{"auto_critical", CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierCritical, Now: now}, "gpt-5.4"},
		{"antigravity_flash_lite", CascadeRequest{Requested: "flash-lite", Role: RoleWorker, AllowSpillover: true, Now: now}, "gpt-5.1-codex-mini"},
		{"antigravity_flash_next", CascadeRequest{Requested: "flash-next", Role: RoleWorker, AllowSpillover: true, Now: now}, "gpt-5.2-codex"},
		{"antigravity_pro_next", CascadeRequest{Requested: "pro-next", Role: RoleWorker, AllowSpillover: true, Now: now}, "gpt-5.4"},
		{"antigravity_opus_high_verifier", CascadeRequest{Requested: "opus-high", Role: RoleVerifier, AllowSpillover: true, Now: now}, "gpt-5.4"},
		{"explicit_pin", CascadeRequest{Requested: "o3", Role: RoleWorker, Now: now}, "o3"},
		{"avoid_worker_checkpoint", CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleVerifier, CostTier: CostTierComplex, AvoidCheckpoints: []string{"gpt-5.3-codex"}, Now: now}, "o3"},
	} {
		dec, err := ResolveModelWithCascadeFromModels(models, tc.req)
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.name, err)
		}
		if dec.Resolved.Enum != tc.wantEnum || dec.Family != "openai" {
			t.Fatalf("%s: got (enum=%q fam=%q op=%q), want (%q, openai)", tc.name, dec.Resolved.Enum, dec.Family, dec.Operator, tc.wantEnum)
		}
	}

	if _, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{Requested: "nonexistent-model", Role: RoleWorker, Now: now}); err == nil {
		t.Fatal("expected error for nonexistent explicit pin on Codex catalog")
	}

	// Disabled/degraded primary spills cleanly to healthy fallback.
	degradedModels := slices.Clone(models)
	disableEnums(degradedModels, "gpt-5.2-codex")
	decSpill, err := ResolveModelWithCascadeFromModels(degradedModels, CascadeRequest{Requested: "gpt-5.2-codex", Role: RoleWorker, AllowSpillover: true, Now: now})
	if err != nil || decSpill.Resolved.Enum == "gpt-5.2-codex" || !decSpill.Cascaded || decSpill.Note == "" {
		t.Fatalf("expected disabled gpt-5.2-codex spillover, got dec=%+v err=%v", decSpill, err)
	}

	// ResolveLiteWithCascade on Codex LS picks mini without note, spills when disabled.
	ls := newFakeSwarmLS()
	ls.setModels(models)
	res, al, note, err := ResolveLiteWithCascade(context.Background(), ls, "flash-lite")
	if err != nil || res.Enum != "gpt-5.1-codex-mini" || al != "gpt-5.1-codex-mini" || note != "" {
		t.Fatalf("ResolveLiteWithCascade codex = (%+v, %q, %q, %v)", res, al, note, err)
	}
	ls.setModels(func() []lsclient.ModelInfo {
		cp := slices.Clone(models)
		disableEnums(cp, "gpt-5.1-codex-mini", "o4-mini")
		return cp
	}())
	res2, al2, note2, err2 := ResolveLiteWithCascade(context.Background(), ls, "flash-lite")
	if err2 != nil || res2.Enum != "gpt-5.2-codex" || al2 != "gpt-5.2-codex" || note2 == "" {
		t.Fatalf("ResolveLiteWithCascade codex spillover = (%+v, %q, %q, %v)", res2, al2, note2, err2)
	}
}

func TestCodexVerticalEscalationAnnealingAndAntigravitySafety(t *testing.T) {
	now := time.Date(2026, 12, 12, 2, 0, 0, 0, time.UTC)
	models := makeCodexTestCatalog(now)

	// Vertical escalation steps upward cleanly across live Codex catalog and respects MaxRank.
	for _, tc := range []struct {
		cur      string
		maxRank  int
		wantEnum string
		wantOK   bool
	}{
		{"gpt-5.1-codex-mini", 4, "gpt-5.2-codex", true},
		{"gpt-5.2-codex", 4, "gpt-5.3-codex", true},
		{"gpt-5.3-codex", 4, "gpt-5.4", true},
		{"gpt-5.2-codex", 2, "", false},
		{"gpt-5.4", 4, "", false},
	} {
		al, en, _, fam, _, _, ok := SelectNextVerticalRung(VerticalEscalationRequest{
			CurrentEnum: tc.cur, Role: RoleWorker, MaxRank: tc.maxRank, Models: models,
		})
		if ok != tc.wantOK || (ok && (en != tc.wantEnum || al != tc.wantEnum || fam != "openai")) {
			t.Fatalf("SelectNextVerticalRung(%s, max=%d) = (%q,%q,%q,%v), want (%q,%v)", tc.cur, tc.maxRank, al, en, fam, ok, tc.wantEnum, tc.wantOK)
		}
	}

	if _, enum, _, _, ok := NextEscalationTarget("gpt-5.1-codex-mini", "", "gpt-5.1-codex-mini", nil); ok {
		t.Fatalf("offline Codex escalation selected %q", enum)
	}

	// Top-down annealing steps downward and honors Rank-2 warm-lease floor.
	for _, tc := range []struct {
		cur      string
		warm     bool
		ro       bool
		tier     string
		wantEnum string
		wantOK   bool
	}{
		{"gpt-5.4", true, false, "", "gpt-5.2-codex", true},
		{"gpt-5.3-codex", true, false, "", "gpt-5.2-codex", true},
		{"gpt-5.2-codex", true, false, "", "", false},
		{"gpt-5.2-codex", true, true, "", "gpt-5.1-codex-mini", true},
		{"gpt-5.2-codex", true, false, CostTierTrivial, "gpt-5.1-codex-mini", true},
	} {
		_, en, _, fam, _, ok := SelectNextAnnealRung(AnnealingRequest{
			CurrentEnum: tc.cur, Role: RoleWorker, WarmLease: tc.warm, ReadOnly: tc.ro, TaskCostTier: tc.tier, Models: models,
		})
		if ok != tc.wantOK || (ok && (en != tc.wantEnum || fam != "openai")) {
			t.Fatalf("SelectNextAnnealRung(%s, warm=%v, ro=%v, tier=%q) = (%q,%q,%v), want (%q,%v)", tc.cur, tc.warm, tc.ro, tc.tier, en, fam, ok, tc.wantEnum, tc.wantOK)
		}
	}

	// Regression guard: Antigravity/Gemini routing remains completely undisturbed.
	t.Cleanup(modelprofile.SetActiveForTest(modelprofile.PublicDefault()))
	ag := makePublicDefaultTestCatalog(now)
	decAG, err := ResolveModelWithCascadeFromModels(ag, CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard, Now: now})
	if err != nil || decAG.Resolved.Enum != "flash" || decAG.Family != "google" || strings.Contains(decAG.Operator, "codex") {
		t.Fatalf("Antigravity routing disturbed: %+v err=%v", decAG, err)
	}
}

func TestCodexModelSwitchUsesTargetEffort(t *testing.T) {
	models := []lsclient.ModelInfo{
		{ModelEnum: "gpt-6.1-terra", SupportedReasoningEfforts: []string{"low", "medium"}},
		{ModelEnum: "gpt-6.2-sol", SupportedReasoningEfforts: []string{"medium", "high"}},
		{ModelEnum: "gpt-6.2-astra", SupportedReasoningEfforts: []string{"high", "max"}},
	}

	alias, enum, _, _, _, _, ok := SelectNextVerticalRung(VerticalEscalationRequest{CurrentEnum: "gpt-6.1-terra:medium", Role: RoleWorker, Models: models})
	if !ok || alias != "gpt-6.2-sol" || enum != "gpt-6.2-sol:high" {
		t.Fatalf("escalate Terra to Sol: alias=%q model=%q ok=%t", alias, enum, ok)
	}
	alias, enum, _, _, _, _, ok = SelectNextVerticalRung(VerticalEscalationRequest{CurrentEnum: enum, Role: RoleWorker, Models: models})
	if !ok || alias != "gpt-6.2-astra" || enum != "gpt-6.2-astra:high" {
		t.Fatalf("escalate to Astra without xhigh: alias=%q model=%q ok=%t", alias, enum, ok)
	}
	alias, enum, _, _, _, ok = SelectNextAnnealRung(AnnealingRequest{CurrentEnum: enum, Role: RoleWorker, Models: models})
	if !ok || alias != "gpt-6.1-terra" || enum != "gpt-6.1-terra:medium" {
		t.Fatalf("anneal Astra to Terra: alias=%q model=%q ok=%t", alias, enum, ok)
	}
}

func TestCodexNamedFamiliesSelectAvailableGenerationAndEffort(t *testing.T) {
	// Scope matches model/list: quotas may be absent, and the same family can
	// have several generations. A default is not guaranteed in every rank.
	ids := []string{"gpt-6-astra", "gpt-6-luna", "gpt-6.1-sol", "gpt-6.1-terra", "gpt-5.6-luna", "gpt-6.2-astra", "gpt-6.2-sol", "gpt-6.3-sol"}
	var models []lsclient.ModelInfo
	for _, id := range ids {
		models = append(models, lsclient.ModelInfo{
			ModelEnum: id, Label: id, IsDefault: id == "gpt-6.2-sol", Disabled: id == "gpt-6.3-sol",
			SupportedReasoningEfforts: []string{"low", "medium", "high", "xhigh"},
		})
	}
	for _, tc := range []struct{ tier, id, effort string }{
		{"trivial", "gpt-6-luna", "low"}, {"standard", "gpt-6.1-terra", "medium"},
		{"complex", "gpt-6.2-sol", "high"}, {"critical", "gpt-6.2-astra", "xhigh"},
	} {
		req := CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: tc.tier}
		dec, err := ResolveModelWithCascadeFromModels(models, req)
		if err != nil || dec.Resolved.Enum != tc.id+":"+tc.effort || dec.Alias != tc.id || dec.Checkpoint != tc.id {
			t.Errorf("auto:%s = %+v, %v", tc.tier, dec, err)
		}
	}
	dec, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{Requested: "auto:critical", Role: RoleVerifier, AvoidCheckpoints: []string{"gpt-6.2-astra:high"}})
	if err != nil || dec.Resolved.Enum != "gpt-6-astra:xhigh" {
		t.Errorf("independent checkpoint selection = %+v, %v", dec, err)
	}
}

func makeCursorTestCatalog(now time.Time) []lsclient.ModelInfo {
	r := now.Add(8 * time.Hour).UTC().Format(time.RFC3339)
	return []lsclient.ModelInfo{
		{ModelEnum: "auto", Label: "Auto", BucketID: "cursor-auto", QuotaKnown: true, QuotaPct: 100, ResetTime: r},
		{ModelEnum: "composer-2-fast", Label: "Composer 2 Fast", BucketID: "cursor-composer", QuotaKnown: true, QuotaPct: 90, ResetTime: r},
		{ModelEnum: "gemini-3-flash", Label: "Gemini 3 Flash", BucketID: "cursor-google", QuotaKnown: true, QuotaPct: 90, ResetTime: r, IsDefault: true},
		{ModelEnum: "claude-4.6-sonnet", Label: "Claude 4.6 Sonnet", BucketID: "cursor-anthropic", QuotaKnown: true, QuotaPct: 90, ResetTime: r},
		{ModelEnum: "claude-4.6-opus-max", Label: "Claude 4.6 Opus Max", BucketID: "cursor-anthropic", QuotaKnown: true, QuotaPct: 90, ResetTime: r},
		{ModelEnum: "gpt-5.4", Label: "GPT-5.4", BucketID: "cursor-openai", QuotaKnown: true, QuotaPct: 85, ResetTime: r},
	}
}

func TestCursorModelIDCatalogIsolationAndComposerFamily(t *testing.T) {
	if fam := inferModelFamily("Composer 2 Fast", "composer-2-fast", ""); fam != "composer" {
		t.Fatalf("inferModelFamily(composer-2-fast) = %q, want composer", fam)
	}
	if fam := inferModelFamily("Auto", "auto", ""); fam != "auto" {
		t.Fatalf("inferModelFamily(auto) = %q, want auto", fam)
	}
	for _, id := range []string{"composer-2-fast", "composer-2", "gemini-3-flash", "claude-4.6-sonnet", "claude-4.6-opus-max"} {
		if !IsCursorModelID(id) {
			t.Fatalf("IsCursorModelID(%q) = false, want true", id)
		}
	}
	for _, non := range []string{
		"", "auto", "auto:trivial", "gpt-5.4",
		"anthropic/claude-sonnet-5-5", "google/gemini-3-flash", "openai/gpt-5.4", "custom/composer-2",
		"MODEL_GEMINI_FLASH", "flash-lite", "flash-next", "pro-next", "opus-high", "haiku", "sonnet", "opus",
	} {
		if IsCursorModelID(non) {
			t.Fatalf("IsCursorModelID(%q) = true, want false", non)
		}
	}

	now := time.Date(2026, 12, 13, 1, 0, 0, 0, time.UTC)
	cursorCat := makeCursorTestCatalog(now)
	if !IsCursorModelCatalog(cursorCat, "") || !IsCursorModelCatalog(cursorCat, "cursor") {
		t.Fatal("expected IsCursorModelCatalog=true for Cursor catalog")
	}
	for _, otherProf := range []string{"claude", "opencode", "codex", "antigravity"} {
		if IsCursorModelCatalog(cursorCat, otherProf) {
			t.Fatalf("IsCursorModelCatalog(cursorCat, %q) = true, want false", otherProf)
		}
	}
	if IsCursorModelCatalog(makePublicDefaultTestCatalog(now), "cursor") ||
		IsCursorModelCatalog(makeOpenCodeTestCatalog(now), "") ||
		IsCursorModelCatalog(makeOpenCodeTestCatalog(now), "cursor") ||
		IsCursorModelCatalog(makeClaudeTestCatalog(now), "claude") ||
		IsCursorModelCatalog(makeCodexTestCatalog(now), "") {
		t.Fatal("expected non-Cursor catalogs to remain isolated from IsCursorModelCatalog")
	}
	if !IsCursorModelCatalog(makeCodexTestCatalog(now), "cursor") {
		t.Fatal("expected gpt-only catalog with profile=cursor to return IsCursorModelCatalog=true")
	}

	// Cursor cascade, escalation, and annealing.
	for _, tc := range []struct {
		tier, want string
	}{
		{CostTierTrivial, "composer-2-fast"},
		{CostTierStandard, "gemini-3-flash"},
		{CostTierComplex, "claude-4.6-sonnet"},
		{CostTierCritical, "claude-4.6-opus-max"},
	} {
		dec, err := ResolveModelWithCascadeFromModels(cursorCat, CascadeRequest{
			Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: tc.tier, ModelProfile: "cursor", Now: now,
		})
		if err != nil || dec.Resolved.Enum != tc.want {
			t.Fatalf("Cursor auto %s = (%+v, %v), want %q", tc.tier, dec, err, tc.want)
		}
	}

	// Vertical escalation and annealing across Cursor catalog.
	if _, en, _, _, _, _, ok := SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentEnum: "composer-2-fast", Role: RoleWorker, Models: cursorCat, ModelProfile: "cursor",
	}); !ok || en != "gemini-3-flash" {
		t.Fatalf("Cursor vertical escalation from composer-2-fast = (%q,%v), want gemini-3-flash", en, ok)
	}
	if _, en, _, _, _, _, ok := SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentEnum: "claude-4.6-sonnet", Role: RoleWorker, Models: cursorCat, ModelProfile: "cursor",
	}); !ok || en != "claude-4.6-opus-max" {
		t.Fatalf("Cursor vertical escalation from claude-4.6-sonnet = (%q,%v), want claude-4.6-opus-max", en, ok)
	}
	if _, en, _, _, _, ok := SelectNextAnnealRung(AnnealingRequest{
		CurrentEnum: "claude-4.6-opus-max", Role: RoleWorker, WarmLease: true, Models: cursorCat, ModelProfile: "cursor",
	}); !ok || en != "gemini-3-flash" {
		t.Fatalf("Cursor anneal from claude-4.6-opus-max = (%q,%v), want gemini-3-flash", en, ok)
	}
	if _, en, _, _, ok := NextEscalationTarget("composer-2-fast", "", "", nil); !ok || en != "gemini-3-flash" {
		t.Fatalf("NextEscalationTarget(composer-2-fast) = (%q,%v), want gemini-3-flash", en, ok)
	}
}
