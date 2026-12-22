package swarm

import (
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	taperpolicy "github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
)

func syntheticShared3PProfile() modelprofile.Profile {
	return modelprofile.Profile{
		Name:      "synth-shared-3p",
		HostBrand: "antigravity",
		DefaultEscalationLadder: []string{
			"flash-lite", "flash-next", "pro-next",
		},
		TierDefaults: map[string]string{
			"trivial":  "flash-lite",
			"standard": "flash-next",
			"complex":  "pro-next",
			"critical": "pro-next",
		},
		Models: []modelprofile.ModelSpec{
			{Code: "SYNTH_FLASH", Alias: "flash-next", Label: "Gemini Flash Next", Family: "google", Checkpoint: "flash-next", Rank: 2, BucketID: "google-flash"},
			{Code: "SYNTH_PRO", Alias: "pro-next", Label: "Gemini Pro Next", Family: "google", Checkpoint: "pro-next", Rank: 4, BucketID: "google-pro"},
			{Code: "SYNTH_OPUS_LOW", Alias: "opus-low", Label: "Claude Opus (Low)", Family: "anthropic", Checkpoint: "opus", Rank: 2, BucketID: "shared-3p-wtu", WTUWeight: 1.0, Deprecated: true},
			{Code: "SYNTH_OPUS_HIGH", Alias: "opus-high", Label: "Claude Opus (High)", Family: "anthropic", Checkpoint: "opus", Rank: 4, BucketID: "shared-3p-wtu", WTUWeight: 1.0, Deprecated: true},
			{Code: "SYNTH_FRONTIER_MED", Alias: "frontier-medium", Label: "Claude Frontier (Medium)", Family: "anthropic", Checkpoint: "frontier", Rank: 3, BucketID: "shared-3p-wtu", WTUWeight: 2.0, EligibleRoles: []string{"verifier"}},
			{Code: "SYNTH_FRONTIER_HIGH", Alias: "frontier-high", Label: "Claude Frontier (High)", Family: "anthropic", Checkpoint: "frontier", Rank: 3, BucketID: "shared-3p-wtu", WTUWeight: 2.0, EligibleRoles: []string{"verifier"}},
			{Code: "SYNTH_ASTRA_LOW", Alias: "astra-low", Label: "GPT-6.3 Astra (Low)", Family: "openai", Checkpoint: "gpt-6.3-astra", Rank: 2, BucketID: "shared-3p-wtu", WTUWeight: 1.0},
			{Code: "SYNTH_ASTRA_MED", Alias: "astra-medium", Aliases: []string{"astra"}, Label: "GPT-6.3 Astra (Medium)", Family: "openai", Checkpoint: "gpt-6.3-astra", Rank: 3, BucketID: "shared-3p-wtu", WTUWeight: 1.0},
			{Code: "SYNTH_ASTRA_HIGH", Alias: "astra-high", Label: "GPT-6.3 Astra (High)", Family: "openai", Checkpoint: "gpt-6.3-astra", Rank: 3, BucketID: "shared-3p-wtu", WTUWeight: 1.0},
			{Code: "SYNTH_SOL_LOW", Alias: "sol-low", Label: "GPT-6.2 Sol (Low)", Family: "openai", Checkpoint: "gpt-6.2-sol", Rank: 2, BucketID: "shared-3p-wtu", WTUWeight: 1.0},
			{Code: "SYNTH_SOL_HIGH", Alias: "sol-high", Label: "GPT-6.2 Sol (High)", Family: "openai", Checkpoint: "gpt-6.2-sol", Rank: 3, BucketID: "shared-3p-wtu", WTUWeight: 1.0},
		},
		Buckets: []modelprofile.BucketSpec{
			{BucketID: "google-flash", Family: "google", Unit: "calls", Window: "20h", Capacity: 20000, Roles: []string{"next", "flash_trust"}},
			{BucketID: "google-pro", Family: "google", Unit: "calls", Window: "20h", Capacity: 5000, Roles: []string{"next"}},
			{BucketID: "shared-3p-wtu", Family: "anthropic", Families: []string{"anthropic", "openai"}, Unit: "WTU", Window: "20h", Capacity: 100000000, Roles: []string{"3p_reserve"}},
		},
		CascadeProfiles: map[string]modelprofile.CascadeProfileSpec{
			"google-verifier":    {DefaultPrimary: "SYNTH_FLASH", OpA: []string{"SYNTH_FLASH", "SYNTH_PRO"}, ScoreEligible: true},
			"anthropic-verifier": {DefaultPrimary: "SYNTH_FRONTIER_MED", IsAnthropic: true, Is3P: true},
			"openai-verifier":    {DefaultPrimary: "SYNTH_ASTRA_MED", Is3P: true},
			"3p-worker":          {DefaultPrimary: "SYNTH_ASTRA_MED", Is3P: true},
			"standard":           {DefaultPrimary: "SYNTH_FLASH", OpA: []string{"SYNTH_FLASH", "SYNTH_PRO"}, ScoreEligible: true},
			"complex-deep":       {DefaultPrimary: "SYNTH_PRO", OpA: []string{"SYNTH_PRO", "SYNTH_FLASH"}, ScoreEligible: true},
		},
	}
}

func TestOpenAI3PParity_SharedBucketReserveAndFallback(t *testing.T) {
	clearFloorEnvVars(t)
	restore := modelprofile.SetActiveForTest(syntheticShared3PProfile())
	defer restore()

	now := time.Date(2026, 12, 20, 5, 0, 0, 0, time.UTC)
	resetAt := now.Add(10 * time.Hour).Format(time.RFC3339)

	makeModels := func(pct3P float64) []lsclient.ModelInfo {
		return []lsclient.ModelInfo{
			{ModelEnum: "SYNTH_FLASH", Label: "Gemini Flash Next", BucketID: "google-flash", QuotaKnown: true, QuotaPct: 80, ResetTime: resetAt},
			{ModelEnum: "SYNTH_PRO", Label: "Gemini Pro Next", BucketID: "google-pro", QuotaKnown: true, QuotaPct: 70, ResetTime: resetAt},
			{ModelEnum: "SYNTH_OPUS_HIGH", Label: "Claude Opus (High)", BucketID: "shared-3p-wtu", QuotaKnown: true, QuotaPct: pct3P, ResetTime: resetAt},
			{ModelEnum: "SYNTH_ASTRA_MED", Label: "GPT-6.3 Astra (Medium)", BucketID: "shared-3p-wtu", QuotaKnown: true, QuotaPct: pct3P, ResetTime: resetAt},
			{ModelEnum: "SYNTH_SOL_HIGH", Label: "GPT-6.2 Sol (High)", BucketID: "shared-3p-wtu", QuotaKnown: true, QuotaPct: pct3P, ResetTime: resetAt},
		}
	}

	// 1. At 35% (<= 40% verifier reserve, > 15% verifier floor):
	//    - Shared bucket advertises BOTH anthropic and openai quota.
	//    - OpenAI worker spills to Google via 3p_google_fallback (identical to Anthropic).
	//    - OpenAI verifier stays on Astra.
	m35 := makeModels(35.0)
	bc := newBucketCtrlAt(now, m35)
	_, famPct := bc.AdvertisedBucketQuotas()
	if famPct["anthropic"] != 35 || famPct["openai"] != 35 {
		t.Fatalf("expected shared 3P bucket to advertise 35%% for both anthropic and openai, got %v", famPct)
	}
	if !bc.IsFamilyUnavailable("openai", false) || bc.IsFamilyUnavailable("openai", true) {
		t.Fatalf("expected openai worker reserve-blocked and verifier open at 35%%")
	}
	if bc.Is3PExhausted() {
		t.Fatal("expected 3P not exhausted at 35%")
	}

	decWorker, err := ResolveModelWithCascadeFromModels(m35, CascadeRequest{
		Requested: "astra-medium", Role: RoleWorker, AllowSpillover: true, Buckets: bc, Now: now,
	})
	if err != nil {
		t.Fatalf("openai worker cascade failed: %v", err)
	}
	if decWorker.Operator != "3p_google_fallback" || !decWorker.FallbackFrom3P || decWorker.Family != "google" {
		t.Fatalf("expected openai worker <=40%% reserve to 3p_google_fallback, got op=%s fb=%v fam=%s", decWorker.Operator, decWorker.FallbackFrom3P, decWorker.Family)
	}

	decVer, err := ResolveModelWithCascadeFromModels(m35, CascadeRequest{
		Requested: "astra-medium", Role: RoleVerifier, AllowSpillover: true, Buckets: bc, Now: now,
	})
	if err != nil {
		t.Fatalf("openai verifier cascade failed: %v", err)
	}
	if decVer.Resolved.Enum != "SYNTH_ASTRA_MED" || decVer.FallbackFrom3P {
		t.Fatalf("expected openai verifier to remain on SYNTH_ASTRA_MED at 35%%, got %+v", decVer)
	}

	// 2. At 10% (<= 15% 3P verifier floor):
	//    - Both anthropic and openai are exhausted; strict cross-family returns ErrStrictCrossFamilyExhausted.
	m10 := makeModels(10.0)
	bc10 := newBucketCtrlAt(now, m10)
	if !bc10.IsFamilyExhausted("openai") || !bc10.IsFamilyExhausted("anthropic") || !bc10.Is3PExhausted() {
		t.Fatalf("expected shared 3P bucket at 10%% to exhaust anthropic, openai, and Is3PExhausted")
	}
	_, err = ResolveModelWithCascadeFromModels(m10, CascadeRequest{
		Requested: "astra-medium", Role: RoleVerifier, AllowSpillover: true, RequireStrictCrossFamily: true, Buckets: bc10, Now: now,
	})
	if err != ErrStrictCrossFamilyExhausted {
		t.Fatalf("expected ErrStrictCrossFamilyExhausted for openai verifier at 10%%, got %v", err)
	}
}

func TestFariReplacement_SolReplacesOpusAndAstraReplacesFrontier(t *testing.T) {
	clearFloorEnvVars(t)
	restore := modelprofile.SetActiveForTest(syntheticShared3PProfile())
	defer restore()

	// Verify built-in Fari opus.fari declares replacement -> gpt-6-2-sol.
	if got := modeltaper.ReplacementFor("opus-high"); got != "gpt-6-2-sol" {
		t.Fatalf("builtin opus.fari ReplacementFor(opus-high) = %q, want gpt-6-2-sol", got)
	}
	if got := modeltaper.ReplacementFor("sol-high"); got != "opus" {
		t.Fatalf("builtin gpt-6-2-sol.fari ReplacementFor(sol-high) = %q, want opus", got)
	}

	now := time.Date(2026, 12, 20, 5, 0, 0, 0, time.UTC)
	resetAt := now.Add(10 * time.Hour).Format(time.RFC3339)
	models := []lsclient.ModelInfo{
		{ModelEnum: "SYNTH_FLASH", Label: "Gemini Flash Next", BucketID: "google-flash", QuotaKnown: true, QuotaPct: 80, ResetTime: resetAt},
		{ModelEnum: "SYNTH_OPUS_HIGH", Label: "Claude Opus (High)", BucketID: "shared-3p-wtu", QuotaKnown: true, QuotaPct: 60, ResetTime: resetAt, Disabled: true},
		{ModelEnum: "SYNTH_OPUS_LOW", Label: "Claude Opus (Low)", BucketID: "shared-3p-wtu", QuotaKnown: true, QuotaPct: 60, ResetTime: resetAt, Disabled: true},
		{ModelEnum: "SYNTH_SOL_LOW", Label: "GPT-6.2 Sol (Low)", BucketID: "shared-3p-wtu", QuotaKnown: true, QuotaPct: 60, ResetTime: resetAt},
		{ModelEnum: "SYNTH_SOL_HIGH", Label: "GPT-6.2 Sol (High)", BucketID: "shared-3p-wtu", QuotaKnown: true, QuotaPct: 60, ResetTime: resetAt},
		{ModelEnum: "SYNTH_FRONTIER_MED", Label: "Claude Frontier (Medium)", BucketID: "shared-3p-wtu", QuotaKnown: true, QuotaPct: 60, ResetTime: resetAt},
		{ModelEnum: "SYNTH_FRONTIER_HIGH", Label: "Claude Frontier (High)", BucketID: "shared-3p-wtu", QuotaKnown: true, QuotaPct: 60, ResetTime: resetAt, Disabled: true},
		{ModelEnum: "SYNTH_ASTRA_LOW", Label: "GPT-6.3 Astra (Low)", BucketID: "shared-3p-wtu", QuotaKnown: true, QuotaPct: 60, ResetTime: resetAt},
		{ModelEnum: "SYNTH_ASTRA_MED", Label: "GPT-6.3 Astra (Medium)", BucketID: "shared-3p-wtu", QuotaKnown: true, QuotaPct: 60, ResetTime: resetAt},
		{ModelEnum: "SYNTH_ASTRA_HIGH", Label: "GPT-6.3 Astra (High)", BucketID: "shared-3p-wtu", QuotaKnown: true, QuotaPct: 60, ResetTime: resetAt},
	}
	bc := newBucketCtrlAt(now, models)

	// 1. Disabled opus-high substitutes via Fari opus.fari replacement -> effort-matched sol-high (even with zero profile op_d!).
	decSol, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "opus-high", Role: RoleVerifier, AllowSpillover: true, Buckets: bc, Now: now,
	})
	if err != nil {
		t.Fatalf("opus-high disabled replacement failed: %v", err)
	}
	if decSol.Resolved.Enum != "SYNTH_SOL_HIGH" || decSol.Operator != "op_d" {
		t.Fatalf("expected opus-high -> SYNTH_SOL_HIGH via Fari replacement op_d, got enum=%s op=%s note=%s", decSol.Resolved.Enum, decSol.Operator, decSol.Note)
	}

	// 2. Overlay Fari taper mapping frontier -> gpt-6-3-astra substitutes effort-matched astra-high when disabled,
	//    and substitutes astra-medium when a worker requests a verifier-only frontier model.
	prevCat := modeltaper.Active()
	defer modeltaper.SetActive(prevCat)
	baseBundle := prevCat.Bundle()
	opusTaper := baseBundle.Tapers["opus"]
	frontierParams := opusTaper.Params
	frontierParams.Replacement = "gpt-6-3-astra"
	frontierSrc, err := taperpolicy.RenderFari("Synthetic frontier checkpoint with Astra replacement", frontierParams, opusTaper.Rules, nil)
	if err != nil {
		t.Fatalf("RenderFari failed: %v", err)
	}
	ov := taperpolicy.Bundle{
		Schema: taperpolicy.Schema,
		Tapers: map[string]taperpolicy.Taper{
			"frontier": {
				Aliases: []string{"claude-frontier", "frontier-high", "frontier-medium"},
				Digest:  taperpolicy.Digest(frontierSrc),
				Source:  frontierSrc,
				Rules:   opusTaper.Rules,
				Params:  frontierParams,
			},
		},
	}
	merged, err := prevCat.WithOverlayBundle(ov)
	if err != nil {
		t.Fatalf("WithOverlayBundle failed: %v", err)
	}
	modeltaper.SetActive(merged)

	decAstraHigh, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "frontier-high", Role: RoleVerifier, AllowSpillover: true, Buckets: bc, Now: now,
	})
	if err != nil {
		t.Fatalf("frontier-high disabled replacement failed: %v", err)
	}
	if decAstraHigh.Resolved.Enum != "SYNTH_ASTRA_HIGH" || decAstraHigh.Operator != "op_d" {
		t.Fatalf("expected frontier-high -> SYNTH_ASTRA_HIGH via Fari replacement op_d, got enum=%s op=%s", decAstraHigh.Resolved.Enum, decAstraHigh.Operator)
	}

	decAstraWorker, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "frontier-medium", Role: RoleWorker, AllowSpillover: true, Buckets: bc, Now: now,
	})
	if err != nil {
		t.Fatalf("frontier-medium worker role-ineligible replacement failed: %v", err)
	}
	if decAstraWorker.Resolved.Enum != "SYNTH_ASTRA_MED" || decAstraWorker.Operator != "op_d" {
		t.Fatalf("expected verifier-only frontier-medium for worker -> SYNTH_ASTRA_MED via Fari replacement op_d, got enum=%s op=%s", decAstraWorker.Resolved.Enum, decAstraWorker.Operator)
	}
}

func TestOpenAI3PParity_GuidedStrictCrossFamilyAcceptsOpenAIVerifier(t *testing.T) {
	t.Setenv(EnvGuidedReview, "1")
	restore := modelprofile.SetActiveForTest(syntheticShared3PProfile())
	defer restore()

	f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
		"conv-coord-openai-strict-cf", "Guided Strict OpenAI CF", "OpenAI + Google verifiers satisfy strict cross_family",
		func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DefaultWitnessStrategy = "cross_family"
			r.RequireStrictCrossFamily = true
			r.DefaultWitnessCount = 2
		},
	)
	w := f.spawn("w1", RoleWorker, "")
	f.spawn("v-openai", RoleVerifier, "", func(r *SpawnMemberRequest) {
		r.Model = "gpt-6.3-astra"
		r.StartParked = true
	})
	f.spawn("v-goog", RoleVerifier, "", func(r *SpawnMemberRequest) {
		r.Model = "gemini-2.5-pro"
		r.StartParked = true
	})
	f.task("t1", "Task verified by OpenAI + Google cross-family pair")

	claimed, err := f.mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      f.id,
		CallerConvID: w.ConversationID,
		TaskName:     "t1",
	})
	if err != nil {
		t.Fatalf("expected OpenAI + Google verifiers to satisfy guided strict cross_family, got err: %v", err)
	}
	if len(claimed.RequiredWitnesses) != 2 {
		t.Fatalf("expected 2 cross-family witnesses, got %v", claimed.RequiredWitnesses)
	}
	hasOpenAI, hasGoog := false, false
	for _, wit := range claimed.RequiredWitnesses {
		if wit == "v-openai" {
			hasOpenAI = true
		}
		if wit == "v-goog" {
			hasGoog = true
		}
	}
	if !hasOpenAI || !hasGoog {
		t.Fatalf("expected [v-openai v-goog], got %v", claimed.RequiredWitnesses)
	}
}
