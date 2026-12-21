package swarm

import (
	"context"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestResolveMemberPinPolicy(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	cases := []struct {
		name               string
		rawModel           string
		resolvedModel      string
		role               string
		effectiveQC        string
		explicitModelPin   bool
		allowSpillover     bool
		strictModelPin     bool
		isAuto             bool
		anthropicExhausted bool
		codexCatalog       bool
		wantErr            bool
		wantExplicit       bool
		wantStrict         bool
		wantSoft           bool
		wantSpawnSpill     bool
		wantPersisted      bool
	}{
		{
			name:           "worker concrete model is soft pin",
			rawModel:       "pro-next",
			resolvedModel:  "pro-next",
			role:           RoleWorker,
			effectiveQC:    QuotaClassWorker,
			wantExplicit:   true,
			wantSoft:       true,
			wantSpawnSpill: true,
			wantPersisted:  true,
		},
		{
			name:           "planner concrete model is soft pin",
			rawModel:       "alpha-high",
			resolvedModel:  "alpha-high",
			role:           RolePlanner,
			effectiveQC:    QuotaClassWorker,
			wantExplicit:   true,
			wantSoft:       true,
			wantSpawnSpill: true,
			wantPersisted:  true,
		},
		{
			name:           "worker flash-lite persists spillover true",
			rawModel:       "flash-lite",
			resolvedModel:  "flash-lite",
			role:           RoleWorker,
			effectiveQC:    QuotaClassWorker,
			wantExplicit:   true,
			wantSoft:       true,
			wantSpawnSpill: true,
			wantPersisted:  true,
		},
		{
			name:           "worker strict_model_pin is hard pin",
			rawModel:       "pro-next",
			resolvedModel:  "pro-next",
			role:           RoleWorker,
			effectiveQC:    QuotaClassWorker,
			strictModelPin: true,
			wantExplicit:   true,
			wantStrict:     true,
			wantSpawnSpill: false,
			wantPersisted:  false,
		},
		{
			name:           "worker flash-lite strict_model_pin forces spawn spill false",
			rawModel:       "flash-lite",
			resolvedModel:  "flash-lite",
			role:           RoleWorker,
			effectiveQC:    QuotaClassWorker,
			strictModelPin: true,
			wantExplicit:   true,
			wantStrict:     true,
			wantSpawnSpill: false,
			wantPersisted:  false,
		},
		{
			name:               "worker strict_model_pin skips anthropic-exhausted auto-enable",
			rawModel:           "opus-high",
			resolvedModel:      "opus-high",
			role:               RoleWorker,
			effectiveQC:        QuotaClassWorker,
			strictModelPin:     true,
			anthropicExhausted: true,
			wantExplicit:       true,
			wantStrict:         true,
			wantSpawnSpill:     false,
			wantPersisted:      false,
		},
		{
			name:             "worker legacy ExplicitModelPin without AllowSpillover stays hard pin",
			rawModel:         "pro-next",
			resolvedModel:    "pro-next",
			role:             RoleWorker,
			effectiveQC:      QuotaClassWorker,
			explicitModelPin: true,
			wantExplicit:     true,
			wantStrict:       true,
			wantSpawnSpill:   false,
			wantPersisted:    false,
		},
		{
			name:             "worker ExplicitModelPin with AllowSpillover is soft pin",
			rawModel:         "pro-next",
			resolvedModel:    "pro-next",
			role:             RoleWorker,
			effectiveQC:      QuotaClassWorker,
			explicitModelPin: true,
			allowSpillover:   true,
			wantExplicit:     true,
			wantSoft:         true,
			wantSpawnSpill:   true,
			wantPersisted:    true,
		},
		{
			name:           "verifier concrete model persists false and keeps reserve spill",
			rawModel:       "opus-high",
			resolvedModel:  "opus-high",
			role:           RoleVerifier,
			effectiveQC:    QuotaClassVerifier,
			wantExplicit:   true,
			wantSpawnSpill: true,
			wantPersisted:  false,
		},
		{
			name:           "verifier-reserve worker concrete model persists false",
			rawModel:       "opus-high",
			resolvedModel:  "opus-high",
			role:           RoleWorker,
			effectiveQC:    QuotaClassVerifier,
			wantExplicit:   true,
			wantSpawnSpill: true,
			wantPersisted:  false,
		},
		{
			name:             "verifier legacy ExplicitModelPin preserves reserve spawn spill",
			rawModel:         "opus-high",
			resolvedModel:    "opus-high",
			role:             RoleVerifier,
			effectiveQC:      QuotaClassVerifier,
			explicitModelPin: true,
			wantExplicit:     true,
			wantStrict:       true,
			wantSpawnSpill:   true,
			wantPersisted:    false,
		},
		{
			name:           "verifier strict_model_pin forces spawn spill false",
			rawModel:       "opus-high",
			resolvedModel:  "opus-high",
			role:           RoleVerifier,
			effectiveQC:    QuotaClassVerifier,
			strictModelPin: true,
			wantExplicit:   true,
			wantStrict:     true,
			wantSpawnSpill: false,
			wantPersisted:  false,
		},
		{
			name:           "verifier standard quota concrete model stays unspilled",
			rawModel:       "pro-next",
			resolvedModel:  "pro-next",
			role:           RoleVerifier,
			effectiveQC:    QuotaClassStandard,
			wantExplicit:   true,
			wantSpawnSpill: false,
			wantPersisted:  false,
		},
		{
			name:           "verifier concrete google flash-next does not spill via reserve",
			rawModel:       "flash-next",
			resolvedModel:  "flash-next",
			role:           RoleVerifier,
			effectiveQC:    QuotaClassVerifier,
			wantExplicit:   true,
			wantSpawnSpill: false,
			wantPersisted:  false,
		},
		{
			name:           "verifier concrete google synthetic flash does not spill via reserve",
			rawModel:       synthCodeFlashNext,
			resolvedModel:  synthCodeFlashNext,
			role:           RoleVerifier,
			effectiveQC:    QuotaClassVerifier,
			wantExplicit:   true,
			wantSpawnSpill: false,
			wantPersisted:  false,
		},
		{
			name:           "verifier concrete google pro does not spill via reserve",
			rawModel:       "pro",
			resolvedModel:  "pro-high",
			role:           RoleVerifier,
			effectiveQC:    QuotaClassVerifier,
			wantExplicit:   true,
			wantSpawnSpill: false,
			wantPersisted:  false,
		},
		{
			name:           "verifier-reserve worker concrete google model does not spill",
			rawModel:       "flash-next",
			resolvedModel:  "flash-next",
			role:           RoleWorker,
			effectiveQC:    QuotaClassVerifier,
			wantExplicit:   true,
			wantSpawnSpill: false,
			wantPersisted:  false,
		},
		{
			name:           "verifier concrete google with explicit allow_spillover still spills",
			rawModel:       "flash-next",
			resolvedModel:  "flash-next",
			role:           RoleVerifier,
			effectiveQC:    QuotaClassVerifier,
			allowSpillover: true,
			wantExplicit:   true,
			wantSpawnSpill: true,
			wantPersisted:  true,
		},
		{
			name:           "verifier concrete google with strict_model_pin stays unspilled",
			rawModel:       "flash-next",
			resolvedModel:  "flash-next",
			role:           RoleVerifier,
			effectiveQC:    QuotaClassVerifier,
			strictModelPin: true,
			wantExplicit:   true,
			wantStrict:     true,
			wantSpawnSpill: false,
			wantPersisted:  false,
		},
		{
			name:           "verifier auto model preserves reserve spill",
			rawModel:       "auto",
			resolvedModel:  "flash-next",
			role:           RoleVerifier,
			effectiveQC:    QuotaClassVerifier,
			isAuto:         true,
			wantSpawnSpill: true,
			wantPersisted:  false,
		},
		{
			name:           "verifier empty model preserves reserve spill",
			rawModel:       "",
			resolvedModel:  "flash-next",
			role:           RoleVerifier,
			effectiveQC:    QuotaClassVerifier,
			isAuto:         true,
			wantSpawnSpill: true,
			wantPersisted:  false,
		},
		{
			name:               "verifier anthropic exhausted preserves google fallback spill",
			rawModel:           "opus-high",
			resolvedModel:      "opus-high",
			role:               RoleVerifier,
			effectiveQC:        QuotaClassVerifier,
			anthropicExhausted: true,
			wantExplicit:       true,
			wantSpawnSpill:     true,
			wantPersisted:      false,
		},
		{
			name:               "verifier anthropic exhausted with strict_model_pin stays unspilled",
			rawModel:           "opus-high",
			resolvedModel:      "opus-high",
			role:               RoleVerifier,
			effectiveQC:        QuotaClassVerifier,
			strictModelPin:     true,
			anthropicExhausted: true,
			wantExplicit:       true,
			wantStrict:         true,
			wantSpawnSpill:     false,
			wantPersisted:      false,
		},
		{
			name:           "auto model unaffected even with strict_model_pin",
			rawModel:       "auto",
			resolvedModel:  "flash-next",
			role:           RoleWorker,
			effectiveQC:    QuotaClassWorker,
			strictModelPin: true,
			isAuto:         true,
			wantSpawnSpill: true,
			wantPersisted:  false,
		},
		{
			name:           "auto tier model unaffected even with strict_model_pin",
			rawModel:       "auto:complex",
			resolvedModel:  "pro-next",
			role:           RoleWorker,
			effectiveQC:    QuotaClassWorker,
			strictModelPin: true,
			isAuto:         true,
			wantSpawnSpill: true,
			wantPersisted:  false,
		},
		{
			name:           "empty model unaffected even with strict_model_pin",
			rawModel:       "",
			resolvedModel:  "flash-next",
			role:           RoleWorker,
			effectiveQC:    QuotaClassWorker,
			strictModelPin: true,
			isAuto:         true,
			wantSpawnSpill: true,
			wantPersisted:  false,
		},
		{
			name:           "codex worker concrete model unchanged",
			rawModel:       "gpt-6-luna:medium",
			resolvedModel:  "gpt-6-luna:medium",
			role:           RoleWorker,
			effectiveQC:    QuotaClassWorker,
			codexCatalog:   true,
			wantExplicit:   true,
			wantSoft:       true,
			wantSpawnSpill: false,
			wantPersisted:  false,
		},
		{
			name:           "strict_model_pin and allow_spillover conflict on concrete model",
			rawModel:       "pro-next",
			role:           RoleWorker,
			effectiveQC:    QuotaClassWorker,
			strictModelPin: true,
			allowSpillover: true,
			wantErr:        true,
		},
		{
			name:           "strict_model_pin and allow_spillover conflict on auto model",
			rawModel:       "auto",
			role:           RoleWorker,
			effectiveQC:    QuotaClassWorker,
			strictModelPin: true,
			allowSpillover: true,
			wantErr:        true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pol, err := resolveMemberPinPolicy(memberPinPolicyInput{
				RawModel:         tc.rawModel,
				Role:             tc.role,
				EffectiveQC:      tc.effectiveQC,
				ExplicitModelPin: tc.explicitModelPin,
				AllowSpillover:   tc.allowSpillover,
				StrictModelPin:   tc.strictModelPin,
			})
			if tc.wantErr {
				if err == nil || !strings.Contains(err.Error(), "mutually exclusive") {
					t.Fatalf("expected mutually exclusive error, got %v", err)
				}
				return
			}
			noErr(t, err, "resolveMemberPinPolicy")
			wantEq(t, pol.ExplicitPin, tc.wantExplicit, "ExplicitPin")
			wantEq(t, pol.StrictPin, tc.wantStrict, "StrictPin")
			wantEq(t, pol.SoftWorkerPin, tc.wantSoft, "SoftWorkerPin")
			gotSpill := resolveSpawnAllowSpillover(spawnCascadeSpillInput{
				RequestedModel:           tc.resolvedModel,
				Role:                     tc.role,
				EffectiveQC:              tc.effectiveQC,
				Policy:                   pol,
				ReqExplicitModelPin:      tc.explicitModelPin,
				IsAuto:                   tc.isAuto,
				AnthropicFamilyExhausted: tc.anthropicExhausted,
				CodexCatalog:             tc.codexCatalog,
			})
			wantEq(t, gotSpill, tc.wantSpawnSpill, "resolveSpawnAllowSpillover")
			wantEq(t, pol.persistedAllowSpillover(tc.codexCatalog), tc.wantPersisted, "persistedAllowSpillover")
		})
	}
}

func TestSpawnMember_SoftVsStrictModelPinPersistence(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	h := newCascadeHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	h.ls.setModels(fullCascadeTestCatalog(80.0, false))
	f := h.initSwarm("conv-coord-pin", "Pin Policy", "Verify soft vs strict pin persistence")

	spawnParked(f, "w-soft", RoleWorker, "pro-next")
	spawnParked(f, "w-lite", RoleWorker, "flash-lite")
	spawnParked(f, "w-strict", RoleWorker, "pro-next", func(r *SpawnMemberRequest) { r.StrictModelPin = true })
	spawnParked(f, "w-legacy", RoleWorker, "pro-next", func(r *SpawnMemberRequest) { r.ExplicitModelPin = true })
	spawnParked(f, "w-legacy-spill", RoleWorker, "pro-next", func(r *SpawnMemberRequest) {
		r.ExplicitModelPin = true
		r.AllowSpillover = true
	})
	spawnParked(f, "v-opus", RoleVerifier, "opus-high")
	spawnParked(f, "w-auto-strict", RoleWorker, "auto", func(r *SpawnMemberRequest) { r.StrictModelPin = true })

	_, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:        f.id,
		CallerConvID:   f.coordConv,
		Name:           "w-conflict",
		Role:           RoleWorker,
		Model:          "pro-next",
		StrictModelPin: true,
		AllowSpillover: true,
		StartParked:    true,
		Brief:          "must fail validation",
	})
	if err == nil || !strings.Contains(err.Error(), "mutually exclusive") {
		t.Fatalf("expected conflict error, got %v", err)
	}

	st := f.state()
	if st.Members["w-conflict"] != nil {
		t.Fatalf("conflicting spawn must not enroll member: %+v", st.Members["w-conflict"])
	}
	for _, want := range []struct {
		name     string
		explicit bool
		spill    bool
		pinRule  string
	}{
		{"w-soft", true, true, "classify.soft_worker"},
		{"w-lite", true, true, "classify.soft_worker"},
		{"w-strict", true, false, "classify.force_strict"},
		{"w-legacy", true, false, "classify.implicit_strict"},
		{"w-legacy-spill", true, true, "classify.soft_worker"},
		{"v-opus", true, false, "classify.concrete"},
		{"w-auto-strict", false, false, "classify.automatic"},
	} {
		mem := st.Members[want.name]
		if mem == nil {
			t.Fatalf("missing member %q", want.name)
		}
		wantEq(t, mem.ExplicitModelPin, want.explicit, want.name+".ExplicitModelPin")
		wantEq(t, mem.AllowSpillover, want.spill, want.name+".AllowSpillover")
		wantEq(t, mem.PinDecision.Rule, want.pinRule, want.name+".PinDecision.Rule")
		wantEq(t, ReplayMemberPinDecision(mem.PinDecision), "match", want.name+" pin replay")
	}

	// Exhausted 3P family: strict_model_pin skips anthropic-exhausted auto-enable, while soft worker spills over.
	h.ls.setModels(fullCascadeTestCatalog(1.0, false))
	wOpusSoft := spawnParked(f, "w-opus-soft", RoleWorker, "opus-high")
	wOpusStrict := spawnParked(f, "w-opus-strict", RoleWorker, "opus-high", func(r *SpawnMemberRequest) { r.StrictModelPin = true })
	wantTrue(t, wOpusSoft.ModelFamily != "anthropic", "expected soft opus worker to spill off exhausted 3P, got %+v", wOpusSoft)
	wantEq(t, wOpusStrict.ModelEnum, synthCodeOpusHigh, "w-opus-strict.ModelEnum")
	wantEq(t, wOpusStrict.AllowSpillover, false, "w-opus-strict.AllowSpillover")
	wantEq(t, wOpusStrict.ExplicitModelPin, true, "w-opus-strict.ExplicitModelPin")

	// Batch forwarding (single and multi-member) and conflict validation.
	single, err := h.mgr.SpawnMemberBatch(h.ctx, SpawnMemberBatchRequest{
		SwarmID:        f.id,
		CallerConvID:   f.coordConv,
		Name:           "wb-one",
		N:              1,
		Role:           RoleWorker,
		Model:          "pro-next",
		StrictModelPin: true,
		StartParked:    true,
		Brief:          "batch single strict",
	})
	noErr(t, err, "SpawnMemberBatch N=1")
	wantEq(t, len(single), 1, "len(single)")
	wantEq(t, single[0].AllowSpillover, false, "wb-one.AllowSpillover")
	wantEq(t, single[0].ExplicitModelPin, true, "wb-one.ExplicitModelPin")

	multi, err := h.mgr.SpawnMemberBatch(h.ctx, SpawnMemberBatchRequest{
		SwarmID:        f.id,
		CallerConvID:   f.coordConv,
		Name:           "wb-two",
		N:              2,
		Role:           RoleWorker,
		Model:          "pro-next",
		StrictModelPin: true,
		StartParked:    true,
		Brief:          "batch multi strict",
	})
	noErr(t, err, "SpawnMemberBatch N=2")
	wantEq(t, len(multi), 2, "len(multi)")
	for _, mem := range multi {
		wantEq(t, mem.AllowSpillover, false, mem.Name+".AllowSpillover")
		wantEq(t, mem.ExplicitModelPin, true, mem.Name+".ExplicitModelPin")
	}

	if _, err := h.mgr.SpawnMemberBatch(h.ctx, SpawnMemberBatchRequest{
		SwarmID:        f.id,
		CallerConvID:   f.coordConv,
		Name:           "wb-bad",
		N:              2,
		Role:           RoleWorker,
		Model:          "pro-next",
		StrictModelPin: true,
		AllowSpillover: true,
		StartParked:    true,
		Brief:          "batch conflict",
	}); err == nil || !strings.Contains(err.Error(), "mutually exclusive") {
		t.Fatalf("expected batch conflict error, got %v", err)
	}
	st = f.state()
	wantTrue(t, st.Members["wb-bad-1"] == nil && st.Members["wb-bad-2"] == nil, "conflicting batch must not enroll members")
}

func TestSpawnMember_OfflineSoftPinAndCodexPersistenceUnchanged(t *testing.T) {
	ctx := context.Background()
	mgr := newCascadeMgr(t, nil)
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Offline Pin",
		GoalPurpose:       "Verify persistence without live LS",
		CoordinatorConvID: "conv-coord-offline",
	})
	noErr(t, err, "InitSwarm")

	wSoft, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-offline",
		Name:         "w-off-soft",
		Role:         RoleWorker,
		Model:        "flash-lite",
		StartParked:  true,
		Brief:        "offline soft",
	})
	noErr(t, err, "SpawnMember offline soft")
	wantEq(t, wSoft.ExplicitModelPin, true, "w-off-soft.ExplicitModelPin")
	wantEq(t, wSoft.AllowSpillover, true, "w-off-soft.AllowSpillover")

	wStrict, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:        snap.SwarmID,
		CallerConvID:   "conv-coord-offline",
		Name:           "w-off-strict",
		Role:           RoleWorker,
		Model:          "flash-lite",
		StrictModelPin: true,
		StartParked:    true,
		Brief:          "offline strict",
	})
	noErr(t, err, "SpawnMember offline strict")
	wantEq(t, wStrict.ExplicitModelPin, true, "w-off-strict.ExplicitModelPin")
	wantEq(t, wStrict.AllowSpillover, false, "w-off-strict.AllowSpillover")

	fCodex := codexRecoveryFixture(t, []lsclient.ModelInfo{
		{ModelEnum: "gpt-6-luna", SupportedReasoningEfforts: []string{"low", "medium"}},
	})
	wCodex := fCodex.spawn("w-codex", RoleWorker, "gpt-6-luna:medium")
	wantEq(t, wCodex.ExplicitModelPin, true, "w-codex.ExplicitModelPin")
	wantEq(t, wCodex.AllowSpillover, false, "w-codex.AllowSpillover")
}

func TestSpawnMember_ExplicitGoogleVerifierNotPromotedToProNext(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	h := newCascadeHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	h.ls.setModels(fullCascadeTestCatalog(80.0, false))
	f := h.initSwarm("conv-coord-ver-pin", "Verifier Pin", "Verify explicit Google verifier is not promoted to pro-next")

	vFlash := spawnParked(f, "v-flash-next", RoleVerifier, "flash-next")
	wantEq(t, vFlash.ModelEnum, synthCodeFlashNext, "v-flash-next.ModelEnum")
	wantEq(t, vFlash.ExplicitModelPin, true, "v-flash-next.ExplicitModelPin")
	wantEq(t, vFlash.AllowSpillover, false, "v-flash-next.AllowSpillover")

	vAuto := spawnParked(f, "v-auto", RoleVerifier, "auto")
	wantEq(t, vAuto.ExplicitModelPin, false, "v-auto.ExplicitModelPin")

	// Exhausted 3P family: Anthropic verifier falls back to Google when !RequireStrictCrossFamily,
	// while strict_model_pin=true stays pinned on Anthropic.
	h.ls.setModels(fullCascadeTestCatalog(1.0, false))
	vOpusFallback := spawnParked(f, "v-opus-fallback", RoleVerifier, "opus-high")
	wantEq(t, vOpusFallback.ModelFamily, "google", "v-opus-fallback.ModelFamily")
	vOpusStrict := spawnParked(f, "v-opus-strict", RoleVerifier, "opus-high", func(r *SpawnMemberRequest) { r.StrictModelPin = true })
	wantEq(t, vOpusStrict.ModelEnum, synthCodeOpusHigh, "v-opus-strict.ModelEnum")
	wantEq(t, vOpusStrict.AllowSpillover, false, "v-opus-strict.AllowSpillover")
}
