package swarm

import (
	"encoding/json"
	"math"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestDynamicModelPolicy_DefaultsLayoutNormalizeCloneAndEnv(t *testing.T) {
	// 1. Verify pointer-grouped struct layout: all pointer-containing fields
	// strictly precede the scalar tail (zero GC scan over scalar tail).
	for _, tc := range []struct {
		name string
		typ  reflect.Type
	}{
		{"DynamicModelPolicy", reflect.TypeOf(DynamicModelPolicy{})},
		{"TaperRungRequest", reflect.TypeOf(TaperRungRequest{})},
		{"TaperRungDecision", reflect.TypeOf(TaperRungDecision{})},
	} {
		sz := tc.typ.Size()
		var lastPtrEnd uintptr
		sawScalar := false
		for i := 0; i < tc.typ.NumField(); i++ {
			f := tc.typ.Field(i)
			isPtr := containsPointer(f.Type)
			if isPtr {
				if sawScalar {
					t.Fatalf("%s field %s (%s) contains pointer after scalar field", tc.name, f.Name, f.Type)
				}
				if end := f.Offset + f.Type.Size(); end > lastPtrEnd {
					lastPtrEnd = end
				}
			} else {
				sawScalar = true
			}
		}
		if lastPtrEnd >= sz {
			t.Fatalf("%s must have pointer-free scalar tail (size=%d lastPtrEnd=%d)", tc.name, sz, lastPtrEnd)
		}
		t.Logf("%-20s size=%4d ptrbytes=%4d scalar_tail=%4d", tc.name, sz, lastPtrEnd, sz-lastPtrEnd)
	}

	// 2. Verify exact default policy fields.
	def := DefaultDynamicModelPolicy()
	wantEq(t, def.Mode, TaperModeActive, "Mode")
	wantEq(t, def.SafeStepGate, true, "SafeStepGate")
	wantEq(t, def.StartRoutingEnabled, true, "StartRoutingEnabled (Q8)")
	wantEq(t, def.GraphPropagationEnabled, true, "GraphPropagationEnabled")
	wantEq(t, def.MinModelCallsBeforeTaper, 2, "MinModelCallsBeforeTaper")
	wantEq(t, def.MinStepsBeforeTaper, 6, "MinStepsBeforeTaper")
	wantEq(t, def.CheckIntervalCalls, 2, "CheckIntervalCalls")
	wantEq(t, def.CheckIntervalSteps, 6, "CheckIntervalSteps")
	wantEq(t, def.SwitchCooldownSec, 30, "SwitchCooldownSec")
	wantEq(t, def.MaxSwitchesPerGen, 2, "MaxSwitchesPerGen")
	wantEq(t, def.SyncDecisionTimeoutMs, 2500, "SyncDecisionTimeoutMs")
	wantEq(t, def.TreatmentPct, 100, "TreatmentPct")
	wantEq(t, def.MinConfThinking, 0.68, "MinConfThinking")
	wantEq(t, def.MinConfModel, 0.75, "MinConfModel")
	wantEq(t, def.MinConfEscalate, 0.75, "MinConfEscalate")
	wantEq(t, def.AllowLiteTail, false, "AllowLiteTail")
	wantEq(t, def.ParentMidTaskComlinkEnabled, true, "ParentMidTaskComlinkEnabled")
	wantEq(t, def.CacheBreakEvenGate, true, "CacheBreakEvenGate")
	wantEq(t, def.SingleJumpOnCacheBust, true, "SingleJumpOnCacheBust")
	wantEq(t, def.CrossTierEscalation, true, "CrossTierEscalation")
	wantEq(t, def.EscalationAllRoles, false, "EscalationAllRoles")

	// 3. Verify NormalizeDynamicModelPolicy & NormalizeDynamicModelPolicyPtr.
	normZero := NormalizeDynamicModelPolicy(DynamicModelPolicy{Mode: " ACTIVE ", TreatmentPct: 0})
	wantEq(t, normZero.Mode, TaperModeActive, "trimmed active mode")
	wantEq(t, normZero.TreatmentPct, 0, "explicit 0 TreatmentPct must be preserved")
	wantEq(t, normZero.MinModelCallsBeforeTaper, 2, "zero MinModelCallsBeforeTaper -> default")
	wantEq(t, normZero.MinStepsBeforeTaper, 6, "zero MinStepsBeforeTaper -> default")
	wantEq(t, normZero.CheckIntervalCalls, 2, "zero CheckIntervalCalls -> default")
	wantEq(t, normZero.CheckIntervalSteps, 6, "zero CheckIntervalSteps -> default")
	wantEq(t, normZero.SwitchCooldownSec, 30, "zero SwitchCooldownSec -> default")
	wantEq(t, normZero.MaxSwitchesPerGen, 2, "zero MaxSwitchesPerGen -> default")
	wantEq(t, normZero.SyncDecisionTimeoutMs, 2500, "zero SyncDecisionTimeoutMs -> default")
	wantEq(t, normZero.MinConfThinking, 0.68, "zero MinConfThinking -> default")
	wantEq(t, normZero.MinConfModel, 0.75, "zero MinConfModel -> default")
	wantEq(t, normZero.MinConfEscalate, 0.75, "zero MinConfEscalate -> default")
	wantEq(t, normZero.SafeStepGate, false, "explicit false bool preserved")
	wantEq(t, normZero.ParentMidTaskComlinkEnabled, false, "explicit false ParentMidTaskComlinkEnabled preserved")
	wantEq(t, normZero.CacheBreakEvenGate, false, "explicit false CacheBreakEvenGate preserved")
	wantEq(t, normZero.SingleJumpOnCacheBust, false, "explicit false SingleJumpOnCacheBust preserved")
	wantEq(t, normZero.CrossTierEscalation, false, "explicit false CrossTierEscalation preserved")
	wantEq(t, normZero.EscalationAllRoles, false, "explicit false EscalationAllRoles preserved")

	normClamped := NormalizeDynamicModelPolicy(DynamicModelPolicy{
		Mode:                     "bogus-mode",
		MinConfThinking:          math.NaN(),
		MinConfModel:             math.Inf(1),
		MinConfEscalate:          1.4,
		MinModelCallsBeforeTaper: -3,
		MinStepsBeforeTaper:      -1,
		CheckIntervalCalls:       -5,
		CheckIntervalSteps:       0,
		SwitchCooldownSec:        -10,
		MaxSwitchesPerGen:        -2,
		SyncDecisionTimeoutMs:    -100,
		TreatmentPct:             150,
	})
	wantEq(t, normClamped.Mode, TaperModeActive, "bogus mode -> default active")
	wantEq(t, normClamped.MinConfThinking, 0.68, "NaN conf -> default")
	wantEq(t, normClamped.MinConfModel, 0.75, "+Inf conf -> default")
	wantEq(t, normClamped.MinConfEscalate, 1.0, ">1.0 conf clamped to 1.0")
	wantEq(t, normClamped.TreatmentPct, 100, ">100 TreatmentPct clamped to 100")
	wantEq(t, normClamped.MinModelCallsBeforeTaper, 2, "negative calls -> default")
	wantEq(t, NormalizeDynamicModelPolicy(DynamicModelPolicy{TreatmentPct: -12}).TreatmentPct, 0, "<0 TreatmentPct clamped to 0")

	if NormalizeDynamicModelPolicyPtr(nil) != nil {
		t.Fatal("NormalizeDynamicModelPolicyPtr(nil) must return nil")
	}
	rawPtr := &DynamicModelPolicy{Mode: "off", TreatmentPct: 25}
	normPtr := NormalizeDynamicModelPolicyPtr(rawPtr)
	if normPtr == nil || normPtr == rawPtr || normPtr.Mode != TaperModeOff || normPtr.TreatmentPct != 25 || rawPtr.MinStepsBeforeTaper != 0 {
		t.Fatalf("NormalizeDynamicModelPolicyPtr mutated or failed: raw=%+v norm=%+v", rawPtr, normPtr)
	}

	// 4. Verify CloneDynamicModelPolicy & JSON round-trip.
	if CloneDynamicModelPolicy(nil) != nil {
		t.Fatal("CloneDynamicModelPolicy(nil) must return nil")
	}
	cloned := CloneDynamicModelPolicy(&def)
	if cloned == nil || cloned == &def || *cloned != def {
		t.Fatalf("CloneDynamicModelPolicy mismatch: orig=%+v cloned=%+v", def, cloned)
	}
	cloned.Mode = TaperModeShadow
	cloned.TreatmentPct = 90
	if def.Mode != TaperModeActive || def.TreatmentPct != 100 {
		t.Fatalf("mutating clone affected original: %+v", def)
	}
	rawJSON, err := json.Marshal(cloned)
	noErr(t, err, "Marshal DynamicModelPolicy")
	var decoded DynamicModelPolicy
	noErr(t, json.Unmarshal(rawJSON, &decoded), "Unmarshal DynamicModelPolicy")
	wantEq(t, decoded, *cloned, "JSON round-trip")

	// 5. Verify DynamicModelPolicyFromEnv.
	for _, k := range []string{
		EnvTaperMode, EnvTaperSafeStepGate, EnvTaperStartRoutingEnabled,
		EnvTaperGraphPropagationEnabled, EnvTaperMinModelCalls, EnvTaperMinSteps,
		EnvTaperCheckIntervalCalls, EnvTaperCheckIntervalSteps, EnvTaperSwitchCooldownSec,
		EnvTaperMaxSwitchesPerGen, EnvTaperSyncDecisionTimeoutMs, EnvTaperTreatmentPct,
		EnvTaperMinConfThinking, EnvTaperMinConfModel, EnvTaperMinConfEscalate, EnvTaperAllowLiteTail,
		EnvTaperParentMidTaskComlink, EnvTaperCacheBreakEvenGate, EnvTaperSingleJumpOnCacheBust,
		EnvTaperCrossTierEscalation, EnvTaperEscalationAllRoles, EnvTaperExperimentID,
	} {
		t.Setenv(k, "")
	}
	wantEq(t, DynamicModelPolicyFromEnv(), DefaultDynamicModelPolicy(), "empty env matches default")

	t.Setenv(EnvTaperMode, "active")
	t.Setenv(EnvTaperSafeStepGate, "false")
	t.Setenv(EnvTaperStartRoutingEnabled, "0")
	t.Setenv(EnvTaperGraphPropagationEnabled, "no")
	t.Setenv(EnvTaperAllowLiteTail, "true")
	t.Setenv(EnvTaperParentMidTaskComlink, "false")
	t.Setenv(EnvTaperCacheBreakEvenGate, "false")
	t.Setenv(EnvTaperSingleJumpOnCacheBust, "0")
	t.Setenv(EnvTaperCrossTierEscalation, "no")
	t.Setenv(EnvTaperEscalationAllRoles, "true")
	t.Setenv(EnvTaperMinModelCalls, "4")
	t.Setenv(EnvTaperMinSteps, "10")
	t.Setenv(EnvTaperCheckIntervalCalls, "3")
	t.Setenv(EnvTaperCheckIntervalSteps, "8")
	t.Setenv(EnvTaperSwitchCooldownSec, "45")
	t.Setenv(EnvTaperMaxSwitchesPerGen, "3")
	t.Setenv(EnvTaperSyncDecisionTimeoutMs, "1200")
	t.Setenv(EnvTaperTreatmentPct, "0")
	t.Setenv(EnvTaperMinConfThinking, "0.82")
	t.Setenv(EnvTaperMinConfModel, "0.90")
	t.Setenv(EnvTaperMinConfEscalate, "0.88")

	envPol := DynamicModelPolicyFromEnv()
	wantEq(t, envPol.Mode, TaperModeActive, "env Mode")
	wantEq(t, envPol.SafeStepGate, false, "env SafeStepGate")

	t.Setenv(EnvTaperMode, " ab ")
	t.Setenv(EnvTaperTreatmentPct, "")
	abPol := DynamicModelPolicyFromEnv()
	wantEq(t, abPol.Mode, TaperModeAB, "env Mode ab must be preserved")
	wantEq(t, abPol.TreatmentPct, 50, "env Mode ab without pct defaults to 50")
	t.Setenv(EnvTaperMode, "active")
	wantEq(t, DynamicModelPolicyFromEnv().TreatmentPct, 100, "env Mode active without pct defaults to 100")
	wantEq(t, NormalizeTaperMode("AB"), TaperModeAB, "NormalizeTaperMode accepts ab")
	wantEq(t, envPol.StartRoutingEnabled, false, "env StartRoutingEnabled")
	wantEq(t, envPol.GraphPropagationEnabled, false, "env GraphPropagationEnabled")
	wantEq(t, envPol.AllowLiteTail, true, "env AllowLiteTail")
	wantEq(t, envPol.ParentMidTaskComlinkEnabled, false, "env ParentMidTaskComlinkEnabled")
	wantEq(t, envPol.CacheBreakEvenGate, false, "env CacheBreakEvenGate")
	wantEq(t, envPol.SingleJumpOnCacheBust, false, "env SingleJumpOnCacheBust")
	wantEq(t, envPol.CrossTierEscalation, false, "env CrossTierEscalation")
	wantEq(t, envPol.EscalationAllRoles, true, "env EscalationAllRoles")
	wantEq(t, envPol.MinModelCallsBeforeTaper, 4, "env MinModelCalls")
	wantEq(t, envPol.MinStepsBeforeTaper, 10, "env MinSteps")
	wantEq(t, envPol.CheckIntervalCalls, 3, "env CheckIntervalCalls")
	wantEq(t, envPol.CheckIntervalSteps, 8, "env CheckIntervalSteps")
	wantEq(t, envPol.SwitchCooldownSec, 45, "env SwitchCooldownSec")
	wantEq(t, envPol.MaxSwitchesPerGen, 3, "env MaxSwitchesPerGen")
	wantEq(t, envPol.SyncDecisionTimeoutMs, 1200, "env SyncDecisionTimeoutMs")
	wantEq(t, envPol.TreatmentPct, 0, "env TreatmentPct=0")
	wantEq(t, envPol.MinConfThinking, 0.82, "env MinConfThinking")
	wantEq(t, envPol.MinConfModel, 0.90, "env MinConfModel")
	wantEq(t, envPol.MinConfEscalate, 0.88, "env MinConfEscalate")

	// Invalid / out-of-range env values fall back or clamp safely.
	t.Setenv(EnvTaperMode, "bogus")
	t.Setenv(EnvTaperSafeStepGate, "maybe")
	t.Setenv(EnvTaperParentMidTaskComlink, "maybe")
	t.Setenv(EnvTaperCacheBreakEvenGate, "maybe")
	t.Setenv(EnvTaperSingleJumpOnCacheBust, "maybe")
	t.Setenv(EnvTaperCrossTierEscalation, "maybe")
	t.Setenv(EnvTaperEscalationAllRoles, "maybe")
	t.Setenv(EnvTaperMinModelCalls, "-5")
	t.Setenv(EnvTaperTreatmentPct, "180")
	t.Setenv(EnvTaperMinConfThinking, "NaN")
	t.Setenv(EnvTaperMinConfModel, "2.5")
	t.Setenv(EnvTaperMinConfEscalate, "bad")
	badPol := DynamicModelPolicyFromEnv()
	wantEq(t, badPol.Mode, TaperModeActive, "bogus env Mode falls back to default active")
	wantEq(t, badPol.SafeStepGate, true, "bogus env SafeStepGate falls back to true")
	wantEq(t, badPol.ParentMidTaskComlinkEnabled, true, "bogus env ParentMidTaskComlinkEnabled falls back to true")
	wantEq(t, badPol.CacheBreakEvenGate, true, "bogus env CacheBreakEvenGate falls back to true")
	wantEq(t, badPol.SingleJumpOnCacheBust, true, "bogus env SingleJumpOnCacheBust falls back to true")
	wantEq(t, badPol.CrossTierEscalation, true, "bogus env CrossTierEscalation falls back to true")
	wantEq(t, badPol.EscalationAllRoles, false, "bogus env EscalationAllRoles falls back to false")
	wantEq(t, badPol.MinModelCallsBeforeTaper, 2, "negative env calls falls back to 2")
	wantEq(t, badPol.TreatmentPct, 100, "180 TreatmentPct clamps to 100")
	wantEq(t, badPol.MinConfThinking, 0.68, "NaN env MinConfThinking falls back to 0.68")
	wantEq(t, badPol.MinConfModel, 1.0, "2.5 env MinConfModel clamps to 1.0")
	wantEq(t, badPol.MinConfEscalate, 0.75, "bad env MinConfEscalate falls back to 0.75")
}

func TestClassifyModelExperimentCategory_StrictIsolation(t *testing.T) {
	withSyntheticMultiBucketProfile(t)

	thinkingCases := []struct {
		name      string
		label     string
		enum      string
		requested string
	}{
		{"alpha_xhigh_enum", "", synthCodeAlphaXHigh, ""},
		{"alpha_high_enum", "", synthCodeAlphaHigh, ""},
		{"alpha_med_alias", "", "", "alpha-medium"},
		{"alpha_low_label", "Gemini Alpha (Low)", "", ""},
		{"beta_xhigh", "", synthCodeBetaXHigh, ""},
		{"beta_high", "", synthCodeBetaHigh, ""},
		{"beta_med", "", "", "beta-medium"},
		{"beta_low", "Gemini Beta (Low)", "", ""},
		{"opus_max", "", synthCodeOpusMax, ""},
		{"opus_high", "", "", "opus-high"},
		{"opus_med", "", synthCodeOpusMed, ""},
		{"opus_low", "Claude Opus (Low)", "", ""},
		{"peer2_max", "", synthCodePeer2Max, ""},
		{"peer2_xhigh", "", synthCodePeer2XHigh, ""},
		{"peer2_high", "", "", "peer2-high"},
		{"peer2_med", "", synthCodePeer2Med, ""},
		{"peer2_low", "Claude Peer2 (Low)", "", ""},
	}
	for _, tc := range thinkingCases {
		for _, flag := range []bool{false, true} {
			got := ClassifyModelExperimentCategory(tc.label, tc.enum, tc.requested, flag, flag)
			wantEq(t, got, ModelExpCategoryThinkingEffort, tc.name)
		}
	}

	// Next-tier core models MUST classify as model_tier, NEVER thinking_effort
	// (specifically flash-next even though InferModelCheckpoint maps it to "alpha").
	for _, tc := range []struct{ name, label, enum, req string }{
		{"pro_next_enum", "", synthCodeProNext, ""},
		{"pro_next_alias", "", "", "pro-next"},
		{"flash_next_enum", "", synthCodeFlashNext, ""},
		{"flash_next_alias", "", "", "flash-next"},
		{"flash_next_label", "Gemini Flash Next", "", ""},
		// Even if worker originally requested pro-next, current live flash-next determines classification.
		{"flash_next_after_taper", "Gemini Flash Next", synthCodeFlashNext, "pro-next"},
	} {
		wantEq(t, ClassifyModelExperimentCategory(tc.label, tc.enum, tc.req, false, false), ModelExpCategoryModelTier, tc.name)
	}

	// Optional lite / next-gen lite tail ONLY belongs to model_tier when readOnly || allowLiteTail.
	for _, tc := range []struct{ name, label, enum, req string }{
		{"lite_enum", "", synthCodeLite, ""},
		{"flash_lite_alias", "", "", "flash-lite"},
		{"lite_token", "", "", "lite"},
		{"nova_lite_label", "Gemini 4 Nova-Lite", "MODEL_SYNTH_NOVA_LITE", ""},
		{"nova_lite_with_stale_req", "Gemini 4 Nova-Lite", "MODEL_SYNTH_NOVA_LITE", "pro-next"},
		{"pulse_lite_label", "Google Pulse-Lite (High)", "MODEL_PULSE_LITE_1", ""},
	} {
		wantEq(t, ClassifyModelExperimentCategory(tc.label, tc.enum, tc.req, false, false), "", tc.name+" rw=false")
		wantEq(t, ClassifyModelExperimentCategory(tc.label, tc.enum, tc.req, true, false), ModelExpCategoryModelTier, tc.name+" ro=true")
		wantEq(t, ClassifyModelExperimentCategory(tc.label, tc.enum, tc.req, false, true), ModelExpCategoryModelTier, tc.name+" allowLiteTail=true")
	}

	// Excluded / foreign models MUST return "".
	for _, tc := range []struct{ name, label, enum, req string }{
		{"pro_orchestrator", "Gemini Pro Orchestrator", synthCodeProOrch, "pro-next"},
		{"codex_gpt5", "GPT-5.4", "gpt-5.4", ""},
		{"cursor_opus", "Claude 4.6 Opus", "claude-4.6-opus", ""},
		{"cursor_flash", "Gemini 3 Flash", "gemini-3-flash", ""},
		{"unknown", "Mystery Model", "MODEL_MYSTERY", ""},
		{"empty", "", "", ""},
	} {
		wantEq(t, ClassifyModelExperimentCategory(tc.label, tc.enum, tc.req, true, true), "", tc.name)
	}
}

func TestAssignExperimentArm_DeterministicSHA256AndBounds(t *testing.T) {
	// Determinism + [0, 100) bounds + empirical split across 2000 keys.
	treatmentCount := 0
	seenBuckets := make(map[int]bool, 100)
	for i := 0; i < 2000; i++ {
		key := "swm-2026:task-" + string(rune('a'+(i%26))) + ":" + string(rune('0'+(i%10))) + ":" + string(rune('A'+(i/26)))
		arm1, b1 := AssignExperimentArm(key, 50)
		arm2, b2 := AssignExperimentArm(key, 50)
		wantEq(t, arm1, arm2, "deterministic arm")
		wantEq(t, b1, b2, "deterministic bucket")
		if b1 < 0 || b1 >= 100 {
			t.Fatalf("bucket %d out of [0, 100) range", b1)
		}
		seenBuckets[b1] = true
		if arm1 == TaperArmTreatment {
			treatmentCount++
			if b1 >= 50 {
				t.Fatalf("treatment assigned for bucket %d >= 50", b1)
			}
		} else {
			wantEq(t, arm1, TaperArmControl, "control arm")
			if b1 < 50 {
				t.Fatalf("control assigned for bucket %d < 50", b1)
			}
		}
		// Boundary & monotonicity checks.
		arm0, b0 := AssignExperimentArm(key, 0)
		wantEq(t, arm0, TaperArmControl, "pct=0 always control")
		wantEq(t, b0, b1, "bucket independent of pct")
		armNeg, _ := AssignExperimentArm(key, -15)
		wantEq(t, armNeg, TaperArmControl, "pct<0 always control")
		arm100, b100 := AssignExperimentArm(key, 100)
		wantEq(t, arm100, TaperArmTreatment, "pct=100 always treatment")
		wantEq(t, b100, b1, "bucket independent of pct=100")
		armOver, _ := AssignExperimentArm(key, 150)
		wantEq(t, armOver, TaperArmTreatment, "pct>100 always treatment")
		if arm25, _ := AssignExperimentArm(key, 25); arm25 == TaperArmTreatment {
			arm75, _ := AssignExperimentArm(key, 75)
			wantEq(t, arm75, TaperArmTreatment, "monotonicity pct25->pct75")
		}
	}
	if len(seenBuckets) < 95 {
		t.Fatalf("expected uniform SHA-256 coverage across [0,100), saw only %d distinct buckets", len(seenBuckets))
	}
	if treatmentCount < 850 || treatmentCount > 1150 {
		t.Fatalf("expected ~1000/2000 treatment at 50%%, got %d", treatmentCount)
	}
}

func TestSelectNextAndPrevThinkingRung_IntraCheckpointAndGuards(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	fullModels := makeFullCascadeTestCatalog(now)
	bcHealthy := newBucketCtrlAt(now, fullModels)

	// 1. Complete downward & upward intra-checkpoint chains for all 4 checkpoints.
	chains := []struct {
		checkpoint string
		codes      []string
		role       string
	}{
		{"alpha", []string{synthCodeAlphaXHigh, synthCodeAlphaHigh, synthCodeAlphaMed, synthCodeAlphaLow}, RoleWorker},
		{"beta", []string{synthCodeBetaXHigh, synthCodeBetaHigh, synthCodeBetaMed, synthCodeBetaLow}, RoleWorker},
		{"opus", []string{synthCodeOpusMax, synthCodeOpusHigh, synthCodeOpusMed, synthCodeOpusLow}, RoleVerifier},
		{"peer-v2", []string{synthCodePeer2Max, synthCodePeer2XHigh, synthCodePeer2High, synthCodePeer2Med, synthCodePeer2Low}, RoleVerifier},
	}
	for _, ch := range chains {
		for i := 0; i < len(ch.codes)-1; i++ {
			dec, ok := SelectNextThinkingRung(TaperRungRequest{
				CurrentEnum: ch.codes[i],
				Role:        ch.role,
				Models:      fullModels,
				Buckets:     bcHealthy,
				Now:         now,
			})
			wantTrue(t, ok, "%s Next %s", ch.checkpoint, ch.codes[i])
			wantEq(t, dec.Enum, ch.codes[i+1], ch.checkpoint+" Next target")
			wantEq(t, dec.Category, ModelExpCategoryThinkingEffort, "Category")
			wantEq(t, dec.Checkpoint, ch.checkpoint, "Checkpoint")
		}
		// Lowest rung must not cross checkpoints.
		if _, ok := SelectNextThinkingRung(TaperRungRequest{
			CurrentEnum: ch.codes[len(ch.codes)-1],
			Role:        ch.role,
			Models:      fullModels,
			Buckets:     bcHealthy,
			Now:         now,
		}); ok {
			t.Fatalf("%s lowest rung must return ok=false", ch.checkpoint)
		}

		for i := len(ch.codes) - 1; i > 0; i-- {
			dec, ok := SelectPrevThinkingRung(TaperRungRequest{
				CurrentEnum: ch.codes[i],
				Role:        ch.role,
				Models:      fullModels,
				Buckets:     bcHealthy,
				Now:         now,
			})
			wantTrue(t, ok, "%s Prev %s", ch.checkpoint, ch.codes[i])
			wantEq(t, dec.Enum, ch.codes[i-1], ch.checkpoint+" Prev target")
			wantEq(t, dec.Category, ModelExpCategoryThinkingEffort, "Category")
			wantEq(t, dec.Checkpoint, ch.checkpoint, "Checkpoint")
		}
		// Highest rung must not cross checkpoints.
		if _, ok := SelectPrevThinkingRung(TaperRungRequest{
			CurrentEnum: ch.codes[0],
			Role:        ch.role,
			Models:      fullModels,
			Buckets:     bcHealthy,
			Now:         now,
		}); ok {
			t.Fatalf("%s highest rung must return ok=false", ch.checkpoint)
		}
	}

	// 2. Strictly reject pro-next / flash-next / lite / pro-orch / Codex / Cursor.
	for _, code := range []string{synthCodeProNext, synthCodeFlashNext, synthCodeLite, synthCodeProOrch, "gpt-5.4", "claude-4.6-opus"} {
		if _, ok := SelectNextThinkingRung(TaperRungRequest{CurrentEnum: code, Models: fullModels, Buckets: bcHealthy, Now: now}); ok {
			t.Fatalf("SelectNextThinkingRung must return ok=false for %s", code)
		}
		if _, ok := SelectPrevThinkingRung(TaperRungRequest{CurrentEnum: code, Models: fullModels, Buckets: bcHealthy, Now: now}); ok {
			t.Fatalf("SelectPrevThinkingRung must return ok=false for %s", code)
		}
	}

	// 3. Skip disabled / congested middle rung intra-checkpoint without ever crossing checkpoints.
	disabledMid := makeFullCascadeTestCatalog(now)
	disableEnums(disabledMid, synthCodeAlphaHigh)
	decSkip, ok := SelectNextThinkingRung(TaperRungRequest{
		CurrentEnum: synthCodeAlphaXHigh, Role: RoleWorker, Models: disabledMid, Now: now,
	})
	wantTrue(t, ok && decSkip.Enum == synthCodeAlphaMed, "skip disabled alpha-high -> alpha-med, got ok=%v dec=%+v", ok, decSkip)

	cong := mkCong(false, poolRow{enum: synthCodeAlphaHigh, pool: "alpha-l", bucket: "degraded", deg: 0.75})
	decCong, ok := SelectNextThinkingRung(TaperRungRequest{
		CurrentEnum: synthCodeAlphaXHigh, Role: RoleWorker, Models: fullModels, Buckets: bcHealthy, Congestion: cong, Now: now,
	})
	wantTrue(t, ok && decCong.Enum == synthCodeAlphaMed, "skip degraded alpha-high -> alpha-med, got ok=%v dec=%+v", ok, decCong)
	decCongPrev, ok := SelectPrevThinkingRung(TaperRungRequest{
		CurrentEnum: synthCodeAlphaMed, Role: RoleWorker, Models: fullModels, Buckets: bcHealthy, Congestion: cong, Now: now,
	})
	wantTrue(t, ok && decCongPrev.Enum == synthCodeAlphaXHigh, "Prev skip degraded alpha-high -> alpha-xhigh, got ok=%v dec=%+v", ok, decCongPrev)

	// Stale congestion snapshot fails open.
	staleCong := mkCong(true, poolRow{enum: synthCodeAlphaHigh, pool: "alpha-l", bucket: "degraded", deg: 0.90})
	decStale, ok := SelectNextThinkingRung(TaperRungRequest{
		CurrentEnum: synthCodeAlphaXHigh, Role: RoleWorker, Models: fullModels, Buckets: bcHealthy, Congestion: staleCong, Now: now,
	})
	wantTrue(t, ok && decStale.Enum == synthCodeAlphaHigh, "stale congestion fails open -> alpha-high, got ok=%v dec=%+v", ok, decStale)

	// If all lower rungs in checkpoint are disabled/frozen, NEVER cross to beta/flash-next!
	disableEnums(disabledMid, synthCodeAlphaMed, synthCodeAlphaLow)
	if decCross, ok := SelectNextThinkingRung(TaperRungRequest{
		CurrentEnum: synthCodeAlphaXHigh, Role: RoleWorker, Models: disabledMid, Now: now,
	}); ok {
		t.Fatalf("must NEVER cross checkpoints when alpha rungs disabled, got %+v", decCross)
	}

	// 4. BucketQuotaController frozen / 2x429 / verifier reserve checks.
	frozenAlpha := makeCatalogWith(now, map[string]float64{synthBucketAlpha: 0.0})
	bcFrozenAlpha := newBucketCtrlAt(now, frozenAlpha)
	if _, ok := SelectNextThinkingRung(TaperRungRequest{
		CurrentEnum: synthCodeAlphaXHigh, Role: RoleWorker, Models: frozenAlpha, Buckets: bcFrozenAlpha, Now: now,
	}); ok {
		t.Fatal("frozen synth-alpha-flash must block SelectNextThinkingRung")
	}

	bc429 := newBucketCtrlAt(now, fullModels)
	bc429.RecordBucket429(synthBucketAlpha)
	bc429.RecordBucket429(synthBucketAlpha)
	if _, ok := SelectNextThinkingRung(TaperRungRequest{
		CurrentEnum: synthCodeAlphaXHigh, Role: RoleWorker, Models: fullModels, Buckets: bc429, Now: now,
	}); ok {
		t.Fatal("2x recent 429s on synth-alpha-flash must block SelectNextThinkingRung")
	}

	// Verifier reserve at 25% <= 40%: worker blocked, verifier allowed; at 1.5% <= 2%: both blocked.
	t.Setenv(EnvVerifierReservePct, "40")
	reserve3P := makeCatalogWith(now, map[string]float64{synthBucket3P: 25.0})
	bcReserve3P := newBucketCtrlAt(now, reserve3P)
	if _, ok := SelectNextThinkingRung(TaperRungRequest{
		CurrentEnum: synthCodeOpusHigh, Role: RoleWorker, Models: reserve3P, Buckets: bcReserve3P, Now: now,
	}); ok {
		t.Fatal("worker must NOT use 3p verifier reserve at 25%")
	}
	if decVer, ok := SelectNextThinkingRung(TaperRungRequest{
		CurrentEnum: synthCodeOpusHigh, Role: RoleVerifier, Models: reserve3P, Buckets: bcReserve3P, Now: now,
	}); !ok || decVer.Enum != synthCodeOpusMed {
		t.Fatalf("verifier should step opus-high -> opus-med in reserve at 25%%, got ok=%v dec=%+v", ok, decVer)
	}
	frozen3P := makeCatalogWith(now, map[string]float64{synthBucket3P: 1.5})
	bcFrozen3P := newBucketCtrlAt(now, frozen3P)
	if _, ok := SelectNextThinkingRung(TaperRungRequest{
		CurrentEnum: synthCodeOpusHigh, Role: RoleVerifier, Models: frozen3P, Buckets: bcFrozen3P, Now: now,
	}); ok {
		t.Fatal("hard-frozen 3p (1.5%) must block even verifier")
	}

	// 5. MaxCostTierRank enforcement.
	decRankCap, ok := SelectNextThinkingRung(TaperRungRequest{
		CurrentEnum: synthCodeAlphaXHigh, Role: RoleWorker, Models: fullModels, Buckets: bcHealthy, MaxCostTierRank: 2, Now: now,
	})
	wantTrue(t, ok && decRankCap.Enum == synthCodeAlphaMed, "MaxCostTierRank=2 skips alpha-high(R3) -> alpha-med(R2), got ok=%v dec=%+v", ok, decRankCap)
	if _, ok := SelectPrevThinkingRung(TaperRungRequest{
		CurrentEnum: synthCodeAlphaMed, Role: RoleWorker, Models: fullModels, Buckets: bcHealthy, MaxCostTierRank: 2, Now: now,
	}); ok {
		t.Fatal("MaxCostTierRank=2 must block Prev alpha-med(R2) -> alpha-high(R3)")
	}
	if decSameRank, ok := SelectPrevThinkingRung(TaperRungRequest{
		CurrentEnum: synthCodeAlphaLow, Role: RoleWorker, Models: fullModels, Buckets: bcHealthy, MaxCostTierRank: 2, Now: now,
	}); !ok || decSameRank.Enum != synthCodeAlphaMed {
		t.Fatalf("MaxCostTierRank=2 should allow alpha-low(R2) -> alpha-med(R2), got ok=%v dec=%+v", ok, decSameRank)
	}

	// 6. Offline (Models==nil), Buckets-snapshot fallback, zero-token, and foreign catalog guards.
	decOff, ok := SelectNextThinkingRung(TaperRungRequest{CurrentEnum: synthCodeAlphaXHigh, Role: RoleWorker})
	wantTrue(t, ok && decOff.Enum == synthCodeAlphaHigh && decOff.BucketID == synthBucketAlpha, "offline alpha-xhigh -> alpha-high, got ok=%v dec=%+v", ok, decOff)
	decBCOnly, ok := SelectNextThinkingRung(TaperRungRequest{CurrentEnum: synthCodeAlphaXHigh, Role: RoleWorker, Buckets: bcHealthy, Now: now})
	wantTrue(t, ok && decBCOnly.Enum == synthCodeAlphaHigh, "Buckets.ModelsSnapshot fallback alpha-xhigh -> alpha-high, got ok=%v dec=%+v", ok, decBCOnly)
	if _, ok := SelectNextThinkingRung(TaperRungRequest{CurrentEnum: synthCodeAlphaXHigh, Role: RoleWorker, Buckets: bc429, Now: now}); ok {
		t.Fatal("Buckets-only 2x429 must block SelectNextThinkingRung")
	}
	if _, ok := SelectNextThinkingRung(TaperRungRequest{CurrentEnum: synthCodeAlphaXHigh, QuotaClass: QuotaClassZeroToken, Models: fullModels}); ok {
		t.Fatal("QuotaClassZeroToken must return ok=false")
	}
	if _, ok := SelectNextThinkingRung(TaperRungRequest{CurrentEnum: synthCodeAlphaXHigh, ModelProfile: "cursor", Models: []lsclient.ModelInfo{{Label: "Claude 4.6 Opus", ModelEnum: "claude-4.6-opus"}}}); ok {
		t.Fatal("Cursor catalog must return ok=false")
	}

	// 7. Concurrent -race safety check.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Go(func() {
			for j := 0; j < 20; j++ {
				_, _ = SelectNextThinkingRung(TaperRungRequest{CurrentEnum: synthCodeAlphaXHigh, Role: RoleWorker, Models: fullModels, Buckets: bcHealthy, Now: now})
				_, _ = SelectPrevThinkingRung(TaperRungRequest{CurrentEnum: synthCodeBetaLow, Role: RoleWorker, Models: fullModels, Buckets: bcHealthy, Now: now})
			}
		})
	}
	wg.Wait()
}

func TestSelectNextAndPrevModelTierRung_NextFamilyAndGuards(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	fullModels := makeFullCascadeTestCatalog(now)
	bcHealthy := newBucketCtrlAt(now, fullModels)

	// 1. Default read-write mode: strictly pro-next <-> flash-next (no lite tail!).
	decDown, ok := SelectNextModelTierRung(TaperRungRequest{
		CurrentEnum: synthCodeProNext, Role: RoleWorker, Models: fullModels, Buckets: bcHealthy, Now: now,
	})
	wantTrue(t, ok && decDown.Enum == synthCodeFlashNext && decDown.Category == ModelExpCategoryModelTier, "pro-next -> flash-next, got ok=%v dec=%+v", ok, decDown)

	if decLiteBlocked, ok := SelectNextModelTierRung(TaperRungRequest{
		CurrentEnum: synthCodeFlashNext, Role: RoleWorker, Models: fullModels, Buckets: bcHealthy, Now: now,
	}); ok {
		t.Fatalf("must NOT drop flash-next -> lite when ReadOnly=false && AllowLiteTail=false, got %+v", decLiteBlocked)
	}

	decUp, ok := SelectPrevModelTierRung(TaperRungRequest{
		CurrentEnum: synthCodeFlashNext, Role: RoleWorker, Models: fullModels, Buckets: bcHealthy, Now: now,
	})
	wantTrue(t, ok && decUp.Enum == synthCodeProNext && decUp.Category == ModelExpCategoryModelTier, "flash-next -> pro-next, got ok=%v dec=%+v", ok, decUp)

	if _, ok := SelectPrevModelTierRung(TaperRungRequest{
		CurrentEnum: synthCodeProNext, Role: RoleWorker, Models: fullModels, Buckets: bcHealthy, Now: now,
	}); ok {
		t.Fatal("pro-next Prev must return ok=false")
	}

	// 2. Never mixes alpha / beta / opus / peer-v2 / pro-orch / Codex / Cursor.
	for _, code := range []string{synthCodeAlphaXHigh, synthCodeAlphaHigh, synthCodeBetaXHigh, synthCodeBetaLow, synthCodeOpusHigh, synthCodePeer2High, synthCodeProOrch, "gpt-5.4", "claude-4.6-opus"} {
		if _, ok := SelectNextModelTierRung(TaperRungRequest{CurrentEnum: code, Models: fullModels, Buckets: bcHealthy, ReadOnly: true, AllowLiteTail: true, Now: now}); ok {
			t.Fatalf("SelectNextModelTierRung must return ok=false for %s", code)
		}
		if _, ok := SelectPrevModelTierRung(TaperRungRequest{CurrentEnum: code, Models: fullModels, Buckets: bcHealthy, ReadOnly: true, AllowLiteTail: true, Now: now}); ok {
			t.Fatalf("SelectPrevModelTierRung must return ok=false for %s", code)
		}
	}

	// When flash-next is frozen in read-write mode, pro-next must NOT mix into alpha or beta!
	frozenFlashNext := makeCatalogWith(now, map[string]float64{synthBucketFlashNext: 0.0})
	bcFrozenFN := newBucketCtrlAt(now, frozenFlashNext)
	if decMix, ok := SelectNextModelTierRung(TaperRungRequest{
		CurrentEnum: synthCodeProNext, Role: RoleWorker, Models: frozenFlashNext, Buckets: bcFrozenFN, Now: now,
	}); ok {
		t.Fatalf("must NEVER mix alpha/beta when flash-next frozen in rw mode, got %+v", decMix)
	}

	// 3. Optional lite tail ONLY when ReadOnly || AllowLiteTail.
	for _, tc := range []struct {
		name          string
		readOnly      bool
		allowLiteTail bool
	}{
		{"read_only", true, false},
		{"allow_lite_tail", false, true},
	} {
		decLite, ok := SelectNextModelTierRung(TaperRungRequest{
			CurrentEnum: synthCodeFlashNext, Role: RoleWorker, Models: fullModels, Buckets: bcHealthy,
			ReadOnly: tc.readOnly, AllowLiteTail: tc.allowLiteTail, Now: now,
		})
		wantTrue(t, ok && decLite.Enum == synthCodeLite, "%s flash-next -> lite, got ok=%v dec=%+v", tc.name, ok, decLite)

		if _, ok := SelectNextModelTierRung(TaperRungRequest{
			CurrentEnum: synthCodeLite, Role: RoleWorker, Models: fullModels, Buckets: bcHealthy,
			ReadOnly: tc.readOnly, AllowLiteTail: tc.allowLiteTail, Now: now,
		}); ok {
			t.Fatalf("%s lite Next must return ok=false", tc.name)
		}

		decFromLite, ok := SelectPrevModelTierRung(TaperRungRequest{
			CurrentEnum: synthCodeLite, Role: RoleWorker, Models: fullModels, Buckets: bcHealthy,
			ReadOnly: tc.readOnly, AllowLiteTail: tc.allowLiteTail, Now: now,
		})
		wantTrue(t, ok && decFromLite.Enum == synthCodeFlashNext, "%s lite -> flash-next, got ok=%v dec=%+v", tc.name, ok, decFromLite)
	}

	// Lite Prev is blocked when !ReadOnly && !AllowLiteTail.
	if _, ok := SelectPrevModelTierRung(TaperRungRequest{
		CurrentEnum: synthCodeLite, Role: RoleWorker, Models: fullModels, Buckets: bcHealthy, Now: now,
	}); ok {
		t.Fatal("lite Prev must return ok=false when ReadOnly=false && AllowLiteTail=false")
	}

	// 4. Next-gen lite auto-promotion on lite tail + congestion fallback to default lite.
	const synthCodeNovaLite = "MODEL_SYNTH_NOVA_LITE"
	withNovaLite := append(slices.Clone(fullModels), lsclient.ModelInfo{
		Label: "Gemini 4 Nova-Lite", ModelEnum: synthCodeNovaLite, BucketID: "synth-nova-lite",
		QuotaKnown: true, QuotaPct: 90, AliasHints: []string{"nova-lite"},
		ResetTime: now.Add(8 * time.Hour).Format(time.RFC3339),
	})
	decNova, ok := SelectNextModelTierRung(TaperRungRequest{
		CurrentEnum: synthCodeFlashNext, Role: RoleWorker, Models: withNovaLite, ReadOnly: true, Now: now,
	})
	wantTrue(t, ok && decNova.Enum == synthCodeNovaLite && decNova.Alias == "nova-lite", "prefer Nova-Lite over default lite, got ok=%v dec=%+v", ok, decNova)

	// Step up from Nova-Lite (even with CurrentLabel omitted, resolved via catalog).
	decUpNova, ok := SelectPrevModelTierRung(TaperRungRequest{
		CurrentEnum: synthCodeNovaLite, Role: RoleWorker, Models: withNovaLite, ReadOnly: true, Now: now,
	})
	wantTrue(t, ok && decUpNova.Enum == synthCodeFlashNext, "Nova-Lite Prev -> flash-next, got ok=%v dec=%+v", ok, decUpNova)

	// If Nova-Lite is congested, fall back to healthy default lite on lite tail.
	congNova := mkCong(false, poolRow{enum: synthCodeNovaLite, pool: "nova-lite", bucket: "degraded", deg: 0.80})
	decNovaFB, ok := SelectNextModelTierRung(TaperRungRequest{
		CurrentEnum: synthCodeFlashNext, Role: RoleWorker, Models: withNovaLite, Congestion: congNova, AllowLiteTail: true, Now: now,
	})
	wantTrue(t, ok && decNovaFB.Enum == synthCodeLite, "degraded Nova-Lite falls back to default lite, got ok=%v dec=%+v", ok, decNovaFB)

	// 5. Lite quota floor (0% default; explicit 5% env override), Next congestion, and MaxCostTierRank enforcement.
	emptyLite := makeCatalogWith(now, map[string]float64{synthBucketLite: 0.0})
	if _, ok := SelectNextModelTierRung(TaperRungRequest{
		CurrentEnum: synthCodeFlashNext, Role: RoleWorker, Models: emptyLite, ReadOnly: true, Now: now,
	}); ok {
		t.Fatal("lite at 0% <= 0% default lite floor must return ok=false")
	}
	lowLite := makeCatalogWith(now, map[string]float64{synthBucketLite: 4.0})
	if decLow, ok := SelectNextModelTierRung(TaperRungRequest{
		CurrentEnum: synthCodeFlashNext, Role: RoleWorker, Models: lowLite, ReadOnly: true, Now: now,
	}); !ok || decLow.Enum != synthCodeLite {
		t.Fatalf("lite at 4%% must remain eligible under 0%% default lite floor, got ok=%v dec=%+v", ok, decLow)
	}
	t.Run("explicit_lite_floor_override", func(t *testing.T) {
		t.Setenv(EnvLiteQuotaFloorPct, "5")
		if _, ok := SelectNextModelTierRung(TaperRungRequest{
			CurrentEnum: synthCodeFlashNext, Role: RoleWorker, Models: lowLite, ReadOnly: true, Now: now,
		}); ok {
			t.Fatal("lite at 4% <= 5% lite floor override must return ok=false")
		}
	})

	congNext := mkCong(false, poolRow{enum: synthCodeFlashNext, pool: "alpha-l", bucket: "degraded", deg: 0.70})
	if _, ok := SelectNextModelTierRung(TaperRungRequest{
		CurrentEnum: synthCodeProNext, Role: RoleWorker, Models: fullModels, Congestion: congNext, Now: now,
	}); ok {
		t.Fatal("degraded flash-next in rw mode must block pro-next -> flash-next")
	}
	decBypassCong, ok := SelectNextModelTierRung(TaperRungRequest{
		CurrentEnum: synthCodeProNext, Role: RoleWorker, Models: fullModels, Congestion: congNext, ReadOnly: true, Now: now,
	})
	wantTrue(t, ok && decBypassCong.Enum == synthCodeLite, "degraded flash-next in ReadOnly skips to lite, got ok=%v dec=%+v", ok, decBypassCong)

	// MaxCostTierRank=2 blocks flash-next -> pro-next (R4), while allowing lite -> flash-next (R2).
	if _, ok := SelectPrevModelTierRung(TaperRungRequest{
		CurrentEnum: synthCodeFlashNext, Role: RoleWorker, Models: fullModels, MaxCostTierRank: 2, Now: now,
	}); ok {
		t.Fatal("MaxCostTierRank=2 must block flash-next -> pro-next(R4)")
	}
	if _, ok := SelectPrevModelTierRung(TaperRungRequest{
		CurrentEnum: synthCodeFlashNext, Role: RoleWorker, Models: fullModels, MaxCostTierRank: 3, Now: now,
	}); ok {
		t.Fatal("MaxCostTierRank=3 must block flash-next -> pro-next(R4)")
	}
	decUpCap, ok := SelectPrevModelTierRung(TaperRungRequest{
		CurrentEnum: synthCodeLite, Role: RoleWorker, Models: fullModels, ReadOnly: true, MaxCostTierRank: 2, Now: now,
	})
	wantTrue(t, ok && decUpCap.Enum == synthCodeFlashNext, "MaxCostTierRank=2 allows lite -> flash-next(R2), got ok=%v dec=%+v", ok, decUpCap)

	// If flash-next is frozen and MaxCostTierRank=3, Prev from lite must NOT climb to pro-next(R4).
	if _, ok := SelectPrevModelTierRung(TaperRungRequest{
		CurrentEnum: synthCodeLite, Role: RoleWorker, Models: frozenFlashNext, Buckets: bcFrozenFN, ReadOnly: true, MaxCostTierRank: 3, Now: now,
	}); ok {
		t.Fatal("MaxCostTierRank=3 must block lite -> pro-next(R4) when flash-next frozen")
	}
	// With MaxCostTierRank=4, Prev from lite skips frozen flash-next and climbs to pro-next(R4).
	decSkipFrozen, ok := SelectPrevModelTierRung(TaperRungRequest{
		CurrentEnum: synthCodeLite, Role: RoleWorker, Models: frozenFlashNext, Buckets: bcFrozenFN, ReadOnly: true, MaxCostTierRank: 4, Now: now,
	})
	wantTrue(t, ok && decSkipFrozen.Enum == synthCodeProNext, "skip frozen flash-next -> pro-next when MaxCostTierRank=4, got ok=%v dec=%+v", ok, decSkipFrozen)

	// 6. Offline (Models==nil), zero-token, and foreign catalog guards.
	decOffTier, ok := SelectNextModelTierRung(TaperRungRequest{CurrentEnum: synthCodeProNext, Role: RoleWorker})
	wantTrue(t, ok && decOffTier.Enum == synthCodeFlashNext && decOffTier.BucketID == synthBucketFlashNext, "offline pro-next -> flash-next, got ok=%v dec=%+v", ok, decOffTier)
	if _, ok := SelectNextModelTierRung(TaperRungRequest{CurrentEnum: synthCodeFlashNext, Role: RoleWorker}); ok {
		t.Fatal("offline flash-next rw must not drop to lite")
	}
	decOffLite, ok := SelectNextModelTierRung(TaperRungRequest{CurrentEnum: synthCodeFlashNext, Role: RoleWorker, AllowLiteTail: true})
	wantTrue(t, ok && decOffLite.Enum == synthCodeLite, "offline flash-next AllowLiteTail -> lite, got ok=%v dec=%+v", ok, decOffLite)
	if _, ok := SelectNextModelTierRung(TaperRungRequest{CurrentEnum: synthCodeProNext, QuotaClass: QuotaClassZeroToken, Models: fullModels}); ok {
		t.Fatal("QuotaClassZeroToken must return ok=false for model_tier")
	}
	if _, ok := SelectNextModelTierRung(TaperRungRequest{CurrentEnum: synthCodeProNext, ModelProfile: "codex", Models: []lsclient.ModelInfo{{Label: "GPT-5.4", ModelEnum: "gpt-5.4"}}}); ok {
		t.Fatal("Codex catalog must return ok=false for model_tier")
	}
}
