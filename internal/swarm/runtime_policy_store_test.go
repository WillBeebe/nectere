package swarm

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func rpStrPtr(s string) *string { return &s }
func rpInt64Ptr(v int64) *int64 { return &v }

func TestValidateRuntimePolicyOverride(t *testing.T) {
	badTaper := []*DynamicModelPolicyPatch{
		{Mode: rpStrPtr("turbo")},
		{TreatmentPct: intPtr(-1)},
		{TreatmentPct: intPtr(101)},
		{MinConfThinking: floatPtr(0)},
		{MinConfModel: floatPtr(1.2)},
		{MinConfEscalate: floatPtr(math.NaN())},
		{MinModelCallsBeforeTaper: intPtr(0)},
		{SyncDecisionTimeoutMs: intPtr(-5)},
	}
	for i, tc := range badTaper {
		if _, err := ValidateAndNormalizeDynamicModelPolicyPatch(tc); err == nil {
			t.Fatalf("case %d: expected error for invalid taper patch %+v", i, tc)
		}
	}

	badCompact := []*ContextCompactPolicyPatch{
		{Mode: rpStrPtr("nope")},
		{ExperimentID: rpStrPtr("   ")},
		{TreatmentPct: intPtr(200)},
		{MinConfCompact: floatPtr(0)},
		{MinConfRotate: floatPtr(1.5)},
		{MinWTUCtxTokens: rpInt64Ptr(0)},
		{CooldownSec: intPtr(0)},
	}
	for i, tc := range badCompact {
		if _, err := ValidateAndNormalizeContextCompactPolicyPatch(tc); err == nil {
			t.Fatalf("case %d: expected error for invalid compact patch %+v", i, tc)
		}
	}

	norm, err := ValidateAndNormalizeRuntimePolicyOverride(&RuntimePolicyOverride{
		UpdatedBy: " wbeebe ",
		Taper:     &DynamicModelPolicyPatch{Mode: rpStrPtr(" ACTIVE "), TreatmentPct: intPtr(100)},
		Compact:   &ContextCompactPolicyPatch{Mode: rpStrPtr(" Shadow "), ExperimentID: rpStrPtr(" exp-1 "), CheckpointModel: rpStrPtr("  ")},
	})
	if err != nil {
		t.Fatalf("ValidateAndNormalizeRuntimePolicyOverride unexpected error: %v", err)
	}
	wantEq(t, norm.UpdatedBy, "wbeebe", "UpdatedBy trimmed")
	wantEq(t, *norm.Taper.Mode, TaperModeActive, "Taper mode normalized")
	wantEq(t, *norm.Compact.Mode, TaperModeShadow, "Compact mode normalized")
	wantEq(t, *norm.Compact.ExperimentID, "exp-1", "ExperimentID trimmed")
	wantEq(t, *norm.Compact.CheckpointModel, "", "CheckpointModel empty trimmed valid")
}

func TestMergeRuntimePolicyOverride_PartialAndModeTransitions(t *testing.T) {
	t.Setenv(EnvTaperMode, TaperModeAB)
	t.Setenv(EnvTaperTreatmentPct, "50")
	t.Setenv(EnvTaperStartRoutingEnabled, "true")
	t.Setenv(EnvCompactMode, TaperModeShadow)

	curTaper := DynamicModelPolicyFromEnv()
	curCompact := ContextCompactPolicyFromEnv()

	// Step 1: Switch taper mode ab -> active without specifying treatment_pct.
	// Merged patch must auto-populate treatment_pct=100 so stale env 50 doesn't stick across restarts.
	ov1, err := MergeRuntimePolicyOverride(curTaper, curCompact, nil, &RuntimePolicyOverride{
		UpdatedBy: "cli",
		Taper:     &DynamicModelPolicyPatch{Mode: rpStrPtr("active")},
	})
	noErr(t, err, "merge step 1")
	wantTrue(t, ov1.Taper != nil && ov1.Taper.TreatmentPct != nil, "treatment_pct auto-set on mode change")
	wantEq(t, *ov1.Taper.TreatmentPct, 100, "active mode defaults treatment_pct=100")

	taper1 := ApplyDynamicModelPolicyPatch(curTaper, ov1.Taper)
	wantEq(t, taper1.Mode, TaperModeActive, "taper1 mode")
	wantEq(t, taper1.TreatmentPct, 100, "taper1 treatment_pct")
	wantTrue(t, taper1.StartRoutingEnabled, "taper1 inherits start_routing_enabled=true")

	// Step 2: Patch start_routing_enabled=false while omitting mode & treatment_pct.
	ov2, err := MergeRuntimePolicyOverride(taper1, curCompact, ov1, &RuntimePolicyOverride{
		Taper:   &DynamicModelPolicyPatch{StartRoutingEnabled: boolPtr(false)},
		Compact: &ContextCompactPolicyPatch{Mode: rpStrPtr("ab")},
	})
	noErr(t, err, "merge step 2")
	taper2 := ApplyDynamicModelPolicyPatch(DynamicModelPolicyFromEnv(), ov2.Taper)
	compact2 := ApplyContextCompactPolicyPatch(ContextCompactPolicyFromEnv(), ov2.Compact)
	wantEq(t, taper2.Mode, TaperModeActive, "taper2 preserves active mode")
	wantEq(t, taper2.TreatmentPct, 100, "taper2 preserves treatment_pct=100")
	wantTrue(t, !taper2.StartRoutingEnabled, "taper2 applies start_routing_enabled=false")
	wantEq(t, compact2.Mode, TaperModeAB, "compact2 mode=ab")
	wantEq(t, compact2.TreatmentPct, 50, "compact2 ab auto-sets treatment_pct=50")

	// Step 3: Set explicit custom treatment_pct=25, then update another taper knob with same mode=active.
	ov3, err := MergeRuntimePolicyOverride(taper2, compact2, ov2, &RuntimePolicyOverride{
		Taper: &DynamicModelPolicyPatch{TreatmentPct: intPtr(25)},
	})
	noErr(t, err, "merge step 3")
	taper3 := ApplyDynamicModelPolicyPatch(DynamicModelPolicyFromEnv(), ov3.Taper)
	wantEq(t, taper3.TreatmentPct, 25, "explicit treatment_pct=25")

	ov4, err := MergeRuntimePolicyOverride(taper3, compact2, ov3, &RuntimePolicyOverride{
		Taper: &DynamicModelPolicyPatch{Mode: rpStrPtr("active"), AllowLiteTail: boolPtr(true)},
	})
	noErr(t, err, "merge step 4")
	taper4 := ApplyDynamicModelPolicyPatch(DynamicModelPolicyFromEnv(), ov4.Taper)
	wantEq(t, taper4.TreatmentPct, 25, "same mode preserves custom treatment_pct=25")
	wantTrue(t, taper4.AllowLiteTail, "allow_lite_tail=true applied")

	// Step 4: Verify taper v2 bool knobs clone, non-empty check, merge, and apply cleanly.
	v2Patch := &DynamicModelPolicyPatch{
		CacheBreakEvenGate:    boolPtr(false),
		SingleJumpOnCacheBust: boolPtr(false),
		CrossTierEscalation:   boolPtr(false),
		EscalationAllRoles:    boolPtr(true),
	}
	wantTrue(t, !v2Patch.IsEmpty(), "v2Patch must not report empty")
	v2Clone := v2Patch.Clone()
	*v2Clone.EscalationAllRoles = false
	wantTrue(t, *v2Patch.EscalationAllRoles, "Clone must deep-copy EscalationAllRoles")
	wantTrue(t, !(&DynamicModelPolicyPatch{CacheBreakEvenGate: boolPtr(true)}).IsEmpty(), "CacheBreakEvenGate counts toward IsEmpty")
	wantTrue(t, !(&DynamicModelPolicyPatch{SingleJumpOnCacheBust: boolPtr(true)}).IsEmpty(), "SingleJumpOnCacheBust counts toward IsEmpty")
	wantTrue(t, !(&DynamicModelPolicyPatch{CrossTierEscalation: boolPtr(true)}).IsEmpty(), "CrossTierEscalation counts toward IsEmpty")
	wantTrue(t, !(&DynamicModelPolicyPatch{EscalationAllRoles: boolPtr(false)}).IsEmpty(), "EscalationAllRoles counts toward IsEmpty")

	ov5, err := MergeRuntimePolicyOverride(taper4, compact2, ov4, &RuntimePolicyOverride{Taper: v2Patch})
	noErr(t, err, "merge step 5 v2 bools")
	taper5 := ApplyDynamicModelPolicyPatch(DynamicModelPolicyFromEnv(), ov5.Taper)
	wantTrue(t, !taper5.CacheBreakEvenGate, "cache_break_even_gate=false applied")
	wantTrue(t, !taper5.SingleJumpOnCacheBust, "single_jump_on_cache_bust=false applied")
	wantTrue(t, !taper5.CrossTierEscalation, "cross_tier_escalation=false applied")
	wantTrue(t, taper5.EscalationAllRoles, "escalation_all_roles=true applied")
	wantTrue(t, taper5.AllowLiteTail, "prior allow_lite_tail=true preserved")
}

func TestRuntimePolicyOverride_PersistApplyClearAndGuards(t *testing.T) {
	dataDir := t.TempDir()
	t.Setenv(EnvTaperMode, TaperModeAB)
	t.Setenv(EnvTaperTreatmentPct, "50")
	t.Setenv(EnvTaperStartRoutingEnabled, "true")
	t.Setenv(EnvCompactMode, TaperModeOff)
	t.Setenv(EnvCompactAdaptive, "true")

	mgr, err := NewManager(nil, dataDir, dataDir, nil)
	noErr(t, err, "NewManager")
	defer mgr.Close()

	// Empty disk uses env defaults.
	taper, compact, ov, exists, err := ApplyRuntimePolicyOverride(mgr, dataDir)
	noErr(t, err, "ApplyRuntimePolicyOverride initial")
	wantTrue(t, !exists && ov == nil, "no override initially")
	wantEq(t, taper.Mode, TaperModeAB, "env taper mode")
	wantEq(t, compact.Mode, TaperModeOff, "env compact mode")

	// Save override and reload on a fresh Manager while env vars remain stale.
	ovIn := &RuntimePolicyOverride{
		UpdatedBy: "test",
		Taper: &DynamicModelPolicyPatch{
			Mode:                rpStrPtr(TaperModeActive),
			TreatmentPct:        intPtr(100),
			StartRoutingEnabled: boolPtr(false),
		},
		Compact: &ContextCompactPolicyPatch{
			Mode:         rpStrPtr(TaperModeShadow),
			Adaptive:     boolPtr(false),
			TreatmentPct: intPtr(0),
		},
	}
	noErr(t, SaveRuntimePolicyOverride(dataDir, ovIn), "SaveRuntimePolicyOverride")
	info, err := os.Stat(RuntimePolicyOverridePath(dataDir))
	noErr(t, err, "stat override file")
	wantEq(t, info.Mode().Perm(), os.FileMode(0o600), "override file mode 0600")

	mgr2, err := NewManager(nil, dataDir, dataDir, nil)
	noErr(t, err, "NewManager 2")
	defer mgr2.Close()

	taper2, compact2, gotOv, exists2, err := ApplyRuntimePolicyOverride(mgr2, dataDir)
	noErr(t, err, "ApplyRuntimePolicyOverride persisted")
	wantTrue(t, exists2 && gotOv != nil, "persisted override loaded")
	wantEq(t, taper2.Mode, TaperModeActive, "mgr2 taper mode active")
	wantEq(t, taper2.TreatmentPct, 100, "mgr2 treatment pct 100")
	wantTrue(t, !taper2.StartRoutingEnabled, "mgr2 start_routing_enabled false")
	wantEq(t, mgr2.DynamicModelPolicy().Mode, TaperModeActive, "Manager DynamicModelPolicy reflects override")
	wantTrue(t, !compact2.Adaptive, "explicit false adaptive override")
	wantEq(t, compact2.Mode, TaperModeShadow, "mgr2 compact mode shadow")
	wantEq(t, mgr2.ContextCompactPolicy().Mode, TaperModeShadow, "Manager ContextCompactPolicy reflects override")

	// Clear reverts back to env defaults.
	noErr(t, ClearRuntimePolicyOverride(dataDir), "ClearRuntimePolicyOverride")
	taper3, compact3, _, exists3, err := ApplyRuntimePolicyOverride(mgr2, dataDir)
	noErr(t, err, "ApplyRuntimePolicyOverride after clear")
	wantTrue(t, !exists3, "override cleared")
	wantEq(t, taper3.Mode, TaperModeAB, "reverted taper mode")
	wantTrue(t, compact3.Adaptive, "reverted adaptive mode")
	wantEq(t, compact3.Mode, TaperModeOff, "reverted compact mode")

	// Symlink guard rejects symlink targets.
	symTarget := RuntimePolicyOverridePath(dataDir)
	noErr(t, os.Symlink(filepath.Join(dataDir, "nonexistent"), symTarget), "create symlink")
	if err := SaveRuntimePolicyOverride(dataDir, ovIn); err == nil {
		t.Fatal("expected SaveRuntimePolicyOverride to refuse symlink target")
	}
	if _, _, err := LoadRuntimePolicyOverride(dataDir); err == nil {
		t.Fatal("expected LoadRuntimePolicyOverride to refuse symlink target")
	}
}

func TestApplyDynamicModelPolicyToActiveSwarms(t *testing.T) {
	h, _, _ := newTaperTestHarness(t, nil)

	// Swarm A has an explicit per-swarm DynamicModelPolicy override.
	fExplicit := h.initSwarm("conv-explicit", "Explicit Policy", "Verify explicit active swarm update", func(r *InitSwarmRequest) {
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeAB
			p.TreatmentPct = 50
			p.StartRoutingEnabled = true
		})
	})
	// Swarm B has no per-swarm override (inherits Manager policy dynamically).
	fInherited := h.initSwarm("conv-inherited", "Inherited Policy", "Verify inherited active swarm stays nil")

	next := DefaultDynamicModelPolicy()
	next.Mode = TaperModeActive
	next.TreatmentPct = 100
	next.StartRoutingEnabled = false
	h.mgr.SetDynamicModelPolicy(&next)

	updated := h.mgr.ApplyDynamicModelPolicyToActiveSwarms(&next)
	wantEq(t, len(updated), 1, "only explicitly overridden active swarm mutated")
	wantEq(t, updated[0], fExplicit.id, "updated swarm ID matches explicit swarm")

	snapExplicit, ok := h.mgr.GetSwarm(fExplicit.id)
	wantTrue(t, ok && snapExplicit.DynamicModelPolicy != nil, "explicit swarm retains policy struct")
	wantEq(t, snapExplicit.DynamicModelPolicy.Mode, TaperModeActive, "explicit swarm updated to active")
	wantEq(t, snapExplicit.DynamicModelPolicy.TreatmentPct, 100, "explicit swarm updated to 100%")
	wantTrue(t, !snapExplicit.DynamicModelPolicy.StartRoutingEnabled, "explicit swarm start_routing_enabled=false")

	snapInherited, ok := h.mgr.GetSwarm(fInherited.id)
	wantTrue(t, ok && snapInherited.DynamicModelPolicy == nil, "inherited swarm remains nil so it tracks Manager dynamically")
}

func TestDynamicModelPolicyPatch_ExperimentID(t *testing.T) {
	wantTrue(t, (&DynamicModelPolicyPatch{}).IsEmpty(), "empty patch")
	p := &DynamicModelPolicyPatch{ExperimentID: rpStrPtr("  taper-exp-9  ")}
	wantTrue(t, !p.IsEmpty(), "ExperimentID counts toward IsEmpty")
	cp := p.Clone()
	*cp.ExperimentID = "mutated"
	wantEq(t, *p.ExperimentID, "  taper-exp-9  ", "Clone deep-copies ExperimentID")

	norm, err := ValidateAndNormalizeDynamicModelPolicyPatch(p)
	noErr(t, err, "validate valid ExperimentID")
	wantEq(t, *norm.ExperimentID, "taper-exp-9", "ExperimentID trimmed")

	// Empty string is accepted to clear override back to DefaultTaperExperimentID.
	normEmpty, err := ValidateAndNormalizeDynamicModelPolicyPatch(&DynamicModelPolicyPatch{ExperimentID: rpStrPtr("   ")})
	noErr(t, err, "validate empty ExperimentID")
	wantEq(t, *normEmpty.ExperimentID, "", "empty ExperimentID trimmed")

	for _, bad := range []string{strings.Repeat("x", 129), "bad\nid", "bad\x00id"} {
		if _, err := ValidateAndNormalizeDynamicModelPolicyPatch(&DynamicModelPolicyPatch{ExperimentID: rpStrPtr(bad)}); err == nil {
			t.Fatalf("expected error for invalid taper.experiment_id %q", bad)
		}
	}

	curTaper := DefaultDynamicModelPolicy()
	curCompact := DefaultContextCompactPolicy()
	ov1, err := MergeRuntimePolicyOverride(curTaper, curCompact, nil, &RuntimePolicyOverride{
		Taper: &DynamicModelPolicyPatch{ExperimentID: rpStrPtr("taper-v3")},
	})
	noErr(t, err, "merge ExperimentID")
	applied := ApplyDynamicModelPolicyPatch(curTaper, ov1.Taper)
	wantEq(t, applied.ExperimentID, "taper-v3", "Apply sets ExperimentID")
	wantEq(t, EffectiveExperimentID(applied), "taper-v3", "EffectiveExperimentID uses override")

	// Subsequent unrelated patch preserves ExperimentID.
	ov2, err := MergeRuntimePolicyOverride(applied, curCompact, ov1, &RuntimePolicyOverride{
		Taper: &DynamicModelPolicyPatch{TreatmentPct: intPtr(25)},
	})
	noErr(t, err, "merge unrelated preserves ExperimentID")
	applied2 := ApplyDynamicModelPolicyPatch(curTaper, ov2.Taper)
	wantEq(t, applied2.ExperimentID, "taper-v3", "ExperimentID preserved across merge")

	// Empty patch clears ExperimentID back to default fallback.
	ov3, err := MergeRuntimePolicyOverride(applied2, curCompact, ov2, &RuntimePolicyOverride{
		Taper: &DynamicModelPolicyPatch{ExperimentID: rpStrPtr("")},
	})
	noErr(t, err, "merge clear ExperimentID")
	applied3 := ApplyDynamicModelPolicyPatch(curTaper, ov3.Taper)
	wantEq(t, applied3.ExperimentID, "", "ExperimentID cleared")
	wantEq(t, EffectiveExperimentID(applied3), DefaultTaperExperimentID, "EffectiveExperimentID falls back to default")
}
