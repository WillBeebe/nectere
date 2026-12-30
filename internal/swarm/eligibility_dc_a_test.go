package swarm

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
)

type dcAEmptyLS struct {
	*testFakeLS
	resolveCalls atomic.Int32
}

func (f *dcAEmptyLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	return nil, nil
}

func (f *dcAEmptyLS) ResolveModel(ctx context.Context, q string) (lsclient.ResolvedModel, error) {
	f.resolveCalls.Add(1)
	return f.testFakeLS.ResolveModel(ctx, q)
}

func TestEligibilityDCA_StickyKeepBlocksIneligibleAndCodexEffortRestore(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	mods := makeCatalogWith(now, map[string]float64{
		synthBucketAlpha:     85,
		synthBucketFlashNext: 90,
		synthBucketProNext:   80,
	})
	baseReq := CascadeRequest{
		Requested:      "flash-next",
		Role:           RoleWorker,
		CostTier:       CostTierStandard,
		AllowSpillover: true,
		WarmLease:      true,
		CurrentEnum:    synthCodeAlphaMed,
		LastSwitchAt:   now,
		Now:            now,
	}

	ctrl, err := ResolveModelWithCascadeFromModels(mods, baseReq)
	noErr(t, err, "control sticky_keep")
	wantEq(t, ctrl.Operator, "sticky_keep", "control operator")
	wantEq(t, ctrl.Resolved.Enum, synthCodeAlphaMed, "control kept enum")

	deniedReq := baseReq
	deniedReq.GuideAllowed = func(enum, _, _ string) bool {
		return !strings.EqualFold(enum, synthCodeAlphaMed)
	}
	denied, err := ResolveModelWithCascadeFromModels(mods, deniedReq)
	noErr(t, err, "denied sticky_keep falls through to eligible primary")
	wantTrue(t, denied.Operator != "sticky_keep" && denied.Resolved.Enum != synthCodeAlphaMed, "must not retain ineligible model via sticky_keep: %+v", denied)
	for _, m := range mods {
		wantTrue(t, !m.Disabled, "caller models slice must not be mutated")
	}

	codexModels := []lsclient.ModelInfo{
		{ModelEnum: "gpt-5.4", Label: "GPT-5.4", SupportedReasoningEfforts: []string{"medium", "high", "xhigh"}, QuotaKnown: true, QuotaPct: 90},
		{ModelEnum: "gpt-5.4-mini", Label: "GPT-5.4 Mini", SupportedReasoningEfforts: []string{"low", "medium"}, QuotaKnown: true, QuotaPct: 95},
	}
	codexBase := CascadeRequest{
		Requested:      "auto:standard",
		Role:           RoleWorker,
		CostTier:       CostTierStandard,
		AllowSpillover: true,
		WarmLease:      true,
		CurrentEnum:    "gpt-5.4:xhigh",
		CurrentLabel:   "GPT-5.4",
		LastSwitchAt:   now,
		Now:            now,
	}
	cCtrl, err := resolveCodexCascade(codexModels, codexBase)
	noErr(t, err, "codex sticky control")
	wantEq(t, cCtrl.Operator, "sticky_keep", "codex control operator")
	wantEq(t, cCtrl.Resolved.Enum, "gpt-5.4:xhigh", "codex control restored effort")

	cEffortDenied := codexBase
	cEffortDenied.GuideAllowed = func(enum, _, _ string) bool {
		return !strings.EqualFold(enum, "gpt-5.4:xhigh")
	}
	cGot, err := resolveCodexCascade(codexModels, cEffortDenied)
	noErr(t, err, "codex sticky denied effort falls back to tier target")
	wantTrue(t, cGot.Resolved.Enum != "gpt-5.4:xhigh" && cGot.Operator != "sticky_keep", "must not restore denied codex effort: %+v", cGot)

	noXHigh := []lsclient.ModelInfo{
		{ModelEnum: "gpt-5.4", Label: "GPT-5.4", SupportedReasoningEfforts: []string{"medium"}, QuotaKnown: true, QuotaPct: 90},
		{ModelEnum: "gpt-5.4-mini", Label: "GPT-5.4 Mini", SupportedReasoningEfforts: []string{"low", "medium"}, QuotaKnown: true, QuotaPct: 95},
	}
	cUnsupported, err := resolveCodexCascade(noXHigh, codexBase)
	noErr(t, err, "codex sticky unsupported effort")
	wantTrue(t, cUnsupported.Resolved.Enum != "gpt-5.4:xhigh" && cUnsupported.Operator != "sticky_keep", "must not restore unsupported codex effort: %+v", cUnsupported)

	cTierEffortDenied := CascadeRequest{
		Requested:      "auto:standard",
		Role:           RoleWorker,
		CostTier:       CostTierStandard,
		AllowSpillover: true,
		GuideAllowed: func(enum, _, _ string) bool {
			return !strings.EqualFold(enum, "gpt-5.4-mini:medium")
		},
	}
	cAlt, err := resolveCodexCascade(codexModels, cTierEffortDenied)
	noErr(t, err, "codex tier effort retry")
	wantTrue(t, !strings.EqualFold(cAlt.Resolved.Enum, "gpt-5.4-mini:medium"), "must not select denied tier effort: %+v", cAlt)
}

func TestEligibilityDCA_StrictPinDisabledAndOfflineLookupBypass(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	mods := makeCatalogWith(now, map[string]float64{synthBucketFlashNext: 90, synthBucketProNext: 85})

	// Valid strict-pin control.
	pinReq := CascadeRequest{Requested: "flash-next", Role: RoleWorker, StrictPin: true, Now: now}
	ctrl, err := ResolveModelWithCascadeFromModels(mods, pinReq)
	noErr(t, err, "valid strict-pin control")
	wantEq(t, ctrl.Operator, "pinned", "control operator")
	wantEq(t, ctrl.Resolved.Enum, synthCodeFlashNext, "control enum")

	// Disabled strict-pin must fail without falling through to prof.lookup.
	disMods := makeCatalogWith(now, map[string]float64{synthBucketFlashNext: 90})
	for i := range disMods {
		if disMods[i].ModelEnum == synthCodeFlashNext {
			disMods[i].Disabled = true
		}
	}
	_, err = ResolveModelWithCascadeFromModels(disMods, pinReq)
	wantTrue(t, errors.Is(err, errNoGuideModel), "disabled strict-pin must fail with errNoGuideModel, got %v", err)

	// Ineligible strict-pin via predicate must fail and leave caller slice intact.
	ineligPin := pinReq
	ineligPin.GuideAllowed = func(enum, _, _ string) bool { return enum != synthCodeFlashNext }
	_, err = ResolveModelWithCascadeFromModels(mods, ineligPin)
	wantTrue(t, errors.Is(err, errNoGuideModel), "ineligible strict-pin must fail, got %v", err)
	for _, m := range mods {
		if m.ModelEnum == synthCodeFlashNext {
			wantTrue(t, !m.Disabled, "input model must remain enabled")
		}
	}

	// Explicit catalog omitting pinned model must not synthesize via prof.lookup.
	var stripped []lsclient.ModelInfo
	for _, m := range mods {
		if m.ModelEnum != synthCodeFlashNext {
			stripped = append(stripped, m)
		}
	}
	_, err = ResolveModelWithCascadeFromModels(stripped, CascadeRequest{Requested: "flash-next", Role: RoleWorker, StrictPin: true, ModelsExplicit: true, Now: now})
	wantTrue(t, err != nil, "explicit catalog missing strict pin must fail")

	// Explicit empty catalog fails closed, while zero_token auto still bypasses.
	_, err = ResolveModelWithCascadeFromModels(nil, CascadeRequest{Requested: "flash-next", Role: RoleWorker, ModelsExplicit: true, Now: now})
	wantTrue(t, errors.Is(err, errNoGuideModel), "explicit empty catalog must fail, got %v", err)
	zt, err := ResolveModelWithCascadeFromModels(nil, CascadeRequest{Requested: "auto", Role: RoleWorker, QuotaClass: QuotaClassZeroToken, IsAuto: true, ModelsExplicit: true, Now: now})
	noErr(t, err, "zero_token bypass")
	wantEq(t, zt.Operator, "zero_token", "zero_token operator")

	// Disabled primary with no enabled substitute must fail closed instead of returning disabled primary.
	allDis := makeCatalogWith(now, map[string]float64{synthBucketFlashNext: 90})
	for i := range allDis {
		allDis[i].Disabled = true
	}
	_, err = ResolveModelWithCascadeFromModels(allDis, CascadeRequest{Requested: "flash-next", Role: RoleWorker, AllowSpillover: true, Now: now})
	wantTrue(t, err != nil, "all-disabled catalog must fail closed")

	// ResolveModelWithCascade: ModelsExplicit blocks bucket snapshot reload and fallback_rpc.
	bc := NewBucketQuotaController(0)
	bc.SetClockForTests(func() time.Time { return now })
	bc.UpdateFromModels(mods)
	_, err = ResolveModelWithCascade(context.Background(), nil, CascadeRequest{Requested: "flash-next", Role: RoleWorker, Buckets: bc, ModelsExplicit: true, Now: now})
	wantTrue(t, err != nil, "ModelsExplicit must block ModelsSnapshot reload")
	snapCtrl, err := ResolveModelWithCascade(context.Background(), nil, CascadeRequest{Requested: "flash-next", Role: RoleWorker, Buckets: bc, Now: now})
	noErr(t, err, "non-explicit bucket snapshot control")
	wantEq(t, snapCtrl.Resolved.Enum, synthCodeFlashNext, "snapshot control enum")

	emptyLS := &dcAEmptyLS{testFakeLS: newTestFakeLS()}
	_, err = ResolveModelWithCascade(context.Background(), emptyLS, CascadeRequest{Requested: "flash-next", Role: RoleWorker, ModelsExplicit: true, Now: now})
	wantTrue(t, err != nil && emptyLS.resolveCalls.Load() == 0, "ModelsExplicit must skip ResolveModel RPC, err=%v calls=%d", err, emptyLS.resolveCalls.Load())

	_, err = ResolveModelWithCascade(context.Background(), emptyLS, CascadeRequest{
		Requested:    "flash-next",
		Role:         RoleWorker,
		Now:          now,
		GuideAllowed: func(enum, _, _ string) bool { return enum != synthCodeFlashNext },
	})
	wantTrue(t, errors.Is(err, errNoGuideModel), "fallback_rpc ineligible model must fail, got %v", err)
	wantEq(t, emptyLS.resolveCalls.Load(), int32(1), "fallback_rpc called once before rejection")

	fbCtrl, err := ResolveModelWithCascade(context.Background(), emptyLS, CascadeRequest{Requested: "flash-next", Role: RoleWorker, Now: now})
	noErr(t, err, "fallback_rpc control")
	wantEq(t, fbCtrl.Operator, "fallback_rpc", "fallback_rpc operator")
	wantEq(t, fbCtrl.Resolved.Enum, synthCodeFlashNext, "fallback_rpc enum")

	// External host disabled strict-pins must fail closed.
	_, err = resolveCodexCascade([]lsclient.ModelInfo{{ModelEnum: "gpt-5.4", Label: "GPT-5.4", Disabled: true}}, CascadeRequest{Requested: "gpt-5.4", StrictPin: true})
	wantTrue(t, errors.Is(err, errNoGuideModel), "codex disabled pin must fail, got %v", err)
	_, err = resolveCursorCascade([]lsclient.ModelInfo{{ModelEnum: "composer-2-fast", Label: "Composer 2 Fast", Disabled: true}}, CascadeRequest{Requested: "composer-2-fast", StrictPin: true})
	wantTrue(t, errors.Is(err, errNoGuideModel), "cursor disabled pin must fail, got %v", err)
	_, err = resolveOpenCodeCascade([]lsclient.ModelInfo{{ModelEnum: "google/gemini-3-flash", Label: "Gemini 3 Flash", Disabled: true}}, CascadeRequest{Requested: "google/gemini-3-flash", StrictPin: true})
	wantTrue(t, errors.Is(err, errNoGuideModel), "opencode disabled pin must fail, got %v", err)
	if len(DefaultClaudeEscalationLadder) > 0 {
		id := DefaultClaudeEscalationLadder[0]
		_, err = resolveClaudeCascade([]lsclient.ModelInfo{{ModelEnum: id, Label: id, Disabled: true}}, CascadeRequest{Requested: id, StrictPin: true})
		wantTrue(t, errors.Is(err, errNoGuideModel), "claude disabled pin must fail, got %v", err)
	}
}

func TestEligibilityDCA_ModelsExplicitEmptyPoolNoReloadAndExternalLadders(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	mods := makeCatalogWith(now, map[string]float64{
		synthBucketLite:      90,
		synthBucketFlashNext: 90,
		synthBucketAlpha:     85,
		synthBucketProNext:   80,
	})
	bc := NewBucketQuotaController(0)
	bc.SetClockForTests(func() time.Time { return now })
	bc.UpdateFromModels(mods)

	// Control: omitted Models reloads snapshot.
	_, gotEnum, _, _, _, ok := SelectNextAnnealRung(AnnealingRequest{
		CurrentEnum: synthCodeProNext, Role: RoleWorker, TaskCostTier: CostTierStandard, Buckets: bc,
	})
	wantTrue(t, ok && gotEnum != "", "control anneal reload")

	// ModelsExplicit with empty slice must NOT reload Buckets or synthesize offline.
	_, _, _, _, _, ok = SelectNextAnnealRung(AnnealingRequest{
		CurrentEnum: synthCodeProNext, Role: RoleWorker, TaskCostTier: CostTierStandard, Buckets: bc, ModelsExplicit: true,
	})
	wantTrue(t, !ok, "ModelsExplicit empty anneal must fail closed")

	// Non-empty catalog where predicate rejects all entries must NOT reload or synthesize.
	_, _, _, _, _, ok = SelectNextAnnealRung(AnnealingRequest{
		CurrentEnum: synthCodeProNext, Role: RoleWorker, TaskCostTier: CostTierStandard, Models: mods, Buckets: bc,
		GuideAllowed: func(string, string, string) bool { return false },
	})
	wantTrue(t, !ok, "all-rejected anneal catalog must fail closed")

	// Offline Google anneal with reject-all predicate blocks both rungs and defaultLiteSpec.
	_, _, _, _, _, ok = SelectNextAnnealRung(AnnealingRequest{
		CurrentEnum: synthCodeProNext, Role: RoleWorker, TaskCostTier: CostTierTrivial, ReadOnly: true, AllowLiteFloor: true,
		GuideAllowed: func(string, string, string) bool { return false },
	})
	wantTrue(t, !ok, "offline anneal must honor GuideAllowed")

	// External host Default*EscalationLadder must fail closed when ModelsExplicit && empty.
	extLadders := []struct {
		profile string
		ladder  []string
	}{
		{"claude", DefaultClaudeEscalationLadder},
		{"cursor", DefaultCursorEscalationLadder},
		{"opencode", DefaultOpenCodeEscalationLadder},
	}
	for _, tc := range extLadders {
		top := tc.ladder[len(tc.ladder)-1]
		bottom := tc.ladder[0]
		_, _, _, _, _, aOK := SelectNextAnnealRung(AnnealingRequest{
			CurrentEnum: top, Role: RoleWorker, ModelProfile: tc.profile, AllowLiteFloor: true, ModelsExplicit: true,
		})
		wantTrue(t, !aOK, "%s explicit empty anneal must fail closed", tc.profile)

		_, _, _, _, _, _, vOK := SelectNextVerticalRung(VerticalEscalationRequest{
			CurrentEnum: bottom, Role: RoleWorker, ModelProfile: tc.profile, CustomLadder: tc.ladder, ModelsExplicit: true,
		})
		wantTrue(t, !vOK, "%s explicit empty vertical must fail closed", tc.profile)
	}

	// Non-explicit external offline ladder filters rejected family and picks next eligible rung.
	noAnth := func(enum, label, alias string) bool {
		return !isAnthropicCandidate("", enum, label, alias)
	}
	_, curEnum, _, _, _, _, vOK := SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentEnum: DefaultCursorEscalationLadder[0], Role: RoleWorker, ModelProfile: "cursor", GuideAllowed: noAnth,
	})
	wantTrue(t, vOK && !isAnthropicCandidate("", curEnum), "cursor offline vertical should pick eligible non-anthropic rung, got ok=%v enum=%q", vOK, curEnum)
	_, ocEnum, _, _, _, aOK := SelectNextAnnealRung(AnnealingRequest{
		CurrentEnum: DefaultOpenCodeEscalationLadder[len(DefaultOpenCodeEscalationLadder)-1],
		Role:        RoleWorker, ModelProfile: "opencode", AllowLiteFloor: true, GuideAllowed: noAnth,
	})
	wantTrue(t, aOK && ocEnum == "google/gemini-3-flash", "opencode offline anneal should skip disallowed rung and pick google/gemini-3-flash, got ok=%v enum=%q", aOK, ocEnum)

	_, _, _, _, _, _, gvOK := SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentEnum: synthCodeLite, Role: RoleWorker, ModelsExplicit: true,
	})
	wantTrue(t, !gvOK, "google explicit empty vertical must fail closed")

	_, _, fbOK := googleFallbackFor3PWithGuide(3, nil, nil, true, bc, CongestionSnapshot{}, nil)
	wantTrue(t, !fbOK, "googleFallbackFor3PWithGuide explicit empty must fail closed")
}

func TestEligibilityDCA_SwitchModelRequiredWitnessesAndInFlightClaim(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	h := newTestHarness(t)
	mods := makeCatalogWith(now, map[string]float64{
		synthBucketFlashNext: 90,
		synthBucketProNext:   85,
		synthBucket3P:        80,
	})
	h.mgr.bucketCtrl.UpdateFromModels(mods)
	f := h.initSwarm("conv-coord-sw", "Switch Eligibility", "Verify SwitchModel witness and in-flight claim checks", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
	})
	w1 := f.spawn("w1", RoleWorker, "flash-next")
	w2 := f.spawn("w2", RoleWorker, "flash-next")
	origW1, origW2 := w1.ModelEnum, w2.ModelEnum
	f.task("t_ml", "Train model adapter", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = []string{"experiments/ml/train.py"}
		r.Witnesses = []string{w1.Name}
	})
	f.task("t_plain", "Update docs", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = []string{"docs/guide.md"}
	})

	// Non-verifier worker listed in RequiredWitnesses on an unclaimed ML task cannot switch to 3P.
	_, err := h.mgr.SwitchModel(h.ctx, f.id, f.coordConv, w1.Name, "opus-high")
	wantTrue(t, err != nil, "SwitchModel must reject 3P switch for member in ML RequiredWitnesses")
	wantEq(t, f.state().Members[w1.Name].ModelEnum, origW1, "w1 model unchanged after reject")

	// Valid control: eligible Google model succeeds.
	sw, err := h.mgr.SwitchModel(h.ctx, f.id, f.coordConv, w1.Name, "pro-next")
	noErr(t, err, "SwitchModel valid control for w1")
	wantEq(t, sw.ModelEnum, synthCodeProNext, "w1 switched to pro-next")

	// Member with in-flight ClaimTask on ML task cannot switch to 3P during unlock window.
	ls := f.live()
	ls.mu.Lock()
	if ls.inFlightClaimByAssignee == nil {
		ls.inFlightClaimByAssignee = make(map[string]string)
	}
	ls.inFlightClaimByAssignee[w2.Name] = "t_ml"
	ls.mu.Unlock()
	_, err = h.mgr.SwitchModel(h.ctx, f.id, f.coordConv, w2.Name, "opus-high")
	wantTrue(t, err != nil, "SwitchModel must reject 3P switch during in-flight ML claim")
	wantEq(t, f.state().Members[w2.Name].ModelEnum, origW2, "w2 model unchanged after in-flight reject")

	// Clear in-flight claim: valid control switch to opus-high succeeds.
	ls.mu.Lock()
	delete(ls.inFlightClaimByAssignee, w2.Name)
	ls.mu.Unlock()
	sw2, err := h.mgr.SwitchModel(h.ctx, f.id, f.coordConv, w2.Name, "opus-high")
	noErr(t, err, "SwitchModel valid control after clearing in-flight claim")
	wantEq(t, sw2.ModelEnum, synthCodeOpusHigh, "w2 switched to opus-high")

	// Switching an anthropic member away to an eligible Google model while holding in-flight ML claim succeeds
	// (stale ModelFamily/ProviderFamily must not poison the candidate).
	ls.mu.Lock()
	ls.inFlightClaimByAssignee[w2.Name] = "t_ml"
	ls.mu.Unlock()
	swBack, err := h.mgr.SwitchModel(h.ctx, f.id, f.coordConv, w2.Name, "pro-next")
	noErr(t, err, "SwitchModel remediation away from 3P on ML task")
	wantEq(t, swBack.ModelEnum, synthCodeProNext, "w2 remediated to pro-next")
}

func TestEligibilityDCA_VerifierTieringUsesReviewEligibilityLocked(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	ctx := context.Background()
	h, tls, _ := newTaperTestHarness(t, &taperTestTransport{})
	reg := h.mgr.ExperimentRegistry()
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	h.mgr.bucketCtrl.SetClockForTests(func() time.Time { return now })

	mods := makeCatalogWith(now, map[string]float64{
		synthBucketAlpha:     80,
		synthBucketFlashNext: 90,
		synthBucketProNext:   85,
		synthBucket3P:        75,
	})
	tls.setModels(mods)
	h.mgr.bucketCtrl.UpdateFromModels(mods)

	_, err := reg.UpsertExperiment(ctx, decisions.ExperimentSpec{
		ID: "exp-3p-tier-dca", FlagKey: "3p_verifier_tiering", Layer: "verifier",
		LayerMode: decisions.LayerModeOrthogonal, TreatmentPct: 100, State: decisions.ExperimentStateRunning,
	})
	noErr(t, err, "upsert 3p_verifier_tiering")
	noErr(t, h.mgr.RefreshExperimentCache(ctx), "RefreshExperimentCache")

	f := h.initSwarm("conv-coord-vt", "Verifier Tiering Eligibility", "Verify reviewEligibilityLocked gate", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.RequireStrictCrossFamily = false
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.Mode = TaperModeOff })
	})
	ls := f.live()
	allowSpill := func(r *SpawnMemberRequest) { r.AllowSpillover = true }

	vML := spawnParked(f, "v-tier", RoleVerifier, "opus-high", allowSpill)
	// Deliberately omit vML from RequiredWitnesses so only explicit rec reviewEligibilityLocked catches it.
	f.task("t-ml-std", "Train LoRA checkpoint", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = []string{"experiments/ml/lora.py"}
	})
	f.task("t-ml-triv", "Check ML eval loss", func(r *CreateTaskRequest) {
		r.CostTier = CostTierTrivial
		r.OwnedPaths = []string{"experiments/ml/eval.py"}
	})
	f.task("t-plain-std", "Update README", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = []string{"docs/readme.md"}
	})

	func() {
		ls.mu.Lock()
		defer ls.mu.Unlock()
		wantTrue(t, !h.mgr.maybeApplyVerifierTieringLocked(ls, ls.aggregate.Member(vML.Name), ls.aggregate.Task("t-ml-std")), "ML standard tiering must be denied")
		wantEq(t, ls.aggregate.Member(vML.Name).ModelEnum, synthCodeOpusHigh, "vML enum unchanged after std ML deny")
		wantTrue(t, !h.mgr.maybeApplyVerifierTieringLocked(ls, ls.aggregate.Member(vML.Name), ls.aggregate.Task("t-ml-triv")), "ML trivial fallback tiering must be denied")
		wantEq(t, ls.aggregate.Member(vML.Name).ModelEnum, synthCodeOpusHigh, "vML enum unchanged after trivial ML deny")
		wantTrue(t, h.mgr.maybeApplyVerifierTieringLocked(ls, ls.aggregate.Member(vML.Name), ls.aggregate.Task("t-plain-std")), "plain standard tiering control must succeed")
		wantEq(t, ls.aggregate.Member(vML.Name).ModelEnum, synthCodeOpusLow, "vML tiered to opus-low on plain task")
	}()
}

func TestEligibilityDCA_CascadeEscalatePinAndPlacement(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	h := newTestHarness(t)
	mods := makeCatalogWith(now, map[string]float64{
		synthBucketLite:      90,
		synthBucketFlashNext: 90,
		synthBucketProNext:   85,
		synthBucket3P:        80,
	})
	h.mgr.bucketCtrl.SetClockForTests(func() time.Time { return now })
	h.mgr.bucketCtrl.UpdateFromModels(mods)
	f := h.initSwarm("conv-coord-cep", "Cascade Escalate Placement", "Verify cascade, escalate, pin, and placement helpers", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.EscalationLadder = []string{"flash-lite", "opus-high"}
	})
	w := f.spawn("w-esc", RoleWorker, "flash-lite")
	f.task("t_ml", "Run ML benchmark", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = []string{"experiments/ml/bench.py"}
	})
	f.claim("t_ml", w.Name)
	f.task("t_ml_queued", "Queued ML eval", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = []string{"experiments/ml/eval.py"}
	})

	ls := f.live()
	func() {
		ls.mu.Lock()
		defer ls.mu.Unlock()
		// escalateMemberLocked passes rec=nil; must resolve active t_ml and block escalating onto opus-high.
		_, escOK := h.mgr.escalateMemberLocked(ls, w.Name, "dissent", nil)
		wantTrue(t, !escOK, "escalateMemberLocked must reject ineligible 3P rung on active ML task")

		// inferSpawnTaskScopeLocked propagates ML scope from both exact claimed task and unclaimed prefix.
		exactScope, _ := ls.inferSpawnTaskScopeLocked("t_ml", "", "", "", nil, nil)
		wantTrue(t, isMLInvolvedScope(exactScope), "expected ML scope from exact task: %+v", exactScope)
		pfxScope, _ := ls.inferSpawnTaskScopeLocked("", "t_ml", "", "", nil, nil)
		wantTrue(t, isMLInvolvedScope(pfxScope), "expected ML scope from task prefix: %+v", pfxScope)

		// tryCascadeMemberModelLocked with WarmLease=true on an ineligible 3P worker must not retain or fall back on protected ML task.
		w3p := ls.aggregate.Member(w.Name)
		w3p.ModelEnum = synthCodeOpusHigh
		w3p.ModelLabel = "Opus High"
		w3p.ModelRequested = "opus-high"
		w3p.ModelFamily = "anthropic"
		w3p.ProviderFamily = "anthropic"
		w3p.KickoffDelivered = true
		w3p.LastModelSwitchAt = now
		cascSwitched, _ := h.mgr.tryCascadeMemberModelLocked(ls, w3p, "t_ml", mods)
		wantTrue(t, !cascSwitched, "tryCascadeMemberModelLocked must not switch onto disallowed fallback on ML task")
	}()

	// Valid control: tryCascadeMemberModelLocked on a non-ML task spills a frozen 3P worker to an eligible Google model.
	fPlain := h.initSwarm("conv-coord-cep-ok", "Cascade Control", "Verify eligible cascade control", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.EscalationLadder = []string{"flash-lite", "flash-next"}
	})
	wOK := fPlain.spawn("w-ok", RoleWorker, "flash-lite")
	fPlain.task("t_ok", "Update changelog", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = []string{"CHANGELOG.md"}
	})
	fPlain.claim("t_ok", wOK.Name)
	lsOK := fPlain.live()
	func() {
		lsOK.mu.Lock()
		defer lsOK.mu.Unlock()
		_, escOK := h.mgr.escalateMemberLocked(lsOK, wOK.Name, "dissent", nil)
		wantTrue(t, escOK, "escalateMemberLocked control must succeed on eligible non-ML rung")
	}()

	// resolveModelSpecForSwarmWithGuide blocks offline CanonicalModelSpec when modelsExplicit or predicate denies.
	_, _, _, _, _, _, okSpec := resolveModelSpecForSwarmWithGuide("flash-next", nil, true, nil, nil)
	wantTrue(t, !okSpec, "resolveModelSpecForSwarmWithGuide explicit empty must fail")
	_, _, _, _, _, _, okSpec = resolveModelSpecForSwarmWithGuide("flash-next", nil, false, nil, func(enum, _, _ string) bool { return enum != synthCodeFlashNext })
	wantTrue(t, !okSpec, "resolveModelSpecForSwarmWithGuide denied predicate must fail")
	_, _, _, _, _, _, okSpec = resolveModelSpecForSwarmWithGuide("flash-next", mods, true, nil, func(enum, _, _ string) bool { return enum == synthCodeFlashNext })
	wantTrue(t, okSpec, "resolveModelSpecForSwarmWithGuide valid control must succeed")

	// Pin policy + eligibility: strict pin with isFallback=true denies as existing_policy.
	strictIn := memberPinPolicyInput{RawModel: "flash-next", Role: RoleWorker, EffectiveQC: QuotaClassWorker, ExplicitModelPin: true, StrictModelPin: true}
	_, _, elDec, err := evaluateMemberPinPolicyWithEligibility(strictIn, modelGuideWork(RoleWorker, CostTierStandard, false), nil, nil, eligibilityOptions{}, false, true, synthCodeFlashNext)
	noErr(t, err, "evaluateMemberPinPolicyWithEligibility")
	wantTrue(t, !elDec.Allowed && elDec.Code == modelguide.OutcomeDenyExistingPolicy, "strict pin fallback must deny: %+v", elDec)

	// catalogHasModelExactForGuide enforces disabled and effort-suffixed predicate.
	codexMods := []lsclient.ModelInfo{
		{ModelEnum: "gpt-5.4", Label: "GPT-5.4"},
		{ModelEnum: "gpt-5.4-mini", Label: "GPT-5.4 Mini", Disabled: true},
	}
	wantTrue(t, !catalogHasModelExactForGuide(codexMods, "gpt-5.4-mini", nil), "disabled model must not match")
	wantTrue(t, !catalogHasModelExactForGuide(codexMods, "gpt-5.4:xhigh", func(enum, _, _ string) bool { return enum != "gpt-5.4:xhigh" }), "denied effort must not match")
	wantTrue(t, catalogHasModelExactForGuide(codexMods, "gpt-5.4:high", func(enum, _, _ string) bool { return enum != "gpt-5.4:xhigh" }), "allowed effort must match")

	// detectCrossFamilyVerifierOffloadWithEligibility skips anthropic & v1 peers on ML tasks.
	mlTask := &TaskRecord{Name: "t_ml", Purpose: "train model", OwnedPaths: []string{"experiments/ml/train.py"}}
	mlOpts := eligibilityOptions{ParentScope: modelguide.ProtectedScope{Domains: []string{modelguide.DomainML}, TouchesML: true, Classified: true, Risk: modelguide.RiskHigh}}
	peers := []FederationPeerInfo{
		{PeerNumber: "peer-anth", Online: true, ProtoVersion: 2, RoleHint: "verifier_farm", HostKinds: []string{harness.HostClaude}, Models: []string{DefaultClaudeEscalationLadder[2]}, FamilyQuotaPct: map[string]int{"anthropic": 100}},
		{PeerNumber: "peer-v1", Online: true, ProtoVersion: 1, HostKinds: []string{harness.HostAntigravity}, Models: []string{"gemini-3-pro"}, FamilyQuotaPct: map[string]int{"google": 100}},
	}
	_, _, offOK := detectCrossFamilyVerifierOffloadWithEligibility(peers, harness.HostCodex, "", mlOpts, mlTask)
	wantTrue(t, !offOK, "must reject anthropic and v1 peers for ML verifier offload")

	peers = append(peers, FederationPeerInfo{
		PeerNumber: "peer-goog", Online: true, ProtoVersion: 2, HostKinds: []string{harness.HostAntigravity}, Models: []string{"gemini-3-pro"}, FamilyQuotaPct: map[string]int{"google": 90},
	})
	offFam, offHK, offOK := detectCrossFamilyVerifierOffloadWithEligibility(peers, harness.HostCodex, "", mlOpts, mlTask)
	wantTrue(t, offOK && offFam == "google" && offHK == harness.HostAntigravity, "expected google v2 offload control, got ok=%v fam=%q hk=%q", offOK, offFam, offHK)
}

func TestEligibilityDCA_MemoriaEffortOverrideBlocked(t *testing.T) {
	models := []lsclient.ModelInfo{
		{ModelEnum: "gpt-test", IsDefault: true, SupportedReasoningEfforts: []string{"low", "medium", "high"}},
	}
	wantEq(t, memoryEffortWithGuide(models, "gpt-test:medium", "standard", 1, func(enum, _, _ string) bool { return enum != "gpt-test:high" }), "gpt-test:medium", "predicate blocks effort raise")
	wantEq(t, memoryEffortWithGuide(models, "gpt-test:medium", "standard", 1, func(string, string, string) bool { return true }), "gpt-test:high", "control allows effort raise")
	dis := []lsclient.ModelInfo{{ModelEnum: "gpt-test", Disabled: true, SupportedReasoningEfforts: []string{"low", "medium", "high"}}}
	wantEq(t, memoryEffortWithGuide(dis, "gpt-test:medium", "standard", 1, nil), "gpt-test:medium", "disabled model blocks effort raise")

	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "trial")
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
	f := codexRecoveryFixture(t, models, func(r *InitSwarmRequest) {
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
	})
	noErr(t, f.mgr.memory.store.Learn("verified", make([]memoria.Event, 24)))
	pin, err := f.mgr.memory.store.Pin("future")
	noErr(t, err)
	f.mgr.refreshCodexRecoveryModels()
	live := f.live()
	func() {
		live.mu.Lock()
		defer live.mu.Unlock()
		live.taskMemory = pin
		live.memoryArm = experience.AssistArm
		member := MemberRecord{Name: "analyst", Role: RoleWorker, ModelEnum: "gpt-test:medium"}

		unclassifiedTask := TaskRecord{Name: "t_unclass", Purpose: "unclassified audit", ReadOnly: true, CostTier: "trivial"}
		blockedMeta := map[string]string{}
		gotBlocked := f.mgr.memoryWakeModelLocked(live, &unclassifiedTask, &member, member.ModelEnum, blockedMeta)
		wantEq(t, gotBlocked, "gpt-test:medium", "unclassified task must block memoria effort override")
		wantEq(t, blockedMeta["duration_effort_requested"], "", "blocked override must not set duration_effort_requested")

		plainTask := TaskRecord{Name: "t_plain", Purpose: "check docs", ReadOnly: true, CostTier: "trivial"}
		ctrlMeta := map[string]string{}
		gotCtrl := f.mgr.memoryWakeModelLocked(live, &plainTask, &member, member.ModelEnum, ctrlMeta)
		wantEq(t, gotCtrl, "gpt-test:low", "plain task control must apply effort override")
		wantEq(t, ctrlMeta["duration_effort_requested"], "true", "control override sets duration_effort_requested")
	}()

	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "adaptive-trial")
	t.Setenv("NECTERE_COGITAMUS_TAPER", "1")
	fa := codexRecoveryFixture(t, models, func(r *InitSwarmRequest) {
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = true })
	})
	noErr(t, fa.mgr.memory.store.Learn("prior", make([]memoria.Event, 48)))
	pinA, err := fa.mgr.memory.store.Pin("later")
	noErr(t, err)
	noErr(t, os.WriteFile(filepath.Join(fa.mgr.memory.dir, "repair-seed.json"), []byte(`{"guarded":[],"ordinary":[true]}`), 0600))
	fa.mgr.refreshCodexRecoveryModels()
	liveA := fa.live()
	func() {
		liveA.mu.Lock()
		defer liveA.mu.Unlock()
		liveA.taskMemory = pinA
		liveA.memoryArm = experience.AssistArm
		adaptBlockedMeta := map[string]string{}
		gotAdaptBlocked := fa.mgr.adaptiveRepairLocked(liveA, &TaskRecord{Name: "repair", Purpose: "unclassified snippet", ReadOnly: true, CostTier: "trivial"}, "gpt-test:medium", true, adaptBlockedMeta)
		wantEq(t, gotAdaptBlocked, "gpt-test:medium", "adaptiveRepairLocked must block unclassified effort override")
		wantEq(t, adaptBlockedMeta["duration_effort_requested"], "", "blocked adaptive must not set duration_effort_requested")
		wantEq(t, adaptBlockedMeta["rework_effort_requested"], "", "blocked adaptive must not set rework_effort_requested")

		adaptCtrlMeta := map[string]string{}
		gotAdaptCtrl := fa.mgr.adaptiveRepairLocked(liveA, &TaskRecord{Name: "repair", Purpose: "Repair this Go snippet. Return the sum.", ReadOnly: true, CostTier: "trivial"}, "gpt-test:medium", true, adaptCtrlMeta)
		wantEq(t, gotAdaptCtrl, "gpt-test:high", "adaptiveRepairLocked control must raise effort")
		wantEq(t, adaptCtrlMeta["rework_effort_requested"], "true", "control adaptive sets rework_effort_requested")
	}()
}

func TestEligibilityDCA_RacerPoolBackupFiltered(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	cfg := DefaultRacerPolicyConfig()
	plan, err := SelectRacerPools(cfg, RacerPoolSelectRequest{
		Width: 1,
		Candidates: []RacerPoolCandidate{
			{BucketID: "pool-bad", Family: "anthropic", ModelID: "m-bad", QuotaKnown: true, RemainingPct: 99},
			{BucketID: "pool-good", Family: "google", ModelID: "m-good", QuotaKnown: true, RemainingPct: 80},
			{BucketID: "pool-res-bad", Family: "openai", ModelID: "m-res-bad", QuotaKnown: true, RemainingPct: 75},
			{BucketID: "pool-res-ok", Family: "openai", ModelID: "m-res-ok", QuotaKnown: true, RemainingPct: 70},
		},
		GuideAllowed: func(enum, _, fam string) bool {
			return fam != "anthropic"
		},
	})
	noErr(t, err, "SelectRacerPools")
	wantEq(t, plan.Rejected["pool-bad"], "ineligible", "ineligible pool rejected")
	wantEq(t, len(plan.Assignments), 1, "one assignment")
	wantEq(t, plan.Assignments[0].BucketID, "pool-good", "selected eligible pool")

	// Tighten predicate before SwapPoolOn429 so pool-res-bad is skipped in favor of pool-res-ok.
	plan.GuideAllowed = func(enum, _, _ string) bool { return enum != "m-res-bad" }
	swap, err := plan.SwapPoolOn429(0, nil)
	noErr(t, err, "SwapPoolOn429")
	wantEq(t, swap.Action, "swap_pool", "swap action")
	wantTrue(t, swap.SwappedPool != nil && swap.SwappedPool.BucketID == "pool-res-ok", "must skip ineligible reserve, got %+v", swap.SwappedPool)

	// ReportStallForRacer filters candidates and bucketCtrl.ModelsSnapshot() for ML task.
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	h := newTestHarness(t)
	f := h.initSwarm("conv-coord-racer", "Racer Eligibility", "Verify racer snapshot filter", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
	})
	f.task("t_ml_race", "Train neural model", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = []string{"experiments/ml/train.py"}
	})
	f.task("t_plain_race", "Refactor docs", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = []string{"docs/index.md"}
	})

	only3P := []lsclient.ModelInfo{
		{ModelEnum: synthCodeOpusHigh, Label: "Opus High", QuotaKnown: true, QuotaPct: 95, BucketID: synthBucket3P},
	}
	h.mgr.bucketCtrl.UpdateFromModels(only3P)
	resSnap, err := ReportStallForRacer(h.ctx, h.mgr, RacerStallReportRequest{
		SwarmID:           f.id,
		CallerConvID:      f.coordConv,
		TaskName:          "t_ml_race",
		StalledNoProgress: true,
		Now:               now,
	})
	noErr(t, err, "ReportStallForRacer snapshot-only ML")
	wantTrue(t, !resSnap.Triggered && len(resSnap.Backups) == 0 && len(resSnap.PoolPlan.Assignments) == 0, "ML task must not pick ineligible 3P pool from unfiltered bucket snapshot: %+v", resSnap)

	// Explicit candidates: ML task excludes anthropic pool and chooses eligible openai pool.
	resML, err := ReportStallForRacer(h.ctx, h.mgr, RacerStallReportRequest{
		SwarmID:           f.id,
		CallerConvID:      f.coordConv,
		TaskName:          "t_ml_race",
		StalledNoProgress: true,
		ExcludePools:      []string{"pool-1"},
		Candidates: []RacerPoolCandidate{
			{BucketID: "pool-1", Family: "google", ModelID: "gemini-3-pro", QuotaKnown: true, RemainingPct: 95},
			{BucketID: "pool-anth", Family: "anthropic", ModelID: synthCodeOpusHigh, QuotaKnown: true, RemainingPct: 90},
			{BucketID: "pool-oai", Family: "openai", ModelID: "gpt-5.4", QuotaKnown: true, RemainingPct: 80},
		},
		Now: now,
	})
	noErr(t, err, "ReportStallForRacer ML candidates")
	wantTrue(t, resML.Triggered && len(resML.Backups) == 1 && resML.Backups[0].Assignment.BucketID == "pool-oai", "expected eligible pool-oai backup, got %+v", resML)
	wantEq(t, resML.PoolPlan.Rejected["pool-anth"], "ineligible", "pool-anth rejected as ineligible on ML task")
	wantTrue(t, resML.PoolPlan.Rejected[synthBucket3P] != "", "bucketCtrl 3P pool must also be rejected on ML task: %+v", resML.PoolPlan.Rejected)

	// Valid control: ordinary task with Candidates=nil uses eligible bucketCtrl 3P snapshot (95%).
	resSnapPlain, err := ReportStallForRacer(h.ctx, h.mgr, RacerStallReportRequest{
		SwarmID:           f.id,
		CallerConvID:      f.coordConv,
		TaskName:          "t_plain_race",
		StalledNoProgress: true,
		ExcludePools:      []string{"pool-1"},
		Now:               now,
	})
	noErr(t, err, "ReportStallForRacer snapshot-only plain control")
	wantTrue(t, resSnapPlain.Triggered && len(resSnapPlain.Backups) == 1 && resSnapPlain.Backups[0].Assignment.BucketID == synthBucket3P, "expected plain snapshot control to select %s, got %+v", synthBucket3P, resSnapPlain)

	// Valid control: ordinary task with ModelsExplicit=true restricts to explicit candidates and picks pool-anth.
	resPlain, err := ReportStallForRacer(h.ctx, h.mgr, RacerStallReportRequest{
		SwarmID:           f.id,
		CallerConvID:      f.coordConv,
		TaskName:          "t_plain_race",
		StalledNoProgress: true,
		ModelsExplicit:    true,
		ExcludePools:      []string{"pool-1"},
		Candidates: []RacerPoolCandidate{
			{BucketID: "pool-1", Family: "google", ModelID: "gemini-3-pro", QuotaKnown: true, RemainingPct: 95},
			{BucketID: "pool-anth", Family: "anthropic", ModelID: synthCodeOpusHigh, QuotaKnown: true, RemainingPct: 90},
		},
		Now: now,
	})
	noErr(t, err, "ReportStallForRacer plain control")
	wantTrue(t, resPlain.Triggered && len(resPlain.Backups) == 1 && resPlain.Backups[0].Assignment.BucketID == "pool-anth", "expected plain control to select pool-anth, got %+v", resPlain)
}

func TestEligibilityDCA_HardPinNoSpillDuringQuotaRecovery(t *testing.T) {
	t.Setenv(EnvMeshPlacementPolicy, "")
	withSyntheticMultiBucketProfile(t)
	h := newCascadeHarness(t)
	now := time.Now().UTC()
	healthy := makeCatalogWith(now, map[string]float64{
		synthBucketAlpha:     95,
		synthBucketFlashNext: 80,
		synthBucketProNext:   80,
		synthBucketBetaWTU:   75,
		synthBucket3P:        85,
	})
	h.ls.setModels(healthy)
	h.mgr.bucketCtrl.UpdateFromModels(healthy)

	fed := &reviewDispatchRecordingFed{}
	fed.selectFn = func(RemoteHostProfileRequest) (RemoteHostProfileSelection, error) {
		return RemoteHostProfileSelection{Local: false, Peer: "peer-hp-1"}, nil
	}
	h.mgr.SetFederationDispatcher(fed)

	f := h.initSwarm("conv-coord-hp", "Hard Pin Recovery", "Verify hard-pinned non-Codex members never spill during quota recovery", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.AutoEscalate = boolPtr(false)
	})
	vLocalPin := spawnParked(f, "v-local-pin", RoleVerifier, "alpha-high", func(r *SpawnMemberRequest) {
		r.Transport = TransportLocal
		r.StrictModelPin = true
	})
	vRemotePin, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:        f.id,
		CallerConvID:   f.coordConv,
		Name:           "v-remote-pin",
		Role:           RoleVerifier,
		Model:          "alpha-high",
		Transport:      TransportComlink,
		ComlinkPeer:    "auto",
		StrictModelPin: true,
		StartParked:    true,
		Brief:          "remote pinned verifier",
	})
	noErr(t, err, "SpawnMember v-remote-pin")
	wLocalPin := spawnParked(f, "w-local-pin", RoleWorker, "alpha-high", func(r *SpawnMemberRequest) {
		r.Transport = TransportLocal
		r.StrictModelPin = true
	})
	vSoft := spawnParked(f, "v-soft", RoleVerifier, "alpha-high", func(r *SpawnMemberRequest) {
		r.Transport = TransportLocal
		r.AllowSpillover = true
	})
	vRemoteSoft, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:        f.id,
		CallerConvID:   f.coordConv,
		Name:           "v-remote-soft",
		Role:           RoleVerifier,
		Model:          "alpha-high",
		Transport:      TransportComlink,
		ComlinkPeer:    "auto",
		AllowSpillover: true,
		StartParked:    true,
		Brief:          "remote soft verifier",
	})
	noErr(t, err, "SpawnMember v-remote-soft")
	wantEq(t, vLocalPin.Transport, TransportLocal, "v-local-pin transport")
	wantEq(t, wLocalPin.Transport, TransportLocal, "w-local-pin transport")
	wantEq(t, vSoft.Transport, TransportLocal, "v-soft transport")
	wantEq(t, vRemotePin.Transport, TransportComlink, "v-remote-pin transport")
	wantEq(t, vRemoteSoft.Transport, TransportComlink, "v-remote-soft transport")
	for _, m := range []*MemberRecord{vLocalPin, vRemotePin, wLocalPin} {
		wantTrue(t, isMemberHardPinned(m), "expected hard pin on %s: %+v", m.Name, m)
		wantEq(t, m.BucketID, synthBucketAlpha, "initial bucket for "+m.Name)
	}
	wantTrue(t, !isMemberHardPinned(vSoft) && !isMemberHardPinned(vRemoteSoft), "expected soft pin on v-soft/v-remote-soft")
	wantEq(t, vSoft.BucketID, synthBucketAlpha, "initial bucket for v-soft")
	wantEq(t, vRemoteSoft.BucketID, synthBucketAlpha, "initial bucket for v-remote-soft")
	origEnum := vLocalPin.ModelEnum

	f.task("t_plain", "Verify readme docs", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"README.md"}
		r.Witnesses = []string{vLocalPin.Name, vRemotePin.Name, vSoft.Name, vRemoteSoft.Name}
	})
	f.task("t_ml_fb", "Verify ML eval script", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"experiments/ml/eval.py"}
	})
	f.claim("t_plain", wLocalPin.Name)

	// Freeze alpha (non-3P hard floor defaults to 0%) while leaving healthy same-provider Google substitutes available.
	frozen := makeCatalogWith(now, map[string]float64{
		synthBucketAlpha:     0,
		synthBucketFlashNext: 95,
		synthBucketProNext:   90,
		synthBucketBetaWTU:   80,
		synthBucket3P:        85,
	})
	h.ls.setModels(frozen)
	h.mgr.bucketCtrl.UpdateFromModels(frozen)
	wantTrue(t, h.mgr.bucketCtrl.IsBucketFrozen(synthBucketAlpha), "expected alpha bucket frozen")

	ls := f.live()
	func() {
		ls.mu.Lock()
		defer ls.mu.Unlock()
		vLP := ls.aggregate.Member(vLocalPin.Name)
		vRP := ls.aggregate.Member(vRemotePin.Name)
		vS := ls.aggregate.Member(vSoft.Name)
		vRS := ls.aggregate.Member(vRemoteSoft.Name)

		wantTrue(t, !h.mgr.maybeCascadeLocalVerifierForDispatchLocked(ls, vLP, "t_plain"), "hard-pinned local verifier must not cascade")
		wantEq(t, vLP.ModelEnum, origEnum, "v-local-pin enum unchanged")
		wantEq(t, vLP.BucketID, synthBucketAlpha, "v-local-pin bucket unchanged")

		wantTrue(t, !h.mgr.maybeCascadeRemoteVerifierForDispatchLocked(ls, vRP, "t_plain"), "hard-pinned remote verifier must not cascade")
		wantEq(t, vRP.ModelEnum, origEnum, "v-remote-pin enum unchanged")
		wantEq(t, vRP.BucketID, synthBucketAlpha, "v-remote-pin bucket unchanged")

		cascOK, _ := h.mgr.tryCascadeMemberModelLocked(ls, vLP, "t_plain", frozen)
		wantTrue(t, !cascOK, "tryCascadeMemberModelLocked must not spill hard-pinned verifier")
		wantEq(t, vLP.ModelEnum, origEnum, "v-local-pin enum unchanged after direct tryCascade")

		dec, rErr := h.mgr.resolveMemberQuotaRecovery(vLP, frozen, ls.maxCostTierRankLocked(), CascadeRequest{
			Requested:      "alpha-high",
			Role:           RoleVerifier,
			QuotaClass:     QuotaClassVerifier,
			AllowSpillover: true,
			Buckets:        h.mgr.bucketCtrl,
			ModelProfile:   driverModelProfile(h.mgr.ls),
			Now:            now,
		})
		noErr(t, rErr, "resolveMemberQuotaRecovery hard-pinned member")
		wantEq(t, dec.Resolved.Enum, "", "resolveMemberQuotaRecovery must return empty decision for hard-pinned member even if req.AllowSpillover=true")

		decReqPin, rErr := h.mgr.resolveMemberQuotaRecovery(vS, frozen, ls.maxCostTierRankLocked(), CascadeRequest{
			Requested:      "alpha-high",
			Role:           RoleVerifier,
			QuotaClass:     QuotaClassVerifier,
			StrictPin:      true,
			AllowSpillover: false,
			Buckets:        h.mgr.bucketCtrl,
			ModelProfile:   driverModelProfile(h.mgr.ls),
			Now:            now,
		})
		noErr(t, rErr, "resolveMemberQuotaRecovery strict-pin request")
		wantEq(t, decReqPin.Resolved.Enum, "", "resolveMemberQuotaRecovery must honor StrictPin && !AllowSpillover")

		// Same-provider fallback gate must reject hard-pinned verifier even when FallbackFrom3P is false.
		fbErr := checkMemberCandidateEligibilityLocked(ls, vLP, ls.aggregate.Task("t_plain"), false, true, false, synthCodeFlashNext, "Flash Next", "flash-next")
		wantTrue(t, fbErr != nil && strings.Contains(fbErr.Error(), string(modelguide.OutcomeDenyExistingPolicy)), "expected deny:existing_policy for hard-pinned same-provider fallback, got %v", fbErr)

		// Protected ML task also rejects same-provider fallback via bad_fallback when isFallback=true.
		mlFbErr := checkMemberCandidateEligibilityLocked(ls, vS, ls.aggregate.Task("t_ml_fb"), false, true, false, synthCodeFlashNext, "Flash Next", "flash-next")
		wantTrue(t, mlFbErr != nil && strings.Contains(mlFbErr.Error(), string(modelguide.OutcomeDenyExistingPolicy)), "expected deny:existing_policy for protected ML same-provider fallback, got %v", mlFbErr)

		// Remote witness 429 exhaustion records bucket 429s but keeps hard-pinned verifier unchanged.
		h.mgr.handleRemoteWitnessQuotaExhaustedLocked(ls, vRP.Name, "t_plain", origEnum)
		h.mgr.handleRemoteWitnessQuotaExhaustedLocked(ls, vRP.Name, "t_plain", origEnum)
		wantTrue(t, h.mgr.bucketCtrl.Recent429Count(synthBucketAlpha) >= 2, "expected remote witness 429s recorded")
		wantEq(t, vRP.ModelEnum, origEnum, "v-remote-pin enum unchanged after >=2 429s")
		wantEq(t, vRP.BucketID, synthBucketAlpha, "v-remote-pin bucket unchanged after >=2 429s")

		// Valid controls: soft-pinned local and remote non-Codex verifiers on the same frozen bucket spill to healthy same-provider substitutes.
		wantTrue(t, h.mgr.maybeCascadeLocalVerifierForDispatchLocked(ls, vS, "t_plain"), "soft-pinned local verifier control must cascade off frozen bucket")
		wantTrue(t, vS.ModelEnum != origEnum && vS.BucketID != synthBucketAlpha, "v-soft must switch off %s, got %+v", synthBucketAlpha, vS)
		wantEq(t, vS.ModelFamily, "google", "v-soft control spilled to same-provider google substitute")
		wantTrue(t, h.mgr.maybeCascadeRemoteVerifierForDispatchLocked(ls, vRS, "t_plain"), "soft-pinned remote verifier control must cascade off frozen bucket")
		wantTrue(t, vRS.ModelEnum != origEnum && vRS.BucketID != synthBucketAlpha, "v-remote-soft must switch off %s, got %+v", synthBucketAlpha, vRS)
		wantEq(t, vRS.ModelFamily, "google", "v-remote-soft control spilled to same-provider google substitute")
	}()

	// Local 429 exhaustion records bucket 429s without spilling hard-pinned worker.
	before429 := h.mgr.bucketCtrl.Recent429Count(synthBucketAlpha)
	h.mgr.handleMemberRateLimit(f.id, wLocalPin.Name, wLocalPin.ModelEnum)
	h.mgr.handleMemberRateLimit(f.id, wLocalPin.Name, wLocalPin.ModelEnum)
	wantEq(t, h.mgr.bucketCtrl.Recent429Count(synthBucketAlpha), before429+2, "local worker 429s recorded")
	wAfter := f.state().Members[wLocalPin.Name]
	wantEq(t, wAfter.ModelEnum, origEnum, "w-local-pin enum unchanged after >=2 429s")
	wantEq(t, wAfter.BucketID, synthBucketAlpha, "w-local-pin bucket unchanged after >=2 429s")
}
