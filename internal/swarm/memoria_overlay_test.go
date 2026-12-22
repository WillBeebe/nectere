package swarm

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/critic"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	taperpolicy "github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
)

func installTestModelTaperParams(t *testing.T, fn func(*taperpolicy.Params)) {
	t.Helper()
	orig := modeltaper.Active()
	t.Cleanup(func() {
		if orig != nil {
			modeltaper.SetActive(orig)
		}
	})
	var bundle taperpolicy.Bundle
	if err := json.Unmarshal(modeltaper.Builtin(), &bundle); err != nil {
		t.Fatalf("unmarshal builtin modeltaper bundle: %v", err)
	}
	tp, ok := bundle.Tapers["default"]
	if !ok {
		t.Fatalf("default taper missing from builtin bundle")
	}
	fn(&tp.Params)
	bundle.Tapers["default"] = tp
	cat, err := modeltaper.FromBundle(bundle)
	if err != nil {
		t.Fatalf("modeltaper.FromBundle: %v", err)
	}
	modeltaper.SetActive(cat)
}

func buildSignedTestOverlay(t *testing.T, keyID string, customize func(*overlay.Bundle)) (ed25519.PublicKey, *overlay.Catalog) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("ed25519.GenerateKey: %v", err)
	}
	sb, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatalf("LoadEmbeddedStarterBundle: %v", err)
	}
	// Make StarterMemoria duration row 0 sharply distinguishable from baseline.
	sb.Duration[0] = [3]float64{0.05, 0.15, 0.80}
	sb.Source = startermemoria.SourceSignedLocal
	sb.BundleVersion = "test-overlay-v1"
	sb.CreatedAtUnix = time.Now().UTC().Unix()
	sb.ExpiresAtUnix = sb.CreatedAtUnix + 86400
	if err := sb.SetDigest(); err != nil {
		t.Fatalf("sb.SetDigest: %v", err)
	}
	if err := sb.Sign(priv, keyID); err != nil {
		t.Fatalf("sb.Sign: %v", err)
	}

	rw := rework.DefaultModelV2()
	rw.CalibrationBias = 0.35
	rw.ChecklistBPS = 3800
	rw.EffortBPS = 5900

	cr := critic.DefaultPanelWeights()
	cr.Primary.CalibrationBias = 0.25
	cr.Primary.CheckThresholdBPS = 4400

	b := overlay.Bundle{
		Payload: overlay.Payload{
			SchemaVersion:  overlay.SchemaVersion,
			BundleVersion:  "test-cogito-overlay-v1",
			Source:         overlay.SourceSignedLocalOverlay,
			KeyID:          keyID,
			CompatEnv:      startermemoria.DefaultCompatEnv(),
			CreatedAtUnix:  sb.CreatedAtUnix,
			ExpiresAtUnix:  sb.ExpiresAtUnix,
			StarterMemoria: sb,
			ReworkV2:       &rw,
			EvidenceCritic: &cr,
		},
	}
	if customize != nil {
		customize(&b)
	}
	if err := overlay.SignBundle(&b, priv, keyID); err != nil {
		t.Fatalf("overlay.SignBundle: %v", err)
	}
	anchor := overlay.TrustAnchor{
		TrustedKeys: map[string]ed25519.PublicKey{keyID: pub},
		Env:         startermemoria.DefaultCompatEnv(),
	}
	cat, err := overlay.CatalogFromBundle(&b, anchor, 1)
	if err != nil {
		t.Fatalf("overlay.CatalogFromBundle: %v", err)
	}
	return pub, cat
}

func TestSwarmOverlayReworkV2AndCriticModesAndFailClosed(t *testing.T) {
	origOverlay := overlay.Active()
	t.Cleanup(func() {
		_, _ = overlay.Reload("", overlay.WithForceBuiltin(false))
		if origOverlay != nil {
			overlay.SetActive(origOverlay)
		}
	})

	pub, cat := buildSignedTestOverlay(t, "test-k1", nil)
	pubHex := hex.EncodeToString(pub)
	overlay.SetActive(cat)

	installTestModelTaperParams(t, func(p *taperpolicy.Params) {
		p.ReworkV2Mode = taperpolicy.ModelModeActive
		p.EvidenceCriticMode = taperpolicy.ModelModeActive
		p.StarterMemoriaMode = taperpolicy.ModelModeActive
		p.ReworkV2ChecklistBps = 4100
		p.ReworkV2EffortBps = 6200
		p.CriticCheckBps = 4300
		p.CogitoTrustPubkeyHex = pubHex
		p.CogitoTrustKeyID = "test-k1"
	})

	m := &Manager{}
	tk := &TaskRecord{
		Name:               "impl_task",
		Purpose:            "Implement signed overlay runtime wiring",
		AcceptanceCriteria: "1. Unit tests pass. 2. Fail closed on bad anchors.",
		CostTier:           "standard",
		Generation:         1,
		OwnedPaths:         []string{"internal/swarm/memoria_live.go"},
	}

	// Active mode should use overlay ReworkV2 model and custom Fari thresholds.
	resActive, _, modeActive := m.evaluateReworkV2WithModeLocked(nil, tk, true)
	if modeActive != taperpolicy.ModelModeActive {
		t.Fatalf("expected active rework mode, got %q", modeActive)
	}
	if resActive.ModelVersion == rework.VersionV2() {
		t.Fatalf("expected overlay rework_v2 model digest != embedded %q", rework.VersionV2())
	}
	if resActive.ChecklistBPS != 4100 || resActive.EffortBPS != 6200 {
		t.Fatalf("expected Fari checklist/effort bps (4100,6200), got (%d,%d)", resActive.ChecklistBPS, resActive.EffortBPS)
	}

	// Shadow mode via env must override Fari active mode and keep ActionNormal while recording shadow action.
	t.Setenv(decisions.EnvReworkV2Mode, "shadow")
	meta := make(map[string]string)
	m.annotateReworkV2AdvisoryLocked(nil, tk, meta)
	if meta["rework_v2_config_mode"] != "shadow" {
		t.Fatalf("expected rework_v2_config_mode=shadow, got %q", meta["rework_v2_config_mode"])
	}
	if meta["rework_v2_action"] != rework.ActionNormal {
		t.Fatalf("shadow mode must force action=%s, got %q", rework.ActionNormal, meta["rework_v2_action"])
	}
	if meta["rework_v2_shadow_action"] == "" {
		t.Fatalf("expected rework_v2_shadow_action to be recorded in shadow mode")
	}

	// Off mode must abstain without evaluating the model.
	t.Setenv(decisions.EnvReworkV2Mode, "off")
	resOff, _, modeOff := m.evaluateReworkV2WithModeLocked(nil, tk, true)
	if modeOff != taperpolicy.ModelModeOff || !resOff.Abstained || resOff.Basis != "disabled_off" {
		t.Fatalf("unexpected off rework result: mode=%q abstained=%v basis=%q", modeOff, resOff.Abstained, resOff.Basis)
	}
	t.Setenv(decisions.EnvReworkV2Mode, "")

	criticIn := critic.SubmissionInput{
		TaskName:           tk.Name,
		Purpose:            tk.Purpose,
		AcceptanceCriteria: tk.AcceptanceCriteria,
		ArtifactBody:       "Updated files and verified with go test -race.",
		Summary:            "Implemented runtime wiring.",
		Stage:              critic.StagePreSubmission,
		Outcome:            "completed",
		OwnedPaths:         tk.OwnedPaths,
		Generation:         1,
	}
	defaultCriticRes, err := critic.DefaultPanel().Evaluate(context.Background(), criticIn)
	if err != nil {
		t.Fatalf("DefaultPanel.Evaluate: %v", err)
	}

	// Evidence Critic active mode uses overlay weights and CriticCheckBps.
	crActive, _, crMode, err := evaluateCriticPanelWithConfig(context.Background(), criticIn)
	if err != nil {
		t.Fatalf("evaluateCriticPanelWithConfig active: %v", err)
	}
	if crMode != taperpolicy.ModelModeActive || crActive.CheckThresholdBPS != 4300 {
		t.Fatalf("expected active critic mode with threshold 4300, got mode=%q threshold=%d", crMode, crActive.CheckThresholdBPS)
	}
	if crActive.ModelVersion == defaultCriticRes.ModelVersion {
		t.Fatalf("expected overlay evidence critic weights != embedded default version %q", defaultCriticRes.ModelVersion)
	}

	// Shadow mode for Evidence Critic via env forces abstention and preserves raw verdict.
	t.Setenv(decisions.EnvEvidenceCriticMode, "shadow")
	crShadow, rawVerdict, crShadowMode, err := evaluateCriticPanelWithConfig(context.Background(), criticIn)
	if err != nil {
		t.Fatalf("evaluateCriticPanelWithConfig shadow: %v", err)
	}
	if crShadowMode != taperpolicy.ModelModeShadow || !crShadow.Abstained || crShadow.Verdict != critic.VerdictAbstain || rawVerdict == "" {
		t.Fatalf("unexpected shadow critic result: mode=%q abstained=%v verdict=%q raw=%q", crShadowMode, crShadow.Abstained, crShadow.Verdict, rawVerdict)
	}
	criticMeta := make(map[string]string)
	crShadow.DisagreementReason = string(rawVerdict)
	annotateEvidenceCriticMeta(criticMeta, crShadow)
	if criticMeta["evidence_critic_config_mode"] != "shadow" || criticMeta["evidence_critic_shadow_verdict"] == "" {
		t.Fatalf("expected shadow critic metadata, got %v", criticMeta)
	}

	// Off mode for Evidence Critic disables evaluation cleanly.
	t.Setenv(decisions.EnvEvidenceCriticMode, "off")
	crOff, _, crOffMode, err := evaluateCriticPanelWithConfig(context.Background(), criticIn)
	if err != nil {
		t.Fatalf("evaluateCriticPanelWithConfig off: %v", err)
	}
	if crOffMode != taperpolicy.ModelModeOff || !crOff.Abstained || crOff.Basis != "disabled_off" {
		t.Fatalf("unexpected off critic result: mode=%q abstained=%v basis=%q", crOffMode, crOff.Abstained, crOff.Basis)
	}
	t.Setenv(decisions.EnvEvidenceCriticMode, "")

	// Broken trust anchor in env MUST force builtin weights even when overlay.Active() is populated.
	t.Setenv(decisions.EnvCogitoTrustPubkey, "not-valid-64-hex")
	resFallback, _, _ := m.evaluateReworkV2WithModeLocked(nil, tk, true)
	if resFallback.ModelVersion != rework.VersionV2() {
		t.Fatalf("broken trust anchor must force builtin rework_v2 %q, got %q", rework.VersionV2(), resFallback.ModelVersion)
	}
	crFallback, _, _, err := evaluateCriticPanelWithConfig(context.Background(), criticIn)
	if err != nil {
		t.Fatalf("critic broken trust anchor fallback err: %v", err)
	}
	if crFallback.ModelVersion != defaultCriticRes.ModelVersion {
		t.Fatalf("broken trust anchor must force builtin critic %q, got %q", defaultCriticRes.ModelVersion, crFallback.ModelVersion)
	}
}

func TestSwarmOverlayStarterMemoriaAndPinHotReload(t *testing.T) {
	origOverlay := overlay.Active()
	t.Cleanup(func() {
		_, _ = overlay.Reload("", overlay.WithForceBuiltin(false))
		if origOverlay != nil {
			overlay.SetActive(origOverlay)
		}
	})

	pub, cat := buildSignedTestOverlay(t, "starter-k1", nil)
	pubHex := hex.EncodeToString(pub)
	overlay.SetActive(cat)

	installTestModelTaperParams(t, func(p *taperpolicy.Params) {
		p.StarterMemoriaMode = taperpolicy.ModelModeActive
		p.StarterPriorWeight = 9
		p.CogitoTrustPubkeyHex = pubHex
		p.CogitoTrustKeyID = "starter-k1"
	})

	cfg, liveCat, cfgErr := activeCogitoOverlay()
	if cfgErr != nil {
		t.Fatalf("activeCogitoOverlay unexpected err: %v", cfgErr)
	}
	mode, bundle, opts := starterOptionsForOverlay(cfg, liveCat)
	if mode != taperpolicy.ModelModeActive || bundle == nil || opts.DisableStarter {
		t.Fatalf("expected active starter bundle, got mode=%q bundleNil=%v disable=%v", mode, bundle == nil, opts.DisableStarter)
	}
	if opts.Blend.PriorWeight != 9 {
		t.Fatalf("expected PriorWeight=9 from Fari params, got %v", opts.Blend.PriorWeight)
	}
	wantDigest, err := bundle.CanonicalBundleSHA256()
	if err != nil {
		t.Fatalf("CanonicalBundleSHA256: %v", err)
	}
	emb, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatalf("LoadEmbeddedStarterBundle: %v", err)
	}
	embDigest, _ := emb.CanonicalBundleSHA256()
	if wantDigest == embDigest {
		t.Fatalf("expected overlay starter bundle digest != embedded digest")
	}

	// Pinning with starterOptionsForOverlay's TrustAnchor must succeed provenance verification.
	store := experience.NewStore(t.TempDir())
	model, dualPin, err := store.PinWithStarter("swm-root-1", opts)
	if err != nil {
		t.Fatalf("PinWithStarter with overlay anchor: %v", err)
	}
	if !model.HasStarter() || dualPin.StarterBundleSHA256 != wantDigest {
		t.Fatalf("expected pinned overlay starter digest %q, got hasStarter=%v digest=%q", wantDigest, model.HasStarter(), dualPin.StarterBundleSHA256)
	}

	// Shadow mode records shadow status without actuating durationPriorLocked.
	stShadow := buildStarterMemoriaStatusWithConfig(taperpolicy.ModelModeShadow, bundle, opts.Blend, model, dualPin, time.Now().UTC())
	if stShadow.Abstained || !stShadow.UsedStarter || !strings.Contains(stShadow.Detail, "shadow-only") {
		t.Fatalf("expected shadow starter status, got abstained=%v used=%v mode=%q detail=%q", stShadow.Abstained, stShadow.UsedStarter, stShadow.AdvisoryMode, stShadow.Detail)
	}
	stActive := buildStarterMemoriaStatusForEvidence(true, bundle, model, dualPin, time.Now().UTC(), opts.Blend)
	if stActive.Abstained || !stActive.UsedStarter || stActive.RequestedPriorWeight != 9 {
		t.Fatalf("expected active starter status preserving PriorWeight=9 & Trust, got %+v", stActive)
	}

	// Verify durationPriorLocked skips starter in shadow mode and uses starter when active (once local evidence >= 24).
	m := &Manager{memory: &swarmMemory{store: store, trial: true}}
	ls := &liveSwarm{taskMemory: model, memoryArm: experience.AssistArm}
	ls.aggregate.Restore(&SwarmSnapshot{
		SwarmID:     "swm-20261222-120000-01020304",
		Title:       "Implement runtime authentication router",
		GoalPurpose: "Wire authentication router and session storage",
	})
	tk := &TaskRecord{Generation: 0}
	if err := store.Learn("swm-seed", seed24FastObservations()); err != nil {
		t.Fatalf("Learn seed observations: %v", err)
	}
	modelSeeded, _, err := store.PinWithStarter("swm-root-2", opts)
	if err != nil {
		t.Fatalf("PinWithStarter seeded: %v", err)
	}
	ls.taskMemory = modelSeeded

	t.Setenv(decisions.EnvStarterMemoria, "shadow")
	if got := m.durationPriorLocked(ls, tk, 0); got != 0 {
		t.Fatalf("expected shadow duration prior 0 (non-readonly fast local-only), got %d", got)
	}
	t.Setenv(decisions.EnvStarterMemoria, "off")
	cfgOff, offCat, _ := activeCogitoOverlay()
	offMode, _, offOpts := starterOptionsForOverlay(cfgOff, offCat)
	if offMode != taperpolicy.ModelModeOff || !offOpts.DisableStarter {
		t.Fatalf("expected off mode to disable starter, got mode=%q disable=%v", offMode, offOpts.DisableStarter)
	}
	t.Setenv(decisions.EnvStarterMemoria, "")

	// Overlay builtin kill-switch via NECTERE_COGITO_OVERLAY="builtin" falls back cleanly without error.
	t.Setenv(overlay.EnvOverlayPath, "builtin")
	_, fallbackCat, fbErr := activeCogitoOverlay()
	if fbErr != nil {
		t.Fatalf("unexpected err on builtin kill switch: %v", fbErr)
	}
	if fallbackCat.Status().UsingOverlay {
		t.Fatalf("expected UsingOverlay=false when NECTERE_COGITO_OVERLAY=builtin")
	}
	_, fbBundle, _ := starterOptionsForOverlay(cfg, fallbackCat)
	fbDigest, _ := fbBundle.CanonicalBundleSHA256()
	if fbDigest != embDigest {
		t.Fatalf("expected embedded starter digest %q on builtin kill switch, got %q", embDigest, fbDigest)
	}
	t.Setenv(overlay.EnvOverlayPath, "")

	// Malformed pin env var also fails closed onto embedded baseline (returning error).
	t.Setenv(decisions.EnvCogitoOverlayPinSHA256, "not-valid-hex")
	_, malformedCat, mErr := activeCogitoOverlay()
	if mErr == nil || malformedCat.Status().UsingOverlay {
		t.Fatalf("expected fail-closed error and builtin fallback on malformed pin, got err=%v usingOverlay=%v", mErr, malformedCat.Status().UsingOverlay)
	}
}

func seed24FastObservations() []memoria.Event {
	a, b := experience.Context(false, 0, 0)
	out := make([]memoria.Event, 0, 24)
	for range 24 {
		out = append(out, memoria.Event{A: a, B: b, Outcome: 0})
	}
	return out
}

func TestSwarmCheckpointFallbackPreservesDefaultProfile(t *testing.T) {
	installTestModelTaperParams(t, func(p *taperpolicy.Params) {
		p.StarterPriorWeight = 11
	})
	params := modeltaper.Active().ParamsFor("default")
	if params.StarterPriorWeight != 11 {
		t.Fatalf("ParamsFor(\"default\") should resolve default profile directly even with checkpoint fallback registered; got StarterPriorWeight=%d", params.StarterPriorWeight)
	}
	if got := modeltaper.Match("default"); got != "default" {
		t.Fatalf("expected modeltaper.Match(\"default\") == \"default\", got %q", got)
	}
}

var _ = evidence.StarterMemoriaStatus{}
