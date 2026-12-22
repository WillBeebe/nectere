package bootstrap

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	taperpolicy "github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func installBootstrapModelTaperParams(t *testing.T, fn func(*taperpolicy.Params)) {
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

func installSignedBootstrapOverlay(t *testing.T, keyID string) (string, *overlay.Catalog, string) {
	t.Helper()
	orig := overlay.Active()
	t.Cleanup(func() {
		_, _ = overlay.Reload("", overlay.WithForceBuiltin(false))
		if orig != nil {
			overlay.SetActive(orig)
		}
	})

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("ed25519.GenerateKey: %v", err)
	}
	sb, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatalf("LoadEmbeddedStarterBundle: %v", err)
	}
	sb.Duration[0] = [3]float64{0.10, 0.20, 0.70}
	sb.Source = startermemoria.SourceSignedLocal
	sb.BundleVersion = "bootstrap-overlay-v1"
	sb.CreatedAtUnix = time.Now().UTC().Add(-2 * time.Hour).Unix()
	sb.ExpiresAtUnix = time.Now().UTC().Add(24 * time.Hour).Unix()
	if err := sb.SetDigest(); err != nil {
		t.Fatalf("sb.SetDigest: %v", err)
	}
	if err := sb.Sign(priv, keyID); err != nil {
		t.Fatalf("sb.Sign: %v", err)
	}
	digest, err := sb.CanonicalBundleSHA256()
	if err != nil {
		t.Fatalf("CanonicalBundleSHA256: %v", err)
	}

	b := overlay.Bundle{
		Payload: overlay.Payload{
			SchemaVersion:  overlay.SchemaVersion,
			BundleVersion:  "bootstrap-cogito-overlay-v1",
			Source:         overlay.SourceSignedLocalOverlay,
			KeyID:          keyID,
			CompatEnv:      startermemoria.DefaultCompatEnv(),
			CreatedAtUnix:  sb.CreatedAtUnix,
			ExpiresAtUnix:  sb.ExpiresAtUnix,
			StarterMemoria: sb,
		},
	}
	if err := overlay.SignBundle(&b, priv, keyID); err != nil {
		t.Fatalf("overlay.SignBundle: %v", err)
	}
	cat, err := overlay.CatalogFromBundle(&b, overlay.TrustAnchor{
		TrustedKeys: map[string]ed25519.PublicKey{keyID: pub},
		Env:         startermemoria.DefaultCompatEnv(),
	}, 1)
	if err != nil {
		t.Fatalf("overlay.CatalogFromBundle: %v", err)
	}
	overlay.SetActive(cat)
	return hex.EncodeToString(pub), cat, digest
}

func TestBootstrapConfigFromEnvFariAndEnvPrecedence(t *testing.T) {
	installBootstrapModelTaperParams(t, func(p *taperpolicy.Params) {
		p.DeliberationMode = taperpolicy.ModelModeOff
		p.StarterMemoriaMode = taperpolicy.ModelModeShadow
		p.MaxDeliberationDepth = 1
		p.StarterPriorWeight = 7
	})

	envMap := map[string]string{
		EnvReasoningEnable: "1",
	}
	get := func(k string) string { return envMap[k] }

	cfg, err := ConfigFromEnv(EnvOptions{
		DataDir: t.TempDir(),
		Getenv:  get,
	})
	if err != nil {
		t.Fatalf("ConfigFromEnv with Fari shadow/off defaults: %v", err)
	}
	if !cfg.DisableDeliberation || cfg.DeliberationMode != taperpolicy.ModelModeOff {
		t.Fatalf("expected Fari deliberation off, got disable=%v mode=%q", cfg.DisableDeliberation, cfg.DeliberationMode)
	}
	if cfg.StarterEnabled == nil || *cfg.StarterEnabled || cfg.StarterMemoriaMode != taperpolicy.ModelModeShadow {
		t.Fatalf("expected Fari starter shadow (*StarterEnabled=false), got enabled=%v mode=%q", cfg.StarterEnabled, cfg.StarterMemoriaMode)
	}
	if cfg.MaxDeliberationDepth != 1 || cfg.StarterPriorWeight != 7 {
		t.Fatalf("expected max_depth=1 prior_weight=7, got (%d,%d)", cfg.MaxDeliberationDepth, cfg.StarterPriorWeight)
	}

	// Explicit env vars must override Fari off/shadow modes.
	envMap[EnvDisableDeliberation] = "0"
	envMap[EnvStarterMemoria] = "active"
	cfgOverride, err := ConfigFromEnv(EnvOptions{
		DataDir: t.TempDir(),
		Getenv:  get,
	})
	if err != nil {
		t.Fatalf("ConfigFromEnv with explicit env overrides: %v", err)
	}
	if cfgOverride.DisableDeliberation || cfgOverride.DeliberationMode != taperpolicy.ModelModeActive {
		t.Fatalf("expected env override deliberation active, got disable=%v mode=%q", cfgOverride.DisableDeliberation, cfgOverride.DeliberationMode)
	}
	if cfgOverride.StarterEnabled == nil || !*cfgOverride.StarterEnabled || cfgOverride.StarterMemoriaMode != taperpolicy.ModelModeActive {
		t.Fatalf("expected env NECTERE_STARTER_MEMORIA=active to enable starter, got enabled=%v mode=%q", cfgOverride.StarterEnabled, cfgOverride.StarterMemoriaMode)
	}

	// Explicit NECTERE_STARTER_MEMORIA=shadow must be accepted without error.
	envMap[EnvStarterMemoria] = "shadow"
	cfgShadow, err := ConfigFromEnv(EnvOptions{
		DataDir: t.TempDir(),
		Getenv:  get,
	})
	if err != nil {
		t.Fatalf("NECTERE_STARTER_MEMORIA=shadow must succeed, got %v", err)
	}
	if cfgShadow.StarterMemoriaMode != taperpolicy.ModelModeShadow || cfgShadow.StarterEnabled == nil || *cfgShadow.StarterEnabled {
		t.Fatalf("expected shadow mode with non-actuating StarterEnabled=false, got mode=%q enabled=%v", cfgShadow.StarterMemoriaMode, cfgShadow.StarterEnabled)
	}

	// Bogus NECTERE_STARTER_MEMORIA value must still fail closed with ErrInvalidConfig.
	envMap[EnvStarterMemoria] = "maybe"
	if _, err := ConfigFromEnv(EnvOptions{DataDir: t.TempDir(), Getenv: get}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for bogus starter mode, got %v", err)
	}
}

func TestBootstrapResolveOverlayStarterAndFailClosed(t *testing.T) {
	pubHex, _, wantDigest := installSignedBootstrapOverlay(t, "boot-k1")
	installBootstrapModelTaperParams(t, func(p *taperpolicy.Params) {
		p.DeliberationMode = taperpolicy.ModelModeActive
		p.StarterMemoriaMode = taperpolicy.ModelModeActive
		p.MaxDeliberationDepth = 1
		p.StarterPriorWeight = 9
		p.CogitoTrustPubkeyHex = pubHex
		p.CogitoTrustKeyID = "boot-k1"
	})

	resolved := resolveTurnLoopCogitoConfig(Config{})
	if resolved.disableDeliberation || resolved.maxDeliberationDepth != 1 {
		t.Fatalf("expected active deliberation depth 1, got disable=%v depth=%d", resolved.disableDeliberation, resolved.maxDeliberationDepth)
	}
	if resolved.starterBundle == nil || resolved.starterBlend == nil {
		t.Fatalf("expected overlay StarterBundle and StarterBlendConfig, got bundle=%v blend=%v", resolved.starterBundle, resolved.starterBlend)
	}
	gotDigest, err := resolved.starterBundle.CanonicalBundleSHA256()
	if err != nil || gotDigest != wantDigest {
		t.Fatalf("expected overlay starter digest %q, got %q (err=%v)", wantDigest, gotDigest, err)
	}
	if resolved.starterBlend.PriorWeight != 9 {
		t.Fatalf("expected PriorWeight=9, got %v", resolved.starterBlend.PriorWeight)
	}
	if ok, reason, vErr := resolved.starterBundle.VerifyProvenance(resolved.starterBlend.Trust); !ok || vErr != nil {
		t.Fatalf("expected overlay starter provenance valid with TrustAnchor, got ok=%v reason=%q err=%v", ok, reason, vErr)
	}

	// Broken trust anchor fails closed: drops overlay StarterBundle.
	t.Setenv(decisions.EnvCogitoTrustPubkey, "not-hex")
	fbAnchor := resolveTurnLoopCogitoConfig(Config{})
	if fbAnchor.starterBundle != nil {
		t.Fatalf("expected nil overlay starterBundle when trust anchor is broken")
	}
	t.Setenv(decisions.EnvCogitoTrustPubkey, "")

	// NECTERE_COGITO_OVERLAY="builtin" kill switch also drops overlay StarterBundle.
	t.Setenv(overlay.EnvOverlayPath, "builtin")
	fbPin := resolveTurnLoopCogitoConfig(Config{})
	if fbPin.starterBundle != nil {
		t.Fatalf("expected nil overlay starterBundle when NECTERE_COGITO_OVERLAY=builtin")
	}
	t.Setenv(overlay.EnvOverlayPath, "")

	// Start in reasoning-only mode with NECTERE_STARTER_MEMORIA=shadow proves runtime startup succeeds.
	t.Setenv(EnvReasoningEnable, "1")
	t.Setenv(EnvStarterMemoria, "shadow")
	dataDir := t.TempDir()
	cfg, err := ConfigFromEnv(EnvOptions{
		DataDir:  dataDir,
		HostKind: "codex",
		RunnerID: "boot-overlay-test",
	})
	if err != nil {
		t.Fatalf("ConfigFromEnv shadow start: %v", err)
	}
	mgr, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })
	cfg.Clock = testClock(t)
	cfg.DisableAutoHooks = true
	cfg.HostRuntime = contract.RuntimeCodex
	stack, _, err := Start(context.Background(), mgr, cfg)
	if err != nil {
		t.Fatalf("bootstrap.Start with NECTERE_STARTER_MEMORIA=shadow: %v", err)
	}
	_ = stack.Close(context.Background())

	// Active-mode bootstrap.Start with a signed private overlay must preserve
	// StarterBlendConfig (Trust anchor + PriorWeight) into TurnLoop startup evidence.
	t.Setenv(EnvStarterMemoria, "active")
	activeDataDir := t.TempDir()
	activeCfg, err := ConfigFromEnv(EnvOptions{
		DataDir:  activeDataDir,
		HostKind: "codex",
		RunnerID: "boot-overlay-active-test",
	})
	if err != nil {
		t.Fatalf("ConfigFromEnv active start: %v", err)
	}
	activeMgr, err := swarm.NewManager(nil, activeDataDir, activeDataDir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager active: %v", err)
	}
	t.Cleanup(func() { activeMgr.Close() })
	activeCfg.Clock = testClock(t)
	activeCfg.DisableAutoHooks = true
	activeCfg.HostRuntime = contract.RuntimeCodex
	activeStack, _, err := Start(context.Background(), activeMgr, activeCfg)
	if err != nil {
		t.Fatalf("bootstrap.Start active with signed overlay: %v", err)
	}
	evStore := activeMgr.TurnLoopEvidence()
	if evStore == nil {
		_ = activeStack.Close(context.Background())
		t.Fatalf("expected non-nil TurnLoopEvidence after active bootstrap.Start")
	}
	st, ok := evStore.StarterMemoriaStatus()
	_ = activeStack.Close(context.Background())
	if !ok {
		t.Fatalf("expected recorded StarterMemoriaStatus on TurnLoopEvidence")
	}
	if !st.UsedStarter || st.Abstained || st.RequestedPriorWeight != 9 {
		t.Fatalf("unexpected active StarterMemoriaStatus: used=%v abstained=%v reason=%q reqWeight=%v (want UsedStarter=true Abstained=false RequestedPriorWeight=9)",
			st.UsedStarter, st.Abstained, st.AbstainReason, st.RequestedPriorWeight)
	}

	// Nearest exception: omitting Trust anchor causes buildStarterMemoriaStatusForEvidence
	// callers without Trust to abstain fail-closed when TurnLoop starts with nil StarterBlendConfig.
	untrustedDataDir := t.TempDir()
	untrustedMgr, err := swarm.NewManager(nil, untrustedDataDir, untrustedDataDir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager untrusted: %v", err)
	}
	t.Cleanup(func() { untrustedMgr.Close() })
	untrustedCtrl, err := untrustedMgr.EnableTurnLoop(context.Background(), swarm.TurnLoopConfig{
		DBPath:           filepath.Join(untrustedDataDir, "turnloop.sqlite"),
		ActionLedgerPath: filepath.Join(untrustedDataDir, "action_ledger.sqlite"),
		PoolOwner:        nil,
		PoolID:           "untrusted-pool",
		HostRuntime:      contract.RuntimeCodex,
		Clock:            testClock(t),
		StarterBundle:    resolved.starterBundle,
	})
	if err != nil {
		t.Fatalf("EnableTurnLoop without StarterBlendConfig: %v", err)
	}
	defer func() { _ = untrustedCtrl.Close() }()
	untrustedSt, uOK := untrustedMgr.TurnLoopEvidence().StarterMemoriaStatus()
	if !uOK || !untrustedSt.Abstained || untrustedSt.UsedStarter || untrustedSt.AbstainReason != string(startermemoria.AbstainUntrustedSource) {
		t.Fatalf("expected fail-closed untrusted_source abstention when StarterBlendConfig omitted, got ok=%v st=%+v", uOK, untrustedSt)
	}
}
