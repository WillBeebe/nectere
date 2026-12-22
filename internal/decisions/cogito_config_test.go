package decisions

import (
	"errors"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	taperpolicy "github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
)

func clearCogitoConfigEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		EnvTurnloopDisableDeliberation,
		EnvStarterMemoria,
		EnvReworkV2Mode,
		EnvEvidenceCriticMode,
		EnvCogitoTrustPubkey,
		EnvCogitoTrustKeyID,
		EnvCogitoOverlayPinSHA256,
	} {
		t.Setenv(key, "")
	}
}

func TestCogitoConfigDefaultsAndHotReload(t *testing.T) {
	clearCogitoConfigEnv(t)

	cfg, err := LoadCogitoConfig()
	if err != nil {
		t.Fatalf("LoadCogitoConfig default: %v", err)
	}
	if cfg.DeliberationMode != taperpolicy.ModelModeActive ||
		cfg.StarterMemoriaMode != taperpolicy.ModelModeActive ||
		cfg.ReworkV2Mode != taperpolicy.ModelModeActive ||
		cfg.EvidenceCriticMode != taperpolicy.ModelModeActive ||
		cfg.StarterPriorWeight != 12 ||
		cfg.ReworkV2ChecklistBps != 4200 ||
		cfg.ReworkV2EffortBps != 6800 ||
		cfg.CriticCheckBps != 4500 ||
		cfg.MaxDeliberationDepth != 2 ||
		cfg.TrustPubkeyHex != "" ||
		cfg.TrustKeyID != "" ||
		cfg.OverlayPinSHA256 != "" {
		t.Fatalf("unexpected default CogitoConfig: %+v", cfg)
	}

	pubHex := strings.Repeat("12", 32)
	pinHex := strings.Repeat("34", 32)
	withCustomDefaultFariParams(t, func(p *taperpolicy.Params) {
		p.DeliberationMode = taperpolicy.ModelModeShadow
		p.StarterMemoriaMode = taperpolicy.ModelModeOff
		p.ReworkV2Mode = taperpolicy.ModelModeShadow
		p.EvidenceCriticMode = taperpolicy.ModelModeOff
		p.StarterPriorWeight = 16
		p.ReworkV2ChecklistBps = 3000
		p.ReworkV2EffortBps = 7400
		p.CriticCheckBps = 5500
		p.MaxDeliberationDepth = 1
		p.CogitoTrustPubkeyHex = pubHex
		p.CogitoTrustKeyID = "fari-key-v1"
		p.CogitoOverlayPinSHA256 = pinHex
	})

	if got := CogitoDeliberationMode(); got != taperpolicy.ModelModeShadow {
		t.Fatalf("CogitoDeliberationMode = %q, want shadow", got)
	}
	if got := CogitoStarterMemoriaMode(); got != taperpolicy.ModelModeOff {
		t.Fatalf("CogitoStarterMemoriaMode = %q, want off", got)
	}
	if got := CogitoReworkV2Mode(); got != taperpolicy.ModelModeShadow {
		t.Fatalf("CogitoReworkV2Mode = %q, want shadow", got)
	}
	if got := CogitoEvidenceCriticMode(); got != taperpolicy.ModelModeOff {
		t.Fatalf("CogitoEvidenceCriticMode = %q, want off", got)
	}
	if got := CogitoStarterPriorWeight(); got != 16 {
		t.Fatalf("CogitoStarterPriorWeight = %d, want 16", got)
	}
	if got := CogitoReworkV2ChecklistBps(); got != 3000 {
		t.Fatalf("CogitoReworkV2ChecklistBps = %d, want 3000", got)
	}
	if got := CogitoReworkV2EffortBps(); got != 7400 {
		t.Fatalf("CogitoReworkV2EffortBps = %d, want 7400", got)
	}
	if got := CogitoCriticCheckBps(); got != 5500 {
		t.Fatalf("CogitoCriticCheckBps = %d, want 5500", got)
	}
	if got := CogitoMaxDeliberationDepth(); got != 1 {
		t.Fatalf("CogitoMaxDeliberationDepth = %d, want 1", got)
	}
	if got := CogitoTrustPubkeyHex(); got != pubHex {
		t.Fatalf("CogitoTrustPubkeyHex = %q, want %q", got, pubHex)
	}
	if got := CogitoTrustKeyID(); got != "fari-key-v1" {
		t.Fatalf("CogitoTrustKeyID = %q, want fari-key-v1", got)
	}
	if got := CogitoOverlayPinSHA256(); got != pinHex {
		t.Fatalf("CogitoOverlayPinSHA256 = %q, want %q", got, pinHex)
	}
	gotPub, gotID, gotPin, err := CogitoTrustAnchors()
	if err != nil || gotPub != pubHex || gotID != "fari-key-v1" || gotPin != pinHex {
		t.Fatalf("CogitoTrustAnchors = (%q, %q, %q, %v)", gotPub, gotID, gotPin, err)
	}
}

func TestCogitoConfigEnvOverridePrecedenceAndFailClosed(t *testing.T) {
	clearCogitoConfigEnv(t)

	fariPub := strings.Repeat("aa", 32)
	fariPin := strings.Repeat("bb", 32)
	withCustomDefaultFariParams(t, func(p *taperpolicy.Params) {
		p.DeliberationMode = taperpolicy.ModelModeShadow
		p.StarterMemoriaMode = taperpolicy.ModelModeShadow
		p.ReworkV2Mode = taperpolicy.ModelModeOff
		p.EvidenceCriticMode = taperpolicy.ModelModeOff
		p.CogitoTrustPubkeyHex = fariPub
		p.CogitoTrustKeyID = "fari-key"
		p.CogitoOverlayPinSHA256 = fariPin
	})

	envPub := strings.Repeat("cc", 32)
	envPin := strings.Repeat("dd", 32)
	t.Setenv(EnvTurnloopDisableDeliberation, "1")
	t.Setenv(EnvStarterMemoria, "active")
	t.Setenv(EnvReworkV2Mode, "shadow")
	t.Setenv(EnvEvidenceCriticMode, "1")
	t.Setenv(EnvCogitoTrustPubkey, strings.ToUpper(envPub))
	t.Setenv(EnvCogitoTrustKeyID, "env-signer-v2")
	t.Setenv(EnvCogitoOverlayPinSHA256, strings.ToUpper(envPin))

	if got := CogitoDeliberationMode(); got != taperpolicy.ModelModeOff {
		t.Fatalf("NECTERE_TURNLOOP_DISABLE_DELIBERATION=1 got %q, want off", got)
	}
	if got := CogitoStarterMemoriaMode(); got != taperpolicy.ModelModeActive {
		t.Fatalf("NECTERE_STARTER_MEMORIA=active got %q, want active", got)
	}
	if got := CogitoReworkV2Mode(); got != taperpolicy.ModelModeShadow {
		t.Fatalf("NECTERE_REWORK_V2_MODE=shadow got %q, want shadow", got)
	}
	if got := CogitoEvidenceCriticMode(); got != taperpolicy.ModelModeActive {
		t.Fatalf("NECTERE_EVIDENCE_CRITIC_MODE=1 got %q, want active", got)
	}
	if got := CogitoTrustPubkeyHex(); got != envPub {
		t.Fatalf("CogitoTrustPubkeyHex got %q, want lowercase %q", got, envPub)
	}
	if got := CogitoTrustKeyID(); got != "env-signer-v2" {
		t.Fatalf("CogitoTrustKeyID got %q, want env-signer-v2", got)
	}
	if got := CogitoOverlayPinSHA256(); got != envPin {
		t.Fatalf("CogitoOverlayPinSHA256 got %q, want lowercase %q", got, envPin)
	}
	if _, _, _, err := CogitoTrustAnchors(); err != nil {
		t.Fatalf("expected valid env trust anchors to validate: %v", err)
	}

	// NECTERE_TURNLOOP_DISABLE_DELIBERATION=0 forces active even when Fari is off/shadow.
	t.Setenv(EnvTurnloopDisableDeliberation, "0")
	if got := CogitoDeliberationMode(); got != taperpolicy.ModelModeActive {
		t.Fatalf("NECTERE_TURNLOOP_DISABLE_DELIBERATION=0 got %q, want active", got)
	}

	// Unrecognized boolean/mode env overrides must fail closed to off (never active).
	t.Setenv(EnvTurnloopDisableDeliberation, "bogus")
	t.Setenv(EnvStarterMemoria, "bogus")
	t.Setenv(EnvReworkV2Mode, "bogus")
	t.Setenv(EnvEvidenceCriticMode, "bogus")
	if got := CogitoDeliberationMode(); got != taperpolicy.ModelModeOff {
		t.Fatalf("invalid disable deliberation env should fail closed to off, got %q", got)
	}
	if got := CogitoStarterMemoriaMode(); got != taperpolicy.ModelModeOff {
		t.Fatalf("invalid starter memoria env should fail closed to off, got %q", got)
	}
	if got := CogitoReworkV2Mode(); got != taperpolicy.ModelModeOff {
		t.Fatalf("invalid rework v2 env should fail closed to off, got %q", got)
	}
	if got := CogitoEvidenceCriticMode(); got != taperpolicy.ModelModeOff {
		t.Fatalf("invalid evidence critic env should fail closed to off, got %q", got)
	}

	// Malformed non-empty trust anchor env overrides must fail closed (never clear to empty).
	t.Setenv(EnvTurnloopDisableDeliberation, "")
	t.Setenv(EnvStarterMemoria, "")
	t.Setenv(EnvReworkV2Mode, "")
	t.Setenv(EnvEvidenceCriticMode, "")
	t.Setenv(EnvCogitoTrustPubkey, "not-valid-hex")
	if got := CogitoTrustPubkeyHex(); got == "" {
		t.Fatal("invalid env pubkey must not silently downgrade to empty")
	}
	if _, _, _, err := CogitoTrustAnchors(); err == nil {
		t.Fatal("expected invalid NECTERE_COGITO_TRUST_PUBKEY to fail closed")
	}

	t.Setenv(EnvCogitoTrustPubkey, "")
	t.Setenv(EnvCogitoTrustKeyID, "../bad")
	if _, _, _, err := CogitoTrustAnchors(); err == nil {
		t.Fatal("expected invalid NECTERE_COGITO_TRUST_KEY_ID to fail closed")
	}

	t.Setenv(EnvCogitoTrustKeyID, "")
	t.Setenv(EnvCogitoOverlayPinSHA256, "1234")
	if _, _, _, err := CogitoTrustAnchors(); err == nil {
		t.Fatal("expected invalid NECTERE_COGITO_OVERLAY_PIN_SHA256 to fail closed")
	}
}

func TestCogitoConfigNilCatalogWithAndWithoutLoadError(t *testing.T) {
	emptyGetenv := func(string) string { return "" }
	def := taperpolicy.DefaultParams()

	// 1. Nil catalog without a load error falls back to DefaultParams and still
	// applies explicit env overrides + fail-closed validation.
	cfg, err := loadCogitoConfigFromCatalog(nil, nil, emptyGetenv)
	if err != nil {
		t.Fatalf("loadCogitoConfigFromCatalog(nil, nil) failed: %v", err)
	}
	if cfg.DeliberationMode != def.DeliberationMode ||
		cfg.StarterMemoriaMode != def.StarterMemoriaMode ||
		cfg.ReworkV2Mode != def.ReworkV2Mode ||
		cfg.EvidenceCriticMode != def.EvidenceCriticMode ||
		cfg.StarterPriorWeight != def.StarterPriorWeight ||
		cfg.ReworkV2ChecklistBps != def.ReworkV2ChecklistBps ||
		cfg.ReworkV2EffortBps != def.ReworkV2EffortBps ||
		cfg.CriticCheckBps != def.CriticCheckBps ||
		cfg.MaxDeliberationDepth != def.MaxDeliberationDepth ||
		cfg.TrustPubkeyHex != "" ||
		cfg.TrustKeyID != "" ||
		cfg.OverlayPinSHA256 != "" {
		t.Fatalf("nil catalog without error did not match DefaultParams: got %+v", cfg)
	}
	if pub, keyID, pin, err := cogitoTrustAnchorsFromCatalog(nil, nil, emptyGetenv); err != nil || pub != "" || keyID != "" || pin != "" {
		t.Fatalf("cogitoTrustAnchorsFromCatalog(nil, nil) = (%q, %q, %q, %v), want empty nil", pub, keyID, pin, err)
	}
	badPinGetenv := func(k string) string {
		if k == EnvCogitoOverlayPinSHA256 {
			return "bad-pin"
		}
		return ""
	}
	if _, err := loadCogitoConfigFromCatalog(nil, nil, badPinGetenv); err == nil {
		t.Fatal("loadCogitoConfigFromCatalog(nil, nil) should still fail closed on malformed env anchor")
	}

	// 2. Nil catalog with a startup load error (e.g. broken overlay bundle.json)
	// must fail closed in LoadCogitoConfig and CogitoTrustAnchors, returning the
	// underlying loadErr, and disable specialist modes in ActiveCogitoConfig.
	loadErr := errors.New("overlay bundle.json invalid cogito_overlay_pin_sha256")
	if _, err := loadCogitoConfigFromCatalog(nil, loadErr, emptyGetenv); !errors.Is(err, loadErr) {
		t.Fatalf("loadCogitoConfigFromCatalog(nil, loadErr) err = %v, want errors.Is(_, loadErr)", err)
	}
	validEnvAnchor := func(k string) string {
		if k == EnvCogitoTrustPubkey {
			return strings.Repeat("ab", 32)
		}
		return ""
	}
	if _, _, _, err := cogitoTrustAnchorsFromCatalog(nil, loadErr, validEnvAnchor); !errors.Is(err, loadErr) {
		t.Fatalf("cogitoTrustAnchorsFromCatalog(nil, loadErr) err = %v, want errors.Is(_, loadErr)", err)
	}
	degraded := cogitoConfigFromCatalog(nil, loadErr, emptyGetenv)
	if degraded.DeliberationMode != taperpolicy.ModelModeOff ||
		degraded.StarterMemoriaMode != taperpolicy.ModelModeOff ||
		degraded.ReworkV2Mode != taperpolicy.ModelModeOff ||
		degraded.EvidenceCriticMode != taperpolicy.ModelModeOff {
		t.Fatalf("cogitoConfigFromCatalog(nil, loadErr) should fail closed modes to off, got %+v", degraded)
	}

	// 3. Recovery: once a validated catalog is installed (e.g. via modeltaper.Reload)
	// after a prior startup load error, readers consistently serve the active catalog.
	base, err := modeltaper.BuiltinCatalog()
	if err != nil {
		t.Fatalf("BuiltinCatalog: %v", err)
	}
	bundle := base.Bundle()
	tp := bundle.Tapers["default"]
	recoveredPub := strings.Repeat("56", 32)
	tp.Params.EvidenceCriticMode = taperpolicy.ModelModeShadow
	tp.Params.CogitoTrustPubkeyHex = recoveredPub
	tp.Params.CogitoTrustKeyID = "recovered-key"
	bundle.Tapers["default"] = tp
	recovered, err := modeltaper.FromBundle(bundle)
	if err != nil {
		t.Fatalf("FromBundle recovered: %v", err)
	}
	recoveredCfg, err := loadCogitoConfigFromCatalog(recovered, loadErr, emptyGetenv)
	if err != nil {
		t.Fatalf("loadCogitoConfigFromCatalog(recovered, loadErr) failed: %v", err)
	}
	if recoveredCfg.EvidenceCriticMode != taperpolicy.ModelModeShadow || recoveredCfg.TrustPubkeyHex != recoveredPub {
		t.Fatalf("recovered catalog mismatch: %+v", recoveredCfg)
	}
	gotPub, gotID, gotPin, err := cogitoTrustAnchorsFromCatalog(recovered, loadErr, emptyGetenv)
	if err != nil || gotPub != recoveredPub || gotID != "recovered-key" || gotPin != "" {
		t.Fatalf("cogitoTrustAnchorsFromCatalog(recovered, loadErr) = (%q, %q, %q, %v)", gotPub, gotID, gotPin, err)
	}
}
