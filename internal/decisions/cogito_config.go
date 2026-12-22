package decisions

import (
	"fmt"
	"os"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	taperpolicy "github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
)

// Explicit operator environment variable names that override hot-reloadable
// Fari 2 Cogito overlay configuration and trust-anchor pins.
const (
	EnvTurnloopDisableDeliberation = "NECTERE_TURNLOOP_DISABLE_DELIBERATION"
	EnvStarterMemoria              = "NECTERE_STARTER_MEMORIA"
	EnvReworkV2Mode                = "NECTERE_REWORK_V2_MODE"
	EnvEvidenceCriticMode          = "NECTERE_EVIDENCE_CRITIC_MODE"
	EnvCogitoTrustPubkey           = "NECTERE_COGITO_TRUST_PUBKEY"
	EnvCogitoTrustKeyID            = "NECTERE_COGITO_TRUST_KEY_ID"
	EnvCogitoOverlayPinSHA256      = "NECTERE_COGITO_OVERLAY_PIN_SHA256"
)

// CogitoConfig is the immutable, hot-reloadable snapshot of Fari 2 Cogito
// overlay parameters backed by modeltaper.Active().ParamsFor("default") with
// explicit environment variable overrides taking precedence.
// Pointer-containing fields precede scalar fields for GC efficiency.
type CogitoConfig struct {
	DeliberationMode     taperpolicy.ModelMode `json:"deliberation_mode"`
	StarterMemoriaMode   taperpolicy.ModelMode `json:"starter_memoria_mode"`
	ReworkV2Mode         taperpolicy.ModelMode `json:"rework_v2_mode"`
	EvidenceCriticMode   taperpolicy.ModelMode `json:"evidence_critic_mode"`
	TrustPubkeyHex       string                `json:"cogito_trust_pubkey_hex,omitempty"`
	TrustKeyID           string                `json:"cogito_trust_key_id,omitempty"`
	OverlayPinSHA256     string                `json:"cogito_overlay_pin_sha256,omitempty"`
	StarterPriorWeight   int                   `json:"starter_prior_weight"`
	ReworkV2ChecklistBps int                   `json:"rework_v2_checklist_bps"`
	ReworkV2EffortBps    int                   `json:"rework_v2_effort_bps"`
	CriticCheckBps       int                   `json:"critic_check_bps"`
	MaxDeliberationDepth int                   `json:"max_deliberation_depth"`
}

func cogitoConfigFromCatalog(cat *modeltaper.Catalog, loadErr error, getenv func(string) string) CogitoConfig {
	var params taperpolicy.Params
	switch {
	case cat != nil:
		params = cat.ParamsFor("default")
	case loadErr != nil:
		// Fail closed on specialist modes when the startup taper overlay failed
		// to load, while keeping valid bounded thresholds and letting explicit
		// operator env overrides still take precedence.
		params = taperpolicy.DefaultParams()
		params.DeliberationMode = taperpolicy.ModelModeOff
		params.StarterMemoriaMode = taperpolicy.ModelModeOff
		params.ReworkV2Mode = taperpolicy.ModelModeOff
		params.EvidenceCriticMode = taperpolicy.ModelModeOff
	default:
		params = taperpolicy.DefaultParams()
	}
	return CogitoConfigFromParams(params, getenv)
}

func loadCogitoConfigFromCatalog(cat *modeltaper.Catalog, loadErr error, getenv func(string) string) (CogitoConfig, error) {
	if cat == nil && loadErr != nil {
		return CogitoConfig{}, fmt.Errorf("model taper catalog unavailable: %w", loadErr)
	}
	cfg := cogitoConfigFromCatalog(cat, loadErr, getenv)
	if err := cfg.Validate(); err != nil {
		return CogitoConfig{}, err
	}
	return cfg, nil
}

func cogitoTrustAnchorsFromCatalog(cat *modeltaper.Catalog, loadErr error, getenv func(string) string) (pubkeyHex, keyID, pinSHA256 string, err error) {
	cfg, err := loadCogitoConfigFromCatalog(cat, loadErr, getenv)
	if err != nil {
		return "", "", "", err
	}
	return cfg.TrustPubkeyHex, cfg.TrustKeyID, cfg.OverlayPinSHA256, nil
}

func parseCogitoModeOverride(raw string) taperpolicy.ModelMode {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "on", "yes", "active":
		return taperpolicy.ModelModeActive
	case "shadow":
		return taperpolicy.ModelModeShadow
	case "0", "false", "off", "no":
		return taperpolicy.ModelModeOff
	default:
		// Fail closed when an explicit operator override is unrecognized.
		return taperpolicy.ModelModeOff
	}
}

func parseDisableDeliberationOverride(raw string) taperpolicy.ModelMode {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "0", "false", "off", "no":
		return taperpolicy.ModelModeActive
	case "1", "true", "on", "yes":
		return taperpolicy.ModelModeOff
	default:
		// Fail closed (disabled) on malformed NECTERE_TURNLOOP_DISABLE_DELIBERATION.
		return taperpolicy.ModelModeOff
	}
}

// CogitoConfigFromParams resolves effective Cogito settings from params with
// explicit environment variable overrides via getenv taking precedence.
func CogitoConfigFromParams(params taperpolicy.Params, getenv func(string) string) CogitoConfig {
	if getenv == nil {
		getenv = os.Getenv
	}
	cfg := CogitoConfig{
		DeliberationMode:     params.DeliberationMode,
		StarterMemoriaMode:   params.StarterMemoriaMode,
		ReworkV2Mode:         params.ReworkV2Mode,
		EvidenceCriticMode:   params.EvidenceCriticMode,
		TrustPubkeyHex:       strings.ToLower(strings.TrimSpace(params.CogitoTrustPubkeyHex)),
		TrustKeyID:           strings.TrimSpace(params.CogitoTrustKeyID),
		OverlayPinSHA256:     strings.ToLower(strings.TrimSpace(params.CogitoOverlayPinSHA256)),
		StarterPriorWeight:   params.StarterPriorWeight,
		ReworkV2ChecklistBps: params.ReworkV2ChecklistBps,
		ReworkV2EffortBps:    params.ReworkV2EffortBps,
		CriticCheckBps:       params.CriticCheckBps,
		MaxDeliberationDepth: params.MaxDeliberationDepth,
	}
	if raw := strings.TrimSpace(getenv(EnvTurnloopDisableDeliberation)); raw != "" {
		cfg.DeliberationMode = parseDisableDeliberationOverride(raw)
	}
	if raw := strings.TrimSpace(getenv(EnvStarterMemoria)); raw != "" {
		cfg.StarterMemoriaMode = parseCogitoModeOverride(raw)
	}
	if raw := strings.TrimSpace(getenv(EnvReworkV2Mode)); raw != "" {
		cfg.ReworkV2Mode = parseCogitoModeOverride(raw)
	}
	if raw := strings.TrimSpace(getenv(EnvEvidenceCriticMode)); raw != "" {
		cfg.EvidenceCriticMode = parseCogitoModeOverride(raw)
	}
	// Preserve malformed non-empty trust anchors verbatim (never silently
	// clearing to empty) so Validate() and CogitoTrustAnchors() fail closed.
	if raw := strings.TrimSpace(getenv(EnvCogitoTrustPubkey)); raw != "" {
		cfg.TrustPubkeyHex = strings.ToLower(raw)
	}
	if raw := strings.TrimSpace(getenv(EnvCogitoTrustKeyID)); raw != "" {
		cfg.TrustKeyID = raw
	}
	if raw := strings.TrimSpace(getenv(EnvCogitoOverlayPinSHA256)); raw != "" {
		cfg.OverlayPinSHA256 = strings.ToLower(raw)
	}
	return cfg
}

// CogitoConfigWithGetenv resolves the live catalog's "default" taper profile
// with explicit environment variable overrides applied via getenv.
func CogitoConfigWithGetenv(getenv func(string) string) CogitoConfig {
	return cogitoConfigFromCatalog(modeltaper.Active(), modeltaper.Err(), getenv)
}

// ActiveCogitoConfig returns the live, hot-reloadable Cogito configuration
// backed by modeltaper.Active().ParamsFor("default") and process env overrides.
func ActiveCogitoConfig() CogitoConfig {
	return CogitoConfigWithGetenv(os.Getenv)
}

// LoadCogitoConfig returns the live CogitoConfig after checking startup catalog
// load health and validating all bounds and trust-anchor encodings fail-closed.
func LoadCogitoConfig() (CogitoConfig, error) {
	return loadCogitoConfigFromCatalog(modeltaper.Active(), modeltaper.Err(), os.Getenv)
}

// Validate verifies all Cogito mode, threshold, and trust-anchor bounds using
// the canonical Fari policy validator.
func (c CogitoConfig) Validate() error {
	p := taperpolicy.DefaultParams()
	p.DeliberationMode = c.DeliberationMode
	p.StarterMemoriaMode = c.StarterMemoriaMode
	p.ReworkV2Mode = c.ReworkV2Mode
	p.EvidenceCriticMode = c.EvidenceCriticMode
	p.StarterPriorWeight = c.StarterPriorWeight
	p.ReworkV2ChecklistBps = c.ReworkV2ChecklistBps
	p.ReworkV2EffortBps = c.ReworkV2EffortBps
	p.CriticCheckBps = c.CriticCheckBps
	p.MaxDeliberationDepth = c.MaxDeliberationDepth
	p.CogitoTrustPubkeyHex = c.TrustPubkeyHex
	p.CogitoTrustKeyID = c.TrustKeyID
	p.CogitoOverlayPinSHA256 = c.OverlayPinSHA256
	return p.Validate()
}

// CogitoDeliberationMode returns the effective adaptive deliberation mode
// (Fari deliberation_mode overridden by NECTERE_TURNLOOP_DISABLE_DELIBERATION).
func CogitoDeliberationMode() taperpolicy.ModelMode {
	return ActiveCogitoConfig().DeliberationMode
}

// CogitoStarterMemoriaMode returns the effective Starter Memoria mode
// (Fari starter_memoria_mode overridden by NECTERE_STARTER_MEMORIA).
func CogitoStarterMemoriaMode() taperpolicy.ModelMode {
	return ActiveCogitoConfig().StarterMemoriaMode
}

// CogitoReworkV2Mode returns the effective Rework Predictor v2 mode
// (Fari rework_v2_mode overridden by NECTERE_REWORK_V2_MODE).
func CogitoReworkV2Mode() taperpolicy.ModelMode {
	return ActiveCogitoConfig().ReworkV2Mode
}

// CogitoEvidenceCriticMode returns the effective Evidence Critic mode
// (Fari evidence_critic_mode overridden by NECTERE_EVIDENCE_CRITIC_MODE).
func CogitoEvidenceCriticMode() taperpolicy.ModelMode {
	return ActiveCogitoConfig().EvidenceCriticMode
}

// CogitoStarterPriorWeight returns the bounded starter prior weight [1..24].
func CogitoStarterPriorWeight() int {
	return ActiveCogitoConfig().StarterPriorWeight
}

// CogitoReworkV2ChecklistBps returns the bounded checklist gate basis points [500..9000].
func CogitoReworkV2ChecklistBps() int {
	return ActiveCogitoConfig().ReworkV2ChecklistBps
}

// CogitoReworkV2EffortBps returns the bounded effort boost basis points [1000..9500].
func CogitoReworkV2EffortBps() int {
	return ActiveCogitoConfig().ReworkV2EffortBps
}

// CogitoCriticCheckBps returns the bounded evidence critic basis points [500..9000].
func CogitoCriticCheckBps() int {
	return ActiveCogitoConfig().CriticCheckBps
}

// CogitoMaxDeliberationDepth returns the bounded deliberation depth limit [1..2].
func CogitoMaxDeliberationDepth() int {
	return ActiveCogitoConfig().MaxDeliberationDepth
}

// CogitoTrustPubkeyHex returns the normalized optional 64-hex Ed25519 trust
// public key pin from env NECTERE_COGITO_TRUST_PUBKEY or Fari config.
func CogitoTrustPubkeyHex() string {
	return ActiveCogitoConfig().TrustPubkeyHex
}

// CogitoTrustKeyID returns the optional trust key identifier slug from env
// NECTERE_COGITO_TRUST_KEY_ID or Fari config.
func CogitoTrustKeyID() string {
	return ActiveCogitoConfig().TrustKeyID
}

// CogitoOverlayPinSHA256 returns the normalized optional 64-hex SHA-256 overlay
// payload pin from env NECTERE_COGITO_OVERLAY_PIN_SHA256 or Fari config.
func CogitoOverlayPinSHA256() string {
	return ActiveCogitoConfig().OverlayPinSHA256
}

// CogitoTrustAnchors returns validated trust-anchor values (pubkeyHex, keyID,
// pinSHA256) or fails closed if the taper catalog failed to load or any
// configured anchor is malformed.
func CogitoTrustAnchors() (pubkeyHex, keyID, pinSHA256 string, err error) {
	return cogitoTrustAnchorsFromCatalog(modeltaper.Active(), modeltaper.Err(), os.Getenv)
}
