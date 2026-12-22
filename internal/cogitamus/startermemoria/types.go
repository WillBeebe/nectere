// Package startermemoria provides verified, replaceable, self-pinned
// per-specialist starter priors and fail-closed local-first blending.
package startermemoria

import (
	"crypto/ed25519"
	"time"
)

const (
	// SchemaVersion identifies the canonical StarterBundle wire schema.
	SchemaVersion = "nectere/starter-memoria/v1"

	// SignatureDomain domain-separates Ed25519 signatures over starter bundles.
	SignatureDomain = "nectere/starter-memoria/sig/v1"

	// DefaultPriorWeight is the default bounded starter pseudo-count weight w.
	DefaultPriorWeight = 12.0
	// MinPriorWeight is the lower bound for bounded starter weight w.
	MinPriorWeight = 1.0
	// MaxPriorWeight is the upper bound for bounded starter weight w.
	MaxPriorWeight = 24.0

	// DefaultMaxAge is the maximum acceptable starter bundle age before failing
	// closed as expired_or_stale when MaxAge > 0.
	DefaultMaxAge = 90 * 24 * time.Hour

	// TieEpsilon defines the top-2 posterior gap below which a prediction is
	// considered tied and fails closed with tied_posterior.
	TieEpsilon = 1e-9

	// Matrix dimensions for the four supported specialists.
	DurationContexts        = 9
	DurationClasses         = 3
	ReworkRiskContexts      = 12
	ReworkRiskClasses       = 2
	EligibilityWakeContexts = 8
	EligibilityWakeClasses  = 2
	TaperCacheContexts      = 16
	TaperCacheClasses       = 2
)

// SpecialistID names one of the four specialist starter priors in StarterBundle.
type SpecialistID string

const (
	SpecialistDuration        SpecialistID = "duration"
	SpecialistReworkRisk      SpecialistID = "rework_risk"
	SpecialistEligibilityWake SpecialistID = "eligibility_wake"
	SpecialistTaperCache      SpecialistID = "taper_cache"
)

// AbstainReason names the fail-closed Fari gate reason when starter advice is suppressed.
type AbstainReason string

const (
	AbstainNone            AbstainReason = ""
	AbstainDigestMismatch  AbstainReason = "digest_mismatch"
	AbstainSchemaMismatch  AbstainReason = "schema_mismatch"
	AbstainEnvMismatch     AbstainReason = "env_mismatch"
	AbstainExpiredOrStale  AbstainReason = "expired_or_stale"
	AbstainTiedPosterior   AbstainReason = "tied_posterior"
	AbstainUntrustedSource AbstainReason = "untrusted_source"
)

// AdvisoryMode mirrors the Fari starter_advisory_gate /advisory_mode output.
type AdvisoryMode string

const (
	ModeAbstain       AdvisoryMode = "abstain"
	ModeStarterActive AdvisoryMode = "starter_active"
	ModeShiftDamped   AdvisoryMode = "shift_damped"
	ModeLocalTakeover AdvisoryMode = "local_takeover"
)

// Trusted starter source provenance tags accepted by starter_advisory_gate.
const (
	SourceEmbeddedPinned   = "embedded-pinned"
	SourceSignedLocal      = "signed-local"
	SourceVerifiedArtifact = "verified-artifact"
)

// CompatEnv binds a StarterBundle to its compatible runtime feature and protocol environment.
type CompatEnv struct {
	ProtocolFamily string `json:"protocol_family"`
	FeatureSpace   string `json:"feature_space"`
	OSArch         string `json:"os_arch"`
	WorkspaceMode  string `json:"workspace_mode"`
}

// DefaultCompatEnv returns the standard portable compatibility environment for v1 bundles.
func DefaultCompatEnv() CompatEnv {
	return CompatEnv{
		ProtocolFamily: "nectere-nexum-v2",
		FeatureSpace:   "v1-context-grid",
		OSArch:         "portable",
		WorkspaceMode:  "any",
	}
}

// Matches reports whether this bundle environment is compatible with target.
func (e CompatEnv) Matches(target CompatEnv) bool {
	if e.ProtocolFamily == "" || target.ProtocolFamily == "" || e.ProtocolFamily != target.ProtocolFamily {
		return false
	}
	if e.FeatureSpace == "" || target.FeatureSpace == "" || e.FeatureSpace != target.FeatureSpace {
		return false
	}
	if !compatDimMatch(e.OSArch, target.OSArch, "portable") {
		return false
	}
	if !compatDimMatch(e.WorkspaceMode, target.WorkspaceMode, "any") {
		return false
	}
	return true
}

func compatDimMatch(bundleVal, targetVal, wildcard string) bool {
	if bundleVal == "" || targetVal == "" {
		return false
	}
	if bundleVal == wildcard || bundleVal == "any" || targetVal == "any" || targetVal == wildcard {
		return true
	}
	return bundleVal == targetVal
}

// StarterPayload holds the canonical signed body of a per-specialist starter bundle.
type StarterPayload struct {
	SchemaVersion   string         `json:"schema_version"`
	BundleVersion   string         `json:"bundle_version"`
	Source          string         `json:"source"`
	CompatEnv       CompatEnv      `json:"compat_env"`
	CreatedAtUnix   int64          `json:"created_at_unix"`
	ExpiresAtUnix   int64          `json:"expires_at_unix"`
	Duration        [9][3]float64  `json:"duration"`
	ReworkRisk      [12][2]float64 `json:"rework_risk"`
	EligibilityWake [8][2]float64  `json:"eligibility_wake"`
	TaperCache      [16][2]float64 `json:"taper_cache"`
}

// StarterBundle wraps StarterPayload with a self-pinned SHA-256 hex digest of its
// canonical payload JSON and optional Ed25519 provenance signature fields.
type StarterBundle struct {
	StarterPayload
	BundleSHA256 string `json:"bundle_sha256"`
	SignerKeyID  string `json:"signer_key_id,omitempty"`
	Signature    string `json:"signature,omitempty"`
}

// TrustAnchor provides independent cryptographic roots of trust (pinned SHA-256 digests
// and/or trusted Ed25519 public keys) used to verify replacement StarterBundles.
// Self-declared Source labels or self-computed BundleSHA256 checksums alone never
// establish trust for replacements.
type TrustAnchor struct {
	// PinnedDigests lists independently trusted lowercase 64-hex SHA-256 digests
	// (canonical full-bundle SHA-256, or verified canonical payload SHA-256 for
	// unsigned pinned artifacts).
	PinnedDigests []string
	// TrustedKeys maps SignerKeyID to a trusted Ed25519 public key.
	TrustedKeys map[string]ed25519.PublicKey
	// TrustedPublicKeys lists trusted Ed25519 public keys matched directly when
	// verifying signed replacements (in addition to TrustedKeys).
	TrustedPublicKeys []ed25519.PublicKey
}

// BlendConfig configures trust roots, bounded weight, staleness ceiling, and shift-guard damping.
type BlendConfig struct {
	// Trust specifies independent pinned digests and/or Ed25519 public keys required
	// to accept non-embedded replacement bundles.
	Trust TrustAnchor
	// PriorWeight sets initial pseudo-count weight w in [1..24]. Zero defaults to 12.0.
	PriorWeight float64
	// MaxAge rejects bundles older than MaxAge relative to nowUnix. Zero uses DefaultMaxAge;
	// negative disables max-age staleness while still enforcing ExpiresAtUnix.
	MaxAge time.Duration
	// ShiftTVThreshold starts damping starter prior once TV exceeds this value (default 0.25).
	ShiftTVThreshold float64
	// ShiftKLThreshold starts damping starter prior once KL exceeds this value (default 0.15).
	ShiftKLThreshold float64
	// ShiftDecayRate controls exponential damping strength under regime shift (default 4.0).
	ShiftDecayRate float64
	// ShiftConfidenceHalfLife controls sample ramp n/(n+k) for shift detection (default 6.0).
	ShiftConfidenceHalfLife float64
	// TieEpsilon overrides top-2 posterior tie tolerance when > 0 (default TieEpsilon).
	TieEpsilon float64
}

// DefaultBlendConfig returns safe calibrated defaults for local-first starter blending.
func DefaultBlendConfig() BlendConfig {
	return BlendConfig{
		PriorWeight:             DefaultPriorWeight,
		MaxAge:                  DefaultMaxAge,
		ShiftTVThreshold:        0.25,
		ShiftKLThreshold:        0.15,
		ShiftDecayRate:          4.0,
		ShiftConfidenceHalfLife: 6.0,
		TieEpsilon:              TieEpsilon,
	}
}

// BlendResult describes the blended posterior, strict local evidence count,
// divergence diagnostics, and Fari gate status.
type BlendResult struct {
	Specialist SpecialistID
	ContextIdx int

	// LocalEvidenceCount is strictly derived from real local observations and is
	// NEVER inflated by PriorWeight or EffectivePriorWeight.
	LocalEvidenceCount int

	// RequestedPriorWeight is the clamped weight w in [1..24].
	RequestedPriorWeight float64
	// EffectivePriorWeight is the active starter pseudo-count mass after local takeover
	// decay and KL/TV shift-guard damping (0 when abstained).
	EffectivePriorWeight float64

	// LocalTakeoverDecay is w / (w + n_local) in (0, 1].
	LocalTakeoverDecay float64
	// ShiftGuardFactor is the KL/TV shift multiplier in [0, 1].
	ShiftGuardFactor float64
	// TotalVariation and KLDivergence measure local empirical divergence from starter prior.
	TotalVariation float64
	KLDivergence   float64

	// Probabilities holds the resulting blended distribution (or normalized local-only
	// fallback distribution when the starter gate abstains).
	Probabilities []float64
	// LocalOnlyProbabilities holds the pure local empirical distribution (empty if no local obs).
	LocalOnlyProbabilities []float64
	// StarterProbabilities holds the raw starter row if schema/context valid.
	StarterProbabilities []float64

	// PredictionIndex is the argmax class index, or -1 if Abstained (including tied_posterior).
	PredictionIndex int
	UsedStarter     bool
	Abstained       bool
	AbstainReason   AbstainReason
	AdvisoryMode    AdvisoryMode
}

// MeetsMinEvidence checks minLocal strictly against real LocalEvidenceCount,
// completely independent of any starter PriorWeight pseudo-counts.
func (r BlendResult) MeetsMinEvidence(minLocal int) bool {
	if minLocal <= 0 {
		return true
	}
	return r.LocalEvidenceCount >= minLocal
}
