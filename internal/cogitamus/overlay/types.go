package overlay

import (
	"crypto/ed25519"
	"encoding/json"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/critic"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

const (
	// SchemaVersion identifies the wire format for portable signed Cogito
	// weight overlays.
	SchemaVersion = "nectere/cogito-overlay/v1"

	// SignatureDomain domain-separates Ed25519 signatures for overlay bundles.
	SignatureDomain = "nectere/cogito-overlay/sig/v1\x00"

	// HistoryEntryDomain domain-separates hash-chained rollback ledger entries.
	HistoryEntryDomain = "nectere/cogito-overlay/history/v1\x00"

	// SourceEmbeddedPinned identifies the compiled-in public Cogito baselines.
	SourceEmbeddedPinned = "embedded-pinned"

	// SourceSignedLocalOverlay identifies a locally trained Ed25519-signed overlay.
	SourceSignedLocalOverlay = "signed-local-overlay"

	// SourcePinnedLocalOverlay identifies an unsigned local overlay trusted by
	// an independently configured SHA-256 digest pin.
	SourcePinnedLocalOverlay = "pinned-local-overlay"

	// VerdictAdmit and VerdictFallback match the compiled cogito_overlay_gate rulings.
	VerdictAdmit    = "admit_overlay"
	VerdictFallback = "fallback_builtin"

	// DefaultEnvOverride selects DefaultPath() override and kill-switch ("builtin").
	EnvOverlayPath = "NECTERE_COGITO_OVERLAY"
	// EnvModelTapers is inspected only to locate sibling cogitos/bundle.json when
	// NECTERE_COGITO_OVERLAY is unset.
	EnvModelTapers = "NECTERE_MODEL_TAPERS"

	// MaxBundleBytes bounds untrusted overlay JSON files read from disk.
	MaxBundleBytes = 4 << 20
)

// Payload carries the domain-specific Cogito weights and environment binding
// covered by PayloadSHA256 and SignatureEd25519.
type Payload struct {
	// Pointer-containing fields first for compact GC pointer bitmaps.
	SchemaVersion  string                        `json:"schema_version"`
	BundleVersion  string                        `json:"bundle_version"`
	Source         string                        `json:"source"`
	KeyID          string                        `json:"key_id,omitempty"`
	CompatEnv      startermemoria.CompatEnv      `json:"compat_env"`
	StarterMemoria *startermemoria.StarterBundle `json:"starter_memoria,omitempty"`
	ReworkV2       *rework.ModelV2               `json:"rework_v2,omitempty"`
	EvidenceCritic *critic.PanelWeights          `json:"evidence_critic,omitempty"`

	// Scalar fields.
	CreatedAtUnix int64 `json:"created_at_unix"`
	ExpiresAtUnix int64 `json:"expires_at_unix,omitempty"`
}

// Bundle wraps a Payload with its canonical lowercase hex SHA-256 digest and
// optional base64-encoded Ed25519 signature.
type Bundle struct {
	Payload
	PayloadSHA256    string `json:"payload_sha256"`
	SignatureEd25519 string `json:"signature_ed25519,omitempty"`
}

// TrustAnchor defines independent cryptographic roots of trust used by
// ParseAndVerify and Reload. An empty TrustAnchor fails closed on untrusted
// external overlays and falls back cleanly to embedded public baselines.
type TrustAnchor struct {
	// Pointer-containing fields first.
	PinnedDigests     []string
	ModelPins         map[string]string
	TrustedPublicKeys []ed25519.PublicKey
	TrustedKeys       map[string]ed25519.PublicKey
	Env               startermemoria.CompatEnv

	// Scalar fields.
	NowUnix      int64
	MaxAge       time.Duration
	ForceBuiltin bool
}

// F32ManifestEntry pins a single .f32 model artifact inside a runtime model
// directory manifest.
type F32ManifestEntry struct {
	Name    string `json:"name"`
	SHA256  string `json:"sha256"`
	Version string `json:"version,omitempty"`
	Bytes   int64  `json:"bytes"`
}

// F32ManifestPayload holds the canonical signed payload for a runtime .f32
// model directory manifest (`manifest.json`).
type F32ManifestPayload struct {
	SchemaVersion string                   `json:"schema_version"`
	Source        string                   `json:"source"`
	KeyID         string                   `json:"key_id,omitempty"`
	CompatEnv     startermemoria.CompatEnv `json:"compat_env"`
	Models        []F32ManifestEntry       `json:"models"`
	CreatedAtUnix int64                    `json:"created_at_unix"`
	ExpiresAtUnix int64                    `json:"expires_at_unix,omitempty"`
}

// F32Manifest wraps an F32ManifestPayload with its canonical lowercase hex
// SHA-256 digest and optional base64-encoded Ed25519 signature.
type F32Manifest struct {
	F32ManifestPayload
	PayloadSHA256    string `json:"payload_sha256"`
	SignatureEd25519 string `json:"signature_ed25519,omitempty"`
}

// F32LoadStatus reports redacted provenance telemetry for a runtime .f32 model
// slot. It strictly omits filesystem paths and secret key material.
type F32LoadStatus struct {
	ModelName      string `json:"model_name"`
	Source         string `json:"source"`
	SHA256         string `json:"sha256,omitempty"`
	KeyID          string `json:"key_id,omitempty"`
	ManifestSHA256 string `json:"manifest_sha256,omitempty"`
	FallbackReason string `json:"fallback_reason,omitempty"`
	ExpiresAtUnix  int64  `json:"expires_at_unix,omitempty"`
	UsingOverride  bool   `json:"using_override"`
	Signed         bool   `json:"signed"`
	Verified       bool   `json:"verified"`
}

// VerifyOption configures a TrustAnchor for ParseAndVerify / Reload.
type VerifyOption func(*TrustAnchor)

// Status exposes non-sensitive telemetry about the active Cogito weight set.
// It strictly omits filesystem paths, OS error strings containing paths, and
// raw cryptographic key material.
type Status struct {
	// Pointer-containing fields first.
	Source            string `json:"source"`
	BundleVersion     string `json:"bundle_version,omitempty"`
	KeyID             string `json:"key_id,omitempty"`
	BundleSHA256      string `json:"bundle_sha256,omitempty"`
	PayloadSHA256     string `json:"payload_sha256,omitempty"`
	PolicySHA256      string `json:"policy_sha256"`
	FallbackReason    string `json:"fallback_reason,omitempty"`
	LastErrorRedacted string `json:"last_error_redacted,omitempty"`

	// Scalar fields.
	LoadedAtUnix      int64 `json:"loaded_at_unix,omitempty"`
	ExpiresAtUnix     int64 `json:"expires_at_unix,omitempty"`
	HistoryEntries    int   `json:"history_entries"`
	UsingOverlay      bool  `json:"using_overlay"`
	Signed            bool  `json:"signed"`
	Verified          bool  `json:"verified"`
	HasStarterMemoria bool  `json:"has_starter_memoria"`
	HasReworkV2       bool  `json:"has_rework_v2"`
	HasEvidenceCritic bool  `json:"has_evidence_critic"`
}

// Catalog holds an immutable resolved set of Cogito weights (either from a
// verified overlay merged with embedded fallbacks for omitted slots, or pure
// embedded public baselines) along with redacted provenance status.
type Catalog struct {
	// Pointer-containing fields first.
	starterMemoria *startermemoria.StarterBundle
	starterTrust   startermemoria.TrustAnchor
	reworkV2       rework.ModelV2
	evidenceCritic critic.PanelWeights
	status         Status

	// Scalar fields.
	explicitLoadUnix int64
	wallLoadUnix     int64
	hasExplicitClock bool
}

// SnapshotEntry records one immutable step in the hash-chained overlay history
// log (`overlay-history.jsonl`). Entries omit absolute local paths where needed
// beyond the relative snapshot filename.
type SnapshotEntry struct {
	// Pointer-containing fields first.
	ChangedIDs   []string `json:"changed_ids,omitempty"`
	Kind         string   `json:"kind"`
	Actor        string   `json:"actor,omitempty"`
	Reason       string   `json:"reason,omitempty"`
	SnapshotFile string   `json:"snapshot_file,omitempty"`
	BundleSHA256 string   `json:"bundle_sha256"`
	PrevSHA256   string   `json:"prev_sha256"`
	EntrySHA256  string   `json:"entry_sha256"`

	// Scalar fields.
	Seq           uint64 `json:"seq"`
	RollbackToSeq uint64 `json:"rollback_to_seq,omitempty"`
	AppliedAtNs   int64  `json:"applied_at_ns"`
}

func cloneStarterBundle(src *startermemoria.StarterBundle) (*startermemoria.StarterBundle, error) {
	if src == nil {
		return nil, nil
	}
	raw, err := json.Marshal(src)
	if err != nil {
		return nil, err
	}
	var out startermemoria.StarterBundle
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return &out, nil
}
