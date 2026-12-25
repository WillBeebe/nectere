package overlay

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/critic"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/planf5"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

const (
	// maxFutureClockSkewSeconds bounds CreatedAtUnix against future timestamps.
	maxFutureClockSkewSeconds = 300
)

var (
	// ErrInvalidBundle indicates structural, digest, weight, or trailing-byte
	// corruption in an overlay bundle.
	ErrInvalidBundle = errors.New("overlay: invalid bundle")

	// ErrUntrustedBundle indicates missing, revoked, or non-matching provenance.
	ErrUntrustedBundle = errors.New("overlay: untrusted bundle")

	// ErrExpiredBundle indicates an expired or stale overlay bundle.
	ErrExpiredBundle = errors.New("overlay: expired bundle")

	// ErrIncompatibleEnv indicates a CompatEnv mismatch with the runtime.
	ErrIncompatibleEnv = errors.New("overlay: incompatible runtime environment")

	// ErrForcedBuiltin indicates embedded baselines were forced by policy.
	ErrForcedBuiltin = errors.New("overlay: forced builtin baseline")

	// ErrSymlinkRejected indicates a symlink was refused in an overlay path.
	ErrSymlinkRejected = errors.New("overlay: symlink refused")
)

// IsForcedBuiltin reports whether NECTERE_COGITO_OVERLAY is set to "builtin".
func IsForcedBuiltin() bool {
	return strings.EqualFold(strings.TrimSpace(os.Getenv(EnvOverlayPath)), "builtin")
}

// DefaultPath returns the operator Cogito overlay bundle path following:
//  1. NECTERE_COGITO_OVERLAY (returning "" when "builtin"; appending
//     "bundle.json" when pointing to a directory path)
//  2. Sibling cogitos/bundle.json alongside NECTERE_MODEL_TAPERS
//  3. ~/.config/nectere/cogitos/bundle.json
func DefaultPath() string {
	if raw := strings.TrimSpace(os.Getenv(EnvOverlayPath)); raw != "" {
		if strings.EqualFold(raw, "builtin") {
			return ""
		}
		return resolveBundleFilePath(raw)
	}
	if tapers := strings.TrimSpace(os.Getenv(EnvModelTapers)); tapers != "" && !strings.EqualFold(tapers, "builtin") {
		return siblingCogitoPath(tapers)
	}
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return ""
	}
	return filepath.Join(home, ".config", "nectere", "cogitos", "bundle.json")
}

func resolveBundleFilePath(raw string) string {
	clean := filepath.Clean(raw)
	if strings.HasSuffix(raw, string(os.PathSeparator)) || strings.HasSuffix(raw, "/") {
		return filepath.Join(clean, "bundle.json")
	}
	if info, err := os.Lstat(clean); err == nil && info.IsDir() {
		return filepath.Join(clean, "bundle.json")
	}
	if filepath.Ext(clean) == "" {
		return filepath.Join(clean, "bundle.json")
	}
	return clean
}

func siblingCogitoPath(tapersEnv string) string {
	clean := filepath.Clean(tapersEnv)
	isDir := strings.HasSuffix(tapersEnv, string(os.PathSeparator)) ||
		strings.HasSuffix(tapersEnv, "/") ||
		filepath.Ext(clean) == ""
	if !isDir {
		if info, err := os.Lstat(clean); err == nil && info.IsDir() {
			isDir = true
		}
	}
	if isDir {
		return filepath.Join(filepath.Dir(clean), "cogitos", "bundle.json")
	}
	parent := filepath.Dir(clean)
	switch strings.ToLower(filepath.Base(parent)) {
	case "tapers", "modeltapers", "model_tapers", "model-tapers":
		return filepath.Join(filepath.Dir(parent), "cogitos", "bundle.json")
	default:
		return filepath.Join(parent, "cogitos", "bundle.json")
	}
}

// WithTrustAnchor copies a complete TrustAnchor into ParseAndVerify / Reload.
func WithTrustAnchor(anchor TrustAnchor) VerifyOption {
	return func(dst *TrustAnchor) {
		if len(anchor.PinnedDigests) > 0 {
			dst.PinnedDigests = append([]string(nil), anchor.PinnedDigests...)
		}
		if len(anchor.ModelPins) > 0 {
			if dst.ModelPins == nil {
				dst.ModelPins = make(map[string]string, len(anchor.ModelPins))
			}
			for name, sum := range anchor.ModelPins {
				normName := strings.TrimSpace(name)
				normSum := strings.ToLower(strings.TrimSpace(sum))
				if normName != "" && normSum != "" {
					dst.ModelPins[normName] = normSum
				}
			}
		}
		if len(anchor.TrustedPublicKeys) > 0 {
			for _, pk := range anchor.TrustedPublicKeys {
				if len(pk) > 0 {
					cp := make(ed25519.PublicKey, len(pk))
					copy(cp, pk)
					dst.TrustedPublicKeys = append(dst.TrustedPublicKeys, cp)
				}
			}
		}
		if len(anchor.TrustedKeys) > 0 {
			if dst.TrustedKeys == nil {
				dst.TrustedKeys = make(map[string]ed25519.PublicKey, len(anchor.TrustedKeys))
			}
			for k, pk := range anchor.TrustedKeys {
				if len(pk) > 0 {
					cp := make(ed25519.PublicKey, len(pk))
					copy(cp, pk)
					dst.TrustedKeys[k] = cp
				}
			}
		}
		if anchor.Env != (startermemoria.CompatEnv{}) {
			dst.Env = anchor.Env
		}
		if anchor.NowUnix > 0 {
			dst.NowUnix = anchor.NowUnix
		}
		if anchor.MaxAge > 0 {
			dst.MaxAge = anchor.MaxAge
		}
		if anchor.ForceBuiltin {
			dst.ForceBuiltin = true
		}
	}
}

// WithPinnedDigest trusts an external bundle matching the given 64-hex SHA-256.
func WithPinnedDigest(sha256Hex string) VerifyOption {
	return func(dst *TrustAnchor) {
		norm := strings.ToLower(strings.TrimSpace(sha256Hex))
		if norm != "" {
			dst.PinnedDigests = append(dst.PinnedDigests, norm)
		}
	}
}

// WithModelPin pins a specific runtime .f32 model filename (e.g.,
// "difficulty_v1.f32") to an expected 64-hex SHA-256 digest.
func WithModelPin(modelName, sha256Hex string) VerifyOption {
	return func(dst *TrustAnchor) {
		normName := strings.TrimSpace(modelName)
		normSum := strings.ToLower(strings.TrimSpace(sha256Hex))
		if normName == "" || normSum == "" {
			return
		}
		if dst.ModelPins == nil {
			dst.ModelPins = make(map[string]string)
		}
		dst.ModelPins[normName] = normSum
	}
}

// WithTrustedKey binds a trusted Ed25519 public key to a signer key ID.
func WithTrustedKey(keyID string, pub ed25519.PublicKey) VerifyOption {
	return func(dst *TrustAnchor) {
		if strings.TrimSpace(keyID) == "" || len(pub) != ed25519.PublicKeySize {
			return
		}
		if dst.TrustedKeys == nil {
			dst.TrustedKeys = make(map[string]ed25519.PublicKey)
		}
		cp := make(ed25519.PublicKey, len(pub))
		copy(cp, pub)
		dst.TrustedKeys[keyID] = cp
	}
}

// WithTrustedPublicKey trusts any signed bundle matching the given Ed25519 key.
func WithTrustedPublicKey(pub ed25519.PublicKey) VerifyOption {
	return func(dst *TrustAnchor) {
		if len(pub) != ed25519.PublicKeySize {
			return
		}
		cp := make(ed25519.PublicKey, len(pub))
		copy(cp, pub)
		dst.TrustedPublicKeys = append(dst.TrustedPublicKeys, cp)
	}
}

// WithTrustedKeyHex decodes a hex-encoded Ed25519 public key into TrustedKeys or
// TrustedPublicKeys (when keyID is empty).
func WithTrustedKeyHex(keyID, pubHex string) VerifyOption {
	return func(dst *TrustAnchor) {
		raw, err := hex.DecodeString(strings.TrimSpace(pubHex))
		if err != nil || len(raw) != ed25519.PublicKeySize {
			return
		}
		pub := ed25519.PublicKey(raw)
		if strings.TrimSpace(keyID) == "" {
			WithTrustedPublicKey(pub)(dst)
			return
		}
		WithTrustedKey(keyID, pub)(dst)
	}
}

// WithCompatEnv overrides the runtime CompatEnv checked against incoming bundles.
func WithCompatEnv(env startermemoria.CompatEnv) VerifyOption {
	return func(dst *TrustAnchor) {
		dst.Env = env
	}
}

// WithNowUnix injects a deterministic timestamp for expiry verification.
func WithNowUnix(nowUnix int64) VerifyOption {
	return func(dst *TrustAnchor) {
		dst.NowUnix = nowUnix
	}
}

// WithMaxAge enforces a maximum bundle age from CreatedAtUnix.
func WithMaxAge(d time.Duration) VerifyOption {
	return func(dst *TrustAnchor) {
		dst.MaxAge = d
	}
}

// WithForceBuiltin forces fallback to embedded public Cogito baselines.
func WithForceBuiltin(force bool) VerifyOption {
	return func(dst *TrustAnchor) {
		dst.ForceBuiltin = force
	}
}

// ValidIdentifierSlug checks that s is a clean slug identifier matching
// T1's key-id policy (`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,95}$` with no `..`),
// preventing filesystem paths or control characters from entering Status.
func ValidIdentifierSlug(s string) bool {
	if len(s) > 128 || !utf8.ValidString(s) {
		return false
	}
	return planf5.ValidIdentifierSlug(s)
}

// TrustAnchor field tracking: resolveTrustAnchor sets NowUnix using currentNowUnix().
func resolveTrustAnchor(opts ...VerifyOption) (TrustAnchor, bool) {
	var anchor TrustAnchor
	for _, opt := range opts {
		if opt != nil {
			opt(&anchor)
		}
	}
	explicitNow := anchor.NowUnix > 0
	if !explicitNow {
		anchor.NowUnix = currentNowUnix()
	}
	if anchor.Env == (startermemoria.CompatEnv{}) {
		anchor.Env = startermemoria.DefaultCompatEnv()
	}
	return anchor, explicitNow
}

// CanonicalPayloadBytes returns deterministic JSON bytes for b.Payload without
// applying weight-bound validation so digest verification can run independently
// of weight-bound checks in cogito_overlay_gate.
func (b *Bundle) CanonicalPayloadBytes() ([]byte, error) {
	if b == nil {
		return nil, fmt.Errorf("%w: nil bundle", ErrInvalidBundle)
	}
	return json.Marshal(b.Payload)
}

// ComputePayloadSHA256 returns the lowercase hex SHA-256 of CanonicalPayloadBytes.
func (b *Bundle) ComputePayloadSHA256() (string, error) {
	raw, err := b.CanonicalPayloadBytes()
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// SigningBytes returns the domain-separated payload bytes signed by Ed25519.
func (b *Bundle) SigningBytes() ([]byte, error) {
	payloadRaw, err := b.CanonicalPayloadBytes()
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, len(SignatureDomain)+len(payloadRaw))
	out = append(out, SignatureDomain...)
	out = append(out, payloadRaw...)
	return out, nil
}

// CanonicalBytes returns deterministic JSON bytes for the full Bundle.
func (b *Bundle) CanonicalBytes() ([]byte, error) {
	if b == nil {
		return nil, fmt.Errorf("%w: nil bundle", ErrInvalidBundle)
	}
	return json.Marshal(b)
}

// CanonicalBundleSHA256 returns the lowercase hex SHA-256 of CanonicalBytes.
func (b *Bundle) CanonicalBundleSHA256() (string, error) {
	raw, err := b.CanonicalBytes()
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// SetDigest validates schema/weights and populates PayloadSHA256.
func (b *Bundle) SetDigest() error {
	if err := b.ValidateSchema(); err != nil {
		return err
	}
	if err := b.ValidateWeights(); err != nil {
		return err
	}
	sum, err := b.ComputePayloadSHA256()
	if err != nil {
		return err
	}
	b.PayloadSHA256 = sum
	return nil
}

// SignBundle populates schema defaults if empty, validates weights/schema, sets
// PayloadSHA256, and attaches an Ed25519 signature bound to keyID.
func SignBundle(b *Bundle, priv ed25519.PrivateKey, keyID string) error {
	if b == nil {
		return fmt.Errorf("%w: nil bundle", ErrInvalidBundle)
	}
	if len(priv) != ed25519.PrivateKeySize {
		return fmt.Errorf("%w: invalid ed25519 private key length %d", ErrInvalidBundle, len(priv))
	}
	if strings.TrimSpace(keyID) != "" {
		b.KeyID = strings.TrimSpace(keyID)
	}
	if !ValidIdentifierSlug(b.KeyID) {
		return fmt.Errorf("%w: signer key_id must be a valid slug", ErrInvalidBundle)
	}
	if b.SchemaVersion == "" {
		b.SchemaVersion = SchemaVersion
	}
	if b.Source == SourceEmbeddedPinned {
		return fmt.Errorf("%w: cannot sign external bundle as %q", ErrInvalidBundle, SourceEmbeddedPinned)
	}
	if b.Source == "" || b.Source == SourcePinnedLocalOverlay {
		b.Source = SourceSignedLocalOverlay
	}
	if b.CreatedAtUnix == 0 {
		b.CreatedAtUnix = time.Now().Unix()
	}
	if b.CompatEnv == (startermemoria.CompatEnv{}) {
		b.CompatEnv = startermemoria.DefaultCompatEnv()
	}
	if err := b.SetDigest(); err != nil {
		return err
	}
	sigInput, err := b.SigningBytes()
	if err != nil {
		return err
	}
	sig := ed25519.Sign(priv, sigInput)
	b.SignatureEd25519 = base64.StdEncoding.EncodeToString(sig)
	return nil
}

// ValidateSchema validates required bundle metadata (excluding signature trust
// and runtime clock checks).
func (b *Bundle) ValidateSchema() error {
	if b == nil {
		return fmt.Errorf("%w: nil bundle", ErrInvalidBundle)
	}
	safe := func(s string, maxB int) string {
		if len(s) > maxB || !utf8.ValidString(s) {
			return "!"
		}
		return s
	}
	switch planf5.ValidateOverlayBundleSchema(
		safe(b.SchemaVersion, 64), safe(b.BundleVersion, 128), safe(b.KeyID, 128),
		safe(b.Source, 64), b.CreatedAtUnix, b.ExpiresAtUnix,
	) {
	case 1:
		return fmt.Errorf("%w: schema_version=%q want %q", ErrInvalidBundle, b.SchemaVersion, SchemaVersion)
	case 2:
		return fmt.Errorf("%w: invalid bundle_version slug", ErrInvalidBundle)
	case 3:
		return fmt.Errorf("%w: invalid key_id slug", ErrInvalidBundle)
	case 4:
		return fmt.Errorf("%w: signed overlay requires valid key_id slug", ErrInvalidBundle)
	case 5:
		return fmt.Errorf("%w: unsupported external source %q", ErrInvalidBundle, b.Source)
	case 6:
		return fmt.Errorf("%w: created_at_unix must be positive", ErrInvalidBundle)
	case 7:
		return fmt.Errorf("%w: expires_at_unix=%d precedes created_at_unix=%d", ErrInvalidBundle, b.ExpiresAtUnix, b.CreatedAtUnix)
	}
	return nil
}

// ValidateWeights checks every present Cogito payload section for structural
// validity, finite floats, and model bounds.
func (b *Bundle) ValidateWeights() error {
	if b == nil {
		return fmt.Errorf("%w: nil bundle", ErrInvalidBundle)
	}
	if b.StarterMemoria != nil {
		if err := b.StarterMemoria.ValidateSchema(); err != nil {
			return fmt.Errorf("%w: starter_memoria: %v", ErrInvalidBundle, err)
		}
		if !b.StarterMemoria.VerifyDigest() {
			return fmt.Errorf("%w: starter_memoria digest mismatch", ErrInvalidBundle)
		}
	}
	if b.ReworkV2 != nil {
		if err := rework.ValidateModelV2(*b.ReworkV2); err != nil {
			return fmt.Errorf("%w: rework_v2: %v", ErrInvalidBundle, err)
		}
	}
	if b.EvidenceCritic != nil {
		if err := critic.ValidatePanelWeights(*b.EvidenceCritic); err != nil {
			return fmt.Errorf("%w: evidence_critic: %v", ErrInvalidBundle, err)
		}
	}
	return nil
}

// VerifyDigest confirms PayloadSHA256 matches canonical Payload JSON bytes.
func (b *Bundle) VerifyDigest() bool {
	if b == nil || !isLowerHex64(b.PayloadSHA256) {
		return false
	}
	got, err := b.ComputePayloadSHA256()
	if err != nil {
		return false
	}
	return got == b.PayloadSHA256
}

// VerifySignature checks b.SignatureEd25519 against pub.
func (b *Bundle) VerifySignature(pub ed25519.PublicKey) bool {
	if b == nil || len(pub) != ed25519.PublicKeySize || strings.TrimSpace(b.KeyID) == "" {
		return false
	}
	sigRaw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(b.SignatureEd25519))
	if err != nil || len(sigRaw) != ed25519.SignatureSize {
		return false
	}
	sigInput, err := b.SigningBytes()
	if err != nil {
		return false
	}
	return ed25519.Verify(pub, sigInput, sigRaw)
}

func (b *Bundle) verifyProvenance(anchor TrustAnchor) bool {
	if b == nil {
		return false
	}
	if b.Source == SourceEmbeddedPinned {
		return false
	}
	hasSig := strings.TrimSpace(b.SignatureEd25519) != ""
	hasKeyID := strings.TrimSpace(b.KeyID) != ""
	if b.Source == SourceSignedLocalOverlay && (!hasSig || !hasKeyID) {
		return false
	}

	hasKeys := len(anchor.TrustedKeys) > 0 || len(anchor.TrustedPublicKeys) > 0
	hasPins := len(anchor.PinnedDigests) > 0
	if !hasKeys && !hasPins {
		return false
	}

	// Enforce configured SHA-256 pin(s) uniformly across BOTH signed and
	// unsigned bundles: either verified PayloadSHA256 or full CanonicalBundleSHA256.
	if hasPins {
		matchedPin := containsDigest(anchor.PinnedDigests, b.PayloadSHA256)
		if !matchedPin {
			if fullSHA, err := b.CanonicalBundleSHA256(); err == nil {
				matchedPin = containsDigest(anchor.PinnedDigests, fullSHA)
			}
		}
		if !matchedPin {
			return false
		}
	}

	if hasKeys {
		if !hasSig || !hasKeyID {
			return false
		}
		if pub, mapped := anchor.TrustedKeys[b.KeyID]; mapped {
			return b.VerifySignature(pub)
		}
		// Reject unknown KeyID if TrustedKeys was configured without fallback public keys.
		verifiedPub := false
		for _, pub := range anchor.TrustedPublicKeys {
			if b.VerifySignature(pub) {
				verifiedPub = true
				break
			}
		}
		return verifiedPub
	}

	// Pin-only trust on a signed bundle still requires well-formed Ed25519 signature encoding.
	if hasSig {
		sigRaw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(b.SignatureEd25519))
		if err != nil || len(sigRaw) != ed25519.SignatureSize {
			return false
		}
	}
	return true
}

func (b *Bundle) isNotExpired(anchor TrustAnchor) bool {
	if b == nil {
		return false
	}
	now := anchor.NowUnix
	if now <= 0 {
		now = time.Now().Unix()
	}
	if b.CreatedAtUnix > now+maxFutureClockSkewSeconds {
		return false
	}
	if b.ExpiresAtUnix > 0 && now >= b.ExpiresAtUnix {
		return false
	}
	if anchor.MaxAge > 0 && now-b.CreatedAtUnix > int64(anchor.MaxAge.Seconds()) {
		return false
	}
	if b.StarterMemoria != nil {
		maxAge := anchor.MaxAge
		if maxAge == 0 {
			maxAge = -1
		}
		if !b.StarterMemoria.IsFresh(now, maxAge) {
			return false
		}
	}
	return true
}

func (b *Bundle) envMatches(anchor TrustAnchor) bool {
	if b == nil || !b.CompatEnv.Matches(anchor.Env) {
		return false
	}
	if b.StarterMemoria != nil && !b.StarterMemoria.CompatEnv.Matches(anchor.Env) {
		return false
	}
	return true
}

// ParseStrict decodes raw JSON bytes into a Bundle while rejecting unknown
// fields, empty input, oversized payloads, and trailing bytes.
func ParseStrict(raw []byte) (*Bundle, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("%w: empty bundle", ErrInvalidBundle)
	}
	if len(raw) > MaxBundleBytes {
		return nil, fmt.Errorf("%w: bundle exceeds max %d bytes", ErrInvalidBundle, MaxBundleBytes)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var b Bundle
	if err := dec.Decode(&b); err != nil {
		return nil, fmt.Errorf("%w: malformed JSON", ErrInvalidBundle)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("%w: trailing bytes after JSON bundle", ErrInvalidBundle)
	}
	return &b, nil
}

// ParseAndVerify strictly parses raw JSON and gates admission through the
// compiled Fari 2 cogito_overlay_gate decision.
func ParseAndVerify(raw []byte, opts ...VerifyOption) (*Bundle, error) {
	anchor, _ := resolveTrustAnchor(opts...)
	if anchor.ForceBuiltin || IsForcedBuiltin() {
		_, err := evalGate(true, true, false, false, false, false, false, false, false)
		return nil, err
	}
	b, parseErr := ParseStrict(raw)
	if parseErr != nil {
		_, _ = evalGate(false, true, false, false, false, false, false, false, false)
		return nil, parseErr
	}
	gateErr, err := verifyParsedBundle(b, anchor, false)
	if err != nil {
		return nil, err
	}
	_ = gateErr
	return b, nil
}

func verifyParsedBundle(b *Bundle, anchor TrustAnchor, isSymlink bool) (string, error) {
	forced := anchor.ForceBuiltin || IsForcedBuiltin()
	schemaOK := b.ValidateSchema() == nil
	digestOK := b.VerifyDigest()
	provenanceOK := digestOK && b.verifyProvenance(anchor)
	notExpired := b.isNotExpired(anchor)
	envOK := b.envMatches(anchor)
	weightsValid := b.ValidateWeights() == nil

	res, err := EvalCogitoOverlayGate(EvalCogitoOverlayGateInput{
		ForcedBuiltin: forced,
		FilePresent:   true,
		IsSymlink:     isSymlink,
		SchemaOk:      schemaOK,
		DigestOk:      digestOK,
		ProvenanceOk:  provenanceOK,
		NotExpired:    notExpired,
		EnvOk:         envOK,
		WeightsValid:  weightsValid,
	})
	if err != nil {
		return "gate_error", fmt.Errorf("%w: %v", ErrInvalidBundle, err)
	}
	if res.Verdict == VerdictAdmit {
		return res.Basis, nil
	}
	switch res.Basis {
	case "forced_builtin":
		return res.Basis, ErrForcedBuiltin
	case "symlink_rejected":
		return res.Basis, ErrSymlinkRejected
	case "untrusted_provenance":
		return res.Basis, ErrUntrustedBundle
	case "expired":
		return res.Basis, ErrExpiredBundle
	case "env_mismatch":
		return res.Basis, ErrIncompatibleEnv
	default:
		return res.Basis, fmt.Errorf("%w: %s", ErrInvalidBundle, res.Basis)
	}
}

func evalGate(forced, present, symlink, schema, digest, prov, notExp, envOK, weights bool) (string, error) {
	res, err := EvalCogitoOverlayGate(EvalCogitoOverlayGateInput{
		ForcedBuiltin: forced,
		FilePresent:   present,
		IsSymlink:     symlink,
		SchemaOk:      schema,
		DigestOk:      digest,
		ProvenanceOk:  prov,
		NotExpired:    notExp,
		EnvOk:         envOK,
		WeightsValid:  weights,
	})
	if err != nil {
		return "gate_error", fmt.Errorf("%w: %v", ErrInvalidBundle, err)
	}
	switch res.Basis {
	case "forced_builtin":
		return res.Basis, ErrForcedBuiltin
	case "symlink_rejected":
		return res.Basis, ErrSymlinkRejected
	case "untrusted_provenance":
		return res.Basis, ErrUntrustedBundle
	case "expired":
		return res.Basis, ErrExpiredBundle
	case "env_mismatch":
		return res.Basis, ErrIncompatibleEnv
	default:
		return res.Basis, fmt.Errorf("%w: %s", ErrInvalidBundle, res.Basis)
	}
}

func containsDigest(pins []string, target string) bool {
	if !isLowerHex64(target) {
		return false
	}
	for _, p := range pins {
		if strings.ToLower(strings.TrimSpace(p)) == target {
			return true
		}
	}
	return false
}

func isLowerHex64(s string) bool {
	if len(s) != 64 || !utf8.ValidString(s) {
		return false
	}
	return planf5.IsLowerHex64(s)
}
