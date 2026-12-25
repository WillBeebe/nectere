package overlay

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

const (
	// EnvModelDir overrides the Layer 3 local runtime .f32 model directory
	// (default ~/.config/nectere/models). Setting it to "builtin" acts as an
	// immediate kill-switch forcing embedded weights.
	EnvModelDir = "NECTERE_MODEL_DIR"

	// EnvModelPins optionally configures comma-separated name=sha256 runtime
	// .f32 model pins (e.g. "difficulty_v1.f32=<64hex>,graph.f32=<64hex>").
	EnvModelPins = "NECTERE_MODEL_PINS"

	// EnvModelPinSHA256 optionally pins a single runtime .f32 model SHA-256
	// (or "builtin" kill-switch).
	EnvModelPinSHA256 = "NECTERE_MODEL_PIN_SHA256"

	envCogitoTrustPubkey   = "NECTERE_COGITO_TRUST_PUBKEY"
	envCogitoTrustKeyID    = "NECTERE_COGITO_TRUST_KEY_ID"
	envCogitoOverlayPinSHA = "NECTERE_COGITO_OVERLAY_PIN_SHA256"

	// F32ManifestSchemaVersion identifies the wire format for signed/pinned
	// runtime .f32 model directory manifests.
	F32ManifestSchemaVersion = "nectere/f32-manifest/v1"

	// F32ManifestSignatureDomain domain-separates Ed25519 signatures over
	// runtime .f32 model manifests.
	F32ManifestSignatureDomain = "nectere/f32-manifest/sig/v1\x00"

	// F32ManifestFileName is the canonical manifest filename inside ModelDir.
	F32ManifestFileName = "manifest.json"

	// MaxF32ModelBytes bounds untrusted external .f32 files read from disk.
	MaxF32ModelBytes = 16 << 20

	// MaxF32ManifestBytes bounds untrusted manifest.json files read from disk.
	MaxF32ManifestBytes = 1 << 20

	// MaxF32ManifestEntries caps the number of model entries in one manifest.
	MaxF32ManifestEntries = 64
)

// F32ReloaderFunc reloads one named runtime .f32 model slot using opts.
type F32ReloaderFunc func(opts ...VerifyOption) (F32LoadStatus, error)

var (
	f32ReloadMu     sync.RWMutex
	f32Reloaders    = make(map[string]F32ReloaderFunc)
	f32ReloadOrder  []string
	f32ReloadSerial sync.Mutex
)

// IsModelDirForcedBuiltin reports whether NECTERE_MODEL_DIR or
// NECTERE_MODEL_PIN_SHA256 is set to "builtin".
func IsModelDirForcedBuiltin() bool {
	if strings.EqualFold(strings.TrimSpace(os.Getenv(EnvModelDir)), "builtin") {
		return true
	}
	if strings.EqualFold(strings.TrimSpace(os.Getenv(EnvModelPinSHA256)), "builtin") {
		return true
	}
	return false
}

// DefaultModelDir resolves the Layer 3 local runtime .f32 model directory:
//  1. NECTERE_MODEL_DIR (returning "" when "builtin")
//  2. ~/.config/nectere/models
func DefaultModelDir() string {
	if raw := strings.TrimSpace(os.Getenv(EnvModelDir)); raw != "" {
		if strings.EqualFold(raw, "builtin") {
			return ""
		}
		return filepath.Clean(raw)
	}
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return ""
	}
	return filepath.Join(home, ".config", "nectere", "models")
}

// ValidModelFilename verifies name is a safe base .f32 filename without paths,
// traversal segments, or control characters.
func ValidModelFilename(name string) bool {
	if name == "" || len(name) > 128 || !utf8.ValidString(name) {
		return false
	}
	if strings.ContainsAny(name, `/\`) || filepath.Base(name) != name {
		return false
	}
	if !strings.HasSuffix(name, ".f32") {
		return false
	}
	stem := strings.TrimSuffix(name, ".f32")
	return ValidIdentifierSlug(stem)
}

// DefaultTrustOptionsFromEnv builds VerifyOptions from operator environment
// variables (NECTERE_COGITO_TRUST_PUBKEY, NECTERE_COGITO_TRUST_KEY_ID,
// NECTERE_COGITO_OVERLAY_PIN_SHA256, NECTERE_MODEL_PIN_SHA256, NECTERE_MODEL_PINS).
func DefaultTrustOptionsFromEnv() []VerifyOption {
	var opts []VerifyOption
	if IsModelDirForcedBuiltin() {
		opts = append(opts, WithForceBuiltin(true))
		return opts
	}
	if pubHex := strings.TrimSpace(os.Getenv(envCogitoTrustPubkey)); pubHex != "" {
		keyID := strings.TrimSpace(os.Getenv(envCogitoTrustKeyID))
		opts = append(opts, WithTrustedKeyHex(keyID, pubHex))
	}
	if pin := strings.TrimSpace(os.Getenv(envCogitoOverlayPinSHA)); pin != "" {
		if strings.EqualFold(pin, "builtin") {
			opts = append(opts, WithForceBuiltin(true))
		} else {
			opts = append(opts, WithPinnedDigest(pin))
		}
	}
	if pin := strings.TrimSpace(os.Getenv(EnvModelPinSHA256)); pin != "" {
		if strings.EqualFold(pin, "builtin") {
			opts = append(opts, WithForceBuiltin(true))
		} else {
			opts = append(opts, WithPinnedDigest(pin))
		}
	}
	if rawPins := strings.TrimSpace(os.Getenv(EnvModelPins)); rawPins != "" {
		for _, part := range strings.Split(rawPins, ",") {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			name, digest, ok := strings.Cut(part, "=")
			if !ok {
				continue
			}
			name = strings.TrimSpace(name)
			digest = strings.ToLower(strings.TrimSpace(digest))
			if ValidModelFilename(name) && digest != "" {
				opts = append(opts, WithModelPin(name, digest))
			}
		}
	}
	return opts
}

func cloneTrustAnchorForF32(src TrustAnchor, keepNow bool) TrustAnchor {
	out := TrustAnchor{
		Env:          src.Env,
		MaxAge:       src.MaxAge,
		ForceBuiltin: src.ForceBuiltin,
	}
	if keepNow {
		out.NowUnix = src.NowUnix
	}
	if len(src.PinnedDigests) > 0 {
		out.PinnedDigests = append([]string(nil), src.PinnedDigests...)
	}
	if len(src.ModelPins) > 0 {
		out.ModelPins = make(map[string]string, len(src.ModelPins))
		for k, v := range src.ModelPins {
			out.ModelPins[k] = v
		}
	}
	if len(src.TrustedPublicKeys) > 0 {
		out.TrustedPublicKeys = make([]ed25519.PublicKey, 0, len(src.TrustedPublicKeys))
		for _, pk := range src.TrustedPublicKeys {
			cp := make(ed25519.PublicKey, len(pk))
			copy(cp, pk)
			out.TrustedPublicKeys = append(out.TrustedPublicKeys, cp)
		}
	}
	if len(src.TrustedKeys) > 0 {
		out.TrustedKeys = make(map[string]ed25519.PublicKey, len(src.TrustedKeys))
		for k, pk := range src.TrustedKeys {
			cp := make(ed25519.PublicKey, len(pk))
			copy(cp, pk)
			out.TrustedKeys[k] = cp
		}
	}
	return out
}

func setActiveF32Anchor(anchor TrustAnchor) {
	cp := cloneTrustAnchorForF32(anchor, false)
	activeF32Anchor.Store(&cp)
}

func anchorHasTrustMaterial(a TrustAnchor) bool {
	return len(a.PinnedDigests) > 0 || len(a.ModelPins) > 0 || len(a.TrustedKeys) > 0 || len(a.TrustedPublicKeys) > 0
}

func mergeTrustAnchor(base *TrustAnchor, extra TrustAnchor) TrustAnchor {
	out := TrustAnchor{}
	if base != nil {
		out = cloneTrustAnchorForF32(*base, false)
	}
	if len(extra.PinnedDigests) > 0 {
		out.PinnedDigests = append(out.PinnedDigests, extra.PinnedDigests...)
	}
	if len(extra.ModelPins) > 0 {
		if out.ModelPins == nil {
			out.ModelPins = make(map[string]string, len(extra.ModelPins))
		}
		for k, v := range extra.ModelPins {
			out.ModelPins[k] = v
		}
	}
	if len(extra.TrustedPublicKeys) > 0 {
		out.TrustedPublicKeys = append(out.TrustedPublicKeys, extra.TrustedPublicKeys...)
	}
	if len(extra.TrustedKeys) > 0 {
		if out.TrustedKeys == nil {
			out.TrustedKeys = make(map[string]ed25519.PublicKey, len(extra.TrustedKeys))
		}
		for k, pk := range extra.TrustedKeys {
			out.TrustedKeys[k] = pk
		}
	}
	if extra.Env != (startermemoria.CompatEnv{}) {
		out.Env = extra.Env
	}
	if extra.MaxAge > 0 {
		out.MaxAge = extra.MaxAge
	}
	if extra.ForceBuiltin {
		out.ForceBuiltin = true
	}
	if extra.NowUnix > 0 {
		out.NowUnix = extra.NowUnix
	}
	return out
}

func resolveF32TrustAnchor(opts ...VerifyOption) TrustAnchor {
	if len(opts) > 0 {
		anchor, _ := resolveTrustAnchor(opts...)
		if IsModelDirForcedBuiltin() || IsForcedBuiltin() {
			anchor.ForceBuiltin = true
		}
		return anchor
	}
	saved := activeF32Anchor.Load()
	envOpts := DefaultTrustOptionsFromEnv()
	if len(envOpts) == 0 && saved != nil {
		out := cloneTrustAnchorForF32(*saved, false)
		if out.NowUnix <= 0 {
			out.NowUnix = currentNowUnix()
		}
		if out.Env == (startermemoria.CompatEnv{}) {
			out.Env = startermemoria.DefaultCompatEnv()
		}
		if IsModelDirForcedBuiltin() || IsForcedBuiltin() {
			out.ForceBuiltin = true
		}
		return out
	}
	envAnchor, _ := resolveTrustAnchor(envOpts...)
	merged := mergeTrustAnchor(saved, envAnchor)
	if saved != nil && saved.Env != (startermemoria.CompatEnv{}) {
		merged.Env = saved.Env
	}
	if merged.NowUnix <= 0 {
		merged.NowUnix = currentNowUnix()
	}
	if merged.Env == (startermemoria.CompatEnv{}) {
		merged.Env = startermemoria.DefaultCompatEnv()
	}
	if IsModelDirForcedBuiltin() || IsForcedBuiltin() {
		merged.ForceBuiltin = true
	}
	return merged
}

// CanonicalPayloadBytes returns deterministic JSON bytes for m.F32ManifestPayload.
func (m *F32Manifest) CanonicalPayloadBytes() ([]byte, error) {
	if m == nil {
		return nil, fmt.Errorf("%w: nil f32 manifest", ErrInvalidBundle)
	}
	return json.Marshal(m.F32ManifestPayload)
}

// ComputePayloadSHA256 returns the lowercase hex SHA-256 of CanonicalPayloadBytes.
func (m *F32Manifest) ComputePayloadSHA256() (string, error) {
	raw, err := m.CanonicalPayloadBytes()
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// SigningBytes returns the domain-separated payload bytes signed by Ed25519.
func (m *F32Manifest) SigningBytes() ([]byte, error) {
	payloadRaw, err := m.CanonicalPayloadBytes()
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, len(F32ManifestSignatureDomain)+len(payloadRaw))
	out = append(out, F32ManifestSignatureDomain...)
	out = append(out, payloadRaw...)
	return out, nil
}

// CanonicalBytes returns deterministic JSON bytes for the full F32Manifest.
func (m *F32Manifest) CanonicalBytes() ([]byte, error) {
	if m == nil {
		return nil, fmt.Errorf("%w: nil f32 manifest", ErrInvalidBundle)
	}
	return json.Marshal(m)
}

// CanonicalManifestSHA256 returns the lowercase hex SHA-256 of CanonicalBytes.
func (m *F32Manifest) CanonicalManifestSHA256() (string, error) {
	raw, err := m.CanonicalBytes()
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// SetDigest validates schema and populates PayloadSHA256.
func (m *F32Manifest) SetDigest() error {
	if err := m.ValidateSchema(); err != nil {
		return err
	}
	sum, err := m.ComputePayloadSHA256()
	if err != nil {
		return err
	}
	m.PayloadSHA256 = sum
	return nil
}

// SignF32Manifest populates schema defaults, validates entries, computes
// PayloadSHA256, and attaches an Ed25519 signature bound to keyID.
func SignF32Manifest(m *F32Manifest, priv ed25519.PrivateKey, keyID string) error {
	if m == nil {
		return fmt.Errorf("%w: nil f32 manifest", ErrInvalidBundle)
	}
	if len(priv) != ed25519.PrivateKeySize {
		return fmt.Errorf("%w: invalid ed25519 private key length %d", ErrInvalidBundle, len(priv))
	}
	if strings.TrimSpace(keyID) != "" {
		m.KeyID = strings.TrimSpace(keyID)
	}
	if !ValidIdentifierSlug(m.KeyID) {
		return fmt.Errorf("%w: signer key_id must be a valid slug", ErrInvalidBundle)
	}
	if m.SchemaVersion == "" {
		m.SchemaVersion = F32ManifestSchemaVersion
	}
	if m.Source == SourceEmbeddedPinned {
		return fmt.Errorf("%w: cannot sign external manifest as %q", ErrInvalidBundle, SourceEmbeddedPinned)
	}
	if m.Source == "" || m.Source == SourcePinnedLocalOverlay {
		m.Source = SourceSignedLocalOverlay
	}
	if m.CreatedAtUnix == 0 {
		m.CreatedAtUnix = currentNowUnix()
	}
	if m.CompatEnv == (startermemoria.CompatEnv{}) {
		m.CompatEnv = startermemoria.DefaultCompatEnv()
	}
	if err := m.SetDigest(); err != nil {
		return err
	}
	sigInput, err := m.SigningBytes()
	if err != nil {
		return err
	}
	sig := ed25519.Sign(priv, sigInput)
	m.SignatureEd25519 = base64.StdEncoding.EncodeToString(sig)
	return nil
}

// ValidateSchema validates required F32Manifest metadata and model entries.
func (m *F32Manifest) ValidateSchema() error {
	if m == nil {
		return fmt.Errorf("%w: nil f32 manifest", ErrInvalidBundle)
	}
	if m.SchemaVersion != F32ManifestSchemaVersion {
		return fmt.Errorf("%w: manifest schema_version=%q want %q", ErrInvalidBundle, m.SchemaVersion, F32ManifestSchemaVersion)
	}
	switch m.Source {
	case SourceSignedLocalOverlay:
		if !ValidIdentifierSlug(m.KeyID) {
			return fmt.Errorf("%w: signed f32 manifest requires valid key_id slug", ErrInvalidBundle)
		}
	case SourcePinnedLocalOverlay:
		if m.KeyID != "" && !ValidIdentifierSlug(m.KeyID) {
			return fmt.Errorf("%w: invalid key_id slug", ErrInvalidBundle)
		}
	default:
		return fmt.Errorf("%w: unsupported f32 manifest source %q", ErrInvalidBundle, m.Source)
	}
	if m.CreatedAtUnix <= 0 {
		return fmt.Errorf("%w: created_at_unix must be positive", ErrInvalidBundle)
	}
	if m.ExpiresAtUnix != 0 && m.ExpiresAtUnix <= m.CreatedAtUnix {
		return fmt.Errorf("%w: expires_at_unix=%d precedes created_at_unix=%d", ErrInvalidBundle, m.ExpiresAtUnix, m.CreatedAtUnix)
	}
	if len(m.Models) == 0 || len(m.Models) > MaxF32ManifestEntries {
		return fmt.Errorf("%w: manifest models count %d out of [1,%d]", ErrInvalidBundle, len(m.Models), MaxF32ManifestEntries)
	}
	seen := make(map[string]struct{}, len(m.Models))
	for _, e := range m.Models {
		if !ValidModelFilename(e.Name) {
			return fmt.Errorf("%w: invalid model filename %q", ErrInvalidBundle, e.Name)
		}
		if _, dup := seen[e.Name]; dup {
			return fmt.Errorf("%w: duplicate model entry %q", ErrInvalidBundle, e.Name)
		}
		seen[e.Name] = struct{}{}
		if !isLowerHex64(e.SHA256) {
			return fmt.Errorf("%w: invalid model sha256 for %s", ErrInvalidBundle, e.Name)
		}
		if e.Bytes <= 0 || e.Bytes > MaxF32ModelBytes {
			return fmt.Errorf("%w: invalid model byte size %d for %s", ErrInvalidBundle, e.Bytes, e.Name)
		}
		if e.Version != "" && !ValidIdentifierSlug(e.Version) {
			return fmt.Errorf("%w: invalid model version slug for %s", ErrInvalidBundle, e.Name)
		}
	}
	return nil
}

// Entry looks up modelName inside m.Models.
func (m *F32Manifest) Entry(modelName string) (F32ManifestEntry, bool) {
	if m == nil {
		return F32ManifestEntry{}, false
	}
	for _, e := range m.Models {
		if e.Name == modelName {
			return e, true
		}
	}
	return F32ManifestEntry{}, false
}

// VerifyDigest verifies PayloadSHA256 matches canonical F32ManifestPayload JSON bytes.
func (m *F32Manifest) VerifyDigest() bool {
	if m == nil || !isLowerHex64(m.PayloadSHA256) {
		return false
	}
	got, err := m.ComputePayloadSHA256()
	if err != nil {
		return false
	}
	return got == m.PayloadSHA256
}

// VerifySignature verifies SignatureEd25519 against pub.
func (m *F32Manifest) VerifySignature(pub ed25519.PublicKey) bool {
	if m == nil || len(pub) != ed25519.PublicKeySize || strings.TrimSpace(m.KeyID) == "" {
		return false
	}
	sigRaw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(m.SignatureEd25519))
	if err != nil || len(sigRaw) != ed25519.SignatureSize {
		return false
	}
	sigInput, err := m.SigningBytes()
	if err != nil {
		return false
	}
	return ed25519.Verify(pub, sigInput, sigRaw)
}

func (m *F32Manifest) isNotExpired(anchor TrustAnchor) bool {
	if m == nil {
		return false
	}
	now := anchor.NowUnix
	if now <= 0 {
		now = currentNowUnix()
	}
	if m.CreatedAtUnix > now+maxFutureClockSkewSeconds {
		return false
	}
	if m.ExpiresAtUnix > 0 && now >= m.ExpiresAtUnix {
		return false
	}
	if anchor.MaxAge > 0 && now-m.CreatedAtUnix > int64(anchor.MaxAge.Seconds()) {
		return false
	}
	return true
}

func (m *F32Manifest) verifyProvenance(anchor TrustAnchor, modelName, modelSHA string) bool {
	if m == nil || m.Source == SourceEmbeddedPinned {
		return false
	}
	hasSig := strings.TrimSpace(m.SignatureEd25519) != ""
	hasKeyID := strings.TrimSpace(m.KeyID) != ""
	if m.Source == SourceSignedLocalOverlay && (!hasSig || !hasKeyID) {
		return false
	}
	hasKeys := len(anchor.TrustedKeys) > 0 || len(anchor.TrustedPublicKeys) > 0
	hasPins := len(anchor.PinnedDigests) > 0
	modelPin, hasModelPin := anchor.ModelPins[modelName]
	if !hasKeys && !hasPins && !hasModelPin {
		return false
	}
	if hasModelPin {
		if strings.ToLower(strings.TrimSpace(modelPin)) != modelSHA {
			return false
		}
	}
	if hasPins {
		matchedPin := containsDigest(anchor.PinnedDigests, m.PayloadSHA256) ||
			containsDigest(anchor.PinnedDigests, modelSHA)
		if !matchedPin {
			if fullSHA, err := m.CanonicalManifestSHA256(); err == nil {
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
		if pub, mapped := anchor.TrustedKeys[m.KeyID]; mapped {
			return m.VerifySignature(pub)
		}
		if len(anchor.TrustedKeys) > 0 && len(anchor.TrustedPublicKeys) == 0 {
			return false
		}
		for _, pub := range anchor.TrustedPublicKeys {
			if m.VerifySignature(pub) {
				return true
			}
		}
		return false
	}
	if hasSig {
		sigRaw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(m.SignatureEd25519))
		if err != nil || len(sigRaw) != ed25519.SignatureSize {
			return false
		}
	}
	return true
}

// ParseStrictF32Manifest decodes raw JSON into F32Manifest while rejecting
// unknown fields, empty input, oversized payloads, and trailing bytes.
func ParseStrictF32Manifest(raw []byte) (*F32Manifest, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("%w: empty f32 manifest", ErrInvalidBundle)
	}
	if len(raw) > MaxF32ManifestBytes {
		return nil, fmt.Errorf("%w: f32 manifest exceeds max %d bytes", ErrInvalidBundle, MaxF32ManifestBytes)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var m F32Manifest
	if err := dec.Decode(&m); err != nil {
		return nil, fmt.Errorf("%w: malformed f32 manifest JSON", ErrInvalidBundle)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("%w: trailing bytes after f32 manifest JSON", ErrInvalidBundle)
	}
	return &m, nil
}

// LoadF32Model resolves DefaultModelDir() and verifies modelName before
// returning override bytes, falling back safely to embedded status on absence
// or "builtin" kill-switch.
func LoadF32Model(modelName string, opts ...VerifyOption) ([]byte, F32LoadStatus, error) {
	return LoadF32ModelFromDir("", modelName, opts...)
}

// LoadF32ModelFromDir resolves modelDir (or DefaultModelDir() when empty) for
// modelName, enforcing the "builtin" kill-switch, symlink rejection via
// Lstat + os.OpenRoot, bounded regular-file reads, and SHA-256/Ed25519 trust
// anchor verification.
func LoadF32ModelFromDir(modelDir, modelName string, opts ...VerifyOption) ([]byte, F32LoadStatus, error) {
	fallback := func(reason string) F32LoadStatus {
		return F32LoadStatus{
			ModelName:      modelName,
			Source:         SourceEmbeddedPinned,
			FallbackReason: reason,
			UsingOverride:  false,
			Verified:       true,
		}
	}
	if !ValidModelFilename(modelName) {
		return nil, fallback("schema_mismatch"), fmt.Errorf("%w: invalid model name", ErrInvalidBundle)
	}

	anchor := resolveF32TrustAnchor(opts...)
	if anchor.ForceBuiltin || IsModelDirForcedBuiltin() || IsForcedBuiltin() {
		_, _ = evalGate(true, false, false, false, false, false, false, false, false)
		return nil, fallback("forced_builtin"), nil
	}

	dir := strings.TrimSpace(modelDir)
	if dir == "" {
		dir = DefaultModelDir()
	}
	if dir == "" {
		_, _ = evalGate(true, false, false, false, false, false, false, false, false)
		return nil, fallback("forced_builtin"), nil
	}

	dirInfo, statErr := os.Lstat(dir)
	if statErr != nil {
		if errors.Is(statErr, os.ErrNotExist) {
			_, _ = evalGate(false, false, false, false, false, false, false, false, false)
			return nil, fallback("not_found"), nil
		}
		_, _ = evalGate(false, true, false, false, false, false, false, false, false)
		return nil, fallback("unreadable_file"), fmt.Errorf("%w: model dir stat failed", ErrInvalidBundle)
	}
	if dirInfo.Mode()&os.ModeSymlink != 0 {
		_, err := evalGate(false, true, true, false, false, false, false, false, false)
		return nil, fallback("symlink_rejected"), err
	}
	if !dirInfo.IsDir() {
		_, err := evalGate(false, true, false, false, false, false, false, false, false)
		return nil, fallback("schema_mismatch"), err
	}

	root, openErr := os.OpenRoot(dir)
	if openErr != nil {
		_, _ = evalGate(false, true, false, false, false, false, false, false, false)
		return nil, fallback("unreadable_file"), fmt.Errorf("%w: model dir open failed", ErrInvalidBundle)
	}
	defer root.Close()

	// Check manifest symlink first so a symlinked manifest never hides behind missing model.
	if manInfo, manStatErr := root.Lstat(F32ManifestFileName); manStatErr == nil {
		if manInfo.Mode()&os.ModeSymlink != 0 {
			_, err := evalGate(false, true, true, false, false, false, false, false, false)
			return nil, fallback("symlink_rejected"), err
		}
	}

	modelRaw, basis, readErr := readRegularRootFile(root, modelName, MaxF32ModelBytes)
	if readErr != nil {
		if errors.Is(readErr, os.ErrNotExist) {
			_, _ = evalGate(false, false, false, false, false, false, false, false, false)
			return nil, fallback("not_found"), nil
		}
		return nil, fallback(basis), readErr
	}
	modelSum := sha256.Sum256(modelRaw)
	modelSHA := hex.EncodeToString(modelSum[:])

	manifestRaw, manBasis, manReadErr := readRegularRootFile(root, F32ManifestFileName, MaxF32ManifestBytes)
	if manReadErr != nil {
		if !errors.Is(manReadErr, os.ErrNotExist) {
			return nil, fallback(manBasis), manReadErr
		}
		// No manifest.json: only admit if an explicit SHA-256 pin matches modelSHA.
		if !verifyRawF32Pins(anchor, modelName, modelSHA) {
			_, err := evalGate(false, true, false, true, true, false, true, true, true)
			return nil, fallback("untrusted_provenance"), err
		}
		_, _ = evalGate(false, true, false, true, true, true, true, true, true)
		return modelRaw, F32LoadStatus{
			ModelName:     modelName,
			Source:        SourcePinnedLocalOverlay,
			SHA256:        modelSHA,
			UsingOverride: true,
			Signed:        false,
			Verified:      true,
		}, nil
	}

	manifest, parseErr := ParseStrictF32Manifest(manifestRaw)
	if parseErr != nil {
		_, _ = evalGate(false, true, false, false, false, false, false, false, false)
		return nil, fallback("schema_mismatch"), parseErr
	}
	schemaOK := manifest.ValidateSchema() == nil
	digestOK := manifest.VerifyDigest()

	entry, listed := manifest.Entry(modelName)
	entryMatch := listed && entry.Bytes == int64(len(modelRaw)) && entry.SHA256 == modelSHA
	if listed && !entryMatch {
		digestOK = false
	}

	provenanceOK := digestOK && manifest.verifyProvenance(anchor, modelName, modelSHA)
	if !listed {
		// Model file not covered by manifest: only allow when explicitly pinned via ModelPins.
		pin, hasPin := anchor.ModelPins[modelName]
		provenanceOK = provenanceOK && hasPin && strings.ToLower(strings.TrimSpace(pin)) == modelSHA
	}
	notExpired := manifest.isNotExpired(anchor)
	envOK := manifest.CompatEnv.Matches(anchor.Env)

	res, gateErr := EvalCogitoOverlayGate(EvalCogitoOverlayGateInput{
		ForcedBuiltin: false,
		FilePresent:   true,
		IsSymlink:     false,
		SchemaOk:      schemaOK,
		DigestOk:      digestOK,
		ProvenanceOk:  provenanceOK,
		NotExpired:    notExpired,
		EnvOk:         envOK,
		WeightsValid:  true,
	})
	if gateErr != nil {
		return nil, fallback("gate_error"), fmt.Errorf("%w: %v", ErrInvalidBundle, gateErr)
	}
	if res.Verdict != VerdictAdmit {
		switch res.Basis {
		case "forced_builtin":
			return nil, fallback(res.Basis), ErrForcedBuiltin
		case "symlink_rejected":
			return nil, fallback(res.Basis), ErrSymlinkRejected
		case "untrusted_provenance":
			return nil, fallback(res.Basis), ErrUntrustedBundle
		case "expired":
			return nil, fallback(res.Basis), ErrExpiredBundle
		case "env_mismatch":
			return nil, fallback(res.Basis), ErrIncompatibleEnv
		default:
			return nil, fallback(res.Basis), fmt.Errorf("%w: %s", ErrInvalidBundle, res.Basis)
		}
	}

	var effectiveExp int64
	if manifest.ExpiresAtUnix > 0 {
		effectiveExp = manifest.ExpiresAtUnix
	}
	if anchor.MaxAge > 0 && manifest.CreatedAtUnix > 0 {
		maxAgeExp := manifest.CreatedAtUnix + int64(anchor.MaxAge.Seconds())
		if effectiveExp == 0 || maxAgeExp < effectiveExp {
			effectiveExp = maxAgeExp
		}
	}

	return modelRaw, F32LoadStatus{
		ModelName:      modelName,
		Source:         manifest.Source,
		SHA256:         modelSHA,
		KeyID:          manifest.KeyID,
		ManifestSHA256: manifest.PayloadSHA256,
		ExpiresAtUnix:  effectiveExp,
		UsingOverride:  true,
		Signed:         manifest.SignatureEd25519 != "",
		Verified:       true,
	}, nil
}

func verifyRawF32Pins(anchor TrustAnchor, modelName, modelSHA string) bool {
	if pin, ok := anchor.ModelPins[modelName]; ok {
		return isLowerHex64(strings.ToLower(strings.TrimSpace(pin))) &&
			strings.ToLower(strings.TrimSpace(pin)) == modelSHA
	}
	return containsDigest(anchor.PinnedDigests, modelSHA)
}

func readRegularRootFile(root *os.Root, name string, maxBytes int64) ([]byte, string, error) {
	info, err := root.Lstat(name)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, "not_found", err
		}
		return nil, "unreadable_file", fmt.Errorf("%w: stat %s failed", ErrInvalidBundle, name)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		_, symErr := evalGate(false, true, true, false, false, false, false, false, false)
		return nil, "symlink_rejected", symErr
	}
	if !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > maxBytes {
		_, schemaErr := evalGate(false, true, false, false, false, false, false, false, false)
		return nil, "schema_mismatch", schemaErr
	}
	f, err := root.Open(name)
	if err != nil {
		return nil, "unreadable_file", fmt.Errorf("%w: open %s failed", ErrInvalidBundle, name)
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, "unreadable_file", fmt.Errorf("%w: read %s failed", ErrInvalidBundle, name)
	}
	if len(data) == 0 || int64(len(data)) > maxBytes {
		return nil, "schema_mismatch", fmt.Errorf("%w: invalid size for %s", ErrInvalidBundle, name)
	}
	return data, "", nil
}

// RegisterF32Reloader registers a named runtime .f32 model reloader invoked by
// ReloadF32Models and overlay.Reload.
func RegisterF32Reloader(name string, fn F32ReloaderFunc) {
	if strings.TrimSpace(name) == "" || fn == nil {
		return
	}
	f32ReloadMu.Lock()
	defer f32ReloadMu.Unlock()
	if _, exists := f32Reloaders[name]; !exists {
		f32ReloadOrder = append(f32ReloadOrder, name)
		sort.Strings(f32ReloadOrder)
	}
	f32Reloaders[name] = fn
}

func snapshotF32Reloaders() []F32ReloaderFunc {
	f32ReloadMu.RLock()
	defer f32ReloadMu.RUnlock()
	out := make([]F32ReloaderFunc, 0, len(f32ReloadOrder))
	for _, name := range f32ReloadOrder {
		if fn := f32Reloaders[name]; fn != nil {
			out = append(out, fn)
		}
	}
	return out
}

func reloadRegisteredF32Models(anchor TrustAnchor) ([]F32LoadStatus, error) {
	f32ReloadSerial.Lock()
	defer f32ReloadSerial.Unlock()

	if !anchor.ForceBuiltin && !anchorHasTrustMaterial(anchor) {
		envAnchor, _ := resolveTrustAnchor(DefaultTrustOptionsFromEnv()...)
		anchor = mergeTrustAnchor(&anchor, envAnchor)
	}
	if IsModelDirForcedBuiltin() || IsForcedBuiltin() {
		anchor.ForceBuiltin = true
	}

	reloaders := snapshotF32Reloaders()
	statuses := make([]F32LoadStatus, 0, len(reloaders))
	var errs []error
	opt := WithTrustAnchor(anchor)
	for _, fn := range reloaders {
		st, err := fn(opt)
		statuses = append(statuses, st)
		if err != nil {
			errs = append(errs, err)
		}
	}
	return statuses, errors.Join(errs...)
}

// ReloadF32Models atomically reloads all registered Layer 3 .f32 model slots
// against opts (or saved/env trust anchors when opts is empty).
func ReloadF32Models(opts ...VerifyOption) ([]F32LoadStatus, error) {
	anchor := resolveF32TrustAnchor(opts...)
	if len(opts) > 0 {
		setActiveF32Anchor(anchor)
	}
	return reloadRegisteredF32Models(anchor)
}

// WatchF32SIGHUP listens for SIGHUP until ctx is cancelled, calling
// ReloadF32Models(opts...) on each signal and invoking onReload if non-nil.
func WatchF32SIGHUP(ctx context.Context, onReload func([]F32LoadStatus, error), opts ...VerifyOption) {
	ch := make(chan os.Signal, 4)
	signal.Notify(ch, syscall.SIGHUP)
	defer signal.Stop(ch)
	watchF32SignalCh(ctx, ch, onReload, opts...)
}

func watchF32SignalCh(ctx context.Context, ch <-chan os.Signal, onReload func([]F32LoadStatus, error), opts ...VerifyOption) {
	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-ch:
			if !ok {
				return
			}
			statuses, err := ReloadF32Models(opts...)
			if onReload != nil {
				onReload(statuses, err)
			}
		}
	}
}
