package startermemoria

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/subtle"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"time"
)

//go:embed starter_bundle_v1.json
var embeddedStarterBundleJSON []byte

// EmbeddedBundleSHA256 is the compile-time pinned SHA-256 hex digest of the
// exact canonical starter_bundle_v1.json artifact embedded into the binary.
const EmbeddedBundleSHA256 = "473eef5584e2eee81b0f00ba6a9b0a43877cc61df8b9e6d5fb030dc4cc80c8d9"

const (
	maxBundleBytes   = 256 * 1024
	rowSumEps        = 1e-6
	sha256HexLen     = sha256.Size * 2
	ed25519SigHexLen = ed25519.SignatureSize * 2
)

var (
	// ErrDigestMismatch indicates canonical JSON, SHA-256 digest, pin, or signature verification failed.
	ErrDigestMismatch = errors.New("startermemoria: digest mismatch or non-canonical bundle")
	// ErrSchemaMismatch indicates an unsupported schema version or invalid probability matrix.
	ErrSchemaMismatch = errors.New("startermemoria: schema version or matrix invariant mismatch")
	// ErrUntrustedSource indicates a bundle lacks verified pinned or signed provenance.
	ErrUntrustedSource = errors.New("startermemoria: untrusted or unverified bundle provenance")
	// ErrInvalidKey indicates an invalid Ed25519 signing or verification key.
	ErrInvalidKey = errors.New("startermemoria: invalid cryptographic key")
)

// VerificationError wraps an abstain reason alongside a descriptive cause.
type VerificationError struct {
	Reason AbstainReason
	Err    error
}

func (e *VerificationError) Error() string {
	if e == nil {
		return ""
	}
	if e.Err == nil {
		return fmt.Sprintf("startermemoria: %s", e.Reason)
	}
	return fmt.Sprintf("startermemoria: %s: %v", e.Reason, e.Err)
}

func (e *VerificationError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// AbstainReasonOf extracts the AbstainReason from err when present.
func AbstainReasonOf(err error) AbstainReason {
	var ve *VerificationError
	if errors.As(err, &ve) && ve != nil {
		return ve.Reason
	}
	if errors.Is(err, ErrDigestMismatch) {
		return AbstainDigestMismatch
	}
	if errors.Is(err, ErrSchemaMismatch) {
		return AbstainSchemaMismatch
	}
	if errors.Is(err, ErrUntrustedSource) {
		return AbstainUntrustedSource
	}
	return AbstainNone
}

// IsRecognizedSourceLabel reports whether src is an allowlisted source label.
// Label recognition alone never grants provenance trust; replacement bundles must
// still pass independent digest pinning or Ed25519 signature verification.
func IsRecognizedSourceLabel(src string) bool {
	switch src {
	case SourceEmbeddedPinned, SourceSignedLocal, SourceVerifiedArtifact:
		return true
	default:
		return false
	}
}

// CanonicalPayloadBytes returns the deterministic canonical JSON encoding of b.StarterPayload.
func (b *StarterBundle) CanonicalPayloadBytes() ([]byte, error) {
	if b == nil {
		return nil, ErrDigestMismatch
	}
	return json.Marshal(b.StarterPayload)
}

// ComputePayloadSHA256 computes the lowercase hex SHA-256 digest of b.CanonicalPayloadBytes().
func (b *StarterBundle) ComputePayloadSHA256() (string, error) {
	raw, err := b.CanonicalPayloadBytes()
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// SetDigest computes and sets b.BundleSHA256 from the canonical payload bytes.
// Setting a self-checksum alone does not establish cryptographic provenance.
func (b *StarterBundle) SetDigest() error {
	if b == nil {
		return ErrDigestMismatch
	}
	sum, err := b.ComputePayloadSHA256()
	if err != nil {
		return err
	}
	b.BundleSHA256 = sum
	return nil
}

// SigningBytes returns the domain-separated canonical byte sequence covered by Signature.
func (b *StarterBundle) SigningBytes() ([]byte, error) {
	if b == nil {
		return nil, ErrDigestMismatch
	}
	if strings.ContainsRune(b.SignerKeyID, 0) {
		return nil, fmt.Errorf("%w: signer_key_id contains null byte", ErrDigestMismatch)
	}
	payloadRaw, err := b.CanonicalPayloadBytes()
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, len(SignatureDomain)+1+len(b.SignerKeyID)+1+len(payloadRaw))
	out = append(out, SignatureDomain...)
	out = append(out, 0)
	out = append(out, b.SignerKeyID...)
	out = append(out, 0)
	out = append(out, payloadRaw...)
	return out, nil
}

// Sign computes BundleSHA256 and seals the bundle with an Ed25519 signature over SigningBytes().
func (b *StarterBundle) Sign(priv ed25519.PrivateKey, keyID string) error {
	if b == nil {
		return ErrDigestMismatch
	}
	if len(priv) != ed25519.PrivateKeySize {
		return fmt.Errorf("%w: expected %d-byte Ed25519 private key, got %d", ErrInvalidKey, ed25519.PrivateKeySize, len(priv))
	}
	if strings.ContainsRune(keyID, 0) {
		return fmt.Errorf("%w: signer_key_id contains null byte", ErrInvalidKey)
	}
	if err := b.SetDigest(); err != nil {
		return err
	}
	b.SignerKeyID = keyID
	msg, err := b.SigningBytes()
	if err != nil {
		return err
	}
	sig := ed25519.Sign(priv, msg)
	b.Signature = hex.EncodeToString(sig)
	return nil
}

// CanonicalBytes returns the deterministic canonical JSON encoding of the bundle envelope.
func (b *StarterBundle) CanonicalBytes() ([]byte, error) {
	if b == nil {
		return nil, ErrDigestMismatch
	}
	if b.BundleSHA256 == "" {
		return nil, ErrDigestMismatch
	}
	return json.Marshal(*b)
}

// CanonicalBundleSHA256 returns the lowercase hex SHA-256 digest of b.CanonicalBytes().
func (b *StarterBundle) CanonicalBundleSHA256() (string, error) {
	raw, err := b.CanonicalBytes()
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// VerifyDigest checks that b is non-nil and its BundleSHA256 is valid lowercase hex
// matching the SHA-256 digest of its canonical payload JSON.
func (b *StarterBundle) VerifyDigest() bool {
	if b == nil || !isValidLowerHex(b.BundleSHA256, sha256HexLen) {
		return false
	}
	expected, err := b.ComputePayloadSHA256()
	if err != nil {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(b.BundleSHA256), []byte(expected)) == 1
}

// VerifySignature checks that b carries a well-formed Ed25519 signature over SigningBytes()
// valid under pub, and that BundleSHA256 matches its canonical payload.
func (b *StarterBundle) VerifySignature(pub ed25519.PublicKey) bool {
	if !b.VerifyDigest() || len(pub) != ed25519.PublicKeySize {
		return false
	}
	sig, ok := decodeLowerHexSig(b.Signature)
	if !ok {
		return false
	}
	msg, err := b.SigningBytes()
	if err != nil {
		return false
	}
	return ed25519.Verify(pub, msg, sig)
}

func (b *StarterBundle) hasValidSignatureEncoding() bool {
	if b == nil {
		return false
	}
	if strings.ContainsRune(b.SignerKeyID, 0) {
		return false
	}
	if b.Signature == "" {
		return b.SignerKeyID == ""
	}
	_, ok := decodeLowerHexSig(b.Signature)
	return ok
}

type provenanceResult struct {
	Trusted       bool
	DigestFailure bool
	Reason        AbstainReason
	Err           error
}

// VerifyProvenance verifies that b originates from either the compile-time pinned
// embedded bundle OR an independently pinned digest / trusted Ed25519 key in anchor.
func (b *StarterBundle) VerifyProvenance(anchor TrustAnchor) (bool, AbstainReason, error) {
	pr := b.evaluateProvenance(anchor)
	return pr.Trusted, pr.Reason, pr.Err
}

func (b *StarterBundle) evaluateProvenance(anchor TrustAnchor) provenanceResult {
	if b == nil || !b.VerifyDigest() || !b.hasValidSignatureEncoding() {
		return provenanceResult{
			Trusted:       false,
			DigestFailure: true,
			Reason:        AbstainDigestMismatch,
			Err:           ErrDigestMismatch,
		}
	}
	if !IsRecognizedSourceLabel(b.Source) {
		return provenanceResult{
			Trusted: false,
			Reason:  AbstainUntrustedSource,
			Err:     fmt.Errorf("%w: unrecognized source label %q", ErrUntrustedSource, b.Source),
		}
	}

	bundleDigest, err := b.CanonicalBundleSHA256()
	if err != nil {
		return provenanceResult{
			Trusted:       false,
			DigestFailure: true,
			Reason:        AbstainDigestMismatch,
			Err:           ErrDigestMismatch,
		}
	}

	if b.Signature != "" {
		return b.evaluateSignedProvenance(anchor, bundleDigest)
	}

	if b.Source == SourceEmbeddedPinned {
		if subtle.ConstantTimeCompare([]byte(bundleDigest), []byte(EmbeddedBundleSHA256)) == 1 {
			return provenanceResult{Trusted: true, Reason: AbstainNone}
		}
		if matchesAnyPinnedDigest(anchor.PinnedDigests, bundleDigest, b.BundleSHA256) {
			return provenanceResult{Trusted: true, Reason: AbstainNone}
		}
		if len(anchor.PinnedDigests) > 0 {
			return provenanceResult{
				Trusted:       false,
				DigestFailure: true,
				Reason:        AbstainDigestMismatch,
				Err:           fmt.Errorf("%w: canonical digest does not match pinned digest", ErrDigestMismatch),
			}
		}
		return provenanceResult{
			Trusted: false,
			Reason:  AbstainUntrustedSource,
			Err:     fmt.Errorf("%w: modified embedded-pinned bundle lacks pin or signature", ErrUntrustedSource),
		}
	}

	// Non-embedded replacement without signature: requires an independent digest pin.
	if matchesAnyPinnedDigest(anchor.PinnedDigests, bundleDigest, b.BundleSHA256) {
		return provenanceResult{Trusted: true, Reason: AbstainNone}
	}
	if len(anchor.PinnedDigests) > 0 {
		return provenanceResult{
			Trusted:       false,
			DigestFailure: true,
			Reason:        AbstainDigestMismatch,
			Err:           fmt.Errorf("%w: unsigned replacement does not match pinned digest", ErrDigestMismatch),
		}
	}
	return provenanceResult{
		Trusted: false,
		Reason:  AbstainUntrustedSource,
		Err:     fmt.Errorf("%w: self-labeled unsigned replacement (%q) lacks independent pin or signature", ErrUntrustedSource, b.Source),
	}
}

func (b *StarterBundle) evaluateSignedProvenance(anchor TrustAnchor, bundleDigest string) provenanceResult {
	sig, ok := decodeLowerHexSig(b.Signature)
	if !ok {
		return provenanceResult{
			Trusted:       false,
			DigestFailure: true,
			Reason:        AbstainDigestMismatch,
			Err:           fmt.Errorf("%w: malformed Ed25519 signature", ErrDigestMismatch),
		}
	}
	msg, err := b.SigningBytes()
	if err != nil {
		return provenanceResult{
			Trusted:       false,
			DigestFailure: true,
			Reason:        AbstainDigestMismatch,
			Err:           err,
		}
	}

	knownKeyFailed := false
	if b.SignerKeyID != "" && len(anchor.TrustedKeys) > 0 {
		if pub, exists := anchor.TrustedKeys[b.SignerKeyID]; exists {
			if len(pub) == ed25519.PublicKeySize && ed25519.Verify(pub, msg, sig) {
				return provenanceResult{Trusted: true, Reason: AbstainNone}
			}
			knownKeyFailed = true
		}
	}

	for _, pub := range anchor.TrustedPublicKeys {
		if len(pub) == ed25519.PublicKeySize && ed25519.Verify(pub, msg, sig) {
			return provenanceResult{Trusted: true, Reason: AbstainNone}
		}
	}

	if knownKeyFailed {
		return provenanceResult{
			Trusted:       false,
			DigestFailure: true,
			Reason:        AbstainDigestMismatch,
			Err:           fmt.Errorf("%w: signature failed verification for trusted key %q", ErrDigestMismatch, b.SignerKeyID),
		}
	}

	if matchesAnyPinnedDigest(anchor.PinnedDigests, bundleDigest) {
		return provenanceResult{Trusted: true, Reason: AbstainNone}
	}
	if len(anchor.PinnedDigests) > 0 && len(anchor.TrustedKeys) == 0 && len(anchor.TrustedPublicKeys) == 0 {
		return provenanceResult{
			Trusted:       false,
			DigestFailure: true,
			Reason:        AbstainDigestMismatch,
			Err:           fmt.Errorf("%w: signed bundle does not match pinned digest", ErrDigestMismatch),
		}
	}

	return provenanceResult{
		Trusted: false,
		Reason:  AbstainUntrustedSource,
		Err:     fmt.Errorf("%w: signer %q is not trusted by configured anchor", ErrUntrustedSource, b.SignerKeyID),
	}
}

func matchesAnyPinnedDigest(pins []string, candidates ...string) bool {
	for _, pin := range pins {
		if !isValidLowerHex(pin, sha256HexLen) {
			continue
		}
		for _, cand := range candidates {
			if len(cand) == sha256HexLen && subtle.ConstantTimeCompare([]byte(pin), []byte(cand)) == 1 {
				return true
			}
		}
	}
	return false
}

func isValidLowerHex(s string, wantLen int) bool {
	if len(s) != wantLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func decodeLowerHexSig(s string) ([]byte, bool) {
	if !isValidLowerHex(s, ed25519SigHexLen) {
		return nil, false
	}
	sig, err := hex.DecodeString(s)
	if err != nil || len(sig) != ed25519.SignatureSize {
		return nil, false
	}
	return sig, true
}

// VerifyOption configures provenance trust roots when parsing replacement starter bundles.
type VerifyOption func(*TrustAnchor)

// WithTrustAnchor merges trusted digests and public keys from anchor.
func WithTrustAnchor(anchor TrustAnchor) VerifyOption {
	return func(dst *TrustAnchor) {
		for _, pin := range anchor.PinnedDigests {
			if pin != "" {
				dst.PinnedDigests = append(dst.PinnedDigests, pin)
			}
		}
		if len(anchor.TrustedKeys) > 0 {
			if dst.TrustedKeys == nil {
				dst.TrustedKeys = make(map[string]ed25519.PublicKey, len(anchor.TrustedKeys))
			}
			for id, pub := range anchor.TrustedKeys {
				if id != "" && len(pub) == ed25519.PublicKeySize {
					cp := make(ed25519.PublicKey, ed25519.PublicKeySize)
					copy(cp, pub)
					dst.TrustedKeys[id] = cp
				}
			}
		}
		for _, pub := range anchor.TrustedPublicKeys {
			if len(pub) == ed25519.PublicKeySize {
				cp := make(ed25519.PublicKey, ed25519.PublicKeySize)
				copy(cp, pub)
				dst.TrustedPublicKeys = append(dst.TrustedPublicKeys, cp)
			}
		}
	}
}

// WithPinnedDigest adds an independently trusted lowercase 64-hex SHA-256 digest pin.
func WithPinnedDigest(sha256Hex string) VerifyOption {
	return func(dst *TrustAnchor) {
		dst.PinnedDigests = append(dst.PinnedDigests, sha256Hex)
	}
}

// WithTrustedKey adds a trusted keyID -> Ed25519 public key mapping.
func WithTrustedKey(keyID string, pub ed25519.PublicKey) VerifyOption {
	return func(dst *TrustAnchor) {
		if dst.TrustedKeys == nil {
			dst.TrustedKeys = make(map[string]ed25519.PublicKey)
		}
		cp := make(ed25519.PublicKey, len(pub))
		copy(cp, pub)
		dst.TrustedKeys[keyID] = cp
	}
}

// WithTrustedPublicKey adds a trusted Ed25519 public key matched during signature verification.
func WithTrustedPublicKey(pub ed25519.PublicKey) VerifyOption {
	return func(dst *TrustAnchor) {
		cp := make(ed25519.PublicKey, len(pub))
		copy(cp, pub)
		dst.TrustedPublicKeys = append(dst.TrustedPublicKeys, cp)
	}
}

// ValidateSchema verifies schema_version and stochastic matrix invariants for all
// four specialist tables.
func (b *StarterBundle) ValidateSchema() error {
	if b == nil {
		return ErrSchemaMismatch
	}
	if b.SchemaVersion != SchemaVersion {
		return fmt.Errorf("%w: got %q, want %q", ErrSchemaMismatch, b.SchemaVersion, SchemaVersion)
	}
	for i := range b.Duration {
		if err := validateStochasticRow(b.Duration[i][:], SpecialistDuration, i); err != nil {
			return err
		}
	}
	for i := range b.ReworkRisk {
		if err := validateStochasticRow(b.ReworkRisk[i][:], SpecialistReworkRisk, i); err != nil {
			return err
		}
	}
	for i := range b.EligibilityWake {
		if err := validateStochasticRow(b.EligibilityWake[i][:], SpecialistEligibilityWake, i); err != nil {
			return err
		}
	}
	for i := range b.TaperCache {
		if err := validateStochasticRow(b.TaperCache[i][:], SpecialistTaperCache, i); err != nil {
			return err
		}
	}
	return nil
}

func validateStochasticRow(row []float64, spec SpecialistID, idx int) error {
	var sum float64
	for _, v := range row {
		if math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 || v >= 1 {
			return fmt.Errorf("%w: %s row %d has out-of-range probability %v", ErrSchemaMismatch, spec, idx, v)
		}
		sum += v
	}
	if math.Abs(sum-1.0) > rowSumEps {
		return fmt.Errorf("%w: %s row %d sum=%g differs from 1.0", ErrSchemaMismatch, spec, idx, sum)
	}
	return nil
}

// IsFresh reports whether the bundle satisfies timestamp bounds and maxAge at nowUnix.
func (b *StarterBundle) IsFresh(nowUnix int64, maxAge time.Duration) bool {
	if b == nil || b.CreatedAtUnix <= 0 || b.ExpiresAtUnix <= b.CreatedAtUnix {
		return false
	}
	if nowUnix <= 0 {
		nowUnix = time.Now().Unix()
	}
	if nowUnix < b.CreatedAtUnix || nowUnix >= b.ExpiresAtUnix {
		return false
	}
	if maxAge == 0 {
		maxAge = DefaultMaxAge
	}
	if maxAge > 0 {
		ageSec := nowUnix - b.CreatedAtUnix
		if ageSec > int64(maxAge/time.Second) {
			return false
		}
	}
	return true
}

// Row returns a copy of the prior probability vector for the requested specialist and context index.
func (b *StarterBundle) Row(spec SpecialistID, contextIdx int) ([]float64, bool) {
	if b == nil || contextIdx < 0 {
		return nil, false
	}
	switch spec {
	case SpecialistDuration:
		if contextIdx >= DurationContexts {
			return nil, false
		}
		out := make([]float64, DurationClasses)
		copy(out, b.Duration[contextIdx][:])
		return out, true
	case SpecialistReworkRisk:
		if contextIdx >= ReworkRiskContexts {
			return nil, false
		}
		out := make([]float64, ReworkRiskClasses)
		copy(out, b.ReworkRisk[contextIdx][:])
		return out, true
	case SpecialistEligibilityWake:
		if contextIdx >= EligibilityWakeContexts {
			return nil, false
		}
		out := make([]float64, EligibilityWakeClasses)
		copy(out, b.EligibilityWake[contextIdx][:])
		return out, true
	case SpecialistTaperCache:
		if contextIdx >= TaperCacheContexts {
			return nil, false
		}
		out := make([]float64, TaperCacheClasses)
		copy(out, b.TaperCache[contextIdx][:])
		return out, true
	default:
		return nil, false
	}
}

// ParseStarterBundle strictly verifies canonical JSON encoding, payload digest,
// and independent provenance (either compile-time EmbeddedBundleSHA256 for the
// embedded asset, or an independently pinned digest / verified Ed25519 signature
// supplied via opts) before returning the parsed StarterBundle.
func ParseStarterBundle(raw []byte, opts ...VerifyOption) (*StarterBundle, error) {
	if len(raw) == 0 || len(raw) > maxBundleBytes {
		return nil, &VerificationError{
			Reason: AbstainDigestMismatch,
			Err:    fmt.Errorf("%w: size %d out of bounds", ErrDigestMismatch, len(raw)),
		}
	}

	var b StarterBundle
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&b); err != nil {
		return nil, &VerificationError{
			Reason: AbstainDigestMismatch,
			Err:    fmt.Errorf("%w: decode failed: %v", ErrDigestMismatch, err),
		}
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, &VerificationError{
			Reason: AbstainDigestMismatch,
			Err:    fmt.Errorf("%w: trailing JSON data", ErrDigestMismatch),
		}
	}

	canonical, err := json.Marshal(b)
	if err != nil || !bytes.Equal(canonical, raw) {
		return nil, &VerificationError{
			Reason: AbstainDigestMismatch,
			Err:    fmt.Errorf("%w: non-canonical JSON encoding", ErrDigestMismatch),
		}
	}

	if !b.VerifyDigest() {
		return nil, &VerificationError{
			Reason: AbstainDigestMismatch,
			Err:    fmt.Errorf("%w: bundle_sha256 mismatch", ErrDigestMismatch),
		}
	}

	var anchor TrustAnchor
	for _, opt := range opts {
		if opt != nil {
			opt(&anchor)
		}
	}
	prov := b.evaluateProvenance(anchor)
	if !prov.Trusted {
		return nil, &VerificationError{
			Reason: prov.Reason,
			Err:    prov.Err,
		}
	}
	return &b, nil
}

// LoadEmbeddedStarterBundle loads the embedded starter_bundle_v1.json asset and
// verifies it against EmbeddedBundleSHA256, canonical JSON encoding, and schema rules.
func LoadEmbeddedStarterBundle() (*StarterBundle, error) {
	sum := sha256.Sum256(embeddedStarterBundleJSON)
	got := hex.EncodeToString(sum[:])
	if len(EmbeddedBundleSHA256) != 64 || subtle.ConstantTimeCompare([]byte(got), []byte(EmbeddedBundleSHA256)) != 1 {
		return nil, &VerificationError{
			Reason: AbstainDigestMismatch,
			Err:    fmt.Errorf("%w: embedded asset digest %s != pinned %s", ErrDigestMismatch, got, EmbeddedBundleSHA256),
		}
	}
	b, err := ParseStarterBundle(embeddedStarterBundleJSON)
	if err != nil {
		return nil, err
	}
	if err := b.ValidateSchema(); err != nil {
		return nil, &VerificationError{Reason: AbstainSchemaMismatch, Err: err}
	}
	if b.Source != SourceEmbeddedPinned {
		return nil, &VerificationError{
			Reason: AbstainUntrustedSource,
			Err:    fmt.Errorf("%w: untrusted embedded source %q", ErrUntrustedSource, b.Source),
		}
	}
	return b, nil
}

// EmbeddedBundleJSON returns a fresh copy of the embedded canonical JSON bytes.
func EmbeddedBundleJSON() []byte {
	out := make([]byte, len(embeddedStarterBundleJSON))
	copy(out, embeddedStarterBundleJSON)
	return out
}
