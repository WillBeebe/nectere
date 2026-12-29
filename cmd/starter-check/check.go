package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/cmd/starter-check/internal/freshnessf5"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

const (
	modeReport  = "report"
	modeRelease = "release"

	maxInputBundleBytes = 256 * 1024
)

// Report captures the bounded, path-free, secret-free freshness evaluation
// produced by starter-check.
type Report struct {
	Mode                  string                   `json:"mode"`
	OK                    bool                     `json:"ok"`
	BundleVersion         string                   `json:"bundle_version,omitempty"`
	SchemaVersion         string                   `json:"schema_version,omitempty"`
	Source                string                   `json:"source,omitempty"`
	FullBundleSHA256      string                   `json:"full_bundle_sha256,omitempty"`
	PayloadSHA256         string                   `json:"payload_sha256,omitempty"`
	CompatEnv             startermemoria.CompatEnv `json:"compat_env"`
	CreatedAtUnix         int64                    `json:"created_at_unix,omitempty"`
	ExpiresAtUnix         int64                    `json:"expires_at_unix,omitempty"`
	CheckedAtUnix         int64                    `json:"checked_at_unix"`
	MaxAgeSeconds         int64                    `json:"max_age_seconds"`
	MaxAgeDisabled        bool                     `json:"max_age_disabled"`
	EffectiveDeadlineUnix int64                    `json:"effective_deadline_unix"`
	SecondsRemaining      int64                    `json:"seconds_remaining"`
	Severity              string                   `json:"severity"`
	Verdict               string                   `json:"verdict"`
	Reason                string                   `json:"reason"`
	DigestOK              bool                     `json:"digest_ok"`
	SchemaOK              bool                     `json:"schema_ok"`
	ProvenanceOK          bool                     `json:"provenance_ok"`
	EnvOK                 bool                     `json:"env_ok"`
	FreshOK               bool                     `json:"fresh_ok"`
}

type checkOptions struct {
	Mode          string
	RawBytes      []byte
	Bundle        *startermemoria.StarterBundle
	Trust         startermemoria.TrustAnchor
	TargetEnv     *startermemoria.CompatEnv
	MaxAge        time.Duration
	MaxAgeSecPtr  *int64
	ExpectedPin   string
	Clock         func() time.Time // nil => real UTC time.Now().UTC()
	NowUnix       *int64           // test-only override when Clock == nil
	MaxAgeDisable bool
}

func evaluateStarter(opts checkOptions) Report {
	mode := strings.TrimSpace(opts.Mode)
	nowUnix := resolveNowUnix(opts)

	targetEnv := startermemoria.DefaultCompatEnv()
	if opts.TargetEnv != nil {
		targetEnv = *opts.TargetEnv
	}

	maxAge, maxAgeSec, checkMaxAge := resolveMaxAge(opts)

	rep := Report{
		Mode:           mode,
		CompatEnv:      targetEnv,
		CheckedAtUnix:  nowUnix,
		MaxAgeSeconds:  maxAgeSec,
		MaxAgeDisabled: !checkMaxAge,
	}

	var (
		b            *startermemoria.StarterBundle
		digestOK     bool
		schemaOK     bool
		provenanceOK bool
		envOK        bool
		fullDigest   string
		payloadHex   string
	)

	switch {
	case opts.Bundle != nil:
		cp := *opts.Bundle
		b = &cp
		digestOK, schemaOK, provenanceOK, fullDigest, payloadHex = validateStructBundle(b, opts.Trust, opts.ExpectedPin)
	case opts.RawBytes != nil:
		b, digestOK, schemaOK, provenanceOK, fullDigest, payloadHex = validateRawBundle(opts.RawBytes, opts.Trust, opts.ExpectedPin)
	default:
		b, digestOK, schemaOK, provenanceOK, fullDigest, payloadHex = validateEmbeddedBundle(opts.Trust, opts.ExpectedPin)
	}

	rep.FullBundleSHA256 = fullDigest
	rep.PayloadSHA256 = payloadHex

	var (
		futureCreated bool
		freshOK       bool
		deadline      int64
		remaining     int64
	)

	if b != nil {
		rep.BundleVersion = sanitizeBoundedToken(b.BundleVersion, 64, false)
		rep.SchemaVersion = sanitizeBoundedToken(b.SchemaVersion, 64, true)
		rep.Source = sanitizeBoundedToken(b.Source, 64, false)
		rep.CompatEnv = sanitizeCompatEnv(b.CompatEnv)
		rep.CreatedAtUnix = b.CreatedAtUnix
		rep.ExpiresAtUnix = b.ExpiresAtUnix

		envOK = b.CompatEnv.Matches(targetEnv)
		deadline, remaining, futureCreated, freshOK = computeFreshness(b, nowUnix, maxAge, maxAgeSec, checkMaxAge, opts.MaxAgeSecPtr != nil)
	}

	rep.DigestOK = digestOK
	rep.SchemaOK = schemaOK
	rep.ProvenanceOK = provenanceOK
	rep.EnvOK = envOK
	rep.FreshOK = freshOK
	rep.EffectiveDeadlineUnix = deadline
	rep.SecondsRemaining = remaining

	var remU64 uint64
	if freshOK && remaining > 0 {
		remU64 = uint64(remaining)
	}

	dec := freshnessf5.Evaluate(freshnessf5.Input{
		Mode:          mode,
		DigestOK:      digestOK,
		SchemaOK:      schemaOK,
		ProvenanceOK:  provenanceOK,
		EnvOK:         envOK,
		FutureCreated: futureCreated,
		FreshOK:       freshOK,
		RemainingSec:  remU64,
	})
	rep.OK = dec.Allow
	rep.Severity = dec.Severity
	rep.Verdict = dec.Verdict
	rep.Reason = dec.Reason
	return rep
}

func resolveNowUnix(opts checkOptions) int64 {
	if opts.Clock != nil {
		return opts.Clock().UTC().Unix()
	}
	if opts.NowUnix != nil {
		return *opts.NowUnix
	}
	return time.Now().UTC().Unix()
}

func resolveMaxAge(opts checkOptions) (maxAge time.Duration, maxAgeSec int64, checkMaxAge bool) {
	if opts.MaxAgeDisable || opts.MaxAge < 0 {
		return -1, 0, false
	}
	if opts.MaxAgeSecPtr != nil {
		sec := *opts.MaxAgeSecPtr
		if sec < 0 {
			return -1, 0, false
		}
		if sec == 0 {
			return startermemoria.DefaultMaxAge, int64(startermemoria.DefaultMaxAge / time.Second), true
		}
		// Keep time.Duration bounded when sec exceeds time.Duration max (~292 years).
		if sec > math.MaxInt64/int64(time.Second) {
			return time.Duration(math.MaxInt64), sec, true
		}
		return time.Duration(sec) * time.Second, sec, true
	}
	if opts.MaxAge == 0 {
		return startermemoria.DefaultMaxAge, int64(startermemoria.DefaultMaxAge / time.Second), true
	}
	return opts.MaxAge, int64(opts.MaxAge / time.Second), true
}

func validateEmbeddedBundle(extraTrust startermemoria.TrustAnchor, expectedPin string) (
	b *startermemoria.StarterBundle,
	digestOK bool,
	schemaOK bool,
	provenanceOK bool,
	fullDigest string,
	payloadHex string,
) {
	embeddedBytes := startermemoria.EmbeddedBundleJSON()
	rawSum := sha256.Sum256(embeddedBytes)
	fullDigest = hex.EncodeToString(rawSum[:])

	loaded, loadErr := startermemoria.LoadEmbeddedStarterBundle()
	if loadErr != nil {
		reason := startermemoria.AbstainReasonOf(loadErr)
		if loaded != nil {
			b = loaded
		}
		switch reason {
		case startermemoria.AbstainSchemaMismatch:
			return b, true, false, false, fullDigest, ""
		case startermemoria.AbstainUntrustedSource:
			return b, true, true, false, fullDigest, ""
		default:
			return b, false, false, false, fullDigest, ""
		}
	}

	b = loaded
	return validateLoadedBundle(b, embeddedBytes, extraTrust, expectedPin, true)
}

func validateRawBundle(raw []byte, trust startermemoria.TrustAnchor, expectedPin string) (
	b *startermemoria.StarterBundle,
	digestOK bool,
	schemaOK bool,
	provenanceOK bool,
	fullDigest string,
	payloadHex string,
) {
	if len(raw) == 0 || len(raw) > maxInputBundleBytes {
		sum := sha256.Sum256(raw)
		return nil, false, false, false, hex.EncodeToString(sum[:]), ""
	}
	sum := sha256.Sum256(raw)
	fullDigest = hex.EncodeToString(sum[:])

	var opts []startermemoria.VerifyOption
	if hasAnyTrustRoot(trust) {
		opts = append(opts, startermemoria.WithTrustAnchor(trust))
	}
	if expectedPin != "" {
		opts = append(opts, startermemoria.WithPinnedDigest(expectedPin))
	}

	parsed, parseErr := startermemoria.ParseStarterBundle(raw, opts...)
	if parseErr != nil {
		reason := startermemoria.AbstainReasonOf(parseErr)
		// ParseStarterBundle runs provenance only after canonical JSON + VerifyDigest succeed.
		if reason == startermemoria.AbstainUntrustedSource {
			if decoded, decErr := decodeCanonicalForDiagnostics(raw); decErr == nil {
				schemaValid := decoded.ValidateSchema() == nil
				payloadSum, _ := decoded.ComputePayloadSHA256()
				return decoded, decoded.VerifyDigest(), schemaValid, false, fullDigest, payloadSum
			}
			return nil, true, false, false, fullDigest, ""
		}
		if decoded, decErr := decodeCanonicalForDiagnostics(raw); decErr == nil {
			schemaValid := decoded.ValidateSchema() == nil
			return decoded, false, schemaValid, false, fullDigest, ""
		}
		return nil, false, false, false, fullDigest, ""
	}

	return validateLoadedBundle(parsed, raw, trust, expectedPin, false)
}

func validateStructBundle(b *startermemoria.StarterBundle, trust startermemoria.TrustAnchor, expectedPin string) (
	digestOK bool,
	schemaOK bool,
	provenanceOK bool,
	fullDigest string,
	payloadHex string,
) {
	if b == nil {
		return false, false, false, "", ""
	}
	canon, err := b.CanonicalBytes()
	if err != nil {
		return false, b.ValidateSchema() == nil, false, "", ""
	}
	_, digestOK, schemaOK, provenanceOK, fullDigest, payloadHex = validateLoadedBundle(b, canon, trust, expectedPin, false)
	return digestOK, schemaOK, provenanceOK, fullDigest, payloadHex
}

func validateLoadedBundle(
	b *startermemoria.StarterBundle,
	expectedCanonical []byte,
	trust startermemoria.TrustAnchor,
	expectedPin string,
	requireEmbeddedPin bool,
) (
	out *startermemoria.StarterBundle,
	digestOK bool,
	schemaOK bool,
	provenanceOK bool,
	fullDigest string,
	payloadHex string,
) {
	out = b

	// 1. Validate canonical full bytes separately.
	canonBytes, canonErr := b.CanonicalBytes()
	canonDigest, digestErr := b.CanonicalBundleSHA256()
	fullBytesOK := canonErr == nil && digestErr == nil && bytes.Equal(canonBytes, expectedCanonical)
	if digestErr == nil {
		fullDigest = canonDigest
	}
	if requireEmbeddedPin {
		if len(startermemoria.EmbeddedBundleSHA256) != 64 ||
			subtle.ConstantTimeCompare([]byte(canonDigest), []byte(startermemoria.EmbeddedBundleSHA256)) != 1 {
			fullBytesOK = false
		}
	}
	if expectedPin != "" {
		if !isLowerHex64(expectedPin) || subtle.ConstantTimeCompare([]byte(canonDigest), []byte(expectedPin)) != 1 {
			fullBytesOK = false
		}
	}

	// 2. Validate inner payload digest separately.
	computedPayload, payloadErr := b.ComputePayloadSHA256()
	innerOK := payloadErr == nil && b.VerifyDigest() &&
		subtle.ConstantTimeCompare([]byte(computedPayload), []byte(b.BundleSHA256)) == 1
	if innerOK {
		payloadHex = computedPayload
	}

	digestOK = fullBytesOK && innerOK
	schemaOK = b.ValidateSchema() == nil

	// 3. Validate provenance via startermemoria.VerifyProvenance.
	effTrust := trust
	if expectedPin != "" {
		effTrust.PinnedDigests = append(append([]string(nil), trust.PinnedDigests...), expectedPin)
	}
	trusted, provReason, _ := b.VerifyProvenance(effTrust)
	if !trusted && provReason == startermemoria.AbstainDigestMismatch {
		digestOK = false
	}
	provenanceOK = trusted && digestOK
	return out, digestOK, schemaOK, provenanceOK, fullDigest, payloadHex
}

func decodeCanonicalForDiagnostics(raw []byte) (*startermemoria.StarterBundle, error) {
	var b startermemoria.StarterBundle
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&b); err != nil {
		return nil, err
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, errors.New("trailing data")
	}
	canon, err := json.Marshal(b)
	if err != nil || !bytes.Equal(canon, raw) {
		return nil, errors.New("non-canonical")
	}
	return &b, nil
}

func computeFreshness(
	b *startermemoria.StarterBundle,
	nowUnix int64,
	maxAge time.Duration,
	maxAgeSec int64,
	checkMaxAge bool,
	customMaxAgeSec bool,
) (deadline int64, remaining int64, futureCreated bool, freshOK bool) {
	if b == nil || b.CreatedAtUnix <= 0 || b.ExpiresAtUnix <= b.CreatedAtUnix {
		return 0, 0, false, false
	}

	deadline = computeEffectiveDeadline(b.CreatedAtUnix, b.ExpiresAtUnix, maxAgeSec, checkMaxAge)
	if nowUnix < b.CreatedAtUnix {
		return deadline, 0, true, false
	}

	if diff, ok := subInt64Checked(deadline, nowUnix); ok {
		remaining = diff
	} else {
		remaining = math.MinInt64
	}

	freshByWindow := nowUnix >= b.CreatedAtUnix && nowUnix < deadline
	if !customMaxAgeSec && nowUnix > 0 {
		freshByAPI := b.IsFresh(nowUnix, maxAge)
		freshOK = freshByAPI && freshByWindow
	} else {
		freshOK = freshByWindow
	}
	return deadline, remaining, false, freshOK
}

// computeEffectiveDeadline returns the first invalid Unix second
// min(expires, created + positive_max_age + 1) using checked int64 arithmetic,
// respecting disabled max age (checkMaxAge == false).
func computeEffectiveDeadline(created, expires, maxAgeSec int64, checkMaxAge bool) int64 {
	if created <= 0 || expires <= created {
		return 0
	}
	deadline := expires
	if !checkMaxAge {
		return deadline
	}
	if maxAgeSec < 0 {
		return deadline
	}
	if d1, ok1 := addInt64Checked(created, maxAgeSec); ok1 {
		if d2, ok2 := addInt64Checked(d1, 1); ok2 {
			if d2 < deadline {
				deadline = d2
			}
		}
	}
	return deadline
}

func addInt64Checked(a, b int64) (int64, bool) {
	if b > 0 && a > math.MaxInt64-b {
		return 0, false
	}
	if b < 0 && a < math.MinInt64-b {
		return 0, false
	}
	return a + b, true
}

func subInt64Checked(a, b int64) (int64, bool) {
	if b < 0 && a > math.MaxInt64+b {
		return 0, false
	}
	if b > 0 && a < math.MinInt64+b {
		return 0, false
	}
	return a - b, true
}

func hasAnyTrustRoot(t startermemoria.TrustAnchor) bool {
	return len(t.PinnedDigests) > 0 || len(t.TrustedKeys) > 0 || len(t.TrustedPublicKeys) > 0
}

func isLowerHex64(s string) bool {
	if len(s) != 64 {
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

func sanitizeBoundedToken(s string, maxLen int, allowSlash bool) string {
	if s == "" || len(s) > maxLen || !utf8.ValidString(s) {
		return ""
	}
	if strings.Contains(s, "\\") || strings.Contains(s, "..") || strings.Contains(s, "://") || strings.Contains(s, "@") {
		return ""
	}
	if !allowSlash && strings.ContainsRune(s, '/') {
		return ""
	}
	if allowSlash && (strings.HasPrefix(s, "/") || strings.Contains(s, "//") || strings.Count(s, "/") > 2) {
		return ""
	}
	for _, r := range s {
		if unicode.IsControl(r) || unicode.IsSpace(r) {
			return ""
		}
	}
	return s
}

func sanitizeCompatEnv(env startermemoria.CompatEnv) startermemoria.CompatEnv {
	return startermemoria.CompatEnv{
		ProtocolFamily: sanitizeBoundedToken(env.ProtocolFamily, 64, false),
		FeatureSpace:   sanitizeBoundedToken(env.FeatureSpace, 64, false),
		OSArch:         sanitizeBoundedToken(env.OSArch, 64, true),
		WorkspaceMode:  sanitizeBoundedToken(env.WorkspaceMode, 64, false),
	}
}

func parseHexList(csv string) ([]string, error) {
	if strings.TrimSpace(csv) == "" {
		return nil, nil
	}
	parts := strings.Split(csv, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		p := strings.TrimSpace(part)
		if p == "" {
			continue
		}
		if !isLowerHex64(p) {
			return nil, errors.New("invalid 64-char lowercase hex digest/key")
		}
		out = append(out, p)
	}
	return out, nil
}

func readBoundedRegularFile(path string) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, errors.New("unable to stat bundle input")
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, errors.New("bundle input must be a regular non-symlink file")
	}
	if info.Size() <= 0 || info.Size() > maxInputBundleBytes {
		return nil, errors.New("bundle input size out of bounds")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, errors.New("unable to open bundle input")
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxInputBundleBytes+1))
	if err != nil || len(data) == 0 || len(data) > maxInputBundleBytes {
		return nil, errors.New("unable to read bounded bundle input")
	}
	return data, nil
}

func formatTextReport(rep Report) string {
	var b strings.Builder
	fmt.Fprintf(&b, "starter-check mode=%s verdict=%s severity=%s reason=%s ok=%t\n",
		rep.Mode, rep.Verdict, rep.Severity, rep.Reason, rep.OK)
	fmt.Fprintf(&b, "bundle version=%s schema=%s source=%s\n",
		emptyDash(rep.BundleVersion), emptyDash(rep.SchemaVersion), emptyDash(rep.Source))
	fmt.Fprintf(&b, "digests full=%s payload=%s\n",
		emptyDash(rep.FullBundleSHA256), emptyDash(rep.PayloadSHA256))
	fmt.Fprintf(&b, "timing created=%d expires=%d checked=%d deadline=%d remaining_sec=%d max_age_sec=%d max_age_disabled=%t\n",
		rep.CreatedAtUnix, rep.ExpiresAtUnix, rep.CheckedAtUnix, rep.EffectiveDeadlineUnix,
		rep.SecondsRemaining, rep.MaxAgeSeconds, rep.MaxAgeDisabled)
	fmt.Fprintf(&b, "checks digest=%t schema=%t provenance=%t env=%t fresh=%t\n",
		rep.DigestOK, rep.SchemaOK, rep.ProvenanceOK, rep.EnvOK, rep.FreshOK)
	return b.String()
}

func emptyDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func parsePublicKeyHex(hexKey string) (ed25519.PublicKey, error) {
	if !isLowerHex64(hexKey) {
		return nil, errors.New("invalid Ed25519 public key hex")
	}
	raw, err := hex.DecodeString(hexKey)
	if err != nil || len(raw) != ed25519.PublicKeySize {
		return nil, errors.New("invalid Ed25519 public key bytes")
	}
	return ed25519.PublicKey(raw), nil
}
