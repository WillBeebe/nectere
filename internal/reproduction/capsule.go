package reproduction

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/speculum"
)

const (
	capsuleTreeDomain    = "speculum/capsule-tree/v1\x00"
	maxCapsuleEntries    = 1024
	maxCapsuleEntryBytes = 64 << 20
	maxCapsuleTotalBytes = 128 << 20
	zipLocalFileMagic    = "PK\x03\x04"
)

// CapsuleEntry mirrors speculum/capsule/v1 manifest entry metadata.
type CapsuleEntry struct {
	Path            string `json:"path"`
	SHA256          string `json:"sha256"`
	Size            int64  `json:"size"`
	MediaType       string `json:"media_type"`
	Classification  string `json:"classification"`
	Encrypted       bool   `json:"encrypted,omitempty"`
	EncryptedPath   string `json:"encrypted_path,omitempty"`
	EncryptedSHA256 string `json:"encrypted_sha256,omitempty"`
	Redacted        bool   `json:"redacted,omitempty"`
}

// CapsuleManifest mirrors speculum/capsule/v1 manifest.json wire schema.
type CapsuleManifest struct {
	Schema              string                `json:"schema"`
	CapsuleID           string                `json:"capsule_id"`
	ParentCapsuleSHA256 string                `json:"parent_capsule_sha256,omitempty"`
	CreatedAtUTC        string                `json:"created_at_utc"`
	ExpiresAtUTC        string                `json:"expires_at_utc,omitempty"`
	Retention           *FarisRetentionPolicy `json:"retention,omitempty"`
	DisclosureMode      string                `json:"disclosure_mode"`
	SourceRevision      string                `json:"source_revision"`
	RecipeDigest        string                `json:"recipe_digest"`
	Method              string                `json:"method"`
	MethodPolicySHA256  string                `json:"method_policy_sha256"`
	QuorumPolicySHA256  string                `json:"quorum_policy_sha256"`
	Verdict             string                `json:"verdict"`
	ReportSchema        string                `json:"report_schema"`
	TreeSHA256          string                `json:"tree_sha256"`
	Entries             []CapsuleEntry        `json:"entries"`
}

// RedactionEntry mirrors speculum/redactions/v1 entry metadata.
type RedactionEntry struct {
	Path             string `json:"path"`
	OriginalSize     int64  `json:"original_size"`
	CommitmentSHA256 string `json:"commitment_sha256"`
	Salted           bool   `json:"salted,omitempty"`
	SaltHex          string `json:"salt_hex,omitempty"`
	Mode             string `json:"mode"`
	EncryptedPath    string `json:"encrypted_path,omitempty"`
	EncryptedSHA256  string `json:"encrypted_sha256,omitempty"`
	Reason           string `json:"reason"`
}

// RedactionsFile mirrors disclosure/redactions.json inside a .speculum capsule.
type RedactionsFile struct {
	Schema  string           `json:"schema"`
	Mode    string           `json:"mode"`
	Entries []RedactionEntry `json:"entries"`
}

// PolicyIssue is a machine-readable diagnostic attached to verification results.
type PolicyIssue struct {
	Code      string `json:"code"`
	BuilderID string `json:"builder_id,omitempty"`
	Detail    string `json:"detail"`
}

// CapsuleVerifyOptions configures direct verification of a .speculum ZIP archive.
type CapsuleVerifyOptions struct {
	CapsulePath                string
	CapsuleBytes               []byte
	SealerKeys                 []nex.Public
	Revocations                []RevocationRecord
	RevocationKeys             []nex.Public
	ExpectedMethod             string
	ExpectedMethodPolicySHA256 string
	ExpectedSourceRevision     string
	ExpectedRecipeDigest       string
	MaxAgeSeconds              int64
	RequireEncrypted           bool
	RequireRetainable          bool
	StaleReason                string
	Now                        time.Time
}

// CapsuleVerificationResult is the verified summary of a .speculum ZIP archive.
type CapsuleVerificationResult struct {
	Verdict              string                `json:"verdict"`
	Status               string                `json:"status"`
	CapsuleSHA256        string                `json:"capsule_sha256,omitempty"`
	ManifestSHA256       string                `json:"manifest_sha256,omitempty"`
	TreeSHA256           string                `json:"tree_sha256,omitempty"`
	SignerID             string                `json:"signer_id,omitempty"`
	SignerEd25519SHA256  string                `json:"signer_ed25519_sha256,omitempty"`
	DisclosureMode       string                `json:"disclosure_mode,omitempty"`
	Method               string                `json:"method,omitempty"`
	MethodPolicySHA256   string                `json:"method_policy_sha256,omitempty"`
	QuorumPolicySHA256   string                `json:"quorum_policy_sha256,omitempty"`
	SourceRevision       string                `json:"source_revision,omitempty"`
	RecipeDigest         string                `json:"recipe_digest,omitempty"`
	AgreedArtifactSHA256 string                `json:"agreed_artifact_sha256,omitempty"`
	K                    int                   `json:"k,omitempty"`
	N                    int                   `json:"n,omitempty"`
	ValidCount           int                   `json:"valid_count,omitempty"`
	AgreeingCount        int                   `json:"agreeing_count,omitempty"`
	DistinctOperators    int                   `json:"distinct_operators,omitempty"`
	DistinctHosts        int                   `json:"distinct_hosts,omitempty"`
	RedactedCount        int                   `json:"redacted_count,omitempty"`
	EncryptedCount       int                   `json:"encrypted_count,omitempty"`
	CreatedAtUTC         string                `json:"created_at_utc,omitempty"`
	ExpiresAtUTC         string                `json:"expires_at_utc,omitempty"`
	Retention            *FarisRetentionPolicy `json:"retention,omitempty"`
	Manifest             *CapsuleManifest      `json:"manifest,omitempty"`
	QuorumPolicy         *QuorumPolicy         `json:"quorum_policy,omitempty"`
	ComparisonBuilders   []capsuleBuilderClaim `json:"-"`
	ActiveRevocations    []RevocationRecord    `json:"-"`
	Issues               []PolicyIssue         `json:"issues,omitempty"`
}

type capsuleBuilderClaim struct {
	BuilderID           string
	Role                string
	SignerID            string
	SignerEd25519SHA256 string
	OperatorID          string
	HostID              string
	Verified            bool
	Revoked             bool
	Expired             bool
}

// VerifyCapsule verifies a .speculum deterministic ZIP archive's bounds,
// manifest.json, canonical tree_sha256, pinned seal.faris Ed25519 signature,
// disclosure/redactions.json & .farix envelopes, policy/method.json &
// policy/quorum.json digests, verdict/comparison.json consistency, revocations,
// expiry, and staleness.
func VerifyCapsule(opts CapsuleVerifyOptions) (CapsuleVerificationResult, error) {
	res := CapsuleVerificationResult{
		Verdict: VerdictUnverifiable,
		Status:  ReportStatusForVerdict(VerdictUnverifiable),
	}
	fail := func(code string, err error) (CapsuleVerificationResult, error) {
		res.Verdict = VerdictUnverifiable
		res.Status = ReportStatusForVerdict(VerdictUnverifiable)
		res.Issues = append(res.Issues, PolicyIssue{Code: code, Detail: err.Error()})
		return res, err
	}

	if len(opts.SealerKeys) == 0 {
		return fail(ReasonSignatureInvalid, fmt.Errorf("%w: at least one pinned sealer key is required", ErrSignatureInvalid))
	}
	for i, k := range opts.SealerKeys {
		if err := validatePublicKey(k); err != nil {
			return fail(ReasonPolicyInvalid, fmt.Errorf("%w: sealer_keys[%d]: %v", ErrInvalidSpec, i, err))
		}
	}
	now := opts.Now
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}

	raw, err := readCapsuleInputBytes(opts.CapsuleBytes, opts.CapsulePath)
	if err != nil {
		return fail(ReasonCapsuleInvalid, err)
	}
	res.CapsuleSHA256 = digestBytes(raw)

	entries, err := readCapsuleZIP(raw)
	if err != nil {
		return fail(ReasonCapsuleInvalid, fmt.Errorf("%w: capsule zip: %v", ErrInvalidFormat, err))
	}
	manifestBytes, ok := entries["manifest.json"]
	if !ok {
		return fail(ReasonCapsuleInvalid, fmt.Errorf("%w: capsule missing manifest.json", ErrInvalidFormat))
	}
	sealBytes, ok := entries["seal.faris"]
	if !ok {
		return fail(ReasonCapsuleInvalid, fmt.Errorf("%w: capsule missing seal.faris", ErrInvalidFormat))
	}
	res.ManifestSHA256 = digestBytes(manifestBytes)

	var (
		sealFile    FarisSignedFile
		sealExpired bool
		sealOK      bool
		lastSealErr error
	)
	for _, key := range opts.SealerKeys {
		sf, exp, err := verifyFarisOverBytes(sealBytes, manifestBytes, key, now)
		if err == nil {
			sealFile = sf
			sealExpired = exp
			sealOK = true
			break
		}
		lastSealErr = err
	}
	if !sealOK {
		return fail(ReasonSignatureInvalid, fmt.Errorf("%w: seal.faris failed pinned key verification: %v", ErrSignatureInvalid, lastSealErr))
	}
	if sealFile.Header.ContentKind != "speculum-capsule" {
		return fail(ReasonCapsuleInvalid, fmt.Errorf("%w: seal.faris content_kind %q must be speculum-capsule", ErrInvalidFormat, sealFile.Header.ContentKind))
	}
	if opts.RequireRetainable && sealFile.Header.Retention != nil && sealFile.Header.Retention.Mode == "ephemeral" {
		return fail(ReasonRetentionViolation, fmt.Errorf("%w: capsule seal prohibits retention (mode=ephemeral)", ErrRetentionViolation))
	}
	res.SignerID = sealFile.Header.SignerID
	res.SignerEd25519SHA256 = sealFile.Header.SignerEd25519SHA256
	res.Retention = sealFile.Header.Retention

	var manifest CapsuleManifest
	if err := decodeStrictJSON(manifestBytes, &manifest); err != nil {
		return fail(ReasonCapsuleInvalid, fmt.Errorf("%w: manifest.json: %v", ErrInvalidFormat, err))
	}
	manifestExpired, redactedCount, encryptedCount, err := validateCapsuleManifest(manifest, entries, now)
	if err != nil {
		return fail(ReasonCapsuleInvalid, err)
	}
	res.Manifest = &manifest
	res.TreeSHA256 = manifest.TreeSHA256
	res.DisclosureMode = manifest.DisclosureMode
	res.Method = manifest.Method
	res.MethodPolicySHA256 = manifest.MethodPolicySHA256
	res.QuorumPolicySHA256 = manifest.QuorumPolicySHA256
	res.SourceRevision = manifest.SourceRevision
	res.RecipeDigest = manifest.RecipeDigest
	res.RedactedCount = redactedCount
	res.EncryptedCount = encryptedCount
	res.CreatedAtUTC = manifest.CreatedAtUTC
	res.ExpiresAtUTC = manifest.ExpiresAtUTC
	if manifest.Retention != nil {
		if opts.RequireRetainable && manifest.Retention.Mode == "ephemeral" {
			return fail(ReasonRetentionViolation, fmt.Errorf("%w: capsule manifest prohibits retention (mode=ephemeral)", ErrRetentionViolation))
		}
		res.Retention = manifest.Retention
	}

	if opts.ExpectedMethod != "" && manifest.Method != opts.ExpectedMethod {
		return fail(ReasonMethodMismatch, fmt.Errorf("%w: capsule method %q != expected %q", ErrInvalidSpec, manifest.Method, opts.ExpectedMethod))
	}
	if opts.ExpectedMethodPolicySHA256 != "" && manifest.MethodPolicySHA256 != opts.ExpectedMethodPolicySHA256 {
		return fail(ReasonMethodMismatch, fmt.Errorf("%w: capsule method_policy_sha256 %q != expected %q", ErrInvalidSpec, manifest.MethodPolicySHA256, opts.ExpectedMethodPolicySHA256))
	}
	if opts.ExpectedSourceRevision != "" && manifest.SourceRevision != opts.ExpectedSourceRevision {
		return fail(ReasonInputMismatch, fmt.Errorf("%w: capsule source_revision %q != expected %q", ErrInvalidSpec, manifest.SourceRevision, opts.ExpectedSourceRevision))
	}
	if opts.ExpectedRecipeDigest != "" && manifest.RecipeDigest != opts.ExpectedRecipeDigest {
		return fail(ReasonInputMismatch, fmt.Errorf("%w: capsule recipe_digest %q != expected %q", ErrInvalidSpec, manifest.RecipeDigest, opts.ExpectedRecipeDigest))
	}
	if opts.RequireEncrypted && (manifest.DisclosureMode != "encrypted" || encryptedCount == 0) {
		return fail(ReasonDisclosureDenied, fmt.Errorf("%w: policy requires encrypted capsule evidence", ErrInvalidSpec))
	}

	if mpBytes, ok := entries["policy/method.json"]; ok {
		canonMP, err := canonicalizeMethodPolicyJSON(mpBytes, manifest.Method)
		if err != nil {
			return fail(ReasonCapsuleInvalid, err)
		}
		if digestBytes(mpBytes) != manifest.MethodPolicySHA256 && digestBytes(canonMP) != manifest.MethodPolicySHA256 {
			return fail(ReasonMethodMismatch, fmt.Errorf("%w: policy/method.json digest disagrees with manifest.method_policy_sha256", ErrTampered))
		}
	}
	if qpBytes, ok := entries["policy/quorum.json"]; ok {
		var qp QuorumPolicy
		if err := decodeStrictJSON(qpBytes, &qp); err != nil {
			return fail(ReasonCapsuleInvalid, fmt.Errorf("%w: policy/quorum.json: %v", ErrInvalidFormat, err))
		}
		qpDigest, err := qp.Digest()
		if err != nil {
			return fail(ReasonPolicyInvalid, err)
		}
		if qpDigest != manifest.QuorumPolicySHA256 && digestBytes(qpBytes) != manifest.QuorumPolicySHA256 {
			return fail(ReasonCapsuleInvalid, fmt.Errorf("%w: policy/quorum.json digest disagrees with manifest.quorum_policy_sha256", ErrTampered))
		}
		res.QuorumPolicy = &qp
		res.K = qp.K
		res.N = qp.N
	}
	if compBytes, ok := entries["verdict/comparison.json"]; ok {
		if err := verifyCapsuleComparisonJSON(compBytes, manifest, &res); err != nil {
			return fail(ReasonCapsuleInvalid, err)
		}
	}

	var allRevs []RevocationRecord
	allRevs = append(allRevs, opts.Revocations...)
	for _, e := range manifest.Entries {
		if !e.Redacted && !e.Encrypted && strings.HasPrefix(e.Path, "revocations/") && strings.HasSuffix(e.Path, ".json") {
			var rec RevocationRecord
			if err := decodeStrictJSON(entries[e.Path], &rec); err != nil {
				return fail(ReasonCapsuleInvalid, fmt.Errorf("%w: %s: %v", ErrInvalidFormat, e.Path, err))
			}
			allRevs = append(allRevs, rec)
		}
	}
	var activeRevs []RevocationRecord
	for idx, rec := range allRevs {
		eff, err := VerifyRevocation(rec, opts.RevocationKeys)
		if err != nil {
			return fail(ReasonSignatureInvalid, fmt.Errorf("revocation[%d]: %w", idx, err))
		}
		if !now.Before(eff) {
			activeRevs = append(activeRevs, rec)
		}
	}
	res.ActiveRevocations = activeRevs
	for _, rec := range activeRevs {
		if revocationMatchesCapsuleTarget(rec, res, sealFile.Header, manifest) {
			res.Verdict = VerdictRevoked
			res.Status = ReportStatusForVerdict(VerdictRevoked)
			res.Issues = append(res.Issues, PolicyIssue{Code: ReasonRevoked, Detail: fmt.Sprintf("revoked (%s): %s", rec.Payload.TargetKind, rec.Payload.Reason)})
			return res, fmt.Errorf("%w: %s", ErrRevoked, rec.Payload.Reason)
		}
	}
	if reason, revoked := evaluateCapsuleBuilderRevocations(activeRevs, &res); revoked {
		res.Verdict = VerdictRevoked
		res.Status = ReportStatusForVerdict(VerdictRevoked)
		res.Issues = append(res.Issues, PolicyIssue{Code: ReasonRevoked, Detail: reason})
		return res, fmt.Errorf("%w: %s", ErrRevoked, reason)
	}

	maxAgeExpired := false
	if opts.MaxAgeSeconds > 0 {
		createdAt, err := parseCanonicalUTC(manifest.CreatedAtUTC)
		if err != nil {
			return fail(ReasonCapsuleInvalid, err)
		}
		if now.Sub(createdAt) >= time.Duration(opts.MaxAgeSeconds)*time.Second {
			maxAgeExpired = true
		}
	}
	if sealExpired || manifestExpired || maxAgeExpired {
		res.Verdict = VerdictExpired
		res.Status = ReportStatusForVerdict(VerdictExpired)
		res.Issues = append(res.Issues, PolicyIssue{Code: ReasonExpired, Detail: "capsule, seal, or max_age window elapsed"})
		return res, fmt.Errorf("%w: capsule expired", ErrExpired)
	}
	if strings.TrimSpace(opts.StaleReason) != "" {
		res.Verdict = VerdictStale
		res.Status = ReportStatusForVerdict(VerdictStale)
		res.Issues = append(res.Issues, PolicyIssue{Code: ReasonStale, Detail: strings.TrimSpace(opts.StaleReason)})
		return res, nil
	}

	res.Verdict = manifest.Verdict
	res.Status = ReportStatusForVerdict(manifest.Verdict)
	return res, nil
}

func readCapsuleInputBytes(raw []byte, filePath string) ([]byte, error) {
	if len(raw) > 0 && filePath != "" {
		return nil, fmt.Errorf("%w: specify either capsule_bytes or capsule_path, not both", ErrInvalidFormat)
	}
	if len(raw) > 0 {
		if len(raw) > maxCapsuleTotalBytes {
			return nil, fmt.Errorf("%w: capsule exceeds max size %d", ErrInvalidFormat, maxCapsuleTotalBytes)
		}
		return raw, nil
	}
	if filePath == "" {
		return nil, fmt.Errorf("%w: capsule bytes or path required", ErrInvalidFormat)
	}
	info, err := os.Lstat(filePath)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: capsule path is not a regular file", ErrInvalidFormat)
	}
	if info.Size() <= 0 || info.Size() > maxCapsuleTotalBytes {
		return nil, fmt.Errorf("%w: capsule file size %d out of bounds", ErrInvalidFormat, info.Size())
	}
	f, err := os.Open(filePath)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxCapsuleTotalBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxCapsuleTotalBytes {
		return nil, fmt.Errorf("%w: capsule exceeds max size", ErrInvalidFormat)
	}
	return data, nil
}

func readCapsuleZIP(raw []byte) (map[string][]byte, error) {
	zr, err := zip.NewReader(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		return nil, err
	}
	if len(zr.File) == 0 || len(zr.File) > maxCapsuleEntries {
		return nil, fmt.Errorf("capsule entry count %d outside [1, %d]", len(zr.File), maxCapsuleEntries)
	}
	out := make(map[string][]byte, len(zr.File))
	var total int64
	for _, f := range zr.File {
		if f.NonUTF8 {
			return nil, fmt.Errorf("non-utf8 zip entry %q", f.Name)
		}
		if err := validateCapsuleRelPath(f.Name); err != nil {
			return nil, err
		}
		if f.FileInfo().IsDir() || strings.HasSuffix(f.Name, "/") {
			return nil, fmt.Errorf("unexpected directory entry %q", f.Name)
		}
		if !f.Mode().IsRegular() {
			return nil, fmt.Errorf("non-regular zip entry %q", f.Name)
		}
		if _, dup := out[f.Name]; dup {
			return nil, fmt.Errorf("duplicate zip entry %q", f.Name)
		}
		if f.UncompressedSize64 > maxCapsuleEntryBytes {
			return nil, fmt.Errorf("zip entry %q exceeds max size", f.Name)
		}
		rc, err := f.Open()
		if err != nil {
			return nil, err
		}
		data, err := io.ReadAll(io.LimitReader(rc, maxCapsuleEntryBytes+1))
		closeErr := rc.Close()
		if err != nil {
			return nil, err
		}
		if closeErr != nil {
			return nil, closeErr
		}
		if int64(len(data)) > maxCapsuleEntryBytes || uint64(len(data)) != f.UncompressedSize64 {
			return nil, fmt.Errorf("zip entry %q size mismatch", f.Name)
		}
		total += int64(len(data))
		if total > maxCapsuleTotalBytes {
			return nil, errors.New("capsule total uncompressed bytes exceeds limit")
		}
		out[f.Name] = data
	}
	return out, nil
}

func validateCapsuleRelPath(p string) error {
	if p == "" || p == "." || p == ".." {
		return fmt.Errorf("invalid capsule path %q", p)
	}
	if strings.HasPrefix(p, "/") || strings.Contains(p, "\\") || strings.ContainsRune(p, 0) {
		return fmt.Errorf("invalid capsule path %q", p)
	}
	if path.Clean(p) != p {
		return fmt.Errorf("noncanonical capsule path %q", p)
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("invalid capsule path segment in %q", p)
		}
	}
	return nil
}

func validateCapsuleManifest(m CapsuleManifest, entries map[string][]byte, now time.Time) (expired bool, redactedCount, encryptedCount int, err error) {
	if m.Schema != CapsuleManifestSchema {
		return false, 0, 0, fmt.Errorf("%w: unexpected manifest schema %q", ErrInvalidFormat, m.Schema)
	}
	if err := validateTextField("capsule_id", m.CapsuleID, 256, false); err != nil {
		return false, 0, 0, fmt.Errorf("%w: %v", ErrInvalidFormat, err)
	}
	if m.ParentCapsuleSHA256 != "" && speculum.ValidateSHA256(m.ParentCapsuleSHA256) != nil {
		return false, 0, 0, fmt.Errorf("%w: invalid parent_capsule_sha256", ErrInvalidFormat)
	}
	created, err := parseCanonicalUTC(m.CreatedAtUTC)
	if err != nil {
		return false, 0, 0, fmt.Errorf("%w: manifest created_at_utc: %v", ErrInvalidFormat, err)
	}
	if err := validateFarisRetention(m.Retention, created); err != nil {
		return false, 0, 0, err
	}
	if m.ExpiresAtUTC != "" {
		exp, err := parseCanonicalUTC(m.ExpiresAtUTC)
		if err != nil {
			return false, 0, 0, fmt.Errorf("%w: manifest expires_at_utc: %v", ErrInvalidFormat, err)
		}
		if !exp.After(created) {
			return false, 0, 0, fmt.Errorf("%w: manifest expires_at_utc must be after created_at_utc", ErrInvalidFormat)
		}
		if !now.Before(exp) {
			expired = true
		}
	}
	switch m.DisclosureMode {
	case "full", "redacted", "encrypted":
	default:
		return false, 0, 0, fmt.Errorf("%w: invalid disclosure_mode %q", ErrInvalidFormat, m.DisclosureMode)
	}
	if err := validateTextField("source_revision", m.SourceRevision, 256, false); err != nil {
		return false, 0, 0, fmt.Errorf("%w: %v", ErrInvalidFormat, err)
	}
	if speculum.ValidateSHA256(m.RecipeDigest) != nil ||
		ValidateMethod(m.Method) != nil ||
		speculum.ValidateSHA256(m.MethodPolicySHA256) != nil ||
		speculum.ValidateSHA256(m.QuorumPolicySHA256) != nil ||
		speculum.ValidateSHA256(m.TreeSHA256) != nil {
		return false, 0, 0, fmt.Errorf("%w: invalid manifest digests or method", ErrInvalidFormat)
	}
	if !IsValidVerdict(m.Verdict) {
		return false, 0, 0, fmt.Errorf("%w: invalid manifest verdict %q", ErrInvalidFormat, m.Verdict)
	}
	if m.ReportSchema != QuorumReportSchema && m.ReportSchema != ComparisonReportSchema {
		return false, 0, 0, fmt.Errorf("%w: unexpected report_schema %q", ErrInvalidFormat, m.ReportSchema)
	}

	sortedEntries := append([]CapsuleEntry(nil), m.Entries...)
	slices.SortFunc(sortedEntries, func(a, b CapsuleEntry) int {
		return strings.Compare(a.Path, b.Path)
	})
	seenPaths := make(map[string]struct{}, len(sortedEntries))
	expectedZipFiles := make(map[string]CapsuleEntry, len(sortedEntries))
	lines := make([]string, 0, len(sortedEntries))
	for _, e := range sortedEntries {
		if err := validateCapsuleRelPath(e.Path); err != nil {
			return false, 0, 0, fmt.Errorf("%w: %v", ErrInvalidFormat, err)
		}
		if e.Path == "manifest.json" || e.Path == "seal.faris" {
			return false, 0, 0, fmt.Errorf("%w: manifest entries must exclude %q", ErrInvalidFormat, e.Path)
		}
		if _, dup := seenPaths[e.Path]; dup {
			return false, 0, 0, fmt.Errorf("%w: duplicate manifest entry %q", ErrInvalidFormat, e.Path)
		}
		seenPaths[e.Path] = struct{}{}
		if speculum.ValidateSHA256(e.SHA256) != nil || e.Size < 0 {
			return false, 0, 0, fmt.Errorf("%w: invalid digest/size for %q", ErrInvalidFormat, e.Path)
		}
		switch e.Classification {
		case "public", "restricted", "redacted":
		default:
			return false, 0, 0, fmt.Errorf("%w: invalid classification %q for %q", ErrInvalidFormat, e.Classification, e.Path)
		}
		if e.Redacted && e.Encrypted {
			return false, 0, 0, fmt.Errorf("%w: entry %q cannot be both redacted and encrypted", ErrInvalidFormat, e.Path)
		}
		var stateTok string
		switch {
		case e.Redacted:
			redactedCount++
			if m.DisclosureMode == "full" {
				return false, 0, 0, fmt.Errorf("%w: redacted entry disallowed in full disclosure_mode", ErrInvalidFormat)
			}
			if _, exists := entries[e.Path]; exists {
				return false, 0, 0, fmt.Errorf("%w: redacted entry %q must be absent from zip", ErrTampered, e.Path)
			}
			stateTok = "redacted"
		case e.Encrypted:
			encryptedCount++
			if m.DisclosureMode == "full" {
				return false, 0, 0, fmt.Errorf("%w: encrypted entry disallowed in full disclosure_mode", ErrInvalidFormat)
			}
			if _, exists := entries[e.Path]; exists {
				return false, 0, 0, fmt.Errorf("%w: plaintext %q must be absent when encrypted", ErrTampered, e.Path)
			}
			if e.EncryptedPath != e.Path+".farix" || speculum.ValidateSHA256(e.EncryptedSHA256) != nil {
				return false, 0, 0, fmt.Errorf("%w: invalid encrypted metadata for %q", ErrInvalidFormat, e.Path)
			}
			if _, dup := expectedZipFiles[e.EncryptedPath]; dup {
				return false, 0, 0, fmt.Errorf("%w: duplicate zip path %q", ErrInvalidFormat, e.EncryptedPath)
			}
			expectedZipFiles[e.EncryptedPath] = e
			stateTok = "encrypted:" + e.EncryptedSHA256
		default:
			if _, dup := expectedZipFiles[e.Path]; dup {
				return false, 0, 0, fmt.Errorf("%w: duplicate zip path %q", ErrInvalidFormat, e.Path)
			}
			expectedZipFiles[e.Path] = e
			stateTok = "present"
		}
		lines = append(lines, fmt.Sprintf("%s:%s:%d:%s", e.Path, e.SHA256, e.Size, stateTok))
	}

	treeSum := sha256.Sum256([]byte(capsuleTreeDomain + strings.Join(lines, "\n")))
	if hex.EncodeToString(treeSum[:]) != m.TreeSHA256 {
		return false, 0, 0, fmt.Errorf("%w: manifest tree_sha256 mismatch", ErrTampered)
	}

	for name := range entries {
		if name == "manifest.json" || name == "seal.faris" {
			continue
		}
		if _, ok := expectedZipFiles[name]; !ok {
			return false, 0, 0, fmt.Errorf("%w: undeclared zip entry %q", ErrTampered, name)
		}
	}
	for zipPath, e := range expectedZipFiles {
		data, ok := entries[zipPath]
		if !ok {
			return false, 0, 0, fmt.Errorf("%w: missing expected zip entry %q", ErrTampered, zipPath)
		}
		gotHex := digestBytes(data)
		if e.Encrypted {
			if err := validateFarixEnvelope(data); err != nil {
				return false, 0, 0, fmt.Errorf("encrypted entry %q: %w", zipPath, err)
			}
			if gotHex != e.EncryptedSHA256 {
				return false, 0, 0, fmt.Errorf("%w: encrypted entry %q SHA-256 mismatch", ErrTampered, zipPath)
			}
		} else {
			if int64(len(data)) != e.Size || gotHex != e.SHA256 {
				return false, 0, 0, fmt.Errorf("%w: entry %q size or SHA-256 mismatch", ErrTampered, zipPath)
			}
		}
	}

	if redactedCount > 0 || encryptedCount > 0 || entries["disclosure/redactions.json"] != nil {
		redBytes, ok := entries["disclosure/redactions.json"]
		if !ok {
			return false, 0, 0, fmt.Errorf("%w: missing disclosure/redactions.json for non-full capsule", ErrInvalidFormat)
		}
		var rf RedactionsFile
		if err := decodeStrictJSON(redBytes, &rf); err != nil {
			return false, 0, 0, fmt.Errorf("%w: disclosure/redactions.json: %v", ErrInvalidFormat, err)
		}
		if rf.Schema != RedactionsSchema {
			return false, 0, 0, fmt.Errorf("%w: unexpected redactions schema %q", ErrInvalidFormat, rf.Schema)
		}
		switch rf.Mode {
		case "public_metadata", "encrypted_recipients", "slot_allowlist":
		default:
			return false, 0, 0, fmt.Errorf("%w: invalid redactions mode %q", ErrInvalidFormat, rf.Mode)
		}
		byPath := make(map[string]RedactionEntry, len(rf.Entries))
		for _, re := range rf.Entries {
			if _, dup := byPath[re.Path]; dup {
				return false, 0, 0, fmt.Errorf("%w: duplicate redaction entry %q", ErrInvalidFormat, re.Path)
			}
			byPath[re.Path] = re
		}
		matchedPaths := make(map[string]struct{}, redactedCount+encryptedCount)
		for _, e := range sortedEntries {
			if !e.Redacted && !e.Encrypted {
				continue
			}
			re, ok := byPath[e.Path]
			if !ok {
				return false, 0, 0, fmt.Errorf("%w: missing redaction record for %q", ErrInvalidFormat, e.Path)
			}
			if re.CommitmentSHA256 != e.SHA256 || re.OriginalSize != e.Size {
				return false, 0, 0, fmt.Errorf("%w: redaction commitment mismatch for %q", ErrTampered, e.Path)
			}
			if e.Redacted && re.Mode != "redacted" {
				return false, 0, 0, fmt.Errorf("%w: redaction mode mismatch for %q", ErrInvalidFormat, e.Path)
			}
			if e.Encrypted && (re.Mode != "encrypted" || re.EncryptedPath != e.EncryptedPath || re.EncryptedSHA256 != e.EncryptedSHA256) {
				return false, 0, 0, fmt.Errorf("%w: encrypted redaction metadata mismatch for %q", ErrTampered, e.Path)
			}
			matchedPaths[e.Path] = struct{}{}
		}
		if len(matchedPaths) != len(byPath) {
			for _, re := range rf.Entries {
				if _, ok := matchedPaths[re.Path]; !ok {
					return false, 0, 0, fmt.Errorf("%w: unmatched extra redaction entry %q in disclosure/redactions.json", ErrInvalidFormat, re.Path)
				}
			}
		}
	}
	return expired, redactedCount, encryptedCount, nil
}

func verifyCapsuleComparisonJSON(data []byte, manifest CapsuleManifest, res *CapsuleVerificationResult) error {
	if err := rejectDuplicateJSONKeys(data); err != nil {
		return fmt.Errorf("%w: verdict/comparison.json: %v", ErrInvalidFormat, err)
	}
	var report struct {
		Schema               string `json:"schema"`
		Verdict              string `json:"verdict"`
		Method               string `json:"method"`
		MethodPolicySHA256   string `json:"method_policy_sha256"`
		SourceRevision       string `json:"source_revision"`
		RecipeDigest         string `json:"recipe_digest"`
		AgreedArtifactSHA256 string `json:"agreed_artifact_sha256"`
		K                    int    `json:"k"`
		N                    int    `json:"n"`
		ValidCount           int    `json:"valid_count"`
		AgreeingCount        int    `json:"agreeing_count"`
		DistinctOperators    int    `json:"distinct_operators"`
		DistinctHosts        int    `json:"distinct_hosts"`
		Builders             []struct {
			BuilderID   string `json:"builder_id"`
			Role        string `json:"role"`
			OperatorID  string `json:"operator_id"`
			HostID      string `json:"host_id"`
			Verified    bool   `json:"verified"`
			Revoked     bool   `json:"revoked"`
			Expired     bool   `json:"expired"`
			Attestation struct {
				SignerID            string `json:"signer_id"`
				SignerEd25519SHA256 string `json:"signer_ed25519_sha256"`
			} `json:"attestation"`
		} `json:"builders"`
		AttestationA struct {
			SignerID            string `json:"signer_id"`
			SignerEd25519SHA256 string `json:"signer_ed25519_sha256"`
			OperatorID          string `json:"operator_id"`
			HostID              string `json:"host_id"`
			ArtifactSHA256      string `json:"artifact_sha256"`
			Verified            bool   `json:"verified"`
		} `json:"attestation_a"`
		AttestationB struct {
			SignerID            string `json:"signer_id"`
			SignerEd25519SHA256 string `json:"signer_ed25519_sha256"`
			OperatorID          string `json:"operator_id"`
			HostID              string `json:"host_id"`
			ArtifactSHA256      string `json:"artifact_sha256"`
			Verified            bool   `json:"verified"`
		} `json:"attestation_b"`
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	if err := dec.Decode(&report); err != nil {
		return fmt.Errorf("%w: decode verdict/comparison.json: %v", ErrInvalidFormat, err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return fmt.Errorf("%w: trailing JSON in verdict/comparison.json", ErrInvalidFormat)
	}
	if report.Schema != manifest.ReportSchema {
		return fmt.Errorf("%w: comparison schema %q != manifest report_schema %q", ErrTampered, report.Schema, manifest.ReportSchema)
	}
	if report.Verdict != manifest.Verdict {
		return fmt.Errorf("%w: comparison verdict %q != manifest verdict %q", ErrTampered, report.Verdict, manifest.Verdict)
	}
	if report.SourceRevision != "" && report.SourceRevision != manifest.SourceRevision {
		return fmt.Errorf("%w: comparison source_revision disagrees with manifest", ErrTampered)
	}
	if report.RecipeDigest != "" && report.RecipeDigest != manifest.RecipeDigest {
		return fmt.Errorf("%w: comparison recipe_digest disagrees with manifest", ErrTampered)
	}
	if report.Schema == QuorumReportSchema {
		if report.Method != manifest.Method || report.MethodPolicySHA256 != manifest.MethodPolicySHA256 {
			return fmt.Errorf("%w: quorum comparison method or policy disagrees with manifest", ErrTampered)
		}
	} else {
		if report.Method != "" && report.Method != manifest.Method {
			return fmt.Errorf("%w: comparison method disagrees with manifest", ErrTampered)
		}
		if report.MethodPolicySHA256 != "" && report.MethodPolicySHA256 != manifest.MethodPolicySHA256 {
			return fmt.Errorf("%w: comparison method_policy_sha256 disagrees with manifest", ErrTampered)
		}
	}
	agreed := report.AgreedArtifactSHA256
	if agreed == "" && manifest.Verdict == VerdictReproduced && report.AttestationA.ArtifactSHA256 != "" {
		agreed = report.AttestationA.ArtifactSHA256
	}
	if agreed != "" && speculum.ValidateSHA256(agreed) != nil {
		return fmt.Errorf("%w: invalid agreed_artifact_sha256 in verdict/comparison.json", ErrInvalidFormat)
	}
	res.AgreedArtifactSHA256 = agreed
	if report.K > 0 {
		res.K = report.K
	}
	if report.N > 0 {
		res.N = report.N
	}
	res.ValidCount = report.ValidCount
	res.AgreeingCount = report.AgreeingCount
	res.DistinctOperators = report.DistinctOperators
	res.DistinctHosts = report.DistinctHosts
	qpEdBySigner := make(map[string]string)
	qpEdByID := make(map[string]string)
	if res.QuorumPolicy != nil {
		for _, bp := range res.QuorumPolicy.Builders {
			fp := speculum.Ed25519Fingerprint(bp.Key.Signing)
			qpEdBySigner[bp.Key.ID()] = fp
			qpEdByID[bp.BuilderID] = fp
		}
	}
	for _, b := range report.Builders {
		edFP := b.Attestation.SignerEd25519SHA256
		if edFP == "" && b.Attestation.SignerID != "" {
			edFP = qpEdBySigner[b.Attestation.SignerID]
		}
		if edFP == "" && b.BuilderID != "" {
			edFP = qpEdByID[b.BuilderID]
		}
		res.ComparisonBuilders = append(res.ComparisonBuilders, capsuleBuilderClaim{
			BuilderID:           b.BuilderID,
			Role:                b.Role,
			SignerID:            b.Attestation.SignerID,
			SignerEd25519SHA256: edFP,
			OperatorID:          b.OperatorID,
			HostID:              b.HostID,
			Verified:            b.Verified,
			Revoked:             b.Revoked,
			Expired:             b.Expired,
		})
	}
	if len(res.ComparisonBuilders) == 0 && (report.AttestationA.SignerID != "" || report.AttestationB.SignerID != "") {
		if report.AttestationA.SignerID != "" {
			edFP := report.AttestationA.SignerEd25519SHA256
			if edFP == "" {
				edFP = qpEdBySigner[report.AttestationA.SignerID]
			}
			res.ComparisonBuilders = append(res.ComparisonBuilders, capsuleBuilderClaim{
				BuilderID:           "attestation_a",
				Role:                "owner",
				SignerID:            report.AttestationA.SignerID,
				SignerEd25519SHA256: edFP,
				OperatorID:          report.AttestationA.OperatorID,
				HostID:              report.AttestationA.HostID,
				Verified:            report.AttestationA.Verified || manifest.Verdict == VerdictReproduced,
			})
		}
		if report.AttestationB.SignerID != "" {
			edFP := report.AttestationB.SignerEd25519SHA256
			if edFP == "" {
				edFP = qpEdBySigner[report.AttestationB.SignerID]
			}
			res.ComparisonBuilders = append(res.ComparisonBuilders, capsuleBuilderClaim{
				BuilderID:           "attestation_b",
				Role:                "witness",
				SignerID:            report.AttestationB.SignerID,
				SignerEd25519SHA256: edFP,
				OperatorID:          report.AttestationB.OperatorID,
				HostID:              report.AttestationB.HostID,
				Verified:            report.AttestationB.Verified || manifest.Verdict == VerdictReproduced,
			})
		}
	}
	return nil
}

func revocationMatchesCapsuleTarget(rec RevocationRecord, res CapsuleVerificationResult, seal FarisSignedHeader, manifest CapsuleManifest) bool {
	v := rec.Payload.TargetValue
	switch rec.Payload.TargetKind {
	case "capsule_sha256":
		return v == res.CapsuleSHA256 || v == res.ManifestSHA256 || v == manifest.TreeSHA256
	case "recipe_digest":
		return v == manifest.RecipeDigest
	case "signer_id":
		return v == seal.SignerID
	case "ed25519_sha256":
		return v == seal.SignerEd25519SHA256
	case "artifact_sha256":
		return res.AgreedArtifactSHA256 != "" && v == res.AgreedArtifactSHA256
	default:
		return false
	}
}

func revocationsMatchKeyIdentity(revs []RevocationRecord, signerID, ed25519SHA256 string) (string, bool) {
	for _, rec := range revs {
		switch rec.Payload.TargetKind {
		case "signer_id":
			if signerID != "" && rec.Payload.TargetValue == signerID {
				return fmt.Sprintf("revoked (signer_id): %s", rec.Payload.Reason), true
			}
		case "ed25519_sha256":
			if ed25519SHA256 != "" && rec.Payload.TargetValue == ed25519SHA256 {
				return fmt.Sprintf("revoked (ed25519_sha256): %s", rec.Payload.Reason), true
			}
		}
	}
	return "", false
}

// evaluateCapsuleBuilderRevocations applies active signer_id and ed25519_sha256
// revocations against capsule quorum/comparison builders while respecting
// k-of-n quorum tolerance for non-owner witnesses.
func evaluateCapsuleBuilderRevocations(activeRevs []RevocationRecord, res *CapsuleVerificationResult) (string, bool) {
	if len(activeRevs) == 0 {
		return "", false
	}
	var (
		ownerRevoked bool
		revokedCount int
		lastReason   string
	)
	revokedByBuilderID := make(map[string]bool)
	revokedBySignerID := make(map[string]bool)

	if res.QuorumPolicy != nil && len(res.QuorumPolicy.Builders) > 0 {
		for _, bp := range res.QuorumPolicy.Builders {
			sid := bp.Key.ID()
			edFP := speculum.Ed25519Fingerprint(bp.Key.Signing)
			if reason, hit := revocationsMatchKeyIdentity(activeRevs, sid, edFP); hit {
				revokedCount++
				revokedByBuilderID[bp.BuilderID] = true
				revokedBySignerID[sid] = true
				lastReason = reason
				if firstNonEmptyStr(bp.Role, "witness") == "owner" {
					ownerRevoked = true
				}
			}
		}
		remainingVerified := 0
		for i := range res.ComparisonBuilders {
			cb := &res.ComparisonBuilders[i]
			if revokedByBuilderID[cb.BuilderID] || revokedBySignerID[cb.SignerID] {
				cb.Revoked = true
			} else if reason, hit := revocationsMatchKeyIdentity(activeRevs, cb.SignerID, cb.SignerEd25519SHA256); hit {
				cb.Revoked = true
				revokedCount++
				lastReason = reason
				if firstNonEmptyStr(cb.Role, "witness") == "owner" {
					ownerRevoked = true
				}
			}
			if cb.Verified && !cb.Revoked && !cb.Expired {
				remainingVerified++
			}
		}
		if ownerRevoked || (revokedCount > 0 && res.QuorumPolicy.N-revokedCount < res.QuorumPolicy.K) ||
			(revokedCount > 0 && len(res.ComparisonBuilders) > 0 && remainingVerified < res.QuorumPolicy.K) {
			return lastReason, true
		}
		return "", false
	}

	remainingVerified := 0
	for i := range res.ComparisonBuilders {
		cb := &res.ComparisonBuilders[i]
		if reason, hit := revocationsMatchKeyIdentity(activeRevs, cb.SignerID, cb.SignerEd25519SHA256); hit {
			cb.Revoked = true
			revokedCount++
			lastReason = reason
			if firstNonEmptyStr(cb.Role, "witness") == "owner" {
				ownerRevoked = true
			}
		}
		if cb.Verified && !cb.Revoked && !cb.Expired {
			remainingVerified++
		}
	}
	if revokedCount == 0 {
		return "", false
	}
	if res.K > 0 && res.N > 0 {
		if ownerRevoked || res.N-revokedCount < res.K || remainingVerified < res.K {
			return lastReason, true
		}
		return "", false
	}
	return lastReason, true
}

func mergePublicKeys(a, b []nex.Public) []nex.Public {
	if len(a) == 0 && len(b) == 0 {
		return nil
	}
	out := make([]nex.Public, 0, len(a)+len(b))
	seen := make(map[string]struct{}, len(a)+len(b))
	for _, list := range [][]nex.Public{a, b} {
		for _, k := range list {
			if validatePublicKey(k) != nil {
				out = append(out, k)
				continue
			}
			id := k.ID()
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			out = append(out, clonePublic(k))
		}
	}
	return out
}

func firstNonEmptyStr(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}
