package reproduction

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/speculum"
)

// MetricEntry is a finite named metric carried in numerical or statistical receipts.
type MetricEntry struct {
	Name  string  `json:"name"`
	Value float64 `json:"value"`
}

// CapsuleReceiptPayload is the canonical signed JSON body inside a builder's
// .faris capsule receipt (schema "nectere/capsule-receipt/v1").
type CapsuleReceiptPayload struct {
	Schema             string        `json:"schema"`
	BuilderID          string        `json:"builder_id"`
	Role               string        `json:"role,omitempty"`
	OperatorID         string        `json:"operator_id,omitempty"`
	HostID             string        `json:"host_id,omitempty"`
	IsolationDomain    string        `json:"isolation_domain,omitempty"`
	SourceRevision     string        `json:"source_revision"`
	RecipeDigest       string        `json:"recipe_digest"`
	Method             string        `json:"method"`
	MethodPolicySHA256 string        `json:"method_policy_sha256,omitempty"`
	ArtifactName       string        `json:"artifact_name,omitempty"`
	ArtifactSHA256     string        `json:"artifact_sha256,omitempty"`
	ArtifactSize       int64         `json:"artifact_size,omitempty"`
	MethodDigest       string        `json:"method_digest,omitempty"`
	NumericMetrics     []MetricEntry `json:"numeric_metrics,omitempty"`
	StatSampleCount    int           `json:"stat_sample_count,omitempty"`
	StatMetrics        []MetricEntry `json:"stat_metrics,omitempty"`
	CapsuleSHA256      string        `json:"capsule_sha256,omitempty"`
	ManifestSHA256     string        `json:"manifest_sha256,omitempty"`
	TreeSHA256         string        `json:"tree_sha256,omitempty"`
	DisclosureMode     string        `json:"disclosure_mode,omitempty"`
	Encrypted          bool          `json:"encrypted,omitempty"`
	Verdict            string        `json:"verdict,omitempty"`
	StaleReason        string        `json:"stale_reason,omitempty"`
	Indeterminate      bool          `json:"indeterminate,omitempty"`
	CreatedAtUTC       string        `json:"created_at_utc,omitempty"`
	ExpiresAtUTC       string        `json:"expires_at_utc,omitempty"`
}

// CapsuleReceiptOptions configures VerifyCapsuleReceipt.
type CapsuleReceiptOptions struct {
	DetachedPayload            []byte
	Now                        time.Time
	ExpectedMethod             string
	ExpectedMethodPolicySHA256 string
	ExpectedSourceRevision     string
	ExpectedRecipeDigest       string
	MaxAgeSeconds              int64
	RequireEncrypted           bool
	RequireRetainable          bool
	Revocations                []RevocationRecord
	RevocationKeys             []nex.Public
	StaleReason                string
}

// VerifiedCapsuleReceipt contains the cryptographically authenticated fields
// extracted from a signed .faris receipt or .speculum capsule seal.
type VerifiedCapsuleReceipt struct {
	ReceiptSHA256       string                `json:"receipt_sha256"`
	PayloadSchema       string                `json:"payload_schema"`
	Verdict             string                `json:"verdict"`
	SignerID            string                `json:"signer_id"`
	SignerEd25519SHA256 string                `json:"signer_ed25519_sha256"`
	BuilderID           string                `json:"builder_id,omitempty"`
	Role                string                `json:"role,omitempty"`
	OperatorID          string                `json:"operator_id,omitempty"`
	HostID              string                `json:"host_id,omitempty"`
	IsolationDomain     string                `json:"isolation_domain,omitempty"`
	SourceRevision      string                `json:"source_revision,omitempty"`
	RecipeDigest        string                `json:"recipe_digest,omitempty"`
	Method              string                `json:"method,omitempty"`
	MethodPolicySHA256  string                `json:"method_policy_sha256,omitempty"`
	ArtifactName        string                `json:"artifact_name,omitempty"`
	ArtifactSHA256      string                `json:"artifact_sha256,omitempty"`
	ArtifactSize        int64                 `json:"artifact_size,omitempty"`
	MethodDigest        string                `json:"method_digest,omitempty"`
	NumericMetrics      []MetricEntry         `json:"numeric_metrics,omitempty"`
	StatSampleCount     int                   `json:"stat_sample_count,omitempty"`
	StatMetrics         []MetricEntry         `json:"stat_metrics,omitempty"`
	CapsuleSHA256       string                `json:"capsule_sha256,omitempty"`
	ManifestSHA256      string                `json:"manifest_sha256,omitempty"`
	TreeSHA256          string                `json:"tree_sha256,omitempty"`
	DisclosureMode      string                `json:"disclosure_mode,omitempty"`
	Encrypted           bool                  `json:"encrypted,omitempty"`
	RedactedCount       int                   `json:"redacted_count,omitempty"`
	EncryptedCount      int                   `json:"encrypted_count,omitempty"`
	CreatedAtUTC        string                `json:"created_at_utc,omitempty"`
	ExpiresAtUTC        string                `json:"expires_at_utc,omitempty"`
	Retention           *FarisRetentionPolicy `json:"retention,omitempty"`
	StaleReason         string                `json:"stale_reason,omitempty"`
	Indeterminate       bool                  `json:"indeterminate,omitempty"`
	Expired             bool                  `json:"expired,omitempty"`
	Revoked             bool                  `json:"revoked,omitempty"`
	Issues              []PolicyIssue         `json:"issues,omitempty"`
}

// SignCapsuleReceipt signs a canonical nectere/capsule-receipt/v1 payload into
// a .faris ("FARIS1\x00\x01") receipt verifiable by VerifyCapsuleReceipt.
func SignCapsuleReceipt(signer nex.Identity, payload CapsuleReceiptPayload, opts FarisSignOptions) ([]byte, error) {
	if payload.Schema == "" {
		payload.Schema = CapsuleReceiptSchema
	}
	if payload.Schema != CapsuleReceiptSchema {
		return nil, fmt.Errorf("%w: unexpected capsule receipt schema %q", ErrInvalidFormat, payload.Schema)
	}
	if err := validateCapsuleReceiptPayload(payload); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	if opts.ContentKind == "" {
		opts.ContentKind = "attestation"
	}
	return SignFaris(signer, raw, opts)
}

func validateCapsuleReceiptPayload(p CapsuleReceiptPayload) error {
	if err := validateTextField("builder_id", p.BuilderID, 256, false); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidFormat, err)
	}
	if p.Role != "" {
		if err := validateBuilderRole(p.Role); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidFormat, err)
		}
	}
	if err := validateTextField("operator_id", p.OperatorID, 256, true); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidFormat, err)
	}
	if err := validateTextField("host_id", p.HostID, 256, true); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidFormat, err)
	}
	if err := validateTextField("isolation_domain", p.IsolationDomain, 256, true); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidFormat, err)
	}
	if err := validateTextField("source_revision", p.SourceRevision, 256, false); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidFormat, err)
	}
	if speculum.ValidateSHA256(p.RecipeDigest) != nil {
		return fmt.Errorf("%w: recipe_digest must be lowercase SHA-256", ErrInvalidFormat)
	}
	if err := ValidateMethod(p.Method); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidFormat, err)
	}
	if p.MethodPolicySHA256 != "" && speculum.ValidateSHA256(p.MethodPolicySHA256) != nil {
		return fmt.Errorf("%w: method_policy_sha256 must be lowercase SHA-256", ErrInvalidFormat)
	}
	if p.ArtifactSHA256 != "" && speculum.ValidateSHA256(p.ArtifactSHA256) != nil {
		return fmt.Errorf("%w: artifact_sha256 must be lowercase SHA-256", ErrInvalidFormat)
	}
	if p.ArtifactSize < 0 {
		return fmt.Errorf("%w: negative artifact_size", ErrInvalidFormat)
	}
	if p.MethodDigest != "" && speculum.ValidateSHA256(p.MethodDigest) != nil {
		return fmt.Errorf("%w: method_digest must be lowercase SHA-256", ErrInvalidFormat)
	}
	if p.CapsuleSHA256 != "" && speculum.ValidateSHA256(p.CapsuleSHA256) != nil {
		return fmt.Errorf("%w: capsule_sha256 must be lowercase SHA-256", ErrInvalidFormat)
	}
	if p.ManifestSHA256 != "" && speculum.ValidateSHA256(p.ManifestSHA256) != nil {
		return fmt.Errorf("%w: manifest_sha256 must be lowercase SHA-256", ErrInvalidFormat)
	}
	if p.TreeSHA256 != "" && speculum.ValidateSHA256(p.TreeSHA256) != nil {
		return fmt.Errorf("%w: tree_sha256 must be lowercase SHA-256", ErrInvalidFormat)
	}
	if p.DisclosureMode != "" {
		switch p.DisclosureMode {
		case "full", "redacted", "encrypted":
		default:
			return fmt.Errorf("%w: invalid disclosure_mode %q", ErrInvalidFormat, p.DisclosureMode)
		}
	}
	if p.Verdict != "" && !IsValidVerdict(p.Verdict) {
		return fmt.Errorf("%w: invalid verdict %q", ErrInvalidFormat, p.Verdict)
	}
	if p.StatSampleCount < 0 {
		return fmt.Errorf("%w: negative stat_sample_count", ErrInvalidFormat)
	}
	seenNum := make(map[string]struct{}, len(p.NumericMetrics))
	for _, m := range p.NumericMetrics {
		if err := validateTextField("metric name", m.Name, 128, false); err != nil || math.IsNaN(m.Value) || math.IsInf(m.Value, 0) {
			return fmt.Errorf("%w: invalid numeric metric %q", ErrInvalidFormat, m.Name)
		}
		if _, dup := seenNum[m.Name]; dup {
			return fmt.Errorf("%w: duplicate numeric metric %q", ErrInvalidFormat, m.Name)
		}
		seenNum[m.Name] = struct{}{}
	}
	seenStat := make(map[string]struct{}, len(p.StatMetrics))
	for _, m := range p.StatMetrics {
		if err := validateTextField("metric name", m.Name, 128, false); err != nil || math.IsNaN(m.Value) || math.IsInf(m.Value, 0) {
			return fmt.Errorf("%w: invalid statistical metric %q", ErrInvalidFormat, m.Name)
		}
		if _, dup := seenStat[m.Name]; dup {
			return fmt.Errorf("%w: duplicate statistical metric %q", ErrInvalidFormat, m.Name)
		}
		seenStat[m.Name] = struct{}{}
	}
	if p.CreatedAtUTC != "" {
		if _, err := parseCanonicalUTC(p.CreatedAtUTC); err != nil {
			return fmt.Errorf("%w: created_at_utc: %v", ErrInvalidFormat, err)
		}
	}
	if p.ExpiresAtUTC != "" {
		if _, err := parseCanonicalUTC(p.ExpiresAtUTC); err != nil {
			return fmt.Errorf("%w: expires_at_utc: %v", ErrInvalidFormat, err)
		}
	}
	return nil
}

// VerifyCapsuleReceipt verifies a signed .faris receipt (embedded or detached)
// or a sealed .speculum capsule against a caller-pinned key. It enforces
// cryptographic authenticity, canonical headers, expiry, retention, revocations,
// and explicit host/operator metadata without ever inferring operators or hosts
// from cryptographic keys.
func VerifyCapsuleReceipt(receiptBytes []byte, pinnedKey nex.Public, opts CapsuleReceiptOptions) (VerifiedCapsuleReceipt, error) {
	if len(receiptBytes) == 0 {
		return VerifiedCapsuleReceipt{Verdict: VerdictUnverifiable}, fmt.Errorf("%w: empty receipt bytes", ErrInvalidFormat)
	}
	if err := validatePublicKey(pinnedKey); err != nil {
		return VerifiedCapsuleReceipt{Verdict: VerdictUnverifiable}, fmt.Errorf("%w: pinned key: %v", ErrInvalidFormat, err)
	}
	now := opts.Now
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}

	if bytes.HasPrefix(receiptBytes, []byte(zipLocalFileMagic)) {
		return verifyCapsuleAsReceipt(receiptBytes, pinnedKey, opts, now)
	}

	sf, farisExpired, err := verifyFarisOverBytes(receiptBytes, opts.DetachedPayload, pinnedKey, now)
	if err != nil {
		return VerifiedCapsuleReceipt{
			ReceiptSHA256: digestBytes(receiptBytes),
			Verdict:       VerdictUnverifiable,
			Issues:        []PolicyIssue{{Code: ReasonSignatureInvalid, Detail: err.Error()}},
		}, err
	}

	if opts.RequireRetainable && sf.Header.Retention != nil && sf.Header.Retention.Mode == "ephemeral" {
		err := fmt.Errorf("%w: ephemeral retention prohibits receipt retention", ErrRetentionViolation)
		return VerifiedCapsuleReceipt{
			ReceiptSHA256:       digestBytes(receiptBytes),
			Verdict:             VerdictUnverifiable,
			SignerID:            sf.Header.SignerID,
			SignerEd25519SHA256: sf.Header.SignerEd25519SHA256,
			Retention:           sf.Header.Retention,
			Issues:              []PolicyIssue{{Code: ReasonRetentionViolation, Detail: err.Error()}},
		}, err
	}

	payloadBytes := sf.Payload
	if sf.Flags == FarisFlagDetached {
		payloadBytes = opts.DetachedPayload
	}

	out := VerifiedCapsuleReceipt{
		ReceiptSHA256:       digestBytes(receiptBytes),
		Verdict:             VerdictReproduced,
		SignerID:            sf.Header.SignerID,
		SignerEd25519SHA256: sf.Header.SignerEd25519SHA256,
		CreatedAtUTC:        sf.Header.CreatedAtUTC,
		ExpiresAtUTC:        sf.Header.ExpiresAtUTC,
		Retention:           sf.Header.Retention,
		Expired:             farisExpired,
	}

	if bytes.HasPrefix(payloadBytes, []byte(zipLocalFileMagic)) {
		capRes, capErr := VerifyCapsule(CapsuleVerifyOptions{
			CapsuleBytes:               payloadBytes,
			SealerKeys:                 []nex.Public{pinnedKey},
			Revocations:                opts.Revocations,
			RevocationKeys:             opts.RevocationKeys,
			ExpectedMethod:             opts.ExpectedMethod,
			ExpectedMethodPolicySHA256: opts.ExpectedMethodPolicySHA256,
			ExpectedSourceRevision:     opts.ExpectedSourceRevision,
			ExpectedRecipeDigest:       opts.ExpectedRecipeDigest,
			MaxAgeSeconds:              opts.MaxAgeSeconds,
			RequireEncrypted:           opts.RequireEncrypted,
			RequireRetainable:          opts.RequireRetainable,
			StaleReason:                opts.StaleReason,
			Now:                        now,
		})
		out.PayloadSchema = CapsuleManifestSchema
		out.CapsuleSHA256 = capRes.CapsuleSHA256
		out.ManifestSHA256 = capRes.ManifestSHA256
		out.TreeSHA256 = capRes.TreeSHA256
		out.DisclosureMode = capRes.DisclosureMode
		out.Encrypted = capRes.DisclosureMode == "encrypted" && capRes.EncryptedCount > 0
		out.RedactedCount = capRes.RedactedCount
		out.EncryptedCount = capRes.EncryptedCount
		out.Method = capRes.Method
		out.MethodPolicySHA256 = capRes.MethodPolicySHA256
		out.SourceRevision = capRes.SourceRevision
		out.RecipeDigest = capRes.RecipeDigest
		out.ArtifactSHA256 = capRes.AgreedArtifactSHA256
		out.Verdict = capRes.Verdict
		out.Issues = append(out.Issues, capRes.Issues...)
		if err := applySignedLabels(&out, sf.Header.Labels); err != nil {
			out.Verdict = VerdictUnverifiable
			out.Issues = append(out.Issues, PolicyIssue{Code: ReasonInputMismatch, Detail: err.Error()})
			return out, err
		}
		if capErr != nil {
			out.Revoked = capRes.Verdict == VerdictRevoked
			out.Expired = out.Expired || capRes.Verdict == VerdictExpired
			return out, capErr
		}
		if farisExpired {
			out.Verdict = VerdictExpired
			out.Expired = true
			return out, fmt.Errorf("%w: outer .faris receipt expired at %s", ErrExpired, sf.Header.ExpiresAtUTC)
		}
		return out, nil
	}

	payloadExpired, err := decodeReceiptJSONPayload(payloadBytes, &out, now)
	if err != nil {
		out.Verdict = VerdictUnverifiable
		out.Issues = append(out.Issues, PolicyIssue{Code: ReasonCapsuleInvalid, Detail: err.Error()})
		return out, err
	}
	if payloadExpired {
		out.Expired = true
	}

	if err := applySignedLabels(&out, sf.Header.Labels); err != nil {
		out.Verdict = VerdictUnverifiable
		out.Issues = append(out.Issues, PolicyIssue{Code: ReasonInputMismatch, Detail: err.Error()})
		return out, err
	}

	if opts.ExpectedMethod != "" && out.Method != opts.ExpectedMethod {
		err := fmt.Errorf("%w: receipt method %q != expected %q", ErrInvalidSpec, out.Method, opts.ExpectedMethod)
		out.Verdict = VerdictUnverifiable
		out.Issues = append(out.Issues, PolicyIssue{Code: ReasonMethodMismatch, Detail: err.Error()})
		return out, err
	}
	if opts.ExpectedMethodPolicySHA256 != "" && out.MethodPolicySHA256 != opts.ExpectedMethodPolicySHA256 {
		err := fmt.Errorf("%w: receipt method_policy_sha256 %q != expected %q", ErrInvalidSpec, out.MethodPolicySHA256, opts.ExpectedMethodPolicySHA256)
		out.Verdict = VerdictUnverifiable
		out.Issues = append(out.Issues, PolicyIssue{Code: ReasonMethodMismatch, Detail: err.Error()})
		return out, err
	}
	if opts.ExpectedSourceRevision != "" && out.SourceRevision != opts.ExpectedSourceRevision {
		err := fmt.Errorf("%w: receipt source_revision %q != expected %q", ErrInvalidSpec, out.SourceRevision, opts.ExpectedSourceRevision)
		out.Verdict = VerdictUnverifiable
		out.Issues = append(out.Issues, PolicyIssue{Code: ReasonInputMismatch, Detail: err.Error()})
		return out, err
	}
	if opts.ExpectedRecipeDigest != "" && out.RecipeDigest != opts.ExpectedRecipeDigest {
		err := fmt.Errorf("%w: receipt recipe_digest %q != expected %q", ErrInvalidSpec, out.RecipeDigest, opts.ExpectedRecipeDigest)
		out.Verdict = VerdictUnverifiable
		out.Issues = append(out.Issues, PolicyIssue{Code: ReasonInputMismatch, Detail: err.Error()})
		return out, err
	}
	if opts.RequireEncrypted && !out.Encrypted && out.DisclosureMode != "encrypted" {
		err := fmt.Errorf("%w: policy requires encrypted evidence", ErrInvalidSpec)
		out.Verdict = VerdictUnverifiable
		out.Issues = append(out.Issues, PolicyIssue{Code: ReasonDisclosureDenied, Detail: err.Error()})
		return out, err
	}

	for idx, rec := range opts.Revocations {
		eff, err := VerifyRevocation(rec, opts.RevocationKeys)
		if err != nil {
			out.Verdict = VerdictUnverifiable
			out.Issues = append(out.Issues, PolicyIssue{Code: ReasonSignatureInvalid, Detail: fmt.Sprintf("revocation[%d]: %v", idx, err)})
			return out, err
		}
		if !now.Before(eff) && revocationMatchesReceipt(rec, out) {
			out.Verdict = VerdictRevoked
			out.Revoked = true
			out.Issues = append(out.Issues, PolicyIssue{Code: ReasonRevoked, Detail: fmt.Sprintf("revoked (%s): %s", rec.Payload.TargetKind, rec.Payload.Reason)})
			return out, fmt.Errorf("%w: %s", ErrRevoked, rec.Payload.Reason)
		}
	}

	if opts.MaxAgeSeconds > 0 {
		createdTS := firstNonEmptyStr(out.CreatedAtUTC, sf.Header.CreatedAtUTC)
		createdAt, err := parseCanonicalUTC(createdTS)
		if err != nil {
			out.Verdict = VerdictUnverifiable
			return out, fmt.Errorf("%w: invalid created_at_utc: %v", ErrInvalidFormat, err)
		}
		if now.Sub(createdAt) >= time.Duration(opts.MaxAgeSeconds)*time.Second {
			out.Expired = true
		}
	}

	if out.Expired {
		out.Verdict = VerdictExpired
		out.Issues = append(out.Issues, PolicyIssue{Code: ReasonExpired, Detail: "receipt or policy validity window elapsed"})
		return out, fmt.Errorf("%w: receipt expired", ErrExpired)
	}
	if reason := strings.TrimSpace(firstNonEmptyStr(opts.StaleReason, out.StaleReason)); reason != "" {
		out.StaleReason = reason
		out.Verdict = VerdictStale
		out.Issues = append(out.Issues, PolicyIssue{Code: ReasonStale, Detail: reason})
		return out, nil
	}
	if out.Indeterminate && out.Verdict == VerdictReproduced {
		out.Verdict = VerdictInconclusive
	}
	return out, nil
}

func verifyCapsuleAsReceipt(capsuleBytes []byte, pinnedKey nex.Public, opts CapsuleReceiptOptions, now time.Time) (VerifiedCapsuleReceipt, error) {
	capRes, err := VerifyCapsule(CapsuleVerifyOptions{
		CapsuleBytes:               capsuleBytes,
		SealerKeys:                 []nex.Public{pinnedKey},
		Revocations:                opts.Revocations,
		RevocationKeys:             opts.RevocationKeys,
		ExpectedMethod:             opts.ExpectedMethod,
		ExpectedMethodPolicySHA256: opts.ExpectedMethodPolicySHA256,
		ExpectedSourceRevision:     opts.ExpectedSourceRevision,
		ExpectedRecipeDigest:       opts.ExpectedRecipeDigest,
		MaxAgeSeconds:              opts.MaxAgeSeconds,
		RequireEncrypted:           opts.RequireEncrypted,
		RequireRetainable:          opts.RequireRetainable,
		StaleReason:                opts.StaleReason,
		Now:                        now,
	})
	out := VerifiedCapsuleReceipt{
		ReceiptSHA256:       capRes.CapsuleSHA256,
		PayloadSchema:       CapsuleManifestSchema,
		Verdict:             capRes.Verdict,
		SignerID:            capRes.SignerID,
		SignerEd25519SHA256: capRes.SignerEd25519SHA256,
		SourceRevision:      capRes.SourceRevision,
		RecipeDigest:        capRes.RecipeDigest,
		Method:              capRes.Method,
		MethodPolicySHA256:  capRes.MethodPolicySHA256,
		ArtifactSHA256:      capRes.AgreedArtifactSHA256,
		CapsuleSHA256:       capRes.CapsuleSHA256,
		ManifestSHA256:      capRes.ManifestSHA256,
		TreeSHA256:          capRes.TreeSHA256,
		DisclosureMode:      capRes.DisclosureMode,
		Encrypted:           capRes.DisclosureMode == "encrypted" && capRes.EncryptedCount > 0,
		RedactedCount:       capRes.RedactedCount,
		EncryptedCount:      capRes.EncryptedCount,
		CreatedAtUTC:        capRes.CreatedAtUTC,
		ExpiresAtUTC:        capRes.ExpiresAtUTC,
		Retention:           capRes.Retention,
		Expired:             capRes.Verdict == VerdictExpired,
		Revoked:             capRes.Verdict == VerdictRevoked,
		Issues:              capRes.Issues,
	}
	return out, err
}

func decodeReceiptJSONPayload(data []byte, out *VerifiedCapsuleReceipt, now time.Time) (bool, error) {
	if err := rejectDuplicateJSONKeys(data); err != nil {
		return false, fmt.Errorf("%w: %v", ErrInvalidFormat, err)
	}
	var probe struct {
		Schema string `json:"schema"`
	}
	if err := json.Unmarshal(data, &probe); err != nil {
		return false, fmt.Errorf("%w: decode receipt JSON payload: %v", ErrInvalidFormat, err)
	}
	out.PayloadSchema = probe.Schema
	switch probe.Schema {
	case CapsuleReceiptSchema:
		var p CapsuleReceiptPayload
		if err := decodeStrictJSON(data, &p); err != nil {
			return false, fmt.Errorf("%w: decode %s: %v", ErrInvalidFormat, probe.Schema, err)
		}
		if err := validateCapsuleReceiptPayload(p); err != nil {
			return false, err
		}
		out.BuilderID = p.BuilderID
		out.Role = p.Role
		out.OperatorID = p.OperatorID
		out.HostID = p.HostID
		out.IsolationDomain = p.IsolationDomain
		out.SourceRevision = p.SourceRevision
		out.RecipeDigest = p.RecipeDigest
		out.Method = p.Method
		out.MethodPolicySHA256 = p.MethodPolicySHA256
		out.ArtifactName = p.ArtifactName
		out.ArtifactSHA256 = p.ArtifactSHA256
		out.ArtifactSize = p.ArtifactSize
		out.MethodDigest = p.MethodDigest
		out.NumericMetrics = p.NumericMetrics
		out.StatSampleCount = p.StatSampleCount
		out.StatMetrics = p.StatMetrics
		out.CapsuleSHA256 = p.CapsuleSHA256
		out.ManifestSHA256 = p.ManifestSHA256
		out.TreeSHA256 = p.TreeSHA256
		out.DisclosureMode = p.DisclosureMode
		out.Encrypted = p.Encrypted || p.DisclosureMode == "encrypted"
		out.StaleReason = p.StaleReason
		out.Indeterminate = p.Indeterminate
		if p.Verdict != "" {
			out.Verdict = p.Verdict
		}
		if p.CreatedAtUTC != "" {
			out.CreatedAtUTC = p.CreatedAtUTC
		}
		if p.ExpiresAtUTC != "" {
			out.ExpiresAtUTC = p.ExpiresAtUTC
			exp, err := parseCanonicalUTC(p.ExpiresAtUTC)
			if err != nil {
				return false, err
			}
			return !now.Before(exp), nil
		}
		return false, nil

	case CapsuleManifestSchema:
		var m CapsuleManifest
		if err := decodeStrictJSON(data, &m); err != nil {
			return false, fmt.Errorf("%w: decode %s: %v", ErrInvalidFormat, probe.Schema, err)
		}
		if err := ValidateMethod(m.Method); err != nil {
			return false, err
		}
		if !IsValidVerdict(m.Verdict) {
			return false, fmt.Errorf("%w: invalid manifest verdict %q", ErrInvalidFormat, m.Verdict)
		}
		if speculum.ValidateSHA256(m.RecipeDigest) != nil ||
			speculum.ValidateSHA256(m.MethodPolicySHA256) != nil ||
			speculum.ValidateSHA256(m.TreeSHA256) != nil {
			return false, fmt.Errorf("%w: invalid manifest digests", ErrInvalidFormat)
		}
		out.ManifestSHA256 = digestBytes(data)
		out.TreeSHA256 = m.TreeSHA256
		out.DisclosureMode = m.DisclosureMode
		out.Encrypted = m.DisclosureMode == "encrypted"
		out.SourceRevision = m.SourceRevision
		out.RecipeDigest = m.RecipeDigest
		out.Method = m.Method
		out.MethodPolicySHA256 = m.MethodPolicySHA256
		out.Verdict = m.Verdict
		if m.CreatedAtUTC != "" {
			if _, err := parseCanonicalUTC(m.CreatedAtUTC); err != nil {
				return false, err
			}
			out.CreatedAtUTC = m.CreatedAtUTC
		}
		if m.ExpiresAtUTC != "" {
			exp, err := parseCanonicalUTC(m.ExpiresAtUTC)
			if err != nil {
				return false, err
			}
			out.ExpiresAtUTC = m.ExpiresAtUTC
			return !now.Before(exp), nil
		}
		return false, nil

	case WitnessPayloadSchema:
		var wp struct {
			Schema             string `json:"schema"`
			RequestID          string `json:"request_id"`
			Role               string `json:"role"`
			BuilderID          string `json:"builder_id"`
			OperatorID         string `json:"operator_id"`
			HostID             string `json:"host_id"`
			IsolationDomain    string `json:"isolation_domain,omitempty"`
			SourceRevision     string `json:"source_revision"`
			RecipeDigest       string `json:"recipe_digest"`
			Method             string `json:"method"`
			MethodPolicySHA256 string `json:"method_policy_sha256"`
			ArtifactName       string `json:"artifact_name"`
			ArtifactSHA256     string `json:"artifact_sha256"`
			ArtifactSize       int64  `json:"artifact_size"`
			MethodDigest       string `json:"method_digest,omitempty"`
			CapsuleSHA256      string `json:"capsule_sha256,omitempty"`
			SignerID           string `json:"signer_id"`
			CreatedAtUTC       string `json:"created_at_utc"`
			ExpiresAtUTC       string `json:"expires_at_utc"`
		}
		if err := decodeStrictJSON(data, &wp); err != nil {
			return false, fmt.Errorf("%w: decode %s: %v", ErrInvalidFormat, probe.Schema, err)
		}
		if wp.SignerID != out.SignerID {
			return false, fmt.Errorf("%w: witness payload signer_id disagrees with .faris signer", ErrSignatureInvalid)
		}
		if err := ValidateMethod(wp.Method); err != nil {
			return false, err
		}
		out.BuilderID = wp.BuilderID
		out.Role = wp.Role
		out.OperatorID = wp.OperatorID
		out.HostID = wp.HostID
		out.IsolationDomain = wp.IsolationDomain
		out.SourceRevision = wp.SourceRevision
		out.RecipeDigest = wp.RecipeDigest
		out.Method = wp.Method
		out.MethodPolicySHA256 = wp.MethodPolicySHA256
		out.ArtifactName = wp.ArtifactName
		out.ArtifactSHA256 = wp.ArtifactSHA256
		out.ArtifactSize = wp.ArtifactSize
		out.MethodDigest = wp.MethodDigest
		out.CapsuleSHA256 = wp.CapsuleSHA256
		out.CreatedAtUTC = wp.CreatedAtUTC
		out.ExpiresAtUTC = wp.ExpiresAtUTC
		exp, err := parseCanonicalUTC(wp.ExpiresAtUTC)
		if err != nil {
			return false, fmt.Errorf("%w: witness expires_at_utc: %v", ErrInvalidFormat, err)
		}
		return !now.Before(exp), nil

	case QuorumReportSchema, ComparisonReportSchema:
		var rep struct {
			Schema               string `json:"schema"`
			Verdict              string `json:"verdict"`
			Method               string `json:"method"`
			MethodPolicySHA256   string `json:"method_policy_sha256"`
			SourceRevision       string `json:"source_revision"`
			RecipeDigest         string `json:"recipe_digest"`
			AgreedArtifactSHA256 string `json:"agreed_artifact_sha256"`
			CapsuleSHA256        string `json:"capsule_sha256"`
			AttestationA         struct {
				ArtifactName   string `json:"artifact_name"`
				ArtifactSHA256 string `json:"artifact_sha256"`
				SourceRevision string `json:"source_revision"`
				RecipeDigest   string `json:"recipe_digest"`
			} `json:"attestation_a"`
		}
		if err := json.Unmarshal(data, &rep); err != nil {
			return false, fmt.Errorf("%w: decode %s: %v", ErrInvalidFormat, probe.Schema, err)
		}
		if !IsValidVerdict(rep.Verdict) {
			return false, fmt.Errorf("%w: invalid report verdict %q", ErrInvalidFormat, rep.Verdict)
		}
		method := firstNonEmptyStr(rep.Method, MethodByte)
		if err := ValidateMethod(method); err != nil {
			return false, err
		}
		out.Verdict = rep.Verdict
		out.Method = method
		out.MethodPolicySHA256 = rep.MethodPolicySHA256
		out.SourceRevision = firstNonEmptyStr(rep.SourceRevision, rep.AttestationA.SourceRevision)
		out.RecipeDigest = firstNonEmptyStr(rep.RecipeDigest, rep.AttestationA.RecipeDigest)
		out.ArtifactName = rep.AttestationA.ArtifactName
		out.ArtifactSHA256 = firstNonEmptyStr(rep.AgreedArtifactSHA256, rep.AttestationA.ArtifactSHA256)
		out.CapsuleSHA256 = rep.CapsuleSHA256
		return false, nil

	default:
		return false, fmt.Errorf("%w: unsupported .faris receipt payload schema %q", ErrInvalidFormat, probe.Schema)
	}
}

func applySignedLabels(out *VerifiedCapsuleReceipt, labels map[string]string) error {
	if len(labels) == 0 {
		return nil
	}
	checks := []struct {
		key string
		dst *string
	}{
		{"operator_id", &out.OperatorID},
		{"host_id", &out.HostID},
		{"isolation_domain", &out.IsolationDomain},
		{"builder_id", &out.BuilderID},
	}
	for _, c := range checks {
		v := labels[c.key]
		if v == "" {
			continue
		}
		if *c.dst != "" && *c.dst != v {
			return fmt.Errorf("%w: .faris label %s %q disagrees with payload %q", ErrTampered, c.key, v, *c.dst)
		}
		*c.dst = v
	}
	return nil
}

func revocationMatchesReceipt(rec RevocationRecord, vr VerifiedCapsuleReceipt) bool {
	v := rec.Payload.TargetValue
	switch rec.Payload.TargetKind {
	case "signer_id":
		return v == vr.SignerID
	case "ed25519_sha256":
		return v == vr.SignerEd25519SHA256
	case "artifact_sha256":
		return vr.ArtifactSHA256 != "" && v == vr.ArtifactSHA256
	case "recipe_digest":
		return vr.RecipeDigest != "" && v == vr.RecipeDigest
	case "capsule_sha256":
		return (vr.CapsuleSHA256 != "" && v == vr.CapsuleSHA256) ||
			(vr.ManifestSHA256 != "" && v == vr.ManifestSHA256) ||
			(vr.TreeSHA256 != "" && v == vr.TreeSHA256)
	default:
		return false
	}
}
