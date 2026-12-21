package reproduction

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/speculum"
	"gopkg.in/yaml.v3"
)

// Schema identifiers shared across Nectere, Speculum, Testis, Vestigium, and Legatus.
const (
	ReproductionSpecSchema    = "nectere/reproduction-spec/v1"
	ReproductionReceiptSchema = "nectere/reproduction-receipt/v1"
	CapsuleReceiptSchema      = "nectere/capsule-receipt/v1"
	QuorumPolicySchema        = "speculum/quorum-policy/v1"
	QuorumReportSchema        = "speculum/quorum-report/v1"
	ComparisonReportSchema    = "speculum/comparison-report/v1"
	MethodPolicySchema        = "speculum/method-policy/v1"
	CapsuleManifestSchema     = "speculum/capsule/v1"
	RedactionsSchema          = "speculum/redactions/v1"
	RevocationPayloadSchema   = "speculum/revocation-payload/v1"
	RevocationRecordSchema    = "speculum/revocation/v1"
	RevocationStreamPrefix    = "speculum/revocation/v1/"
	WitnessPayloadSchema      = "testis/witness-payload/v1"
	WitnessEnvelopeSchema     = "testis/witness-reply/v1"
)

// Seven pre-agreed Speculum verification methods.
const (
	MethodByte        = "byte"
	MethodStructural  = "structural"
	MethodBehavioral  = "behavioral"
	MethodNumerical   = "numerical"
	MethodStatistical = "statistical"
	MethodEnvironment = "environment"
	MethodProvenance  = "provenance"
)

// Eight canonical Speculum lifecycle verdicts.
const (
	VerdictReproduced     = "reproduced"
	VerdictSignedMismatch = "signed_mismatch"
	VerdictUnverifiable   = "unverifiable"
	VerdictUnavailable    = "unavailable"
	VerdictInconclusive   = "inconclusive"
	VerdictStale          = "stale"
	VerdictExpired        = "expired"
	VerdictRevoked        = "revoked"
)

// Disagreement handling policies for ReproductionSpec.OnDisagreement.
const (
	DisagreementFail     = "fail"
	DisagreementEscalate = "escalate"
	DisagreementRecord   = "record"
)

// Policy evaluation actions derived from verdict + OnDisagreement.
const (
	ActionAllow    = "allow"
	ActionFail     = "fail"
	ActionEscalate = "escalate"
	ActionRecord   = "record"
)

// Machine-readable reason codes aligned with Speculum / Testis / Legatus.
const (
	ReasonInsufficientIndependence = "insufficient_independence"
	ReasonSameOperator             = "same_operator"
	ReasonSameHost                 = "same_host"
	ReasonSameIdentity             = "same_identity"
	ReasonQuorumNotMet             = "quorum_not_met"
	ReasonMethodMismatch           = "method_mismatch"
	ReasonMethodFailed             = "method_failed"
	ReasonInputMismatch            = "input_mismatch"
	ReasonExpired                  = "expired"
	ReasonRevoked                  = "revoked"
	ReasonStale                    = "stale"
	ReasonUnavailable              = "unavailable"
	ReasonInconclusive             = "inconclusive"
	ReasonSignedMismatch           = "signed_mismatch"
	ReasonCapsuleInvalid           = "capsule_invalid"
	ReasonDisclosureDenied         = "disclosure_denied"
	ReasonRetentionViolation       = "retention_violation"
	ReasonSignatureInvalid         = "signature_invalid"
	ReasonPolicyInvalid            = "policy_invalid"
)

// Sentinel errors for native Speculum policy, receipt, and capsule verification.
var (
	ErrInvalidSpec              = errors.New("reproduction: invalid reproduction spec")
	ErrInvalidFormat            = errors.New("reproduction: invalid wire format")
	ErrInvalidMagic             = errors.New("reproduction: invalid file magic")
	ErrTampered                 = errors.New("reproduction: tampered payload or digest")
	ErrSignatureInvalid         = errors.New("reproduction: signature verification failed")
	ErrExpired                  = errors.New("reproduction: expired")
	ErrRevoked                  = errors.New("reproduction: revoked")
	ErrRetentionViolation       = errors.New("reproduction: retention policy violation")
	ErrInsufficientIndependence = errors.New("reproduction: insufficient operator or host independence")
	ErrDisagreement             = errors.New("reproduction: signed disagreement across builders")
)

const (
	maxSpecBytes      = 1 << 20 // 1 MiB
	maxBuilders       = 256
	maxTextFieldBytes = 1024
)

// AllMethods returns all 7 pre-agreed Speculum verification methods in canonical order.
func AllMethods() []string {
	return []string{
		MethodByte,
		MethodStructural,
		MethodBehavioral,
		MethodNumerical,
		MethodStatistical,
		MethodEnvironment,
		MethodProvenance,
	}
}

// ValidateMethod verifies that method is one of the 7 supported Speculum modes.
func ValidateMethod(method string) error {
	switch method {
	case MethodByte,
		MethodStructural,
		MethodBehavioral,
		MethodNumerical,
		MethodStatistical,
		MethodEnvironment,
		MethodProvenance:
		return nil
	default:
		return fmt.Errorf("%w: unsupported verification method %q", ErrInvalidSpec, method)
	}
}

// AllVerdicts returns all 8 canonical Speculum lifecycle verdicts.
func AllVerdicts() []string {
	return []string{
		VerdictReproduced,
		VerdictSignedMismatch,
		VerdictUnverifiable,
		VerdictUnavailable,
		VerdictInconclusive,
		VerdictStale,
		VerdictExpired,
		VerdictRevoked,
	}
}

// IsValidVerdict reports whether v is one of the 8 canonical lifecycle verdicts.
func IsValidVerdict(v string) bool {
	switch v {
	case VerdictReproduced,
		VerdictSignedMismatch,
		VerdictUnverifiable,
		VerdictUnavailable,
		VerdictInconclusive,
		VerdictStale,
		VerdictExpired,
		VerdictRevoked:
		return true
	default:
		return false
	}
}

// ReportStatusForVerdict maps any of the 8 lifecycle verdicts to its
// agent-report/v1 status ("ok", "attention", or "error").
func ReportStatusForVerdict(v string) string {
	switch v {
	case VerdictReproduced:
		return "ok"
	case VerdictSignedMismatch, VerdictUnavailable, VerdictInconclusive, VerdictStale:
		return "attention"
	default:
		return "error"
	}
}

// ValidateOnDisagreement checks that policy is one of fail|escalate|record.
func ValidateOnDisagreement(policy string) error {
	switch policy {
	case DisagreementFail, DisagreementEscalate, DisagreementRecord:
		return nil
	default:
		return fmt.Errorf("%w: invalid on_disagreement policy %q (want fail, escalate, or record)", ErrInvalidSpec, policy)
	}
}

// QuorumMemberPin pins a single participant's cryptographic identity and
// explicit operator/host independence metadata inside a QuorumPolicy.
type QuorumMemberPin struct {
	BuilderID       string     `json:"builder_id" yaml:"builder_id"`
	Role            string     `json:"role" yaml:"role"`
	Key             nex.Public `json:"key" yaml:"key"`
	OperatorID      string     `json:"operator_id" yaml:"operator_id"`
	HostID          string     `json:"host_id" yaml:"host_id"`
	IsolationDomain string     `json:"isolation_domain,omitempty" yaml:"isolation_domain,omitempty"`
}

// QuorumPolicy configures k-of-n multi-builder verification and explicit
// anti-Sybil operator/host independence requirements (speculum/quorum-policy/v1).
type QuorumPolicy struct {
	Schema               string            `json:"schema" yaml:"schema"`
	K                    int               `json:"k" yaml:"k"`
	N                    int               `json:"n" yaml:"n"`
	MinDistinctOperators int               `json:"min_distinct_operators" yaml:"min_distinct_operators"`
	MinDistinctHosts     int               `json:"min_distinct_hosts" yaml:"min_distinct_hosts"`
	RequireDistinctKeys  bool              `json:"require_distinct_keys" yaml:"require_distinct_keys"`
	RequireOperatorProof bool              `json:"require_operator_proof" yaml:"require_operator_proof"`
	Builders             []QuorumMemberPin `json:"builders" yaml:"builders"`
}

// WitnessRecord holds one pinned builder's signed reply and optional local
// artifact path or signed Nexum witness packet.
type WitnessRecord struct {
	BuilderID     string                        `json:"builder_id"`
	Envelope      *speculum.AttestationEnvelope `json:"envelope,omitempty"`
	ArtifactPath  string                        `json:"artifact_path,omitempty"`
	WitnessPacket *nex.SignedPacket             `json:"witness_packet,omitempty"`
}

// Validate checks QuorumPolicy structural, key-distinctness, and anti-Sybil
// independence invariants. Distinct keys never satisfy operator or host rules.
func (p QuorumPolicy) Validate() error {
	if p.Schema != "" && p.Schema != QuorumPolicySchema {
		return fmt.Errorf("%w: unexpected quorum policy schema %q", ErrInvalidSpec, p.Schema)
	}
	if len(p.Builders) == 0 || len(p.Builders) > maxBuilders {
		return fmt.Errorf("%w: quorum builders count %d outside [1, %d]", ErrInvalidSpec, len(p.Builders), maxBuilders)
	}
	if p.N != len(p.Builders) {
		return fmt.Errorf("%w: quorum n (%d) must equal len(builders) (%d)", ErrInvalidSpec, p.N, len(p.Builders))
	}
	if p.K < 1 || p.K > p.N {
		return fmt.Errorf("%w: quorum k (%d) must be within [1, %d]", ErrInvalidSpec, p.K, p.N)
	}
	if p.MinDistinctOperators < 0 || p.MinDistinctOperators > p.K {
		return fmt.Errorf("%w: min_distinct_operators (%d) outside [0, %d]", ErrInvalidSpec, p.MinDistinctOperators, p.K)
	}
	if p.MinDistinctHosts < 0 || p.MinDistinctHosts > p.K {
		return fmt.Errorf("%w: min_distinct_hosts (%d) outside [0, %d]", ErrInvalidSpec, p.MinDistinctHosts, p.K)
	}
	if p.K >= 2 && !p.RequireDistinctKeys {
		return fmt.Errorf("%w: require_distinct_keys must be true when k >= 2", ErrInvalidSpec)
	}
	if p.K >= 2 && p.RequireOperatorProof && (p.MinDistinctOperators < 2 || p.MinDistinctHosts < 2) {
		return fmt.Errorf("%w: k >= 2 with require_operator_proof requires min_distinct_operators >= 2 and min_distinct_hosts >= 2", ErrInsufficientIndependence)
	}

	seenBuilderIDs := make(map[string]struct{}, len(p.Builders))
	seenKeyIDs := make(map[string]struct{}, len(p.Builders))
	seenEd25519 := make(map[string]struct{}, len(p.Builders))
	ops := make(map[string]struct{}, len(p.Builders))
	hosts := make(map[string]struct{}, len(p.Builders))
	for i, b := range p.Builders {
		if err := validateTextField("builder_id", b.BuilderID, 256, false); err != nil {
			return fmt.Errorf("%w: builders[%d]: %v", ErrInvalidSpec, i, err)
		}
		if _, dup := seenBuilderIDs[b.BuilderID]; dup {
			return fmt.Errorf("%w: duplicate builder_id %q", ErrInvalidSpec, b.BuilderID)
		}
		seenBuilderIDs[b.BuilderID] = struct{}{}

		if b.Role != "" {
			if err := validateBuilderRole(b.Role); err != nil {
				return fmt.Errorf("%w: builders[%d]: %v", ErrInvalidSpec, i, err)
			}
		}
		if err := validatePublicKey(b.Key); err != nil {
			return fmt.Errorf("%w: builders[%d] key: %v", ErrInvalidSpec, i, err)
		}
		keyID := b.Key.ID()
		edFP := speculum.Ed25519Fingerprint(b.Key.Signing)
		if p.RequireDistinctKeys || p.K >= 2 {
			if _, dup := seenKeyIDs[keyID]; dup {
				return fmt.Errorf("%w: duplicate builder key identity %s", ErrInvalidSpec, keyID)
			}
			if _, dup := seenEd25519[edFP]; dup {
				return fmt.Errorf("%w: duplicate builder Ed25519 signing key %s", ErrInvalidSpec, edFP)
			}
		}
		seenKeyIDs[keyID] = struct{}{}
		seenEd25519[edFP] = struct{}{}

		if err := validateTextField("operator_id", b.OperatorID, 256, !p.RequireOperatorProof && p.MinDistinctOperators == 0); err != nil {
			return fmt.Errorf("%w: builders[%d]: %v", ErrInsufficientIndependence, i, err)
		}
		if err := validateTextField("host_id", b.HostID, 256, !p.RequireOperatorProof && p.MinDistinctHosts == 0); err != nil {
			return fmt.Errorf("%w: builders[%d]: %v", ErrInsufficientIndependence, i, err)
		}
		if err := validateTextField("isolation_domain", b.IsolationDomain, 256, true); err != nil {
			return fmt.Errorf("%w: builders[%d]: %v", ErrInvalidSpec, i, err)
		}
		if b.OperatorID != "" {
			ops[b.OperatorID] = struct{}{}
		}
		if b.HostID != "" {
			hosts[b.HostID] = struct{}{}
		}
	}
	if p.MinDistinctOperators > 0 && len(ops) < p.MinDistinctOperators {
		return fmt.Errorf("%w: only %d distinct operator_id(s) pinned, need at least %d", ErrInsufficientIndependence, len(ops), p.MinDistinctOperators)
	}
	if p.MinDistinctHosts > 0 && len(hosts) < p.MinDistinctHosts {
		return fmt.Errorf("%w: only %d distinct host_id(s) pinned, need at least %d", ErrInsufficientIndependence, len(hosts), p.MinDistinctHosts)
	}
	return nil
}

// Digest returns the lowercase hex SHA-256 of the canonical JSON representation
// of p with builders sorted ascending by BuilderID.
func (p QuorumPolicy) Digest() (string, error) {
	if err := p.Validate(); err != nil {
		return "", err
	}
	canon := p
	if canon.Schema == "" {
		canon.Schema = QuorumPolicySchema
	}
	canon.Builders = append([]QuorumMemberPin(nil), p.Builders...)
	slices.SortFunc(canon.Builders, func(a, b QuorumMemberPin) int {
		return strings.Compare(a.BuilderID, b.BuilderID)
	})
	raw, err := json.Marshal(canon)
	if err != nil {
		return "", fmt.Errorf("%w: marshal quorum policy: %v", ErrInvalidSpec, err)
	}
	return digestBytes(raw), nil
}

// QuorumSpec declares the k-of-n threshold in ReproductionSpec.
// In JSON/YAML it accepts either an object {"k": 2, "n": 3} or an integer k.
type QuorumSpec struct {
	K int `json:"k" yaml:"k"`
	N int `json:"n,omitempty" yaml:"n,omitempty"`
}

// UnmarshalJSON parses either {"k": int, "n": int} or a bare positive integer k.
func (q *QuorumSpec) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return fmt.Errorf("%w: empty quorum value", ErrInvalidSpec)
	}
	if trimmed[0] != '{' {
		var k int
		if err := json.Unmarshal(trimmed, &k); err != nil {
			return fmt.Errorf("%w: quorum must be an integer or {k, n} object: %v", ErrInvalidSpec, err)
		}
		q.K = k
		q.N = 0
		return nil
	}
	if err := rejectDuplicateJSONKeys(trimmed); err != nil {
		return err
	}
	type rawQuorum struct {
		K int `json:"k"`
		N int `json:"n"`
	}
	var rq rawQuorum
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&rq); err != nil {
		return fmt.Errorf("%w: decode quorum object: %v", ErrInvalidSpec, err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return fmt.Errorf("%w: trailing content in quorum object", ErrInvalidSpec)
	}
	q.K = rq.K
	q.N = rq.N
	return nil
}

// IndependenceSpec defines explicit anti-Sybil independence constraints.
// Distinct cryptographic identities never satisfy DistinctHosts or DistinctOperators.
type IndependenceSpec struct {
	DistinctIdentities   bool `json:"distinct_identities" yaml:"distinct_identities"`
	DistinctHosts        bool `json:"distinct_hosts" yaml:"distinct_hosts"`
	DistinctOperators    bool `json:"distinct_operators" yaml:"distinct_operators"`
	MinDistinctHosts     int  `json:"min_distinct_hosts,omitempty" yaml:"min_distinct_hosts,omitempty"`
	MinDistinctOperators int  `json:"min_distinct_operators,omitempty" yaml:"min_distinct_operators,omitempty"`
}

// EffectiveMinOperators returns the minimum number of distinct explicit
// operator_id values required among an agreeing quorum of size k.
func (in IndependenceSpec) EffectiveMinOperators(k int) int {
	if in.MinDistinctOperators > 0 {
		return in.MinDistinctOperators
	}
	if in.DistinctOperators {
		if k > 0 {
			return k
		}
		return 1
	}
	return 0
}

// EffectiveMinHosts returns the minimum number of distinct explicit
// host_id values required among an agreeing quorum of size k.
func (in IndependenceSpec) EffectiveMinHosts(k int) int {
	if in.MinDistinctHosts > 0 {
		return in.MinDistinctHosts
	}
	if in.DistinctHosts {
		if k > 0 {
			return k
		}
		return 1
	}
	return 0
}

// EvidenceSpec defines encryption, receipt retention, and freshness requirements.
type EvidenceSpec struct {
	Encrypted      bool   `json:"encrypted,omitempty" yaml:"encrypted,omitempty"`
	RetainReceipts bool   `json:"retain_receipts,omitempty" yaml:"retain_receipts,omitempty"`
	MaxAgeSeconds  int64  `json:"max_age_seconds,omitempty" yaml:"max_age_seconds,omitempty"`
	DisclosureMode string `json:"disclosure_mode,omitempty" yaml:"disclosure_mode,omitempty"`
}

// BuilderSpec pins one eligible builder's identity and optional pinned
// operator/host evidence inside a declarative ReproductionSpec.
type BuilderSpec struct {
	BuilderID       string     `json:"builder_id" yaml:"builder_id"`
	Role            string     `json:"role,omitempty" yaml:"role,omitempty"`
	Key             nex.Public `json:"key" yaml:"key"`
	OperatorID      string     `json:"operator_id,omitempty" yaml:"operator_id,omitempty"`
	HostID          string     `json:"host_id,omitempty" yaml:"host_id,omitempty"`
	IsolationDomain string     `json:"isolation_domain,omitempty" yaml:"isolation_domain,omitempty"`
}

// ReproductionSpec is the declarative YAML/JSON specification for native
// Speculum verification inside Nectere workflows.
type ReproductionSpec struct {
	Schema             string           `json:"schema,omitempty" yaml:"schema,omitempty"`
	Method             string           `json:"method" yaml:"method"`
	MethodPolicy       json.RawMessage  `json:"method_policy,omitempty" yaml:"method_policy,omitempty"`
	MethodPolicySHA256 string           `json:"method_policy_sha256,omitempty" yaml:"method_policy_sha256,omitempty"`
	SourceRevision     string           `json:"source_revision,omitempty" yaml:"source_revision,omitempty"`
	RecipeDigest       string           `json:"recipe_digest,omitempty" yaml:"recipe_digest,omitempty"`
	Builders           []BuilderSpec    `json:"builders" yaml:"builders"`
	Quorum             QuorumSpec       `json:"quorum" yaml:"quorum"`
	Independence       IndependenceSpec `json:"independence" yaml:"independence"`
	Evidence           EvidenceSpec     `json:"evidence" yaml:"evidence"`
	OnDisagreement     string           `json:"on_disagreement" yaml:"on_disagreement"`
	SealerKeys         []nex.Public     `json:"sealer_keys,omitempty" yaml:"sealer_keys,omitempty"`
	RevocationKeys     []nex.Public     `json:"revocation_keys,omitempty" yaml:"revocation_keys,omitempty"`
}

// EffectiveN returns the configured quorum denominator N, defaulting to
// len(s.Builders) when Quorum.N is omitted.
func (s ReproductionSpec) EffectiveN() int {
	if s.Quorum.N > 0 {
		return s.Quorum.N
	}
	return len(s.Builders)
}

// EffectiveMethodPolicySHA256 returns the explicitly pinned method_policy_sha256
// or computes it deterministically from MethodPolicy if provided.
func (s ReproductionSpec) EffectiveMethodPolicySHA256() (string, error) {
	if len(bytes.TrimSpace(s.MethodPolicy)) == 0 {
		return s.MethodPolicySHA256, nil
	}
	canon, err := canonicalizeMethodPolicyJSON(s.MethodPolicy, s.Method)
	if err != nil {
		return "", err
	}
	sum := digestBytes(canon)
	if s.MethodPolicySHA256 != "" && s.MethodPolicySHA256 != sum {
		return "", fmt.Errorf("%w: method_policy_sha256 %s does not match method_policy digest %s", ErrInvalidSpec, s.MethodPolicySHA256, sum)
	}
	return sum, nil
}

// Validate checks structural, cryptographic, quorum, method, evidence, and
// disagreement invariants on ReproductionSpec.
func (s ReproductionSpec) Validate() error {
	if s.Schema != "" && s.Schema != ReproductionSpecSchema {
		return fmt.Errorf("%w: unexpected schema %q", ErrInvalidSpec, s.Schema)
	}
	if err := ValidateMethod(s.Method); err != nil {
		return err
	}
	if s.MethodPolicySHA256 != "" && speculum.ValidateSHA256(s.MethodPolicySHA256) != nil {
		return fmt.Errorf("%w: method_policy_sha256 requires a lowercase SHA-256 digest", ErrInvalidSpec)
	}
	if _, err := s.EffectiveMethodPolicySHA256(); err != nil {
		return err
	}
	if s.SourceRevision != "" {
		if err := validateTextField("source_revision", s.SourceRevision, 256, false); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidSpec, err)
		}
	}
	if s.RecipeDigest != "" && speculum.ValidateSHA256(s.RecipeDigest) != nil {
		return fmt.Errorf("%w: recipe_digest requires a lowercase SHA-256 digest", ErrInvalidSpec)
	}
	if err := ValidateOnDisagreement(s.OnDisagreement); err != nil {
		return err
	}
	if len(s.Builders) == 0 || len(s.Builders) > maxBuilders {
		return fmt.Errorf("%w: builders count %d outside [1, %d]", ErrInvalidSpec, len(s.Builders), maxBuilders)
	}
	if s.Quorum.N < 0 {
		return fmt.Errorf("%w: quorum.n cannot be negative", ErrInvalidSpec)
	}
	effN := s.EffectiveN()
	if effN != len(s.Builders) {
		return fmt.Errorf("%w: quorum.n (%d) must equal len(builders) (%d)", ErrInvalidSpec, effN, len(s.Builders))
	}
	if s.Quorum.K < 1 || s.Quorum.K > effN {
		return fmt.Errorf("%w: quorum.k (%d) must be within [1, %d]", ErrInvalidSpec, s.Quorum.K, effN)
	}
	if s.Independence.MinDistinctOperators < 0 || s.Independence.MinDistinctOperators > s.Quorum.K {
		return fmt.Errorf("%w: independence.min_distinct_operators (%d) outside [0, %d]", ErrInvalidSpec, s.Independence.MinDistinctOperators, s.Quorum.K)
	}
	if s.Independence.MinDistinctHosts < 0 || s.Independence.MinDistinctHosts > s.Quorum.K {
		return fmt.Errorf("%w: independence.min_distinct_hosts (%d) outside [0, %d]", ErrInvalidSpec, s.Independence.MinDistinctHosts, s.Quorum.K)
	}
	if s.Quorum.K >= 2 && s.Independence.DistinctOperators && s.Independence.MinDistinctOperators == 1 {
		return fmt.Errorf("%w: independence.distinct_operators=true with k >= 2 requires min_distinct_operators >= 2", ErrInsufficientIndependence)
	}
	if s.Quorum.K >= 2 && s.Independence.DistinctHosts && s.Independence.MinDistinctHosts == 1 {
		return fmt.Errorf("%w: independence.distinct_hosts=true with k >= 2 requires min_distinct_hosts >= 2", ErrInsufficientIndependence)
	}
	if s.Evidence.MaxAgeSeconds < 0 {
		return fmt.Errorf("%w: evidence.max_age_seconds cannot be negative", ErrInvalidSpec)
	}
	switch s.Evidence.DisclosureMode {
	case "", "full", "redacted", "encrypted":
	default:
		return fmt.Errorf("%w: invalid evidence.disclosure_mode %q", ErrInvalidSpec, s.Evidence.DisclosureMode)
	}
	if s.Evidence.Encrypted && s.Evidence.DisclosureMode != "" && s.Evidence.DisclosureMode != "encrypted" {
		return fmt.Errorf("%w: evidence.encrypted=true conflicts with disclosure_mode %q", ErrInvalidSpec, s.Evidence.DisclosureMode)
	}

	requireDistinctKeys := s.Independence.DistinctIdentities || s.Quorum.K >= 2
	seenBuilderIDs := make(map[string]struct{}, len(s.Builders))
	seenKeyIDs := make(map[string]struct{}, len(s.Builders))
	seenEd25519 := make(map[string]struct{}, len(s.Builders))
	for i, b := range s.Builders {
		if err := validateTextField("builder_id", b.BuilderID, 256, false); err != nil {
			return fmt.Errorf("%w: builders[%d]: %v", ErrInvalidSpec, i, err)
		}
		if _, dup := seenBuilderIDs[b.BuilderID]; dup {
			return fmt.Errorf("%w: duplicate builder_id %q", ErrInvalidSpec, b.BuilderID)
		}
		seenBuilderIDs[b.BuilderID] = struct{}{}

		if b.Role != "" {
			if err := validateBuilderRole(b.Role); err != nil {
				return fmt.Errorf("%w: builders[%d]: %v", ErrInvalidSpec, i, err)
			}
		}
		if err := validatePublicKey(b.Key); err != nil {
			return fmt.Errorf("%w: builders[%d] key: %v", ErrInvalidSpec, i, err)
		}
		keyID := b.Key.ID()
		edFP := speculum.Ed25519Fingerprint(b.Key.Signing)
		if requireDistinctKeys {
			if _, dup := seenKeyIDs[keyID]; dup {
				return fmt.Errorf("%w: duplicate builder signing identity %s", ErrInvalidSpec, keyID)
			}
			if _, dup := seenEd25519[edFP]; dup {
				return fmt.Errorf("%w: duplicate builder Ed25519 key %s", ErrInvalidSpec, edFP)
			}
		}
		seenKeyIDs[keyID] = struct{}{}
		seenEd25519[edFP] = struct{}{}

		if err := validateTextField("operator_id", b.OperatorID, 256, true); err != nil {
			return fmt.Errorf("%w: builders[%d]: %v", ErrInvalidSpec, i, err)
		}
		if err := validateTextField("host_id", b.HostID, 256, true); err != nil {
			return fmt.Errorf("%w: builders[%d]: %v", ErrInvalidSpec, i, err)
		}
		if err := validateTextField("isolation_domain", b.IsolationDomain, 256, true); err != nil {
			return fmt.Errorf("%w: builders[%d]: %v", ErrInvalidSpec, i, err)
		}
	}
	for i, k := range s.SealerKeys {
		if err := validatePublicKey(k); err != nil {
			return fmt.Errorf("%w: sealer_keys[%d]: %v", ErrInvalidSpec, i, err)
		}
	}
	for i, k := range s.RevocationKeys {
		if err := validatePublicKey(k); err != nil {
			return fmt.Errorf("%w: revocation_keys[%d]: %v", ErrInvalidSpec, i, err)
		}
	}
	return nil
}

// ToQuorumPolicy converts ReproductionSpec into a speculum/quorum-policy/v1
// QuorumPolicy. Returns an error if the spec or pinned independence evidence is invalid.
func (s ReproductionSpec) ToQuorumPolicy() (QuorumPolicy, error) {
	if err := s.Validate(); err != nil {
		return QuorumPolicy{}, err
	}
	pins := make([]QuorumMemberPin, len(s.Builders))
	for i, b := range s.Builders {
		role := b.Role
		if role == "" {
			if i == 0 {
				role = "owner"
			} else {
				role = "witness"
			}
		}
		pins[i] = QuorumMemberPin{
			BuilderID:       b.BuilderID,
			Role:            role,
			Key:             clonePublic(b.Key),
			OperatorID:      b.OperatorID,
			HostID:          b.HostID,
			IsolationDomain: b.IsolationDomain,
		}
	}
	qp := QuorumPolicy{
		Schema:               QuorumPolicySchema,
		K:                    s.Quorum.K,
		N:                    s.EffectiveN(),
		MinDistinctOperators: s.Independence.EffectiveMinOperators(s.Quorum.K),
		MinDistinctHosts:     s.Independence.EffectiveMinHosts(s.Quorum.K),
		RequireDistinctKeys:  s.Independence.DistinctIdentities || s.Quorum.K >= 2,
		RequireOperatorProof: s.Independence.DistinctOperators || s.Independence.DistinctHosts,
		Builders:             pins,
	}
	if err := qp.Validate(); err != nil {
		return QuorumPolicy{}, err
	}
	return qp, nil
}

// Digest returns the deterministic lowercase SHA-256 digest of s after
// canonicalizing defaults and builder ordering.
func (s ReproductionSpec) Digest() (string, error) {
	if err := s.Validate(); err != nil {
		return "", err
	}
	canon := s
	if canon.Schema == "" {
		canon.Schema = ReproductionSpecSchema
	}
	canon.Quorum.N = s.EffectiveN()
	if len(bytes.TrimSpace(s.MethodPolicy)) > 0 {
		mp, err := canonicalizeMethodPolicyJSON(s.MethodPolicy, s.Method)
		if err != nil {
			return "", err
		}
		canon.MethodPolicy = mp
		canon.MethodPolicySHA256 = digestBytes(mp)
	}
	canon.Builders = append([]BuilderSpec(nil), s.Builders...)
	slices.SortFunc(canon.Builders, func(a, b BuilderSpec) int {
		return strings.Compare(a.BuilderID, b.BuilderID)
	})
	raw, err := json.Marshal(canon)
	if err != nil {
		return "", fmt.Errorf("%w: marshal spec: %v", ErrInvalidSpec, err)
	}
	return digestBytes(raw), nil
}

// ParseReproductionSpec decodes a declarative ReproductionSpec from either JSON
// or YAML, rejecting duplicate keys, YAML aliases, unknown fields, and invalid policies.
func ParseReproductionSpec(raw []byte) (ReproductionSpec, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return ReproductionSpec{}, fmt.Errorf("%w: empty spec input", ErrInvalidSpec)
	}
	if len(raw) > maxSpecBytes {
		return ReproductionSpec{}, fmt.Errorf("%w: spec exceeds %d bytes", ErrInvalidSpec, maxSpecBytes)
	}
	if !utf8.Valid(raw) {
		return ReproductionSpec{}, fmt.Errorf("%w: invalid UTF-8 in spec", ErrInvalidSpec)
	}
	if trimmed[0] == '{' {
		return ParseReproductionSpecJSON(trimmed)
	}
	return ParseReproductionSpecYAML(raw)
}

// ParseReproductionSpecJSON strictly parses and validates a JSON ReproductionSpec.
func ParseReproductionSpecJSON(raw []byte) (ReproductionSpec, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return ReproductionSpec{}, fmt.Errorf("%w: empty JSON spec", ErrInvalidSpec)
	}
	if len(raw) > maxSpecBytes {
		return ReproductionSpec{}, fmt.Errorf("%w: JSON spec exceeds %d bytes", ErrInvalidSpec, maxSpecBytes)
	}
	if !utf8.Valid(raw) {
		return ReproductionSpec{}, fmt.Errorf("%w: invalid UTF-8 in JSON spec", ErrInvalidSpec)
	}
	var spec ReproductionSpec
	if err := decodeStrictJSON(raw, &spec); err != nil {
		return ReproductionSpec{}, fmt.Errorf("%w: %v", ErrInvalidSpec, err)
	}
	if spec.Schema == "" {
		spec.Schema = ReproductionSpecSchema
	}
	if spec.Quorum.N == 0 && len(spec.Builders) > 0 {
		spec.Quorum.N = len(spec.Builders)
	}
	if err := spec.Validate(); err != nil {
		return ReproductionSpec{}, err
	}
	return spec, nil
}

// ParseReproductionSpecYAML strictly parses and validates a YAML ReproductionSpec.
// YAML aliases, duplicate keys, multiple documents, and unknown fields are rejected.
func ParseReproductionSpecYAML(raw []byte) (ReproductionSpec, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return ReproductionSpec{}, fmt.Errorf("%w: empty YAML spec", ErrInvalidSpec)
	}
	if len(raw) > maxSpecBytes {
		return ReproductionSpec{}, fmt.Errorf("%w: YAML spec exceeds %d bytes", ErrInvalidSpec, maxSpecBytes)
	}
	if !utf8.Valid(raw) {
		return ReproductionSpec{}, fmt.Errorf("%w: invalid UTF-8 in YAML spec", ErrInvalidSpec)
	}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	var doc yaml.Node
	if err := dec.Decode(&doc); err != nil {
		return ReproductionSpec{}, fmt.Errorf("%w: decode YAML: %v", ErrInvalidSpec, err)
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return ReproductionSpec{}, fmt.Errorf("%w: multiple YAML documents are not allowed", ErrInvalidSpec)
	}
	val, err := yamlNodeToJSONValue(&doc, 0)
	if err != nil {
		return ReproductionSpec{}, fmt.Errorf("%w: %v", ErrInvalidSpec, err)
	}
	jsonBytes, err := json.Marshal(val)
	if err != nil {
		return ReproductionSpec{}, fmt.Errorf("%w: encode YAML as JSON: %v", ErrInvalidSpec, err)
	}
	return ParseReproductionSpecJSON(jsonBytes)
}

// MarshalReproductionSpecYAML serializes a validated ReproductionSpec into
// deterministic YAML using canonical snake_case fields (including base64 nex.Public keys).
func MarshalReproductionSpecYAML(spec ReproductionSpec) ([]byte, error) {
	if err := spec.Validate(); err != nil {
		return nil, err
	}
	if spec.Schema == "" {
		spec.Schema = ReproductionSpecSchema
	}
	spec.Quorum.N = spec.EffectiveN()
	rawJSON, err := json.Marshal(spec)
	if err != nil {
		return nil, err
	}
	var generic any
	dec := json.NewDecoder(bytes.NewReader(rawJSON))
	dec.UseNumber()
	if err := dec.Decode(&generic); err != nil {
		return nil, err
	}
	normalized := normalizeJSONNumbers(generic)
	return yaml.Marshal(normalized)
}

func normalizeJSONNumbers(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = normalizeJSONNumbers(val)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, val := range x {
			out[i] = normalizeJSONNumbers(val)
		}
		return out
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return i
		}
		if f, err := x.Float64(); err == nil {
			return f
		}
		return x.String()
	default:
		return v
	}
}

func yamlNodeToJSONValue(n *yaml.Node, depth int) (any, error) {
	const maxYAMLDepth = 64
	if depth > maxYAMLDepth {
		return nil, errors.New("YAML nesting depth exceeds limit")
	}
	if n == nil {
		return nil, nil
	}
	switch n.Kind {
	case yaml.DocumentNode:
		if len(n.Content) != 1 {
			return nil, errors.New("empty YAML document")
		}
		return yamlNodeToJSONValue(n.Content[0], depth+1)
	case yaml.AliasNode:
		return nil, errors.New("YAML aliases are disallowed")
	case yaml.MappingNode:
		if len(n.Content)%2 != 0 {
			return nil, errors.New("malformed YAML mapping")
		}
		out := make(map[string]any, len(n.Content)/2)
		seenFold := make(map[string]string, len(n.Content)/2)
		for i := 0; i < len(n.Content); i += 2 {
			kNode := n.Content[i]
			vNode := n.Content[i+1]
			if kNode.Kind != yaml.ScalarNode || (kNode.Tag != "" && kNode.Tag != "!!str") {
				return nil, fmt.Errorf("YAML mapping key must be a string (got tag %q)", kNode.Tag)
			}
			key := kNode.Value
			lower := strings.ToLower(key)
			if prev, dup := seenFold[lower]; dup {
				return nil, fmt.Errorf("duplicate YAML key %q (conflicts with %q)", key, prev)
			}
			seenFold[lower] = key
			val, err := yamlNodeToJSONValue(vNode, depth+1)
			if err != nil {
				return nil, err
			}
			out[key] = val
		}
		return out, nil
	case yaml.SequenceNode:
		out := make([]any, len(n.Content))
		for i, item := range n.Content {
			val, err := yamlNodeToJSONValue(item, depth+1)
			if err != nil {
				return nil, err
			}
			out[i] = val
		}
		return out, nil
	case yaml.ScalarNode:
		switch n.ShortTag() {
		case "!!null":
			return nil, nil
		case "!!bool":
			var b bool
			if err := n.Decode(&b); err != nil {
				return nil, err
			}
			return b, nil
		case "!!int":
			var iv int64
			if err := n.Decode(&iv); err != nil {
				return nil, err
			}
			return iv, nil
		case "!!float":
			var fv float64
			if err := n.Decode(&fv); err != nil {
				return nil, err
			}
			if math.IsNaN(fv) || math.IsInf(fv, 0) {
				return nil, errors.New("non-finite float in YAML spec")
			}
			return fv, nil
		case "!!str":
			return n.Value, nil
		default:
			// Reject custom tags / binary / timestamp surprises unless plain string.
			if n.Tag == "" {
				return n.Value, nil
			}
			return nil, fmt.Errorf("unsupported YAML scalar tag %q", n.Tag)
		}
	default:
		return nil, fmt.Errorf("unsupported YAML node kind %d", n.Kind)
	}
}

// canonicalizeMethodPolicyJSON validates a speculum/method-policy/v1 JSON object
// and returns deterministic compact JSON bytes.
func canonicalizeMethodPolicyJSON(raw []byte, expectedMethod string) ([]byte, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, fmt.Errorf("%w: empty method policy JSON", ErrInvalidSpec)
	}
	if len(trimmed) > 256*1024 {
		return nil, fmt.Errorf("%w: method policy JSON exceeds 256 KiB", ErrInvalidSpec)
	}
	if err := rejectDuplicateJSONKeys(trimmed); err != nil {
		return nil, fmt.Errorf("%w: method_policy: %v", ErrInvalidSpec, err)
	}
	var obj map[string]any
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	if err := dec.Decode(&obj); err != nil {
		return nil, fmt.Errorf("%w: invalid method_policy JSON: %v", ErrInvalidSpec, err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("%w: trailing tokens in method_policy JSON", ErrInvalidSpec)
	}
	if schema, ok := obj["schema"].(string); ok && schema != "" && schema != MethodPolicySchema {
		return nil, fmt.Errorf("%w: unexpected method_policy schema %q", ErrInvalidSpec, schema)
	} else if !ok || schema == "" {
		obj["schema"] = MethodPolicySchema
	}
	if m, ok := obj["method"].(string); ok && m != "" {
		if err := ValidateMethod(m); err != nil {
			return nil, err
		}
		if expectedMethod != "" && m != expectedMethod {
			return nil, fmt.Errorf("%w: method_policy method %q disagrees with spec method %q", ErrInvalidSpec, m, expectedMethod)
		}
	} else if expectedMethod != "" {
		obj["method"] = expectedMethod
	} else {
		return nil, fmt.Errorf("%w: method_policy missing method", ErrInvalidSpec)
	}
	// Verify all numeric values are finite.
	if err := checkFiniteNumbers(obj); err != nil {
		return nil, fmt.Errorf("%w: method_policy: %v", ErrInvalidSpec, err)
	}
	return json.Marshal(obj)
}

func checkFiniteNumbers(v any) error {
	switch x := v.(type) {
	case map[string]any:
		for _, val := range x {
			if err := checkFiniteNumbers(val); err != nil {
				return err
			}
		}
	case []any:
		for _, val := range x {
			if err := checkFiniteNumbers(val); err != nil {
				return err
			}
		}
	case json.Number:
		f, err := strconv.ParseFloat(x.String(), 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Errorf("non-finite number %q", x.String())
		}
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return errors.New("non-finite float")
		}
	}
	return nil
}

func validateBuilderRole(role string) error {
	switch role {
	case "owner", "witness", "reproducer":
		return nil
	default:
		return fmt.Errorf("unsupported builder role %q", role)
	}
}

func validateTextField(name, val string, maxLen int, allowEmpty bool) error {
	if val == "" {
		if allowEmpty {
			return nil
		}
		return fmt.Errorf("%s must not be empty", name)
	}
	if len(val) > maxLen {
		return fmt.Errorf("%s exceeds %d bytes", name, maxLen)
	}
	if !utf8.ValidString(val) {
		return fmt.Errorf("%s is not valid UTF-8", name)
	}
	if strings.TrimSpace(val) != val {
		return fmt.Errorf("%s must not have leading or trailing whitespace", name)
	}
	for _, r := range val {
		if r == 0 || unicode.IsControl(r) {
			return fmt.Errorf("%s contains disallowed control characters", name)
		}
	}
	return nil
}

func validatePublicKey(pub nex.Public) error {
	if err := speculum.ValidatePublicKey(pub); err != nil {
		return err
	}
	return pub.Validate()
}

func clonePublic(p nex.Public) nex.Public {
	return nex.Public{
		Signing:    append([]byte(nil), p.Signing...),
		Encryption: append([]byte(nil), p.Encryption...),
	}
}

func decodeStrictJSON(data []byte, dst any) error {
	if !utf8.Valid(data) {
		return errors.New("invalid UTF-8 JSON")
	}
	if err := rejectDuplicateJSONKeys(data); err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return errors.New("trailing JSON content")
	}
	return nil
}

func rejectDuplicateJSONKeys(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := checkJSONValueNoDupKeys(dec, 0); err != nil {
		return err
	}
	if tok, err := dec.Token(); err != io.EOF {
		return fmt.Errorf("unexpected trailing JSON token %v", tok)
	}
	return nil
}

func checkJSONValueNoDupKeys(dec *json.Decoder, depth int) error {
	const maxJSONDepth = 64
	if depth > maxJSONDepth {
		return errors.New("JSON nesting depth exceeds limit")
	}
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		seen := make(map[string]string)
		for dec.More() {
			kTok, err := dec.Token()
			if err != nil {
				return err
			}
			key, ok := kTok.(string)
			if !ok {
				return errors.New("expected JSON object key string")
			}
			lower := strings.ToLower(key)
			if prev, dup := seen[lower]; dup {
				return fmt.Errorf("duplicate JSON key %q (conflicts with %q)", key, prev)
			}
			seen[lower] = key
			if err := checkJSONValueNoDupKeys(dec, depth+1); err != nil {
				return err
			}
		}
		end, err := dec.Token()
		if err != nil {
			return err
		}
		if end != json.Delim('}') {
			return errors.New("expected closing JSON object delimiter")
		}
	case '[':
		for dec.More() {
			if err := checkJSONValueNoDupKeys(dec, depth+1); err != nil {
				return err
			}
		}
		end, err := dec.Token()
		if err != nil {
			return err
		}
		if end != json.Delim(']') {
			return errors.New("expected closing JSON array delimiter")
		}
	}
	return nil
}

func sha256HexRaw(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
