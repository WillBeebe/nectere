package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/critic"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	cogmemoria "github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/training"
)

const (
	// StarterRenewalManifestSchemaVersion identifies the sealed E3 renewal review/packaging manifest.
	StarterRenewalManifestSchemaVersion = "nectere/starter-renewal-manifest/v1"

	// StarterRenewalStatusPromotable indicates B3 passed on release-eligible non-fixture data and packaged cleanly.
	StarterRenewalStatusPromotable = "promotable"
	// StarterRenewalStatusBlocked indicates renewal is blocked (missing qualified data or gate failure); fallback verified.
	StarterRenewalStatusBlocked = "blocked"

	// StarterRenewalApprovalNote makes explicit that E3 artifacts grant no automatic release authorization.
	StarterRenewalApprovalNote = "offline_preparation_only_requires_separate_human_approval"

	starterRenewalManifestFileName = "renewal_manifest.json"
	starterStagedEmbeddedSubdir    = "staged_embedded"
	starterStagedPinFileName       = "embedded_pin.txt"
	maxStarterRenewalManifestBytes = 4 << 20
)

var (
	// ErrStarterRenewalInvalid indicates malformed or disallowed renewal inputs.
	ErrStarterRenewalInvalid = errors.New("cogitamus/starter-renewal: invalid renewal input")
	// ErrStarterRenewalConflict indicates a digest, policy, or provenance binding conflict.
	ErrStarterRenewalConflict = errors.New("cogitamus/starter-renewal: conflicting digest or binding")
	// ErrStarterRenewalDigest indicates corrupt or non-canonical renewal manifest JSON.
	ErrStarterRenewalDigest = errors.New("cogitamus/starter-renewal: renewal manifest digest mismatch")
)

// StarterRenewalMilestones holds Contract E review/block/expiry schedule derived from the asset and MaxAge.
type StarterRenewalMilestones struct {
	EffectiveDeadlineUnix int64     `json:"effective_deadline_unix"`
	SecondsRemaining      int64     `json:"seconds_remaining"`
	Review45dUTC          time.Time `json:"review_45d_utc"`
	CandidateDue30dUTC    time.Time `json:"candidate_due_30d_utc"`
	ReleaseBlock14dUTC    time.Time `json:"release_block_14d_utc"`
	Escalate7dUTC         time.Time `json:"escalate_7d_utc"`
	ExpiryUTC             time.Time `json:"expiry_utc"`
	Phase                 string    `json:"phase"`
}

// StarterRenewalBundleDigestRef captures canonical asset digests and derived Contract E bounds.
type StarterRenewalBundleDigestRef struct {
	BundleVersion    string                   `json:"bundle_version"`
	Source           string                   `json:"source"`
	SchemaVersion    string                   `json:"schema_version"`
	FullBundleSHA256 string                   `json:"full_bundle_sha256"`
	PayloadSHA256    string                   `json:"payload_sha256"`
	CreatedAtUTC     time.Time                `json:"created_at_utc"`
	ExpiresAtUTC     time.Time                `json:"expires_at_utc"`
	FreshAtAsOf      bool                     `json:"fresh_at_as_of"`
	Milestones       StarterRenewalMilestones `json:"milestones"`
}

// StarterRenewalCandidateBinding binds a reviewed candidate, its B1/B2/B3 artifacts, and embedded packaging digests.
type StarterRenewalCandidateBinding struct {
	DatasetID               string                           `json:"dataset_id"`
	SourceClass             training.StarterSourceClass      `json:"source_class"`
	ReleaseEligible         bool                             `json:"release_eligible"`
	SourceRevision          string                           `json:"source_revision,omitempty"`
	ManifestSHA256          string                           `json:"manifest_sha256"`
	InputDigest             string                           `json:"input_digest"`
	ProvenanceSHA256        string                           `json:"provenance_sha256"`
	ScorecardSHA256         string                           `json:"scorecard_sha256"`
	ScorecardVerdict        training.StarterScorecardVerdict `json:"scorecard_verdict"`
	ScorecardFixtureOnly    bool                             `json:"scorecard_fixture_only"`
	ScorecardCanPromote     bool                             `json:"scorecard_can_promote"`
	PrePackageSource        string                           `json:"pre_package_source"`
	PrePackageBundleVersion string                           `json:"pre_package_bundle_version"`
	PrePackageBundleSHA256  string                           `json:"pre_package_bundle_sha256"`
	PrePackagePayloadSHA256 string                           `json:"pre_package_payload_sha256"`
	PackagedEmbedded        *StarterRenewalBundleDigestRef   `json:"packaged_embedded,omitempty"`
	ExactTablesPreserved    bool                             `json:"exact_tables_preserved"`
	OldPinDistinct          bool                             `json:"old_pin_distinct"`
	OldPinAbstainsOnNew     bool                             `json:"old_pin_abstains_on_new"`
}

// StarterRenewalFallbackProof records deterministic local-only fallback behavior on stale/disabled/untrusted starter.
type StarterRenewalFallbackProof struct {
	Demonstrated               bool   `json:"demonstrated"`
	LocalObservationsPreserved int    `json:"local_observations_preserved"`
	ExpiredAbstainReason       string `json:"expired_abstain_reason"`
	DisabledFallbackMatched    bool   `json:"disabled_fallback_matched"`
	ExpiredFallbackMatched     bool   `json:"expired_fallback_matched"`
	MeetsMin24WithStarterOnly  bool   `json:"meets_min_24_with_starter_only"`
}

// StarterRenewalModelArtifacts snapshots unchanged digests of non-starter Cogito weights and Fari policies.
type StarterRenewalModelArtifacts struct {
	ReworkV1SHA256        string `json:"rework_v1_sha256"`
	ReworkV2SHA256        string `json:"rework_v2_sha256"`
	CriticWeightsSHA256   string `json:"critic_weights_sha256"`
	CriticPolicySHA256    string `json:"critic_policy_sha256"`
	TrainingPolicySHA256  string `json:"training_policy_sha256"`
	TargetedCogitosSHA256 string `json:"targeted_cogitos_sha256"`
	IncumbentBundleSHA256 string `json:"incumbent_bundle_sha256"`
}

// StarterRenewalManifest is the sealed offline review, promotion/block, and packaging proof receipt for E3.
type StarterRenewalManifest struct {
	SchemaVersion        string                          `json:"schema_version"`
	Status               string                          `json:"status"`
	Promotable           bool                            `json:"promotable"`
	AuthorizedForRelease bool                            `json:"authorized_for_release"`
	ApprovalRequired     bool                            `json:"approval_required"`
	ApprovalNote         string                          `json:"approval_note"`
	AsOfUTC              time.Time                       `json:"as_of_utc"`
	BuilderRevision      string                          `json:"builder_revision"`
	PolicyRevision       string                          `json:"policy_revision"`
	SourceClass          training.StarterSourceClass     `json:"source_class,omitempty"`
	ReleaseEligible      bool                            `json:"release_eligible"`
	HasCandidate         bool                            `json:"has_candidate"`
	Incumbent            StarterRenewalBundleDigestRef   `json:"incumbent"`
	Candidate            *StarterRenewalCandidateBinding `json:"candidate,omitempty"`
	FallbackProof        StarterRenewalFallbackProof     `json:"fallback_proof"`
	ModelArtifacts       StarterRenewalModelArtifacts    `json:"model_artifacts"`
	BlockReasons         []string                        `json:"block_reasons,omitempty"`
	ManifestSHA256       string                          `json:"manifest_sha256"`
}

// StarterRenewalOptions configures offline E3 renewal review and embedded packaging preparation.
type StarterRenewalOptions struct {
	AsOfUTC         time.Time
	BuilderRevision string
	Incumbent       *startermemoria.StarterBundle
	Candidate       *startermemoria.StarterBundle
	Provenance      *training.StarterCandidateProvenance
	Scorecard       *training.StarterScorecard
	CandidateTrust  startermemoria.TrustAnchor
	BlockReasons    []string
}

// StarterRenewalResult holds the sealed review manifest, canonical JSON, and optional packaged embedded bundle bytes.
type StarterRenewalResult struct {
	Manifest              StarterRenewalManifest
	ManifestJSON          []byte
	PackagedBundle        *startermemoria.StarterBundle
	PackagedBundleJSON    []byte
	PackagedFullSHA256    string
	PackagedPayloadSHA256 string
}

// ComputeDigest computes the canonical SHA-256 hex digest of m with ManifestSHA256 cleared.
func (m StarterRenewalManifest) ComputeDigest() (string, error) {
	cp := m
	cp.ManifestSHA256 = ""
	raw, err := json.Marshal(cp)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// Seal validates structural invariants and stamps ManifestSHA256.
func (m *StarterRenewalManifest) Seal() error {
	if m == nil {
		return fmt.Errorf("%w: nil renewal manifest", ErrStarterRenewalDigest)
	}
	if err := m.validateUnsigned(); err != nil {
		return err
	}
	d, err := m.ComputeDigest()
	if err != nil {
		return err
	}
	m.ManifestSHA256 = d
	return nil
}

// Validate verifies structural invariants and ManifestSHA256 integrity.
func (m StarterRenewalManifest) Validate() error {
	if err := m.validateUnsigned(); err != nil {
		return err
	}
	if len(m.ManifestSHA256) != 64 {
		return fmt.Errorf("%w: invalid manifest_sha256", ErrStarterRenewalDigest)
	}
	want, err := m.ComputeDigest()
	if err != nil {
		return err
	}
	if subtle.ConstantTimeCompare([]byte(m.ManifestSHA256), []byte(want)) != 1 {
		return fmt.Errorf("%w: manifest_sha256 %q != computed %q", ErrStarterRenewalDigest, m.ManifestSHA256, want)
	}
	return nil
}

// CanonicalBytes returns verified canonical JSON bytes for m.
func (m StarterRenewalManifest) CanonicalBytes() ([]byte, error) {
	if err := m.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(m)
}

func (m StarterRenewalManifest) validateUnsigned() error {
	if m.SchemaVersion != StarterRenewalManifestSchemaVersion {
		return fmt.Errorf("%w: unsupported schema_version %q", ErrStarterRenewalInvalid, m.SchemaVersion)
	}
	if m.AuthorizedForRelease {
		return fmt.Errorf("%w: authorized_for_release must be false for offline preparation", ErrStarterRenewalInvalid)
	}
	if !m.ApprovalRequired || m.ApprovalNote != StarterRenewalApprovalNote {
		return fmt.Errorf("%w: approval_required and canonical approval_note must be preserved", ErrStarterRenewalInvalid)
	}
	if m.AsOfUTC.IsZero() || m.AsOfUTC.Unix() <= 0 {
		return fmt.Errorf("%w: invalid as_of_utc", ErrStarterRenewalInvalid)
	}
	if m.PolicyRevision != training.PolicySourceSHA256() {
		return fmt.Errorf("%w: policy_revision %q != compiled %q", ErrStarterRenewalConflict, m.PolicyRevision, training.PolicySourceSHA256())
	}
	if err := training.ValidateCleanText("builder_revision", m.BuilderRevision); err != nil {
		return err
	}
	for i, reason := range m.BlockReasons {
		if err := training.ValidateCleanText(fmt.Sprintf("block_reasons[%d]", i), reason); err != nil {
			return err
		}
	}

	switch m.Status {
	case StarterRenewalStatusPromotable:
		if !m.Promotable || !m.HasCandidate || m.Candidate == nil || m.Candidate.PackagedEmbedded == nil {
			return fmt.Errorf("%w: promotable status requires promotable=true and packaged candidate", ErrStarterRenewalInvalid)
		}
		if isMissingRevision(m.BuilderRevision) {
			return fmt.Errorf("%w: promotable status requires concrete builder_revision", ErrStarterRenewalInvalid)
		}
		if isMissingRevision(m.Candidate.SourceRevision) {
			return fmt.Errorf("%w: promotable status requires concrete candidate source_revision", ErrStarterRenewalInvalid)
		}
		if err := training.ValidateCleanText("candidate.source_revision", m.Candidate.SourceRevision); err != nil {
			return err
		}
		if m.SourceClass != training.StarterSourceReleaseEligible || !m.ReleaseEligible {
			return fmt.Errorf("%w: promotable status requires release-eligible source", ErrStarterRenewalInvalid)
		}
		if m.Candidate.ScorecardVerdict != training.StarterVerdictPass || !m.Candidate.ScorecardCanPromote || m.Candidate.ScorecardFixtureOnly {
			return fmt.Errorf("%w: promotable status requires non-fixture B3 pass verdict", ErrStarterRenewalInvalid)
		}
		if !m.FallbackProof.Demonstrated || !m.FallbackProof.DisabledFallbackMatched || !m.FallbackProof.ExpiredFallbackMatched || m.FallbackProof.MeetsMin24WithStarterOnly {
			return fmt.Errorf("%w: promotable status requires verified fallback_proof", ErrStarterRenewalInvalid)
		}
		if !m.Candidate.ExactTablesPreserved {
			return fmt.Errorf("%w: promotable status requires exact_tables_preserved=true", ErrStarterRenewalInvalid)
		}
		if !m.Candidate.OldPinDistinct || !m.Candidate.OldPinAbstainsOnNew {
			return fmt.Errorf("%w: promotable status requires old_pin_distinct and old_pin_abstains_on_new", ErrStarterRenewalInvalid)
		}
		if !m.Candidate.PackagedEmbedded.FreshAtAsOf || m.Candidate.PackagedEmbedded.Source != startermemoria.SourceEmbeddedPinned {
			return fmt.Errorf("%w: promotable status requires fresh embedded-pinned packaged candidate", ErrStarterRenewalInvalid)
		}
		if len(m.BlockReasons) > 0 {
			return fmt.Errorf("%w: promotable status cannot carry block_reasons", ErrStarterRenewalInvalid)
		}
	case StarterRenewalStatusBlocked:
		if m.Promotable {
			return fmt.Errorf("%w: blocked status cannot set promotable=true", ErrStarterRenewalInvalid)
		}
		if len(m.BlockReasons) == 0 {
			return fmt.Errorf("%w: blocked status requires non-empty block_reasons", ErrStarterRenewalInvalid)
		}
		if m.Candidate != nil && m.Candidate.PackagedEmbedded != nil {
			return fmt.Errorf("%w: blocked status must not emit packaged embedded candidate", ErrStarterRenewalInvalid)
		}
		if !m.FallbackProof.Demonstrated || m.FallbackProof.MeetsMin24WithStarterOnly {
			return fmt.Errorf("%w: blocked status requires verified fallback_proof", ErrStarterRenewalInvalid)
		}
	default:
		return fmt.Errorf("%w: unsupported status %q", ErrStarterRenewalInvalid, m.Status)
	}
	return nil
}

// ParseStarterRenewalManifestJSON parses canonical StarterRenewalManifest JSON and verifies its digest.
func ParseStarterRenewalManifestJSON(raw []byte) (StarterRenewalManifest, error) {
	if len(raw) == 0 || len(raw) > maxStarterRenewalManifestBytes {
		return StarterRenewalManifest{}, fmt.Errorf("%w: renewal manifest length %d out of bounds", ErrStarterRenewalDigest, len(raw))
	}
	var m StarterRenewalManifest
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil {
		return StarterRenewalManifest{}, fmt.Errorf("%w: decode renewal manifest: %v", ErrStarterRenewalDigest, err)
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return StarterRenewalManifest{}, fmt.Errorf("%w: unexpected trailing JSON data", ErrStarterRenewalDigest)
	}
	if err := m.Validate(); err != nil {
		return StarterRenewalManifest{}, err
	}
	canon, err := json.Marshal(m)
	if err != nil {
		return StarterRenewalManifest{}, err
	}
	if !bytes.Equal(canon, raw) {
		return StarterRenewalManifest{}, fmt.Errorf("%w: renewal manifest JSON is not canonical", ErrStarterRenewalDigest)
	}
	return m, nil
}

// DeriveStarterMilestones computes Contract E schedule milestones strictly from bundle timestamps and DefaultMaxAge.
func DeriveStarterMilestones(b *startermemoria.StarterBundle, asOfUTC time.Time, maxAge time.Duration) StarterRenewalMilestones {
	if b == nil {
		return StarterRenewalMilestones{Phase: "invalid_bundle"}
	}
	if maxAge == 0 {
		maxAge = startermemoria.DefaultMaxAge
	}
	asOfUnix := asOfUTC.UTC().Unix()
	deadline := b.ExpiresAtUnix
	if maxAge > 0 {
		maxSec := int64(maxAge / time.Second)
		if b.CreatedAtUnix > (1<<63-1)-maxSec {
			// Overflow-safe clamp to expiresAt.
		} else if ageEnd := b.CreatedAtUnix + maxSec; ageEnd < deadline {
			deadline = ageEnd
		}
	}
	rem := deadline - asOfUnix

	phase := "fresh"
	switch {
	case asOfUnix < b.CreatedAtUnix:
		phase = "future_creation"
	case rem <= 0:
		phase = "expired_or_stale"
	case rem <= 7*86400:
		phase = "escalate_7d"
	case rem <= 14*86400:
		phase = "release_block_14d"
	case rem <= 30*86400:
		phase = "candidate_due_30d"
	case rem <= 45*86400:
		phase = "review_45d"
	}

	return StarterRenewalMilestones{
		EffectiveDeadlineUnix: deadline,
		SecondsRemaining:      rem,
		Review45dUTC:          time.Unix(deadline-45*86400, 0).UTC(),
		CandidateDue30dUTC:    time.Unix(deadline-30*86400, 0).UTC(),
		ReleaseBlock14dUTC:    time.Unix(deadline-14*86400, 0).UTC(),
		Escalate7dUTC:         time.Unix(deadline-7*86400, 0).UTC(),
		ExpiryUTC:             time.Unix(deadline, 0).UTC(),
		Phase:                 phase,
	}
}

// SnapshotModelArtifacts returns unchanged SHA-256 digests for all embedded non-starter models and policies.
func SnapshotModelArtifacts() StarterRenewalModelArtifacts {
	return StarterRenewalModelArtifacts{
		ReworkV1SHA256:        rework.Version(),
		ReworkV2SHA256:        rework.VersionV2(),
		CriticWeightsSHA256:   critic.Version(),
		CriticPolicySHA256:    critic.PolicySHA256(),
		TrainingPolicySHA256:  training.PolicySourceSHA256(),
		TargetedCogitosSHA256: sha256Hex(training.EmbeddedArtifactJSON()),
		IncumbentBundleSHA256: startermemoria.EmbeddedBundleSHA256,
	}
}

// PackageCandidateAsEmbedded re-labels a verified B3-passing release-eligible candidate as embedded-pinned,
// recomputes inner payload BundleSHA256 before full-byte canonical JSON serialization, and verifies full
// schema, table equality, and pinned digest parsing without mutating caller inputs.
func PackageCandidateAsEmbedded(candidate *startermemoria.StarterBundle) (
	packaged *startermemoria.StarterBundle,
	canonBytes []byte,
	fullBundleSHA string,
	payloadSHA string,
	err error,
) {
	if candidate == nil {
		return nil, nil, "", "", fmt.Errorf("%w: nil candidate bundle", ErrStarterRenewalInvalid)
	}
	if candidate.Source == startermemoria.SourceSignedLocal {
		return nil, nil, "", "", fmt.Errorf("%w: signed-local overlay must remain local-only and cannot be packaged as embedded-pinned", ErrStarterRenewalInvalid)
	}
	if err := candidate.ValidateSchema(); err != nil {
		return nil, nil, "", "", fmt.Errorf("%w: candidate schema invalid: %v", ErrStarterRenewalInvalid, err)
	}
	if !candidate.VerifyDigest() {
		return nil, nil, "", "", fmt.Errorf("%w: candidate digest invalid", ErrStarterRenewalConflict)
	}

	cp := *candidate
	cp.Source = startermemoria.SourceEmbeddedPinned
	cp.SignerKeyID = ""
	cp.Signature = ""

	// Recompute inner payload digest before canonical full-byte serialization.
	if err := cp.SetDigest(); err != nil {
		return nil, nil, "", "", fmt.Errorf("%w: recompute embedded payload digest: %v", ErrStarterRenewalInvalid, err)
	}
	if err := cp.ValidateSchema(); err != nil {
		return nil, nil, "", "", fmt.Errorf("%w: packaged schema invalid: %v", ErrStarterRenewalInvalid, err)
	}
	canon, err := cp.CanonicalBytes()
	if err != nil {
		return nil, nil, "", "", fmt.Errorf("%w: encode packaged canonical JSON: %v", ErrStarterRenewalInvalid, err)
	}
	fullSHA, err := cp.CanonicalBundleSHA256()
	if err != nil {
		return nil, nil, "", "", fmt.Errorf("%w: compute packaged full digest: %v", ErrStarterRenewalInvalid, err)
	}

	parsed, err := startermemoria.ParseStarterBundle(canon, startermemoria.WithPinnedDigest(fullSHA))
	if err != nil {
		return nil, nil, "", "", fmt.Errorf("%w: verify packaged embedded bundle: %v", ErrStarterRenewalConflict, err)
	}
	if parsed.Duration != candidate.Duration ||
		parsed.ReworkRisk != candidate.ReworkRisk ||
		parsed.EligibilityWake != candidate.EligibilityWake ||
		parsed.TaperCache != candidate.TaperCache ||
		parsed.CompatEnv != candidate.CompatEnv ||
		parsed.CreatedAtUnix != candidate.CreatedAtUnix ||
		parsed.ExpiresAtUnix != candidate.ExpiresAtUnix ||
		parsed.BundleVersion != candidate.BundleVersion {
		return nil, nil, "", "", fmt.Errorf("%w: packaged bundle tables or metadata drifted from reviewed candidate", ErrStarterRenewalConflict)
	}
	return parsed, canon, fullSHA, parsed.BundleSHA256, nil
}

// DemonstrateNoStarterFallback verifies fail-closed local-only fallback on an isolated ephemeral store
// without touching live directories or extending any timestamps.
func DemonstrateNoStarterFallback(incumbent *startermemoria.StarterBundle, nowUTC time.Time) (StarterRenewalFallbackProof, error) {
	if incumbent == nil {
		emb, err := startermemoria.LoadEmbeddedStarterBundle()
		if err != nil {
			return StarterRenewalFallbackProof{}, err
		}
		incumbent = emb
	}
	tmpDir, err := os.MkdirTemp("", "starter-renewal-fallback-*")
	if err != nil {
		return StarterRenewalFallbackProof{}, fmt.Errorf("create temp fallback dir: %w", err)
	}
	defer func() {
		_ = os.RemoveAll(tmpDir)
	}()

	st := experience.NewStore(tmpDir)
	// Seed 12 local observations (one full Memoria batch, <24) so starter gating
	// and non-zero local fallback are both observable.
	seedEvents := make([]cogmemoria.Event, 12)
	for i := range seedEvents {
		outcome := 2
		if i < 2 {
			outcome = 0
		} else if i < 6 {
			outcome = 1
		}
		seedEvents[i] = cogmemoria.Event{A: 0, B: 0, Outcome: outcome}
	}
	if err := st.Learn("fallback-root-1", seedEvents); err != nil {
		return StarterRenewalFallbackProof{}, fmt.Errorf("seed local observations: %w", err)
	}

	curVer, err := cogmemoria.Current(tmpDir, experience.Room)
	if err != nil {
		return StarterRenewalFallbackProof{}, fmt.Errorf("cogmemoria.Current: %w", err)
	}
	plain, err := experience.Load(tmpDir, curVer)
	if err != nil {
		return StarterRenewalFallbackProof{}, fmt.Errorf("experience.Load plain: %w", err)
	}
	plainFC := plain.Forecast(0, 0)

	// 1. Disabled fallback mode (NECTERE_STARTER_MEMORIA=off equivalent).
	mDisabled, _, err := st.PinWithStarter("fallback-disabled", experience.StarterOptions{
		DisableStarter: true,
		Now:            nowUTC.UTC(),
	})
	if err != nil {
		return StarterRenewalFallbackProof{}, fmt.Errorf("PinWithStarter disabled: %w", err)
	}
	fcDisabled := mDisabled.ForecastWithStarter(0, 0)
	disabledOK := !fcDisabled.UsedStarter &&
		fcDisabled.Abstained &&
		plainFC.Evidence == 12 &&
		fcDisabled.Forecast == plainFC &&
		!fcDisabled.MeetsMinEvidence(24)

	// 2. Past-expiry fallback mode (never extend timestamps).
	expiredAt := time.Unix(incumbent.ExpiresAtUnix+60, 0).UTC()
	bundleCopy := *incumbent
	trust := startermemoria.TrustAnchor{}
	if incumbent.Source != startermemoria.SourceEmbeddedPinned {
		if d, dErr := incumbent.CanonicalBundleSHA256(); dErr == nil {
			trust.PinnedDigests = []string{d}
		}
	}
	mExpired, err := experience.LoadWithStarter(tmpDir, plain.LocalVersion(), experience.StarterOptions{
		Bundle: &bundleCopy,
		Blend:  startermemoria.BlendConfig{Trust: trust},
		Now:    expiredAt,
	})
	if err != nil {
		return StarterRenewalFallbackProof{}, fmt.Errorf("LoadWithStarter expired: %w", err)
	}
	fcExpired := mExpired.ForecastWithStarterAt(0, 0, expiredAt)
	expiredOK := !fcExpired.UsedStarter &&
		fcExpired.Abstained &&
		fcExpired.AbstainReason == startermemoria.AbstainExpiredOrStale &&
		fcExpired.Forecast == plainFC &&
		fcExpired.EffectivePriorWeight == 0 &&
		!fcExpired.MeetsMinEvidence(24)

	return StarterRenewalFallbackProof{
		Demonstrated:               disabledOK && expiredOK,
		LocalObservationsPreserved: plainFC.Evidence,
		ExpiredAbstainReason:       string(fcExpired.AbstainReason),
		DisabledFallbackMatched:    disabledOK,
		ExpiredFallbackMatched:     expiredOK,
		MeetsMin24WithStarterOnly:  fcDisabled.MeetsMinEvidence(24) || fcExpired.MeetsMinEvidence(24),
	}, nil
}

// verifyOldPinAbstainsOnPackaged verifies that a persisted root pinned to incSHA cleanly abstains
// with AbstainDigestMismatch when only the new packaged bundle is supplied, while preserving local history.
func verifyOldPinAbstainsOnPackaged(incumbent *startermemoria.StarterBundle, newPkg *startermemoria.StarterBundle, newFullSHA string, nowUTC time.Time) (bool, error) {
	if incumbent == nil || newPkg == nil {
		return false, nil
	}
	tmpDir, err := os.MkdirTemp("", "starter-renewal-pin-check-*")
	if err != nil {
		return false, fmt.Errorf("create temp pin dir: %w", err)
	}
	defer func() {
		_ = os.RemoveAll(tmpDir)
	}()

	st := experience.NewStore(tmpDir)
	pinEvents := make([]cogmemoria.Event, 12)
	for i := range pinEvents {
		pinEvents[i] = cogmemoria.Event{A: 0, B: 0, Outcome: i % 3}
	}
	if err := st.Learn("old-pin-root", pinEvents); err != nil {
		return false, fmt.Errorf("seed pin-check store: %w", err)
	}

	incSHA, err := incumbent.CanonicalBundleSHA256()
	if err != nil {
		return false, err
	}
	var incTrust startermemoria.TrustAnchor
	if incumbent.Source != startermemoria.SourceEmbeddedPinned {
		incTrust.PinnedDigests = []string{incSHA}
	}
	incCopy := *incumbent
	_, dp1, err := st.PinWithStarter("old-pin-root", experience.StarterOptions{
		Bundle: &incCopy,
		Blend:  startermemoria.BlendConfig{Trust: incTrust},
		Now:    time.Unix(incumbent.CreatedAtUnix+60, 0).UTC(),
	})
	if err != nil {
		return false, fmt.Errorf("pin old root: %w", err)
	}
	if dp1.StarterBundleSHA256 != incSHA {
		return false, nil
	}

	// Simulate restart with upgraded embedded candidate without touching saved root pin.
	stRestart := experience.NewStore(tmpDir)
	newCopy := *newPkg
	mRestart, _, err := stRestart.PinWithStarter("old-pin-root", experience.StarterOptions{
		Bundle: &newCopy,
		Blend:  startermemoria.BlendConfig{Trust: startermemoria.TrustAnchor{PinnedDigests: []string{newFullSHA}}},
		Now:    nowUTC.UTC(),
	})
	if err != nil {
		return false, fmt.Errorf("restart with upgraded bundle: %w", err)
	}
	fc := mRestart.ForecastWithStarter(0, 0)
	abstainedOnMismatch := !mRestart.HasStarter() &&
		!fc.UsedStarter &&
		fc.Abstained &&
		fc.AbstainReason == startermemoria.AbstainDigestMismatch &&
		fc.Forecast.Evidence == 12
	return abstainedOnMismatch, nil
}

// BuildStarterRenewalManifest evaluates renewal eligibility from B3, binds all digests cleanly,
// verifies fallback behavior, and prepares embedded packaging metadata when promotable.
func BuildStarterRenewalManifest(opts StarterRenewalOptions) (StarterRenewalResult, error) {
	if opts.AsOfUTC.IsZero() || opts.AsOfUTC.Unix() <= 0 {
		return StarterRenewalResult{}, fmt.Errorf("%w: fixed UTC as-of timestamp is required", ErrStarterRenewalInvalid)
	}
	asOf := opts.AsOfUTC.UTC()
	builderRev := strings.TrimSpace(opts.BuilderRevision)
	if builderRev == "" {
		builderRev = "unspecified"
	}
	if err := training.ValidateCleanText("builder_revision", builderRev); err != nil {
		return StarterRenewalResult{}, err
	}

	var inc startermemoria.StarterBundle
	if opts.Incumbent == nil {
		emb, err := startermemoria.LoadEmbeddedStarterBundle()
		if err != nil {
			return StarterRenewalResult{}, fmt.Errorf("%w: load embedded incumbent: %v", ErrStarterRenewalInvalid, err)
		}
		inc = *emb
	} else {
		inc = *opts.Incumbent
	}
	if err := inc.ValidateSchema(); err != nil {
		return StarterRenewalResult{}, fmt.Errorf("%w: invalid incumbent schema: %v", ErrStarterRenewalInvalid, err)
	}
	if !inc.VerifyDigest() {
		return StarterRenewalResult{}, fmt.Errorf("%w: incumbent digest mismatch", ErrStarterRenewalConflict)
	}
	incFullSHA, err := inc.CanonicalBundleSHA256()
	if err != nil {
		return StarterRenewalResult{}, fmt.Errorf("%w: compute incumbent canonical digest: %v", ErrStarterRenewalConflict, err)
	}
	incMilestones := DeriveStarterMilestones(&inc, asOf, startermemoria.DefaultMaxAge)
	incRef := StarterRenewalBundleDigestRef{
		BundleVersion:    inc.BundleVersion,
		Source:           inc.Source,
		SchemaVersion:    inc.SchemaVersion,
		FullBundleSHA256: incFullSHA,
		PayloadSHA256:    inc.BundleSHA256,
		CreatedAtUTC:     time.Unix(inc.CreatedAtUnix, 0).UTC(),
		ExpiresAtUTC:     time.Unix(inc.ExpiresAtUnix, 0).UTC(),
		FreshAtAsOf:      inc.IsFresh(asOf.Unix(), startermemoria.DefaultMaxAge),
		Milestones:       incMilestones,
	}

	fallbackProof, err := DemonstrateNoStarterFallback(&inc, asOf)
	if err != nil {
		return StarterRenewalResult{}, fmt.Errorf("%w: fallback demonstration failed: %v", ErrStarterRenewalInvalid, err)
	}
	if !fallbackProof.Demonstrated || !fallbackProof.DisabledFallbackMatched || !fallbackProof.ExpiredFallbackMatched || fallbackProof.MeetsMin24WithStarterOnly {
		return StarterRenewalResult{}, fmt.Errorf("%w: fallback demonstration incomplete", ErrStarterRenewalInvalid)
	}
	artifacts := SnapshotModelArtifacts()

	hasAnyCandInput := opts.Candidate != nil || opts.Provenance != nil || opts.Scorecard != nil
	if !hasAnyCandInput {
		reasons := append([]string(nil), opts.BlockReasons...)
		if len(reasons) == 0 {
			reasons = []string{"blocked:no_qualified_release_eligible_data"}
		}
		man := StarterRenewalManifest{
			SchemaVersion:        StarterRenewalManifestSchemaVersion,
			Status:               StarterRenewalStatusBlocked,
			Promotable:           false,
			AuthorizedForRelease: false,
			ApprovalRequired:     true,
			ApprovalNote:         StarterRenewalApprovalNote,
			AsOfUTC:              asOf,
			BuilderRevision:      builderRev,
			PolicyRevision:       training.PolicySourceSHA256(),
			ReleaseEligible:      false,
			HasCandidate:         false,
			Incumbent:            incRef,
			FallbackProof:        fallbackProof,
			ModelArtifacts:       artifacts,
			BlockReasons:         reasons,
		}
		if err := man.Seal(); err != nil {
			return StarterRenewalResult{}, err
		}
		manJSON, err := man.CanonicalBytes()
		if err != nil {
			return StarterRenewalResult{}, err
		}
		return StarterRenewalResult{
			Manifest:     man,
			ManifestJSON: manJSON,
		}, nil
	}

	if opts.Candidate == nil || opts.Provenance == nil || opts.Scorecard == nil {
		return StarterRenewalResult{}, fmt.Errorf("%w: candidate, provenance, and scorecard must all be supplied together", ErrStarterRenewalInvalid)
	}
	cand := *opts.Candidate
	prov := *opts.Provenance
	sc := *opts.Scorecard

	if err := prov.Validate(); err != nil {
		return StarterRenewalResult{}, fmt.Errorf("%w: invalid provenance: %v", ErrStarterRenewalConflict, err)
	}
	if err := sc.Validate(); err != nil {
		return StarterRenewalResult{}, fmt.Errorf("%w: invalid scorecard: %v", ErrStarterRenewalConflict, err)
	}
	if cand.SchemaVersion != startermemoria.SchemaVersion || cand.BundleSHA256 == "" {
		if err := cand.ValidateSchema(); err != nil {
			return StarterRenewalResult{}, fmt.Errorf("%w: invalid candidate schema: %v", ErrStarterRenewalInvalid, err)
		}
	}
	if !cand.VerifyDigest() {
		return StarterRenewalResult{}, fmt.Errorf("%w: candidate digest mismatch", ErrStarterRenewalConflict)
	}
	if err := cand.ValidateSchema(); err != nil {
		return StarterRenewalResult{}, fmt.Errorf("%w: invalid candidate schema: %v", ErrStarterRenewalInvalid, err)
	}
	if !hasTrustAnchor(opts.CandidateTrust) {
		return StarterRenewalResult{}, fmt.Errorf("%w: explicit candidate trust anchor required", ErrStarterRenewalConflict)
	}
	trusted, _, provErr := cand.VerifyProvenance(opts.CandidateTrust)
	if !trusted {
		return StarterRenewalResult{}, fmt.Errorf("%w: candidate provenance verification failed: %v", ErrStarterRenewalConflict, provErr)
	}
	candFullSHA, err := cand.CanonicalBundleSHA256()
	if err != nil {
		return StarterRenewalResult{}, fmt.Errorf("%w: candidate canonical digest: %v", ErrStarterRenewalConflict, err)
	}

	if err := verifyRenewalBindings(incFullSHA, candFullSHA, &cand, &prov, &sc); err != nil {
		return StarterRenewalResult{}, err
	}
	if err := verifyScorecardConsistency(sc); err != nil {
		return StarterRenewalResult{}, err
	}

	var reasons []string
	reasons = append(reasons, opts.BlockReasons...)
	if isMissingRevision(builderRev) {
		reasons = append(reasons, "blocked:missing_builder_revision")
	}
	if isMissingRevision(prov.SourceRevision) {
		reasons = append(reasons, "blocked:missing_source_revision")
	}
	if cand.Source == startermemoria.SourceSignedLocal {
		reasons = append(reasons, "blocked:candidate_signed_local_only")
	}
	if prov.SourceClass != training.StarterSourceReleaseEligible || !prov.ReleaseEligible ||
		sc.SourceClass != training.StarterSourceReleaseEligible || !sc.ReleaseEligible {
		reasons = append(reasons, "blocked:source_not_release_eligible")
	}
	if sc.FixtureOnly {
		reasons = append(reasons, "blocked:scorecard_fixture_only")
	}
	if sc.BaselineExportFlagPresent {
		reasons = append(reasons, "blocked:baseline_export_not_promotion")
	}
	if sc.Verdict != training.StarterVerdictPass {
		reasons = append(reasons, fmt.Sprintf("blocked:scorecard_verdict_%s", sc.Verdict))
	}
	if !sc.CanPromoteRelease {
		reasons = append(reasons, "blocked:scorecard_not_promotable")
	}
	if !sc.AllGatedMetricsPassed {
		reasons = append(reasons, "blocked:scorecard_gated_metrics_failed")
	}
	if !sc.AllSupportFloorsMet {
		reasons = append(reasons, "blocked:scorecard_support_floors_unmet")
	}
	if sc.Bootstrap.Resamples < training.DefaultBootstrapResamples {
		reasons = append(reasons, "blocked:scorecard_insufficient_resamples")
	}
	if !sc.ShiftedSynthetic.Passed {
		reasons = append(reasons, "blocked:scorecard_shifted_synthetic_failed")
	}
	for _, gc := range sc.GateComparisons {
		if !gc.Finite || !gc.Passed {
			reasons = append(reasons, "blocked:scorecard_gate_comparison_failed")
			break
		}
	}
	if !cand.IsFresh(asOf.Unix(), startermemoria.DefaultMaxAge) {
		reasons = append(reasons, "blocked:candidate_not_fresh_at_as_of")
	}

	binding := StarterRenewalCandidateBinding{
		DatasetID:               sc.DatasetID,
		SourceClass:             sc.SourceClass,
		ReleaseEligible:         sc.ReleaseEligible,
		SourceRevision:          strings.TrimSpace(prov.SourceRevision),
		ManifestSHA256:          sc.ManifestSHA256,
		InputDigest:             sc.InputDigest,
		ProvenanceSHA256:        sc.ProvenanceSHA256,
		ScorecardSHA256:         sc.ScorecardSHA256,
		ScorecardVerdict:        sc.Verdict,
		ScorecardFixtureOnly:    sc.FixtureOnly,
		ScorecardCanPromote:     sc.CanPromoteRelease,
		PrePackageSource:        cand.Source,
		PrePackageBundleVersion: cand.BundleVersion,
		PrePackageBundleSHA256:  candFullSHA,
		PrePackagePayloadSHA256: cand.BundleSHA256,
		OldPinDistinct:          subtle.ConstantTimeCompare([]byte(candFullSHA), []byte(incFullSHA)) != 1,
	}

	if len(reasons) > 0 {
		man := StarterRenewalManifest{
			SchemaVersion:        StarterRenewalManifestSchemaVersion,
			Status:               StarterRenewalStatusBlocked,
			Promotable:           false,
			AuthorizedForRelease: false,
			ApprovalRequired:     true,
			ApprovalNote:         StarterRenewalApprovalNote,
			AsOfUTC:              asOf,
			BuilderRevision:      builderRev,
			PolicyRevision:       training.PolicySourceSHA256(),
			SourceClass:          sc.SourceClass,
			ReleaseEligible:      sc.ReleaseEligible,
			HasCandidate:         true,
			Incumbent:            incRef,
			Candidate:            &binding,
			FallbackProof:        fallbackProof,
			ModelArtifacts:       artifacts,
			BlockReasons:         reasons,
		}
		if err := man.Seal(); err != nil {
			return StarterRenewalResult{}, err
		}
		manJSON, err := man.CanonicalBytes()
		if err != nil {
			return StarterRenewalResult{}, err
		}
		return StarterRenewalResult{
			Manifest:     man,
			ManifestJSON: manJSON,
		}, nil
	}

	pkg, pkgJSON, pkgFullSHA, pkgPayloadSHA, err := PackageCandidateAsEmbedded(&cand)
	if err != nil {
		return StarterRenewalResult{}, err
	}
	oldPinDistinct := subtle.ConstantTimeCompare([]byte(pkgFullSHA), []byte(incFullSHA)) != 1
	oldPinAbstains, err := verifyOldPinAbstainsOnPackaged(&inc, pkg, pkgFullSHA, asOf)
	if err != nil {
		return StarterRenewalResult{}, err
	}
	if !oldPinDistinct || !pkg.IsFresh(asOf.Unix(), startermemoria.DefaultMaxAge) || (oldPinDistinct && !oldPinAbstains) {
		var lateReasons []string
		if !oldPinDistinct {
			lateReasons = append(lateReasons, "blocked:packaged_digest_not_distinct_from_incumbent")
		}
		if !pkg.IsFresh(asOf.Unix(), startermemoria.DefaultMaxAge) {
			lateReasons = append(lateReasons, "blocked:packaged_candidate_not_fresh")
		}
		if oldPinDistinct && !oldPinAbstains {
			return StarterRenewalResult{}, fmt.Errorf("%w: old pin check failed to abstain on packaged bundle", ErrStarterRenewalConflict)
		}
		man := StarterRenewalManifest{
			SchemaVersion:        StarterRenewalManifestSchemaVersion,
			Status:               StarterRenewalStatusBlocked,
			Promotable:           false,
			AuthorizedForRelease: false,
			ApprovalRequired:     true,
			ApprovalNote:         StarterRenewalApprovalNote,
			AsOfUTC:              asOf,
			BuilderRevision:      builderRev,
			PolicyRevision:       training.PolicySourceSHA256(),
			SourceClass:          sc.SourceClass,
			ReleaseEligible:      sc.ReleaseEligible,
			HasCandidate:         true,
			Incumbent:            incRef,
			Candidate:            &binding,
			FallbackProof:        fallbackProof,
			ModelArtifacts:       artifacts,
			BlockReasons:         lateReasons,
		}
		if err := man.Seal(); err != nil {
			return StarterRenewalResult{}, err
		}
		manJSON, err := man.CanonicalBytes()
		if err != nil {
			return StarterRenewalResult{}, err
		}
		return StarterRenewalResult{
			Manifest:     man,
			ManifestJSON: manJSON,
		}, nil
	}

	pkgMilestones := DeriveStarterMilestones(pkg, asOf, startermemoria.DefaultMaxAge)
	binding.ExactTablesPreserved = true
	binding.OldPinDistinct = oldPinDistinct
	binding.OldPinAbstainsOnNew = oldPinAbstains
	binding.PackagedEmbedded = &StarterRenewalBundleDigestRef{
		BundleVersion:    pkg.BundleVersion,
		Source:           pkg.Source,
		SchemaVersion:    pkg.SchemaVersion,
		FullBundleSHA256: pkgFullSHA,
		PayloadSHA256:    pkgPayloadSHA,
		CreatedAtUTC:     time.Unix(pkg.CreatedAtUnix, 0).UTC(),
		ExpiresAtUTC:     time.Unix(pkg.ExpiresAtUnix, 0).UTC(),
		FreshAtAsOf:      pkg.IsFresh(asOf.Unix(), startermemoria.DefaultMaxAge),
		Milestones:       pkgMilestones,
	}

	man := StarterRenewalManifest{
		SchemaVersion:        StarterRenewalManifestSchemaVersion,
		Status:               StarterRenewalStatusPromotable,
		Promotable:           true,
		AuthorizedForRelease: false,
		ApprovalRequired:     true,
		ApprovalNote:         StarterRenewalApprovalNote,
		AsOfUTC:              asOf,
		BuilderRevision:      builderRev,
		PolicyRevision:       training.PolicySourceSHA256(),
		SourceClass:          sc.SourceClass,
		ReleaseEligible:      sc.ReleaseEligible,
		HasCandidate:         true,
		Incumbent:            incRef,
		Candidate:            &binding,
		FallbackProof:        fallbackProof,
		ModelArtifacts:       artifacts,
	}
	if err := man.Seal(); err != nil {
		return StarterRenewalResult{}, err
	}
	manJSON, err := man.CanonicalBytes()
	if err != nil {
		return StarterRenewalResult{}, err
	}
	return StarterRenewalResult{
		Manifest:              man,
		ManifestJSON:          manJSON,
		PackagedBundle:        pkg,
		PackagedBundleJSON:    pkgJSON,
		PackagedFullSHA256:    pkgFullSHA,
		PackagedPayloadSHA256: pkgPayloadSHA,
	}, nil
}

func isMissingRevision(rev string) bool {
	trimmed := strings.TrimSpace(rev)
	return trimmed == "" || strings.EqualFold(trimmed, "unspecified")
}

func hasTrustAnchor(trust startermemoria.TrustAnchor) bool {
	return len(trust.PinnedDigests) > 0 || len(trust.TrustedPublicKeys) > 0 || len(trust.TrustedKeys) > 0
}

func verifyScorecardConsistency(sc training.StarterScorecard) error {
	if !sc.CanPromoteRelease && sc.Verdict != training.StarterVerdictPass {
		return nil
	}
	if sc.FixtureOnly {
		return nil
	}
	if !sc.AllGatedMetricsPassed || !sc.AllSupportFloorsMet || sc.Bootstrap.Resamples < training.DefaultBootstrapResamples || !sc.ShiftedSynthetic.Passed || len(sc.GateComparisons) == 0 {
		return fmt.Errorf("%w: inconsistent promotable scorecard gate state", ErrStarterRenewalConflict)
	}
	for _, gc := range sc.GateComparisons {
		if !gc.Finite || !gc.Passed {
			return fmt.Errorf("%w: inconsistent promotable scorecard gate comparison %q", ErrStarterRenewalConflict, gc.ID)
		}
	}
	return nil
}

func verifyRenewalBindings(
	incFullSHA, candFullSHA string,
	cand *startermemoria.StarterBundle,
	prov *training.StarterCandidateProvenance,
	sc *training.StarterScorecard,
) error {
	eq := func(label, a, b string) error {
		if subtle.ConstantTimeCompare([]byte(a), []byte(b)) != 1 {
			return fmt.Errorf("%w: %s mismatch (%q vs %q)", ErrStarterRenewalConflict, label, a, b)
		}
		return nil
	}
	for _, chk := range []struct {
		label, a, b string
	}{
		{"policy_revision_prov", prov.PolicyRevision, training.PolicySourceSHA256()},
		{"policy_revision_scorecard", sc.PolicyRevision, training.PolicySourceSHA256()},
		{"manifest_sha256", prov.ManifestSHA256, sc.ManifestSHA256},
		{"input_digest", prov.InputDigest, sc.InputDigest},
		{"provenance_sha256", prov.ProvenanceSHA256, sc.ProvenanceSHA256},
		{"incumbent_bundle_sha256_prov", prov.IncumbentBundleSHA256, incFullSHA},
		{"incumbent_bundle_sha256_sc", sc.IncumbentBundleSHA256, incFullSHA},
		{"candidate_bundle_sha256_prov", prov.CandidateBundleSHA256, candFullSHA},
		{"candidate_bundle_sha256_sc", sc.CandidateBundleSHA256, candFullSHA},
		{"candidate_payload_sha256_prov", prov.CandidatePayloadSHA256, cand.BundleSHA256},
		{"candidate_payload_sha256_sc", sc.CandidatePayloadSHA256, cand.BundleSHA256},
	} {
		if err := eq(chk.label, chk.a, chk.b); err != nil {
			return err
		}
	}
	return nil
}

func runStarterRenewCLI(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("train-targeted-cogitos starter renew", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	noCandidate := fs.Bool("no-candidate", false, "emit blocked renewal receipt with fallback demonstration when no qualified release data exist")
	candJSONPath := fs.String("candidate-json", "", "path to B2 candidate_starter_bundle.json")
	provJSONPath := fs.String("provenance-json", "", "path to B2 candidate_provenance.json")
	scJSONPath := fs.String("scorecard-json", "", "path to B3 starter_scorecard.json")
	candSHA := fs.String("candidate-sha256", "", "explicit 64-hex canonical candidate SHA-256 pin")
	candPubkey := fs.String("candidate-pubkey", "", "explicit 64-hex Ed25519 candidate public key")
	candKeyID := fs.String("candidate-key-id", "", "optional signer key_id paired with --candidate-pubkey")

	incumbentPath := fs.String("incumbent-json", "", "optional custom incumbent StarterBundle JSON path")
	incumbentBundleSHA := fs.String("incumbent-sha256", "", "optional 64-hex incumbent canonical bundle SHA-256 pin")
	incumbentPayloadSHA := fs.String("incumbent-payload-sha256", "", "optional 64-hex incumbent payload SHA-256 pin")
	incumbentPubkey := fs.String("incumbent-pubkey", "", "optional 64-hex Ed25519 public key for signed custom incumbent")

	asOfStr := fs.String("as-of", "", "required fixed RFC3339 UTC evaluation timestamp")
	builderRev := fs.String("builder-revision", "", "immutable builder revision recorded in manifest")
	blockReason := fs.String("block-reason", "", "optional explicit block reason when --no-candidate is set")
	stageEmbeddedCopy := fs.Bool("stage-embedded-copy", false, "write packaged starter_bundle_v1.json and pin snippet into <out-dir>/staged_embedded when promotable")
	requirePromotable := fs.Bool("require-promotable", false, "return non-zero error unless renewal status is promotable")
	outDir := fs.String("out-dir", "", "required explicit new private output directory")
	jsonOut := fs.Bool("json", false, "emit canonical StarterRenewalManifest JSON to stdout")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}

	asOfUTC, err := parseRequiredUTCTime("--as-of", *asOfStr)
	if err != nil {
		return err
	}
	absOutDir, err := validateNewPrivateStarterOutDir(*outDir)
	if err != nil {
		return err
	}

	incumbent, err := loadVerifiedIncumbentBundle(
		strings.TrimSpace(*incumbentPath),
		strings.TrimSpace(*incumbentBundleSHA),
		strings.TrimSpace(*incumbentPayloadSHA),
		strings.TrimSpace(*incumbentPubkey),
	)
	if err != nil {
		return err
	}

	hasCand := strings.TrimSpace(*candJSONPath) != "" ||
		strings.TrimSpace(*provJSONPath) != "" ||
		strings.TrimSpace(*scJSONPath) != ""
	if *noCandidate && hasCand {
		return fmt.Errorf("%w: --no-candidate cannot be combined with --candidate-json, --provenance-json, or --scorecard-json", ErrStarterRenewalInvalid)
	}
	if !*noCandidate && !hasCand {
		return fmt.Errorf("%w: supply --no-candidate or the candidate triple (--candidate-json, --provenance-json, --scorecard-json)", ErrStarterRenewalInvalid)
	}

	var extraReasons []string
	if r := strings.TrimSpace(*blockReason); r != "" {
		extraReasons = append(extraReasons, r)
	}

	var opts StarterRenewalOptions
	opts.AsOfUTC = asOfUTC
	opts.BuilderRevision = strings.TrimSpace(*builderRev)
	opts.Incumbent = incumbent
	opts.BlockReasons = extraReasons

	if hasCand {
		if strings.TrimSpace(*candJSONPath) == "" || strings.TrimSpace(*provJSONPath) == "" || strings.TrimSpace(*scJSONPath) == "" {
			return fmt.Errorf("%w: --candidate-json, --provenance-json, and --scorecard-json are all required", ErrStarterRenewalInvalid)
		}
		var candTrust startermemoria.TrustAnchor
		var candVerifyOpts []startermemoria.VerifyOption
		if pin := strings.TrimSpace(*candSHA); pin != "" {
			rawPin, err := decodeHexExact(strings.ToLower(pin), sha256.Size)
			if err != nil {
				return fmt.Errorf("invalid --candidate-sha256: %w", err)
			}
			hexPin := hex.EncodeToString(rawPin)
			candTrust.PinnedDigests = append(candTrust.PinnedDigests, hexPin)
			candVerifyOpts = append(candVerifyOpts, startermemoria.WithPinnedDigest(hexPin))
		}
		if pk := strings.TrimSpace(*candPubkey); pk != "" {
			pubRaw, err := decodeHexExact(strings.ToLower(pk), ed25519.PublicKeySize)
			if err != nil {
				return fmt.Errorf("invalid --candidate-pubkey: %w", err)
			}
			pub := ed25519.PublicKey(pubRaw)
			candTrust.TrustedPublicKeys = append(candTrust.TrustedPublicKeys, pub)
			candVerifyOpts = append(candVerifyOpts, startermemoria.WithTrustedPublicKey(pub))
			if kid := strings.TrimSpace(*candKeyID); kid != "" {
				if !overlay.ValidIdentifierSlug(kid) {
					return fmt.Errorf("invalid --candidate-key-id %q", kid)
				}
				if candTrust.TrustedKeys == nil {
					candTrust.TrustedKeys = make(map[string]ed25519.PublicKey)
				}
				candTrust.TrustedKeys[kid] = pub
				candVerifyOpts = append(candVerifyOpts, startermemoria.WithTrustedKey(kid, pub))
			}
		} else if strings.TrimSpace(*candKeyID) != "" {
			return errors.New("--candidate-key-id requires --candidate-pubkey")
		}
		if len(candTrust.PinnedDigests) == 0 && len(candTrust.TrustedPublicKeys) == 0 && len(candTrust.TrustedKeys) == 0 {
			return errors.New("explicit candidate trust anchor required (--candidate-pubkey or --candidate-sha256)")
		}

		provRaw, err := readRegularBoundedFile(strings.TrimSpace(*provJSONPath), maxStarterInputBytes)
		if err != nil {
			return err
		}
		prov, err := training.ParseStarterCandidateProvenanceJSON(provRaw)
		if err != nil {
			return err
		}

		scRaw, err := readRegularBoundedFile(strings.TrimSpace(*scJSONPath), maxStarterInputBytes)
		if err != nil {
			return err
		}
		sc, err := training.ParseStarterScorecardJSON(scRaw)
		if err != nil {
			return err
		}

		candRaw, err := readRegularBoundedFile(strings.TrimSpace(*candJSONPath), maxStarterIncumbentFileBytes)
		if err != nil {
			return err
		}
		cand, err := startermemoria.ParseStarterBundle(candRaw, candVerifyOpts...)
		if err != nil {
			return fmt.Errorf("%w: %v", ErrStarterRenewalConflict, err)
		}

		opts.Candidate = cand
		opts.Provenance = &prov
		opts.Scorecard = &sc
		opts.CandidateTrust = candTrust
	}

	res, err := BuildStarterRenewalManifest(opts)
	if err != nil {
		return err
	}

	if err := writeStarterRenewalOutputs(absOutDir, res, *stageEmbeddedCopy); err != nil {
		return err
	}

	if *jsonOut {
		if _, err := stdout.Write(append(bytes.Clone(res.ManifestJSON), '\n')); err != nil {
			return err
		}
	} else {
		fmt.Fprintf(stdout, "starter_renewal status=%s promotable=%t authorized=%t as_of=%s incumbent_sha256=%s deadline=%s phase=%s manifest_sha256=%s reasons=%v\n",
			res.Manifest.Status, res.Manifest.Promotable, res.Manifest.AuthorizedForRelease,
			res.Manifest.AsOfUTC.Format(time.RFC3339), res.Manifest.Incumbent.FullBundleSHA256,
			res.Manifest.Incumbent.Milestones.ExpiryUTC.Format(time.RFC3339), res.Manifest.Incumbent.Milestones.Phase,
			res.Manifest.ManifestSHA256, res.Manifest.BlockReasons)
	}

	if *requirePromotable && !res.Manifest.Promotable {
		return fmt.Errorf("starter renewal blocked (%s)", strings.Join(res.Manifest.BlockReasons, ", "))
	}
	return nil
}

func writeStarterRenewalOutputs(absOutDir string, res StarterRenewalResult, stageEmbedded bool) error {
	if err := ensureDirNonSymlink(filepath.Dir(absOutDir), 0o700); err != nil {
		return err
	}
	if err := os.Mkdir(absOutDir, 0o700); err != nil {
		return fmt.Errorf("create private renewal directory %s: %w", absOutDir, err)
	}
	cleanupDir := true
	defer func() {
		if cleanupDir {
			_ = os.RemoveAll(absOutDir)
		}
	}()
	if err := os.Chmod(absOutDir, 0o700); err != nil {
		return fmt.Errorf("chmod 0700 %s: %w", absOutDir, err)
	}

	manPath := filepath.Join(absOutDir, starterRenewalManifestFileName)
	if err := writePrivateFileAtomic(manPath, res.ManifestJSON, 0o600, 0o700); err != nil {
		return fmt.Errorf("write %s: %w", manPath, err)
	}

	if stageEmbedded && res.Manifest.Promotable && len(res.PackagedBundleJSON) > 0 {
		stageDir := filepath.Join(absOutDir, starterStagedEmbeddedSubdir)
		if err := os.Mkdir(stageDir, 0o700); err != nil {
			return fmt.Errorf("create staged embedded directory %s: %w", stageDir, err)
		}
		if err := os.Chmod(stageDir, 0o700); err != nil {
			return fmt.Errorf("chmod 0700 %s: %w", stageDir, err)
		}
		assetPath := filepath.Join(stageDir, "starter_bundle_v1.json")
		if err := writePrivateFileAtomic(assetPath, res.PackagedBundleJSON, 0o600, 0o700); err != nil {
			return fmt.Errorf("write %s: %w", assetPath, err)
		}
		pinContent := fmt.Sprintf(
			"const EmbeddedBundleSHA256 = %q\n# Inner payload_sha256: %s\n# Prior incumbent full_bundle_sha256 (rollback target while valid): %s\n",
			res.PackagedFullSHA256, res.PackagedPayloadSHA256, res.Manifest.Incumbent.FullBundleSHA256,
		)
		pinPath := filepath.Join(stageDir, starterStagedPinFileName)
		if err := writePrivateFileAtomic(pinPath, []byte(pinContent), 0o600, 0o700); err != nil {
			return fmt.Errorf("write %s: %w", pinPath, err)
		}
	}
	cleanupDir = false
	return nil
}
