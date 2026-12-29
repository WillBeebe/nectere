package training

import (
	"bytes"
	"cmp"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

const (
	// StarterCandidatePriorMass is the fixed incumbent pseudo-count smoothing prior (12 units).
	StarterCandidatePriorMass = startermemoria.DefaultPriorWeight

	// StarterCandidateMinRowRoots is the minimum distinct training roots required to update a row.
	StarterCandidateMinRowRoots = 10

	// StarterCandidateProvenanceSchemaVersion identifies B2 starter candidate provenance JSON.
	StarterCandidateProvenanceSchemaVersion = "nectere/starter-candidate-provenance/v1"

	// StarterCandidateDefaultExpiresDays is the default 90-day candidate validity window.
	StarterCandidateDefaultExpiresDays = 90

	// Row decision outcomes recorded in candidate provenance.
	StarterRowFitted            = "fitted"
	StarterRowCarriedForward    = "carried_forward"
	StarterRowCopiedUnchanged   = "copied_unchanged"
	StarterRowRetainedIncumbent = "retained_incumbent"

	// Row decision reasons recorded in candidate provenance.
	StarterReasonFitted            = "fitted:12_unit_prior_min10_roots"
	StarterReasonNoDirectLabels    = "copied_unchanged:no_direct_labels"
	StarterReasonInsufficientRoots = "copied_unchanged:insufficient_roots"
	StarterReasonTiedPosterior     = "retained_incumbent:tied_posterior"

	maxStarterProvenanceBytes = 4 << 20 // 4 MiB
)

var (
	// ErrStarterBuilderInvalid indicates invalid builder inputs, non-finite counts, or disallowed provenance.
	ErrStarterBuilderInvalid = errors.New("cogitamus/training: invalid starter candidate builder input")
	// ErrStarterBuilderConflict indicates a conflicting manifest/input/incumbent digest or split integrity error.
	ErrStarterBuilderConflict = errors.New("cogitamus/training: conflicting starter builder digest or cohort state")
	// ErrStarterCandidateDigest indicates corrupt, non-canonical, or mismatched candidate provenance JSON.
	ErrStarterCandidateDigest = errors.New("cogitamus/training: starter candidate provenance digest mismatch")
)

// StarterBuilderOptions configures deterministic starter-only candidate construction.
type StarterBuilderOptions struct {
	// Incumbent optionally supplies an already-loaded incumbent StarterBundle.
	// When nil, startermemoria.LoadEmbeddedStarterBundle() is used without mutation.
	Incumbent *startermemoria.StarterBundle

	// AsOfUTC is the required fixed UTC clock timestamp used for CreatedAtUnix and provenance.
	AsOfUTC time.Time

	// ExpiresDays sets bundle lifetime relative to AsOfUTC (default 90 days when 0).
	ExpiresDays int

	// Seed records the deterministic build seed in provenance (default DefaultBootstrapSeed when 0).
	Seed uint64

	// BundleVersion sets the deterministic candidate bundle_version (derived from DatasetID+AsOfUTC when empty).
	BundleVersion string

	// Source overrides candidate Source (never SourceEmbeddedPinned; defaults by SourceClass).
	Source string

	// SourceRevision records the immutable source/VCS revision token in provenance.
	SourceRevision string

	// Immutable digest pins checked fail-closed before building.
	ExpectedManifestSHA256         string
	ExpectedInputDigest            string
	ExpectedIncumbentBundleSHA256  string
	ExpectedIncumbentPayloadSHA256 string

	// RequireReleaseEligible rejects local-only splits when true.
	RequireReleaseEligible bool

	// SigningKey and SignerKeyID optionally sign the candidate StarterBundle with Ed25519.
	SigningKey  ed25519.PrivateKey
	SignerKeyID string
}

// StarterRowDecision documents the per-row deterministic fit or copy-unchanged verdict.
type StarterRowDecision struct {
	Specialist         startermemoria.SpecialistID `json:"specialist"`
	Context            int                         `json:"context"`
	Decision           string                      `json:"decision"`
	Reason             string                      `json:"reason"`
	Detail             string                      `json:"detail,omitempty"`
	DistinctTrainRoots int                         `json:"distinct_train_roots"`
	TrainTasks         int                         `json:"train_tasks"`
	WeightedMass       float64                     `json:"weighted_mass"`
	TopGap             float64                     `json:"top_gap"`
}

// StarterSpecialistSummary summarizes candidate fitting outcomes for one specialist table.
type StarterSpecialistSummary struct {
	Specialist           startermemoria.SpecialistID `json:"specialist"`
	CarriedForward       bool                        `json:"carried_forward"`
	CarriedForwardReason string                      `json:"carried_forward_reason,omitempty"`
	FittedRows           int                         `json:"fitted_rows"`
	CarriedRows          int                         `json:"carried_rows"`
	UnsupportedRows      int                         `json:"unsupported_rows"`
	TiedRetainedRows     int                         `json:"tied_retained_rows"`
	TotalTrainRoots      int                         `json:"total_train_roots"`
	TotalTrainTasks      int                         `json:"total_train_tasks"`
}

// StarterValidationSanity records read-only validation calibration diagnostics computed after fitting.
// Validation inputs never alter candidate parameters, and test split inputs are never read.
type StarterValidationSanity struct {
	DistinctRoots        int     `json:"distinct_roots"`
	EvaluatedTasks       int     `json:"evaluated_tasks"`
	MeanIncumbentLogLoss float64 `json:"mean_incumbent_log_loss"`
	MeanCandidateLogLoss float64 `json:"mean_candidate_log_loss"`
	DeltaLogLoss         float64 `json:"delta_log_loss"`
	MeanIncumbentBrier   float64 `json:"mean_incumbent_brier"`
	MeanCandidateBrier   float64 `json:"mean_candidate_brier"`
	DeltaBrier           float64 `json:"delta_brier"`
	HasTiedCandidateRow  bool    `json:"has_tied_candidate_row"`
}

// StarterCandidateProvenance is the sealed public-safe B2 provenance record paired with the candidate bundle.
type StarterCandidateProvenance struct {
	SchemaVersion             string                      `json:"schema_version"`
	PolicyRevision            string                      `json:"policy_revision"`
	SourceRevision            string                      `json:"source_revision,omitempty"`
	DatasetID                 string                      `json:"dataset_id"`
	SourceClass               StarterSourceClass          `json:"source_class"`
	ReleaseEligible           bool                        `json:"release_eligible"`
	CandidateFrozenBeforeTest bool                        `json:"candidate_frozen_before_test"`
	AsOfUTC                   time.Time                   `json:"as_of_utc"`
	ExpiresAtUTC              time.Time                   `json:"expires_at_utc"`
	Seed                      uint64                      `json:"seed"`
	PriorMass                 float64                     `json:"prior_mass"`
	MinRowRoots               int                         `json:"min_row_roots"`
	BundleVersion             string                      `json:"bundle_version"`
	CandidateSource           string                      `json:"candidate_source"`
	ManifestSHA256            string                      `json:"manifest_sha256"`
	InputDigest               string                      `json:"input_digest"`
	IncumbentBundleSHA256     string                      `json:"incumbent_bundle_sha256"`
	IncumbentPayloadSHA256    string                      `json:"incumbent_payload_sha256"`
	CandidateBundleSHA256     string                      `json:"candidate_bundle_sha256"`
	CandidatePayloadSHA256    string                      `json:"candidate_payload_sha256"`
	Signed                    bool                        `json:"signed"`
	SignerKeyID               string                      `json:"signer_key_id,omitempty"`
	Specialists               [4]StarterSpecialistSummary `json:"specialists"`
	RowDecisions              []StarterRowDecision        `json:"row_decisions"`
	ValidationSanity          StarterValidationSanity     `json:"validation_sanity"`
	ProvenanceSHA256          string                      `json:"provenance_sha256"`
}

// StarterCandidateResult bundles the verified candidate StarterBundle, sealed provenance, and canonical JSON artifacts.
type StarterCandidateResult struct {
	Bundle            startermemoria.StarterBundle
	BundleJSON        []byte
	Provenance        StarterCandidateProvenance
	ProvenanceJSON    []byte
	SplitManifest     StarterSplitManifest
	SplitManifestJSON []byte
}

// ComputeDigest computes the canonical SHA-256 hex digest of p with ProvenanceSHA256 cleared.
func (p StarterCandidateProvenance) ComputeDigest() (string, error) {
	cp := p
	cp.ProvenanceSHA256 = ""
	raw, err := json.Marshal(cp)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// Seal validates p and stamps ProvenanceSHA256.
func (p *StarterCandidateProvenance) Seal() error {
	if p == nil {
		return fmt.Errorf("%w: nil provenance", ErrStarterCandidateDigest)
	}
	if err := p.validateUnsigned(); err != nil {
		return err
	}
	digest, err := p.ComputeDigest()
	if err != nil {
		return err
	}
	p.ProvenanceSHA256 = digest
	return nil
}

// Validate verifies schema, policy pin, safety rules, and ProvenanceSHA256 integrity.
func (p StarterCandidateProvenance) Validate() error {
	if err := p.validateUnsigned(); err != nil {
		return err
	}
	if !isHexDigest64(p.ProvenanceSHA256) {
		return fmt.Errorf("%w: invalid provenance_sha256", ErrStarterCandidateDigest)
	}
	want, err := p.ComputeDigest()
	if err != nil {
		return err
	}
	if p.ProvenanceSHA256 != want {
		return fmt.Errorf("%w: provenance_sha256 %q != computed %q", ErrStarterCandidateDigest, p.ProvenanceSHA256, want)
	}
	return nil
}

// CanonicalBytes returns verified canonical JSON bytes for p.
func (p StarterCandidateProvenance) CanonicalBytes() ([]byte, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(p)
}

func (p StarterCandidateProvenance) validateUnsigned() error {
	if p.SchemaVersion != StarterCandidateProvenanceSchemaVersion {
		return fmt.Errorf("%w: unsupported provenance schema_version %q", ErrStarterBuilderInvalid, p.SchemaVersion)
	}
	if p.PolicyRevision != PolicySourceSHA256() {
		return fmt.Errorf("%w: policy_revision %q != compiled %q", ErrStarterCandidateDigest, p.PolicyRevision, PolicySourceSHA256())
	}
	if !p.SourceClass.Valid() {
		return fmt.Errorf("%w: invalid source_class %q", ErrStarterBuilderInvalid, p.SourceClass)
	}
	if p.SourceClass == StarterSourceLocalOnly && p.ReleaseEligible {
		return fmt.Errorf("%w: local-only provenance cannot set release_eligible=true", ErrLocalOnlyReleaseRejected)
	}
	if p.SourceClass == StarterSourceReleaseEligible && !p.ReleaseEligible {
		return fmt.Errorf("%w: release-eligible provenance must set release_eligible=true", ErrStarterBuilderInvalid)
	}
	if !p.CandidateFrozenBeforeTest {
		return fmt.Errorf("%w: candidate_frozen_before_test must be true", ErrStarterBuilderInvalid)
	}
	if p.AsOfUTC.IsZero() || p.ExpiresAtUTC.IsZero() || !p.ExpiresAtUTC.After(p.AsOfUTC) {
		return fmt.Errorf("%w: invalid as_of_utc / expires_at_utc bounds", ErrStarterBuilderInvalid)
	}
	if p.CandidateSource == startermemoria.SourceEmbeddedPinned || !startermemoria.IsRecognizedSourceLabel(p.CandidateSource) {
		return fmt.Errorf("%w: invalid candidate_source %q", ErrStarterBuilderInvalid, p.CandidateSource)
	}
	for _, tf := range []struct {
		name, val string
	}{
		{"source_revision", p.SourceRevision},
		{"dataset_id", p.DatasetID},
		{"bundle_version", p.BundleVersion},
		{"signer_key_id", p.SignerKeyID},
	} {
		if tf.val != "" {
			if err := ValidateCleanText(tf.name, tf.val); err != nil {
				return err
			}
		}
	}
	for _, d := range []struct {
		name, val string
	}{
		{"manifest_sha256", p.ManifestSHA256},
		{"input_digest", p.InputDigest},
		{"incumbent_bundle_sha256", p.IncumbentBundleSHA256},
		{"incumbent_payload_sha256", p.IncumbentPayloadSHA256},
		{"candidate_bundle_sha256", p.CandidateBundleSHA256},
		{"candidate_payload_sha256", p.CandidatePayloadSHA256},
	} {
		if !isHexDigest64(d.val) {
			return fmt.Errorf("%w: invalid %s %q", ErrStarterCandidateDigest, d.name, d.val)
		}
	}
	if len(p.RowDecisions) != startermemoria.DurationContexts+startermemoria.ReworkRiskContexts+startermemoria.EligibilityWakeContexts+startermemoria.TaperCacheContexts {
		return fmt.Errorf("%w: expected 45 row decisions, got %d", ErrStarterBuilderInvalid, len(p.RowDecisions))
	}
	if isInvalidFloat(p.PriorMass) || p.PriorMass <= 0 || p.MinRowRoots < 1 {
		return fmt.Errorf("%w: invalid prior_mass=%v min_row_roots=%d", ErrStarterBuilderInvalid, p.PriorMass, p.MinRowRoots)
	}
	for i, rd := range p.RowDecisions {
		if rd.Detail != "" {
			if err := ValidateCleanText("row_decision.detail", rd.Detail); err != nil {
				return err
			}
		}
		if isInvalidFloat(rd.WeightedMass) || rd.WeightedMass < 0 || isInvalidFloat(rd.TopGap) || rd.TopGap < 0 {
			return fmt.Errorf("%w: non-finite row decision metrics at[%d]", ErrStarterBuilderInvalid, i)
		}
	}
	for _, v := range []float64{
		p.ValidationSanity.MeanIncumbentLogLoss,
		p.ValidationSanity.MeanCandidateLogLoss,
		p.ValidationSanity.DeltaLogLoss,
		p.ValidationSanity.MeanIncumbentBrier,
		p.ValidationSanity.MeanCandidateBrier,
		p.ValidationSanity.DeltaBrier,
	} {
		if isInvalidFloat(v) {
			return fmt.Errorf("%w: non-finite validation sanity metric", ErrStarterBuilderInvalid)
		}
	}
	return nil
}

// ParseStarterCandidateProvenanceJSON parses canonical provenance JSON and verifies its digest.
func ParseStarterCandidateProvenanceJSON(raw []byte) (StarterCandidateProvenance, error) {
	if len(raw) == 0 || len(raw) > maxStarterProvenanceBytes {
		return StarterCandidateProvenance{}, fmt.Errorf("%w: provenance length %d out of bounds", ErrStarterCandidateDigest, len(raw))
	}
	var p StarterCandidateProvenance
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return StarterCandidateProvenance{}, fmt.Errorf("%w: decode provenance: %v", ErrStarterCandidateDigest, err)
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return StarterCandidateProvenance{}, fmt.Errorf("%w: unexpected trailing JSON data", ErrStarterCandidateDigest)
	}
	if err := p.Validate(); err != nil {
		return StarterCandidateProvenance{}, err
	}
	canon, err := json.Marshal(p)
	if err != nil {
		return StarterCandidateProvenance{}, err
	}
	if !bytes.Equal(canon, raw) {
		return StarterCandidateProvenance{}, fmt.Errorf("%w: provenance JSON is not canonical", ErrStarterCandidateDigest)
	}
	return p, nil
}

// BuildStarterCandidate builds a deterministic, incumbent-smoothed starter-only candidate
// from a verified B1 StarterSplitResult without mutating the incumbent or reading the test split.
func BuildStarterCandidate(split StarterSplitResult, opts StarterBuilderOptions) (StarterCandidateResult, error) {
	normOpts, err := normalizeAndValidateBuilderOptions(split.Manifest, opts)
	if err != nil {
		return StarterCandidateResult{}, err
	}

	inc, incBundleSHA, incPayloadSHA, err := loadAndVerifyIncumbent(normOpts)
	if err != nil {
		return StarterCandidateResult{}, err
	}

	if err := validateBuilderSplitInputs(&split, normOpts); err != nil {
		return StarterCandidateResult{}, err
	}

	splitManifestJSON, err := split.Manifest.CanonicalBytes()
	if err != nil {
		return StarterCandidateResult{}, err
	}

	accum, err := accumulateSortedTrainCounts(split)
	if err != nil {
		return StarterCandidateResult{}, err
	}

	cand := startermemoria.StarterBundle{
		StarterPayload: startermemoria.StarterPayload{
			SchemaVersion:   startermemoria.SchemaVersion,
			BundleVersion:   normOpts.BundleVersion,
			Source:          normOpts.Source,
			CompatEnv:       inc.CompatEnv,
			CreatedAtUnix:   normOpts.AsOfUTC.Unix(),
			ExpiresAtUnix:   normOpts.AsOfUTC.Add(time.Duration(normOpts.ExpiresDays) * 24 * time.Hour).Unix(),
			Duration:        inc.Duration,
			ReworkRisk:      inc.ReworkRisk,
			EligibilityWake: inc.EligibilityWake,
			TaperCache:      inc.TaperCache,
		},
	}

	var summaries [4]StarterSpecialistSummary
	decisions := make([]StarterRowDecision, 0, startermemoria.DurationContexts+startermemoria.ReworkRiskContexts+startermemoria.EligibilityWakeContexts+startermemoria.TaperCacheContexts)

	summaries[0], decisions = buildSpecialistMatrix(
		startermemoria.SpecialistDuration,
		split.Manifest.AggregateSupport.Duration,
		accum,
		durationRowsSlice(inc.Duration[:]),
		durationRowsSlice(cand.Duration[:]),
		decisions,
	)
	summaries[1], decisions = buildSpecialistMatrix(
		startermemoria.SpecialistReworkRisk,
		split.Manifest.AggregateSupport.ReworkRisk,
		accum,
		binaryRowsSlice(inc.ReworkRisk[:]),
		binaryRowsSlice(cand.ReworkRisk[:]),
		decisions,
	)
	summaries[2], decisions = buildSpecialistMatrix(
		startermemoria.SpecialistEligibilityWake,
		split.Manifest.AggregateSupport.EligibilityWake,
		accum,
		binaryRowsSlice(inc.EligibilityWake[:]),
		binaryRowsSlice(cand.EligibilityWake[:]),
		decisions,
	)
	summaries[3], decisions = buildSpecialistMatrix(
		startermemoria.SpecialistTaperCache,
		split.Manifest.AggregateSupport.TaperCache,
		accum,
		binaryRowsSlice(inc.TaperCache[:]),
		binaryRowsSlice(cand.TaperCache[:]),
		decisions,
	)

	if len(normOpts.SigningKey) > 0 {
		if err := cand.Sign(normOpts.SigningKey, normOpts.SignerKeyID); err != nil {
			return StarterCandidateResult{}, fmt.Errorf("%w: sign candidate bundle: %v", ErrStarterBuilderInvalid, err)
		}
	} else {
		if err := cand.SetDigest(); err != nil {
			return StarterCandidateResult{}, fmt.Errorf("%w: seal candidate bundle digest: %v", ErrStarterBuilderInvalid, err)
		}
	}
	if err := cand.ValidateSchema(); err != nil {
		return StarterCandidateResult{}, fmt.Errorf("%w: candidate schema invalid: %v", ErrStarterBuilderInvalid, err)
	}

	candJSON, err := cand.CanonicalBytes()
	if err != nil {
		return StarterCandidateResult{}, fmt.Errorf("%w: encode candidate canonical bytes: %v", ErrStarterBuilderInvalid, err)
	}
	candBundleSHA, err := cand.CanonicalBundleSHA256()
	if err != nil {
		return StarterCandidateResult{}, fmt.Errorf("%w: compute candidate bundle digest: %v", ErrStarterBuilderInvalid, err)
	}

	var verifyOpts []startermemoria.VerifyOption
	if len(normOpts.SigningKey) > 0 {
		pub := normOpts.SigningKey.Public().(ed25519.PublicKey)
		verifyOpts = append(verifyOpts, startermemoria.WithTrustedKey(normOpts.SignerKeyID, pub))
	} else {
		verifyOpts = append(verifyOpts, startermemoria.WithPinnedDigest(candBundleSHA))
	}
	if _, err := startermemoria.ParseStarterBundle(candJSON, verifyOpts...); err != nil {
		return StarterCandidateResult{}, fmt.Errorf("%w: verify candidate bundle: %v", ErrStarterBuilderInvalid, err)
	}

	// Validation split is read-only sanity/calibration after candidate weights are frozen.
	valSanity, err := computeValidationSanity(split.Validation, &inc, &cand)
	if err != nil {
		return StarterCandidateResult{}, err
	}

	prov := StarterCandidateProvenance{
		SchemaVersion:             StarterCandidateProvenanceSchemaVersion,
		PolicyRevision:            PolicySourceSHA256(),
		SourceRevision:            normOpts.SourceRevision,
		DatasetID:                 split.Manifest.DatasetID,
		SourceClass:               split.Manifest.SourceClass,
		ReleaseEligible:           split.Manifest.ReleaseEligible,
		CandidateFrozenBeforeTest: true,
		AsOfUTC:                   normOpts.AsOfUTC,
		ExpiresAtUTC:              normOpts.AsOfUTC.Add(time.Duration(normOpts.ExpiresDays) * 24 * time.Hour),
		Seed:                      normOpts.Seed,
		PriorMass:                 StarterCandidatePriorMass,
		MinRowRoots:               StarterCandidateMinRowRoots,
		BundleVersion:             cand.BundleVersion,
		CandidateSource:           cand.Source,
		ManifestSHA256:            split.Manifest.ManifestSHA256,
		InputDigest:               split.Manifest.InputDigest,
		IncumbentBundleSHA256:     incBundleSHA,
		IncumbentPayloadSHA256:    incPayloadSHA,
		CandidateBundleSHA256:     candBundleSHA,
		CandidatePayloadSHA256:    cand.BundleSHA256,
		Signed:                    len(normOpts.SigningKey) > 0,
		SignerKeyID:               cand.SignerKeyID,
		Specialists:               summaries,
		RowDecisions:              decisions,
		ValidationSanity:          valSanity,
	}
	if err := prov.Seal(); err != nil {
		return StarterCandidateResult{}, err
	}
	provJSON, err := prov.CanonicalBytes()
	if err != nil {
		return StarterCandidateResult{}, err
	}

	return StarterCandidateResult{
		Bundle:            cand,
		BundleJSON:        candJSON,
		Provenance:        prov,
		ProvenanceJSON:    provJSON,
		SplitManifest:     split.Manifest,
		SplitManifestJSON: splitManifestJSON,
	}, nil
}

// SmoothStarterPriorRow computes a normalized posterior probability vector from non-negative
// empirical counts and an incumbent prior row scaled by priorMass using sorted compensated
// accumulation. It fails closed on non-finite/malformed inputs and reports tied=true when top-2
// classes fall within startermemoria.TieEpsilon.
func SmoothStarterPriorRow(obsCounts, incumbent []float64, priorMass float64) (posterior []float64, tied bool, topGap float64, err error) {
	if len(obsCounts) < 2 || len(obsCounts) != len(incumbent) {
		return nil, false, 0, fmt.Errorf("%w: mismatched row length (%d vs %d)", ErrStarterBuilderInvalid, len(obsCounts), len(incumbent))
	}
	if isInvalidFloat(priorMass) || priorMass <= 0 {
		return nil, false, 0, fmt.Errorf("%w: invalid prior_mass %v", ErrStarterBuilderInvalid, priorMass)
	}

	incCheck := starterf5CheckIncumbent(incumbent)
	if incCheck != nil {
		return nil, false, 0, incCheck
	}

	raw := make([]float64, len(obsCounts))
	terms := make([]float64, len(obsCounts))
	for k := range obsCounts {
		c := obsCounts[k]
		if isInvalidFloat(c) || c < 0 {
			return nil, false, 0, fmt.Errorf("%w: non-finite or negative observation count at class %d: %v", ErrStarterBuilderInvalid, k, c)
		}
		v := c + priorMass*incumbent[k]
		if isInvalidFloat(v) || v < 0 {
			return nil, false, 0, fmt.Errorf("%w: non-finite smoothed mass at class %d", ErrStarterBuilderInvalid, k)
		}
		raw[k] = v
		terms[k] = v
	}

	// Sort terms ascending before compensated addition for deterministic cross-platform sums.
	slices.Sort(terms)
	total := compensatedSum(terms)
	if isInvalidFloat(total) || total <= 0 {
		return nil, false, 0, fmt.Errorf("%w: smoothed row mass total %v is non-positive", ErrStarterBuilderInvalid, total)
	}

	posterior = make([]float64, len(obsCounts))
	normTerms := make([]float64, len(obsCounts))
	for k, v := range raw {
		p := v / total
		if isInvalidFloat(p) || p < 0 || p > 1.0 {
			return nil, false, 0, fmt.Errorf("%w: fitted probability out of range [0,1] at class %d: %v", ErrStarterBuilderInvalid, k, p)
		}
		posterior[k] = p
		normTerms[k] = p
	}
	slices.Sort(normTerms)
	normSum := compensatedSum(normTerms)
	if isInvalidFloat(normSum) || math.Abs(normSum-1.0) > 1e-6 {
		return nil, false, 0, fmt.Errorf("%w: normalized row sum %.8f differs from 1.0", ErrStarterBuilderInvalid, normSum)
	}

	tied = startermemoria.CheckTie(posterior, startermemoria.TieEpsilon)
	topGap = computeRowTopGap(posterior)
	return posterior, tied, topGap, nil
}

func starterf5CheckIncumbent(incumbent []float64) error {
	terms := make([]float64, len(incumbent))
	for k, p := range incumbent {
		if isInvalidFloat(p) || p < 0 || p > 1.0 {
			return fmt.Errorf("%w: incumbent probability out of [0,1] at class %d: %v", ErrStarterBuilderInvalid, k, p)
		}
		terms[k] = p
	}
	slices.Sort(terms)
	sum := compensatedSum(terms)
	if isInvalidFloat(sum) || math.Abs(sum-1.0) > 1e-6 {
		return fmt.Errorf("%w: incumbent row sum %.8f differs from 1.0", ErrStarterBuilderInvalid, sum)
	}
	return nil
}

func normalizeAndValidateBuilderOptions(manifest StarterSplitManifest, opts StarterBuilderOptions) (StarterBuilderOptions, error) {
	if opts.AsOfUTC.IsZero() {
		return StarterBuilderOptions{}, fmt.Errorf("%w: fixed UTC as-of timestamp is required", ErrStarterBuilderInvalid)
	}
	opts.AsOfUTC = opts.AsOfUTC.UTC()
	if opts.AsOfUTC.Unix() <= 0 {
		return StarterCandidateErrorUnix(opts.AsOfUTC)
	}
	if opts.ExpiresDays < 0 || opts.ExpiresDays > 3650 {
		return StarterBuilderOptions{}, fmt.Errorf("%w: expires_days must be in [0..3650], got %d", ErrStarterBuilderInvalid, opts.ExpiresDays)
	}
	if opts.ExpiresDays == 0 {
		opts.ExpiresDays = StarterCandidateDefaultExpiresDays
	}
	if opts.Seed == 0 {
		opts.Seed = DefaultBootstrapSeed
	}

	opts.SourceRevision = strings.TrimSpace(opts.SourceRevision)
	if opts.SourceRevision != "" {
		if err := ValidateCleanText("source_revision", opts.SourceRevision); err != nil {
			return StarterBuilderOptions{}, err
		}
		if !isBoundedOpaqueToken(opts.SourceRevision) {
			return StarterBuilderOptions{}, fmt.Errorf("%w: source_revision must be a bounded opaque token", ErrPublicSafetyViolation)
		}
	}

	opts.BundleVersion = strings.TrimSpace(opts.BundleVersion)
	if opts.BundleVersion == "" {
		ds := strings.TrimSpace(manifest.DatasetID)
		if ds == "" {
			ds = "starter"
		}
		opts.BundleVersion = fmt.Sprintf("cand-%s-%s", ds, opts.AsOfUTC.Format("20060102T150405Z"))
	}
	if err := ValidateCleanText("bundle_version", opts.BundleVersion); err != nil {
		return StarterBuilderOptions{}, err
	}

	opts.Source = strings.TrimSpace(opts.Source)
	if opts.Source == startermemoria.SourceEmbeddedPinned {
		return StarterBuilderOptions{}, fmt.Errorf("%w: candidate starter bundle cannot be labeled %q", ErrStarterBuilderInvalid, startermemoria.SourceEmbeddedPinned)
	}
	if opts.Source == "" {
		if manifest.SourceClass == StarterSourceReleaseEligible {
			opts.Source = startermemoria.SourceVerifiedArtifact
		} else {
			opts.Source = startermemoria.SourceSignedLocal
		}
	}
	if opts.Source == startermemoria.SourceEmbeddedPinned || !startermemoria.IsRecognizedSourceLabel(opts.Source) {
		return StarterBuilderOptions{}, fmt.Errorf("%w: invalid candidate source %q", ErrStarterBuilderInvalid, opts.Source)
	}
	if manifest.SourceClass == StarterSourceLocalOnly && opts.Source == startermemoria.SourceVerifiedArtifact {
		return StarterBuilderOptions{}, fmt.Errorf("%w: local-only split cannot use candidate source %q", ErrLocalOnlyReleaseRejected, opts.Source)
	}

	if len(opts.SigningKey) > 0 {
		if len(opts.SigningKey) != ed25519.PrivateKeySize {
			return StarterBuilderOptions{}, fmt.Errorf("%w: expected %d-byte Ed25519 key, got %d", ErrStarterBuilderInvalid, ed25519.PrivateKeySize, len(opts.SigningKey))
		}
		opts.SignerKeyID = strings.TrimSpace(opts.SignerKeyID)
		if opts.SignerKeyID == "" {
			return StarterBuilderOptions{}, fmt.Errorf("%w: signer_key_id is required when signing candidate", ErrStarterBuilderInvalid)
		}
		if err := ValidateCleanText("signer_key_id", opts.SignerKeyID); err != nil {
			return StarterBuilderOptions{}, err
		}
		if !isBoundedOpaqueToken(opts.SignerKeyID) {
			return StarterBuilderOptions{}, fmt.Errorf("%w: signer_key_id must be a bounded opaque token", ErrPublicSafetyViolation)
		}
	}

	for _, pin := range []struct {
		name string
		val  *string
	}{
		{"expected_manifest_sha256", &opts.ExpectedManifestSHA256},
		{"expected_input_digest", &opts.ExpectedInputDigest},
		{"expected_incumbent_bundle_sha256", &opts.ExpectedIncumbentBundleSHA256},
		{"expected_incumbent_payload_sha256", &opts.ExpectedIncumbentPayloadSHA256},
	} {
		v := strings.ToLower(strings.TrimSpace(*pin.val))
		if v != "" && !isHexDigest64(v) {
			return StarterBuilderOptions{}, fmt.Errorf("%w: invalid %s %q", ErrStarterBuilderConflict, pin.name, v)
		}
		*pin.val = v
	}
	return opts, nil
}

func StarterCandidateErrorUnix(t time.Time) (StarterBuilderOptions, error) {
	return StarterBuilderOptions{}, fmt.Errorf("%w: as_of_utc (%s) must have positive unix timestamp", ErrStarterBuilderInvalid, t.Format(time.RFC3339))
}

func loadAndVerifyIncumbent(opts StarterBuilderOptions) (startermemoria.StarterBundle, string, string, error) {
	var inc startermemoria.StarterBundle
	if opts.Incumbent == nil {
		emb, err := startermemoria.LoadEmbeddedStarterBundle()
		if err != nil {
			return startermemoria.StarterBundle{}, "", "", fmt.Errorf("%w: load embedded incumbent: %v", ErrStarterBuilderInvalid, err)
		}
		inc = *emb
	} else {
		inc = *opts.Incumbent
	}
	if err := inc.ValidateSchema(); err != nil {
		return startermemoria.StarterBundle{}, "", "", fmt.Errorf("%w: invalid incumbent schema: %v", ErrStarterBuilderInvalid, err)
	}
	if !inc.VerifyDigest() {
		return startermemoria.StarterBundle{}, "", "", fmt.Errorf("%w: incumbent digest mismatch", ErrStarterBuilderConflict)
	}
	incBundleSHA, err := inc.CanonicalBundleSHA256()
	if err != nil {
		return startermemoria.StarterBundle{}, "", "", fmt.Errorf("%w: incumbent canonical digest: %v", ErrStarterBuilderConflict, err)
	}
	if opts.ExpectedIncumbentBundleSHA256 != "" &&
		subtle.ConstantTimeCompare([]byte(incBundleSHA), []byte(opts.ExpectedIncumbentBundleSHA256)) != 1 {
		return startermemoria.StarterBundle{}, "", "", fmt.Errorf("%w: incumbent bundle_sha256 %q != expected %q",
			ErrStarterBuilderConflict, incBundleSHA, opts.ExpectedIncumbentBundleSHA256)
	}
	if opts.ExpectedIncumbentPayloadSHA256 != "" &&
		subtle.ConstantTimeCompare([]byte(inc.BundleSHA256), []byte(opts.ExpectedIncumbentPayloadSHA256)) != 1 {
		return startermemoria.StarterBundle{}, "", "", fmt.Errorf("%w: incumbent payload_sha256 %q != expected %q",
			ErrStarterBuilderConflict, inc.BundleSHA256, opts.ExpectedIncumbentPayloadSHA256)
	}
	return inc, incBundleSHA, inc.BundleSHA256, nil
}

func validateBuilderSplitInputs(split *StarterSplitResult, opts StarterBuilderOptions) error {
	if err := split.Manifest.Validate(); err != nil {
		return err
	}
	if opts.RequireReleaseEligible && (!split.Manifest.ReleaseEligible || split.Manifest.SourceClass != StarterSourceReleaseEligible) {
		return ErrLocalOnlyReleaseRejected
	}
	if opts.ExpectedManifestSHA256 != "" &&
		subtle.ConstantTimeCompare([]byte(split.Manifest.ManifestSHA256), []byte(opts.ExpectedManifestSHA256)) != 1 {
		return fmt.Errorf("%w: manifest_sha256 %q != expected %q",
			ErrStarterBuilderConflict, split.Manifest.ManifestSHA256, opts.ExpectedManifestSHA256)
	}
	if opts.ExpectedInputDigest != "" &&
		subtle.ConstantTimeCompare([]byte(split.Manifest.InputDigest), []byte(opts.ExpectedInputDigest)) != 1 {
		return fmt.Errorf("%w: input_digest %q != expected %q",
			ErrStarterBuilderConflict, split.Manifest.InputDigest, opts.ExpectedInputDigest)
	}

	if err := checkCohortCountsFinite(split.Train.Counts); err != nil {
		return err
	}
	if err := checkCohortCountsFinite(split.Validation.Counts); err != nil {
		return err
	}

	if split.Train.Split != "" && split.Train.Split != StarterSplitTrain {
		return fmt.Errorf("%w: train cohort has unexpected split %q", ErrStarterBuilderInvalid, split.Train.Split)
	}
	if split.Train.SourceClass != split.Manifest.SourceClass {
		return fmt.Errorf("%w: train cohort source_class %q != manifest %q", ErrStarterBuilderConflict, split.Train.SourceClass, split.Manifest.SourceClass)
	}
	if split.Train.DistinctRoots != split.Manifest.CohortBoundaries.Train.DistinctRoots {
		return fmt.Errorf("%w: train distinct_roots %d != manifest %d", ErrStarterBuilderConflict, split.Train.DistinctRoots, split.Manifest.CohortBoundaries.Train.DistinctRoots)
	}
	if len(split.Train.Rows) != split.Manifest.CohortBoundaries.Train.TaskCount {
		return fmt.Errorf("%w: train row count %d != manifest %d", ErrStarterBuilderConflict, len(split.Train.Rows), split.Manifest.CohortBoundaries.Train.TaskCount)
	}

	if split.Validation.Split != "" && split.Validation.Split != StarterSplitValidation {
		return fmt.Errorf("%w: validation cohort has unexpected split %q", ErrStarterBuilderInvalid, split.Validation.Split)
	}
	if split.Validation.SourceClass != "" && split.Validation.SourceClass != split.Manifest.SourceClass {
		return fmt.Errorf("%w: validation cohort source_class %q != manifest %q", ErrStarterBuilderConflict, split.Validation.SourceClass, split.Manifest.SourceClass)
	}
	if err := validateWeightedRows(split.Validation.Rows, StarterSplitValidation, split.Manifest); err != nil {
		return err
	}
	return validateWeightedRows(split.Train.Rows, StarterSplitTrain, split.Manifest)
}

func checkCohortCountsFinite(c StarterCountTables) error {
	check := func(name string, rows [][]float64) error {
		for idx, r := range rows {
			for cls, v := range r {
				if isInvalidFloat(v) || v < 0 {
					return fmt.Errorf("%w: non-finite or negative count in %s[%d][%d]: %v", ErrStarterBuilderInvalid, name, idx, cls, v)
				}
			}
		}
		return nil
	}
	if err := check("duration", durationRowsSlice(c.Duration[:])); err != nil {
		return err
	}
	if err := check("rework_risk", binaryRowsSlice(c.ReworkRisk[:])); err != nil {
		return err
	}
	if err := check("eligibility_wake", binaryRowsSlice(c.EligibilityWake[:])); err != nil {
		return err
	}
	return check("taper_cache", binaryRowsSlice(c.TaperCache[:]))
}

func validateWeightedRows(rows []StarterWeightedRow, wantSplit StarterSplitName, manifest StarterSplitManifest) error {
	seenKeys := make(map[starterDedupKey]struct{}, len(rows))
	rootWin := make(map[string]starterRootWindow)
	type rootSpecKey struct {
		rootKey string
		spec    startermemoria.SpecialistID
	}
	type rootMassAcc struct {
		weights  []float64
		taskCnt  int
		expected int
	}
	rootMass := make(map[rootSpecKey]*rootMassAcc)

	for i, wr := range rows {
		if wr.Split != wantSplit {
			return fmt.Errorf("%w: row[%d] split %q != %q", ErrStarterBuilderInvalid, i, wr.Split, wantSplit)
		}
		if isInvalidFloat(wr.Weight) || wr.Weight <= 0 || wr.Weight > 1.0+1e-9 {
			return fmt.Errorf("%w: row[%d] invalid weight %v", ErrStarterBuilderInvalid, i, wr.Weight)
		}
		if wr.RootTaskCount <= 0 {
			return fmt.Errorf("%w: row[%d] root_task_count must be > 0", ErrStarterBuilderInvalid, i)
		}
		r := wr.Row
		if r.RootKey == "" || r.TaskKey == "" {
			return fmt.Errorf("%w: row[%d] missing root_key or task_key", ErrStarterBuilderInvalid, i)
		}
		if err := checkRowRedaction(r); err != nil {
			return err
		}
		var hasEv, hasAgg bool
		if err := checkRowSourceRejection(r.Source, &hasEv, &hasAgg); err != nil {
			return err
		}
		if isAggregateSourceToken(r.Source) {
			return fmt.Errorf("%w: row[%d] aggregate source %q disallowed", ErrAggregateIneligible, i, r.Source)
		}
		if r.SourceClass != "" && r.SourceClass != manifest.SourceClass {
			return fmt.Errorf("%w: row[%d] source_class %q != manifest %q", ErrStarterBuilderConflict, i, r.SourceClass, manifest.SourceClass)
		}
		if r.RootStartedUTC.IsZero() || r.RootEndedUTC.IsZero() || r.RootEndedUTC.Before(r.RootStartedUTC) {
			return fmt.Errorf("%w: row[%d] invalid root timestamps", ErrStarterBuilderInvalid, i)
		}
		if !r.LabelKnown {
			return fmt.Errorf("%w: row[%d] unlabeled observation disallowed in split cohort", ErrStarterBuilderInvalid, i)
		}
		if err := validateSpecialistContextOutcome(r.Specialist, r.Context, r.Outcome); err != nil {
			return err
		}
		sup := manifestSpecSupport(manifest, r.Specialist)
		if sup.CarriedForward {
			return fmt.Errorf("%w: carried-forward specialist %s cannot hold direct %s rows", ErrStarterBuilderConflict, r.Specialist, wantSplit)
		}

		dk := starterDedupKey{rootKey: r.RootKey, taskKey: r.TaskKey, specialist: r.Specialist}
		if _, dup := seenKeys[dk]; dup {
			return fmt.Errorf("%w: duplicate (%s) observation in %s", ErrStarterBuilderConflict, r.Specialist, wantSplit)
		}
		seenKeys[dk] = struct{}{}

		st, en := r.RootStartedUTC.UTC(), r.RootEndedUTC.UTC()
		if prev, ok := rootWin[r.RootKey]; ok {
			if !prev.startedUTC.Equal(st) || !prev.endedUTC.Equal(en) {
				return fmt.Errorf("%w: conflicting root timestamps in %s", ErrStarterBuilderConflict, wantSplit)
			}
		} else {
			rootWin[r.RootKey] = starterRootWindow{startedUTC: st, endedUTC: en}
		}

		rsk := rootSpecKey{rootKey: r.RootKey, spec: r.Specialist}
		acc, ok := rootMass[rsk]
		if !ok {
			acc = &rootMassAcc{expected: wr.RootTaskCount}
			rootMass[rsk] = acc
		}
		if acc.expected != wr.RootTaskCount {
			return fmt.Errorf("%w: conflicting root_task_count on %s in %s", ErrStarterBuilderConflict, r.Specialist, wantSplit)
		}
		acc.taskCnt++
		acc.weights = append(acc.weights, wr.Weight)
	}

	for rsk, acc := range rootMass {
		if acc.taskCnt != acc.expected {
			return fmt.Errorf("%w: %s root task count %d != expected %d", ErrStarterBuilderConflict, rsk.spec, acc.taskCnt, acc.expected)
		}
		slices.Sort(acc.weights)
		mass := compensatedSum(acc.weights)
		if isInvalidFloat(mass) || math.Abs(mass-1.0) > 1e-6 {
			return fmt.Errorf("%w: %s root weight sum %.6f != 1.0", ErrStarterBuilderConflict, rsk.spec, mass)
		}
	}
	return nil
}

type cellAccumulator struct {
	distinctRoots int
	taskCount     int
	outcomeSums   []float64
	weightedMass  float64
}

type trainAccumulation map[startermemoria.SpecialistID][]cellAccumulator

func accumulateSortedTrainCounts(split StarterSplitResult) (trainAccumulation, error) {
	sorted := slices.Clone(split.Train.Rows)
	// Sort canonically before float accumulation for order-independent stability.
	slices.SortFunc(sorted, func(a, b StarterWeightedRow) int {
		if c := cmp.Compare(a.Row.Specialist, b.Row.Specialist); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Row.Context, b.Row.Context); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Row.Outcome, b.Row.Outcome); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Weight, b.Weight); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Row.RootKey, b.Row.RootKey); c != 0 {
			return c
		}
		return cmp.Compare(a.Row.TaskKey, b.Row.TaskKey)
	})

	accum := make(trainAccumulation, 4)
	for _, sp := range []startermemoria.SpecialistID{
		startermemoria.SpecialistDuration,
		startermemoria.SpecialistReworkRisk,
		startermemoria.SpecialistEligibilityWake,
		startermemoria.SpecialistTaperCache,
	} {
		contexts, classes := specialistDims(sp)
		cells := make([]cellAccumulator, contexts)
		for c := 0; c < contexts; c++ {
			cells[c].outcomeSums = make([]float64, classes)
		}
		accum[sp] = cells
	}

	type ctxSpecKey struct {
		sp  startermemoria.SpecialistID
		ctx int
	}
	rootsPerCell := make(map[ctxSpecKey]map[string]struct{})
	outcomeWeights := make(map[struct {
		sp      startermemoria.SpecialistID
		ctx     int
		outcome int
	}][]float64)

	for _, wr := range sorted {
		r := wr.Row
		accum[r.Specialist][r.Context].taskCount++
		ck := ctxSpecKey{sp: r.Specialist, ctx: r.Context}
		rs, ok := rootsPerCell[ck]
		if !ok {
			rs = make(map[string]struct{})
			rootsPerCell[ck] = rs
		}
		rs[r.RootKey] = struct{}{}

		okKey := struct {
			sp      startermemoria.SpecialistID
			ctx     int
			outcome int
		}{sp: r.Specialist, ctx: r.Context, outcome: r.Outcome}
		outcomeWeights[okKey] = append(outcomeWeights[okKey], wr.Weight)
	}

	for _, sp := range []startermemoria.SpecialistID{
		startermemoria.SpecialistDuration,
		startermemoria.SpecialistReworkRisk,
		startermemoria.SpecialistEligibilityWake,
		startermemoria.SpecialistTaperCache,
	} {
		contexts, classes := specialistDims(sp)
		sup := manifestSpecSupport(split.Manifest, sp)
		cohortCounts := cohortCountsForSpec(split.Train.Counts, sp)

		for ctx := 0; ctx < contexts; ctx++ {
			cell := &accum[sp][ctx]
			cell.distinctRoots = len(rootsPerCell[ctxSpecKey{sp: sp, ctx: ctx}])
			if cell.distinctRoots != sup.Train.ContextSupport[ctx] {
				return nil, fmt.Errorf("%w: %s context[%d] train distinct_roots %d != manifest %d",
					ErrStarterBuilderConflict, sp, ctx, cell.distinctRoots, sup.Train.ContextSupport[ctx])
			}
			var massTerms []float64
			for cls := 0; cls < classes; cls++ {
				wList := outcomeWeights[struct {
					sp      startermemoria.SpecialistID
					ctx     int
					outcome int
				}{sp: sp, ctx: ctx, outcome: cls}]
				slices.Sort(wList)
				sum := compensatedSum(wList)
				if math.Abs(sum-sup.Train.WeightedCounts[ctx][cls]) > 1e-6 {
					return nil, fmt.Errorf("%w: %s[%d][%d] train weighted mass %.6f != manifest %.6f",
						ErrStarterBuilderConflict, sp, ctx, cls, sum, sup.Train.WeightedCounts[ctx][cls])
				}
				if math.Abs(sum-cohortCounts[ctx][cls]) > 1e-6 {
					return nil, fmt.Errorf("%w: %s[%d][%d] train weighted mass %.6f != cohort counts %.6f",
						ErrStarterBuilderConflict, sp, ctx, cls, sum, cohortCounts[ctx][cls])
				}
				cell.outcomeSums[cls] = sum
				massTerms = append(massTerms, sum)
			}
			slices.Sort(massTerms)
			cell.weightedMass = compensatedSum(massTerms)
		}
	}
	return accum, nil
}

func buildSpecialistMatrix(
	sp startermemoria.SpecialistID,
	sup StarterSpecialistSupport,
	accum trainAccumulation,
	incRows [][]float64,
	dstRows [][]float64,
	decisions []StarterRowDecision,
) (StarterSpecialistSummary, []StarterRowDecision) {
	cells := accum[sp]
	carrySpecialist := sup.CarriedForward ||
		((sp == startermemoria.SpecialistEligibilityWake || sp == startermemoria.SpecialistTaperCache) && sup.Train.DistinctRoots == 0)

	carriedReason := ""
	if carrySpecialist {
		carriedReason = CarriedForwardNoDirectLabels
	}
	summary := StarterSpecialistSummary{
		Specialist:           sp,
		CarriedForward:       carrySpecialist,
		CarriedForwardReason: carriedReason,
		TotalTrainRoots:      sup.Train.DistinctRoots,
		TotalTrainTasks:      sup.Train.TaskCount,
	}

	for ctx := range dstRows {
		cell := cells[ctx]
		if carrySpecialist {
			copy(dstRows[ctx], incRows[ctx])
			summary.CarriedRows++
			decisions = append(decisions, StarterRowDecision{
				Specialist:         sp,
				Context:            ctx,
				Decision:           StarterRowCarriedForward,
				Reason:             CarriedForwardNoDirectLabels,
				DistinctTrainRoots: cell.distinctRoots,
				TrainTasks:         cell.taskCount,
				WeightedMass:       cell.weightedMass,
				TopGap:             computeRowTopGap(dstRows[ctx]),
			})
			continue
		}

		if cell.distinctRoots < StarterCandidateMinRowRoots {
			copy(dstRows[ctx], incRows[ctx])
			summary.UnsupportedRows++
			reason := StarterReasonNoDirectLabels
			if cell.distinctRoots > 0 {
				reason = StarterReasonInsufficientRoots
			}
			decisions = append(decisions, StarterRowDecision{
				Specialist:         sp,
				Context:            ctx,
				Decision:           StarterRowCopiedUnchanged,
				Reason:             reason,
				DistinctTrainRoots: cell.distinctRoots,
				TrainTasks:         cell.taskCount,
				WeightedMass:       cell.weightedMass,
				TopGap:             computeRowTopGap(dstRows[ctx]),
			})
			continue
		}

		candRow, tied, gap, err := SmoothStarterPriorRow(cell.outcomeSums, incRows[ctx], StarterCandidatePriorMass)
		if err != nil || tied {
			copy(dstRows[ctx], incRows[ctx])
			summary.TiedRetainedRows++
			detail := fmt.Sprintf("fitted row top-2 probability gap %.3g <= TieEpsilon (%.1e); retained incumbent prior", gap, startermemoria.TieEpsilon)
			if err != nil {
				detail = "fitted row validation fallback: retained incumbent prior"
			}
			decisions = append(decisions, StarterRowDecision{
				Specialist:         sp,
				Context:            ctx,
				Decision:           StarterRowRetainedIncumbent,
				Reason:             StarterReasonTiedPosterior,
				Detail:             detail,
				DistinctTrainRoots: cell.distinctRoots,
				TrainTasks:         cell.taskCount,
				WeightedMass:       cell.weightedMass,
				TopGap:             computeRowTopGap(dstRows[ctx]),
			})
			continue
		}

		copy(dstRows[ctx], candRow)
		summary.FittedRows++
		decisions = append(decisions, StarterRowDecision{
			Specialist:         sp,
			Context:            ctx,
			Decision:           StarterRowFitted,
			Reason:             StarterReasonFitted,
			DistinctTrainRoots: cell.distinctRoots,
			TrainTasks:         cell.taskCount,
			WeightedMass:       cell.weightedMass,
			TopGap:             gap,
		})
	}
	return summary, decisions
}

func computeValidationSanity(
	val StarterSplitCohort,
	inc, cand *startermemoria.StarterBundle,
) (StarterValidationSanity, error) {
	out := StarterValidationSanity{
		DistinctRoots: val.DistinctRoots,
	}

	for _, rows := range [][][]float64{
		durationRowsSlice(cand.Duration[:]),
		binaryRowsSlice(cand.ReworkRisk[:]),
		binaryRowsSlice(cand.EligibilityWake[:]),
		binaryRowsSlice(cand.TaperCache[:]),
	} {
		for _, r := range rows {
			if startermemoria.CheckTie(r, startermemoria.TieEpsilon) {
				out.HasTiedCandidateRow = true
			}
		}
	}

	if len(val.Rows) == 0 {
		return out, nil
	}

	sorted := slices.Clone(val.Rows)
	slices.SortFunc(sorted, func(a, b StarterWeightedRow) int {
		if c := cmp.Compare(a.Row.Specialist, b.Row.Specialist); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Row.Context, b.Row.Context); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Weight, b.Weight); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Row.RootKey, b.Row.RootKey); c != 0 {
			return c
		}
		return cmp.Compare(a.Row.TaskKey, b.Row.TaskKey)
	})

	weights := make([]float64, 0, len(sorted))
	incLosses := make([]float64, 0, len(sorted))
	candLosses := make([]float64, 0, len(sorted))
	incBriers := make([]float64, 0, len(sorted))
	candBriers := make([]float64, 0, len(sorted))

	for _, wr := range sorted {
		incRow, ok1 := inc.Row(wr.Row.Specialist, wr.Row.Context)
		candRow, ok2 := cand.Row(wr.Row.Specialist, wr.Row.Context)
		if !ok1 || !ok2 {
			return StarterValidationSanity{}, fmt.Errorf("%w: invalid validation context (%s, %d)", ErrStarterBuilderInvalid, wr.Row.Specialist, wr.Row.Context)
		}
		weights = append(weights, wr.Weight)
		incLosses = append(incLosses, wr.Weight*categoricalLogLoss(incRow, wr.Row.Outcome))
		candLosses = append(candLosses, wr.Weight*categoricalLogLoss(candRow, wr.Row.Outcome))
		incBriers = append(incBriers, wr.Weight*categoricalBrier(incRow, wr.Row.Outcome))
		candBriers = append(candBriers, wr.Weight*categoricalBrier(candRow, wr.Row.Outcome))
	}

	slices.Sort(weights)
	slices.Sort(incLosses)
	slices.Sort(candLosses)
	slices.Sort(incBriers)
	slices.Sort(candBriers)

	totalW := compensatedSum(weights)
	if totalW > 0 {
		out.EvaluatedTasks = len(sorted)
		out.MeanIncumbentLogLoss = compensatedSum(incLosses) / totalW
		out.MeanCandidateLogLoss = compensatedSum(candLosses) / totalW
		out.DeltaLogLoss = out.MeanCandidateLogLoss - out.MeanIncumbentLogLoss
		out.MeanIncumbentBrier = compensatedSum(incBriers) / totalW
		out.MeanCandidateBrier = compensatedSum(candBriers) / totalW
		out.DeltaBrier = out.MeanCandidateBrier - out.MeanIncumbentBrier
	}
	return out, nil
}

func categoricalLogLoss(probs []float64, outcome int) float64 {
	const eps = 1e-12
	p := probs[outcome]
	if p < eps {
		p = eps
	}
	if p > 1.0 {
		p = 1.0
	}
	return -math.Log(p)
}

func categoricalBrier(probs []float64, outcome int) float64 {
	var sum float64
	for k, p := range probs {
		target := 0.0
		if k == outcome {
			target = 1.0
		}
		d := p - target
		sum += d * d
	}
	return sum
}

// compensatedSum performs Neumaier summation for improved float64 precision.
func compensatedSum(vals []float64) float64 {
	var sum, comp float64
	for _, x := range vals {
		t := sum + x
		if math.Abs(sum) >= math.Abs(x) {
			comp += (sum - t) + x
		} else {
			comp += (x - t) + sum
		}
		sum = t
	}
	return sum + comp
}

func computeRowTopGap(probs []float64) float64 {
	if len(probs) < 2 {
		return 0
	}
	top1 := -math.MaxFloat64
	top2 := -math.MaxFloat64
	for _, p := range probs {
		if p >= top1 {
			top2 = top1
			top1 = p
		} else if p > top2 {
			top2 = p
		}
	}
	if top2 == -math.MaxFloat64 {
		return 0
	}
	gap := top1 - top2
	if gap < 0 {
		return 0
	}
	return gap
}

func manifestSpecSupport(m StarterSplitManifest, sp startermemoria.SpecialistID) StarterSpecialistSupport {
	switch sp {
	case startermemoria.SpecialistDuration:
		return m.AggregateSupport.Duration
	case startermemoria.SpecialistReworkRisk:
		return m.AggregateSupport.ReworkRisk
	case startermemoria.SpecialistEligibilityWake:
		return m.AggregateSupport.EligibilityWake
	case startermemoria.SpecialistTaperCache:
		return m.AggregateSupport.TaperCache
	default:
		return StarterSpecialistSupport{}
	}
}

func cohortCountsForSpec(c StarterCountTables, sp startermemoria.SpecialistID) [][]float64 {
	switch sp {
	case startermemoria.SpecialistDuration:
		return durationRowsSlice(c.Duration[:])
	case startermemoria.SpecialistReworkRisk:
		return binaryRowsSlice(c.ReworkRisk[:])
	case startermemoria.SpecialistEligibilityWake:
		return binaryRowsSlice(c.EligibilityWake[:])
	case startermemoria.SpecialistTaperCache:
		return binaryRowsSlice(c.TaperCache[:])
	default:
		return nil
	}
}

func durationRowsSlice(rows [][3]float64) [][]float64 {
	out := make([][]float64, len(rows))
	for i := range rows {
		out[i] = rows[i][:]
	}
	return out
}

func binaryRowsSlice(rows [][2]float64) [][]float64 {
	out := make([][]float64, len(rows))
	for i := range rows {
		out[i] = rows[i][:]
	}
	return out
}
