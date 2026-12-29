package training

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

const (
	// StarterManifestSchemaVersion identifies the sealed B1 split manifest schema.
	StarterManifestSchemaVersion = "nectere/starter-split-manifest/v1"

	// CarriedForwardNoDirectLabels documents carried-forward tables lacking direct labels.
	CarriedForwardNoDirectLabels = "carried_forward:no_direct_labels"

	maxStarterManifestBytes = 4 << 20 // 4 MiB
)

var (
	// ErrStarterSplitInvalid indicates invalid split configuration, bounds, or schema.
	ErrStarterSplitInvalid = errors.New("cogitamus/training: invalid starter split input")
	// ErrStarterSplitConflict indicates conflicting facts or timestamps for the same key.
	ErrStarterSplitConflict = errors.New("cogitamus/training: conflicting observations for starter split key")
	// ErrLocalOnlyReleaseRejected indicates local-only inputs were supplied for release evaluation.
	ErrLocalOnlyReleaseRejected = errors.New("cogitamus/training: local-only source cannot be marked release-eligible")
	// ErrCumulativeSnapshotMixed indicates cumulative snapshots were combined with underlying events.
	ErrCumulativeSnapshotMixed = errors.New("cogitamus/training: cannot combine cumulative snapshots with underlying events")
	// ErrAggregateIneligible indicates aggregate-only data lacking a provable split is ineligible for release evaluation.
	ErrAggregateIneligible = errors.New("cogitamus/training: aggregate-only data without provable split is ineligible for release")
	// ErrSyntheticProxyRejected indicates synthetic proxy labels were supplied where direct labels are required.
	ErrSyntheticProxyRejected = errors.New("cogitamus/training: synthetic proxy labels rejected")
	// ErrStarterManifestDigest indicates a corrupt, non-canonical, or unsealed starter split manifest.
	ErrStarterManifestDigest = errors.New("cogitamus/training: starter split manifest digest mismatch")
)

// StarterSourceClass separates local-only telemetry from approved release-eligible corpora.
type StarterSourceClass string

const (
	StarterSourceLocalOnly       StarterSourceClass = "local-only"
	StarterSourceReleaseEligible StarterSourceClass = "release-eligible"
)

// Valid reports whether c is a supported starter source class.
func (c StarterSourceClass) Valid() bool {
	return c == StarterSourceLocalOnly || c == StarterSourceReleaseEligible
}

// StarterSplitName identifies one chronological split partition.
type StarterSplitName string

const (
	StarterSplitTrain      StarterSplitName = "train"
	StarterSplitValidation StarterSplitName = "validation"
	StarterSplitTest       StarterSplitName = "test"
)

// StarterCohortWindow summarizes chronological bounds and root/task counts for one split.
type StarterCohortWindow struct {
	MinStartedUTC time.Time `json:"min_started_utc,omitzero"`
	MaxEndedUTC   time.Time `json:"max_ended_utc,omitzero"`
	DistinctRoots int       `json:"distinct_roots"`
	TaskCount     int       `json:"task_count"`
}

// StarterCohortBoundaries records the frozen chronological 60/20/20 cutoffs and split windows.
type StarterCohortBoundaries struct {
	TrainCutoffUTC    time.Time           `json:"train_cutoff_utc,omitzero"`
	ValCutoffUTC      time.Time           `json:"val_cutoff_utc,omitzero"`
	MinRootStartedUTC time.Time           `json:"min_root_started_utc,omitzero"`
	MaxRootEndedUTC   time.Time           `json:"max_root_ended_utc,omitzero"`
	Train             StarterCohortWindow `json:"train"`
	Validation        StarterCohortWindow `json:"validation"`
	Test              StarterCohortWindow `json:"test"`
}

// StarterCohortStats records root-weighted contingency tables and distinct root support
// for one specialist within one split cohort.
type StarterCohortStats struct {
	SourceClass    StarterSourceClass `json:"source_class"`
	ContextSupport []int              `json:"context_support"`
	ContextTasks   []int              `json:"context_tasks"`
	WeightedCounts [][]float64        `json:"weighted_counts"`
	DistinctRoots  int                `json:"distinct_roots"`
	TaskCount      int                `json:"task_count"`
	WeightedMass   float64            `json:"weighted_mass"`
}

// StarterSpecialistSupport tracks per-split support and carried-forward status for one specialist.
type StarterSpecialistSupport struct {
	Specialist           startermemoria.SpecialistID `json:"specialist"`
	SourceClass          StarterSourceClass          `json:"source_class"`
	CarriedForwardReason string                      `json:"carried_forward_reason,omitempty"`
	Train                StarterCohortStats          `json:"train"`
	Validation           StarterCohortStats          `json:"validation"`
	Test                 StarterCohortStats          `json:"test"`
	CarriedForward       bool                        `json:"carried_forward"`
}

// StarterAggregateSupport summarizes root support and per-specialist split counts.
// Row-level identifiers and timestamps never appear in this structure.
type StarterAggregateSupport struct {
	Duration           StarterSpecialistSupport `json:"duration"`
	ReworkRisk         StarterSpecialistSupport `json:"rework_risk"`
	EligibilityWake    StarterSpecialistSupport `json:"eligibility_wake"`
	TaperCache         StarterSpecialistSupport `json:"taper_cache"`
	TotalDistinctRoots int                      `json:"total_distinct_roots"`
	TotalEligibleTasks int                      `json:"total_eligible_tasks"`
}

// StarterSplitExclusions records bounded exclusion and deduplication counters by reason.
type StarterSplitExclusions struct {
	MissingTimestamp       int `json:"missing_timestamp"`
	InvalidTimestamp       int `json:"invalid_timestamp"`
	MissingLineage         int `json:"missing_lineage"`
	UnprovenContext        int `json:"unproven_context"`
	UnknownLabel           int `json:"unknown_label"`
	AmbiguousLabel         int `json:"ambiguous_label"`
	IneligibleRoot         int `json:"ineligible_root"`
	NonLiveSource          int `json:"non_live_source"`
	SelfCertified          int `json:"self_certified"`
	DuplicateFacts         int `json:"duplicate_facts"`
	BoundarySpanningPurged int `json:"boundary_spanning_purged"`
	AggregateOnlySkipped   int `json:"aggregate_only_skipped"`
	EmptyRoots             int `json:"empty_roots"`
	TotalExcluded          int `json:"total_excluded"`
}

// Sum recomputes TotalExcluded from individual counters.
func (e *StarterSplitExclusions) Sum() int {
	if e == nil {
		return 0
	}
	e.TotalExcluded = e.MissingTimestamp +
		e.InvalidTimestamp +
		e.MissingLineage +
		e.UnprovenContext +
		e.UnknownLabel +
		e.AmbiguousLabel +
		e.IneligibleRoot +
		e.NonLiveSource +
		e.SelfCertified +
		e.DuplicateFacts +
		e.BoundarySpanningPurged +
		e.AggregateOnlySkipped +
		e.EmptyRoots
	return e.TotalExcluded
}

// Add merges other exclusion counters into e.
func (e *StarterSplitExclusions) Add(other StarterSplitExclusions) {
	if e == nil {
		return
	}
	e.MissingTimestamp += other.MissingTimestamp
	e.InvalidTimestamp += other.InvalidTimestamp
	e.MissingLineage += other.MissingLineage
	e.UnprovenContext += other.UnprovenContext
	e.UnknownLabel += other.UnknownLabel
	e.AmbiguousLabel += other.AmbiguousLabel
	e.IneligibleRoot += other.IneligibleRoot
	e.NonLiveSource += other.NonLiveSource
	e.SelfCertified += other.SelfCertified
	e.DuplicateFacts += other.DuplicateFacts
	e.BoundarySpanningPurged += other.BoundarySpanningPurged
	e.AggregateOnlySkipped += other.AggregateOnlySkipped
	e.EmptyRoots += other.EmptyRoots
	e.Sum()
}

// StarterSplitManifest is the sealed, privacy-preserving provenance and split summary
// produced by B1. It contains zero row-level keys, raw IDs, paths, or free text.
type StarterSplitManifest struct {
	SchemaVersion    string                  `json:"schema_version"`
	DatasetID        string                  `json:"dataset_id"`
	SourceClass      StarterSourceClass      `json:"source_class"`
	PolicyRevision   string                  `json:"policy_revision"`
	StarterSchema    string                  `json:"starter_schema"`
	InputDigest      string                  `json:"input_digest"`
	ManifestSHA256   string                  `json:"manifest_sha256"`
	CohortBoundaries StarterCohortBoundaries `json:"cohort_boundaries"`
	AggregateSupport StarterAggregateSupport `json:"aggregate_support"`
	Exclusions       StarterSplitExclusions  `json:"exclusions"`
	ReleaseEligible  bool                    `json:"release_eligible"`
}

// ComputeDigest returns the deterministic SHA-256 hex digest of m with ManifestSHA256 cleared.
func (m StarterSplitManifest) ComputeDigest() (string, error) {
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
func (m *StarterSplitManifest) Seal() error {
	if m == nil {
		return fmt.Errorf("%w: nil manifest", ErrStarterManifestDigest)
	}
	m.Exclusions.Sum()
	if err := m.validateUnsigned(); err != nil {
		return err
	}
	digest, err := m.ComputeDigest()
	if err != nil {
		return err
	}
	m.ManifestSHA256 = digest
	return nil
}

// CanonicalBytes returns the canonical deterministic JSON representation of m after verification.
func (m StarterSplitManifest) CanonicalBytes() ([]byte, error) {
	if err := m.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(m)
}

// Validate verifies schema, policy pin, source class propagation, chronological bounds,
// specialist matrix dimensions, public safety, and ManifestSHA256 integrity.
func (m StarterSplitManifest) Validate() error {
	if err := m.validateUnsigned(); err != nil {
		return err
	}
	if !isHexDigest64(m.ManifestSHA256) {
		return fmt.Errorf("%w: invalid manifest_sha256", ErrStarterManifestDigest)
	}
	want, err := m.ComputeDigest()
	if err != nil {
		return err
	}
	if m.ManifestSHA256 != want {
		return fmt.Errorf("%w: manifest_sha256 %q != computed %q", ErrStarterManifestDigest, m.ManifestSHA256, want)
	}
	return nil
}

func (m StarterSplitManifest) validateUnsigned() error {
	if m.SchemaVersion != StarterManifestSchemaVersion {
		return fmt.Errorf("%w: unsupported schema_version %q", ErrStarterSplitInvalid, m.SchemaVersion)
	}
	if strings.TrimSpace(m.DatasetID) == "" {
		return fmt.Errorf("%w: dataset_id is required", ErrStarterSplitInvalid)
	}
	if err := ValidateCleanText("manifest.dataset_id", m.DatasetID); err != nil {
		return err
	}
	if !m.SourceClass.Valid() {
		return fmt.Errorf("%w: invalid source_class %q", ErrStarterSplitInvalid, m.SourceClass)
	}
	if m.SourceClass == StarterSourceLocalOnly && m.ReleaseEligible {
		return fmt.Errorf("%w: local-only manifest cannot set release_eligible=true", ErrLocalOnlyReleaseRejected)
	}
	if m.SourceClass == StarterSourceReleaseEligible && !m.ReleaseEligible {
		return fmt.Errorf("%w: release-eligible manifest must set release_eligible=true", ErrStarterSplitInvalid)
	}
	if m.PolicyRevision != PolicySourceSHA256() {
		return fmt.Errorf("%w: policy_revision %q != compiled %q", ErrStarterManifestDigest, m.PolicyRevision, PolicySourceSHA256())
	}
	if m.StarterSchema != startermemoria.SchemaVersion {
		return fmt.Errorf("%w: starter_schema %q != %q", ErrStarterSplitInvalid, m.StarterSchema, startermemoria.SchemaVersion)
	}
	if !isHexDigest64(m.InputDigest) {
		return fmt.Errorf("%w: invalid input_digest %q", ErrStarterManifestDigest, m.InputDigest)
	}
	if err := validateCohortBoundaries(m.CohortBoundaries); err != nil {
		return err
	}
	if err := validateExclusionCounts(m.Exclusions); err != nil {
		return err
	}

	specs := []struct {
		wantID   startermemoria.SpecialistID
		contexts int
		classes  int
		sup      StarterSpecialistSupport
	}{
		{startermemoria.SpecialistDuration, startermemoria.DurationContexts, startermemoria.DurationClasses, m.AggregateSupport.Duration},
		{startermemoria.SpecialistReworkRisk, startermemoria.ReworkRiskContexts, startermemoria.ReworkRiskClasses, m.AggregateSupport.ReworkRisk},
		{startermemoria.SpecialistEligibilityWake, startermemoria.EligibilityWakeContexts, startermemoria.EligibilityWakeClasses, m.AggregateSupport.EligibilityWake},
		{startermemoria.SpecialistTaperCache, startermemoria.TaperCacheContexts, startermemoria.TaperCacheClasses, m.AggregateSupport.TaperCache},
	}
	for _, sp := range specs {
		if err := validateSpecialistSupport(sp.sup, sp.wantID, sp.contexts, sp.classes, m.SourceClass); err != nil {
			return err
		}
	}
	return nil
}

func validateCohortBoundaries(b StarterCohortBoundaries) error {
	if err := validateCohortWindow("train", b.Train); err != nil {
		return err
	}
	if err := validateCohortWindow("validation", b.Validation); err != nil {
		return err
	}
	if err := validateCohortWindow("test", b.Test); err != nil {
		return err
	}
	if !b.TrainCutoffUTC.IsZero() && !b.ValCutoffUTC.IsZero() && b.ValCutoffUTC.Before(b.TrainCutoffUTC) {
		return fmt.Errorf("%w: val_cutoff_utc precedes train_cutoff_utc", ErrStarterSplitInvalid)
	}
	if b.Train.DistinctRoots > 0 && !b.TrainCutoffUTC.IsZero() && b.Train.MaxEndedUTC.After(b.TrainCutoffUTC) {
		return fmt.Errorf("%w: train window exceeds train_cutoff_utc", ErrStarterSplitInvalid)
	}
	if b.Validation.DistinctRoots > 0 {
		if !b.TrainCutoffUTC.IsZero() && b.Validation.MinStartedUTC.Before(b.TrainCutoffUTC) {
			return fmt.Errorf("%w: validation window precedes train_cutoff_utc", ErrStarterSplitInvalid)
		}
		if !b.ValCutoffUTC.IsZero() && b.Validation.MaxEndedUTC.After(b.ValCutoffUTC) {
			return fmt.Errorf("%w: validation window exceeds val_cutoff_utc", ErrStarterSplitInvalid)
		}
	}
	if b.Test.DistinctRoots > 0 && !b.ValCutoffUTC.IsZero() && b.Test.MinStartedUTC.Before(b.ValCutoffUTC) {
		return fmt.Errorf("%w: test window precedes val_cutoff_utc", ErrStarterSplitInvalid)
	}
	return nil
}

func validateCohortWindow(name string, w StarterCohortWindow) error {
	if w.DistinctRoots < 0 || w.TaskCount < 0 {
		return fmt.Errorf("%w: %s window negative counts", ErrStarterSplitInvalid, name)
	}
	if w.DistinctRoots > 0 {
		if w.MinStartedUTC.IsZero() || w.MaxEndedUTC.IsZero() || w.MaxEndedUTC.Before(w.MinStartedUTC) {
			return fmt.Errorf("%w: %s window invalid timestamps", ErrStarterSplitInvalid, name)
		}
	}
	return nil
}

func validateExclusionCounts(e StarterSplitExclusions) error {
	fields := []int{
		e.MissingTimestamp, e.InvalidTimestamp, e.MissingLineage,
		e.UnprovenContext, e.UnknownLabel, e.AmbiguousLabel,
		e.IneligibleRoot, e.NonLiveSource, e.SelfCertified,
		e.DuplicateFacts, e.BoundarySpanningPurged, e.AggregateOnlySkipped,
		e.EmptyRoots, e.TotalExcluded,
	}
	for _, v := range fields {
		if v < 0 {
			return fmt.Errorf("%w: negative exclusion count", ErrStarterSplitInvalid)
		}
	}
	cp := e
	if cp.Sum() != e.TotalExcluded {
		return fmt.Errorf("%w: total_excluded %d != sum %d", ErrStarterSplitInvalid, e.TotalExcluded, cp.TotalExcluded)
	}
	return nil
}

func validateSpecialistSupport(
	sup StarterSpecialistSupport,
	wantID startermemoria.SpecialistID,
	contexts, classes int,
	wantSourceClass StarterSourceClass,
) error {
	if sup.Specialist != wantID {
		return fmt.Errorf("%w: specialist %q != %q", ErrStarterSplitInvalid, sup.Specialist, wantID)
	}
	if sup.SourceClass != wantSourceClass {
		return fmt.Errorf("%w: specialist %s source_class %q != %q", ErrStarterSplitInvalid, wantID, sup.SourceClass, wantSourceClass)
	}
	if sup.CarriedForwardReason != "" {
		if err := ValidateCleanText("carried_forward_reason", sup.CarriedForwardReason); err != nil {
			return err
		}
	}
	if sup.CarriedForward && sup.CarriedForwardReason != CarriedForwardNoDirectLabels {
		return fmt.Errorf("%w: invalid carried_forward_reason %q", ErrStarterSplitInvalid, sup.CarriedForwardReason)
	}
	for _, item := range []struct {
		name  string
		stats StarterCohortStats
	}{
		{"train", sup.Train},
		{"validation", sup.Validation},
		{"test", sup.Test},
	} {
		if err := validateCohortStats(item.name, item.stats, contexts, classes, wantSourceClass); err != nil {
			return err
		}
	}
	return nil
}

func validateCohortStats(
	splitName string,
	st StarterCohortStats,
	contexts, classes int,
	wantSourceClass StarterSourceClass,
) error {
	if st.SourceClass != wantSourceClass {
		return fmt.Errorf("%w: %s source_class %q != %q", ErrStarterSplitInvalid, splitName, st.SourceClass, wantSourceClass)
	}
	if st.DistinctRoots < 0 || st.TaskCount < 0 || isInvalidFloat(st.WeightedMass) || st.WeightedMass < 0 {
		return fmt.Errorf("%w: %s negative or non-finite support", ErrStarterSplitInvalid, splitName)
	}
	if len(st.ContextSupport) != contexts || len(st.ContextTasks) != contexts || len(st.WeightedCounts) != contexts {
		return fmt.Errorf("%w: %s context dimension mismatch", ErrStarterSplitInvalid, splitName)
	}
	var sumMass float64
	var sumTasks int
	for c := 0; c < contexts; c++ {
		if st.ContextSupport[c] < 0 || st.ContextTasks[c] < 0 || st.ContextSupport[c] > st.DistinctRoots {
			return fmt.Errorf("%w: %s context[%d] invalid support", ErrStarterSplitInvalid, splitName, c)
		}
		if len(st.WeightedCounts[c]) != classes {
			return fmt.Errorf("%w: %s context[%d] class count mismatch", ErrStarterSplitInvalid, splitName, c)
		}
		sumTasks += st.ContextTasks[c]
		for k := 0; k < classes; k++ {
			v := st.WeightedCounts[c][k]
			if isInvalidFloat(v) || v < 0 {
				return fmt.Errorf("%w: %s invalid weighted count", ErrStarterSplitInvalid, splitName)
			}
			sumMass += v
		}
	}
	if sumTasks != st.TaskCount {
		return fmt.Errorf("%w: %s task count %d != context sum %d", ErrStarterSplitInvalid, splitName, st.TaskCount, sumTasks)
	}
	if math.Abs(sumMass-st.WeightedMass) > 1e-6 {
		return fmt.Errorf("%w: %s weighted mass %.6f != count sum %.6f", ErrStarterSplitInvalid, splitName, st.WeightedMass, sumMass)
	}
	if math.Abs(st.WeightedMass-float64(st.DistinctRoots)) > 1e-6 {
		return fmt.Errorf("%w: %s weighted mass %.6f != distinct roots %d", ErrStarterSplitInvalid, splitName, st.WeightedMass, st.DistinctRoots)
	}
	return nil
}

// ParseStarterSplitManifestJSON parses canonical StarterSplitManifest JSON bytes
// and verifies schema, digest, and strict canonical round-trip.
func ParseStarterSplitManifestJSON(raw []byte) (StarterSplitManifest, error) {
	if len(raw) == 0 || len(raw) > maxStarterManifestBytes {
		return StarterSplitManifest{}, fmt.Errorf("%w: manifest length %d out of bounds", ErrStarterManifestDigest, len(raw))
	}
	var m StarterSplitManifest
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil {
		return StarterSplitManifest{}, fmt.Errorf("%w: decode manifest: %v", ErrStarterManifestDigest, err)
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return StarterSplitManifest{}, fmt.Errorf("%w: unexpected trailing JSON data", ErrStarterManifestDigest)
	}
	if err := m.Validate(); err != nil {
		return StarterSplitManifest{}, err
	}
	canon, err := json.Marshal(m)
	if err != nil {
		return StarterSplitManifest{}, err
	}
	if !bytes.Equal(canon, raw) {
		return StarterSplitManifest{}, fmt.Errorf("%w: manifest JSON is not canonical", ErrStarterManifestDigest)
	}
	return m, nil
}
