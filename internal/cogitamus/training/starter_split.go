package training

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

// StarterObservationRow is the privacy-preserving, free-text-free internal row
// projected from upstream history readers before deduplication and splitting.
type StarterObservationRow struct {
	RootKey        string                      `json:"root_key"`
	TaskKey        string                      `json:"task_key"`
	RootStartedUTC time.Time                   `json:"root_started_utc"`
	RootEndedUTC   time.Time                   `json:"root_ended_utc"`
	Specialist     startermemoria.SpecialistID `json:"specialist"`
	Source         string                      `json:"source"`
	SourceClass    StarterSourceClass          `json:"source_class,omitempty"`
	Context        int                         `json:"context"`
	Outcome        int                         `json:"outcome"`
	LabelKnown     bool                        `json:"label_known"`
}

// StarterWeightedRow binds one deduplicated observation to its split assignment
// and unit-mass-per-root weight.
type StarterWeightedRow struct {
	Row           StarterObservationRow `json:"row"`
	Split         StarterSplitName      `json:"split"`
	Weight        float64               `json:"weight"`
	RootTaskCount int                   `json:"root_task_count"`
}

// StarterSplitCohort holds the private weighted observations and per-specialist
// root-weighted count tables for a single chronological split.
type StarterSplitCohort struct {
	Split                         StarterSplitName                       `json:"split"`
	SourceClass                   StarterSourceClass                     `json:"source_class"`
	Rows                          []StarterWeightedRow                   `json:"rows,omitempty"`
	Counts                        StarterCountTables                     `json:"counts"`
	DurationContextSupport        [startermemoria.DurationContexts]int        `json:"duration_context_support"`
	ReworkRiskContextSupport      [startermemoria.ReworkRiskContexts]int      `json:"rework_risk_context_support"`
	EligibilityWakeContextSupport [startermemoria.EligibilityWakeContexts]int `json:"eligibility_wake_context_support"`
	TaperCacheContextSupport      [startermemoria.TaperCacheContexts]int      `json:"taper_cache_context_support"`
	DistinctRoots                 int                                    `json:"distinct_roots"`
	TotalWeightedMass             float64                                `json:"total_weighted_mass"`
}

// StarterSplitOptions configures source classification, frozen cutoffs, and safety checks.
type StarterSplitOptions struct {
	DatasetID              string                 `json:"dataset_id,omitempty"`
	SourceClass            StarterSourceClass     `json:"source_class"`
	PolicyRevision         string                 `json:"policy_revision,omitempty"`
	TrainCutoffUTC         time.Time              `json:"train_cutoff_utc,omitzero"`
	ValCutoffUTC           time.Time              `json:"val_cutoff_utc,omitzero"`
	PriorExclusions        StarterSplitExclusions `json:"prior_exclusions,omitzero"`
	AggregateOnlyInputs    int                    `json:"aggregate_only_inputs,omitempty"`
	HasCumulativeSnapshots bool                   `json:"has_cumulative_snapshots,omitempty"`
	HasUnderlyingEvents    bool                   `json:"has_underlying_events,omitempty"`
}

// StarterSplitResult pairs the sealed public-safe StarterSplitManifest with the
// private root-disjoint train, validation, and test cohorts.
type StarterSplitResult struct {
	Manifest   StarterSplitManifest `json:"manifest"`
	Train      StarterSplitCohort   `json:"train"`
	Validation StarterSplitCohort   `json:"validation"`
	Test       StarterSplitCohort   `json:"test"`
}

type starterDedupKey struct {
	rootKey    string
	taskKey    string
	specialist startermemoria.SpecialistID
}

type starterRootWindow struct {
	startedUTC time.Time
	endedUTC   time.Time
}

type starterRootBucket struct {
	rootKey    string
	startedUTC time.Time
	endedUTC   time.Time
	rows       []StarterObservationRow
}

// BuildStarterSplit validates, deduplicates, rejects conflicts, sorts roots by start time,
// freezes chronological 60/20/20 cutoffs, purges boundary-spanning roots, applies
// unit-mass-per-root weighting per specialist, and emits a sealed StarterSplitManifest.
func BuildStarterSplit(rows []StarterObservationRow, opts StarterSplitOptions) (StarterSplitResult, error) {
	if err := validateStarterSplitOptions(&opts); err != nil {
		return StarterSplitResult{}, err
	}

	excl := opts.PriorExclusions
	excl.Sum()

	hasEventRows := opts.HasUnderlyingEvents
	hasAggregateRows := opts.HasCumulativeSnapshots || opts.AggregateOnlyInputs > 0

	rootWindows := make(map[string]starterRootWindow)
	deduped := make(map[starterDedupKey]StarterObservationRow, len(rows))
	allSeenRoots := make(map[string]struct{})

	for _, rawRow := range rows {
		row := rawRow
		if err := checkRowRedaction(row); err != nil {
			return StarterSplitResult{}, err
		}
		if err := checkRowSourceRejection(row.Source, &hasEventRows, &hasAggregateRows); err != nil {
			return StarterSplitResult{}, err
		}
		if hasAggregateRows && hasEventRows {
			return StarterSplitResult{}, ErrCumulativeSnapshotMixed
		}
		if isAggregateSourceToken(row.Source) {
			if opts.SourceClass == StarterSourceReleaseEligible {
				return StarterSplitResult{}, ErrAggregateIneligible
			}
			excl.AggregateOnlySkipped++
			continue
		}
		if row.SourceClass != "" {
			if !row.SourceClass.Valid() {
				return StarterSplitResult{}, fmt.Errorf("%w: invalid row source_class %q", ErrStarterSplitInvalid, row.SourceClass)
			}
			if row.SourceClass == StarterSourceLocalOnly && opts.SourceClass == StarterSourceReleaseEligible {
				return StarterSplitResult{}, ErrLocalOnlyReleaseRejected
			}
		}
		// Local-only source class propagates through every row and output.
		row.SourceClass = opts.SourceClass

		if row.RootKey == "" || row.TaskKey == "" {
			excl.MissingLineage++
			continue
		}
		if row.RootStartedUTC.IsZero() || row.RootEndedUTC.IsZero() {
			excl.MissingTimestamp++
			continue
		}
		row.RootStartedUTC = row.RootStartedUTC.UTC()
		row.RootEndedUTC = row.RootEndedUTC.UTC()
		if row.RootEndedUTC.Before(row.RootStartedUTC) {
			excl.InvalidTimestamp++
			continue
		}
		if !validStarterSpecialist(row.Specialist) {
			return StarterSplitResult{}, fmt.Errorf("%w: unsupported specialist %q", ErrStarterSplitInvalid, row.Specialist)
		}
		if row.LabelKnown {
			if err := validateSpecialistContextOutcome(row.Specialist, row.Context, row.Outcome); err != nil {
				return StarterSplitResult{}, err
			}
		}

		// Enforce consistent root [start, end] across all timestamped rows of the same root.
		if prevWin, ok := rootWindows[row.RootKey]; ok {
			if !prevWin.startedUTC.Equal(row.RootStartedUTC) || !prevWin.endedUTC.Equal(row.RootEndedUTC) {
				return StarterSplitResult{}, fmt.Errorf("%w: conflicting root timestamps for root", ErrStarterSplitConflict)
			}
		} else {
			rootWindows[row.RootKey] = starterRootWindow{
				startedUTC: row.RootStartedUTC,
				endedUTC:   row.RootEndedUTC,
			}
		}
		allSeenRoots[row.RootKey] = struct{}{}

		k := starterDedupKey{
			rootKey:    row.RootKey,
			taskKey:    row.TaskKey,
			specialist: row.Specialist,
		}
		if existing, dup := deduped[k]; dup {
			if !starterFactEqual(existing, row) {
				return StarterSplitResult{}, fmt.Errorf("%w: conflicting observations for (%s)", ErrStarterSplitConflict, row.Specialist)
			}
			// Keep lexicographically smallest source label for permutation-invariant canonical state.
			if row.Source < existing.Source {
				existing.Source = row.Source
				deduped[k] = existing
			}
			excl.DuplicateFacts++
			continue
		}
		deduped[k] = row
	}

	if hasAggregateRows && hasEventRows {
		return StarterSplitResult{}, ErrCumulativeSnapshotMixed
	}
	if opts.SourceClass == StarterSourceReleaseEligible && hasAggregateRows {
		return StarterSplitResult{}, ErrAggregateIneligible
	}

	// Filter unknown labels after conflict detection and group surviving facts by root.
	byRoot := make(map[string]*starterRootBucket)
	for _, row := range deduped {
		if !row.LabelKnown {
			excl.UnknownLabel++
			continue
		}
		b, ok := byRoot[row.RootKey]
		if !ok {
			b = &starterRootBucket{
				rootKey:    row.RootKey,
				startedUTC: row.RootStartedUTC,
				endedUTC:   row.RootEndedUTC,
			}
			byRoot[row.RootKey] = b
		}
		b.rows = append(b.rows, row)
	}
	for rootKey := range allSeenRoots {
		if _, ok := byRoot[rootKey]; !ok {
			excl.EmptyRoots++
		}
	}

	roots := make([]*starterRootBucket, 0, len(byRoot))
	for _, b := range byRoot {
		slices.SortFunc(b.rows, compareObservationRows)
		roots = append(roots, b)
	}
	// Deterministic root sort: StartUTC ascending, tie-break by stable private RootKey.
	slices.SortFunc(roots, func(a, b *starterRootBucket) int {
		if c := a.startedUTC.Compare(b.startedUTC); c != 0 {
			return c
		}
		return cmp.Compare(a.rootKey, b.rootKey)
	})

	inputDigest := computeCanonicalStarterInputDigest(roots, opts)

	trainCutoff, valCutoff := resolveChronologicalCutoffs(roots, opts)
	trainCohort := newStarterSplitCohort(StarterSplitTrain, opts.SourceClass)
	valCohort := newStarterSplitCohort(StarterSplitValidation, opts.SourceClass)
	testCohort := newStarterSplitCohort(StarterSplitTest, opts.SourceClass)

	var trainRoots, valRoots, testRoots []*starterRootBucket
	explicitCutoffs := !opts.TrainCutoffUTC.IsZero() && !opts.ValCutoffUTC.IsZero()
	for _, root := range roots {
		switch classifyRootSplit(root, len(roots), explicitCutoffs, trainCutoff, valCutoff) {
		case StarterSplitTrain:
			trainRoots = append(trainRoots, root)
		case StarterSplitValidation:
			valRoots = append(valRoots, root)
		case StarterSplitTest:
			testRoots = append(testRoots, root)
		default:
			excl.BoundarySpanningPurged++
		}
	}

	populateCohort(&trainCohort, trainRoots)
	populateCohort(&valCohort, valRoots)
	populateCohort(&testCohort, testRoots)

	boundaries := buildCohortBoundaries(roots, trainRoots, valRoots, testRoots, trainCutoff, valCutoff)
	aggSupport := buildAggregateSupport(opts.SourceClass, &trainCohort, &valCohort, &testCohort, trainRoots, valRoots, testRoots)
	excl.Sum()

	manifest := StarterSplitManifest{
		SchemaVersion:    StarterManifestSchemaVersion,
		DatasetID:        opts.DatasetID,
		SourceClass:      opts.SourceClass,
		ReleaseEligible:  opts.SourceClass == StarterSourceReleaseEligible && !hasAggregateRows,
		PolicyRevision:   opts.PolicyRevision,
		StarterSchema:    startermemoria.SchemaVersion,
		InputDigest:      inputDigest,
		CohortBoundaries: boundaries,
		AggregateSupport: aggSupport,
		Exclusions:       excl,
	}
	if err := manifest.Seal(); err != nil {
		return StarterSplitResult{}, err
	}

	return StarterSplitResult{
		Manifest:   manifest,
		Train:      trainCohort,
		Validation: valCohort,
		Test:       testCohort,
	}, nil
}

func validateStarterSplitOptions(opts *StarterSplitOptions) error {
	if !opts.SourceClass.Valid() {
		return fmt.Errorf("%w: invalid source_class %q", ErrStarterSplitInvalid, opts.SourceClass)
	}
	if strings.TrimSpace(opts.DatasetID) == "" {
		opts.DatasetID = "starter-split-corpus"
	} else {
		opts.DatasetID = strings.TrimSpace(opts.DatasetID)
	}
	if err := ValidateCleanText("dataset_id", opts.DatasetID); err != nil {
		return err
	}
	if opts.PolicyRevision == "" {
		opts.PolicyRevision = PolicySourceSHA256()
	}
	if opts.PolicyRevision != PolicySourceSHA256() {
		return fmt.Errorf("%w: policy_revision %q != compiled %q", ErrStarterManifestDigest, opts.PolicyRevision, PolicySourceSHA256())
	}
	if opts.HasCumulativeSnapshots && opts.HasUnderlyingEvents {
		return ErrCumulativeSnapshotMixed
	}
	if opts.SourceClass == StarterSourceReleaseEligible && (opts.HasCumulativeSnapshots || opts.AggregateOnlyInputs > 0) {
		return ErrAggregateIneligible
	}
	if opts.TrainCutoffUTC.IsZero() != opts.ValCutoffUTC.IsZero() {
		return fmt.Errorf("%w: train_cutoff_utc and val_cutoff_utc must both be set or both empty", ErrStarterSplitInvalid)
	}
	if !opts.TrainCutoffUTC.IsZero() {
		opts.TrainCutoffUTC = opts.TrainCutoffUTC.UTC()
		opts.ValCutoffUTC = opts.ValCutoffUTC.UTC()
		if opts.ValCutoffUTC.Before(opts.TrainCutoffUTC) {
			return fmt.Errorf("%w: val_cutoff_utc precedes train_cutoff_utc", ErrStarterSplitInvalid)
		}
	}
	return nil
}

func checkRowRedaction(row StarterObservationRow) error {
	for _, item := range []struct {
		field string
		val   string
	}{
		{"root_key", row.RootKey},
		{"task_key", row.TaskKey},
		{"source", row.Source},
	} {
		if item.val == "" {
			continue
		}
		if err := ValidateCleanText(item.field, item.val); err != nil {
			return err
		}
		if !isBoundedOpaqueToken(item.val) {
			return fmt.Errorf("%w: %s contains disallowed free text or whitespace", ErrPublicSafetyViolation, item.field)
		}
	}
	return nil
}

func isBoundedOpaqueToken(s string) bool {
	if len(s) == 0 || len(s) > 128 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if !isAlphaNum && c != '_' && c != '-' && c != '.' && c != ':' {
			return false
		}
	}
	return true
}

func checkRowSourceRejection(source string, hasEvents, hasAgg *bool) error {
	low := strings.ToLower(strings.TrimSpace(source))
	if low == "" {
		return nil
	}
	if strings.Contains(low, "proxy") || strings.Contains(low, "synthetic_label") {
		return fmt.Errorf("%w: %s", ErrSyntheticProxyRejected, low)
	}
	if isHindsightSourceString(low) {
		return fmt.Errorf("%w: source %q", ErrHindsightSelfCredit, low)
	}
	if isAggregateSourceToken(low) {
		*hasAgg = true
	} else {
		*hasEvents = true
	}
	return nil
}

func isAggregateSourceToken(source string) bool {
	low := strings.ToLower(strings.TrimSpace(source))
	return low == "cumulative_snapshot" ||
		low == "memoria_snapshot" ||
		low == "memoria_ledger" ||
		low == "aggregate_only" ||
		low == "aggregate_snapshot"
}

func validStarterSpecialist(sp startermemoria.SpecialistID) bool {
	switch sp {
	case startermemoria.SpecialistDuration,
		startermemoria.SpecialistReworkRisk,
		startermemoria.SpecialistEligibilityWake,
		startermemoria.SpecialistTaperCache:
		return true
	default:
		return false
	}
}

func specialistDims(sp startermemoria.SpecialistID) (int, int) {
	switch sp {
	case startermemoria.SpecialistDuration:
		return startermemoria.DurationContexts, startermemoria.DurationClasses
	case startermemoria.SpecialistReworkRisk:
		return startermemoria.ReworkRiskContexts, startermemoria.ReworkRiskClasses
	case startermemoria.SpecialistEligibilityWake:
		return startermemoria.EligibilityWakeContexts, startermemoria.EligibilityWakeClasses
	case startermemoria.SpecialistTaperCache:
		return startermemoria.TaperCacheContexts, startermemoria.TaperCacheClasses
	default:
		return 0, 0
	}
}

func validateSpecialistContextOutcome(sp startermemoria.SpecialistID, ctx, outcome int) error {
	contexts, classes := specialistDims(sp)
	if contexts == 0 || classes == 0 {
		return fmt.Errorf("%w: unsupported specialist %q", ErrStarterSplitInvalid, sp)
	}
	if ctx < 0 || ctx >= contexts {
		return fmt.Errorf("%w: %s context %d out of range [0,%d)", ErrStarterSplitInvalid, sp, ctx, contexts)
	}
	if outcome < 0 || outcome >= classes {
		return fmt.Errorf("%w: %s outcome %d out of range [0,%d)", ErrStarterSplitInvalid, sp, outcome, classes)
	}
	return nil
}

func starterFactEqual(a, b StarterObservationRow) bool {
	if a.LabelKnown != b.LabelKnown {
		return false
	}
	if !a.RootStartedUTC.Equal(b.RootStartedUTC) || !a.RootEndedUTC.Equal(b.RootEndedUTC) {
		return false
	}
	if a.SourceClass != b.SourceClass {
		return false
	}
	if !a.LabelKnown && !b.LabelKnown {
		return true
	}
	return a.Context == b.Context && a.Outcome == b.Outcome
}

func compareObservationRows(a, b StarterObservationRow) int {
	if c := cmp.Compare(a.Specialist, b.Specialist); c != 0 {
		return c
	}
	return cmp.Compare(a.TaskKey, b.TaskKey)
}

func computeCanonicalStarterInputDigest(roots []*starterRootBucket, opts StarterSplitOptions) string {
	h := sha256.New()
	writeLenStr := func(s string) {
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], uint64(len(s)))
		_, _ = h.Write(buf[:])
		_, _ = h.Write([]byte(s))
	}
	writeInt64 := func(v int64) {
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], uint64(v))
		_, _ = h.Write(buf[:])
	}

	writeLenStr(StarterManifestSchemaVersion)
	writeLenStr(string(opts.SourceClass))
	writeLenStr(opts.PolicyRevision)
	writeInt64(int64(len(roots)))
	for _, root := range roots {
		writeLenStr(root.rootKey)
		writeInt64(root.startedUTC.UnixNano())
		writeInt64(root.endedUTC.UnixNano())
		writeInt64(int64(len(root.rows)))
		for _, r := range root.rows {
			writeLenStr(r.TaskKey)
			writeLenStr(string(r.Specialist))
			writeInt64(int64(r.Context))
			writeInt64(int64(r.Outcome))
			if r.LabelKnown {
				writeInt64(1)
			} else {
				writeInt64(0)
			}
			writeLenStr(string(r.SourceClass))
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

func resolveChronologicalCutoffs(roots []*starterRootBucket, opts StarterSplitOptions) (time.Time, time.Time) {
	if !opts.TrainCutoffUTC.IsZero() && !opts.ValCutoffUTC.IsZero() {
		return opts.TrainCutoffUTC, opts.ValCutoffUTC
	}
	n := len(roots)
	switch {
	case n == 0:
		return time.Time{}, time.Time{}
	case n == 1:
		return roots[0].endedUTC, roots[0].endedUTC
	case n == 2:
		t1 := roots[1].startedUTC
		t2 := roots[1].endedUTC
		if t2.Before(t1) {
			t2 = t1
		}
		return t1, t2
	default:
		trainIdx := max(1, (n*60)/100)
		valIdx := max(trainIdx+1, (n*80)/100)
		if valIdx >= n {
			valIdx = n - 1
			if trainIdx >= valIdx {
				trainIdx = valIdx - 1
			}
		}
		return roots[trainIdx].startedUTC, roots[valIdx].startedUTC
	}
}

func classifyRootSplit(
	root *starterRootBucket,
	totalRoots int,
	explicitCutoffs bool,
	trainCutoff, valCutoff time.Time,
) StarterSplitName {
	if totalRoots == 1 && !explicitCutoffs {
		return StarterSplitTrain
	}
	if !root.endedUTC.After(trainCutoff) {
		return StarterSplitTrain
	}
	if !root.startedUTC.Before(trainCutoff) && !root.endedUTC.After(valCutoff) {
		return StarterSplitValidation
	}
	if !root.startedUTC.Before(valCutoff) {
		return StarterSplitTest
	}
	return ""
}

func newStarterSplitCohort(split StarterSplitName, sourceClass StarterSourceClass) StarterSplitCohort {
	return StarterSplitCohort{
		Split:       split,
		SourceClass: sourceClass,
	}
}

func populateCohort(cohort *StarterSplitCohort, roots []*starterRootBucket) {
	cohort.DistinctRoots = len(roots)
	for _, root := range roots {
		bySpec := make(map[startermemoria.SpecialistID][]StarterObservationRow, 2)
		for _, r := range root.rows {
			bySpec[r.Specialist] = append(bySpec[r.Specialist], r)
		}
		for _, sp := range []startermemoria.SpecialistID{
			startermemoria.SpecialistDuration,
			startermemoria.SpecialistReworkRisk,
			startermemoria.SpecialistEligibilityWake,
			startermemoria.SpecialistTaperCache,
		} {
			tasks := bySpec[sp]
			if len(tasks) == 0 {
				continue
			}
			w := 1.0 / float64(len(tasks))
			seenCtx := make(map[int]bool, len(tasks))
			for _, r := range tasks {
				cohort.Rows = append(cohort.Rows, StarterWeightedRow{
					Row:           r,
					Split:         cohort.Split,
					Weight:        w,
					RootTaskCount: len(tasks),
				})
				cohort.TotalWeightedMass += w
				switch sp {
				case startermemoria.SpecialistDuration:
					cohort.Counts.Duration[r.Context][r.Outcome] += w
					if !seenCtx[r.Context] {
						cohort.DurationContextSupport[r.Context]++
						seenCtx[r.Context] = true
					}
				case startermemoria.SpecialistReworkRisk:
					cohort.Counts.ReworkRisk[r.Context][r.Outcome] += w
					if !seenCtx[r.Context] {
						cohort.ReworkRiskContextSupport[r.Context]++
						seenCtx[r.Context] = true
					}
				case startermemoria.SpecialistEligibilityWake:
					cohort.Counts.EligibilityWake[r.Context][r.Outcome] += w
					if !seenCtx[r.Context] {
						cohort.EligibilityWakeContextSupport[r.Context]++
						seenCtx[r.Context] = true
					}
				case startermemoria.SpecialistTaperCache:
					cohort.Counts.TaperCache[r.Context][r.Outcome] += w
					if !seenCtx[r.Context] {
						cohort.TaperCacheContextSupport[r.Context]++
						seenCtx[r.Context] = true
					}
				}
			}
		}
	}
}

func buildCohortBoundaries(
	allRoots, trainRoots, valRoots, testRoots []*starterRootBucket,
	trainCutoff, valCutoff time.Time,
) StarterCohortBoundaries {
	b := StarterCohortBoundaries{
		TrainCutoffUTC: trainCutoff,
		ValCutoffUTC:   valCutoff,
		Train:          buildCohortWindow(trainRoots),
		Validation:     buildCohortWindow(valRoots),
		Test:           buildCohortWindow(testRoots),
	}
	for _, r := range allRoots {
		if b.MinRootStartedUTC.IsZero() || r.startedUTC.Before(b.MinRootStartedUTC) {
			b.MinRootStartedUTC = r.startedUTC
		}
		if b.MaxRootEndedUTC.IsZero() || r.endedUTC.After(b.MaxRootEndedUTC) {
			b.MaxRootEndedUTC = r.endedUTC
		}
	}
	return b
}

func buildCohortWindow(roots []*starterRootBucket) StarterCohortWindow {
	w := StarterCohortWindow{DistinctRoots: len(roots)}
	for _, r := range roots {
		w.TaskCount += len(r.rows)
		if w.MinStartedUTC.IsZero() || r.startedUTC.Before(w.MinStartedUTC) {
			w.MinStartedUTC = r.startedUTC
		}
		if w.MaxEndedUTC.IsZero() || r.endedUTC.After(w.MaxEndedUTC) {
			w.MaxEndedUTC = r.endedUTC
		}
	}
	return w
}

func buildAggregateSupport(
	sourceClass StarterSourceClass,
	train, val, test *StarterSplitCohort,
	trainRoots, valRoots, testRoots []*starterRootBucket,
) StarterAggregateSupport {
	totalRoots := len(trainRoots) + len(valRoots) + len(testRoots)
	totalTasks := len(train.Rows) + len(val.Rows) + len(test.Rows)
	return StarterAggregateSupport{
		TotalDistinctRoots: totalRoots,
		TotalEligibleTasks: totalTasks,
		Duration:           buildSpecialistSupport(sourceClass, startermemoria.SpecialistDuration, train, val, test, false),
		ReworkRisk:         buildSpecialistSupport(sourceClass, startermemoria.SpecialistReworkRisk, train, val, test, false),
		EligibilityWake:    buildSpecialistSupport(sourceClass, startermemoria.SpecialistEligibilityWake, train, val, test, true),
		TaperCache:         buildSpecialistSupport(sourceClass, startermemoria.SpecialistTaperCache, train, val, test, true),
	}
}

func buildSpecialistSupport(
	sourceClass StarterSourceClass,
	sp startermemoria.SpecialistID,
	train, val, test *StarterSplitCohort,
	carryForwardIfEmpty bool,
) StarterSpecialistSupport {
	tStats := buildCohortStats(sourceClass, sp, train)
	vStats := buildCohortStats(sourceClass, sp, val)
	teStats := buildCohortStats(sourceClass, sp, test)

	totalSpecRoots := tStats.DistinctRoots + vStats.DistinctRoots + teStats.DistinctRoots
	carried := carryForwardIfEmpty && totalSpecRoots == 0
	reason := ""
	if carried {
		reason = CarriedForwardNoDirectLabels
	}
	return StarterSpecialistSupport{
		Specialist:           sp,
		SourceClass:          sourceClass,
		CarriedForward:       carried,
		CarriedForwardReason: reason,
		Train:                tStats,
		Validation:           vStats,
		Test:                 teStats,
	}
}

func buildCohortStats(
	sourceClass StarterSourceClass,
	sp startermemoria.SpecialistID,
	cohort *StarterSplitCohort,
) StarterCohortStats {
	contexts, classes := specialistDims(sp)
	ctxSupport := make([]int, contexts)
	ctxTasks := make([]int, contexts)
	counts := make([][]float64, contexts)
	for c := 0; c < contexts; c++ {
		counts[c] = make([]float64, classes)
	}

	rootsSeen := make(map[string]struct{})
	var weightedMass float64
	var taskCount int
	for _, wr := range cohort.Rows {
		if wr.Row.Specialist != sp {
			continue
		}
		rootsSeen[wr.Row.RootKey] = struct{}{}
		taskCount++
		weightedMass += wr.Weight
		ctxTasks[wr.Row.Context]++
		counts[wr.Row.Context][wr.Row.Outcome] += wr.Weight
	}

	switch sp {
	case startermemoria.SpecialistDuration:
		copy(ctxSupport, cohort.DurationContextSupport[:])
	case startermemoria.SpecialistReworkRisk:
		copy(ctxSupport, cohort.ReworkRiskContextSupport[:])
	case startermemoria.SpecialistEligibilityWake:
		copy(ctxSupport, cohort.EligibilityWakeContextSupport[:])
	case startermemoria.SpecialistTaperCache:
		copy(ctxSupport, cohort.TaperCacheContextSupport[:])
	}

	return StarterCohortStats{
		SourceClass:    sourceClass,
		DistinctRoots:  len(rootsSeen),
		TaskCount:      taskCount,
		WeightedMass:   weightedMass,
		ContextSupport: ctxSupport,
		ContextTasks:   ctxTasks,
		WeightedCounts: counts,
	}
}
