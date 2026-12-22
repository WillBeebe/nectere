package training

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

const (
	// DefaultLocalDatasetID labels datasets extracted from local dag_runner/data directories.
	DefaultLocalDatasetID = "local-dag-runner-exposure"

	// DefaultPromotionMinRoots is the minimum number of distinct anonymized root
	// clusters required by EvaluatePromotion when callers pass minRoots <= 0.
	DefaultPromotionMinRoots = 10

	// DefaultPromotionMinTasks is the minimum number of independent graded tasks
	// required by EvaluatePromotion when callers pass minTasks <= 0.
	DefaultPromotionMinTasks = 30

	// MinPromotionBootstrapResamples enforces a minimum 1,000 paired bootstrap
	// resamples before EvaluatePromotion may promote a candidate model.
	MinPromotionBootstrapResamples = 1000

	// MinSaltBytes enforces a minimum 16-byte length when callers supply Salt.
	MinSaltBytes = 16

	defaultMaxLocalFiles       = 2048
	defaultMaxLocalFileBytes   = 16 << 20 // 16 MiB
	defaultMaxEventStreamBytes = 64 << 20 // 64 MiB streaming budget for append-only events.jsonl
	defaultMaxJSONLLineBytes   = 1 << 20  // 1 MiB
	localSaltBytes             = 32
)

var (
	// ErrLocalDataDirInvalid indicates a missing, unreadable, or non-directory local data root.
	ErrLocalDataDirInvalid = errors.New("cogitamus/training: invalid local data directory")
	// ErrSymlinkRejected indicates a symlink encountered while reading local telemetry artifacts.
	ErrSymlinkRejected = errors.New("cogitamus/training: symlink rejected while reading local telemetry")
	// ErrInvalidSalt indicates a caller-supplied extraction salt shorter than MinSaltBytes.
	ErrInvalidSalt = errors.New("cogitamus/training: caller salt must be >= 16 bytes")
)

// PromotionVerdict is the anti-regression promotion gate outcome.
type PromotionVerdict string

const (
	PromotionPromote                 PromotionVerdict = "promote"
	PromotionAbstainInsufficientData PromotionVerdict = "abstain_insufficient_data"
	PromotionRejectNoImprovement     PromotionVerdict = "reject_no_improvement"
)

// Valid reports whether v is a supported PromotionVerdict.
func (v PromotionVerdict) Valid() bool {
	switch v {
	case PromotionPromote, PromotionAbstainInsufficientData, PromotionRejectNoImprovement:
		return true
	default:
		return false
	}
}

// PromotionDecision summarizes anti-regression promotion gating on an ExternalEvaluation.
type PromotionDecision struct {
	Verdict       PromotionVerdict `json:"verdict"`
	Basis         string           `json:"basis"`
	Reason        string           `json:"reason"`
	DatasetDigest string           `json:"dataset_digest"`
	PolicySHA256  string           `json:"policy_sha256"`

	MinRoots           int     `json:"min_roots"`
	MinTasks           int     `json:"min_tasks"`
	ObservedRoots      int     `json:"observed_roots"`
	ObservedTasks      int     `json:"observed_tasks"`
	BootstrapResamples int     `json:"bootstrap_resamples"`
	LogLossDelta       float64 `json:"log_loss_delta"`
	LogLossCI95Low     float64 `json:"log_loss_ci95_low"`
	LogLossCI95High    float64 `json:"log_loss_ci95_high"`
	LogLossTwoSidedP   float64 `json:"log_loss_two_sided_p"`
	BrierDelta         float64 `json:"brier_delta"`
	BrierCI95Low       float64 `json:"brier_ci95_low"`
	BrierCI95High      float64 `json:"brier_ci95_high"`
	ECEDelta           float64 `json:"ece_delta"`
	AccuracyDelta      float64 `json:"accuracy_delta"`
	Promotable         bool    `json:"promotable"`
}

// EvaluatePromotion enforces anti-regression promotion gating on eval.
//
// Promotion requires ALL of:
//   - Positive threshold bounds when specified (minRoots == 0 defaults to
//     DefaultPromotionMinRoots; minTasks == 0 defaults to DefaultPromotionMinTasks;
//     negative thresholds fail closed with abstain_insufficient_data).
//   - Observed root clusters >= minRoots and graded tasks >= minTasks.
//   - Finite root-clustered paired bootstrap statistics.
//   - Strictly negative LogLoss delta AND bootstrap 95% CI upper bound < 0
//     (eval.BaselineBootstrap.LogLoss.CI95High < 0).
//   - No statistically significant Brier regression (Brier CI95Low > 0 blocks promotion).
func EvaluatePromotion(eval ExternalEvaluation, minRoots, minTasks int) PromotionDecision {
	policySHA := eval.Stats.PolicySHA256
	if policySHA == "" {
		policySHA = PolicySourceSHA256()
	}

	effMinRoots := minRoots
	if effMinRoots == 0 {
		effMinRoots = DefaultPromotionMinRoots
	}
	effMinTasks := minTasks
	if effMinTasks == 0 {
		effMinTasks = DefaultPromotionMinTasks
	}

	obsRoots := eval.Stats.RootClusters
	if obsRoots == 0 {
		obsRoots = eval.BaselineBootstrap.LogLoss.RootClusters
	} else if eval.BaselineBootstrap.LogLoss.RootClusters > 0 && eval.BaselineBootstrap.LogLoss.RootClusters < obsRoots {
		obsRoots = eval.BaselineBootstrap.LogLoss.RootClusters
	}
	obsTasks := eval.Stats.GradedTasks
	if obsTasks == 0 {
		obsTasks = eval.BaselineBootstrap.LogLoss.TaskCount
	} else if eval.BaselineBootstrap.LogLoss.TaskCount > 0 && eval.BaselineBootstrap.LogLoss.TaskCount < obsTasks {
		obsTasks = eval.BaselineBootstrap.LogLoss.TaskCount
	}

	ll := eval.BaselineBootstrap.LogLoss
	brier := eval.BaselineBootstrap.Brier
	ece := eval.BaselineBootstrap.ECE
	acc := eval.BaselineBootstrap.Accuracy

	decision := PromotionDecision{
		DatasetDigest:      eval.DatasetDigest,
		PolicySHA256:       policySHA,
		MinRoots:           effMinRoots,
		MinTasks:           effMinTasks,
		ObservedRoots:      obsRoots,
		ObservedTasks:      obsTasks,
		BootstrapResamples: ll.Resamples,
		LogLossDelta:       ll.ObservedDelta,
		LogLossCI95Low:     ll.CI95Low,
		LogLossCI95High:    ll.CI95High,
		LogLossTwoSidedP:   ll.TwoSidedPValue,
		BrierDelta:         brier.ObservedDelta,
		BrierCI95Low:       brier.CI95Low,
		BrierCI95High:      brier.CI95High,
		ECEDelta:           ece.ObservedDelta,
		AccuracyDelta:      acc.ObservedDelta,
	}

	if minRoots < 0 || minTasks < 0 {
		decision.Verdict = PromotionAbstainInsufficientData
		decision.Basis = "invalid_threshold_bounds"
		decision.Reason = fmt.Sprintf("invalid negative promotion thresholds (min_roots=%d, min_tasks=%d)", minRoots, minTasks)
		return decision
	}
	if obsRoots <= 0 || obsRoots < effMinRoots {
		decision.Verdict = PromotionAbstainInsufficientData
		decision.Basis = "insufficient_root_clusters"
		decision.Reason = fmt.Sprintf("observed root clusters %d < required minimum %d", obsRoots, effMinRoots)
		return decision
	}
	if obsTasks <= 0 || obsTasks < effMinTasks {
		decision.Verdict = PromotionAbstainInsufficientData
		decision.Basis = "insufficient_graded_tasks"
		decision.Reason = fmt.Sprintf("observed graded tasks %d < required minimum %d", obsTasks, effMinTasks)
		return decision
	}

	if isInvalidFloat(ll.ObservedDelta) || isInvalidFloat(ll.CI95Low) || isInvalidFloat(ll.CI95High) ||
		isInvalidFloat(ll.ControlEstimate) || isInvalidFloat(ll.CandidateEstimate) ||
		isInvalidFloat(ll.TwoSidedPValue) || isInvalidFloat(brier.ObservedDelta) ||
		isInvalidFloat(brier.CI95Low) || isInvalidFloat(brier.CI95High) {
		decision.Verdict = PromotionAbstainInsufficientData
		decision.Basis = "non_finite_bootstrap_metrics"
		decision.Reason = "bootstrap metrics contain non-finite values"
		return decision
	}
	if ll.Resamples <= 0 {
		decision.Verdict = PromotionAbstainInsufficientData
		decision.Basis = "missing_bootstrap_resamples"
		decision.Reason = fmt.Sprintf("invalid or missing bootstrap resamples (%d <= 0)", ll.Resamples)
		return decision
	}
	if ll.Resamples < MinPromotionBootstrapResamples {
		decision.Verdict = PromotionAbstainInsufficientData
		decision.Basis = "insufficient_bootstrap_resamples"
		decision.Reason = fmt.Sprintf("bootstrap resamples %d < required minimum %d", ll.Resamples, MinPromotionBootstrapResamples)
		return decision
	}
	if ll.CI95Low > ll.CI95High {
		decision.Verdict = PromotionRejectNoImprovement
		decision.Basis = "invalid_confidence_interval"
		decision.Reason = fmt.Sprintf("inverted LogLoss 95%% CI [%.6f, %.6f]", ll.CI95Low, ll.CI95High)
		return decision
	}
	if ll.ObservedDelta >= 0 {
		decision.Verdict = PromotionRejectNoImprovement
		decision.Basis = "log_loss_delta_not_negative"
		decision.Reason = fmt.Sprintf("observed LogLoss delta %.6f >= 0 (no improvement over baseline)", ll.ObservedDelta)
		return decision
	}
	if ll.CI95High >= 0 {
		decision.Verdict = PromotionRejectNoImprovement
		decision.Basis = "log_loss_ci95_upper_not_negative"
		decision.Reason = fmt.Sprintf("LogLoss 95%% CI upper bound %.6f >= 0 (cannot exclude regression)", ll.CI95High)
		return decision
	}
	if brier.ObservedDelta > 0 && brier.CI95Low > 0 {
		decision.Verdict = PromotionRejectNoImprovement
		decision.Basis = "brier_regression_detected"
		decision.Reason = fmt.Sprintf("statistically significant Brier regression: delta=%.6f CI95=[%.6f, %.6f]", brier.ObservedDelta, brier.CI95Low, brier.CI95High)
		return decision
	}

	decision.Verdict = PromotionPromote
	decision.Promotable = true
	decision.Basis = "log_loss_ci95_upper_below_zero"
	decision.Reason = fmt.Sprintf("LogLoss improved (delta=%.6f, 95%% CI [%.6f, %.6f]) across %d roots / %d tasks",
		ll.ObservedDelta, ll.CI95Low, ll.CI95High, obsRoots, obsTasks)
	return decision
}

// ExtractLocalOptions configures strictly anonymized local telemetry extraction
// from a dag_runner/data directory. Zero SQLite dependencies, zero private text leaks.
type ExtractLocalOptions struct {
	// Salt keys salted SHA-256 pseudonymization for RootID, TaskID, TaskAuthorID,
	// and WitnessID. When empty, a random 32-byte cryptographic salt is generated.
	Salt []byte `json:"-"`

	// DatasetID labels the anonymized Dataset (defaults to DefaultLocalDatasetID).
	DatasetID string `json:"dataset_id,omitempty"`

	// WeightScheme selects explicit root weighting (defaults to RootWeightEqualPerRoot).
	WeightScheme RootWeightScheme `json:"weight_scheme,omitempty"`

	// Source selection toggles. When all three are false, all three sources are read.
	IncludeEvents  bool `json:"include_events,omitempty"`
	IncludeMemoria bool `json:"include_memoria,omitempty"`
	IncludeRuns    bool `json:"include_runs,omitempty"`

	// Safety limits (defaults apply when <= 0).
	MaxFiles            int   `json:"max_files,omitempty"`
	MaxFileBytes        int64 `json:"max_file_bytes,omitempty"`
	MaxEventStreamBytes int64 `json:"max_event_stream_bytes,omitempty"`
	MaxJSONLLineBytes   int   `json:"max_jsonl_line_bytes,omitempty"`
}

// ExtractSummary reports strictly non-identifying extraction counts and hygiene
// metrics. It contains zero file paths, raw swarm IDs, task names, prompts, or PII.
type ExtractSummary struct {
	SchemaVersion string `json:"schema_version"`
	DatasetID     string `json:"dataset_id"`
	DatasetDigest string `json:"dataset_digest"`
	PolicySHA256  string `json:"policy_sha256"`

	RootClusters          int `json:"root_clusters"`
	GradedTasks           int `json:"graded_tasks"`
	WitnessDefects        int `json:"witness_defects"`
	OperationalRetries    int `json:"operational_retries"`
	CleanFirstGen         int `json:"clean_first_gen"`
	EventsRecords         int `json:"events_records"`
	MemoriaRecords        int `json:"memoria_records"`
	RunRecords            int `json:"run_records"`
	FilesScanned          int `json:"files_scanned"`
	FilesSkipped          int `json:"files_skipped"`
	SymlinksRejected      int `json:"symlinks_rejected"`
	OversizedFilesSkipped int `json:"oversized_files_skipped"`
	MalformedFiles        int `json:"malformed_files"`
	MalformedLines        int `json:"malformed_lines"`
	OversizedLinesSkipped int `json:"oversized_lines_skipped"`
	DuplicatesSkipped     int `json:"duplicates_skipped"`
	IncompleteSkipped     int `json:"incomplete_skipped"`
	SelfCertifiedSkipped  int `json:"self_certified_skipped"`
	PolicySkipped         int `json:"policy_skipped"`
}

func extractLocal(dataDir string, opts ExtractLocalOptions) (Dataset, ExtractSummary, *localExtractorState, error) {
	st, err := newLocalExtractorState(dataDir, opts)
	if err != nil {
		return Dataset{}, ExtractSummary{}, nil, err
	}

	if st.useRuns {
		st.extractRunsDir()
	}
	if st.useEvents {
		st.extractEventsDir()
	}
	if st.useMemoria {
		st.extractMemoriaDir()
	}

	slices.SortFunc(st.records, func(a, b ExposureRecord) int {
		if c := strings.Compare(a.RootID, b.RootID); c != 0 {
			return c
		}
		return strings.Compare(a.TaskID, b.TaskID)
	})

	ds := Dataset{
		SchemaVersion: SchemaVersion,
		DatasetID:     st.datasetID,
		WeightScheme:  st.weightScheme,
		Records:       st.records,
	}
	if st.weightScheme == RootWeightExplicitMap && len(st.roots) > 0 {
		ds.RootWeights = make(map[string]float64, len(st.roots))
		for rootID := range st.roots {
			ds.RootWeights[rootID] = 1.0
		}
	}

	if digest, dErr := computeDatasetsDigest(ds); dErr == nil {
		st.summary.DatasetDigest = digest
	}
	st.summary.RootClusters = len(st.roots)
	st.summary.GradedTasks = len(st.records)
	return ds, st.summary, st, nil
}

// ExtractDatasetFromDataDir extracts a strictly anonymized, exposure-graded Dataset
// from local dag_runner/data artifacts (events/events.jsonl, memoria/task-elapsed-v1/*.json,
// runs/*.json) without opening SQLite or retaining raw names, prompts, code, paths, or PII.
func ExtractDatasetFromDataDir(dataDir string, opts ExtractLocalOptions) (Dataset, ExtractSummary, error) {
	ds, summary, st, err := extractLocal(dataDir, opts)
	if err != nil {
		return Dataset{}, ExtractSummary{}, err
	}
	st.close()
	return ds, summary, nil
}

// StarterCountsFromDataDir builds anonymized root-weighted StarterCountTables
// combining extracted exposure records (ReworkRisk and exact experience.Context duration
// cells) with local memoria/task-elapsed-v1 snapshots and ledgers under dataDir.
// EligibilityWake and TaperCache counts remain zero because local dag_runner/data
// telemetry does not directly measure them.
func StarterCountsFromDataDir(dataDir string, opts ExtractLocalOptions) (StarterCountTables, ExtractSummary, error) {
	ds, summary, st, err := extractLocal(dataDir, opts)
	if err != nil {
		return StarterCountTables{}, ExtractSummary{}, err
	}
	defer st.close()

	counts := starterReworkCountsFromDataset(ds)
	rootWeightPerTask := datasetRootTaskWeights(ds)
	for _, obs := range st.durObs {
		if obs.Cell < 0 || obs.Cell >= startermemoria.DurationContexts || obs.Bucket < 0 || obs.Bucket >= startermemoria.DurationClasses {
			continue
		}
		w := rootWeightPerTask[obs.RootID]
		if w <= 0 {
			w = 1.0
		}
		counts.Duration[obs.Cell][obs.Bucket] += w
	}
	if st.useMemoria {
		st.accumulateMemoriaDurationCounts(&counts)
	}
	return counts, summary, nil
}

// StarterCountsFromDataset aggregates root-weighted Starter Memoria contingency
// tables (Duration and ReworkRisk) from validated or extracted ExposureRecords.
// EligibilityWake and TaperCache remain zeroed since ExposureRecords alone do not
// carry eligibility-wake or KV taper outcomes without inventing proxy labels.
func StarterCountsFromDataset(ds Dataset) StarterCountTables {
	counts := starterReworkCountsFromDataset(ds)
	if len(ds.Records) == 0 {
		return counts
	}
	rootWeightPerTask := datasetRootTaskWeights(ds)
	for _, r := range ds.Records {
		w := rootWeightPerTask[r.RootID]
		if w <= 0 {
			w = 1.0
		}
		durBucket := -1
		if r.Exposure != nil && r.Exposure.DurationMS > 0 {
			durBucket = durationBucketFromMS(r.Exposure.DurationMS)
		} else if r.Proposal != nil && r.Proposal.Cogito == CogitoDuration &&
			r.Outcome != nil && r.Outcome.ActualDurationBucket >= 0 && r.Outcome.ActualDurationBucket < startermemoria.DurationClasses {
			durBucket = r.Outcome.ActualDurationBucket
		}
		if durBucket >= 0 {
			durCtx := durContextFromExposure(r)
			counts.Duration[durCtx][durBucket] += w
		}
	}
	return counts
}

func datasetRootTaskWeights(ds Dataset) map[string]float64 {
	counts := make(map[string]int)
	for _, r := range ds.Records {
		counts[r.RootID]++
	}
	weights := make(map[string]float64, len(counts))
	for rootID, n := range counts {
		if n <= 0 {
			n = 1
		}
		w := 1.0 / float64(n)
		if ds.WeightScheme == RootWeightUniformTask {
			w = 1.0
		} else if ds.WeightScheme == RootWeightExplicitMap {
			if rw, ok := ds.RootWeights[rootID]; ok && rw > 0 {
				w = rw / float64(n)
			}
		}
		weights[rootID] = w
	}
	return weights
}

func starterReworkCountsFromDataset(ds Dataset) StarterCountTables {
	var counts StarterCountTables
	if len(ds.Records) == 0 {
		return counts
	}
	weights := datasetRootTaskWeights(ds)
	for _, r := range ds.Records {
		w := weights[r.RootID]
		if w <= 0 {
			w = 1.0
		}
		isDefect := r.Outcome != nil && (r.Outcome.DefectObserved || r.Outcome.ReworkObserved || r.Outcome.IndependentRejected)
		rwIdx := 0
		if r.Proposal != nil && r.Proposal.ContextIndex >= 0 && r.Proposal.ContextIndex < startermemoria.ReworkRiskContexts {
			rwIdx = r.Proposal.ContextIndex
		}
		if isDefect {
			counts.ReworkRisk[rwIdx][1] += w
		} else {
			counts.ReworkRisk[rwIdx][0] += w
		}
	}
	return counts
}

type localDurationObs struct {
	RootID string
	Cell   int
	Bucket int
}

type localExtractorState struct {
	rootFS              *os.Root
	seen                map[TaskKey]struct{}
	roots               map[string]struct{}
	memoriaCache        map[string][]byte
	salt                []byte
	records             []ExposureRecord
	durObs              []localDurationObs
	datasetID           string
	weightScheme        RootWeightScheme
	maxFiles            int
	maxFileBytes        int64
	maxEventStreamBytes int64
	maxJSONLLineBytes   int
	useEvents           bool
	useMemoria          bool
	useRuns             bool
	summary             ExtractSummary
}

func newLocalExtractorState(dataDir string, opts ExtractLocalOptions) (*localExtractorState, error) {
	trimmed := strings.TrimSpace(dataDir)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: empty data directory", ErrLocalDataDirInvalid)
	}
	linfo, err := os.Lstat(trimmed)
	if err != nil {
		return nil, fmt.Errorf("%w: cannot inspect data directory", ErrLocalDataDirInvalid)
	}
	if linfo.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("%w: data directory cannot be a symlink", ErrSymlinkRejected)
	}
	if !linfo.IsDir() {
		return nil, fmt.Errorf("%w: path is not a directory", ErrLocalDataDirInvalid)
	}
	rootFS, err := os.OpenRoot(trimmed)
	if err != nil {
		return nil, fmt.Errorf("%w: cannot open local root", ErrLocalDataDirInvalid)
	}

	datasetID := strings.TrimSpace(opts.DatasetID)
	if datasetID == "" {
		datasetID = DefaultLocalDatasetID
	}
	if err := ValidateCleanText("dataset_id", datasetID); err != nil {
		_ = rootFS.Close()
		return nil, err
	}

	scheme := opts.WeightScheme
	if scheme == "" {
		scheme = RootWeightEqualPerRoot
	}
	if !scheme.Valid() {
		_ = rootFS.Close()
		return nil, fmt.Errorf("%w: unsupported weight scheme %q", ErrInvalidRootWeight, scheme)
	}

	salt, err := resolveLocalSalt(opts.Salt)
	if err != nil {
		_ = rootFS.Close()
		return nil, err
	}

	maxFiles := opts.MaxFiles
	if maxFiles <= 0 {
		maxFiles = defaultMaxLocalFiles
	}
	maxFileBytes := opts.MaxFileBytes
	if maxFileBytes <= 0 {
		maxFileBytes = defaultMaxLocalFileBytes
	}
	maxEventStreamBytes := opts.MaxEventStreamBytes
	if maxEventStreamBytes <= 0 {
		maxEventStreamBytes = defaultMaxEventStreamBytes
	}
	maxLineBytes := opts.MaxJSONLLineBytes
	if maxLineBytes <= 0 {
		maxLineBytes = defaultMaxJSONLLineBytes
	}

	useEvents := opts.IncludeEvents
	useMemoria := opts.IncludeMemoria
	useRuns := opts.IncludeRuns
	if !useEvents && !useMemoria && !useRuns {
		useEvents = true
		useMemoria = true
		useRuns = true
	}

	return &localExtractorState{
		rootFS:              rootFS,
		seen:                make(map[TaskKey]struct{}),
		roots:               make(map[string]struct{}),
		memoriaCache:        make(map[string][]byte),
		salt:                salt,
		datasetID:           datasetID,
		weightScheme:        scheme,
		maxFiles:            maxFiles,
		maxFileBytes:        maxFileBytes,
		maxEventStreamBytes: maxEventStreamBytes,
		maxJSONLLineBytes:   maxLineBytes,
		useEvents:           useEvents,
		useMemoria:          useMemoria,
		useRuns:             useRuns,
		summary: ExtractSummary{
			SchemaVersion: SchemaVersion,
			DatasetID:     datasetID,
			PolicySHA256:  PolicySourceSHA256(),
		},
	}, nil
}

func (s *localExtractorState) close() {
	if s.rootFS != nil {
		_ = s.rootFS.Close()
	}
}

func resolveLocalSalt(provided []byte) ([]byte, error) {
	if len(provided) > 0 {
		if len(provided) < MinSaltBytes {
			return nil, fmt.Errorf("%w: got %d bytes", ErrInvalidSalt, len(provided))
		}
		out := make([]byte, len(provided))
		copy(out, provided)
		return out, nil
	}
	salt := make([]byte, localSaltBytes)
	if _, err := rand.Read(salt); err != nil {
		return nil, fmt.Errorf("cogitamus/training: generate salt: %w", err)
	}
	return salt, nil
}

func (s *localExtractorState) anonID(namespace, raw string) string {
	h := sha256.New()
	h.Write([]byte("nectere/local-extract/v1:"))
	h.Write([]byte(namespace))
	h.Write([]byte{0})
	h.Write(s.salt)
	h.Write([]byte{0})
	h.Write([]byte(raw))
	sum := h.Sum(nil)
	return namespace + "_" + hex.EncodeToString(sum[:12])
}

func (s *localExtractorState) listRegularJSONFiles(subdir string, wantExt string) []string {
	return s.listVerifiedJSONFiles(subdir, wantExt, true)
}

func (s *localExtractorState) listVerifiedJSONFiles(subdir string, wantExt string, countTowardMaxFiles bool) []string {
	dirInfo, err := s.rootFS.Lstat(subdir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if errors.Is(err, fs.ErrInvalid) || isSymlinkErr(err) {
			s.summary.SymlinksRejected++
		}
		return nil
	}
	if dirInfo.Mode()&os.ModeSymlink != 0 {
		s.summary.SymlinksRejected++
		return nil
	}
	if !dirInfo.IsDir() {
		return nil
	}
	d, err := s.rootFS.Open(subdir)
	if err != nil {
		return nil
	}
	defer d.Close()

	entries, err := d.ReadDir(-1)
	if err != nil {
		return nil
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	slices.Sort(names)

	var out []string
	for _, name := range names {
		if wantExt != "" && !strings.HasSuffix(name, wantExt) {
			s.summary.FilesSkipped++
			continue
		}
		rel := filepath.Join(subdir, name)
		if !s.checkRegularFileStat(rel, true, countTowardMaxFiles, true) {
			continue
		}
		out = append(out, rel)
	}
	return out
}

func (s *localExtractorState) checkRegularFileStat(rel string, enforceSizeCap, countTowardMaxFiles, recordNotFound bool) bool {
	if countTowardMaxFiles && s.summary.FilesScanned >= s.maxFiles {
		s.summary.FilesSkipped++
		return false
	}
	fi, err := s.rootFS.Lstat(rel)
	if err != nil {
		if recordNotFound || !errors.Is(err, os.ErrNotExist) {
			if isSymlinkErr(err) {
				s.summary.SymlinksRejected++
			} else {
				s.summary.FilesSkipped++
			}
		}
		return false
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		s.summary.SymlinksRejected++
		return false
	}
	if !fi.Mode().IsRegular() {
		s.summary.FilesSkipped++
		return false
	}
	if enforceSizeCap && fi.Size() > s.maxFileBytes {
		s.summary.OversizedFilesSkipped++
		return false
	}
	return true
}

func (s *localExtractorState) openRegularFile(rel string, enforceSizeCap bool) (*os.File, bool) {
	return s.openVerifiedFile(rel, enforceSizeCap, true)
}

func (s *localExtractorState) openVerifiedFile(rel string, enforceSizeCap, countTowardMaxFiles bool) (*os.File, bool) {
	if !s.checkRegularFileStat(rel, enforceSizeCap, countTowardMaxFiles, false) {
		return nil, false
	}
	f, err := s.rootFS.Open(rel)
	if err != nil {
		if isSymlinkErr(err) {
			s.summary.SymlinksRejected++
		} else {
			s.summary.FilesSkipped++
		}
		return nil, false
	}
	if countTowardMaxFiles {
		s.summary.FilesScanned++
	}
	return f, true
}

func (s *localExtractorState) readRegularBytes(rel string) ([]byte, bool) {
	return s.readVerifiedBytes(rel, true)
}

func (s *localExtractorState) readVerifiedBytes(rel string, countTowardMaxFiles bool) ([]byte, bool) {
	f, ok := s.openVerifiedFile(rel, true, countTowardMaxFiles)
	if !ok {
		return nil, false
	}
	defer f.Close()

	raw, err := io.ReadAll(io.LimitReader(f, s.maxFileBytes+1))
	if err != nil {
		s.summary.MalformedFiles++
		return nil, false
	}
	if int64(len(raw)) > s.maxFileBytes {
		s.summary.OversizedFilesSkipped++
		return nil, false
	}
	return raw, true
}

func (s *localExtractorState) readMemoriaActiveBytes(rel string) ([]byte, bool) {
	if cached, ok := s.memoriaCache[rel]; ok {
		return cached, true
	}
	// Read bounded active Memoria control/snapshot files via rootFS without
	// letting accumulated runs/ or historical snapshots starve StarterCountsFromDataDir
	// under maxFiles, while still enforcing Lstat non-symlink and maxFileBytes checks.
	raw, ok := s.readVerifiedBytes(rel, false)
	if ok {
		s.memoriaCache[rel] = raw
	}
	return raw, ok
}

func isSymlinkErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "symlink") || strings.Contains(msg, "symbolic link") || strings.Contains(msg, "escapes") || strings.Contains(msg, "loop")
}

func (s *localExtractorState) admitRecord(rec ExposureRecord, source string, durCell, durBucket int, hasDuration bool) {
	k := TaskKey{RootID: rec.RootID, TaskID: rec.TaskID}
	if _, dup := s.seen[k]; dup {
		s.summary.DuplicatesSkipped++
		return
	}
	cls, err := ValidateRecord(rec, false, true)
	if err != nil {
		switch {
		case errors.Is(err, ErrSelfCertifiedOutcome):
			s.summary.SelfCertifiedSkipped++
		case errors.Is(err, ErrHindsightSelfCredit), errors.Is(err, ErrHeldOutLeak), errors.Is(err, ErrPublicSafetyViolation):
			s.summary.PolicySkipped++
		default:
			s.summary.MalformedLines++
		}
		return
	}
	s.seen[k] = struct{}{}
	s.roots[rec.RootID] = struct{}{}
	s.records = append(s.records, rec)
	if hasDuration {
		s.durObs = append(s.durObs, localDurationObs{
			RootID: rec.RootID,
			Cell:   durCell,
			Bucket: durBucket,
		})
	}

	switch {
	case cls.CountsAsDefect:
		s.summary.WitnessDefects++
	case rec.Outcome != nil && rec.Outcome.RetryReason.IsOperationalRetry():
		s.summary.OperationalRetries++
	default:
		s.summary.CleanFirstGen++
	}
	switch source {
	case "events":
		s.summary.EventsRecords++
	case "memoria":
		s.summary.MemoriaRecords++
	case "runs":
		s.summary.RunRecords++
	}
}

type localOutcomeSpec struct {
	LabelSource          string
	WitnessRole          string
	RetryReason          RetryReason
	Attempts             int
	DurationMS           int64
	ActualDurationBucket int
	IsDefect             bool
	IsOpsRetry           bool
}

func (s *localExtractorState) buildRecord(
	rawRoot string,
	rawTask string,
	rawAuthor string,
	rawWitness string,
	brief rework.TaskBriefFeatures,
	outSpec localOutcomeSpec,
) (ExposureRecord, int, int, bool) {
	rootID := s.anonID("rt", rawRoot)
	taskID := s.anonID("tk", rawRoot+"\x00"+rawTask)
	authorID := s.anonID("au", rawAuthor)
	witnessID := s.anonID("wt", rawWitness)
	if witnessID == authorID {
		witnessID = s.anonID("wt", "indep:"+rawWitness)
	}

	xv2 := rework.ExtractV2(brief)
	featSlice := slices.Clone(xv2[:])

	pred := rework.PredictV2(brief)
	ctx12 := rework.StarterContext12(brief)
	if ctx12 < 0 || ctx12 >= startermemoria.ReworkRiskContexts {
		ctx12 = 0
	}
	propAction := pred.Action
	if propAction == "" {
		propAction = rework.ActionNormal
	}
	rawP := clampFloat(pred.RawProbability, probClampEps, 1.0-probClampEps)
	calP := clampFloat(pred.CalibratedProbability, probClampEps, 1.0-probClampEps)
	riskBPS := pred.RiskBPS
	if riskBPS > 10000 {
		riskBPS = 10000
	}

	attempts := outSpec.Attempts
	if attempts < 1 {
		attempts = 1
	}
	durMS := outSpec.DurationMS
	if durMS < 0 {
		durMS = 0
	}
	durBucket := outSpec.ActualDurationBucket
	if durBucket < 0 || durBucket >= startermemoria.DurationClasses {
		durBucket = durationBucketFromMS(durMS)
	}
	axisA, axisB := experience.Context(brief.ReadOnly, brief.OwnedPathCount, brief.UpstreamDeps)
	durCell := axisA*3 + axisB
	hasDuration := outSpec.DurationMS > 0

	reason := outSpec.RetryReason
	firstGen := true
	acceptedGen := 1
	indepRej := false
	indepApp := true
	defectObs := false
	reworkObs := false

	switch {
	case outSpec.IsDefect:
		if !reason.IsWitnessDefect() && reason != RetryNone {
			reason = RetryWitnessDissent
		}
		if reason == "" {
			reason = RetryWitnessDissent
		}
		firstGen = false
		acceptedGen = max(2, attempts)
		if attempts < 2 {
			attempts = 2
		}
		indepRej = true
		indepApp = false
		defectObs = true
		reworkObs = true
	case outSpec.IsOpsRetry:
		if !reason.IsOperationalRetry() {
			reason = RetryDaemonRestart
		}
		firstGen = false
		acceptedGen = max(2, attempts)
		if attempts < 2 {
			attempts = 2
		}
		indepRej = false
		indepApp = true
	default:
		reason = RetryNone
	}

	costTier := normalizeCostTier(brief.CostTier, brief.ReadOnly)
	if costTier == "" {
		costTier = "standard"
	}

	witnessRole := strings.ToLower(strings.TrimSpace(outSpec.WitnessRole))
	if witnessRole == "" {
		witnessRole = "verifier"
	}

	rec := ExposureRecord{
		RootID:       rootID,
		TaskID:       taskID,
		TaskAuthorID: authorID,
		CostTier:     costTier,
		ReadOnly:     brief.ReadOnly,
		Proposal: &ProposalStage{
			ProposalID:     s.anonID("pr", rawRoot+"\x00"+rawTask),
			Cogito:         CogitoReworkV2,
			ModelVersion:   "local-extract-v1",
			ProposedAction: propAction,
			Features:       featSlice,
			RawProbability: rawP,
			CalibratedProb: calP,
			RiskBPS:        riskBPS,
			ContextIndex:   ctx12,
			DurationBucket: 0,
			PreClaimOnly:   true,
		},
		Arbitration: &ArbitrationStage{
			ArbitrationID:    s.anonID("ar", rawRoot+"\x00"+rawTask),
			ArbitratedAction: propAction,
			GateBasis:        "fari_admitted",
			Permitted:        true,
		},
		Exposure: &ActualExposureStage{
			ExposureID:        s.anonID("ex", rawRoot+"\x00"+rawTask),
			AppliedAction:     propAction,
			AttemptCount:      attempts,
			DurationMS:        durMS,
			AppliedPrediction: true,
			ChecklistApplied:  propAction != rework.ActionNormal,
			EffortEscalated:   propAction == rework.ActionChecklistAndEffort,
		},
		Outcome: &IndependentOutcomeStage{
			OutcomeID:            s.anonID("ou", rawRoot+"\x00"+rawTask),
			WitnessID:            witnessID,
			WitnessRole:          witnessRole,
			LabelSource:          outSpec.LabelSource,
			RetryReason:          reason,
			FirstGenAccepted:     firstGen,
			AcceptedGeneration:   acceptedGen,
			IndependentApproved:  indepApp,
			IndependentRejected:  indepRej,
			DefectObserved:       defectObs,
			ReworkObserved:       reworkObs,
			ActualDurationBucket: durBucket,
		},
	}
	return rec, durCell, durBucket, hasDuration
}

// --- Source 1: runs/*.json ---

type localRunFile struct {
	Nodes       map[string]*localRunNode `json:"nodes"`
	RunID       string                   `json:"run_id"`
	Status      string                   `json:"status"`
	NexumGoalID string                   `json:"nexum_goal_id"`
	Pipeline    localRunPipeline         `json:"pipeline"`
	Layers      [][]string               `json:"layers"`
}

type localRunPipeline struct {
	Nodes []localRunPipelineNode `json:"nodes"`
}

type localRunPipelineNode struct {
	ID                 string               `json:"id"`
	DependsOn          []localRunDependency `json:"depends_on"`
	Agent              string               `json:"agent"`
	Goal               string               `json:"goal"`
	AcceptanceCriteria string               `json:"acceptance_criteria"`
	PermissionPolicy   string               `json:"permission_policy"`
	Swarm              bool                 `json:"swarm"`
}

type localRunDependency struct {
	Node string `json:"node"`
}

type localRunNodeInterval struct {
	StartedAt  string `json:"started_at"`
	FinishedAt string `json:"finished_at"`
	Status     string `json:"status"`
}

type localRunFinalized struct {
	Outcome string `json:"outcome"`
	Digest  string `json:"digest"`
}

type localRunNode struct {
	ID            string                 `json:"id"`
	Agent         string                 `json:"agent"`
	LeaseWorker   string                 `json:"lease_worker"`
	NexumSwarmID  string                 `json:"nexum_swarm_id"`
	NexumTaskID   string                 `json:"nexum_task_id"`
	Status        string                 `json:"status"`
	Outcome       string                 `json:"outcome"`
	StartedAt     string                 `json:"started_at"`
	FinishedAt    string                 `json:"finished_at"`
	Previous      []localRunNodeInterval `json:"previous"`
	WorkerReceipt *localRunFinalized     `json:"worker_receipt"`
	Finalized     *localRunFinalized     `json:"finalized"`
	Attempts      int                    `json:"attempts"`
	Swarm         bool                   `json:"swarm"`
}

func (s *localExtractorState) extractRunsDir() {
	files := s.listRegularJSONFiles("runs", ".json")
	for _, rel := range files {
		if filepath.Base(rel) == "index.json" {
			s.summary.FilesSkipped++
			continue
		}
		raw, ok := s.readRegularBytes(rel)
		if !ok {
			continue
		}
		var run localRunFile
		if err := json.Unmarshal(raw, &run); err != nil {
			s.summary.MalformedFiles++
			continue
		}
		if strings.TrimSpace(run.RunID) == "" || len(run.Nodes) == 0 {
			s.summary.FilesSkipped++
			continue
		}

		specByID := make(map[string]localRunPipelineNode, len(run.Pipeline.Nodes))
		upstream := make(map[string]int, len(run.Pipeline.Nodes))
		downstream := make(map[string]int, len(run.Pipeline.Nodes))
		for _, pn := range run.Pipeline.Nodes {
			specByID[pn.ID] = pn
			upstream[pn.ID] = len(pn.DependsOn)
			for _, dep := range pn.DependsOn {
				downstream[dep.Node]++
			}
		}
		dagDepth := make(map[string]int, len(run.Nodes))
		for layerIdx, layer := range run.Layers {
			for _, id := range layer {
				dagDepth[id] = layerIdx
			}
		}

		rawRoot := strings.TrimSpace(run.NexumGoalID)
		if rawRoot == "" {
			rawRoot = "run:" + run.RunID
		}
		nodeIDs := make([]string, 0, len(run.Nodes))
		for id := range run.Nodes {
			nodeIDs = append(nodeIDs, id)
		}
		slices.Sort(nodeIDs)

		for _, nodeID := range nodeIDs {
			node := run.Nodes[nodeID]
			if node == nil {
				continue
			}
			outcomeLower := strings.ToLower(strings.TrimSpace(node.Outcome))
			statusLower := strings.ToLower(strings.TrimSpace(node.Status))
			// Per engine/node_exec.go & engine/runner.go, agent verdicts exist only
			// when status == "completed" with outcome in {"accepted", "rejected"}.
			// Nodes ending in "failed" / "cancelled" reflect infra, rate-limit,
			// ledger, or sidecar failures and must never be labeled as defects.
			if statusLower != "completed" || (outcomeLower != "accepted" && outcomeLower != "rejected") {
				s.summary.IncompleteSkipped++
				continue
			}

			spec := specByID[nodeID]
			readOnly := spec.PermissionPolicy == "bounded_research" || isReadOnlyAgentName(firstNonEmpty(node.Agent, spec.Agent))
			costTier := "standard"
			if readOnly && !node.Swarm && !spec.Swarm {
				costTier = "trivial"
			} else if node.Swarm || spec.Swarm || upstream[nodeID]+downstream[nodeID] >= 3 {
				costTier = "complex"
			}
			ownedCount := 0
			if !readOnly {
				ownedCount = 1
				if node.Swarm || spec.Swarm {
					ownedCount = 2
				}
			}

			brief := rework.TaskBriefFeatures{
				Purpose:            scrubTextForFeatures(spec.Goal),
				AcceptanceCriteria: scrubTextForFeatures(spec.AcceptanceCriteria),
				CostTier:           costTier,
				RequiredAgent:      scrubTextForFeatures(firstNonEmpty(node.Agent, spec.Agent)),
				OwnedPathCount:     ownedCount,
				ReadPathCount:      1 + upstream[nodeID],
				UpstreamDeps:       upstream[nodeID],
				DownstreamDeps:     downstream[nodeID],
				DAGDepth:           dagDepth[nodeID],
				ReadOnly:           readOnly,
				CanRaiseEffort:     !readOnly,
			}

			outSpec := classifyRunNodeOutcome(node)
			rawTask := firstNonEmpty(node.NexumTaskID, run.RunID+":"+nodeID)
			rawAuthor := firstNonEmpty(node.LeaseWorker, node.Agent, "worker:"+nodeID)
			rawWitness := "verifier:" + firstNonEmpty(node.NexumSwarmID, run.RunID) + ":" + nodeID

			rec, durCell, durBucket, hasDur := s.buildRecord(rawRoot, rawTask, rawAuthor, rawWitness, brief, outSpec)
			s.admitRecord(rec, "runs", durCell, durBucket, hasDur)
		}
	}
}

func classifyRunNodeOutcome(node *localRunNode) localOutcomeSpec {
	attempts := node.Attempts
	if attempts < 1 {
		attempts = max(1, len(node.Previous)+1)
	}
	outcomeLower := strings.ToLower(strings.TrimSpace(node.Outcome))
	statusLower := strings.ToLower(strings.TrimSpace(node.Status))

	hadInfraRetry := attempts > 1
	for _, iv := range node.Previous {
		st := strings.ToLower(strings.TrimSpace(iv.Status))
		if st == "failed" || st == "cancelled" || st == "running" {
			hadInfraRetry = true
		}
	}

	var outSpec localOutcomeSpec
	outSpec.LabelSource = "local_run_state"
	outSpec.Attempts = attempts
	outSpec.DurationMS = elapsedRFC3339MS(node.StartedAt, node.FinishedAt)
	outSpec.ActualDurationBucket = durationBucketFromMS(outSpec.DurationMS)

	switch {
	case statusLower == "completed" && outcomeLower == "rejected":
		outSpec.IsDefect = true
		outSpec.RetryReason = RetryVerificationFailed
		if node.Finalized != nil && strings.ToLower(node.Finalized.Outcome) == "rejected" {
			outSpec.RetryReason = RetryWitnessDissent
		}
	case hadInfraRetry:
		outSpec.IsOpsRetry = true
		outSpec.RetryReason = RetryDaemonRestart
	default:
		outSpec.RetryReason = RetryNone
	}
	return outSpec
}

// --- Source 2: events/events.jsonl (local chain only; remote_events.jsonl skipped) ---

type localEventEnvelope struct {
	Schema    string             `json:"schema"`
	Author    json.RawMessage    `json:"author"`
	Record    *localEventRecord  `json:"record"`
	Signature json.RawMessage    `json:"signature"`
	Attrs     map[string]any     `json:"attrs"`
	Metrics   map[string]float64 `json:"metrics"`
	Component string             `json:"component"`
	Kind      string             `json:"kind"`
	Action    string             `json:"action"`
	Outcome   string             `json:"outcome"`
	Subject   string             `json:"subject_digest"`
	Origin    string             `json:"origin"`
	Seq       uint64             `json:"seq"`
	Count     int64              `json:"count"`
}

type localEventRecord struct {
	Attrs     map[string]any     `json:"attrs"`
	Metrics   map[string]float64 `json:"metrics"`
	Component string             `json:"component"`
	Kind      string             `json:"kind"`
	Action    string             `json:"action"`
	Outcome   string             `json:"outcome"`
	Subject   string             `json:"subject_digest"`
	Origin    string             `json:"origin"`
	Seq       uint64             `json:"seq"`
	Count     int64              `json:"count"`
}

func (s *localExtractorState) extractEventsDir() {
	// Never read remote_events.jsonl (untrusted linked-peer events per codevents/store.go).
	// Stream events/events.jsonl with a byte budget rather than failing if > MaxFileBytes.
	rel := filepath.Join("events", "events.jsonl")
	f, ok := s.openRegularFile(rel, false)
	if !ok {
		return
	}
	defer f.Close()

	limited := &io.LimitedReader{R: f, N: s.maxEventStreamBytes}
	s.scanEventJSONL(limited)
}

func (s *localExtractorState) scanEventJSONL(r *io.LimitedReader) {
	reader := bufio.NewReaderSize(r, 64*1024)
	var lineIdx int
	for {
		line, oversized, err := readBoundedLine(reader, s.maxJSONLLineBytes)
		if oversized {
			lineIdx++
			s.summary.OversizedLinesSkipped++
			s.summary.MalformedLines++
			if err == io.EOF {
				break
			}
			continue
		}
		trimmed := bytes.TrimSpace(line)
		budgetTruncated := errors.Is(err, io.EOF) && r.N == 0 && !bytes.HasSuffix(line, []byte("\n"))
		if len(trimmed) > 0 && !budgetTruncated {
			lineIdx++
			s.processEventLine(trimmed, lineIdx)
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				s.summary.MalformedLines++
			}
			break
		}
	}
}

func readBoundedLine(r *bufio.Reader, maxBytes int) ([]byte, bool, error) {
	var buf []byte
	oversized := false
	for {
		frag, err := r.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			if !oversized {
				if len(buf)+len(frag) > maxBytes {
					oversized = true
					buf = nil
				} else {
					buf = append(buf, frag...)
				}
			}
			continue
		}
		if !oversized {
			if len(buf)+len(frag) > maxBytes {
				oversized = true
				buf = nil
			} else {
				buf = append(buf, frag...)
			}
		}
		return buf, oversized, err
	}
}

func (s *localExtractorState) processEventLine(trimmed []byte, lineIdx int) {
	var env localEventEnvelope
	if err := json.Unmarshal(trimmed, &env); err != nil {
		s.summary.MalformedLines++
		return
	}

	var rec localEventRecord
	if env.Record != nil {
		rec = *env.Record
	} else {
		rec = localEventRecord{
			Attrs:     env.Attrs,
			Metrics:   env.Metrics,
			Component: env.Component,
			Kind:      env.Kind,
			Action:    env.Action,
			Outcome:   env.Outcome,
			Subject:   env.Subject,
			Origin:    env.Origin,
			Seq:       env.Seq,
			Count:     env.Count,
		}
	}
	if rec.Component == "" && rec.Kind == "" && rec.Action == "" && rec.Outcome == "" && len(rec.Attrs) == 0 && len(rec.Metrics) == 0 {
		s.summary.MalformedLines++
		return
	}

	labelSrcRaw := strings.ToLower(strings.TrimSpace(attrString(rec.Attrs, "label_source")))
	if isHindsightSourceString(labelSrcRaw) || attrBool(rec.Attrs, "hindsight_synthesized") || attrBool(rec.Attrs, "held_out_referenced") {
		s.summary.PolicySkipped++
		return
	}

	outcomeStr := strings.ToLower(strings.TrimSpace(firstNonEmpty(rec.Outcome, attrString(rec.Attrs, "outcome"))))
	retryStr := strings.ToLower(strings.TrimSpace(attrString(rec.Attrs, "retry_reason")))

	// Strictly allowlist local events carrying an explicit root, explicit task,
	// explicit accepted/rejected verdict outcome, and explicit non-author witness.
	// Telemetry heartbeats/pings (e.g. kind="telemetry", outcome="ok") are ignored
	// cleanly via IncompleteSkipped rather than invented as graded tasks.
	explicitRoot := firstNonEmpty(
		attrString(rec.Attrs, "root_id"),
		attrString(rec.Attrs, "swarm_id"),
		attrString(rec.Attrs, "goal_id"),
	)
	explicitTask := firstNonEmpty(
		attrString(rec.Attrs, "task_id"),
		attrString(rec.Attrs, "task_name"),
		attrString(rec.Attrs, "node_id"),
		attrString(rec.Attrs, "stage_id"),
	)
	rawWitness := firstNonEmpty(
		attrString(rec.Attrs, "witness_id"),
		attrString(rec.Attrs, "verifier_id"),
		attrString(rec.Attrs, "evaluator_id"),
	)
	if explicitRoot == "" || explicitTask == "" || rawWitness == "" ||
		(outcomeStr != "accepted" && outcomeStr != "rejected") {
		s.summary.IncompleteSkipped++
		return
	}

	envAuthor := decodeEnvelopeAuthor(env.Author)
	attrAuthor := firstNonEmpty(
		attrString(rec.Attrs, "task_author_id"),
		attrString(rec.Attrs, "author"),
		attrString(rec.Attrs, "worker_id"),
	)
	witnessRole := strings.ToLower(strings.TrimSpace(attrString(rec.Attrs, "witness_role")))
	if witnessRole != "" && witnessRole != "witness" && witnessRole != "verifier" && witnessRole != "independent_evaluator" {
		s.summary.SelfCertifiedSkipped++
		return
	}
	if (attrAuthor != "" && strings.EqualFold(rawWitness, attrAuthor)) ||
		(envAuthor != "" && strings.EqualFold(rawWitness, envAuthor)) {
		s.summary.SelfCertifiedSkipped++
		return
	}
	rawAuthor := firstNonEmpty(attrAuthor, envAuthor, "worker:"+explicitTask)

	costTier := firstNonEmpty(attrString(rec.Attrs, "cost_tier"), "standard")
	readOnly := attrBool(rec.Attrs, "read_only")
	ownedCount := max(0, attrInt(rec.Attrs, "owned_path_count", rec.Metrics))
	if ownedCount == 0 && !readOnly {
		if arr, ok := rec.Attrs["owned_paths"].([]any); ok {
			ownedCount = len(arr)
		} else if normalizeCostTier(costTier, readOnly) != "trivial" {
			ownedCount = 1
		}
	}
	readCount := max(0, attrInt(rec.Attrs, "read_path_count", rec.Metrics))
	upDeps := max(0, attrInt(rec.Attrs, "upstream_deps", rec.Metrics))
	downDeps := max(0, attrInt(rec.Attrs, "downstream_deps", rec.Metrics))
	dagDepth := max(0, attrInt(rec.Attrs, "dag_depth", rec.Metrics))
	priorRework := max(0, attrInt(rec.Attrs, "prior_rework_count", rec.Metrics))

	purposeHint := scrubTextForFeatures(firstNonEmpty(attrString(rec.Attrs, "category"), attrString(rec.Attrs, "task_kind")))
	if attrBool(rec.Attrs, "repair") || attrBool(rec.Attrs, "bugfix") {
		purposeHint = strings.TrimSpace(purposeHint + " fix repair")
	}
	criteriaHint := ""
	if attrBool(rec.Attrs, "has_criteria") || attrBool(rec.Attrs, "has_acceptance_criteria") || attrInt(rec.Attrs, "criteria_count", rec.Metrics) > 0 {
		criteriaHint = "go test -race verify sha256"
	}

	brief := rework.TaskBriefFeatures{
		Purpose:            purposeHint,
		AcceptanceCriteria: criteriaHint,
		CostTier:           normalizeCostTier(costTier, readOnly),
		RequiredAgent:      scrubTextForFeatures(attrString(rec.Attrs, "agent")),
		OwnedPathCount:     ownedCount,
		ReadPathCount:      readCount,
		UpstreamDeps:       upDeps,
		DownstreamDeps:     downDeps,
		DAGDepth:           dagDepth,
		PriorReworkCount:   priorRework,
		ReadOnly:           readOnly,
		CanRaiseEffort:     !readOnly,
	}

	outSpec := classifyEventOutcome(outcomeStr, retryStr, rec.Attrs, rec.Metrics)
	outSpec.WitnessRole = witnessRole
	recOut, durCell, durBucket, hasDur := s.buildRecord(explicitRoot, explicitTask, rawAuthor, rawWitness, brief, outSpec)
	s.admitRecord(recOut, "events", durCell, durBucket, hasDur)
}

func decodeEnvelopeAuthor(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	var asStr string
	if json.Unmarshal(trimmed, &asStr) == nil {
		return strings.TrimSpace(asStr)
	}
	var compact bytes.Buffer
	if json.Compact(&compact, trimmed) == nil {
		sum := sha256.Sum256(compact.Bytes())
		return "pub:" + hex.EncodeToString(sum[:16])
	}
	sum := sha256.Sum256(trimmed)
	return "pub:" + hex.EncodeToString(sum[:16])
}

func classifyEventOutcome(outcomeStr, retryStr string, attrs map[string]any, metrics map[string]float64) localOutcomeSpec {
	durMS := int64(metrics["duration_ms"])
	if durMS <= 0 {
		durMS = int64(metrics["elapsed_ms"])
	}
	if durMS <= 0 && metrics["duration_sec"] > 0 {
		durMS = int64(metrics["duration_sec"] * 1000.0)
	}
	attempts := max(1, attrInt(attrs, "attempt_count", metrics))

	spec := localOutcomeSpec{
		LabelSource:          "local_events_telemetry",
		Attempts:             attempts,
		DurationMS:           durMS,
		ActualDurationBucket: durationBucketFromMS(durMS),
	}

	if outcomeStr == "rejected" {
		spec.IsDefect = true
		spec.RetryReason = RetryWitnessDissent
		if mappedDefect, ok := mapWitnessDefectToken(retryStr); ok {
			spec.RetryReason = mappedDefect
		} else if r := RetryReason(retryStr); r.Valid() && r.IsWitnessDefect() {
			spec.RetryReason = r
		}
		return spec
	}

	// Accepted verdict: check whether operational recovery or witness-defect rework occurred earlier.
	if r := RetryReason(retryStr); r.Valid() && r != RetryNone {
		if r.IsOperationalRetry() {
			spec.IsOpsRetry = true
			spec.RetryReason = r
			return spec
		}
		if r.IsWitnessDefect() {
			spec.IsDefect = true
			spec.RetryReason = r
			return spec
		}
	}
	if mappedOps, ok := mapOperationalRetryToken(retryStr); ok {
		spec.IsOpsRetry = true
		spec.RetryReason = mappedOps
		return spec
	}
	if attrBool(attrs, "independent_rejected") || attrBool(attrs, "defect") || attrBool(attrs, "rework") ||
		metrics["rework"] > 0 || metrics["code_reworks"] > 0 || metrics["witness_defects"] > 0 {
		spec.IsDefect = true
		spec.RetryReason = RetryWitnessDissent
		return spec
	}
	if metrics["infra_retries"] > 0 || attempts > 1 {
		spec.IsOpsRetry = true
		spec.RetryReason = RetryDaemonRestart
		return spec
	}

	spec.RetryReason = RetryNone
	return spec
}

// --- Source 3: memoria/task-elapsed-v1/*.json ---

type localMemoriaEvent struct {
	A       int `json:"A"`
	B       int `json:"B"`
	Outcome int `json:"Outcome"`
}

type localMemoriaBatch struct {
	ID     string                `json:"ID"`
	Events [12]localMemoriaEvent `json:"Events"`
}

type localMemoriaLedger struct {
	Version string              `json:"Version"`
	Seen    map[string]string   `json:"Seen"`
	Tail    []localMemoriaEvent `json:"Tail"`
	Pending []localMemoriaBatch `json:"Pending"`
}

type localMemoriaSnapshot struct {
	Schema string `json:"schema"`
	Group  string `json:"group"`
	Counts []int  `json:"counts"`
}

type localTrialOutcome struct {
	RepairLane      string `json:"RepairLane"`
	Completed       bool   `json:"Completed"`
	Tasks           int    `json:"Tasks"`
	Accepted        int    `json:"Accepted"`
	FirstPass       int    `json:"FirstPass"`
	InfraRetries    int    `json:"InfraRetries"`
	CodeReworks     int    `json:"CodeReworks"`
	Reworked        int    `json:"Reworked"`
	Reworks         int    `json:"Reworks"`
	Evaluated       int    `json:"Evaluated"`
	EffortRequested int    `json:"EffortRequested"`
}

type localTrialEnrollment struct {
	Key     string                       `json:"Key"`
	Arm     string                       `json:"Arm"`
	Samples int                          `json:"Samples"`
	Members map[string]localTrialOutcome `json:"Members"`
}

func (s *localExtractorState) extractMemoriaDir() {
	memDir := filepath.Join("memoria", experience.Room)
	memRoomDir := filepath.Join(memDir, experience.Room)
	for _, dir := range []string{memDir, memRoomDir} {
		files := s.listRegularJSONFiles(dir, ".json")
		for _, rel := range files {
			base := filepath.Base(rel)
			raw, ok := s.readRegularBytes(rel)
			if !ok {
				continue
			}
			switch base {
			case "memoria-start-v1.json":
				s.extractMemoriaTrialBytes(raw)
			case "ledger.json":
				s.memoriaCache[rel] = raw
				s.extractMemoriaLedgerBytes(raw)
			default:
				if !isHexDigest64(strings.TrimSuffix(base, ".json")) {
					s.summary.FilesSkipped++
					continue
				}
				var snap localMemoriaSnapshot
				if err := json.Unmarshal(raw, &snap); err != nil {
					s.summary.MalformedFiles++
					continue
				}
				if snap.Group != experience.Room || len(snap.Counts) != startermemoria.DurationContexts*startermemoria.DurationClasses {
					s.summary.MalformedFiles++
					continue
				}
				s.memoriaCache[rel] = raw
			}
		}
	}
}

// extractMemoriaTrialBytes validates memoria-start-v1.json without emitting
// ExposureRecords. CodeReworks and InfraRetries in trial outcomes count retries,
// not individual tasks, and Arm is randomized rather than structural complexity.
func (s *localExtractorState) extractMemoriaTrialBytes(raw []byte) {
	var rows []localTrialEnrollment
	if err := json.Unmarshal(raw, &rows); err != nil {
		s.summary.MalformedFiles++
	}
}

// extractMemoriaLedgerBytes validates memoria/task-elapsed-v1/ledger.json structure.
// Per experience.Store, ledger.Seen maps sha256(swarmID) -> sha256(events) deduplication
// digests and Tail/Pending record duration-only triples conditional on acceptance with no
// rework/defect labels, so neither emits ExposureRecords (duration counts are ingested
// directly via accumulateMemoriaDurationCounts for Starter Memoria).
func (s *localExtractorState) extractMemoriaLedgerBytes(raw []byte) {
	var led localMemoriaLedger
	if err := json.Unmarshal(raw, &led); err != nil {
		s.summary.MalformedFiles++
		return
	}
	for _, ev := range led.Tail {
		if !validMemoriaEvent(ev) {
			s.summary.MalformedLines++
		}
	}
	for _, batch := range led.Pending {
		for _, ev := range batch.Events {
			if !validMemoriaEvent(ev) {
				s.summary.MalformedLines++
			}
		}
	}
}

func accumulateMemoriaSlice(counts *StarterCountTables, evs []localMemoriaEvent) {
	for _, ev := range evs {
		if validMemoriaEvent(ev) {
			cell := ev.A*3 + ev.B
			counts.Duration[cell][ev.Outcome] += 1.0
		}
	}
}

func (s *localExtractorState) accumulateMemoriaDurationCounts(counts *StarterCountTables) {
	memDir := filepath.Join("memoria", experience.Room)
	memRoomDir := filepath.Join(memDir, experience.Room)

	var currentVer string
	if curBytes, curOK := s.readMemoriaActiveBytes(filepath.Join(memRoomDir, "current")); curOK {
		cur := strings.TrimSpace(string(curBytes))
		if isHexDigest64(cur) {
			currentVer = cur
		}
	}

	ledBytes, ok := s.readMemoriaActiveBytes(filepath.Join(memDir, "ledger.json"))
	var led localMemoriaLedger
	var version string
	ledLoaded := ok && json.Unmarshal(ledBytes, &led) == nil
	if ledLoaded {
		version = led.Version
		accumulateMemoriaSlice(counts, led.Tail)
		// If currentVer already advanced beyond led.Version before ledger.Pending was cleared,
		// currentVer already includes Pending batches; otherwise add Pending batches now.
		if isHexDigest64(currentVer) && currentVer != led.Version {
			version = currentVer
		} else {
			for _, batch := range led.Pending {
				accumulateMemoriaSlice(counts, batch.Events[:])
			}
		}
	}

	if !isHexDigest64(version) && isHexDigest64(currentVer) {
		version = currentVer
	}
	if !ledLoaded && !isHexDigest64(version) {
		for _, rel := range s.listVerifiedJSONFiles(memRoomDir, ".json", false) {
			base := strings.TrimSuffix(filepath.Base(rel), ".json")
			if isHexDigest64(base) {
				version = base
				break
			}
		}
	}
	if isHexDigest64(version) {
		snapBytes, snapOK := s.readMemoriaActiveBytes(filepath.Join(memRoomDir, version+".json"))
		if !snapOK {
			snapBytes, snapOK = s.readMemoriaActiveBytes(filepath.Join(memDir, version+".json"))
		}
		var snap localMemoriaSnapshot
		if snapOK && json.Unmarshal(snapBytes, &snap) == nil &&
			snap.Group == experience.Room &&
			len(snap.Counts) == startermemoria.DurationContexts*startermemoria.DurationClasses {
			for cell := 0; cell < startermemoria.DurationContexts; cell++ {
				for out := 0; out < startermemoria.DurationClasses; out++ {
					v := snap.Counts[cell*3+out]
					if v > 0 {
						counts.Duration[cell][out] += float64(v)
					}
				}
			}
		}
	}
}

func validMemoriaEvent(ev localMemoriaEvent) bool {
	return ev.A >= 0 && ev.A < 3 && ev.B >= 0 && ev.B < 3 && ev.Outcome >= 0 && ev.Outcome < 3
}

func isHexDigest64(s string) bool {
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

// --- Sanitization and pure-Go feature helpers ---

// scrubTextForFeatures drops any tokens resembling filesystem paths, emails,
// swarm IDs, or prompt markers before transient keyword scoring in ExtractV2.
// No raw input text ever persists into the returned ExposureRecord.
func scrubTextForFeatures(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	if len(trimmed) > rework.MaxBriefBytes {
		trimmed = trimmed[:rework.MaxBriefBytes]
	}
	fields := strings.Fields(trimmed)
	kept := make([]string, 0, len(fields))
	for _, tok := range fields {
		lower := strings.ToLower(tok)
		if strings.Contains(tok, "/") || strings.Contains(tok, `\`) ||
			strings.Contains(tok, "@") || strings.Contains(lower, "swm-") ||
			strings.HasPrefix(lower, "prompt:") || strings.HasPrefix(lower, "transcript:") {
			continue
		}
		kept = append(kept, tok)
	}
	return strings.Join(kept, " ")
}

func normalizeCostTier(tier string, readOnly bool) string {
	switch strings.ToLower(strings.TrimSpace(tier)) {
	case "trivial", "standard", "complex", "critical":
		return strings.ToLower(strings.TrimSpace(tier))
	default:
		if readOnly {
			return "trivial"
		}
		return "standard"
	}
}

func isReadOnlyAgentName(agent string) bool {
	lower := strings.ToLower(strings.TrimSpace(agent))
	return strings.Contains(lower, "scout") || strings.Contains(lower, "verifier") || strings.Contains(lower, "auditor")
}

func mapOperationalRetryToken(tok string) (RetryReason, bool) {
	switch strings.ToLower(strings.TrimSpace(tok)) {
	case string(RetryInfraLeaseExpiry), "lease_expiry":
		return RetryInfraLeaseExpiry, true
	case string(RetryWorkerCrash), "crash":
		return RetryWorkerCrash, true
	case string(RetryDaemonRestart), "restart", "infra_retry":
		return RetryDaemonRestart, true
	case string(RetryQuotaPreemption), "quota", "preempted", "rate_limit":
		return RetryQuotaPreemption, true
	case string(RetryWitnessReplacement):
		return RetryWitnessReplacement, true
	case string(RetryCancellation), "cancelled", "canceled":
		return RetryCancellation, true
	case string(RetryNetworkTimeout), "timeout", "timed_out":
		return RetryNetworkTimeout, true
	default:
		return "", false
	}
}

func mapWitnessDefectToken(tok string) (RetryReason, bool) {
	switch strings.ToLower(strings.TrimSpace(tok)) {
	case string(RetryWitnessDissent), "dissent", "rejected", "rework":
		return RetryWitnessDissent, true
	case string(RetryWitnessIncomplete), "incomplete":
		return RetryWitnessIncomplete, true
	case string(RetryEvidenceDefect), "defect", "evidence_gap":
		return RetryEvidenceDefect, true
	case string(RetryVerificationFailed), "failed", "verification_fail":
		return RetryVerificationFailed, true
	default:
		return "", false
	}
}

func durationBucketFromMS(ms int64) int {
	if ms < 0 {
		ms = 0
	}
	bucket, err := experience.DurationClass(time.Duration(ms) * time.Millisecond)
	if err != nil {
		return 0
	}
	return bucket
}

func durContextFromExposure(r ExposureRecord) int {
	if r.Proposal != nil && r.Proposal.Cogito == CogitoDuration &&
		r.Proposal.ContextIndex >= 0 && r.Proposal.ContextIndex < startermemoria.DurationContexts {
		return r.Proposal.ContextIndex
	}
	owned := 0
	upstream := 0
	if !r.ReadOnly {
		if r.Proposal != nil && len(r.Proposal.Features) >= 4 && r.Proposal.Features[3] > 0 {
			owned = max(1, int(math.Round(r.Proposal.Features[3]*6.0)))
		}
		if owned == 0 && (r.CostTier == "complex" || r.CostTier == "critical") {
			owned = 1
		}
	}
	if r.Proposal != nil && len(r.Proposal.Features) >= 6 && r.Proposal.Features[5] > 0 {
		upstream = int(math.Round(r.Proposal.Features[5] * 8.0))
	}
	axisA, axisB := experience.Context(r.ReadOnly, owned, upstream)
	return axisA*3 + axisB
}

func elapsedRFC3339MS(startStr, endStr string) int64 {
	if startStr == "" || endStr == "" {
		return 0
	}
	t0, ok0 := parseRFC3339Nano(startStr)
	t1, ok1 := parseRFC3339Nano(endStr)
	if !ok0 || !ok1 || t1.Before(t0) {
		return 0
	}
	return t1.Sub(t0).Milliseconds()
}

func parseRFC3339Nano(s string) (time.Time, bool) {
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t, true
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t, true
	}
	return time.Time{}, false
}

func attrString(attrs map[string]any, key string) string {
	if attrs == nil {
		return ""
	}
	v, ok := attrs[key]
	if !ok || v == nil {
		return ""
	}
	switch x := v.(type) {
	case string:
		return x
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64)
	case bool:
		return strconv.FormatBool(x)
	default:
		return ""
	}
}

func attrBool(attrs map[string]any, key string) bool {
	if attrs == nil {
		return false
	}
	v, ok := attrs[key]
	if !ok || v == nil {
		return false
	}
	switch x := v.(type) {
	case bool:
		return x
	case string:
		b, err := strconv.ParseBool(strings.TrimSpace(x))
		return err == nil && b
	case float64:
		return x != 0 && !math.IsNaN(x) && !math.IsInf(x, 0)
	default:
		return false
	}
}

func attrInt(attrs map[string]any, key string, metrics map[string]float64) int {
	if attrs != nil {
		if v, ok := attrs[key]; ok && v != nil {
			switch x := v.(type) {
			case float64:
				if !isInvalidFloat(x) {
					return int(x)
				}
			case string:
				if n, err := strconv.Atoi(strings.TrimSpace(x)); err == nil {
					return n
				}
			}
		}
	}
	if metrics != nil {
		if v, ok := metrics[key]; ok && !isInvalidFloat(v) {
			return int(v)
		}
	}
	return 0
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}
