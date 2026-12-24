// Package difficultytrain trains the difficulty model. It reads SQLite history, so
// it stays apart from package training, which the replay tools import without a
// database.
package difficultytrain

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/difficulty"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/training"
)

const (
	// DefaultDifficultyTrainSeed fixes deterministic weight initialization and shuffling.
	DefaultDifficultyTrainSeed uint64 = 0x646966665f7631 // "diff_v1"

	// DefaultDifficultyTrainEpochs sets the default pure-Go Adam training horizon.
	DefaultDifficultyTrainEpochs = 140

	defaultDifficultyLR      = 0.012
	defaultDifficultyL2      = 1e-4
	defaultDifficultyBatchSz = 48
	maxTelemetryFileBytes    = 16 << 20
)

// DifficultySample represents one labeled task observation ready for MLP training.
type DifficultySample struct {
	Features              difficulty.Features `json:"features"`
	DifficultyScore       float64             `json:"difficulty_score"`
	Tier                  string              `json:"tier"`
	PredictedCompileHeavy bool                `json:"predicted_compile_heavy"`
	DurationBucket        string              `json:"duration_bucket"`
	SplitCandidate        bool                `json:"split_candidate"`
	Source                string              `json:"source,omitempty"`
}

// DifficultyTrainConfig parameterizes deterministic pure-Go training.
type DifficultyTrainConfig struct {
	Seed         uint64
	Epochs       int
	LearningRate float64
	L2Reg        float64
	BatchSize    int
}

// TrainReport summarizes dataset counts, optimization loss, held-out/eval
// accuracy metrics, and the resulting SHA-256 digest of difficulty_v1.f32.
type TrainReport struct {
	Samples              int     `json:"samples"`
	TrainSamples         int     `json:"train_samples"`
	EvalSamples          int     `json:"eval_samples"`
	Epochs               int     `json:"epochs"`
	Seed                 uint64  `json:"seed"`
	FinalLoss            float64 `json:"final_loss"`
	TierAccuracy         float64 `json:"tier_accuracy"`
	CompileHeavyAccuracy float64 `json:"compile_heavy_accuracy"`
	DurationAccuracy     float64 `json:"duration_accuracy"`
	SplitAccuracy        float64 `json:"split_accuracy"`
	SplitPrecision       float64 `json:"split_precision"`
	SplitRecall          float64 `json:"split_recall"`
	ScoreMAE             float64 `json:"score_mae"`
	ModelSHA256          string  `json:"model_sha256"`
	ArtifactBytes        int     `json:"artifact_bytes"`
}

type splitMix64 struct{ state uint64 }

func newSplitMix64(seed uint64) *splitMix64 {
	if seed == 0 {
		seed = DefaultDifficultyTrainSeed
	}
	return &splitMix64{state: seed}
}

func (r *splitMix64) nextU64() uint64 {
	r.state += 0x9e3779b97f4a7c15
	z := r.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func (r *splitMix64) f64() float64 {
	return float64(r.nextU64()>>11) * (1.0 / (1 << 53))
}

func (r *splitMix64) normal() float64 {
	u1 := r.f64()
	if u1 < 1e-12 {
		u1 = 1e-12
	}
	u2 := r.f64()
	return math.Sqrt(-2*math.Log(u1)) * math.Cos(2*math.Pi*u2)
}

func (r *splitMix64) intn(n int) int { return int(r.nextU64() % uint64(n)) }

func (r *splitMix64) shuffle(n int) []int {
	idx := make([]int, n)
	for i := range idx {
		idx[i] = i
	}
	for i := n - 1; i > 0; i-- {
		j := r.intn(i + 1)
		idx[i], idx[j] = idx[j], idx[i]
	}
	return idx
}

func (s DifficultySample) withPolicyAlignedLabels() DifficultySample {
	score := clampScore100(s.DifficultyScore)
	heavy := !s.Features.ReadOnly && s.PredictedCompileHeavy
	split := !s.Features.ReadOnly && s.SplitCandidate && s.Features.OwnedPathsCount >= 2
	if !s.Features.ReadOnly && score >= 70 && s.Features.OwnedPathsCount >= 4 {
		split = true
	}
	tier := difficultyTierFromScore(score)
	dur := s.DurationBucket
	if dur == "" {
		dur = difficultyDurationFromFeatures(score, heavy, s.Features.ReadOnly)
	}
	if s.Features.ReadOnly && dur == difficulty.DurationHeavy {
		dur = difficulty.DurationMed
	}
	s.DifficultyScore = score
	s.Tier = tier
	s.PredictedCompileHeavy = heavy
	s.DurationBucket = dur
	s.SplitCandidate = split
	return s
}

func difficultyTierFromScore(score float64) string {
	r := math.Round(score)
	switch {
	case r >= 85:
		return difficulty.TierCritical
	case r >= 70:
		return difficulty.TierComplex
	case r >= 25:
		return difficulty.TierStandard
	default:
		return difficulty.TierTrivial
	}
}

func difficultyDurationFromFeatures(score float64, heavy, readOnly bool) string {
	if readOnly {
		if score >= 70 {
			return difficulty.DurationMed
		}
		return difficulty.DurationFast
	}
	if heavy || score >= 75 {
		return difficulty.DurationHeavy
	}
	if score >= 35 {
		return difficulty.DurationMed
	}
	return difficulty.DurationFast
}

func clampScore100(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, -1) || v < 0 {
		return 0
	}
	if math.IsInf(v, 1) || v > 100 {
		return 100
	}
	return v
}

// DefaultDifficultyBootstrapSamples returns a deterministic, stratified pure-Go
// prior dataset covering all four difficulty tiers, compile-heavy indicators,
// read-only safety invariants, graph bottlenecks, historical priors, and split candidates.
func DefaultDifficultyBootstrapSamples() []DifficultySample {
	rng := newSplitMix64(0x626f6f7473747261) // "bootstra"
	out := make([]DifficultySample, 0, 720)

	addSample := func(f difficulty.Features, noise float64) {
		f.RepoReworkRate = math.Max(0, math.Min(1, f.RepoReworkRate))
		f.PathChurnRate = math.Max(0, math.Min(1, f.PathChurnRate))
		f.RepoMedianCompileMS = math.Max(0, f.RepoMedianCompileMS)

		score := computeSyntheticDifficultyScore(f) + noise
		score = clampScore100(score)
		compileHeavy := !f.ReadOnly && (f.TouchesGoFiles || f.TouchesFariFiles || f.TouchesGoModOrCI ||
			f.TouchesTests || f.RepoMedianCompileMS >= 22000)

		split := !f.ReadOnly && ((score >= 70 && f.OwnedPathsCount >= 4) ||
			(f.OwnedPathsCount >= 5 && f.DistinctSubreposCount >= 3 && (f.IsArticulationPoint || f.DepFanOut >= 3 || f.EstimatedLOCBucket >= 2)) ||
			(f.OwnedPathsCount >= 2 && f.DistinctSubreposCount >= 2 && f.IsArticulationPoint && score >= 72))

		dur := difficulty.DurationFast
		if f.ReadOnly {
			if score >= 70 {
				dur = difficulty.DurationMed
			}
		} else if compileHeavy || score >= 72 {
			dur = difficulty.DurationHeavy
		} else if score >= 35 {
			dur = difficulty.DurationMed
		}

		out = append(out, DifficultySample{
			Features:              f,
			DifficultyScore:       score,
			Tier:                  difficultyTierFromScore(score),
			PredictedCompileHeavy: compileHeavy,
			DurationBucket:        dur,
			SplitCandidate:        split,
			Source:                "bootstrap",
		})
	}

	// 1. Trivial read-only & tiny doc tasks (~150 samples).
	for i := 0; i < 150; i++ {
		ro := i%5 != 0
		owned := 0
		if !ro || i%3 == 0 {
			owned = 1 + i%2
		}
		f := difficulty.Features{
			OwnedPathsCount:       owned,
			DistinctSubreposCount: 1,
			EstimatedLOCBucket:    i % 2,
			TouchesGoFiles:        false,
			TouchesFariFiles:      false,
			TouchesTests:          false,
			TouchesGoModOrCI:      false,
			ReadOnly:              ro,
			DepFanIn:              i % 2,
			DepFanOut:             0,
			IsArticulationPoint:   false,
			GraphDepth:            i % 2,
			DDPPrior:              -float64(i % 2),
			RepoMedianCompileMS:   float64((i % 5) * 1500),
			RepoReworkRate:        float64(i%4) * 0.02,
			PathChurnRate:         float64(i%5) * 0.03,
			WitnessCount:          1,
		}
		addSample(f, (rng.f64()-0.5)*3.0)
	}

	// 2. Read-only multi-file/multi-repo audits across heavy topologies (~120 samples).
	// Read-only invariant MUST hold even when touching Go/Fari paths or high fanout!
	for i := 0; i < 120; i++ {
		f := difficulty.Features{
			OwnedPathsCount:       2 + i%7,
			DistinctSubreposCount: 1 + i%5,
			EstimatedLOCBucket:    1 + i%3,
			TouchesGoFiles:        i%2 == 0,
			TouchesFariFiles:      i%3 == 0,
			TouchesTests:          i%4 == 0,
			TouchesGoModOrCI:      i%5 == 0,
			ReadOnly:              true,
			DepFanIn:              1 + i%4,
			DepFanOut:             1 + i%5,
			IsArticulationPoint:   i%4 == 0,
			GraphDepth:            1 + i%4,
			DDPPrior:              float64((i%3)-1) * 0.5,
			RepoMedianCompileMS:   float64(15000 + (i%6)*8000),
			RepoReworkRate:        0.05 + float64(i%4)*0.04,
			PathChurnRate:         0.08 + float64(i%5)*0.05,
			PeerDirtyOverlapCount: i % 2,
			WitnessCount:          1 + i%2,
		}
		addSample(f, (rng.f64()-0.5)*3.0)
	}

	// 3. Standard single/medium Go & Fari implementation tasks (~210 samples).
	// Explicitly includes 3-file / 3-dir simple Go edits with clean priors so they remain standard (<70).
	for i := 0; i < 210; i++ {
		goF := i%7 != 0
		fariF := i%4 == 0
		testF := i%3 == 0
		ciF := i%11 == 0
		owned := 1 + i%3
		subrepos := 1 + i%3
		if i%5 == 0 && owned == 3 {
			subrepos = 3
		}
		f := difficulty.Features{
			OwnedPathsCount:       owned,
			DistinctSubreposCount: subrepos,
			EstimatedLOCBucket:    1 + i%2,
			TouchesGoFiles:        goF,
			TouchesFariFiles:      fariF,
			TouchesTests:          testF,
			TouchesGoModOrCI:      ciF,
			ReadOnly:              false,
			DepFanIn:              i % 3,
			DepFanOut:             i % 3,
			IsArticulationPoint:   false,
			GraphDepth:            1 + i%2,
			DDPPrior:              0,
			RepoMedianCompileMS:   float64(8000 + (i%5)*6000),
			RepoReworkRate:        0.05 + float64(i%3)*0.05,
			PathChurnRate:         0.10 + float64(i%4)*0.05,
			PeerDirtyOverlapCount: i % 2,
			WitnessCount:          1 + i%2,
		}
		addSample(f, (rng.f64()-0.5)*2.5)
	}

	// 4. Complex multi-package, high-churn, or articulation-point tasks (~140 samples).
	for i := 0; i < 140; i++ {
		owned := 3 + i%4
		if i%3 != 0 {
			owned = 4 + i%3
		}
		f := difficulty.Features{
			OwnedPathsCount:       owned,
			DistinctSubreposCount: 2 + i%3,
			EstimatedLOCBucket:    2 + i%2,
			TouchesGoFiles:        true,
			TouchesFariFiles:      i%2 == 0,
			TouchesTests:          true,
			TouchesGoModOrCI:      i%4 == 0,
			ReadOnly:              false,
			DepFanIn:              2 + i%3,
			DepFanOut:             2 + i%4,
			IsArticulationPoint:   i%2 == 0,
			GraphDepth:            2 + i%3,
			DDPPrior:              0.5 + float64(i%3)*0.5,
			RepoMedianCompileMS:   float64(28000 + (i%5)*12000),
			RepoReworkRate:        0.22 + float64(i%5)*0.08,
			PathChurnRate:         0.30 + float64(i%5)*0.08,
			PeerDirtyOverlapCount: 1 + i%3,
			WitnessCount:          1 + i%2,
		}
		addSample(f, (rng.f64()-0.5)*2.5)
	}

	// 5. Critical cross-cutting, high-risk, split-worthy tasks (~120 samples).
	for i := 0; i < 120; i++ {
		f := difficulty.Features{
			OwnedPathsCount:       5 + i%6,
			DistinctSubreposCount: 3 + i%4,
			EstimatedLOCBucket:    3 + i%2,
			TouchesGoFiles:        true,
			TouchesFariFiles:      i%2 == 0,
			TouchesTests:          true,
			TouchesGoModOrCI:      i%3 != 0,
			ReadOnly:              false,
			DepFanIn:              3 + i%5,
			DepFanOut:             4 + i%5,
			IsArticulationPoint:   true,
			GraphDepth:            3 + i%4,
			DDPPrior:              1.0 + float64(i%2),
			RepoMedianCompileMS:   float64(55000 + (i%5)*15000),
			RepoReworkRate:        0.40 + float64(i%6)*0.09,
			PathChurnRate:         0.50 + float64(i%5)*0.09,
			PeerDirtyOverlapCount: 2 + i%4,
			WitnessCount:          2 + i%3,
		}
		addSample(f, (rng.f64()-0.5)*2.0)
	}

	return out
}

func computeSyntheticDifficultyScore(f difficulty.Features) float64 {
	if f.ReadOnly {
		s := 10.0
		s += float64(min(f.OwnedPathsCount, 8)) * 1.6
		s += float64(min(f.DistinctSubreposCount, 5)) * 2.5
		s += float64(min(f.EstimatedLOCBucket, 4)) * 1.5
		s += float64(min(f.DepFanIn+f.DepFanOut, 10)) * 1.2
		if f.IsArticulationPoint {
			s += 6.0
		}
		s += math.Max(-4, math.Min(6, f.DDPPrior*3.0))
		return clampScore100(s)
	}

	s := 11.0
	if !f.TouchesGoFiles && !f.TouchesFariFiles && !f.TouchesTests && !f.TouchesGoModOrCI &&
		f.OwnedPathsCount <= 2 && f.DistinctSubreposCount <= 1 && f.EstimatedLOCBucket <= 1 &&
		!f.IsArticulationPoint && f.DepFanOut == 0 && f.DDPPrior <= 0 {
		s += float64(f.OwnedPathsCount) * 3.0
		return clampScore100(s)
	}

	s += 18.0 // base mutating code work
	if f.TouchesGoFiles {
		s += 9.0
	}
	if f.TouchesFariFiles {
		s += 7.0
	}
	if f.TouchesTests {
		s += 5.0
	}
	if f.TouchesGoModOrCI {
		s += 8.0
	}
	s += float64(min(f.OwnedPathsCount, 10)) * 2.4
	s += float64(min(f.DistinctSubreposCount, 6)) * 2.6
	s += float64(min(f.EstimatedLOCBucket, 4)) * 2.8
	s += float64(min(f.DepFanIn, 8)) * 1.1
	s += float64(min(f.DepFanOut, 8)) * 1.6
	if f.IsArticulationPoint {
		s += 8.0
	}
	s += float64(min(f.GraphDepth, 6)) * 1.3
	s += math.Max(-6, math.Min(8, f.DDPPrior*4.0))
	s += math.Min(6.0, math.Max(0, f.RepoMedianCompileMS/20000.0))
	s += math.Min(10.0, math.Max(0, f.RepoReworkRate*12.0))
	s += math.Min(7.0, math.Max(0, f.PathChurnRate*9.0))
	s += float64(min(f.PeerDirtyOverlapCount, 6)) * 1.8
	s += float64(min(max(0, f.WitnessCount-1), 3)) * 2.0
	return clampScore100(s)
}

type jsonObservationRecord struct {
	Features *difficulty.Features `json:"features"`

	// Direct flat feature aliases when nested features are omitted.
	OwnedPathsCount       *int     `json:"owned_paths_count"`
	OwnedPaths            []string `json:"owned_paths"`
	DistinctSubreposCount *int     `json:"distinct_subrepos_count"`
	EstimatedLOCBucket    *int     `json:"estimated_loc_bucket"`
	TouchesGoFiles        *bool    `json:"touches_go_files"`
	TouchesFariFiles      *bool    `json:"touches_fari_files"`
	TouchesTests          *bool    `json:"touches_tests"`
	TouchesGoModOrCI      *bool    `json:"touches_gomod_or_ci"`
	ReadOnly              *bool    `json:"read_only"`
	DepFanIn              *int     `json:"dep_fan_in"`
	DepFanOut             *int     `json:"dep_fan_out"`
	IsArticulationPoint   *bool    `json:"is_articulation_point"`
	GraphDepth            *int     `json:"graph_depth"`
	DDPPrior              *float64 `json:"ddp_prior"`
	GraphDifficultyPrior  *float64 `json:"graph_difficulty_prior"`
	RepoMedianCompileMS   *float64 `json:"repo_median_compile_ms"`
	RepoReworkRate        *float64 `json:"repo_rework_rate"`
	PathChurnRate         *float64 `json:"path_churn_rate"`
	PeerDirtyOverlapCount *int     `json:"peer_dirty_overlap_count"`
	WitnessCount          *int     `json:"witness_count"`

	// Settled task outcomes from routing-observations-v1.json and telemetry exports.
	State           string   `json:"state"`
	Reported        *bool    `json:"reported"`
	Turns           int      `json:"turns"`
	Rework          int      `json:"rework"`
	Dissent         bool     `json:"dissent"`
	WitnessDissents int      `json:"witness_dissents"`
	CompileMS       *int64   `json:"compile_ms"`
	WorkMS          *int64   `json:"work_ms"`
	DurationMS      *int64   `json:"duration_ms"`
	PeakRSSMB       *float64 `json:"peak_rss_mb"`

	// Optional explicit target overrides.
	DifficultyScore       *float64 `json:"difficulty_score"`
	Tier                  string   `json:"tier"`
	CostTier              string   `json:"cost_tier"`
	PredictedCompileHeavy *bool    `json:"predicted_compile_heavy"`
	DurationBucket        string   `json:"duration_bucket"`
	SplitCandidate        *bool    `json:"split_candidate"`
}

// LoadDifficultySamplesFromJSON reads DifficultySamples from a JSON array
// (such as routing-observations-v1.json) or NDJSON telemetry stream.
func LoadDifficultySamplesFromJSON(path string) ([]DifficultySample, error) {
	cleanPath := filepath.Clean(path)
	fi, err := os.Lstat(cleanPath)
	if err != nil {
		return nil, fmt.Errorf("stat difficulty json %q: %w", cleanPath, err)
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("%w: %s", training.ErrSymlinkRejected, cleanPath)
	}
	if !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("difficulty json %q is not a regular file", cleanPath)
	}
	if fi.Size() > maxTelemetryFileBytes {
		return nil, fmt.Errorf("difficulty json %q exceeds %d bytes", cleanPath, maxTelemetryFileBytes)
	}
	data, err := os.ReadFile(cleanPath)
	if err != nil {
		return nil, fmt.Errorf("read difficulty json %q: %w", cleanPath, err)
	}
	return ParseDifficultySamplesJSON(data)
}

// ParseDifficultySamplesJSON parses either a JSON array or NDJSON telemetry lines.
func ParseDifficultySamplesJSON(data []byte) ([]DifficultySample, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return nil, nil
	}

	var rawRecords []jsonObservationRecord
	if trimmed[0] == '[' {
		if err := json.Unmarshal(trimmed, &rawRecords); err != nil {
			return nil, fmt.Errorf("decode difficulty json array: %w", err)
		}
	} else {
		sc := bufio.NewScanner(bytes.NewReader(trimmed))
		sc.Buffer(make([]byte, 64*1024), maxTelemetryFileBytes)
		lineNo := 0
		for sc.Scan() {
			lineNo++
			line := bytes.TrimSpace(sc.Bytes())
			if len(line) == 0 {
				continue
			}
			var rec jsonObservationRecord
			if err := json.Unmarshal(line, &rec); err != nil {
				return nil, fmt.Errorf("decode difficulty ndjson line %d: %w", lineNo, err)
			}
			rawRecords = append(rawRecords, rec)
		}
		if err := sc.Err(); err != nil {
			return nil, fmt.Errorf("scan difficulty ndjson: %w", err)
		}
	}

	samples := make([]DifficultySample, 0, len(rawRecords))
	for _, rec := range rawRecords {
		if s, ok := observationToDifficultySample(rec); ok {
			samples = append(samples, s)
		}
	}
	return samples, nil
}

func isUnsettledObservation(rec jsonObservationRecord) bool {
	state := strings.ToLower(strings.TrimSpace(rec.State))
	switch state {
	case "pending", "ready", "leased", "running", "in_progress":
		if rec.DifficultyScore == nil && rec.Turns == 0 && rec.CompileMS == nil && rec.WorkMS == nil {
			return true
		}
	}
	if rec.Reported != nil && !*rec.Reported && rec.DifficultyScore == nil &&
		rec.Turns == 0 && rec.CompileMS == nil && rec.WorkMS == nil && rec.DurationMS == nil {
		return true
	}
	return false
}

func observationToDifficultySample(rec jsonObservationRecord) (DifficultySample, bool) {
	if isUnsettledObservation(rec) {
		return DifficultySample{}, false
	}

	var f difficulty.Features
	if rec.Features != nil {
		f = *rec.Features
	}
	if len(rec.OwnedPaths) > 0 && f.OwnedPathsCount == 0 {
		derivePathSignalsInto(&f, rec.OwnedPaths)
	}
	if rec.OwnedPathsCount != nil {
		f.OwnedPathsCount = *rec.OwnedPathsCount
	}
	if rec.DistinctSubreposCount != nil {
		f.DistinctSubreposCount = *rec.DistinctSubreposCount
	}
	if rec.EstimatedLOCBucket != nil {
		f.EstimatedLOCBucket = *rec.EstimatedLOCBucket
	}
	if rec.TouchesGoFiles != nil {
		f.TouchesGoFiles = *rec.TouchesGoFiles
	}
	if rec.TouchesFariFiles != nil {
		f.TouchesFariFiles = *rec.TouchesFariFiles
	}
	if rec.TouchesTests != nil {
		f.TouchesTests = *rec.TouchesTests
	}
	if rec.TouchesGoModOrCI != nil {
		f.TouchesGoModOrCI = *rec.TouchesGoModOrCI
	}
	if rec.ReadOnly != nil {
		f.ReadOnly = *rec.ReadOnly
	}
	if rec.DepFanIn != nil {
		f.DepFanIn = *rec.DepFanIn
	}
	if rec.DepFanOut != nil {
		f.DepFanOut = *rec.DepFanOut
	}
	if rec.IsArticulationPoint != nil {
		f.IsArticulationPoint = *rec.IsArticulationPoint
	}
	if rec.GraphDepth != nil {
		f.GraphDepth = *rec.GraphDepth
	}
	if rec.DDPPrior != nil {
		f.DDPPrior = *rec.DDPPrior
	} else if rec.GraphDifficultyPrior != nil {
		f.DDPPrior = *rec.GraphDifficultyPrior
	}
	if rec.RepoMedianCompileMS != nil {
		f.RepoMedianCompileMS = *rec.RepoMedianCompileMS
	}
	if rec.RepoReworkRate != nil {
		f.RepoReworkRate = *rec.RepoReworkRate
	}
	if rec.PathChurnRate != nil {
		f.PathChurnRate = *rec.PathChurnRate
	}
	if rec.PeerDirtyOverlapCount != nil {
		f.PeerDirtyOverlapCount = *rec.PeerDirtyOverlapCount
	}
	if rec.WitnessCount != nil {
		f.WitnessCount = *rec.WitnessCount
	}

	compileMS := firstNonNilInt64(rec.CompileMS, rec.WorkMS, rec.DurationMS)
	if f.RepoMedianCompileMS == 0 && compileMS > 0 {
		f.RepoMedianCompileMS = float64(compileMS)
	}
	dissents := rec.WitnessDissents
	if rec.Dissent && dissents == 0 {
		dissents = 1
	}

	var score float64
	if rec.DifficultyScore != nil {
		score = clampScore100(*rec.DifficultyScore)
	} else if tierScore, ok := tierHintScore(rec.Tier, rec.CostTier); ok && rec.Turns == 0 && rec.Rework == 0 && dissents == 0 && compileMS == 0 {
		score = tierScore
	} else {
		score = deriveScoreFromSettledOutcomes(f, rec.Turns, rec.Rework, dissents, compileMS, rec.PeakRSSMB)
		if tierScore, ok := tierHintScore(rec.Tier, rec.CostTier); ok {
			score = 0.35*tierScore + 0.65*score
		}
	}

	heavy := !f.ReadOnly && (f.TouchesGoFiles || f.TouchesFariFiles || f.TouchesGoModOrCI ||
		compileMS >= 8000 || (rec.PeakRSSMB != nil && *rec.PeakRSSMB >= 512))
	if rec.PredictedCompileHeavy != nil {
		heavy = !f.ReadOnly && *rec.PredictedCompileHeavy
	}

	dur := strings.ToLower(strings.TrimSpace(rec.DurationBucket))
	if dur != difficulty.DurationFast && dur != difficulty.DurationMed && dur != difficulty.DurationHeavy {
		if compileMS >= 45000 {
			dur = difficulty.DurationHeavy
		} else if compileMS >= 10000 {
			dur = difficulty.DurationMed
		} else {
			dur = difficultyDurationFromFeatures(score, heavy, f.ReadOnly)
		}
	}

	split := !f.ReadOnly && f.OwnedPathsCount >= 4 && score >= 70
	if rec.SplitCandidate != nil {
		split = *rec.SplitCandidate
	}

	s := DifficultySample{
		Features:              f,
		DifficultyScore:       score,
		Tier:                  rec.Tier,
		PredictedCompileHeavy: heavy,
		DurationBucket:        dur,
		SplitCandidate:        split,
		Source:                "json",
	}.withPolicyAlignedLabels()
	return s, true
}

func deriveScoreFromSettledOutcomes(f difficulty.Features, turns, rework, dissents int, compileMS int64, peakRSSMB *float64) float64 {
	s := computeSyntheticDifficultyScore(f)
	if turns > 0 {
		s += math.Min(16.0, float64(max(0, turns-2))*2.2)
	}
	if rework > 0 {
		s += math.Min(18.0, float64(rework)*8.0)
	}
	if dissents > 0 {
		s += math.Min(14.0, float64(dissents)*7.0)
	}
	if compileMS > 0 {
		s += math.Min(12.0, float64(compileMS)/10000.0)
	}
	if peakRSSMB != nil && *peakRSSMB > 256 {
		s += math.Min(10.0, (*peakRSSMB-256.0)/200.0)
	}
	return clampScore100(s)
}

func firstNonNilInt64(vals ...*int64) int64 {
	for _, p := range vals {
		if p != nil && *p > 0 {
			return *p
		}
	}
	return 0
}

func tierHintScore(tier, costTier string) (float64, bool) {
	t := strings.ToLower(strings.TrimSpace(tier))
	if t == "" {
		t = strings.ToLower(strings.TrimSpace(costTier))
	}
	switch t {
	case difficulty.TierTrivial, "low":
		return 15, true
	case difficulty.TierStandard, "medium":
		return 48, true
	case difficulty.TierComplex, "high":
		return 77, true
	case difficulty.TierCritical:
		return 92, true
	default:
		return 0, false
	}
}

func derivePathSignalsInto(f *difficulty.Features, paths []string) {
	seen := make(map[string]struct{}, len(paths))
	dirs := make(map[string]struct{}, len(paths))
	for _, p := range paths {
		n := filepath.ToSlash(strings.TrimSpace(p))
		n = strings.TrimPrefix(n, "./")
		n = strings.TrimSuffix(n, "/")
		if n == "" {
			continue
		}
		seen[n] = struct{}{}
		dir := filepath.ToSlash(filepath.Dir(n))
		if dir != "." && dir != "" {
			dirs[dir] = struct{}{}
		} else {
			dirs[n] = struct{}{}
		}
		low := strings.ToLower(n)
		base := filepath.Base(low)
		if strings.HasSuffix(low, ".go") {
			f.TouchesGoFiles = true
		}
		if strings.HasSuffix(low, ".fari") {
			f.TouchesFariFiles = true
		}
		if strings.HasSuffix(low, "_test.go") || strings.Contains(low, "/testdata/") {
			f.TouchesTests = true
		}
		if base == "go.mod" || base == "go.sum" || base == "go.work" || base == "makefile" || strings.Contains(low, ".github/workflows/") {
			f.TouchesGoModOrCI = true
		}
	}
	f.OwnedPathsCount = len(seen)
	f.DistinctSubreposCount = max(1, len(dirs))
}

// LoadDifficultySamplesFromSQLite loads settled task/run samples from a SQLite
// run_history database via database/sql with tolerant schema introspection.
// Callers must register a "sqlite" driver (e.g. blank import in CLI/tests).
func LoadDifficultySamplesFromSQLite(dbPath string) ([]DifficultySample, error) {
	cleanPath := filepath.Clean(strings.TrimSpace(dbPath))
	if cleanPath == "" || cleanPath == "." {
		return nil, errors.New("cogitamus/training: empty sqlite path")
	}
	fi, err := os.Lstat(cleanPath)
	if err != nil {
		return nil, fmt.Errorf("stat sqlite db %q: %w", cleanPath, err)
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("%w: %s", training.ErrSymlinkRejected, cleanPath)
	}
	if !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("sqlite db %q is not a regular file", cleanPath)
	}
	if !slices.Contains(sql.Drivers(), "sqlite") {
		return nil, errors.New("cogitamus/training: sqlite database/sql driver not registered")
	}

	dsn := "file:" + filepath.ToSlash(cleanPath) + "?mode=ro&_pragma=busy_timeout(2000)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %q: %w", cleanPath, err)
	}
	defer db.Close()
	return LoadDifficultySamplesFromSQLiteDB(db)
}

// LoadDifficultySamplesFromSQLiteDB inspects an open database/sql handle and
// extracts DifficultySamples from known tables without panicking on missing
// tables or columns.
func LoadDifficultySamplesFromSQLiteDB(db *sql.DB) ([]DifficultySample, error) {
	if db == nil {
		return nil, errors.New("cogitamus/training: nil sqlite db")
	}

	tables, err := sqliteTableSet(db)
	if err != nil {
		return nil, err
	}
	if len(tables) == 0 {
		return nil, nil
	}

	var out []DifficultySample
	for _, tbl := range []string{"task_runs", "tasks", "routing_observations", "runs"} {
		if !tables[tbl] {
			continue
		}
		rows, err := readSQLiteMetricTable(db, tbl)
		if err != nil {
			return nil, err
		}
		out = append(out, rows...)
	}
	if tables["history_runs"] {
		rows, err := readSQLiteHistoryRunsTable(db)
		if err != nil {
			return nil, err
		}
		out = append(out, rows...)
	}
	return out, nil
}

func sqliteTableSet(db *sql.DB) (map[string]bool, error) {
	rows, err := db.Query("SELECT name FROM sqlite_master WHERE type='table'")
	if err != nil {
		return nil, fmt.Errorf("introspect sqlite schema: %w", err)
	}
	defer rows.Close()

	out := make(map[string]bool)
	for rows.Next() {
		var name string
		if scanErr := rows.Scan(&name); scanErr != nil {
			return nil, fmt.Errorf("scan sqlite_master: %w", scanErr)
		}
		out[strings.ToLower(strings.TrimSpace(name))] = true
	}
	return out, rows.Err()
}

func sqliteTableColumns(db *sql.DB, table string) (map[string]bool, error) {
	rows, err := db.Query("PRAGMA table_info(" + table + ")")
	if err != nil {
		return nil, fmt.Errorf("pragma table_info(%s): %w", table, err)
	}
	defer rows.Close()

	cols := make(map[string]bool)
	for rows.Next() {
		var cid int
		var name, ctype string
		var notNull, pk int
		var dflt sql.NullString
		if scanErr := rows.Scan(&cid, &name, &ctype, &notNull, &dflt, &pk); scanErr != nil {
			return nil, fmt.Errorf("scan pragma table_info(%s): %w", table, scanErr)
		}
		cols[strings.ToLower(strings.TrimSpace(name))] = true
	}
	return cols, rows.Err()
}

var allowedSQLiteMetricColumns = []string{
	"features_json", "status", "state", "tier", "cost_tier",
	"turns", "rework", "dissent", "witness_dissents",
	"compile_ms", "work_ms", "duration_ms", "peak_rss_mb",
	"owned_paths_count", "distinct_subrepos_count", "estimated_loc_bucket",
	"touches_go_files", "touches_fari_files", "touches_tests", "touches_gomod_or_ci",
	"read_only", "dep_fan_in", "dep_fan_out", "is_articulation_point", "graph_depth",
	"ddp_prior", "graph_difficulty_prior", "repo_median_compile_ms", "repo_rework_rate",
	"path_churn_rate", "peer_dirty_overlap_count", "witness_count", "difficulty_score",
}

func readSQLiteMetricTable(db *sql.DB, table string) ([]DifficultySample, error) {
	cols, err := sqliteTableColumns(db, table)
	if err != nil {
		return nil, err
	}
	var selectCols []string
	for _, col := range allowedSQLiteMetricColumns {
		if cols[col] {
			selectCols = append(selectCols, col)
		}
	}
	if len(selectCols) == 0 {
		return nil, nil
	}

	query := "SELECT " + strings.Join(selectCols, ", ") + " FROM " + table + " ORDER BY rowid"
	rows, err := db.Query(query)
	if err != nil {
		// Fallback cleanly for WITHOUT ROWID tables.
		rows, err = db.Query("SELECT " + strings.Join(selectCols, ", ") + " FROM " + table)
		if err != nil {
			return nil, fmt.Errorf("query sqlite %s: %w", table, err)
		}
	}
	defer rows.Close()

	var out []DifficultySample
	for rows.Next() {
		rawVals := make([]any, len(selectCols))
		ptrs := make([]any, len(selectCols))
		for i := range rawVals {
			ptrs[i] = &rawVals[i]
		}
		if scanErr := rows.Scan(ptrs...); scanErr != nil {
			return nil, fmt.Errorf("scan sqlite %s: %w", table, scanErr)
		}
		rec := jsonObservationRecord{}
		for i, col := range selectCols {
			assignSQLiteColumn(&rec, col, rawVals[i])
		}
		if s, ok := observationToDifficultySample(rec); ok {
			s.Source = "sqlite"
			out = append(out, s)
		}
	}
	return out, rows.Err()
}

func readSQLiteHistoryRunsTable(db *sql.DB) ([]DifficultySample, error) {
	cols, err := sqliteTableColumns(db, "history_runs")
	if err != nil {
		return nil, err
	}
	if !cols["summary_json"] {
		return nil, nil
	}
	baseCols := "summary_json"
	if cols["status"] {
		baseCols = "status, summary_json"
	}
	rows, err := db.Query("SELECT " + baseCols + " FROM history_runs ORDER BY rowid")
	if err != nil {
		rows, err = db.Query("SELECT " + baseCols + " FROM history_runs")
		if err != nil {
			return nil, fmt.Errorf("query sqlite history_runs: %w", err)
		}
	}
	defer rows.Close()

	var out []DifficultySample
	for rows.Next() {
		var status string
		var raw []byte
		if cols["status"] {
			if scanErr := rows.Scan(&status, &raw); scanErr != nil {
				return nil, fmt.Errorf("scan sqlite history_runs: %w", scanErr)
			}
		} else {
			if scanErr := rows.Scan(&raw); scanErr != nil {
				return nil, fmt.Errorf("scan sqlite history_runs: %w", scanErr)
			}
		}
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) == 0 {
			continue
		}
		var env struct {
			Tasks []jsonObservationRecord `json:"tasks"`
		}
		if json.Unmarshal(trimmed, &env) == nil && len(env.Tasks) > 0 {
			for _, rec := range env.Tasks {
				if rec.State == "" {
					rec.State = status
				}
				if s, ok := observationToDifficultySample(rec); ok {
					s.Source = "sqlite"
					out = append(out, s)
				}
			}
			continue
		}
		var single jsonObservationRecord
		if json.Unmarshal(trimmed, &single) == nil && (single.Features != nil || single.Turns > 0 || single.CompileMS != nil || single.WorkMS != nil || single.DifficultyScore != nil) {
			if single.State == "" {
				single.State = status
			}
			if s, ok := observationToDifficultySample(single); ok {
				s.Source = "sqlite"
				out = append(out, s)
			}
		}
	}
	return out, rows.Err()
}

func assignSQLiteColumn(rec *jsonObservationRecord, col string, val any) {
	if val == nil {
		return
	}
	switch col {
	case "features_json":
		var b []byte
		switch v := val.(type) {
		case []byte:
			b = v
		case string:
			b = []byte(v)
		}
		if len(b) > 0 {
			var f difficulty.Features
			if json.Unmarshal(b, &f) == nil {
				rec.Features = &f
			}
		}
	case "status", "state":
		if rec.State == "" {
			rec.State = sqlAsString(val)
		}
	case "tier":
		rec.Tier = sqlAsString(val)
	case "cost_tier":
		rec.CostTier = sqlAsString(val)
	case "turns":
		rec.Turns = int(sqlAsInt64(val))
	case "rework":
		rec.Rework = int(sqlAsInt64(val))
	case "dissent":
		rec.Dissent = sqlAsBool(val)
	case "witness_dissents":
		rec.WitnessDissents = int(sqlAsInt64(val))
	case "compile_ms":
		v := sqlAsInt64(val)
		rec.CompileMS = &v
	case "work_ms":
		v := sqlAsInt64(val)
		rec.WorkMS = &v
	case "duration_ms":
		v := sqlAsInt64(val)
		rec.DurationMS = &v
	case "peak_rss_mb":
		v := sqlAsFloat64(val)
		rec.PeakRSSMB = &v
	case "owned_paths_count":
		v := int(sqlAsInt64(val))
		rec.OwnedPathsCount = &v
	case "distinct_subrepos_count":
		v := int(sqlAsInt64(val))
		rec.DistinctSubreposCount = &v
	case "estimated_loc_bucket":
		v := int(sqlAsInt64(val))
		rec.EstimatedLOCBucket = &v
	case "touches_go_files":
		v := sqlAsBool(val)
		rec.TouchesGoFiles = &v
	case "touches_fari_files":
		v := sqlAsBool(val)
		rec.TouchesFariFiles = &v
	case "touches_tests":
		v := sqlAsBool(val)
		rec.TouchesTests = &v
	case "touches_gomod_or_ci":
		v := sqlAsBool(val)
		rec.TouchesGoModOrCI = &v
	case "read_only":
		v := sqlAsBool(val)
		rec.ReadOnly = &v
	case "dep_fan_in":
		v := int(sqlAsInt64(val))
		rec.DepFanIn = &v
	case "dep_fan_out":
		v := int(sqlAsInt64(val))
		rec.DepFanOut = &v
	case "is_articulation_point":
		v := sqlAsBool(val)
		rec.IsArticulationPoint = &v
	case "graph_depth":
		v := int(sqlAsInt64(val))
		rec.GraphDepth = &v
	case "ddp_prior", "graph_difficulty_prior":
		v := sqlAsFloat64(val)
		rec.DDPPrior = &v
	case "repo_median_compile_ms":
		v := sqlAsFloat64(val)
		rec.RepoMedianCompileMS = &v
	case "repo_rework_rate":
		v := sqlAsFloat64(val)
		rec.RepoReworkRate = &v
	case "path_churn_rate":
		v := sqlAsFloat64(val)
		rec.PathChurnRate = &v
	case "peer_dirty_overlap_count":
		v := int(sqlAsInt64(val))
		rec.PeerDirtyOverlapCount = &v
	case "witness_count":
		v := int(sqlAsInt64(val))
		rec.WitnessCount = &v
	case "difficulty_score":
		v := sqlAsFloat64(val)
		rec.DifficultyScore = &v
	}
}

func sqlAsString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	default:
		return fmt.Sprint(x)
	}
}

func sqlAsInt64(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case float64:
		return int64(x)
	case string:
		n, _ := strconv.ParseInt(strings.TrimSpace(x), 10, 64)
		return n
	case []byte:
		n, _ := strconv.ParseInt(strings.TrimSpace(string(x)), 10, 64)
		return n
	default:
		return 0
	}
}

func sqlAsFloat64(v any) float64 {
	switch x := v.(type) {
	case float64:
		return x
	case float32:
		return float64(x)
	case int64:
		return float64(x)
	case string:
		f, _ := strconv.ParseFloat(strings.TrimSpace(x), 64)
		return f
	case []byte:
		f, _ := strconv.ParseFloat(strings.TrimSpace(string(x)), 64)
		return f
	default:
		return 0
	}
}

func sqlAsBool(v any) bool {
	switch x := v.(type) {
	case bool:
		return x
	case int64:
		return x != 0
	case float64:
		return x != 0
	default:
		s := strings.ToLower(strings.TrimSpace(sqlAsString(v)))
		return s == "1" || s == "true" || s == "yes" || s == "y"
	}
}

type denseLayer struct {
	in, out        int
	w, b, gw, gb   []float64
	mw, vw, mb, vb []float64
}

func newDenseLayer(in, out int, r *splitMix64) *denseLayer {
	scale := math.Sqrt(2.0 / float64(in))
	w := make([]float64, out*in)
	for i := range w {
		w[i] = r.normal() * scale
	}
	return &denseLayer{
		in: in, out: out, w: w, b: make([]float64, out),
		gw: make([]float64, out*in), gb: make([]float64, out),
		mw: make([]float64, out*in), vw: make([]float64, out*in),
		mb: make([]float64, out), vb: make([]float64, out),
	}
}

func (l *denseLayer) zeroGrad() { clear(l.gw); clear(l.gb) }

func (l *denseLayer) stepAdam(lr, l2, invBatch float64, step int) {
	const b1, b2, eps = 0.9, 0.999, 1e-8
	c1 := 1.0 - math.Pow(b1, float64(step))
	c2 := 1.0 - math.Pow(b2, float64(step))
	for i := range l.w {
		g := l.gw[i]*invBatch + l2*l.w[i]
		l.mw[i] = b1*l.mw[i] + (1-b1)*g
		l.vw[i] = b2*l.vw[i] + (1-b2)*g*g
		l.w[i] -= lr * (l.mw[i] / c1) / (math.Sqrt(l.vw[i]/c2) + eps)
	}
	for i := range l.b {
		g := l.gb[i] * invBatch
		l.mb[i] = b1*l.mb[i] + (1-b1)*g
		l.vb[i] = b2*l.vb[i] + (1-b2)*g*g
		l.b[i] -= lr * (l.mb[i] / c1) / (math.Sqrt(l.vb[i]/c2) + eps)
	}
}

func toF32Slice(src []float64) []float32 {
	out := make([]float32, len(src))
	for i, v := range src {
		out[i] = float32(v)
	}
	return out
}

func sigmoidDiff(x float64) float64 {
	if x >= 0 {
		return 1.0 / (1.0 + math.Exp(-x))
	}
	z := math.Exp(x)
	return z / (1.0 + z)
}

func softmaxSlice(logits []float64) []float64 {
	m := logits[0]
	for _, v := range logits[1:] {
		if v > m {
			m = v
		}
	}
	p := make([]float64, len(logits))
	var sum float64
	for i, v := range logits {
		p[i] = math.Exp(v - m)
		sum += p[i]
	}
	if sum > 0 {
		for i := range p {
			p[i] /= sum
		}
	}
	return p
}

// TrainDifficultyModel deterministically trains the 18->24->16 multi-head MLP
// with L2-regularized Adam in pure Go and exports difficulty_v1.f32 bytes.
func TrainDifficultyModel(samples []DifficultySample, cfg DifficultyTrainConfig) ([]byte, TrainReport, error) {
	if len(samples) < 8 {
		return nil, TrainReport{}, fmt.Errorf("cogitamus/training: need at least 8 DifficultySamples, got %d", len(samples))
	}
	if cfg.Seed == 0 {
		cfg.Seed = DefaultDifficultyTrainSeed
	}
	if cfg.Epochs <= 0 {
		cfg.Epochs = DefaultDifficultyTrainEpochs
	}
	if cfg.LearningRate <= 0 {
		cfg.LearningRate = defaultDifficultyLR
	}
	if cfg.L2Reg < 0 {
		cfg.L2Reg = defaultDifficultyL2
	}
	if cfg.L2Reg == 0 {
		cfg.L2Reg = defaultDifficultyL2
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = defaultDifficultyBatchSz
	}

	norm := make([]DifficultySample, len(samples))
	encodedX := make([][difficulty.NumFeatures]float64, len(samples))
	var splitPos int
	for i, s := range samples {
		aligned := s.withPolicyAlignedLabels()
		norm[i] = aligned
		x32 := aligned.Features.EncodeFeatures()
		for j := 0; j < difficulty.NumFeatures; j++ {
			encodedX[i][j] = float64(x32[j])
		}
		if aligned.SplitCandidate {
			splitPos++
		}
	}

	rng := newSplitMix64(cfg.Seed)
	perm := rng.shuffle(len(norm))
	nHold := len(norm) / 5
	var trainIdx, evalIdx []int
	if nHold >= 10 && len(norm)-nHold >= 20 {
		evalIdx = perm[:nHold]
		trainIdx = perm[nHold:]
	} else {
		trainIdx = perm
		evalIdx = perm
	}

	// Mild positive-class balancing on split_candidate so rare split examples keep high recall.
	splitNeg := max(1, len(norm)-splitPos)
	splitPosWeight := math.Min(3.0, math.Max(1.0, math.Sqrt(float64(splitNeg)/float64(max(1, splitPos)))))

	const inDim, h1Dim, h2Dim = difficulty.NumFeatures, difficulty.DefaultH1, difficulty.DefaultH2
	l1 := newDenseLayer(inDim, h1Dim, rng)
	l2 := newDenseLayer(h1Dim, h2Dim, rng)
	hScore := newDenseLayer(h2Dim, 1, rng)
	hTier := newDenseLayer(h2Dim, 4, rng)
	hHeavy := newDenseLayer(h2Dim, 1, rng)
	hDur := newDenseLayer(h2Dim, 3, rng)
	hSplit := newDenseLayer(h2Dim, 1, rng)
	layers := []*denseLayer{l1, l2, hScore, hTier, hHeavy, hDur, hSplit}

	h1 := make([]float64, h1Dim)
	h2 := make([]float64, h2Dim)
	dh1 := make([]float64, h1Dim)
	dh2 := make([]float64, h2Dim)
	logitsTier := make([]float64, 4)
	logitsDur := make([]float64, 3)

	adamStep := 0
	var lastEpochLoss float64

	for ep := 0; ep < cfg.Epochs; ep++ {
		order := rng.shuffle(len(trainIdx))
		// Cosine learning rate decay with floor at 15% of initial LR.
		progress := float64(ep) / float64(max(1, cfg.Epochs-1))
		lr := cfg.LearningRate * (0.15 + 0.85*0.5*(1.0+math.Cos(math.Pi*progress)))

		var epochLoss float64
		for start := 0; start < len(order); start += cfg.BatchSize {
			end := min(len(order), start+cfg.BatchSize)
			for _, ly := range layers {
				ly.zeroGrad()
			}

			for bi := start; bi < end; bi++ {
				idx := trainIdx[order[bi]]
				s := norm[idx]
				x := encodedX[idx][:]

				for i := 0; i < h1Dim; i++ {
					sum := l1.b[i]
					row := l1.w[i*inDim : (i+1)*inDim]
					for j := 0; j < inDim; j++ {
						sum += row[j] * x[j]
					}
					if sum < 0 {
						sum = 0
					}
					h1[i] = sum
				}
				for i := 0; i < h2Dim; i++ {
					sum := l2.b[i]
					row := l2.w[i*h1Dim : (i+1)*h1Dim]
					for j := 0; j < h1Dim; j++ {
						sum += row[j] * h1[j]
					}
					if sum < 0 {
						sum = 0
					}
					h2[i] = sum
				}

				// 1. Difficulty score head (MSE on normalized [0,1] score via sigmoid).
				zScore := hScore.b[0]
				for j := 0; j < h2Dim; j++ {
					zScore += hScore.w[j] * h2[j]
				}
				pScore := sigmoidDiff(zScore)
				yScore := s.DifficultyScore / 100.0
				scoreDiff := pScore - yScore
				epochLoss += 4.0 * scoreDiff * scoreDiff
				dzScore := 8.0 * scoreDiff * pScore * (1.0 - pScore)
				hScore.gb[0] += dzScore
				for j := 0; j < h2Dim; j++ {
					hScore.gw[j] += dzScore * h2[j]
				}

				// 2. 4-class tier softmax cross-entropy.
				for c := 0; c < 4; c++ {
					sum := hTier.b[c]
					row := hTier.w[c*h2Dim : (c+1)*h2Dim]
					for j := 0; j < h2Dim; j++ {
						sum += row[j] * h2[j]
					}
					logitsTier[c] = sum
				}
				pTier := softmaxSlice(logitsTier)
				tierCls := tierClassIdx(s.Tier)
				epochLoss += -math.Log(math.Max(pTier[tierCls], 1e-12))
				var dzTier [4]float64
				for c := 0; c < 4; c++ {
					t := 0.0
					if c == tierCls {
						t = 1.0
					}
					g := pTier[c] - t
					dzTier[c] = g
					hTier.gb[c] += g
					row := hTier.gw[c*h2Dim : (c+1)*h2Dim]
					for j := 0; j < h2Dim; j++ {
						row[j] += g * h2[j]
					}
				}

				// 3. Compile-heavy sigmoid BCE.
				zHeavy := hHeavy.b[0]
				for j := 0; j < h2Dim; j++ {
					zHeavy += hHeavy.w[j] * h2[j]
				}
				pHeavy := sigmoidDiff(zHeavy)
				yHeavy := 0.0
				if s.PredictedCompileHeavy {
					yHeavy = 1.0
				}
				epochLoss += -(yHeavy*math.Log(math.Max(pHeavy, 1e-12)) + (1-yHeavy)*math.Log(math.Max(1-pHeavy, 1e-12)))
				dzHeavy := pHeavy - yHeavy
				hHeavy.gb[0] += dzHeavy
				for j := 0; j < h2Dim; j++ {
					hHeavy.gw[j] += dzHeavy * h2[j]
				}

				// 4. 3-class duration bucket softmax cross-entropy.
				for c := 0; c < 3; c++ {
					sum := hDur.b[c]
					row := hDur.w[c*h2Dim : (c+1)*h2Dim]
					for j := 0; j < h2Dim; j++ {
						sum += row[j] * h2[j]
					}
					logitsDur[c] = sum
				}
				pDur := softmaxSlice(logitsDur)
				durCls := durationClassIdx(s.DurationBucket)
				epochLoss += -math.Log(math.Max(pDur[durCls], 1e-12))
				var dzDur [3]float64
				for c := 0; c < 3; c++ {
					t := 0.0
					if c == durCls {
						t = 1.0
					}
					g := pDur[c] - t
					dzDur[c] = g
					hDur.gb[c] += g
					row := hDur.gw[c*h2Dim : (c+1)*h2Dim]
					for j := 0; j < h2Dim; j++ {
						row[j] += g * h2[j]
					}
				}

				// 5. Split candidate weighted sigmoid BCE.
				zSplit := hSplit.b[0]
				for j := 0; j < h2Dim; j++ {
					zSplit += hSplit.w[j] * h2[j]
				}
				pSplit := sigmoidDiff(zSplit)
				ySplit := 0.0
				sw := 1.0
				if s.SplitCandidate {
					ySplit = 1.0
					sw = splitPosWeight
				}
				epochLoss += -sw * (ySplit*math.Log(math.Max(pSplit, 1e-12)) + (1-ySplit)*math.Log(math.Max(1-pSplit, 1e-12)))
				dzSplit := sw * (pSplit - ySplit)
				hSplit.gb[0] += dzSplit
				for j := 0; j < h2Dim; j++ {
					hSplit.gw[j] += dzSplit * h2[j]
				}

				// Backprop through shared trunk l2 -> l1.
				for j := 0; j < h2Dim; j++ {
					if h2[j] <= 0 {
						dh2[j] = 0
						continue
					}
					g := hScore.w[j]*dzScore + hHeavy.w[j]*dzHeavy + hSplit.w[j]*dzSplit
					for c := 0; c < 4; c++ {
						g += hTier.w[c*h2Dim+j] * dzTier[c]
					}
					for c := 0; c < 3; c++ {
						g += hDur.w[c*h2Dim+j] * dzDur[c]
					}
					dh2[j] = g
				}

				clear(dh1)
				for i := 0; i < h2Dim; i++ {
					if h2[i] <= 0 {
						continue
					}
					g := dh2[i]
					l2.gb[i] += g
					wRow := l2.w[i*h1Dim : (i+1)*h1Dim]
					gwRow := l2.gw[i*h1Dim : (i+1)*h1Dim]
					for j := 0; j < h1Dim; j++ {
						gwRow[j] += g * h1[j]
						dh1[j] += g * wRow[j]
					}
				}

				for i := 0; i < h1Dim; i++ {
					if h1[i] <= 0 {
						continue
					}
					g := dh1[i]
					l1.gb[i] += g
					gwRow := l1.gw[i*inDim : (i+1)*inDim]
					for j := 0; j < inDim; j++ {
						gwRow[j] += g * x[j]
					}
				}
			}

			adamStep++
			invBatch := 1.0 / float64(end-start)
			for _, ly := range layers {
				ly.stepAdam(lr, cfg.L2Reg, invBatch, adamStep)
			}
		}
		lastEpochLoss = epochLoss / float64(len(trainIdx))
	}

	mdl := &difficulty.Model{
		InDim:  inDim,
		H1Dim:  h1Dim,
		H2Dim:  h2Dim,
		W1:     toF32Slice(l1.w),
		B1:     toF32Slice(l1.b),
		W2:     toF32Slice(l2.w),
		B2:     toF32Slice(l2.b),
		WScore: toF32Slice(hScore.w),
		BScore: [1]float32{float32(hScore.b[0])},
		WTier:  toF32Slice(hTier.w),
		BTier:  [4]float32{float32(hTier.b[0]), float32(hTier.b[1]), float32(hTier.b[2]), float32(hTier.b[3])},
		WHeavy: toF32Slice(hHeavy.w),
		BHeavy: [1]float32{float32(hHeavy.b[0])},
		WDur:   toF32Slice(hDur.w),
		BDur:   [3]float32{float32(hDur.b[0]), float32(hDur.b[1]), float32(hDur.b[2])},
		WSplit: toF32Slice(hSplit.w),
		BSplit: [1]float32{float32(hSplit.b[0])},
	}

	rawBytes, err := difficulty.EncodeModel(mdl)
	if err != nil {
		return nil, TrainReport{}, err
	}
	decoded, err := difficulty.DecodeModel(rawBytes)
	if err != nil {
		return nil, TrainReport{}, fmt.Errorf("verify round-trip decode: %w", err)
	}

	sum := sha256.Sum256(rawBytes)
	digest := hex.EncodeToString(sum[:])

	var tierOK, heavyOK, durOK, splitOK int
	var splitTP, splitFP, splitFN int
	var absErr float64

	for _, idx := range evalIdx {
		s := norm[idx]
		pred, pErr := difficulty.PredictWithModel(decoded, s.Features)
		if pErr != nil {
			return nil, TrainReport{}, fmt.Errorf("eval predict: %w", pErr)
		}
		if pred.Tier == s.Tier {
			tierOK++
		}
		if pred.PredictedCompileHeavy == s.PredictedCompileHeavy {
			heavyOK++
		}
		if pred.DurationBucket == s.DurationBucket {
			durOK++
		}
		if pred.SplitCandidate == s.SplitCandidate {
			splitOK++
		}
		if pred.SplitCandidate && s.SplitCandidate {
			splitTP++
		} else if pred.SplitCandidate && !s.SplitCandidate {
			splitFP++
		} else if !pred.SplitCandidate && s.SplitCandidate {
			splitFN++
		}
		absErr += math.Abs(pred.DifficultyScore - s.DifficultyScore)
	}

	nEval := float64(max(1, len(evalIdx)))
	prec := 1.0
	if splitTP+splitFP > 0 {
		prec = float64(splitTP) / float64(splitTP+splitFP)
	}
	rec := 1.0
	if splitTP+splitFN > 0 {
		rec = float64(splitTP) / float64(splitTP+splitFN)
	}

	rep := TrainReport{
		Samples:              len(norm),
		TrainSamples:         len(trainIdx),
		EvalSamples:          len(evalIdx),
		Epochs:               cfg.Epochs,
		Seed:                 cfg.Seed,
		FinalLoss:            lastEpochLoss,
		TierAccuracy:         float64(tierOK) / nEval,
		CompileHeavyAccuracy: float64(heavyOK) / nEval,
		DurationAccuracy:     float64(durOK) / nEval,
		SplitAccuracy:        float64(splitOK) / nEval,
		SplitPrecision:       prec,
		SplitRecall:          rec,
		ScoreMAE:             absErr / nEval,
		ModelSHA256:          digest,
		ArtifactBytes:        len(rawBytes),
	}
	return rawBytes, rep, nil
}

func tierClassIdx(tier string) int {
	switch tier {
	case difficulty.TierTrivial:
		return 0
	case difficulty.TierStandard:
		return 1
	case difficulty.TierComplex:
		return 2
	case difficulty.TierCritical:
		return 3
	default:
		return 1
	}
}

func durationClassIdx(dur string) int {
	switch dur {
	case difficulty.DurationFast:
		return 0
	case difficulty.DurationMed:
		return 1
	case difficulty.DurationHeavy:
		return 2
	default:
		return 0
	}
}
