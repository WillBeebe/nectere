package swarm

import (
	"path/filepath"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/difficulty"
)

// TaskDifficultyInput captures structural scope, dependency graph topology,
// and optional historical priors for pre-dispatch difficulty prediction.
type TaskDifficultyInput struct {
	OwnedPaths            []string
	ReadPaths             []string
	DistinctSubreposCount int
	EstimatedLOCBucket    int
	ReadOnly              bool

	DepFanIn             int
	DepFanOut            int
	IsArticulationPoint  bool
	GraphDepth           int
	GraphDifficultyPrior int

	RepoMedianCompileMS   float64
	RepoReworkRate        float64
	PathChurnRate         float64
	PeerDirtyOverlapCount int
	WitnessCount          int
}

// TaskDifficultyAssessment holds the pre-dispatch difficulty Cogitamus output.
type TaskDifficultyAssessment struct {
	Features              difficulty.Features
	DifficultyScore       float64
	ClampedScore          int
	Tier                  string
	Confidence            float64
	PredictedCompileHeavy bool
	CompileHeavyProb      float64
	DurationBucket        string
	SplitCandidate        bool
	SplitProb             float64
	ModelID               string
	PolicySHA256          string
	FallbackUsed          bool
}

// AssessTaskDifficulty extracts the 18 strictly normalized numeric features
// with safe zero defaults for optional history priors and runs sub-100us
// in-process inference via difficulty.Predict.
func AssessTaskDifficulty(in TaskDifficultyInput) TaskDifficultyAssessment {
	touchesGo, touchesFari, touchesGoModOrCI, ownedCount := classifyTaskScheduleOwnedPaths(in.OwnedPaths)
	touchesTests := hasTestPaths(in.OwnedPaths)

	distinctSubrepos := in.DistinctSubreposCount
	if distinctSubrepos <= 0 {
		distinctSubrepos = countDistinctPathDirs(in.OwnedPaths)
		if distinctSubrepos == 0 && ownedCount > 0 {
			distinctSubrepos = 1
		}
	}

	locBucket := in.EstimatedLOCBucket
	if locBucket <= 0 && ownedCount > 0 {
		locBucket = inferEstimatedLOCBucket(in.OwnedPaths, ownedCount, touchesGo, touchesFari, in.ReadOnly)
	}

	feat := difficulty.Features{
		OwnedPathsCount:       ownedCount,
		DistinctSubreposCount: distinctSubrepos,
		EstimatedLOCBucket:    locBucket,
		TouchesGoFiles:        touchesGo,
		TouchesFariFiles:      touchesFari,
		TouchesTests:          touchesTests,
		TouchesGoModOrCI:      touchesGoModOrCI,
		ReadOnly:              in.ReadOnly,
		DepFanIn:              max(0, in.DepFanIn),
		DepFanOut:             max(0, in.DepFanOut),
		IsArticulationPoint:   in.IsArticulationPoint,
		GraphDepth:            max(0, in.GraphDepth),
		DDPPrior:              float64(in.GraphDifficultyPrior),
		RepoMedianCompileMS:   max(0.0, in.RepoMedianCompileMS),
		RepoReworkRate:        in.RepoReworkRate,
		PathChurnRate:         in.PathChurnRate,
		PeerDirtyOverlapCount: max(0, in.PeerDirtyOverlapCount),
		WitnessCount:          max(0, in.WitnessCount),
	}

	res, err := difficulty.Predict(feat)
	if err != nil {
		return TaskDifficultyAssessment{Features: feat, FallbackUsed: true}
	}
	return TaskDifficultyAssessment{
		Features:              feat,
		DifficultyScore:       res.DifficultyScore,
		ClampedScore:          res.ClampedScore,
		Tier:                  res.Tier,
		Confidence:            res.Confidence,
		PredictedCompileHeavy: res.PredictedCompileHeavy,
		CompileHeavyProb:      res.CompileHeavyProb,
		DurationBucket:        res.DurationBucket,
		SplitCandidate:        res.SplitCandidate,
		SplitProb:             res.SplitProb,
		ModelID:               res.ModelID,
		PolicySHA256:          res.PolicySHA256,
		FallbackUsed:          res.FallbackUsed,
	}
}

// ShouldProposeSplitFromDifficulty returns true when the DAG has an active
// parallelism deficit and the task is a non-read-only split candidate.
func ShouldProposeSplitFromDifficulty(a TaskDifficultyAssessment, parallelDeficit int) bool {
	if parallelDeficit <= 0 || a.Features.ReadOnly || !a.SplitCandidate {
		return false
	}
	return true
}

func hasTestPaths(paths []string) bool {
	for _, raw := range paths {
		low := strings.ToLower(filepath.ToSlash(strings.TrimSpace(raw)))
		if low == "" {
			continue
		}
		if strings.HasSuffix(low, "_test.go") || strings.Contains(low, "/testdata/") ||
			strings.Contains(low, "/tests/") || strings.HasPrefix(low, "test/") {
			return true
		}
	}
	return false
}

func inferEstimatedLOCBucket(paths []string, ownedCount int, touchesGo, touchesFari, readOnly bool) int {
	hasGlob := false
	for _, p := range paths {
		if strings.Contains(p, "**") || strings.Contains(p, "*") {
			hasGlob = true
			break
		}
	}
	if readOnly {
		if ownedCount >= 6 || hasGlob {
			return 2
		}
		return 1
	}
	switch {
	case ownedCount >= 6 || (hasGlob && ownedCount >= 3):
		return 3
	case ownedCount >= 4 || (ownedCount >= 2 && (touchesGo || touchesFari)):
		return 2
	case ownedCount >= 1:
		return 1
	default:
		return 0
	}
}
