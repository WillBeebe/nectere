package swarm

import (
	"math"
	"path"
	"path/filepath"
	"strings"
)

// TaskScheduleInput describes task and daemon load facts evaluated by the
// generated Fari 2 task schedule policy.
type TaskScheduleInput struct {
	ReadOnly             bool
	ExplicitHeavyCompute *bool
	OwnedPaths           []string
	Name                 string
	Purpose              string
	CapabilityTags       []string
	PlacementPolicy      string
	RemoteFreeSlots      int
	LocalBusyRatio       float64
}

// TaskScheduleDecision captures the Fari-evaluated classification, soft
// anti-affinity mode, batch-spreading flag, and mesh-offload recommendation.
type TaskScheduleDecision struct {
	HeavyCompute       bool
	AntiAffinity       string // "preferred" when HeavyCompute is true, "" otherwise (never "required")
	SpreadBatch        bool
	PreferMesh         bool
	TouchesGoFiles     bool
	TouchesFariFiles   bool
	TouchesGoModOrCI   bool
	InferHeavyKeywords bool
	OwnedPathsCount    int
}

func isGoModOrCIPath(lowPath, base string) bool {
	if base == "go.mod" || base == "go.sum" || base == "go.work" ||
		base == "makefile" || base == "gnumakefile" || strings.HasSuffix(base, ".mk") ||
		base == ".gitlab-ci.yml" || base == "dockerfile" {
		return true
	}
	return strings.HasPrefix(lowPath, ".github/workflows/") || strings.Contains(lowPath, "/.github/workflows/")
}

func classifyTaskScheduleOwnedPaths(paths []string) (touchesGo, touchesFari, touchesGoModOrCI bool, distinctCount int) {
	if len(paths) == 0 {
		return false, false, false, 0
	}
	seen := make(map[string]struct{}, len(paths))
	for _, raw := range paths {
		norm := filepath.ToSlash(strings.TrimSpace(raw))
		norm = strings.TrimPrefix(norm, "./")
		norm = strings.TrimSuffix(norm, "/")
		if norm == "" {
			continue
		}
		seen[norm] = struct{}{}
		low := strings.ToLower(norm)
		base := path.Base(low)
		if strings.HasSuffix(low, ".go") || strings.HasSuffix(base, ".go") || strings.Contains(low, "/*.go") {
			touchesGo = true
		}
		if strings.HasSuffix(low, ".fari") || strings.HasSuffix(base, ".fari") || strings.Contains(low, "/*.fari") {
			touchesFari = true
		}
		if isGoModOrCIPath(low, base) {
			touchesGoModOrCI = true
		}
	}
	return touchesGo, touchesFari, touchesGoModOrCI, len(seen)
}

func clampLocalBusyPct(ratio float64) uint64 {
	if math.IsNaN(ratio) || math.IsInf(ratio, -1) || ratio <= 0 {
		return 0
	}
	if math.IsInf(ratio, 1) || ratio >= 1 {
		return 100
	}
	pct := math.Floor(ratio*100 + 1e-12)
	if pct >= 100 {
		return 100
	}
	if pct <= 0 {
		return 0
	}
	return uint64(pct)
}

// EvaluateTaskSchedule classifies a task via the compiled Fari 2 task schedule
// policy, defaulting non-read-only tasks touching .go/.fari/go.mod/Makefile or
// matching heavy keywords to heavy_compute=true (unless explicitly overridden
// to false) with soft anti_affinity="preferred" and spread_batch=true.
func EvaluateTaskSchedule(in TaskScheduleInput) TaskScheduleDecision {
	touchesGo, touchesFari, touchesGoModOrCI, ownedCount := classifyTaskScheduleOwnedPaths(in.OwnedPaths)
	inferKW := InferHeavyCompute(in.Name, in.Purpose, in.CapabilityTags)

	explicitSet := in.ExplicitHeavyCompute != nil
	explicitHeavy := false
	if in.ExplicitHeavyCompute != nil {
		explicitHeavy = *in.ExplicitHeavyCompute
	}

	var remoteFree uint64
	if in.RemoteFreeSlots > 0 {
		remoteFree = uint64(in.RemoteFreeSlots)
	}

	fariIn := DecideTaskScheduleInput{
		ReadOnly:           in.ReadOnly,
		ExplicitHeavySet:   explicitSet,
		ExplicitHeavy:      explicitHeavy,
		TouchesGoFiles:     touchesGo,
		TouchesFariFiles:   touchesFari,
		TouchesGomodOrCi:   touchesGoModOrCI,
		InferHeavyKeywords: inferKW,
		PlacementPolicy:    NormalizePlacementPolicy(in.PlacementPolicy),
		RemoteFreeSlots:    remoteFree,
		LocalBusyPct:       clampLocalBusyPct(in.LocalBusyRatio),
		OwnedPathsCount:    uint64(ownedCount),
	}

	res, err := DecideTaskSchedule(fariIn)
	if err != nil {
		heavy := explicitHeavy
		if !explicitSet {
			heavy = !in.ReadOnly && (touchesGo || touchesFari || touchesGoModOrCI || inferKW)
		}
		anti := AntiAffinityNone
		if heavy {
			anti = AntiAffinityPreferred
		}
		preferMesh := heavy && fariIn.PlacementPolicy == PlacementPolicyAutoResource &&
			remoteFree > 0 && (fariIn.LocalBusyPct >= 50 || ownedCount >= 3)
		return TaskScheduleDecision{
			HeavyCompute:       heavy,
			AntiAffinity:       anti,
			SpreadBatch:        heavy,
			PreferMesh:         preferMesh,
			TouchesGoFiles:     touchesGo,
			TouchesFariFiles:   touchesFari,
			TouchesGoModOrCI:   touchesGoModOrCI,
			InferHeavyKeywords: inferKW,
			OwnedPathsCount:    ownedCount,
		}
	}

	anti := AntiAffinityNone
	if res.HeavyCompute && res.AntiAffinity == AntiAffinityPreferred {
		anti = AntiAffinityPreferred
	}
	return TaskScheduleDecision{
		HeavyCompute:       res.HeavyCompute,
		AntiAffinity:       anti,
		SpreadBatch:        res.SpreadBatch,
		PreferMesh:         res.PreferMesh,
		TouchesGoFiles:     touchesGo,
		TouchesFariFiles:   touchesFari,
		TouchesGoModOrCI:   touchesGoModOrCI,
		InferHeavyKeywords: inferKW,
		OwnedPathsCount:    ownedCount,
	}
}

func taskRecordHeavyDecision(t *TaskRecord, policy string, localBusyRatio float64, remoteFreeSlots int) TaskScheduleDecision {
	if t == nil {
		return TaskScheduleDecision{}
	}
	var explicit *bool
	if t.HeavyComputeExplicit {
		v := t.HeavyCompute
		explicit = &v
	} else if t.HeavyCompute {
		v := true
		explicit = &v
	} else if !t.ReadOnly && InferHeavyCompute(t.Name, t.Purpose, t.CapabilityTags) {
		// Backward-compatible inference for TaskRecords constructed directly
		// without HeavyComputeExplicit: InferHeavyCompute matched yet HeavyCompute is false.
		v := false
		explicit = &v
	}
	return EvaluateTaskSchedule(TaskScheduleInput{
		ReadOnly:             t.ReadOnly,
		ExplicitHeavyCompute: explicit,
		OwnedPaths:           t.OwnedPaths,
		Name:                 t.Name,
		Purpose:              t.Purpose,
		CapabilityTags:       t.CapabilityTags,
		PlacementPolicy:      policy,
		RemoteFreeSlots:      remoteFreeSlots,
		LocalBusyRatio:       localBusyRatio,
	})
}
