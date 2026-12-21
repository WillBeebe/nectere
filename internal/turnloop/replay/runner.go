package replay

import (
	"context"
	"fmt"
	"path/filepath"
	goruntime "runtime"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
)

// KnownPreIntegrationGaps documents the honest pre-integration verification
// boundaries reported alongside replay evidence (Revision 5 §§8.5–8.6).
func KnownPreIntegrationGaps() []string {
	return []string{
		"Downstream host integration packages (i_manager swarm hooks, i_broker buildbroker wiring, and i_bootstrap daemon/CLI startup) are not yet merged/accepted in this pre-integration replay harness.",
		"Physical process isolation uses supervisor.TestDoubleBackend (EnforcementTestDouble); live Linux systemd-run --user transient units, cgroup v2 CPUQuota/MemoryMax/TasksMax/cgroup.kill, bwrap namespaces, and pidfd coordinator-death teardown remain unexecuted in this offline suite.",
		"cogito.HonestCoverageStatus accurately marks interactive CLI hooks (all 5 model runtimes: missing PreModelRequest and needsPreInvocationHook skip-gating) and Antigravity driver mode (SupportsFailure=false without native mid-turn error streaming) as CoverageGap=true.",
		"InferenceModel coverage exercises the frozen deterministic LocalLinearModel and fault/timeout fallbacks; external learned checkpoints or Memoria training loops are excluded from live critical-path evaluation.",
		"All latencies and memory deltas reflect single-host offline synthetic workloads with fake drivers under bounded concurrency, not live multi-process daemon saturation.",
	}
}

// AuditOptions parameterizes optional precomputed tiers or defect enforcement
// when running RunAuditWithOptions.
type AuditOptions struct {
	PrecomputedScaleTiers []ScaleTierReport
	EnforceHeteroGPUFix   bool
}

// RunFullAudit executes the complete Revision 5 §§8.5–8.6 offline conformance,
// baseline comparison, 5/65/256 member scale, concurrent duplicate stress,
// multidimensional pressure, and failure-recovery audit inside workDir.
func RunFullAudit(ctx context.Context, workDir string) (ReplayAuditReport, error) {
	return RunAuditWithOptions(ctx, workDir, AuditOptions{EnforceHeteroGPUFix: true})
}

// RunAuditWithOptions executes the full Revision 5 §§8.5–8.6 replay audit using
// caller-supplied AuditOptions.
func RunAuditWithOptions(ctx context.Context, workDir string, opts AuditOptions) (ReplayAuditReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	rep := ReplayAuditReport{
		GeneratedAtUTC: time.Now().UTC(),
		GoOS:           goruntime.GOOS,
		GoArch:         goruntime.GOARCH,
		NumCPU:         goruntime.NumCPU(),
		RaceDetector:   raceDetectorEnabled,
		Digests:        CollectPinnedDigests(),
		CoverageMatrix: cogito.NewDefaultCoverageRegistry().Snapshot(),
		MaterialGaps:   KnownPreIntegrationGaps(),
	}

	// 1. Scale tiers: 5 -> 65 -> 256 logical members.
	if len(opts.PrecomputedScaleTiers) > 0 {
		rep.ScaleTiers = append(rep.ScaleTiers, opts.PrecomputedScaleTiers...)
	} else {
		for _, members := range []int{5, 65, 256} {
			tier, err := RunScaleTier(ctx, filepath.Join(workDir, fmt.Sprintf("scale_%d", members)), members)
			if err != nil {
				return rep, fmt.Errorf("scale tier %d: %w", members, err)
			}
			rep.ScaleTiers = append(rep.ScaleTiers, tier)
		}
	}

	// 2. Baseline comparisons (fixed-plan/v1 vs deterministic-elastic/v1 vs cogitamus-collective/v1 vs degraded).
	baselines, baseScenarios, err := RunBaselineComparisons(ctx)
	if err != nil {
		return rep, fmt.Errorf("baseline comparisons: %w", err)
	}
	rep.BaselineComparisons = baselines

	// 3. Conformance, duplicate delivery, pressure, and recovery scenarios.
	scenarios := []ScenarioResult{
		RunFariPolicyChecks(),
		RunFivePlusSixtyConformance(ctx, filepath.Join(workDir, "conf_5p60")),
		RunSixtyFourToTenConformance(ctx, filepath.Join(workDir, "conf_64_10")),
		RunParkedProgressConformance(ctx, filepath.Join(workDir, "conf_parked")),
		RunRuntimeParityConformance(ctx, filepath.Join(workDir, "conf_parity")),
		RunGraphIntegrityConformance(ctx, filepath.Join(workDir, "conf_graph")),
		RunConcurrentDuplicateStress(ctx, filepath.Join(workDir, "stress_dup")),
		RunMultidimensionalPressure(ctx, filepath.Join(workDir, "press_multidim")),
		RunHeterogeneousMultiGPURegression(ctx, filepath.Join(workDir, "press_hetero_gpu"), opts.EnforceHeteroGPUFix),
		RunAntiMonopolySuite(ctx),
		RunBrokerCoalescingStress(ctx, filepath.Join(workDir, "press_broker")),
		RunTwoRunnerUDSFaults(ctx, filepath.Join(workDir, "rec_uds")),
		RunClockAndRebootRecovery(ctx, filepath.Join(workDir, "rec_clock")),
		RunVisibilityBoundaryCrashRecovery(ctx, filepath.Join(workDir, "rec_crash")),
		RunStorageRotationAndMemoriaRecovery(ctx, filepath.Join(workDir, "rec_rot")),
		RunCutoverAndRollback(ctx, filepath.Join(workDir, "rec_rb")),
		RunCogitamusFallbackAdversarialSuite(ctx),
	}
	scenarios = append(scenarios, baseScenarios...)
	rep.Scenarios = scenarios

	for _, sc := range rep.Scenarios {
		if sc.Name == "heterogeneous_multigpu_zero_withholding_regression" && sc.Counts["pre_fix_waiting_cleanup_repro"] > 0 {
			rep.MaterialDefects = append(rep.MaterialDefects, sc.Details)
		}
		if !sc.Passed {
			return rep, fmt.Errorf("scenario %s failed: %s", sc.Name, sc.Error)
		}
	}
	return rep, nil
}
