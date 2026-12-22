package replay_test

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/replay"
)

var (
	enforceHeteroGPUFix = flag.Bool(
		"enforce-hetero-gpu",
		true,
		"fail if heterogeneous multi-GPU admission exhibits waiting_cleanup defect (#317)",
	)

	sharedScaleOnce       sync.Once
	sharedScale           []replay.ScaleTierReport
	sharedScaleErr        error
	sharedScaleFailedTier int
)

func getSharedScaleTiers(t *testing.T) []replay.ScaleTierReport {
	t.Helper()
	sharedScaleOnce.Do(func() {
		scaleCtx, cancel := context.WithTimeout(context.Background(), 300*time.Second)
		defer cancel()
		dir, err := os.MkdirTemp("", "nectere-replay-scale-*")
		if err != nil {
			sharedScaleErr = fmt.Errorf("create temp dir for scale tiers: %w", err)
			return
		}
		defer os.RemoveAll(dir)
		tiers := []int{5, 65, 256}
		if testing.Short() {
			tiers = []int{5, 65}
		}
		for _, members := range tiers {
			tier, rErr := replay.RunScaleTier(scaleCtx, filepath.Join(dir, "tier"), members)
			if rErr != nil {
				sharedScaleFailedTier = members
				sharedScaleErr = fmt.Errorf("tier %d failed: %w", members, rErr)
				return
			}
			sharedScale = append(sharedScale, tier)
		}
	})
	if sharedScaleErr != nil {
		t.Fatalf("shared scale tiers failed (tier=%d): %v", sharedScaleFailedTier, sharedScaleErr)
	}
	return sharedScale
}

func TestFullRevision5ReplayAuditSuite(t *testing.T) {
	tiers := getSharedScaleTiers(t)

	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	rep, err := replay.RunAuditWithOptions(ctx, t.TempDir(), replay.AuditOptions{
		PrecomputedScaleTiers: tiers,
		EnforceHeteroGPUFix:   *enforceHeteroGPUFix,
	})
	if err != nil {
		t.Fatalf("RunFullAudit failed: %v", err)
	}
	wantTiers := 3
	if testing.Short() {
		wantTiers = 2
	}
	if len(rep.ScaleTiers) != wantTiers {
		t.Fatalf("expected %d scale tiers (short=%t), got %d", wantTiers, testing.Short(), len(rep.ScaleTiers))
	}
	for _, sc := range rep.Scenarios {
		if !sc.Passed {
			t.Fatalf("scenario %s failed: %s", sc.Name, sc.Error)
		}
	}

	rawJSON, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		t.Fatalf("MarshalIndent report: %v", err)
	}
	t.Logf("\n%s\nJSON_REPORT=%s", replay.RenderMarkdownSummary(rep), string(rawJSON))
}

func TestConformanceAndBaselineStandalone(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	dir := t.TempDir()
	checks := []replay.ScenarioResult{
		replay.RunFariPolicyChecks(),
		replay.RunFivePlusSixtyConformance(ctx, filepath.Join(dir, "5p60")),
		replay.RunSixtyFourToTenConformance(ctx, filepath.Join(dir, "64_10")),
		replay.RunParkedProgressConformance(ctx, filepath.Join(dir, "parked")),
		replay.RunRuntimeParityConformance(ctx, filepath.Join(dir, "parity")),
		replay.RunGraphIntegrityConformance(ctx, filepath.Join(dir, "graph")),
	}
	for _, c := range checks {
		if !c.Passed {
			t.Errorf("conformance %s failed: %s", c.Name, c.Error)
			continue
		}
		t.Logf("[PASS] %s (%s): %s | counts=%v | lat=%+v", c.Name, c.SectionRef, c.Details, c.Counts, c.Latencies)
	}

	baselines, baseScenarios, err := replay.RunBaselineComparisons(ctx)
	if err != nil {
		t.Fatalf("RunBaselineComparisons: %v", err)
	}
	if len(baselines) < 9 {
		t.Fatalf("expected >= 9 baseline policy rows across corpora, got %d", len(baselines))
	}
	for _, b := range baselines {
		if b.ExtraProviderCalls != 0 {
			t.Fatalf("policy %s on %s had non-zero ExtraProviderCalls=%d", b.PolicyVersion, b.CorpusName, b.ExtraProviderCalls)
		}
		t.Logf("[BASELINE] corpus=%s policy=%s turns=%d targetSum=%d starts=%d fallback=%d noChange=%d missedTaskS=%.1f p50=%.3fms p95=%.3fms p99=%.3fms",
			b.CorpusName, b.PolicyVersion, b.TurnsEvaluated, b.TotalTargetActive,
			b.TotalPlannedStarts, b.FallbackCount, b.NoChangeCount, b.MissedParallelismSecs,
			b.Latency.P50Ms, b.Latency.P95Ms, b.Latency.P99Ms)
	}
	for _, sc := range baseScenarios {
		if !sc.Passed {
			t.Fatalf("baseline scenario %s failed: %s", sc.Name, sc.Error)
		}
		t.Logf("[PASS] %s (%s): %s | counts=%v", sc.Name, sc.SectionRef, sc.Details, sc.Counts)
	}
}

func TestScaleTiers5_65_256AndConcurrentDuplicates(t *testing.T) {
	tiers := getSharedScaleTiers(t)

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	dir := t.TempDir()
	for _, tier := range tiers {
		members := tier.Members
		if tier.ExtraInferenceCalls != 0 || tier.ExtraProviderCalls != 0 {
			t.Fatalf("tier %d had extra LLM calls: inf=%d prov=%d", members, tier.ExtraInferenceCalls, tier.ExtraProviderCalls)
		}
		if tier.PhysicalLaunches != members || tier.ClosedReceipts != members || tier.SingleChargeCount != members || tier.RemainingHeldAfterClose != 0 {
			t.Fatalf("tier %d admission leak: launches=%d closed=%d charges=%d held=%d", members, tier.PhysicalLaunches, tier.ClosedReceipts, tier.SingleChargeCount, tier.RemainingHeldAfterClose)
		}
		if tier.LearnedPathConformance.FallbackCount != 0 || tier.LearnedPathConformance.InferenceSuccessCount != uint64(tier.LearnedPathConformance.Samples) {
			t.Fatalf("tier %d learned-path conformance failed: %+v", members, tier.LearnedPathConformance)
		}
		if tier.ProductionDefaultHotPath.NonTimeoutFallbackCount != 0 {
			t.Fatalf("tier %d production-default 2ms non-timeout fallback detected: %+v", members, tier.ProductionDefaultHotPath)
		}
		t.Logf("[SCALE %d] prod_2ms_hot(p50=%.3fms p95=%.3fms p99=%.3fms target5ms=%t timeout_fb=%d/%d[pre=%d mid=%d rate=%.2f%%] non_timeout_fb=%d maxInfer=%.3fms) learned_100ms(ok=%d/%d fb=%d minConf=%.4f) det_p95=%.3fms fix_p95=%.3fms service_turn(p50=%.3fms p95=%.3fms p99=%.3fms) uncontended_submit(p50=%.3fms p95=%.3fms target50ms=%t) contended_submit(p50=%.3fms p95=%.3fms) heapDelta=%d allocsPerHotOp=%.1f",
			tier.Members,
			tier.HotPathCogitamus.P50Ms, tier.HotPathCogitamus.P95Ms, tier.HotPathCogitamus.P99Ms, tier.HotPathCogitamus.MeetsTarget,
			tier.ProductionDefaultHotPath.TimeoutFallbackCount, tier.ProductionDefaultHotPath.Samples,
			tier.ProductionDefaultHotPath.PreEntryTimeoutCount, tier.ProductionDefaultHotPath.MidCallTimeoutCount,
			tier.ProductionDefaultHotPath.TimeoutFallbackRate*100.0,
			tier.ProductionDefaultHotPath.NonTimeoutFallbackCount, tier.ProductionDefaultHotPath.MaxObservedInferMs,
			tier.LearnedPathConformance.InferenceSuccessCount, tier.LearnedPathConformance.Samples,
			tier.LearnedPathConformance.FallbackCount, tier.LearnedPathConformance.MinObservedConfidence,
			tier.HotPathDeterministic.P95Ms, tier.HotPathFixedPlan.P95Ms,
			tier.ServiceTurnLatency.P50Ms, tier.ServiceTurnLatency.P95Ms, tier.ServiceTurnLatency.P99Ms,
			tier.UncontendedSubmitLatency.P50Ms, tier.UncontendedSubmitLatency.P95Ms, tier.UncontendedSubmitLatency.MeetsTarget,
			tier.AdmissionSubmitLatency.P50Ms, tier.AdmissionSubmitLatency.P95Ms,
			tier.HotPathMemory.HeapAllocDeltaBytes, tier.HotPathMemory.AllocsPerOp,
		)
	}

	dup := replay.RunConcurrentDuplicateStress(ctx, filepath.Join(dir, "dup"))
	if !dup.Passed {
		t.Fatalf("RunConcurrentDuplicateStress failed: %s", dup.Error)
	}
	t.Logf("[PASS] %s: %s | counts=%v | lat=%+v", dup.Name, dup.Details, dup.Counts, dup.Latencies)
}

func TestPressureAndFailureRecoverySuites(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	dir := t.TempDir()
	suites := []replay.ScenarioResult{
		replay.RunMultidimensionalPressure(ctx, filepath.Join(dir, "multidim")),
		replay.RunHeterogeneousMultiGPURegression(ctx, filepath.Join(dir, "hetero"), *enforceHeteroGPUFix),
		replay.RunAntiMonopolySuite(ctx),
		replay.RunBrokerCoalescingStress(ctx, filepath.Join(dir, "broker")),
		replay.RunTwoRunnerUDSFaults(ctx, filepath.Join(dir, "uds")),
		replay.RunClockAndRebootRecovery(ctx, filepath.Join(dir, "clock")),
		replay.RunVisibilityBoundaryCrashRecovery(ctx, filepath.Join(dir, "crash")),
		replay.RunStorageRotationAndMemoriaRecovery(ctx, filepath.Join(dir, "rot")),
		replay.RunCutoverAndRollback(ctx, filepath.Join(dir, "rb")),
	}
	for _, s := range suites {
		if !s.Passed {
			t.Errorf("suite %s failed: %s", s.Name, s.Error)
			continue
		}
		t.Logf("[PASS] %s (%s): %s | counts=%v", s.Name, s.SectionRef, s.Details, s.Counts)
	}
}

func TestHeterogeneousMultiGPURegression(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	res := replay.RunHeterogeneousMultiGPURegression(ctx, t.TempDir(), *enforceHeteroGPUFix)
	if !res.Passed {
		t.Fatalf("%s failed: %s", res.Name, res.Error)
	}
	t.Logf("[HETERO_GPU] %s | counts=%v", res.Details, res.Counts)
}

func TestReplayPackageHygieneNoUnsafeOrLiveDaemonImports(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	fset := token.NewFileSet()
	forbidden := []string{
		"unsafe",
		"C",
		"github.com/WillBeebe/nectere/v2/internal/daemon",
		"github.com/WillBeebe/nectere/v2/internal/server",
		"github.com/WillBeebe/nectere/v2/internal/swarm/engine",
		"github.com/WillBeebe/nectere/v2/internal/buildbroker",
	}
	for _, ent := range entries {
		if ent.IsDir() || !strings.HasSuffix(ent.Name(), ".go") || strings.HasSuffix(ent.Name(), "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, ent.Name(), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("ParseFile %s: %v", ent.Name(), err)
		}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			for _, bad := range forbidden {
				if p == bad {
					t.Fatalf("forbidden import %q in %s", p, ent.Name())
				}
			}
		}
	}
}
