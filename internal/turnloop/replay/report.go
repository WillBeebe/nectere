package replay

import (
	"fmt"
	"math"
	"runtime"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/elastic"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
)

// LatencySummary summarizes a bounded sample of measured durations in
// milliseconds using sorted ceiling quantiles matching evidence/metrics.go.
type LatencySummary struct {
	Samples     int     `json:"samples"`
	MinMs       float64 `json:"min_ms"`
	P50Ms       float64 `json:"p50_ms"`
	P95Ms       float64 `json:"p95_ms"`
	P99Ms       float64 `json:"p99_ms"`
	MaxMs       float64 `json:"max_ms"`
	MeanMs      float64 `json:"mean_ms"`
	TargetP95Ms float64 `json:"target_p95_ms,omitempty"`
	MeetsTarget bool    `json:"meets_target"`
}

// MemorySummary captures Go runtime heap and allocation deltas across one
// bounded stress or replay pass.
type MemorySummary struct {
	HeapAllocBeforeBytes uint64  `json:"heap_alloc_before_bytes"`
	HeapAllocAfterBytes  uint64  `json:"heap_alloc_after_bytes"`
	HeapAllocDeltaBytes  int64   `json:"heap_alloc_delta_bytes"`
	TotalAllocDeltaBytes uint64  `json:"total_alloc_delta_bytes"`
	MallocsDelta         uint64  `json:"mallocs_delta"`
	AllocsPerOp          float64 `json:"allocs_per_op"`
	BytesPerOp           float64 `json:"bytes_per_op"`
}

// PinnedDigests records the immutable compiled Fari/schema digests verified by
// this audit run.
type PinnedDigests struct {
	SchemaVersion      string `json:"schema_version"`
	VocabularyVersion  string `json:"vocabulary_version"`
	VocabularyDigest   string `json:"vocabulary_digest"`
	ContractPolicySHA  string `json:"contract_policy_sha256"`
	CollectivePolicySA string `json:"collective_policy_sha256"`
	ElasticPolicySHA   string `json:"elastic_policy_sha256"`
}

// LearnedPathConformanceReport summarizes the separated deterministic
// learned-path conformance pass (explicit bounded test-only InferenceTimeout,
// zero fallbacks allowed, zero retries). It MUST NOT be used to claim
// production latency or production timeout reliability.
type LearnedPathConformanceReport struct {
	TestOnlyInferenceTimeoutMs float64 `json:"test_only_inference_timeout_ms"`
	Samples                    int     `json:"samples"`
	InferenceSuccessCount      uint64  `json:"inference_success_count"`
	FallbackCount              uint64  `json:"fallback_count"`
	ExtraProviderCalls         uint64  `json:"extra_provider_calls"`
	MinObservedConfidence      float64 `json:"min_observed_confidence"`
	TargetActiveObserved       int     `json:"target_active_observed"`
	DispositionsVerified       int     `json:"dispositions_verified"`
}

// ProductionDefaultHotPathReport summarizes the realistic production-default
// (InferenceTimeout=0 -> 2ms) CogitamusEvaluator hot-path pass with zero
// dropped samples and zero retries, separating wall-clock deadline expiries
// under host load from non-timeout policy/model faults.
type ProductionDefaultHotPathReport struct {
	ProductionTimeoutMs     float64 `json:"production_timeout_ms"`
	Samples                 int     `json:"samples"`
	InferenceSuccessCount   uint64  `json:"inference_success_count"`
	TimeoutFallbackCount    uint64  `json:"timeout_fallback_count"`
	PreEntryTimeoutCount    uint64  `json:"pre_entry_timeout_count"`
	MidCallTimeoutCount     uint64  `json:"mid_call_timeout_count"`
	TimeoutFallbackRate     float64 `json:"timeout_fallback_rate"`
	NonTimeoutFallbackCount uint64  `json:"non_timeout_fallback_count"`
	ExtraProviderCalls      uint64  `json:"extra_provider_calls"`
	MaxObservedInferMs      float64 `json:"max_observed_infer_ms"`
	MeetsTarget5MsP95       bool    `json:"meets_target_5ms_p95"`
}

// ScaleTierReport captures real measured latencies, memory, and counts for a
// logical member concurrency tier (5, 65, 256).
type ScaleTierReport struct {
	Members                   int                            `json:"members"`
	HotPathCogitamus          LatencySummary                 `json:"hot_path_cogitamus"`
	HotPathDeterministic      LatencySummary                 `json:"hot_path_deterministic"`
	HotPathFixedPlan          LatencySummary                 `json:"hot_path_fixed_plan"`
	HotPathMemory             MemorySummary                  `json:"hot_path_memory"`
	LearnedPathConformance    LearnedPathConformanceReport   `json:"learned_path_conformance"`
	ProductionDefaultHotPath  ProductionDefaultHotPathReport `json:"production_default_hot_path"`
	ServiceTurnLatency        LatencySummary                 `json:"service_turn_latency"`
	ServiceTurnMemory         MemorySummary                  `json:"service_turn_memory"`
	UncontendedSubmitLatency  LatencySummary                 `json:"uncontended_submit_latency"`
	AdmissionSubmitLatency    LatencySummary                 `json:"admission_submit_latency"`
	AdmissionEndToEnd         LatencySummary                 `json:"admission_end_to_end_latency"`
	AdmissionMemory           MemorySummary                  `json:"admission_memory"`
	DispositionsVerified      int                            `json:"dispositions_verified"`
	ExtraInferenceCalls       uint64                         `json:"extra_inference_calls"`
	ExtraProviderCalls        uint64                         `json:"extra_provider_calls"`
	FallbackCount             uint64                         `json:"fallback_count"`
	TargetActiveObserved      int                            `json:"target_active_observed"`
	PhysicalLaunches          int                            `json:"physical_launches"`
	ClosedReceipts            int                            `json:"closed_receipts"`
	SingleChargeCount         int                            `json:"single_charge_count"`
	RemainingHeldAfterClose   int                            `json:"remaining_held_after_close"`
	Notes                     string                         `json:"notes,omitempty"`
}

// BaselinePolicyReport captures one policy's decisions, missed parallelism, and
// measured latency on a shared replay corpus.
type BaselinePolicyReport struct {
	CorpusName              string                           `json:"corpus_name"`
	PolicyVersion           string                           `json:"policy_version"`
	TurnsEvaluated          int                              `json:"turns_evaluated"`
	TotalTargetActive       int                              `json:"total_target_active"`
	TotalPlannedStarts      int                              `json:"total_planned_starts"`
	TotalActions            int                              `json:"total_actions"`
	FallbackCount           int                              `json:"fallback_count"`
	NoChangeCount           int                              `json:"no_change_count"`
	ExtraProviderCalls      uint64                           `json:"extra_provider_calls"`
	MissedParallelismSecs   float64                          `json:"missed_parallelism_task_seconds"`
	Latency                 LatencySummary                   `json:"latency"`
	EvidencePromotionReport *evidence.PolicyComparisonReport `json:"evidence_promotion_report,omitempty"`
	Notes                   string                           `json:"notes,omitempty"`
}

// ScenarioResult records the outcome, measured counts, and sub-latencies of
// one Revision 5 §§8.5–8.6 conformance, stress, pressure, or recovery check.
type ScenarioResult struct {
	Name       string                    `json:"name"`
	SectionRef string                    `json:"section_ref"`
	Passed     bool                      `json:"passed"`
	Counts     map[string]int64          `json:"counts,omitempty"`
	Latencies  map[string]LatencySummary `json:"latencies,omitempty"`
	Details    string                    `json:"details,omitempty"`
	Error      string                    `json:"error,omitempty"`
}

// ReplayAuditReport aggregates all measured conformance, baseline replay,
// scale-tier, pressure, and failure-recovery evidence from one bounded run.
type ReplayAuditReport struct {
	GeneratedAtUTC      time.Time                       `json:"generated_at_utc"`
	GoOS                string                          `json:"go_os"`
	GoArch              string                          `json:"go_arch"`
	NumCPU              int                             `json:"num_cpu"`
	RaceDetector        bool                            `json:"race_detector"`
	Digests             PinnedDigests                   `json:"digests"`
	ScaleTiers          []ScaleTierReport               `json:"scale_tiers"`
	BaselineComparisons []BaselinePolicyReport          `json:"baseline_comparisons"`
	Scenarios           []ScenarioResult                `json:"scenarios"`
	CoverageMatrix      []contract.DriverCoverageStatus `json:"coverage_matrix"`
	MaterialDefects     []string                        `json:"material_defects,omitempty"`
	MaterialGaps        []string                        `json:"material_gaps"`
}

// MeasureLatencies computes exact sorted quantiles in milliseconds from
// raw duration samples.
func MeasureLatencies(samples []time.Duration, targetP95 time.Duration) LatencySummary {
	targetMs := float64(targetP95) / float64(time.Millisecond)
	if len(samples) == 0 {
		return LatencySummary{TargetP95Ms: targetMs, MeetsTarget: targetP95 <= 0}
	}
	ms := make([]float64, len(samples))
	var sum float64
	for i, d := range samples {
		v := float64(d) / float64(time.Millisecond)
		ms[i] = v
		sum += v
	}
	slices.Sort(ms)
	p95 := quantileFloat64(ms, 0.95)
	meets := true
	if targetP95 > 0 {
		meets = p95 <= targetMs
	}
	return LatencySummary{
		Samples:     len(ms),
		MinMs:       ms[0],
		P50Ms:       quantileFloat64(ms, 0.50),
		P95Ms:       p95,
		P99Ms:       quantileFloat64(ms, 0.99),
		MaxMs:       ms[len(ms)-1],
		MeanMs:      sum / float64(len(ms)),
		TargetP95Ms: targetMs,
		MeetsTarget: meets,
	}
}

func quantileFloat64(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if q <= 0 {
		return sorted[0]
	}
	if q >= 1 {
		return sorted[len(sorted)-1]
	}
	idx := int(math.Ceil(q*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// MeasureMemory runs fn and captures Go runtime heap and allocation deltas for
// ops operations.
func MeasureMemory(ops int, fn func() error) (MemorySummary, error) {
	if ops <= 0 {
		ops = 1
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	if err := fn(); err != nil {
		return MemorySummary{}, err
	}
	runtime.ReadMemStats(&after)

	totalAllocDelta := after.TotalAlloc - before.TotalAlloc
	mallocsDelta := after.Mallocs - before.Mallocs
	return MemorySummary{
		HeapAllocBeforeBytes: before.HeapAlloc,
		HeapAllocAfterBytes:  after.HeapAlloc,
		HeapAllocDeltaBytes:  int64(after.HeapAlloc) - int64(before.HeapAlloc),
		TotalAllocDeltaBytes: totalAllocDelta,
		MallocsDelta:         mallocsDelta,
		AllocsPerOp:          float64(mallocsDelta) / float64(ops),
		BytesPerOp:           float64(totalAllocDelta) / float64(ops),
	}, nil
}

// CollectPinnedDigests returns the live compiled Fari/contract digests.
func CollectPinnedDigests() PinnedDigests {
	return PinnedDigests{
		SchemaVersion:      contract.SchemaVersion,
		VocabularyVersion:  contract.VocabularyVersion,
		VocabularyDigest:   contract.VocabularyDigest(),
		ContractPolicySHA:  contract.PolicySourceSHA256(),
		CollectivePolicySA: collective.PolicySourceSHA256(),
		ElasticPolicySHA:   elastic.PolicySourceSHA256(),
	}
}

// RenderMarkdownSummary formats a compact, factual Markdown summary of measured
// scale-tier latencies, baseline comparisons, and scenario outcomes.
func RenderMarkdownSummary(rep ReplayAuditReport) string {
	var b strings.Builder
	fmt.Fprintf(&b, "## Revision 5 Replay Audit Summary (%s/%s, CPUs=%d, race=%t)\n\n",
		rep.GoOS, rep.GoArch, rep.NumCPU, rep.RaceDetector)

	b.WriteString("### Scale Tiers (5 / 65 / 256 Logical Members)\n")
	b.WriteString("| Members | Prod-2ms Cogitamus p50/p95/p99 (ms) | Prod-2ms Timeout/NonTimeout | Learned(100ms test-only) FB | Deterministic p95 (ms) | FixedPlan p95 (ms) | Service Turn p50/p95/p99 (ms) | Uncontended Submit p50/p95 (ms) | Contended Submit p95 (ms) | Extra LLM Calls | Launches |\n")
	b.WriteString("|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|\n")
	for _, st := range rep.ScaleTiers {
		fmt.Fprintf(&b, "| %d | %.3f / %.3f / %.3f | %d/%d (%.1f%%) / %d | %d | %.3f | %.3f | %.3f / %.3f / %.3f | %.3f / %.3f | %.3f | %d | %d |\n",
			st.Members,
			st.HotPathCogitamus.P50Ms, st.HotPathCogitamus.P95Ms, st.HotPathCogitamus.P99Ms,
			st.ProductionDefaultHotPath.TimeoutFallbackCount, st.ProductionDefaultHotPath.Samples,
			st.ProductionDefaultHotPath.TimeoutFallbackRate*100.0,
			st.ProductionDefaultHotPath.NonTimeoutFallbackCount,
			st.LearnedPathConformance.FallbackCount,
			st.HotPathDeterministic.P95Ms,
			st.HotPathFixedPlan.P95Ms,
			st.ServiceTurnLatency.P50Ms, st.ServiceTurnLatency.P95Ms, st.ServiceTurnLatency.P99Ms,
			st.UncontendedSubmitLatency.P50Ms, st.UncontendedSubmitLatency.P95Ms,
			st.AdmissionSubmitLatency.P95Ms,
			st.ExtraInferenceCalls,
			st.PhysicalLaunches,
		)
	}

	if len(rep.BaselineComparisons) > 0 {
		b.WriteString("\n### Baseline Replay Comparisons\n")
		b.WriteString("| Corpus | Policy | Turns | TargetActiveSum | PlannedStarts | Fallbacks | NoChange | MissedTaskSec | p95 (ms) |\n")
		b.WriteString("|---|---|---:|---:|---:|---:|---:|---:|---:|\n")
		for _, bc := range rep.BaselineComparisons {
			fmt.Fprintf(&b, "| %s | %s | %d | %d | %d | %d | %d | %.1f | %.3f |\n",
				bc.CorpusName, bc.PolicyVersion, bc.TurnsEvaluated,
				bc.TotalTargetActive, bc.TotalPlannedStarts, bc.FallbackCount,
				bc.NoChangeCount, bc.MissedParallelismSecs, bc.Latency.P95Ms)
		}
	}

	if len(rep.Scenarios) > 0 {
		b.WriteString("\n### Conformance, Stress & Recovery Scenarios\n")
		b.WriteString("| Scenario | Ref | Status | Key Counts / Notes |\n")
		b.WriteString("|---|---|---|---|\n")
		for _, sc := range rep.Scenarios {
			status := "PASS"
			if !sc.Passed {
				status = "FAIL"
			}
			keys := make([]string, 0, len(sc.Counts))
			for k := range sc.Counts {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			parts := make([]string, 0, len(keys))
			for _, k := range keys {
				parts = append(parts, fmt.Sprintf("%s=%d", k, sc.Counts[k]))
			}
			summary := strings.Join(parts, ", ")
			if sc.Details != "" {
				if summary != "" {
					summary += "; "
				}
				summary += sc.Details
			}
			if sc.Error != "" {
				summary += " ERR=" + sc.Error
			}
			fmt.Fprintf(&b, "| %s | %s | %s | %s |\n", sc.Name, sc.SectionRef, status, summary)
		}
	}
	if len(rep.MaterialDefects) > 0 {
		b.WriteString("\n### Discovered Material Defects\n")
		for _, d := range rep.MaterialDefects {
			fmt.Fprintf(&b, "- %s\n", d)
		}
	}
	return b.String()
}
